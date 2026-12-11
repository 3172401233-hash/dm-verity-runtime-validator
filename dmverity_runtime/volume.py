"""Per-volume integrity state machine and verified read path.

Read decision order, strictly:
  1. the current device generation must serve the completion;
  2. the immutable hash tree of that exact generation must verify the bytes;
  3. only then may the LRU cache serve or store the result.
Old cache entries, old hash pages and old device completions never attest new
blocks. Rebuild failures retain the last complete tree and stop reads for the
affected volume instead of delivering unverified data.
"""

import enum
import threading
import time

from .bounded import BoundedLRU, BoundedRing, BoundedStore
from .errors import (
    CorruptionError,
    DeviceIOError,
    RebuildGenerationStale,
    RetryExhaustedError,
    StaleGenerationError,
    TreeUnavailableError,
)
from .hashtree import build_hash_tree


class VolumeState(enum.Enum):
    ACTIVE = "active"
    REBUILDING = "rebuilding"
    FAILED = "failed"


class VerifiedRead:
    """Data plus the exact generation whose tree attested it."""

    __slots__ = ("block", "data", "generation", "cache_hit")

    def __init__(self, block, data, generation, cache_hit):
        self.block = block
        self.data = data
        self.generation = generation
        self.cache_hit = cache_hit


class Volume:
    def __init__(self, name, device, config):
        self.name = name
        self.device = device
        self.config = config

        self._lock = threading.RLock()
        self._state = VolumeState.REBUILDING
        self._generation = device.generation
        self._tree = None
        self._last_good_tree = None
        self._last_good_generation = None
        self._rebuild_generation = None
        self._rebuild_error = None
        self._rebuild_started = None
        self._rebuild_completed = None
        self._generation_condition = threading.Condition(self._lock)

        self.cache = BoundedLRU(
            config.cache_capacity, item_size=device.block_size, name=f"{name}:cache"
        )
        self.hash_store = BoundedStore(config.hash_page_capacity, name=f"{name}:hashpages")
        self._staging_store = BoundedStore(
            config.hash_page_capacity, name=f"{name}:staging"
        )
        self.error_samples = BoundedRing(config.error_sample_capacity, name=f"{name}:errors")
        self._inflight = threading.BoundedSemaphore(config.max_inflight_reads)

        self.metrics = {
            "reads": 0,
            "cache_hits": 0,
            "retries": 0,
            "stale_completions": 0,
            "io_errors": 0,
            "corruption": 0,
            "rebuilds": 0,
            "rebuild_failures": 0,
        }
        self._rebuild_thread = None

    # ------------------------------------------------------------------ state
    @property
    def state(self):
        with self._lock:
            return self._state

    @property
    def generation(self):
        with self._lock:
            return self._generation

    @property
    def tree(self):
        with self._lock:
            return self._tree

    @property
    def last_good_tree(self):
        with self._lock:
            return self._last_good_tree

    def rebuild_in_progress(self):
        with self._lock:
            return self._state is VolumeState.REBUILDING

    def wait_for_tree(self, timeout):
        deadline = time.monotonic() + timeout
        with self._lock:
            while self._state is VolumeState.REBUILDING:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._generation_condition.wait(timeout=remaining)
            return self._state is VolumeState.ACTIVE

    def memory_usage(self):
        with self._lock:
            tree_pages = 0
            if self._tree is not None:
                tree_pages = sum(self._tree._level_page_counts)
            staging_pages = len(self._staging_store)
        return {
            "cache_entries": len(self.cache),
            "cache_bytes": self.cache.bytes_used,
            "tree_hash_pages": tree_pages,
            "staging_hash_pages": staging_pages,
            "error_samples": len(self.error_samples),
            "inflight_slots": self.config.max_inflight_reads,
        }

    def _record_error(self, kind, block, generation, detail):
        self.error_samples.append(
            {
                "at": time.monotonic(),
                "kind": kind,
                "block": block,
                "generation": generation,
                "detail": str(detail),
            }
        )

    # ---------------------------------------------------------------- rebuild
    def start_initial_build(self):
        self._spawn_rebuild(self.device.generation)

    def remount(self, new_contents=None):
        """Remount the backing device and fence every pre-remount completion."""
        new_generation = self.device.remount(new_contents)
        with self._lock:
            self._generation = new_generation
            if self._tree is not None:
                self._last_good_tree = self._tree
                self._last_good_generation = self._tree.generation
            self._tree = None
            self._state = VolumeState.REBUILDING
            self._rebuild_error = None
            self._rebuild_started = time.monotonic()
            self._rebuild_completed = None
            self._rebuild_generation = new_generation
        # Nothing keyed to the old generation may attest the new device.
        self.cache.clear()
        self._spawn_rebuild(new_generation)
        return new_generation

    def _spawn_rebuild(self, generation):
        with self._lock:
            self._state = VolumeState.REBUILDING
            self._rebuild_generation = generation
            self._rebuild_error = None
            self._rebuild_started = time.monotonic()
            self.metrics["rebuilds"] += 1
            thread = threading.Thread(
                target=self._run_rebuild,
                args=(generation,),
                name=f"{self.name}:rebuild-g{generation}",
                daemon=True,
            )
            self._rebuild_thread = thread
        thread.start()

    def _generation_check(self, generation):
        with self._lock:
            if self._generation != generation:
                raise RebuildGenerationStale(
                    f"rebuild for generation {generation} superseded by {self._generation}"
                )

    def _run_rebuild(self, generation):
        fresh_staging = BoundedStore(
            self.config.hash_page_capacity, name=f"{self.name}:staging-g{generation}"
        )

        def read_block(block):
            self._generation_check(generation)
            completion = self.device.read(block, expected_generation=generation)
            if completion.generation != generation:
                raise RebuildGenerationStale(
                    f"stale completion generation {completion.generation} during rebuild"
                )
            return completion.data

        try:
            new_tree = build_hash_tree(
                block_count=self.device.blocks,
                read_block=read_block,
                staging_store=fresh_staging,
                generation=generation,
                generation_check=lambda: self._generation_check(generation),
            )
            self._publish_tree(generation, new_tree, fresh_staging)
        except RebuildGenerationStale:
            with self._lock:
                self._rebuild_completed = time.monotonic()
            # Superseded rebuild: discard staging entirely; a newer rebuild owns
            # the volume and will publish its own complete tree.
        except Exception as exc:  # noqa: BLE001 - recorded and surfaced explicitly
            self._fail_rebuild(generation, exc)

    def _publish_tree(self, generation, new_tree, fresh_staging):
        with self._lock:
            if self._generation != generation:
                raise RebuildGenerationStale(
                    f"refusing publish of generation {generation}, current {self._generation}"
                )
            # Atomic whole-tree swap: the published store contains every page
            # of the new tree before any read can see the tree.
            self._discard_generation_pages_locked(self._staging_store, generation)
            self._staging_store = fresh_staging
            self._last_good_tree = self._tree
            if self._tree is not None:
                self._last_good_generation = self._tree.generation
            self._tree = new_tree
            self._state = VolumeState.ACTIVE
            self._rebuild_error = None
            self._rebuild_generation = None
            self._rebuild_completed = time.monotonic()
            self._generation_condition.notify_all()

    def _fail_rebuild(self, generation, exc):
        with self._lock:
            if self._generation != generation:
                return
            self.metrics["rebuild_failures"] += 1
            self._rebuild_error = exc
            self._rebuild_generation = None
            self._rebuild_completed = time.monotonic()
            # Last complete tree is retained; reads for the current generation
            # stop loudly instead of falling back to historical content.
            self._state = VolumeState.FAILED
            self._record_error("rebuild_failure", -1, generation, exc)
            self._generation_condition.notify_all()

    @staticmethod
    def _discard_generation_pages_locked(store, generation):
        store.discard_if(lambda key: key[0] == generation)

    @property
    def rebuild_error(self):
        with self._lock:
            return self._rebuild_error

    def rebuild_duration(self):
        with self._lock:
            if self._rebuild_started and self._rebuild_completed:
                return self._rebuild_completed - self._rebuild_started
            return None

    # ------------------------------------------------------------------ reads
    def read(self, block):
        """Verified read. Returns bytes or raises an explicit IntegrityError."""
        return self.read_verified(block).data

    def read_verified(self, block):
        """Like read() but also reports the generation that attested the data."""
        if not 0 <= block < self.device.blocks:
            raise DeviceIOError(f"{self.name}: block {block} out of range")

        if not self._inflight.acquire(timeout=self.config.inflight_acquire_timeout):
            raise RetryExhaustedError(
                f"{self.name}: in-flight read cap {self.config.max_inflight_reads} reached"
            )
        try:
            with self._lock:
                current_generation = self._generation
                state = self._state
            cache_key = (current_generation, block)
            cached = self.cache.get(cache_key)
            if cached is not None:
                # Cache entries are generation-keyed and cleared on remount;
                # re-check under the state lock to rule out a publish race.
                with self._lock:
                    if (
                        self._generation == current_generation
                        and self._state is VolumeState.ACTIVE
                    ):
                        self.metrics["cache_hits"] += 1
                        self.metrics["reads"] += 1
                        return VerifiedRead(block, cached, current_generation, True)

            if state is VolumeState.REBUILDING:
                ready = self.wait_for_tree(self.config.rebuild_read_timeout)
                if not ready:
                    raise TreeUnavailableError(
                        f"{self.name}: hash tree for generation "
                        f"{current_generation} not complete"
                    )
                state = self.state
            if state is VolumeState.FAILED:
                raise TreeUnavailableError(
                    f"{self.name}: rebuild failed for generation "
                    f"{current_generation}: {self._rebuild_error}"
                )

            return self._read_with_retries(block, current_generation)
        finally:
            self._inflight.release()

    def _read_with_retries(self, block, generation):
        attempts = 0
        last_error = None
        while attempts <= self.config.max_read_retries:
            attempts += 1
            with self._lock:
                state = self._state
                current_generation = self._generation

            # Fence point 1: the volume moved to a newer generation before this
            # loop iteration even issued a read. Record the generation change
            # and follow it; no data decision has been made, so no retry budget
            # is consumed.
            if current_generation != generation:
                self._record_generation_change(block, generation, current_generation)
                generation = current_generation
                continue

            if state is VolumeState.REBUILDING:
                if not self.wait_for_tree(self.config.rebuild_read_timeout):
                    raise TreeUnavailableError(
                        f"{self.name}: hash tree for generation "
                        f"{generation} not complete"
                    )
                continue
            if state is VolumeState.FAILED:
                raise TreeUnavailableError(
                    f"{self.name}: rebuild failed for generation "
                    f"{generation}: {self._rebuild_error}"
                )
            cache_key = (generation, block)
            cached = self.cache.get(cache_key)
            if cached is not None:
                self.metrics["cache_hits"] += 1
                self.metrics["reads"] += 1
                return VerifiedRead(block, cached, generation, True)
            try:
                completion = self.device.read(block, expected_generation=generation)
                with self._lock:
                    latest_generation = self._generation
                # Fence point 2: a late completion from an old device generation
                # can never attest a block of the current device.
                if completion.generation != generation or latest_generation != generation:
                    served = completion.generation
                    self._record_generation_change(
                        block, generation,
                        latest_generation if latest_generation != generation else served,
                        served_generation=served,
                    )
                    if latest_generation != generation:
                        generation = latest_generation
                        continue
                    # Same volume generation but stale device completion: retry
                    # within budget against the current generation.
                    last_error = StaleGenerationError(
                        f"completion from generation {served}, current {generation}"
                    )
                    self._count_retry(last_error, block, generation)
                    continue

                with self._lock:
                    tree = self._tree
                if tree is None or tree.generation != generation:
                    # Tree swap raced with verification; loop and re-fence.
                    self._count_retry(
                        TreeUnavailableError(
                            f"tree swapped during verification of generation {generation}"
                        ),
                        block,
                        generation,
                    )
                    continue
                tree.verify_block(block, completion.data)
                verified = completion.data
                self.cache.put(cache_key, verified)
                self.metrics["reads"] += 1
                return VerifiedRead(block, verified, generation, False)
            except DeviceIOError as exc:
                last_error = exc
                self.metrics["io_errors"] += 1
                self._record_error("io_error", block, generation, exc)
                self._count_retry(exc, block, generation)
            except CorruptionError as exc:
                # Corruption is not a transient I/O fault. One bounded retry
                # distinguishes a torn read from real corruption; it never
                # falls back to historical content.
                self.metrics["corruption"] += 1
                self._record_error("corruption", block, generation, exc)
                if attempts <= self.config.max_read_retries:
                    self._count_retry(exc, block, generation)
                    continue
                raise
        self._record_error("retries_exhausted", block, generation, last_error)
        raise RetryExhaustedError(
            f"{self.name}: block {block} failed after {attempts} attempts: {last_error}"
        )

    def _record_generation_change(self, block, old_generation, new_generation,
                                  served_generation=None):
        self.metrics["stale_completions"] += 1
        detail = (
            f"requested generation {old_generation}, current {new_generation}, "
            f"served by {served_generation if served_generation is not None else old_generation}"
        )
        self._record_error("stale_completion", block, old_generation, detail)

    def _count_retry(self, exc, block, generation):
        self.metrics["retries"] += 1
        self._record_error("retry", block, generation, exc)
