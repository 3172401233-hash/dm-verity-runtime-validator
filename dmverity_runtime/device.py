"""Block-device model with explicit generation fencing.

A remount publishes a new monotonic generation. Completions produced by the
old device are stamped with the old generation, so the validation layer can
detect that they cannot attest a block belonging to the new device.
"""

from dataclasses import dataclass
import threading
import time

from .errors import DeviceIOError


@dataclass(frozen=True)
class ReadCompletion:
    """Result of one device read, bound to the device generation that served it."""

    generation: int
    block: int
    data: bytes
    issued_at: float
    completed_at: float


class SimulatedBlockDevice:
    """In-memory block device that supports remounts and scripted failures."""

    def __init__(self, blocks, block_size, service_cost=0.0, name="dev"):
        if blocks < 1 or block_size < 1:
            raise ValueError("device geometry is invalid")
        self.name = name
        self.block_size = block_size
        self.service_cost = service_cost
        self._contents = [b"\x00" * block_size for _ in range(blocks)]
        self._generation = 0
        self._lock = threading.Lock()
        # block -> number of failing reads before success
        self._fault_counts = {}
        # block -> permanent corruption flag (device returns wrong bytes)
        self._permanent_bad = set()
        # block -> delay in seconds applied to the next read
        self._delays = {}
        self.reads = 0
        self.stale_reads = 0

    @property
    def generation(self):
        return self._generation

    @property
    def blocks(self):
        return len(self._contents)

    def write(self, block, data):
        if len(data) != self.block_size:
            raise ValueError("write length must equal block size")
        with self._lock:
            self._contents[block] = bytes(data)

    def remount(self, new_contents=None):
        """Publish a new generation, optionally replacing all block contents."""
        with self._lock:
            self._generation += 1
            if new_contents is not None:
                if len(new_contents) != len(self._contents):
                    raise ValueError("remount geometry changed")
                self._contents = [bytes(b) for b in new_contents]
            self._fault_counts.clear()
            self._permanent_bad.clear()
            self._delays.clear()
            return self._generation

    def inject_transient_error(self, block, count=1):
        with self._lock:
            self._fault_counts[block] = self._fault_counts.get(block, 0) + count

    def inject_permanent_bad_block(self, block, bad_data=None):
        with self._lock:
            if bad_data is None:
                bad_data = bytes((b ^ 0xFF) for b in self._contents[block])
            self._permanent_bad.add(block)
            self._contents[block] = bytes(bad_data)

    def inject_delay(self, block, seconds):
        with self._lock:
            self._delays[block] = seconds

    def _snapshot(self, block, observed_generation):
        """Serve while remembering which generation the caller was issued under."""
        delay = self._delays.pop(block, 0.0)
        if delay:
            time.sleep(delay)
        remaining = self._fault_counts.get(block, 0)
        if remaining > 0:
            self._fault_counts[block] = remaining - 1
            raise DeviceIOError(
                f"{self.name}: transient I/O error on block {block} "
                f"generation {observed_generation}"
            )
        if block >= len(self._contents):
            raise DeviceIOError(f"{self.name}: block {block} out of range")
        return self._contents[block]

    def read(self, block, expected_generation=None):
        """Read one block.

        The completion carries the generation that actually served the data.
        If the device remounted between issue and completion the caller sees
        the mismatch rather than silently receiving old content.
        """
        issued = time.monotonic()
        with self._lock:
            serving_generation = self._generation
            if expected_generation is not None and expected_generation != serving_generation:
                self.stale_reads += 1
            try:
                data = self._snapshot(block, serving_generation)
            finally:
                self.reads += 1
        if self.service_cost:
            time.sleep(self.service_cost)
        return ReadCompletion(
            generation=serving_generation,
            block=block,
            data=data,
            issued_at=issued,
            completed_at=time.monotonic(),
        )
