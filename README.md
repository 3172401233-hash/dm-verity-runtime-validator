# dm-verity-runtime-validator

Runtime integrity layer for block devices that can be remounted while upper
layers keep reading cached blocks. Every read result is decided solely by the
**current device generation** and the **immutable hash tree of that exact
generation**. Old cache entries, old hash pages and late device completions can
never attest a new block.

## Core invariants

1. **Generation fencing.** A remount publishes a new monotonic generation and
   every device completion is stamped by the generation that served it. A
   completion whose generation differs from the current one is rejected and
   recorded as a `stale_completion`; it is never returned to the caller.
2. **Generation-keyed cache.** Verified blocks are cached under
   `(generation, block)`. A remount clears the cache, so historical content
   cannot satisfy a request for a device that now holds different bytes.
3. **Whole-tree atomic publication.** Hash trees are built into a private
   staging store and only swapped in once every page exists. Reads during a
   rebuild wait for the complete tree or fail with `TreeUnavailableError`; they
   never observe a partial tree and retry traffic cannot write into it.
4. **Explicit corruption, never silent history.** A block that fails leaf
   verification raises `CorruptionError` after a bounded number of attempts.
   The layer never falls back to an older cached copy.
5. **Last-known-good tree retained on rebuild failure.** A failed rebuild keeps
   the previous complete tree for audit/rollback while reads for the affected
   generation stop with `TreeUnavailableError`. Other volumes keep serving.
6. **Hard memory bounds.** Block cache (`BoundedLRU`), hash pages
   (`BoundedStore`), error samples (`BoundedRing`) and in-flight reads
   (bounded semaphore) all have explicit caps that cannot be exceeded.

## Read decision order

`Volume.read` / `Volume.read_verified`:

1. Acquire an in-flight slot (hard cap, bounded wait).
2. Serve from the LRU only when the cached generation is still current and the
   volume is `ACTIVE`.
3. While `REBUILDING`, wait on the generation condition (bounded by
   `rebuild_read_timeout`); while `FAILED`, raise immediately.
4. Issue the device read with the expected generation, then fence the
   completion. Any generation drift is counted and followed without consuming
   the retry budget.
5. Verify the bytes against the immutable tree of that generation, then cache
   and return them (`read_verified` also reports the attesting generation).

Transient I/O errors and same-generation stale completions consume the bounded
retry budget; permanent hash mismatches raise `CorruptionError`.

## Layout

- `dmverity_runtime/errors.py` — explicit error taxonomy.
- `dmverity_runtime/bounded.py` — hard-capped LRU, ring and key/value store.
- `dmverity_runtime/device.py` — block device with generation fencing and
  scriptable faults (transient errors, permanent bad blocks, delays).
- `dmverity_runtime/hashtree.py` — generation-bound Merkle-style tree, leaf
  hashes bind the block number, staged builds with generation checks.
- `dmverity_runtime/volume.py` — per-volume state machine
  (`ACTIVE`/`REBUILDING`/`FAILED`) and the verified read path.
- `dmverity_runtime/service.py` — multi-volume facade and metrics.
- `tests/` — tests covering fencing, corruption, retries, rebuild semantics,
  memory bounds, volume isolation, recovery time and performance.

## Running

```bash
python3 -m venv .venv
.venv/bin/pip install pytest
.venv/bin/python -m pytest
```

## Operational budgets

Configured in `ServiceConfig`; the test suite asserts:

- recovery (remount to a serving complete tree) under 5 seconds;
- verified throughput at least 80% of a same-cost raw-read baseline;
- P99 read latency within a 15% production budget (the test uses a wider CI
  ceiling against a noisy sub-millisecond baseline and additionally pins the
  absolute median overhead);
- bounded cache, hash pages, error samples, in-flight reads and retries.
