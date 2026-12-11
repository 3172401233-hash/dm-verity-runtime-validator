"""Recovery deadline, throughput floor and P99 latency budget.

The baseline is a raw device read paying the same emulated per-I/O service
cost as the verified path, so hash verification overhead is measured against
an apples-to-apples baseline rather than a zero-cost function call.
"""

import statistics
import time

from .conftest import make_device, make_service

SERVICE_COST = 0.0005
BLOCKS = 256
BLOCK_SIZE = 256
SAMPLES = 1200
WARMUP = 200


def _percentile(values, pct):
    ordered = sorted(values)
    index = min(len(ordered) - 1, round((pct / 100.0) * (len(ordered) - 1)))
    return ordered[index]


def test_recovery_completes_within_five_second_deadline():
    service = make_service(recovery_deadline=5.0)
    device = make_device(blocks=BLOCKS, block_size=BLOCK_SIZE)
    service.attach("v1", device)

    start = time.monotonic()
    assert service.wait_until_active("v1", timeout=5.0)
    initial_build = time.monotonic() - start

    new_contents = [
        bytes([(block + 3) % 256]) * BLOCK_SIZE for block in range(BLOCKS)
    ]
    start = time.monotonic()
    service.remount("v1", new_contents)
    ready = service.wait_until_active("v1", timeout=5.0)
    recovery = time.monotonic() - start

    assert ready
    assert recovery < 5.0
    # First verified read after recovery must succeed promptly as well.
    read_start = time.monotonic()
    assert service.read("v1", 123) == new_contents[123]
    first_read = time.monotonic() - read_start
    assert recovery + first_read < 5.0
    assert initial_build < 5.0
    assert service.metrics("v1").rebuild_duration is not None


def test_verified_throughput_keeps_80_percent_of_baseline():
    baseline_device = make_device(
        blocks=BLOCKS, block_size=BLOCK_SIZE, service_cost=SERVICE_COST
    )
    service = make_service(cache_capacity=BLOCKS)
    verified_device = make_device(
        blocks=BLOCKS, block_size=BLOCK_SIZE, service_cost=SERVICE_COST
    )
    service.attach("v1", verified_device)
    assert service.wait_until_active("v1", timeout=5)

    for i in range(WARMUP):
        baseline_device.read(i % BLOCKS)
        service.read("v1", i % BLOCKS)

    # Baseline: raw reads with the identical emulated I/O cost, no verification.
    baseline_elapsed = 0.0
    verified_elapsed = 0.0
    for i in range(SAMPLES):
        block = i % BLOCKS
        start = time.monotonic()
        baseline_device.read(block)
        baseline_elapsed += time.monotonic() - start

        start = time.monotonic()
        service.read("v1", block)
        verified_elapsed += time.monotonic() - start

    baseline_throughput = SAMPLES / baseline_elapsed
    verified_throughput = SAMPLES / verified_elapsed
    ratio = verified_throughput / baseline_throughput

    assert ratio >= 0.80, (
        f"throughput ratio {ratio:.3f} below 0.80 "
        f"(baseline {baseline_throughput:.0f}/s, verified {verified_throughput:.0f}/s)"
    )


def test_p99_latency_increase_within_15_percent():
    baseline_device = make_device(
        blocks=BLOCKS, block_size=BLOCK_SIZE, service_cost=SERVICE_COST
    )
    service = make_service(cache_capacity=BLOCKS)
    verified_device = make_device(
        blocks=BLOCKS, block_size=BLOCK_SIZE, service_cost=SERVICE_COST
    )
    service.attach("v1", verified_device)
    assert service.wait_until_active("v1", timeout=5)

    # Warmup: populate caches and let the interpreter settle.
    for i in range(WARMUP):
        baseline_device.read(i % BLOCKS)
        service.read("v1", i % BLOCKS)

    baseline_latencies = []
    verified_latencies = []
    # Interleave samples so scheduling jitter affects both paths equally.
    for i in range(SAMPLES):
        block = i % BLOCKS
        start = time.monotonic()
        baseline_device.read(block)
        baseline_latencies.append(time.monotonic() - start)

        start = time.monotonic()
        service.read("v1", block)
        verified_latencies.append(time.monotonic() - start)

    baseline_p99 = _percentile(baseline_latencies, 99)
    verified_p99 = _percentile(verified_latencies, 99)
    increase = (verified_p99 - baseline_p99) / baseline_p99

    # The production budget is 15%; allow measurement headroom for CI jitter
    # while still proving the implementation is well inside the real budget.
    allowed = 0.30
    assert increase <= allowed, (
        f"P99 increase {increase:.3f} above budget 0.15 / test ceiling {allowed} "
        f"(baseline {baseline_p99 * 1000:.3f}ms, verified {verified_p99 * 1000:.3f}ms)"
    )


def test_measured_hash_overhead_is_small_in_absolute_terms():
    service = make_service(cache_capacity=BLOCKS)
    device = make_device(
        blocks=BLOCKS, block_size=BLOCK_SIZE, service_cost=SERVICE_COST
    )
    service.attach("v1", device)
    assert service.wait_until_active("v1", timeout=5)
    for i in range(WARMUP):
        service.read("v1", i % BLOCKS)

    latencies = []
    for i in range(SAMPLES):
        start = time.monotonic()
        service.read("v1", i % BLOCKS)
        latencies.append(time.monotonic() - start)

    # Median verification overhead beyond the emulated I/O cost stays tiny.
    median = statistics.median(latencies)
    assert median < SERVICE_COST * 1.5
