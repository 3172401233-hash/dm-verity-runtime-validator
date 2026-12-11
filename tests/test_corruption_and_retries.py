"""Corruption must surface as an explicit error; retries must stay bounded."""

import pytest

from dmverity_runtime import (
    CorruptionError,
    RetryExhaustedError,
)

from .conftest import make_active_service


def test_transient_io_error_is_retried_and_read_succeeds():
    service, device = make_active_service(max_read_retries=2)
    device.inject_transient_error(10, count=1)

    data = service.read("v1", 10)

    assert data == bytes([10]) * 256
    metrics = service.metrics("v1")
    assert metrics.io_errors == 1
    assert metrics.retries == 1
    assert metrics.reads == 1


def test_repeated_io_errors_exhaust_budget_and_never_return_stale_data():
    service, device = make_active_service(max_read_retries=2)
    device.inject_transient_error(11, count=3)

    with pytest.raises(RetryExhaustedError):
        service.read("v1", 11)

    metrics = service.metrics("v1")
    assert metrics.io_errors == 3
    assert metrics.retries == 3
    assert metrics.retries <= 3  # hard bound: no unbounded retry loop
    assert metrics.reads == 0


def test_corrupt_block_raises_corruption_error_not_historical_bytes():
    service, device = make_active_service(max_read_retries=1)
    good = service.read("v1", 7)
    service.volume("v1").cache.clear()
    # Flip bits on the live device without rebuilding the tree.
    device.write(7, bytes(b ^ 0x01 for b in good))

    with pytest.raises(CorruptionError):
        service.read("v1", 7)

    metrics = service.metrics("v1")
    assert metrics.corruption >= 1
    assert any(
        sample["kind"] == "corruption"
        for sample in service.volume("v1").error_samples.snapshot()
    )


def test_permanent_bad_block_is_reported_even_under_retry():
    service, device = make_active_service(max_read_retries=3)
    device.inject_permanent_bad_block(9)

    with pytest.raises(CorruptionError):
        service.read("v1", 9)

    metrics = service.metrics("v1")
    assert metrics.corruption == 4  # one per attempt, never silently accepted


def test_inflight_cap_is_enforced_as_a_hard_bound():
    import threading

    service, device = make_active_service(
        max_inflight_reads=1, inflight_acquire_timeout=0.1
    )
    entered = threading.Event()
    release = threading.Event()

    original_read = device.read

    def gated_read(block, expected_generation=None):
        if block == 1:
            entered.set()
            release.wait(timeout=2)
        return original_read(block, expected_generation)

    device.read = gated_read

    holder = threading.Thread(target=lambda: service.read("v1", 1))
    holder.start()
    assert entered.wait(timeout=2)

    with pytest.raises(RetryExhaustedError):
        service.read("v1", 2)

    release.set()
    holder.join(timeout=2)
