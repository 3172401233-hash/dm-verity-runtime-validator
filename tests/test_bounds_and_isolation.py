"""Hard memory bounds and per-volume fault isolation."""

import pytest

from dmverity_runtime import TreeUnavailableError

from .conftest import make_active_service, make_device, make_service


def test_block_cache_never_exceeds_capacity():
    service, device = make_active_service(blocks=32, cache_capacity=4)
    volume = service.volume("v1")

    for block in range(32):
        service.read("v1", block)

    assert len(volume.cache) == 4
    assert volume.cache.capacity == 4
    assert volume.cache.evictions == 28
    assert volume.memory_usage()["cache_entries"] == 4


def test_error_sample_ring_has_hard_capacity():
    service, device = make_active_service(
        blocks=8, error_sample_capacity=5, max_read_retries=0
    )
    volume = service.volume("v1")
    for block in range(8):
        device.inject_transient_error(block, count=1)

    for block in range(8):
        with pytest.raises(Exception):
            service.read("v1", block)

    assert len(volume.error_samples) == 5
    assert volume.error_samples.capacity == 5


def test_hash_page_store_respects_hard_limit():
    service = make_service(hash_page_capacity=2)
    device = make_device(blocks=32)
    service.attach("v1", device)
    volume = service.volume("v1")
    volume.wait_for_tree(5)
    assert volume.state.value == "failed"
    usage = volume.memory_usage()
    assert usage["staging_hash_pages"] <= 2


def test_unaffected_volume_keeps_serving_during_rebuild_failure():
    service, device_a = make_active_service(volume="a", blocks=16)
    device_b = make_device(blocks=16)
    service.attach("b", device_b)
    assert service.wait_until_active("b", timeout=5)

    volume_a = service.volume("a")

    from dmverity_runtime import DeviceIOError

    class FailingDevice:
        failed_generation = device_a.generation + 1

        @property
        def blocks(self):
            return device_a.blocks

        def remount(self, new_contents=None):
            return device_a.remount(new_contents)

        def read(self, block, expected_generation=None):
            if expected_generation == self.failed_generation:
                raise DeviceIOError("rebuild medium error")
            return device_a.read(block, expected_generation)

    volume_a.device = FailingDevice()
    service.remount("a", [bytes([1]) * 256 for _ in range(16)])
    assert service.wait_until_active("a", timeout=2) is False
    assert volume_a.state.value == "failed"

    # Volume b is completely unaffected and serves verified reads.
    assert service.read("b", 6) == bytes([6]) * 256
    assert service.volume("b").state.value == "active"
    with pytest.raises(TreeUnavailableError):
        service.read("a", 0)


def test_each_volume_tracks_independent_generation_and_cache():
    service, device_a = make_active_service(volume="a", blocks=8)
    device_b = make_device(blocks=8)
    service.attach("b", device_b)
    service.wait_until_active("b", timeout=5)

    service.read("a", 0)
    service.read("b", 1)
    assert service.metrics("a").generation == 0
    assert service.metrics("b").generation == 0

    service.remount("a", [bytes([99]) * 256 for _ in range(8)])
    service.wait_until_active("a", timeout=5)

    assert service.metrics("a").generation == 1
    assert service.metrics("b").generation == 0
    assert service.read("a", 0) == bytes([99]) * 256
    assert service.read("b", 0) == bytes([0]) * 256
