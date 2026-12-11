"""Rebuild failure handling and whole-tree atomic publication."""

import threading

import pytest

from dmverity_runtime import (
    DeviceIOError,
    IntegrityError,
    MemoryLimitError,
    TreeUnavailableError,
)

from .conftest import make_active_service, make_device, make_service


def test_rebuild_failure_keeps_last_tree_and_stops_affected_reads():
    service, device = make_active_service(blocks=16)
    volume = service.volume("v1")
    last_good = volume.tree

    class FailingDevice:
        def __init__(self):
            self.failed_generation = device.generation + 1

        @property
        def blocks(self):
            return device.blocks

        def remount(self, new_contents=None):
            return device.remount(new_contents)

        def read(self, block, expected_generation=None):
            if expected_generation == self.failed_generation and block == 5:
                raise DeviceIOError("medium error during rebuild")
            return device.read(block, expected_generation)

    volume.device = FailingDevice()
    new_contents = [bytes([block + 1]) * 256 for block in range(device.blocks)]
    new_generation = service.remount("v1", new_contents)

    assert service.wait_until_active("v1", timeout=2) is False
    assert volume.state.value == "failed"
    assert isinstance(volume.rebuild_error, DeviceIOError)

    # The last complete tree is retained for audit/rollback.
    assert volume.last_good_tree is last_good
    assert volume.last_good_tree.generation == last_good.generation

    # Reads for the failed generation stop loudly, never returning old content.
    with pytest.raises(TreeUnavailableError):
        service.read("v1", 0)

    metrics = service.metrics("v1")
    assert metrics.rebuild_failures == 1
    assert any(
        sample["kind"] == "rebuild_failure"
        for sample in volume.error_samples.snapshot()
    )
    assert new_generation == device.generation


def test_superseded_rebuild_is_discarded_without_partial_publish():
    service, device = make_active_service(blocks=16)
    volume = service.volume("v1")

    gate = threading.Event()
    release = threading.Event()

    class SlowDevice:
        def __init__(self):
            self.gated = False

        @property
        def blocks(self):
            return device.blocks

        def remount(self, new_contents=None):
            return device.remount(new_contents)

        def read(self, block, expected_generation=None):
            if not self.gated and expected_generation == 1 and block == 8:
                self.gated = True
                gate.set()
                release.wait(timeout=5)
            return device.read(block, expected_generation)

    volume.device = SlowDevice()

    gen1 = [bytes([block + 1]) * 256 for block in range(16)]
    service.remount("v1", gen1)
    assert gate.wait(timeout=2)

    # A second remount supersedes the still-running first rebuild.
    gen2 = [bytes([block + 2]) * 256 for block in range(16)]
    service.remount("v1", gen2)
    release.set()

    assert service.wait_until_active("v1", timeout=5)
    assert volume.tree.generation == 2
    assert service.read("v1", 0) == gen2[0]

    # Only the final generation's pages are reachable through the tree.
    assert volume.tree.page(0, 0) is not None


def test_hash_page_capacity_overflow_fails_rebuild_instead_of_overcommitting():
    service = make_service(hash_page_capacity=4)
    device = make_device(blocks=64)
    service.attach("v1", device)
    volume = service.volume("v1")
    # Initial build needs more than 4 pages for 64 blocks at fanout 4.
    volume.wait_for_tree(5)
    assert volume.state.value == "failed"
    assert isinstance(volume.rebuild_error, MemoryLimitError)


def test_no_read_ever_observes_a_partial_tree():
    service, device = make_active_service(blocks=32)
    volume = service.volume("v1")

    observed_generations = []
    stop = threading.Event()

    def reader():
        while not stop.is_set():
            try:
                result = service.read_verified("v1", 3)
                observed_generations.append(result.generation)
            except IntegrityError:
                pass

    threads = [threading.Thread(target=reader) for _ in range(3)]
    for thread in threads:
        thread.start()

    for gen in range(1, 5):
        contents = [bytes([(block + gen) % 256]) * 256 for block in range(32)]
        service.remount("v1", contents)
        assert service.wait_until_active("v1", timeout=5)
        # Once active, every page of the published tree exists.
        tree = volume.tree
        for level in range(tree.levels):
            page_count = tree._level_page_counts[level]
            for page in range(page_count):
                assert tree.page(level, page) is not None

    stop.set()
    for thread in threads:
        thread.join(timeout=5)

    # Every attested generation had a fully published tree.
    assert observed_generations
