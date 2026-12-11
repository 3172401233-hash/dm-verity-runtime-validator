"""Old completions, old caches and old hash pages must never attest new blocks."""

import threading

import pytest

from dmverity_runtime import ReadCompletion

from .conftest import make_active_service


def test_cache_entries_are_generation_keyed_and_cleared():
    service, device = make_active_service(cache_capacity=16)
    volume = service.volume("v1")

    assert service.read("v1", 3) == bytes([3]) * 256
    assert len(volume.cache) == 1

    new_contents = [bytes([(block + 7) % 256]) * 256 for block in range(device.blocks)]
    service.remount("v1", new_contents)
    assert service.wait_until_active("v1", timeout=5)

    assert len(volume.cache) == 0, "remount must invalidate every cached block"
    assert service.read("v1", 3) == bytes([10]) * 256
    assert (0, 3) not in volume.cache
    assert (1, 3) in volume.cache


def test_old_device_completion_is_rejected_then_new_block_verified():
    service, device = make_active_service(
        cache_capacity=8, max_read_retries=3, rebuild_read_timeout=5
    )
    volume = service.volume("v1")
    old_data = service.read("v1", 4)

    # Gate A holds the user read inside the device until after the remount, so
    # its completion is stamped by the old generation. Gate B parks the rebuild
    # at block 4 until that stale completion has been fenced, proving retries
    # cannot populate or trust the incomplete new tree.
    user_read_entered = threading.Event()
    allow_stale_completion = threading.Event()
    rebuild_at_block4 = threading.Event()
    allow_rebuild = threading.Event()
    stale_snapshot = list(device._contents)
    stale_generation = device.generation
    rebuild_generation = stale_generation + 1

    class GatedDevice:
        def __init__(self):
            self.stale_delivered = False

        @property
        def blocks(self):
            return device.blocks

        def remount(self, new_contents=None):
            return device.remount(new_contents)

        def read(self, block, expected_generation=None):
            if (
                block == 4
                and expected_generation == stale_generation
                and not self.stale_delivered
            ):
                self.stale_delivered = True
                user_read_entered.set()
                allow_stale_completion.wait(timeout=5)
                return ReadCompletion(
                    generation=stale_generation,
                    block=block,
                    data=stale_snapshot[block],
                    issued_at=0.0,
                    completed_at=0.0,
                )
            if block == 4 and expected_generation == rebuild_generation:
                rebuild_at_block4.set()
                allow_rebuild.wait(timeout=5)
            return device.read(block, expected_generation)

    volume.device = GatedDevice()
    volume.cache.clear()

    results, errors = {}, []

    def reader():
        try:
            results["data"] = service.read("v1", 4)
        except Exception as exc:  # pragma: no cover - diagnostic path
            errors.append(exc)

    thread = threading.Thread(target=reader)
    thread.start()
    assert user_read_entered.wait(timeout=2)

    new_contents = [bytes([(block + 1) % 256]) * 256 for block in range(device.blocks)]
    service.remount("v1", new_contents)
    assert rebuild_at_block4.wait(timeout=2)
    assert volume.state.value == "rebuilding"

    allow_stale_completion.set()
    # The stale completion cannot attest the current generation; the loop must
    # wait for the new tree instead of delivering historical content.
    thread.join(timeout=0.5)
    assert thread.is_alive()
    assert "data" not in results

    allow_rebuild.set()
    assert service.wait_until_active("v1", timeout=5)
    thread.join(timeout=5)

    assert errors == []
    assert "data" in results
    assert results["data"] != old_data
    assert results["data"] == bytes([5]) * 256
    metrics = service.metrics("v1")
    assert metrics.stale_completions >= 1
    assert any(
        sample["kind"] == "stale_completion"
        for sample in volume.error_samples.snapshot()
    )


def test_published_hash_tree_is_immutable_and_generation_bound():
    service, device = make_active_service()
    volume = service.volume("v1")
    old_tree = volume.tree
    old_root = old_tree.root_digest

    new_contents = [bytes([255 - (block % 256)]) * 256 for block in range(device.blocks)]
    service.remount("v1", new_contents)
    assert service.wait_until_active("v1", timeout=5)

    new_tree = volume.tree
    assert new_tree.generation == old_tree.generation + 1
    assert new_tree.root_digest != old_root
    with pytest.raises(Exception):
        old_tree.verify_block(0, new_contents[0])


def test_concurrent_remount_never_returns_historical_content():
    service, device = make_active_service(blocks=32, max_read_retries=4)
    stop = threading.Event()
    bad_results = []
    generation_truth = {}
    truth_lock = threading.Lock()

    with truth_lock:
        generation_truth[device.generation] = list(device._contents)

    def reader():
        while not stop.is_set():
            block = 0
            try:
                result = service.read_verified("v1", block)
                with truth_lock:
                    expected = generation_truth[result.generation][block]
                if result.data != expected:
                    bad_results.append(
                        (result.generation, result.data[:4], expected[:4])
                    )
            except Exception:
                # Tree unavailable while rebuilding is acceptable; stale data is not.
                pass

    def remounter():
        for gen in range(1, 6):
            contents = [
                bytes([(block + gen) % 256]) * 256
                for block in range(device.blocks)
            ]
            with truth_lock:
                generation_truth[gen] = contents
            service.remount("v1", contents)
            service.wait_until_active("v1", timeout=5)
        stop.set()

    threads = [threading.Thread(target=reader) for _ in range(4)]
    for thread in threads:
        thread.start()
    remount_thread = threading.Thread(target=remounter)
    remount_thread.start()
    remount_thread.join(timeout=10)
    stop.set()
    for thread in threads:
        thread.join(timeout=5)

    assert bad_results == []
