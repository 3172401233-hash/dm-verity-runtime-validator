"""Bounded primitives enforce real caps under all operations."""

import pytest

from dmverity_runtime import BoundedLRU, BoundedRing, BoundedStore, MemoryLimitError


def test_lru_eviction_order_and_clear():
    lru = BoundedLRU(3)
    for key in range(3):
        lru.put(key, key)
    lru.get(0)  # touch 0 so 1 becomes LRU
    lru.put(3, 3)

    assert 1 not in lru
    assert lru.keys() == [2, 0, 3]
    assert lru.evictions == 1
    assert lru.clear() == 3
    assert len(lru) == 0


def test_ring_drops_oldest_and_caps_size():
    ring = BoundedRing(3)
    for item in range(10):
        ring.append(item)
    assert ring.snapshot() == [7, 8, 9]
    assert ring.dropped == 7
    assert len(ring) == 3


def test_store_raises_at_hard_limit():
    store = BoundedStore(2)
    store.put("a", b"1")
    store.put("b", b"2")
    with pytest.raises(MemoryLimitError):
        store.put("c", b"3")
    assert len(store) == 2
    # Replacing an existing key stays within the bound.
    store.put("a", b"updated")
    assert store.get("a") == b"updated"
