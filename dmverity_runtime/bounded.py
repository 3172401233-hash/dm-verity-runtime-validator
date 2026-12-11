"""Hard, thread-safe memory bounds.

Every structure that can grow under request pressure has an explicit capacity
and never exceeds it: block cache, hash-page stores, error sample rings and
the in-flight request semaphore live elsewhere but rely on the same caps.
"""

from collections import OrderedDict, deque
import threading

from .errors import MemoryLimitError


class BoundedLRU:
    """LRU cache with a hard entry cap and deterministic eviction."""

    def __init__(self, capacity, item_size=1, name="bounded-lru"):
        if capacity < 1:
            raise ValueError("capacity must be positive")
        self._capacity = capacity
        self._item_size = item_size
        self._data = OrderedDict()
        self._lock = threading.Lock()
        self.name = name
        self.evictions = 0

    @property
    def capacity(self):
        return self._capacity

    def get(self, key, default=None):
        with self._lock:
            if key not in self._data:
                return default
            self._data.move_to_end(key)
            return self._data[key]

    def put(self, key, value):
        with self._lock:
            if key in self._data:
                self._data.move_to_end(key)
                self._data[key] = value
                return
            if len(self._data) >= self._capacity:
                self._data.popitem(last=False)
                self.evictions += 1
            self._data[key] = value

    def discard(self, key):
        with self._lock:
            return self._data.pop(key, None) is not None

    def clear(self):
        with self._lock:
            count = len(self._data)
            self._data.clear()
            return count

    def __contains__(self, key):
        with self._lock:
            return key in self._data

    def __len__(self):
        with self._lock:
            return len(self._data)

    def keys(self):
        with self._lock:
            return list(self._data.keys())

    @property
    def bytes_used(self):
        with self._lock:
            return len(self._data) * self._item_size


class BoundedRing:
    """Fixed-capacity ring buffer for error samples; oldest entries drop."""

    def __init__(self, capacity, name="bounded-ring"):
        if capacity < 1:
            raise ValueError("capacity must be positive")
        self._capacity = capacity
        self._data = deque(maxlen=capacity)
        self._lock = threading.Lock()
        self.name = name
        self.dropped = 0

    def append(self, item):
        with self._lock:
            if len(self._data) == self._capacity:
                self.dropped += 1
            self._data.append(item)

    def snapshot(self):
        with self._lock:
            return list(self._data)

    def __len__(self):
        with self._lock:
            return len(self._data)

    @property
    def capacity(self):
        return self._capacity


class BoundedStore:
    """Hard-capped key/value store (hash pages). Overflow fails loudly."""

    def __init__(self, capacity, name="bounded-store"):
        if capacity < 1:
            raise ValueError("capacity must be positive")
        self._capacity = capacity
        self._data = {}
        self._lock = threading.Lock()
        self.name = name

    @property
    def capacity(self):
        return self._capacity

    def put(self, key, value):
        with self._lock:
            if key not in self._data and len(self._data) >= self._capacity:
                raise MemoryLimitError(
                    f"{self.name} reached hard limit of {self._capacity} entries"
                )
            self._data[key] = value

    def get(self, key):
        with self._lock:
            return self._data[key]

    def maybe_get(self, key, default=None):
        with self._lock:
            return self._data.get(key, default)

    def discard(self, key):
        with self._lock:
            return self._data.pop(key, None) is not None

    def discard_if(self, predicate):
        """Discard every key matching predicate; returns the removed count."""
        with self._lock:
            doomed = [key for key in self._data if predicate(key)]
            for key in doomed:
                del self._data[key]
            return len(doomed)

    def __contains__(self, key):
        with self._lock:
            return key in self._data

    def __len__(self):
        with self._lock:
            return len(self._data)

    @property
    def bytes_used(self):
        with self._lock:
            return sum(len(v) for v in self._data.values())
