"""Multi-volume facade: independent per-volume state, shared hard bounds."""

from dataclasses import dataclass
import threading

from .volume import Volume, VolumeState


@dataclass(frozen=True)
class ServiceConfig:
    cache_capacity: int = 4096
    hash_page_capacity: int = 8192
    error_sample_capacity: int = 256
    max_inflight_reads: int = 256
    max_read_retries: int = 2
    rebuild_read_timeout: float = 5.0
    inflight_acquire_timeout: float = 5.0
    recovery_deadline: float = 5.0


@dataclass
class VolumeMetrics:
    volume: str
    state: VolumeState
    generation: int
    reads: int
    cache_hits: int
    retries: int
    stale_completions: int
    io_errors: int
    corruption: int
    rebuilds: int
    rebuild_failures: int
    rebuild_duration: float | None
    memory: dict


class IntegrityService:
    def __init__(self, config=None):
        self.config = config or ServiceConfig()
        self._volumes = {}
        self._lock = threading.Lock()

    def attach(self, name, device):
        with self._lock:
            if name in self._volumes:
                raise ValueError(f"volume {name!r} already attached")
            volume = Volume(name, device, self.config)
            self._volumes[name] = volume
        volume.start_initial_build()
        return volume

    def volume(self, name):
        return self._volumes[name]

    def names(self):
        with self._lock:
            return list(self._volumes)

    def read(self, name, block):
        return self._volumes[name].read(block)

    def read_verified(self, name, block):
        return self._volumes[name].read_verified(block)

    def remount(self, name, new_contents=None):
        return self._volumes[name].remount(new_contents)

    def wait_until_active(self, name, timeout=None):
        timeout = self.config.recovery_deadline if timeout is None else timeout
        return self._volumes[name].wait_for_tree(timeout)

    def metrics(self, name):
        volume = self._volumes[name]
        with volume._lock:
            snapshot = dict(volume.metrics)
            state = volume._state
            generation = volume._generation
            duration = volume.rebuild_duration()
        return VolumeMetrics(
            volume=name,
            state=state,
            generation=generation,
            reads=snapshot["reads"],
            cache_hits=snapshot["cache_hits"],
            retries=snapshot["retries"],
            stale_completions=snapshot["stale_completions"],
            io_errors=snapshot["io_errors"],
            corruption=snapshot["corruption"],
            rebuilds=snapshot["rebuilds"],
            rebuild_failures=snapshot["rebuild_failures"],
            rebuild_duration=duration,
            memory=volume.memory_usage(),
        )
