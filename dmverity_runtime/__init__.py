"""Runtime integrity validation layer for remounting block devices.

Every read result is bound to the device generation that produced the data
and the immutable hash tree of that same generation. Stale completions, stale
cache entries and partially rebuilt hash trees can never attest a block.
"""

from .bounded import BoundedLRU, BoundedRing, BoundedStore
from .device import ReadCompletion, SimulatedBlockDevice
from .errors import (
    CorruptionError,
    DeviceIOError,
    IntegrityError,
    MemoryLimitError,
    RebuildGenerationStale,
    RetryExhaustedError,
    StaleGenerationError,
    TreeUnavailableError,
)
from .hashtree import FANOUT, HashTree, build_hash_tree
from .service import IntegrityService, ServiceConfig, VolumeMetrics
from .volume import VerifiedRead, Volume, VolumeState

__all__ = [
    "BoundedLRU",
    "BoundedRing",
    "BoundedStore",
    "ReadCompletion",
    "SimulatedBlockDevice",
    "IntegrityError",
    "CorruptionError",
    "DeviceIOError",
    "MemoryLimitError",
    "RebuildGenerationStale",
    "RetryExhaustedError",
    "StaleGenerationError",
    "TreeUnavailableError",
    "FANOUT",
    "HashTree",
    "build_hash_tree",
    "IntegrityService",
    "ServiceConfig",
    "VolumeMetrics",
    "Volume",
    "VolumeState",
    "VerifiedRead",
]
