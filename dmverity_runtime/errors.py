"""Explicit error taxonomy.

Integrity failures are never silent: callers always receive a specific error
instead of historical or unverified data.
"""


class IntegrityError(Exception):
    """Base class for every integrity-layer failure."""


class StaleGenerationError(IntegrityError):
    """A completion was served by an older device generation."""


class CorruptionError(IntegrityError):
    """Block data failed verification against the current hash tree."""


class DeviceIOError(IntegrityError):
    """The underlying device returned a transient or permanent I/O error."""


class RetryExhaustedError(IntegrityError):
    """Bounded retries were consumed without a verifiable result."""


class TreeUnavailableError(IntegrityError):
    """No complete hash tree exists for the current generation."""


class MemoryLimitError(IntegrityError):
    """A hard capacity bound was reached."""


class RebuildGenerationStale(IntegrityError):
    """A rebuild was superseded by a newer remount and must be discarded."""
