"""Domain error hierarchy for the CRDT relational engine.

Every failure mode in the system maps to a typed exception descending from
:class:`CrdtError`. Callers are expected to catch the narrowest type; internal
code never relies on bare ``Exception`` handlers unless guarding I/O.

Error taxonomy
==============
* :class:`ClockDriftError`   -- a remote HLC wall clock exceeds the drift budget
* :class:`SchemaError`        -- invalid table / column / FK declarations
* :class:`ConstraintViolationError` -- a relational invariant cannot hold
* :class:`StorageError`       -- substrate (SQLite / WAL) failures
* :class:`WalCorruptionError` -- CRC32 or framing violation in the WAL
* :class:`ProtocolError`      -- malformed or out-of-spec wire messages
* :class:`AuthError`          -- signature verification / key material failures
"""


class CrdtError(Exception):
    """Base class for all engine domain errors."""

    __slots__ = ()


class ClockDriftError(CrdtError):
    """Raised when a remote op's wall time exceeds the local clock + budget."""

    __slots__ = ("drift_ms", "max_drift_ms")

    def __init__(self, drift_ms: int, *, max_drift_ms: int) -> None:
        self.drift_ms = drift_ms
        self.max_drift_ms = max_drift_ms
        super().__init__(
            f"clock drift {drift_ms}ms exceeds limit {max_drift_ms}ms"
        )


class SchemaError(CrdtError):
    """Raised for invalid schema declarations."""

    __slots__ = ()


class ConstraintViolationError(CrdtError):
    """Raised when a relational invariant cannot be satisfied."""

    __slots__ = ()


class StorageError(CrdtError):
    """Base class for storage substrate failures."""

    __slots__ = ()


class WalCorruptionError(StorageError):
    """Raised when a WAL frame fails CRC32 verification or framing checks."""

    __slots__ = ("record_index", "reason")

    def __init__(self, reason: str, record_index: int | None = None) -> None:
        self.record_index = record_index
        self.reason = reason
        if record_index is None:
            super().__init__(f"corrupt WAL: {reason}")
        else:
            super().__init__(f"corrupt WAL at record {record_index}: {reason}")


class ProtocolError(CrdtError):
    """Raised for malformed or out-of-spec wire messages."""

    __slots__ = ()


class AuthError(CrdtError):
    """Raised when cryptographic material or signatures are invalid."""

    __slots__ = ()