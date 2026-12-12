"""Hybrid Logical Clock (HLC).

Combines physical wall time, a per-replica logical counter, and the replica
node id. The comparison key is the triple ``(wall_time_ms, counter, node_id)``
giving a strict total order across the whole cluster:

    HLC_A < HLC_B  <=>  T_A < T_B
                    | (T_A == T_B and C_A < C_B)
                    | (T_A == T_B and C_A == C_B and Node_A < Node_B)

Instances are immutable: ``increment`` / ``update_with`` / ``now`` return new
values. This makes accidental clock corruption impossible and keeps the type
safe for concurrent use.
"""

from __future__ import annotations

import struct
import time
from enum import Enum
from functools import total_ordering

from crdtengine.errors import ClockDriftError

#: Default physical clock drift budget (60s) shared cluster-wide.
MAX_DRIFT_MS = 60_000


def wall_now_ms() -> int:
    """Current wall-clock time in milliseconds since the Unix epoch."""
    return int(time.time() * 1000)


class DriftStatus(Enum):
    """Result of comparing a remote HLC against local physical time."""

    OK = "ok"
    REMOTE_AHEAD = "remote_ahead"


@total_ordering
class HLC:
    """Immutable hybrid logical clock value.

    Parameters
    ----------
    wall_time_ms:
        Physical component; milliseconds since the Unix epoch.
    counter:
        Logical component; strictly monotonic per replica within a wall tick.
    node_id:
        Globally unique replica identifier (e.g. a UUID string).
    """

    __slots__ = ("wall_time_ms", "counter", "node_id")

    def __init__(self, wall_time_ms: int, counter: int, node_id: str) -> None:
        if wall_time_ms < 0:
            raise ValueError(f"negative wall_time_ms: {wall_time_ms}")
        if counter < 0:
            raise ValueError(f"negative counter: {counter}")
        object.__setattr__(self, "wall_time_ms", int(wall_time_ms))
        object.__setattr__(self, "counter", int(counter))
        object.__setattr__(self, "node_id", node_id)

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("HLC is immutable; create a new instance instead", name)

    # -- constructors -----------------------------------------------------

    @classmethod
    def now(cls, node_id: str) -> "HLC":
        """Current physical time with a zero logical counter."""
        return cls(wall_now_ms(), 0, node_id)

    @classmethod
    def zero(cls, node_id: str) -> "HLC":
        """Lowest possible timestamp for a replica."""
        return cls(0, 0, node_id)

    @classmethod
    def at(cls, wall_time_ms: int, node_id: str) -> "HLC":
        """A timestamp at a specific physical time with counter zero."""
        return cls(wall_time_ms, 0, node_id)

    # -- progression ------------------------------------------------------

    def increment(self, now_ms: int | None = None) -> "HLC":
        """Advance this clock for a local event, returning a new HLC.

        The logical counter is **strictly monotonic per replica**: it never
        resets even when the wall clock advances. This makes counter-based
        vector-clock watermarks sound for delta replication — a peer that has
        observed counter ``N`` for a replica provably observed every event with
        counter ``<= N`` from that replica.
        """
        if now_ms is None:
            now_ms = wall_now_ms()
        wall = max(now_ms, self.wall_time_ms)
        return HLC(wall, self.counter + 1, self.node_id)

    def update_with(self, remote: "HLC") -> "HLC":
        """Merge a remote timestamp into this clock, returning a new HLC."""
        wall = max(self.wall_time_ms, remote.wall_time_ms)
        counter = max(self.counter, remote.counter) + 1
        return HLC(wall, counter, self.node_id)

    # -- drift policy -----------------------------------------------------

    def drift_against(self, remote: "HLC", max_drift_ms: int = MAX_DRIFT_MS) -> DriftStatus:
        """Check whether *remote* violates the physical drift budget."""
        if remote.wall_time_ms > self.wall_time_ms + max_drift_ms:
            return DriftStatus.REMOTE_AHEAD
        return DriftStatus.OK

    def ensure_drift_ok(self, remote: "HLC", max_drift_ms: int = MAX_DRIFT_MS) -> None:
        """Raise :class:`ClockDriftError` when *remote* exceeds the budget."""
        if self.drift_against(remote, max_drift_ms) is DriftStatus.REMOTE_AHEAD:
            drift_ms = remote.wall_time_ms - self.wall_time_ms
            raise ClockDriftError(drift_ms, max_drift_ms=max_drift_ms)

    # -- ordering ---------------------------------------------------------

    def _key(self) -> tuple[int, int, str]:
        return (self.wall_time_ms, self.counter, self.node_id)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, HLC):
            return NotImplemented
        return self._key() == other._key()

    def __lt__(self, other: "HLC") -> bool:
        return self._key() < other._key()

    def __hash__(self) -> int:
        return hash(self._key())

    # -- wire format ------------------------------------------------------

    def to_bytes(self) -> bytes:
        """Encode as ``[wall_time_ms u64 BE][counter u32 BE]``."""
        return struct.pack(">QI", self.wall_time_ms, self.counter)

    @classmethod
    def from_bytes(cls, raw: bytes, node_id: str) -> "HLC":
        if len(raw) != 12:
            raise ValueError(f"HLC wire length must be 12, got {len(raw)}")
        wall, counter = struct.unpack(">QI", raw)
        return cls(wall, counter, node_id)

    def __repr__(self) -> str:
        return f"HLC(wall={self.wall_time_ms}, counter={self.counter}, node={self.node_id!r})"

    def __str__(self) -> str:
        return f"{self.node_id}:{self.wall_time_ms}:{self.counter}"