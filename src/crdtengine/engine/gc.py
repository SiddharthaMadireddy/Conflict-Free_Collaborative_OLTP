"""Stability tracking and tombstone garbage collection.

The stability horizon is the **component-wise minimum vector clock** across all
peers:

    H = min_i V_i

Any mutation or tombstone causally prior to ``H`` has been observed by every
peer and is therefore eligible for garbage collection.
"""

from __future__ import annotations

from crdtengine.engine.merge import RowMap
from crdtengine.types.vector_clock import VectorClock


class StabilityTracker:
    """Tracks the latest peer vector clocks and computes the horizon."""

    __slots__ = ("_peer_clocks",)

    def __init__(self, peer_clocks: dict[str, VectorClock] | None = None) -> None:
        self._peer_clocks: dict[str, VectorClock] = dict(peer_clocks or {})

    def update_peer_clock(self, peer_id: str, clock: VectorClock) -> None:
        if peer_id in self._peer_clocks:
            self._peer_clocks[peer_id].merge(clock)
        else:
            self._peer_clocks[peer_id] = clock.copy()

    def remove_peer(self, peer_id: str) -> None:
        self._peer_clocks.pop(peer_id, None)

    def peer_ids(self) -> list[str]:
        return sorted(self._peer_clocks)

    def peer_clocks(self) -> dict[str, VectorClock]:
        return {pid: vc.copy() for pid, vc in self._peer_clocks.items()}

    def stability_horizon(self) -> VectorClock:
        """Component-wise minimum over all tracked peer clocks.

        With no peers tracked the horizon is empty, which is the safe
        (no-op) default for garbage collection.
        """
        values = list(self._peer_clocks.values())
        if not values:
            return VectorClock()
        horizon = values[0].copy()
        for other in values[1:]:
            horizon = horizon.component_min([other])
        return horizon

    def is_stable(self, clock: VectorClock) -> bool:
        """True iff *clock* is strictly behind the stability horizon.

        A clock equal to the horizon has not yet been *fully* observed (its
        own boundary op may itself be unstable), so stability requires the
        horizon to strictly advanced past it.
        """
        horizon = self.stability_horizon()
        return horizon.covers(clock) and horizon != clock


class GarbageCollector:
    """Applies stability tracking to the storage engine."""

    __slots__ = ("tracker",)

    def __init__(self, tracker: StabilityTracker | None = None) -> None:
        self.tracker = tracker or StabilityTracker()

    def collect(self, engine) -> int:
        """Prune tombstones whose extremity is stable and return the count."""
        horizon = self.tracker.stability_horizon()
        return engine.prune_tombstones(horizon)

    def gc_eligible(self, rows: RowMap, horizon: VectorClock) -> list[tuple[str, str]]:
        """Rows safe to drop given a horizon (pure predicate for planning)."""
        return [
            key
            for key, row in rows.items()
            if not row.is_alive() and horizon.covers(row.row_clock())
        ]