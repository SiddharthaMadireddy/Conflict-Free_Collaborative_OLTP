"""Vector clocks for causal tracking and stability horizons.

A :class:`VectorClock` maps ``node_id -> highest observed sequence`` for that
node. Two clocks are ordered by component-wise comparison. The component-wise
*minimum* across a peer group yields the cluster **stability horizon**: every
operation causally prior to the horizon has been observed by every peer and is
therefore safe to garbage collect.
"""

from __future__ import annotations

import struct
from typing import Iterable, Iterator

from crdtengine.errors import ProtocolError


class VectorClock:
    """A mutable map of per-replica causal sequence boundaries."""

    __slots__ = ("_entries",)

    def __init__(self, entries: dict[str, int] | None = None) -> None:
        self._entries: dict[str, int] = dict(entries) if entries else {}

    # -- construction -----------------------------------------------------

    @classmethod
    def from_hlc(cls, wall_time_ms: int, counter: int, node_id: str) -> "VectorClock":
        vc = cls()
        vc._entries[node_id] = counter
        return vc

    def copy(self) -> "VectorClock":
        return VectorClock(dict(self._entries))

    @classmethod
    def single(cls, node_id: str, seq: int) -> "VectorClock":
        vc = cls()
        vc._entries[node_id] = seq
        return vc

    # -- access -----------------------------------------------------------

    def get(self, node_id: str) -> int:
        return self._entries.get(node_id, 0)

    def entries(self) -> dict[str, int]:
        """Read-only snapshot of the underlying entries."""
        return dict(self._entries)

    def __len__(self) -> int:
        return len(self._entries)

    def __bool__(self) -> bool:
        return bool(self._entries)

    def __iter__(self) -> Iterator[str]:
        return iter(self._entries)

    # -- mutation ---------------------------------------------------------

    def update(self, node_id: str, seq: int) -> None:
        """Advance the clock iff *seq* improves the observed boundary."""
        if seq < 0:
            raise ValueError(f"negative seq: {seq}")
        current = self._entries.get(node_id)
        if current is None or seq > current:
            self._entries[node_id] = seq

    def merge(self, other: "VectorClock") -> None:
        """Component-wise max with another clock (join)."""
        for node_id, seq in other._entries.items():
            self.update(node_id, seq)

    # -- comparisons ------------------------------------------------------

    def covers(self, other: "VectorClock") -> bool:
        """True iff this clock is at least as advanced as *other* everywhere.

        Presence is significant: a node that is absent from this clock has
        observed nothing from it, so a zero-sequence component of *other* is
        not automatically covered.
        """
        for node_id, seq in other._entries.items():
            if node_id not in self._entries:
                return False
            if self._entries[node_id] < seq:
                return False
        return True

    def happens_before(self, other: "VectorClock") -> bool:
        """Strict causal precedence: other covers this but is not equal."""
        return other.covers(self) and self != other

    def concurrent(self, other: "VectorClock") -> bool:
        """True iff neither clock covers the other."""
        return not self.covers(other) and not other.covers(self)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, VectorClock):
            return NotImplemented
        return self._entries == other._entries

    def __hash__(self) -> int:
        return hash(frozenset(self._entries.items()))

    # -- stability --------------------------------------------------------

    def component_min(self, others: Iterable["VectorClock"]) -> "VectorClock":
        """Component-wise minimum over ``[self, *others]``.

        Used to compute the stability horizon ``H = min_i V_i`` across peers.
        """
        result = VectorClock()
        others_list = list(others)

        union_nodes = set(self._entries)
        for vc in others_list:
            union_nodes.update(vc._entries)

        mins: dict[str, int] = {}
        for node_id in union_nodes:
            bound = self._entries.get(node_id, 0)
            for vc in others_list:
                bound = min(bound, vc._entries.get(node_id, 0))
            mins[node_id] = bound

        result._entries = mins
        return result

    # -- wire format ------------------------------------------------------

    def to_bytes(self) -> bytes:
        """Encode entries deterministically sorted by node id."""
        out = bytearray()
        out += struct.pack(">H", len(self._entries))
        for node_id in sorted(self._entries):
            encoded = node_id.encode("utf-8")
            if len(encoded) > 0xFFFF:
                raise ValueError(f"node id too long: {node_id!r}")
            out += struct.pack(">H", len(encoded))
            out += encoded
            out += struct.pack(">Q", self._entries[node_id])
        return bytes(out)

    @classmethod
    def from_bytes(cls, raw: bytes, offset: int = 0) -> tuple["VectorClock", int]:
        """Decode a vector clock; returns ``(clock, next_offset)``."""
        if len(raw) - offset < 2:
            raise ProtocolError("truncated vector clock header")
        (count,) = struct.unpack_from(">H", raw, offset)
        offset += 2
        vc = cls()
        for _ in range(count):
            if len(raw) - offset < 2:
                raise ProtocolError("truncated node id length")
            (nlen,) = struct.unpack_from(">H", raw, offset)
            offset += 2
            if offset + nlen + 8 > len(raw):
                raise ProtocolError("truncated node id / sequence")
            try:
                node_id = raw[offset : offset + nlen].decode("utf-8")
            except UnicodeDecodeError as exc:
                raise ProtocolError(f"invalid utf-8 node id in vector clock: {exc}") from exc
            offset += nlen
            (seq,) = struct.unpack_from(">Q", raw, offset)
            offset += 8
            vc._entries[node_id] = seq
        return vc, offset

    def __repr__(self) -> str:
        body = ", ".join(
            f"{node}:{seq}" for node, seq in sorted(self._entries.items())
        )
        return f"VectorClock({{{body}}})"