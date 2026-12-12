"""Decomposed CRDT row representation.

Rather than whole-row last-writer-wins replacement, a relational row is
decomposed into:

* ``table`` / ``row_id`` -- identity (row_id is a time-sortable UUIDv7 by
  default),
* ``existence``        -- an OR-set style add-wins/remove-wins marker,
* ``columns``          -- ``column_name -> LWWRegister<CellValue>`` so that
  concurrent updates to disjoint columns merge without data loss.
"""

from __future__ import annotations

import io
import struct
from typing import Mapping

from crdtengine.errors import ProtocolError
from crdtengine.types.hlc import HLC
from crdtengine.types.vector_clock import VectorClock
from crdtengine.types.value import CellValue, LWWRegister, read_value, write_value

#: Marker placed in FKs that become NULL under an orphan-quarantine policy.
NULL_SENTINEL = "__NULL__"


class CRDTExistence:
    """Add-wins / remove-wins existence marker keyed by HLC ordering."""

    __slots__ = ("alive", "timestamp")

    def __init__(self, alive: bool, timestamp: HLC) -> None:
        object.__setattr__(self, "alive", bool(alive))
        object.__setattr__(self, "timestamp", timestamp)

    @classmethod
    def alive_at(cls, timestamp: HLC) -> "CRDTExistence":
        return cls(True, timestamp)

    @classmethod
    def tombstone_at(cls, timestamp: HLC) -> "CRDTExistence":
        return cls(False, timestamp)

    def merge(self, other: "CRDTExistence") -> "CRDTExistence":
        """Existence is a single LWW register: the larger HLC decides."""
        register = LWWRegister(
            CellValue.bool(self.alive),
            self.timestamp,
        )
        winner = register.merge(
            LWWRegister(CellValue.bool(other.alive), other.timestamp)
        )
        return CRDTExistence(winner.value.value, winner.timestamp)

    def clone(self) -> "CRDTExistence":
        return CRDTExistence(self.alive, self.timestamp)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CRDTExistence):
            return NotImplemented
        return self.alive == other.alive and self.timestamp == other.timestamp

    def __repr__(self) -> str:
        state = "alive" if self.alive else "tombstone"
        return f"CRDTExistence({state}, {self.timestamp})"


class CRDTRow:
    """A decomposed relational row with per-column LWW registers."""

    __slots__ = ("row_id", "table", "existence", "columns", "synthetic")

    def __init__(
        self,
        row_id: str,
        table: str,
        existence: CRDTExistence,
        columns: Mapping[str, LWWRegister] | None = None,
        synthetic: bool = False,
    ) -> None:
        object.__setattr__(self, "row_id", row_id)
        object.__setattr__(self, "table", table)
        object.__setattr__(self, "existence", existence)
        object.__setattr__(self, "columns", dict(columns) if columns else {})
        object.__setattr__(self, "synthetic", bool(synthetic))

    # -- construction ----------------------------------------------------

    @classmethod
    def new(cls, table: str, row_id: str, timestamp: HLC) -> "CRDTRow":
        return cls(row_id, table, CRDTExistence.alive_at(timestamp))

    def clone(self) -> "CRDTRow":
        return CRDTRow(
            self.row_id,
            self.table,
            self.existence.clone(),
            {col: LWWRegister(reg.value, reg.timestamp) for col, reg in self.columns.items()},
            self.synthetic,
        )

    # -- probing ---------------------------------------------------------

    def is_alive(self) -> bool:
        return self.existence.alive

    def max_hlc(self) -> HLC:
        """The maximum HLC attached to any component of this row.

        This is the watermark a peer must cross before this row's state delta
        can be considered observed.
        """
        best = self.existence.timestamp
        for reg in self.columns.values():
            if reg.timestamp > best:
                best = reg.timestamp
        return best

    def row_clock(self) -> VectorClock:
        """A single-replica clock capturing this row's highest boundary."""
        best = self.max_hlc()
        return VectorClock.single(best.node_id, best.counter)

    def column(self, name: str) -> CellValue | None:
        reg = self.columns.get(name)
        return reg.value if reg is not None else None

    # -- mutation (only for constructing new snapshots) ------------------

    def set_column(self, name: str, value: CellValue, timestamp: HLC) -> None:
        current = self.columns.get(name)
        if current is None:
            self.columns[name] = LWWRegister(value, timestamp)
        else:
            winner = current.merge(LWWRegister(value, timestamp))
            self.columns[name] = winner

    def tombstone(self, timestamp: HLC) -> None:
        self.existence = self.existence.merge(CRDTExistence.tombstone_at(timestamp))

    def revive(self, timestamp: HLC) -> None:
        self.existence = self.existence.merge(CRDTExistence.alive_at(timestamp))

    # -- merge -----------------------------------------------------------

    def merge(self, other: "CRDTRow") -> None:
        """Idempotent merge of two decompositions of the same row."""
        self.existence = self.existence.merge(other.existence)
        for col, reg in other.columns.items():
            current = self.columns.get(col)
            self.columns[col] = reg if current is None else current.merge(reg)
        if other.synthetic:
            object.__setattr__(self, "synthetic", True)

    # -- materialization -------------------------------------------------

    def materialize(self) -> dict[str, object]:
        """Plain Python values for all columns (only meaningful when alive)."""
        return {col: reg.value.to_py() for col, reg in self.columns.items()}

    def __repr__(self) -> str:
        return (
            f"CRDTRow({self.table}/{self.row_id}, "
            f"alive={self.is_alive()}, cols={len(self.columns)})"
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CRDTRow):
            return NotImplemented
        return (
            self.row_id == other.row_id
            and self.table == other.table
            and self.existence == other.existence
            and self.columns == other.columns
            and self.synthetic == other.synthetic
        )


# ---------------------------------------------------------------------------
# row wire format (used by the storage substrate for durability)
# ---------------------------------------------------------------------------

ROW_WIRE_VERSION = 1


def write_hlc(out: io.BytesIO, ts: HLC) -> None:
    _write_row_str(out, ts.node_id)
    out.write(ts.to_bytes())


def read_hlc(stream: io.BytesIO) -> HLC:
    node_id = _read_row_str(stream)
    ts_raw = _read_row_exact(stream, 12)
    try:
        return HLC.from_bytes(ts_raw, node_id)
    except ValueError as exc:
        raise ProtocolError(f"invalid HLC in row payload: {exc}") from exc


def row_to_wire(row: CRDTRow) -> bytes:
    out = io.BytesIO()
    out.write(struct.pack(">BB", ROW_WIRE_VERSION, 1 if row.synthetic else 0))
    out.write(struct.pack(">B", 1 if row.existence.alive else 0))
    write_hlc(out, row.existence.timestamp)
    _write_row_str(out, row.table)
    _write_row_str(out, row.row_id)
    out.write(struct.pack(">H", len(row.columns)))
    for col in sorted(row.columns):
        _write_row_str(out, col)
        reg = row.columns[col]
        write_value(out, reg.value)
        write_hlc(out, reg.timestamp)
    return out.getvalue()


def row_from_wire(raw: bytes) -> CRDTRow:
    stream = io.BytesIO(raw)
    head = _read_row_exact(stream, 2)
    (version, synthetic_flag) = struct.unpack(">BB", head)
    if version != ROW_WIRE_VERSION:
        raise ProtocolError(f"unsupported row wire version {version}")
    (alive,) = struct.unpack(">B", _read_row_exact(stream, 1))
    existence = CRDTExistence(bool(alive), read_hlc(stream))
    table = _read_row_str(stream)
    row_id = _read_row_str(stream)
    (count,) = struct.unpack(">H", _read_row_exact(stream, 2))
    columns: dict[str, LWWRegister] = {}
    for _ in range(count):
        col = _read_row_str(stream)
        value = read_value(stream)
        ts = read_hlc(stream)
        columns[col] = LWWRegister(value, ts)
    if stream.tell() != len(raw):
        raise ProtocolError("trailing bytes in row payload")
    return CRDTRow(row_id, table, existence, columns, bool(synthetic_flag))


def _write_row_str(out: io.BytesIO, value: str) -> None:
    encoded = value.encode("utf-8")
    if len(encoded) > 0xFFFF:
        raise ValueError(f"string too long for wire ({len(encoded)} bytes)")
    out.write(struct.pack(">H", len(encoded)))
    out.write(encoded)


def _read_row_exact(stream: io.BytesIO, length: int) -> bytes:
    data = stream.read(length)
    if len(data) != length:
        raise ProtocolError("truncated row payload")
    return data


def _read_row_str(stream: io.BytesIO) -> str:
    (length,) = struct.unpack(">H", _read_row_exact(stream, 2))
    raw = _read_row_exact(stream, length)
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError(f"invalid utf-8 string in row payload: {exc}") from exc