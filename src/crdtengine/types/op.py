"""CRDT operations: the unit of replication and mutation."""

from __future__ import annotations

import io
import struct
from enum import Enum
from typing import Mapping

from crdtengine.errors import ProtocolError
from crdtengine.types.hlc import HLC
from crdtengine.types.value import CellValue, read_value, write_value

OP_WIRE_VERSION = 1


class OpType(Enum):
    INSERT = "INSERT"
    UPDATE = "UPDATE"
    DELETE = "DELETE"

    @property
    def tag(self) -> int:
        return _OP_TAG[self]

    @classmethod
    def from_tag(cls, tag: int) -> "OpType":
        try:
            return _TAG_OP[tag]
        except KeyError:
            raise ProtocolError(f"unknown op type tag {tag}") from None


_OP_TAG = {OpType.INSERT: 0, OpType.UPDATE: 1, OpType.DELETE: 2}
_TAG_OP = {v: k for k, v in _OP_TAG.items()}


class Op:
    """A single CRDT mutation: insert / update / delete on one row.

    ``timestamp`` is an :class:`~crdtengine.types.hlc.HLC` giving the operation a
    globally total, replica-independent ordering.
    """

    __slots__ = ("op_type", "table", "row_id", "data", "timestamp")

    def __init__(
        self,
        op_type: OpType,
        table: str,
        row_id: str,
        data: Mapping[str, CellValue] | None,
        timestamp: HLC,
    ) -> None:
        object.__setattr__(self, "op_type", op_type)
        object.__setattr__(self, "table", table)
        object.__setattr__(self, "row_id", row_id)
        object.__setattr__(self, "data", dict(data) if data else {})
        object.__setattr__(self, "timestamp", timestamp)

    # -- typed constructors ----------------------------------------------

    @classmethod
    def insert(
        cls,
        table: str,
        row_id: str,
        data: Mapping[str, CellValue] | None,
        timestamp: HLC,
    ) -> "Op":
        return cls(OpType.INSERT, table, row_id, data, timestamp)

    @classmethod
    def update(
        cls,
        table: str,
        row_id: str,
        data: Mapping[str, CellValue],
        timestamp: HLC,
    ) -> "Op":
        return cls(OpType.UPDATE, table, row_id, data, timestamp)

    @classmethod
    def delete(cls, table: str, row_id: str, timestamp: HLC) -> "Op":
        return cls(OpType.DELETE, table, row_id, {}, timestamp)

    # -- identity --------------------------------------------------------

    @property
    def node_id(self) -> str:
        return self.timestamp.node_id

    @property
    def op_id(self) -> str:
        """Unique, immutable operation identifier (node + logical counter)."""
        return f"{self.timestamp.node_id}:{self.timestamp.counter}"

    # -- wire format -----------------------------------------------------

    def to_wire(self) -> bytes:
        """Encode the operation as a self-contained byte payload."""
        out = io.BytesIO()
        out.write(struct.pack(">BB", OP_WIRE_VERSION, self.op_type.tag))
        _write_str(out, self.timestamp.node_id)
        out.write(self.timestamp.to_bytes())
        _write_str(out, self.table)
        _write_str(out, self.row_id)
        out.write(struct.pack(">H", len(self.data)))
        for col in sorted(self.data):
            _write_str(out, col)
            write_value(out, self.data[col])
        return out.getvalue()

    @classmethod
    def from_wire(cls, raw: bytes) -> "Op":
        stream = io.BytesIO(raw)
        head = _read_exact(stream, 2)
        (version, tag) = struct.unpack(">BB", head)
        if version != OP_WIRE_VERSION:
            raise ProtocolError(f"unsupported op wire version {version}")
        op_type = OpType.from_tag(tag)
        node_id = _read_str(stream)
        ts_raw = _read_exact(stream, 12)
        try:
            timestamp = HLC.from_bytes(ts_raw, node_id)
        except ValueError as exc:
            raise ProtocolError(f"invalid HLC in op payload: {exc}") from exc
        table = _read_str(stream)
        row_id = _read_str(stream)
        (count,) = struct.unpack(">H", _read_exact(stream, 2))
        data: dict[str, CellValue] = {}
        for _ in range(count):
            col = _read_str(stream)
            data[col] = read_value(stream)
        if stream.tell() != len(raw):
            raise ProtocolError("trailing bytes in op payload")
        return cls(op_type, table, row_id, data, timestamp)

    def __repr__(self) -> str:
        return (
            f"Op({self.op_type.value}, {self.table}/{self.row_id}, "
            f"ts={self.timestamp}, cols={sorted(self.data)})"
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Op):
            return NotImplemented
        return (
            self.op_type is other.op_type
            and self.table == other.table
            and self.row_id == other.row_id
            and self.data == other.data
            and self.timestamp == other.timestamp
        )


# ---------------------------------------------------------------------------
# shared little wire helpers
# ---------------------------------------------------------------------------


def _write_str(out: io.BytesIO, value: str) -> None:
    encoded = value.encode("utf-8")
    if len(encoded) > 0xFFFF:
        raise ValueError(f"string too long for wire ({len(encoded)} bytes)")
    out.write(struct.pack(">H", len(encoded)))
    out.write(encoded)


def _read_exact(stream: io.BytesIO, length: int) -> bytes:
    data = stream.read(length)
    if len(data) != length:
        raise ProtocolError("truncated op payload")
    return data


def _read_str(stream: io.BytesIO) -> str:
    (length,) = struct.unpack(">H", _read_exact(stream, 2))
    raw = _read_exact(stream, length)
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError(f"invalid utf-8 string in op payload: {exc}") from exc