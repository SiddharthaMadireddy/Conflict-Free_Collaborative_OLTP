"""Decomposed cell values and Last-Writer-Wins registers.

A relational cell is an independent :class:`LWWRegister` whose value converges
under HLC ordering with deterministic node-id tie-breaking. Concurrent writes to
disjoint columns therefore never clobber one another.
"""

from __future__ import annotations

import io
import struct
from enum import Enum
from typing import Any

from crdtengine.errors import ProtocolError
from crdtengine.types.hlc import HLC


class CellKind(Enum):
    STRING = "string"
    INT = "int"
    FLOAT = "float"
    BOOL = "bool"
    BYTES = "bytes"
    NULL = "null"


class CellValue:
    """A tagged cell value (typed union). Instance equality is structural."""

    __slots__ = ("kind", "value")

    def __init__(self, kind: CellKind, value: Any) -> None:
        object.__setattr__(self, "kind", kind)
        object.__setattr__(self, "value", value)

    # -- typed constructors ----------------------------------------------

    @classmethod
    def string(cls, value: str) -> "CellValue":
        return cls(CellKind.STRING, value)

    @classmethod
    def int(cls, value: int) -> "CellValue":
        return cls(CellKind.INT, value)

    @classmethod
    def float(cls, value: float) -> "CellValue":
        return cls(CellKind.FLOAT, value)

    @classmethod
    def bool(cls, value: bool) -> "CellValue":
        return cls(CellKind.BOOL, value)

    @classmethod
    def bytes(cls, value: bytes) -> "CellValue":
        return cls(CellKind.BYTES, value)

    @classmethod
    def null(cls) -> "CellValue":
        return cls(CellKind.NULL, None)

    @classmethod
    def coerce(cls, value: Any) -> "CellValue":
        """Best-effort coercion from a plain Python value."""
        if isinstance(value, CellValue):
            return value
        if value is None:
            return cls.null()
        if isinstance(value, str):
            return cls.string(value)
        if isinstance(value, bool):
            return cls.bool(value)
        if isinstance(value, int):
            return cls.int(value)
        if isinstance(value, float):
            return cls.float(value)
        if isinstance(value, bytes):
            return cls.bytes(value)
        raise TypeError(f"cannot coerce {type(value).__name__} to CellValue")

    # -- probing ---------------------------------------------------------

    def is_null(self) -> bool:
        return self.kind is CellKind.NULL

    def to_py(self) -> Any:
        """Materialize to a plain JSON-compatible Python value."""
        if self.kind is CellKind.NULL:
            return None
        return self.value

    # -- equality / hashing ----------------------------------------------

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CellValue):
            return NotImplemented
        if self.kind is not other.kind:
            return False
        if self.kind in (CellKind.FLOAT, CellKind.BYTES):
            return self.value == other.value
        return self.value == other.value

    def __hash__(self) -> int:
        return hash((self.kind, self.value))

    # -- wire format ------------------------------------------------------

    def to_wire(self) -> bytes:
        buf = io.BytesIO()
        write_value(buf, self)
        return buf.getvalue()

    @classmethod
    def from_wire(cls, raw: bytes) -> "CellValue":
        buf = io.BytesIO(raw)
        value = read_value(buf)
        if buf.tell() != len(raw):
            raise ProtocolError("trailing bytes in value payload")
        return value

    def __repr__(self) -> str:
        return f"CellValue({self.kind.value}, {self.value!r})"

    def canonical(self) -> str:
        """Deterministic textual form used in snapshot digests."""
        if self.kind is CellKind.STRING:
            return f"s:{self.value}"
        if self.kind is CellKind.INT:
            return f"i:{self.value}"
        if self.kind is CellKind.FLOAT:
            return f"f:{self.value!r}"
        if self.kind is CellKind.BOOL:
            return f"b:{1 if self.value else 0}"
        if self.kind is CellKind.BYTES:
            return f"x:{self.value.hex()}"
        return "n"


# ---------------------------------------------------------------------------
# value wire codec
# ---------------------------------------------------------------------------

_KIND_TAG = {
    CellKind.STRING: 0,
    CellKind.INT: 1,
    CellKind.FLOAT: 2,
    CellKind.BOOL: 3,
    CellKind.BYTES: 4,
    CellKind.NULL: 5,
}
_TAG_KIND = {v: k for k, v in _KIND_TAG.items()}


def write_value(out: io.BytesIO, value: CellValue) -> None:
    out.write(struct.pack(">B", _KIND_TAG[value.kind]))
    if value.kind is CellKind.STRING:
        encoded = value.value.encode("utf-8")
        out.write(struct.pack(">I", len(encoded)))
        out.write(encoded)
    elif value.kind is CellKind.INT:
        out.write(struct.pack(">q", value.value))
    elif value.kind is CellKind.FLOAT:
        out.write(struct.pack(">d", value.value))
    elif value.kind is CellKind.BOOL:
        out.write(struct.pack(">B", 1 if value.value else 0))
    elif value.kind is CellKind.BYTES:
        out.write(struct.pack(">I", len(value.value)))
        out.write(value.value)
    elif value.kind is CellKind.NULL:
        pass
    else:  # pragma: no cover - defensive
        raise ProtocolError(f"unknown cell kind {value.kind}")


def read_value(stream: io.BytesIO) -> CellValue:
    tag_buf = stream.read(1)
    if len(tag_buf) != 1:
        raise ProtocolError("truncated value kind")
    (tag,) = struct.unpack(">B", tag_buf)
    kind = _TAG_KIND.get(tag)
    if kind is None:
        raise ProtocolError(f"unknown value kind tag {tag}")
    if kind is CellKind.STRING:
        (length,) = struct.unpack(">I", _read_exact(stream, 4))
        raw = _read_exact(stream, length)
        try:
            return CellValue.string(raw.decode("utf-8"))
        except UnicodeDecodeError as exc:
            raise ProtocolError(f"invalid utf-8 string in value payload: {exc}") from exc
    if kind is CellKind.INT:
        (value,) = struct.unpack(">q", _read_exact(stream, 8))
        return CellValue.int(value)
    if kind is CellKind.FLOAT:
        (value,) = struct.unpack(">d", _read_exact(stream, 8))
        return CellValue.float(value)
    if kind is CellKind.BOOL:
        (flag,) = struct.unpack(">B", _read_exact(stream, 1))
        return CellValue.bool(bool(flag))
    if kind is CellKind.BYTES:
        (length,) = struct.unpack(">I", _read_exact(stream, 4))
        return CellValue.bytes(_read_exact(stream, length))
    return CellValue.null()


def _read_exact(stream: io.BytesIO, length: int) -> bytes:
    data = stream.read(length)
    if len(data) != length:
        raise ProtocolError("truncated value payload")
    return data


# ---------------------------------------------------------------------------
# LWW register
# ---------------------------------------------------------------------------


class LWWRegister:
    """An immutable Last-Writer-Wins register over :class:`CellValue`."""

    __slots__ = ("value", "timestamp")

    def __init__(self, value: CellValue, timestamp: HLC) -> None:
        object.__setattr__(self, "value", value)
        object.__setattr__(self, "timestamp", timestamp)

    def merge(self, other: "LWWRegister") -> "LWWRegister":
        """Return the winning register under HLC physical+logical ordering.

        The register with the higher ``(wall_time_ms, counter)`` wins. On an
        exact physical+logical tie the lexicographically smaller ``node_id``
        breaks the tie, so concurrent conflicting writers converge to the same
        value on every replica.
        """
        self_key = (self.timestamp.wall_time_ms, self.timestamp.counter)
        other_key = (other.timestamp.wall_time_ms, other.timestamp.counter)
        if other_key > self_key:
            return other
        if other_key < self_key:
            return self
        if other.timestamp.node_id < self.timestamp.node_id:
            return other
        return self

    def with_value(self, value: CellValue) -> "LWWRegister":
        return LWWRegister(value, self.timestamp)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, LWWRegister):
            return NotImplemented
        return self.value == other.value and self.timestamp == other.timestamp

    def __repr__(self) -> str:
        return f"LWWRegister({self.value!r}, {self.timestamp!r})"