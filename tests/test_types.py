"""Low-level type tests: HLC, vector clocks, values, rows, ops."""

from __future__ import annotations

import pytest

from crdtengine.errors import ClockDriftError, ProtocolError
from crdtengine.types.hlc import HLC, MAX_DRIFT_MS, DriftStatus
from crdtengine.types.op import Op, OpType
from crdtengine.types.row import (
    CRDTExistence,
    CRDTRow,
    row_from_wire,
    row_to_wire,
)
from crdtengine.types.value import CellKind, CellValue, LWWRegister
from crdtengine.types.vector_clock import VectorClock


# ---------------------------------------------------------------------------
# HLC
# ---------------------------------------------------------------------------


class TestHLC:
    def test_total_order(self):
        assert HLC(100, 0, "a") == HLC(100, 0, "a")
        assert HLC(100, 1, "zz") > HLC(100, 0, "zz")
        assert HLC(100, 0, "b") > HLC(100, 0, "a")
        assert HLC(101, 0, "a") > HLC(100, 99, "zz")
        assert HLC(100, 0, "a") < HLC(100, 1, "a")

    def test_increment_counter_monotonic(self):
        c = HLC(100, 0, "n")
        assert c.increment(100) == HLC(100, 1, "n")
        # The counter never resets, even when wall time advances.
        assert c.increment(101) == HLC(101, 1, "n")
        assert c.increment(100).increment(102).counter == 2

    def test_update_with_remote(self):
        local = HLC(100, 0, "local")
        remote = HLC(99, 7, "remote")
        assert local.update_with(remote).wall_time_ms == 100
        assert local.update_with(remote).counter == 8
        remote_ahead = HLC(200, 3, "remote")
        merged = local.update_with(remote_ahead)
        assert merged.wall_time_ms == 200
        assert merged.counter == 4  # max(0, 3) + 1
        assert merged.node_id == "local"

    def test_drift_gate(self):
        now = HLC(1_000_000, 0, "local")
        assert (
            now.drift_against(HLC(1_000_000 + MAX_DRIFT_MS + 1, 0, "r"))
            is DriftStatus.REMOTE_AHEAD
        )
        assert (
            now.drift_against(HLC(1_000_000 + MAX_DRIFT_MS, 0, "r"))
            is DriftStatus.OK
        )
        with pytest.raises(ClockDriftError):
            now.ensure_drift_ok(HLC(1_000_000 + MAX_DRIFT_MS + 10, 0, "r"))

    def test_wire_roundtrip(self):
        ts = HLC(1_700_000_000_000, 42, "node-x")
        decoded = HLC.from_bytes(ts.to_bytes(), "node-x")
        assert decoded == ts

    def test_invalid_wire_length(self):
        with pytest.raises(ValueError):
            HLC.from_bytes(b"\x00" * 11, "n")

    def test_immutable(self):
        ts = HLC(100, 2, "n")
        with pytest.raises(AttributeError):
            ts.counter = 99


# ---------------------------------------------------------------------------
# VectorClock
# ---------------------------------------------------------------------------


class TestVectorClock:
    def test_update_only_advances(self):
        vc = VectorClock()
        vc.update("a", 5)
        vc.update("a", 3)
        assert vc.get("a") == 5

    def test_covers_and_happens_before(self):
        earlier = VectorClock({"a": 3, "b": 1})
        later = VectorClock({"a": 4, "b": 1})
        assert later.covers(earlier)
        assert later.happens_before(earlier) is False
        assert earlier.happens_before(later)

    def test_concurrent(self):
        left = VectorClock({"a": 3, "b": 1})
        right = VectorClock({"a": 1, "b": 4})
        assert left.concurrent(right)

    def test_component_min(self):
        a = VectorClock({"a": 5, "b": 2, "c": 1})
        b = VectorClock({"a": 3, "b": 9, "c": 4})
        c = VectorClock({"a": 4, "b": 4, "c": 4})
        horizon = a.component_min([b, c])
        assert horizon.get("a") == 3
        assert horizon.get("b") == 2
        assert horizon.get("c") == 1

    def test_wire_roundtrip(self):
        vc = VectorClock({"b": 7, "a": 3})
        raw = vc.to_bytes()
        decoded, offset = VectorClock.from_bytes(raw)
        assert offset == len(raw)
        assert decoded == vc

    def test_wire_truncated(self):
        with pytest.raises(ProtocolError):
            VectorClock.from_bytes(b"\x00\x01\x00")

    def test_merge_join(self):
        a = VectorClock({"a": 1})
        b = VectorClock({"a": 2, "b": 9})
        a.merge(b)
        assert a == VectorClock({"a": 2, "b": 9})


# ---------------------------------------------------------------------------
# CellValue / LWWRegister
# ---------------------------------------------------------------------------


class TestCellValue:
    @pytest.mark.parametrize(
        ("value", "py"),
        [
            (CellValue.string("héllo"), "héllo"),
            (CellValue.int(-9), -9),
            (CellValue.float(1.5), 1.5),
            (CellValue.bool(True), True),
            (CellValue.bytes(b"\x00\xff"), b"\x00\xff"),
            (CellValue.null(), None),
        ],
    )
    def test_coerce_and_wire_roundtrip(self, value, py):
        assert CellValue.coerce(py) == value
        assert CellValue.from_wire(value.to_wire()) == value
        assert value.to_py() == py

    def test_canonical_ordering(self):
        assert CellValue.string("a").canonical() < CellValue.string("b").canonical()
        assert CellValue.int(1).canonical() < CellValue.int(2).canonical()
        assert CellValue.null().canonical() == "n"

    def test_truncated_wire(self):
        with pytest.raises(ProtocolError):
            CellValue.from_wire(CellValue.string("abc").to_wire()[:-1])

    def test_trailing_bytes_rejected(self):
        with pytest.raises(ProtocolError):
            CellValue.from_wire(CellValue.int(7).to_wire() + b"\x00")


class TestLWWRegister:
    def test_higher_hlc_wins(self):
        old = LWWRegister(CellValue.string("old"), HLC(100, 0, "a"))
        new = LWWRegister(CellValue.string("new"), HLC(200, 0, "a"))
        assert old.merge(new).value == CellValue.string("new")

    def test_tie_broken_by_smaller_node_id(self):
        left = LWWRegister(CellValue.string("from-a"), HLC(100, 5, "a"))
        right = LWWRegister(CellValue.string("from-b"), HLC(100, 5, "b"))
        assert left.merge(right).timestamp.node_id == "a"
        assert left.merge(right).value == CellValue.string("from-a")


# ---------------------------------------------------------------------------
# CRDTRow / existence
# ---------------------------------------------------------------------------


class TestCRDTRow:
    def test_concurrent_column_writes_both_survive(self):
        row = CRDTRow.new("users", "u1", HLC(0, 0, "a"))
        row.set_column("name", CellValue.string("alice"), HLC(100, 1, "a"))
        row.set_column("email", CellValue.string("e@x.io"), HLC(200, 1, "b"))
        assert row.column("name") == CellValue.string("alice")
        assert row.column("email") == CellValue.string("e@x.io")
        assert row.is_alive()

    def test_lww_merge_same_column(self):
        row = CRDTRow.new("users", "u1", HLC(0, 0, "a"))
        row.set_column("name", CellValue.string("first"), HLC(100, 1, "a"))
        row.set_column("name", CellValue.string("second"), HLC(300, 2, "b"))
        assert row.column("name") == CellValue.string("second")

    def test_tombstone_revive(self):
        row = CRDTRow.new("orgs", "o1", HLC(100, 1, "a"))
        row.tombstone(HLC(200, 1, "a"))
        assert not row.is_alive()
        row.revive(HLC(300, 1, "b"))
        assert row.is_alive()

    def test_wire_roundtrip(self):
        row = CRDTRow.new("tasks", "t1", HLC(400, 2, "b"))
        row.set_column("title", CellValue.string("ship it"), HLC(401, 2, "b"))
        row.synthetic = True
        rebuilt = row_from_wire(row_to_wire(row))
        assert rebuilt == row
        assert rebuilt.synthetic

    def test_clone_is_independent(self):
        row = CRDTRow.new("orgs", "o1", HLC(1, 1, "a"))
        clone = row.clone()
        clone.set_column("name", CellValue.string("x"), HLC(2, 1, "a"))
        assert "name" not in row.columns

    def test_existence_merge(self):
        alive = CRDTExistence.alive_at(HLC(100, 1, "a"))
        dead = CRDTExistence.tombstone_at(HLC(200, 1, "b"))
        merged = alive.merge(dead)
        assert not merged.alive


# ---------------------------------------------------------------------------
# Op
# ---------------------------------------------------------------------------


class TestOp:
    def test_constructors(self):
        ts = HLC(100, 1, "n")
        assert Op.insert("t", "r", {}, ts).op_type is OpType.INSERT
        assert Op.update("t", "r", {"c": CellValue.int(1)}, ts).op_type is OpType.UPDATE
        assert Op.delete("t", "r", ts).op_type is OpType.DELETE

    def test_wire_roundtrip(self):
        ts = HLC(1_700_000_000_000, 77, "node-1")
        op = Op.insert(
            "users",
            "u-123",
            {
                "email": CellValue.string("a@b.com"),
                "age": CellValue.int(33),
                "active": CellValue.bool(True),
            },
            ts,
        )
        assert Op.from_wire(op.to_wire()) == op

    def test_wire_rejects_bad_version(self):
        op = Op.delete("t", "r", HLC(1, 1, "n"))
        raw = bytearray(op.to_wire())
        raw[0] = 99
        with pytest.raises(ProtocolError):
            Op.from_wire(bytes(raw))

    def test_op_id_unique_per_event(self):
        assert Op.delete("t", "r", HLC(1, 1, "n")).op_id == "n:1"
        assert Op.delete("t", "r", HLC(1, 2, "n")).op_id == "n:2"

    def test_wire_rejects_trailing_bytes_and_bad_utf8(self):
        op = Op.insert("orgs", "o1", {"name": CellValue.string("hi")}, HLC(1, 1, "n"))
        with pytest.raises(ProtocolError):
            Op.from_wire(op.to_wire() + b"\x01")
        row = CRDTRow.new("orgs", "o1", HLC(1, 1, "n"))
        with pytest.raises(ProtocolError):
            row_from_wire(row_to_wire(row) + b"\x01")