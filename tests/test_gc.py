"""Stability tracking and garbage collection tests."""

from __future__ import annotations

import pytest

from crdtengine.engine.gc import GarbageCollector, StabilityTracker
from crdtengine.engine.merge import RowMap, apply_op, merge_ops
from crdtengine.storage.base import RowMutation
from crdtengine.storage.memory_engine import MemoryEngine
from tests.fixtures import mem_db, node_id
from crdtengine.types.hlc import HLC
from crdtengine.types.op import Op
from crdtengine.types.value import CellValue
from crdtengine.types.vector_clock import VectorClock


def _insert_then_delete(table: str, row_id: str, ins_wall: int, del_wall: int, node: str) -> None:
    engine = MemoryEngine()
    engine.write_batch([RowMutation(
        Op.insert(table, row_id, {"id": CellValue.string(row_id)}, HLC(ins_wall, 0, node))
    )])
    engine.write_batch([RowMutation(
        Op.delete(table, row_id, HLC(del_wall, 2, node))
    )])
    return engine


class TestStabilityTracker:
    def test_horizon_component_min(self):
        tracker = StabilityTracker()
        tracker.update_peer_clock("p1", VectorClock({"a": 10, "b": 5}))
        tracker.update_peer_clock("p2", VectorClock({"a": 3, "c": 2}))
        horizon = tracker.stability_horizon()
        assert horizon.get("a") == 3
        assert horizon.get("b") == 0  # absent from p2 → min=0
        assert horizon.get("c") == 0  # absent from p1 → min=0

    def test_horizon_empty_with_no_peers(self):
        assert StabilityTracker().stability_horizon() == VectorClock()

    def test_is_stable_within_horizon(self):
        tracker = StabilityTracker()
        tracker.update_peer_clock("p1", VectorClock.single("a", 10))
        tracker.update_peer_clock("p2", VectorClock.single("a", 10))
        assert tracker.is_stable(VectorClock.single("a", 8))
        assert not tracker.is_stable(VectorClock.single("a", 10))

    def test_merge_accumulates(self):
        tracker = StabilityTracker()
        tracker.update_peer_clock("a", VectorClock.single("a", 1))
        tracker.update_peer_clock("a", VectorClock.single("a", 5))
        assert tracker.stability_horizon().get("a") == 5

    def test_remove_peer(self):
        tracker = StabilityTracker()
        tracker.update_peer_clock("a", VectorClock.single("a", 10))
        tracker.update_peer_clock("b", VectorClock.single("a", 3))
        tracker.remove_peer("a")
        assert tracker.stability_horizon().get("a") == 3


class TestGarbageCollector:
    def test_prunes_stable_tombstone(self):
        gc = GarbageCollector()
        gc.tracker.update_peer_clock("p1", VectorClock.single("a", 10))
        gc.tracker.update_peer_clock("p2", VectorClock.single("a", 10))
        engine = _insert_then_delete("orgs", "o1", ins_wall=1, del_wall=5, node="a")
        pruned = gc.collect(engine)
        assert pruned >= 1
        assert engine.get_row("orgs", "o1") is None

    def test_keeps_unstable_tombstone(self):
        gc = GarbageCollector()
        gc.tracker.update_peer_clock("p1", VectorClock.single("a", 1))
        engine = _insert_then_delete("orgs", "o1", ins_wall=1, del_wall=10, node="a")
        pruned = gc.collect(engine)
        assert pruned == 0
        assert engine.get_row("orgs", "o1") is not None

    def test_gc_eligible_pure_predicate(self):
        gc = GarbageCollector()
        horizon = VectorClock.single("a", 10)
        rows = merge_ops([
            Op.insert("orgs", "o1", {"id": CellValue.string("o1")}, HLC(1, 0, "a")),
            Op.delete("orgs", "o1", HLC(5, 0, "a")),
        ])
        assert gc.gc_eligible(rows, horizon) == [("orgs", "o1")]


class TestDatabaseGC:
    def test_gc_after_sync(self):
        db_a = mem_db(seed_orgs=2)
        db_b = mem_db(seed_orgs=2)
        for _ in range(5):
            db_a.sync_with(db_b)
        db_a.gc()
        db_b.gc()
        assert db_a.snapshot_hash() == db_b.snapshot_hash()

    def test_gc_advances_with_new_peer_clock(self):
        db = mem_db(seed_orgs=1)
        org = db.query("orgs")[0]
        db.delete("orgs", org["id"])
        tracker = StabilityTracker()
        tracker.update_peer_clock("peer", VectorClock.single(db.node_id, 0))
        assert db.gc(horizon=tracker.stability_horizon()) == 0
        tracker.update_peer_clock("peer", db.local_clock)
        assert db.gc(horizon=tracker.stability_horizon()) >= 1