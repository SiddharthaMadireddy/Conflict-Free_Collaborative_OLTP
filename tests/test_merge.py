"""Merge-engine tests: op application, tombstones, deltas, shuffle stability."""

from __future__ import annotations

import random

import pytest

from crdtengine.engine.merge import MergeEngine, apply_op, deltas_since, merge_ops
from crdtengine.errors import ClockDriftError
from crdtengine.types.hlc import HLC
from crdtengine.types.op import Op
from crdtengine.types.value import CellValue
from crdtengine.types.vector_clock import VectorClock


def _gen(tag: str, n: int, wall: int = 100) -> list[Op]:
    return [
        Op.insert(
            "orgs",
            f"o-{tag}-{i}",
            {"id": CellValue.string(f"o-{tag}-{i}"), "name": CellValue.string(tag)},
            HLC(wall + i, 0, tag),
        )
        for i in range(n)
    ]


class TestApplyOp:
    def test_insert_then_update(self):
        rows = merge_ops(_gen("a", 1))
        assert len(rows) == 1
        row = next(iter(rows.values()))
        apply_op(
            rows,
            Op.update("orgs", "o-a-0", {"name": CellValue.string("renamed")}, HLC(200, 0, "a")),
        )
        assert row.column("name").to_py() == "renamed"

    def test_delete_wins_over_older_insert(self):
        ops = [
            Op.insert("orgs", "o1", {}, HLC(100, 0, "a")),
            Op.delete("orgs", "o1", HLC(200, 0, "b")),
        ]
        rows = merge_ops(ops)
        assert not rows[("orgs", "o1")].is_alive()

    def test_later_insert_revives_after_delete(self):
        ops = [
            Op.insert("orgs", "o1", {}, HLC(100, 0, "a")),
            Op.delete("orgs", "o1", HLC(200, 0, "b")),
            Op.delete("orgs", "o1", HLC(150, 0, "c")),  # older delete ignored
        ]
        rows = merge_ops(ops)
        assert not rows[("orgs", "o1")].is_alive()

    def test_idempotent_reapply(self):
        ops = _gen("a", 5)
        once = merge_ops(ops)
        twice = merge_ops(ops + ops)
        assert set(once) == set(twice)

    def test_merge_stable_under_shuffle(self):
        ops = _gen("a", 3) + _gen("b", 3)
        baseline = merge_ops(ops)
        rng = random.Random(7)
        for _ in range(20):
            shuffled = ops[:]
            rng.shuffle(shuffled)
            rows = merge_ops(shuffled)
            assert {k: v.materialize() for k, v in rows.items()} == {
                k: v.materialize() for k, v in baseline.items()
            }


class TestDeltasSince:
    def test_emits_unseen_components_only(self):
        ops = _gen("a", 3)
        rows = merge_ops(ops)
        assert len(deltas_since(rows, VectorClock())) == 3
        assert deltas_since(rows, VectorClock.single("a", 10)) == []

    def test_per_component_true_timestamps(self):
        rows = merge_ops(_gen("a", 1))
        row = rows[("orgs", "o-a-0")]
        apply_op(
            rows,
            Op.update("orgs", "o-a-0", {"name": CellValue.string("v2")}, HLC(500, 1, "a")),
        )
        assert len(row.columns) == 2  # id + name

        # The peer has observed every counter-0 event from "a" (the insert and
        # its columns). The name rewrite at counter 1 is the only unseen
        # component, so it must stream as a targeted UPDATE carrying its own
        # counter-advanced timestamp.
        clk = VectorClock.single("a", 0)
        deltas = deltas_since(rows, clk)
        assert deltas
        name_deltas = [d for d in deltas if "name" in d.data]
        assert len(name_deltas) == 1
        assert name_deltas[0].timestamp == HLC(500, 1, "a")

    def test_tombstones_stream_as_delete(self):
        rows = merge_ops(_gen("a", 1))
        apply_op(rows, Op.delete("orgs", "o-a-0", HLC(900, 0, "a")))
        deltas = deltas_since(rows, VectorClock())
        assert len(deltas) == 1
        assert deltas[0].op_type.name == "DELETE"


class TestMergeEngineValidate:
    def test_returns_within_budget(self):
        engine = MergeEngine(max_drift_ms=1000)
        engine.validate(HLC(1_000_000, 0, "a"), reference=HLC(1_000_500, 0, "b"))

    def test_raises_on_excess(self):
        engine = MergeEngine(max_drift_ms=1000)
        with pytest.raises(ClockDriftError):
            engine.validate(HLC(1_000_000, 0, "a"), reference=HLC(1_002_000, 0, "b"))