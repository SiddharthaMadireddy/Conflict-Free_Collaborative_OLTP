"""Merge engine: raw CRDT row materialization and delta extraction."""

from __future__ import annotations

from typing import Iterable, Mapping

from crdtengine.errors import ClockDriftError
from crdtengine.types.hlc import MAX_DRIFT_MS, HLC
from crdtengine.types.op import Op, OpType
from crdtengine.types.row import CRDTExistence, CRDTRow
from crdtengine.types.value import CellValue, LWWRegister
from crdtengine.types.vector_clock import VectorClock

RowMap = dict[tuple[str, str], CRDTRow]


def apply_op(rows: RowMap, op: Op) -> None:
    """Merge *op* into a row map in place (pure CRDT, idempotent)."""
    key = (op.table, op.row_id)
    row = rows.get(key)

    if op.op_type is OpType.DELETE:
        if row is None:
            row = CRDTRow(op.row_id, op.table, CRDTExistence.tombstone_at(op.timestamp))
            rows[key] = row
            return
        row.existence = row.existence.merge(CRDTExistence.tombstone_at(op.timestamp))
        return

    # INSERT / UPDATE
    if row is None:
        row = CRDTRow(op.row_id, op.table, CRDTExistence.alive_at(op.timestamp))
        rows[key] = row
    else:
        row.existence = row.existence.merge(CRDTExistence.alive_at(op.timestamp))

    for col, value in op.data.items():
        register = LWWRegister(value, op.timestamp)
        current = row.columns.get(col)
        row.columns[col] = register if current is None else current.merge(register)


def merge_ops(ops: Iterable[Op]) -> RowMap:
    """Materialize an operation log into a row map (order %= concurrent-safe)."""
    rows: RowMap = {}
    for op in ops:
        apply_op(rows, op)
    return rows


class MergeEngine:
    """Drift-aware merge facade.

    ``max_drift_ms`` gates remote timestamps that are too far in the future so
    a misbehaving or hostile replica cannot skew the cluster clock.
    """

    __slots__ = ("max_drift_ms",)

    def __init__(self, max_drift_ms: int = MAX_DRIFT_MS) -> None:
        self.max_drift_ms = max_drift_ms

    def validate(self, timestamp: HLC, reference: HLC | None = None) -> None:
        """Raise :class:`ClockDriftError` if *timestamp* exceeds the budget."""
        base = reference
        if base is None:
            base = HLC.at(_wall_now_ms(), "-")
        drift_ms = abs(timestamp.wall_time_ms - base.wall_time_ms)
        if drift_ms > self.max_drift_ms:
            raise ClockDriftError(drift_ms, max_drift_ms=self.max_drift_ms)

    def merge(self, ops: Iterable[Op]) -> RowMap:
        return merge_ops(ops)


def _wall_now_ms() -> int:
    import time as _time

    return int(_time.time() * 1000)


def deltas_since(rows: Mapping[tuple[str, str], CRDTRow], clock: VectorClock) -> list[Op]:
    """Emit state deltas not yet observed by *clock*.

    For every row whose existence marker isn't covered by *clock*, a single
    full-state delta is produced -- an INSERT carrying the row's entire
    materialized column set (or a DELETE for dead rows). Rows whose existence
    is already covered stream only the individually-uncovered column registers
    (UPDATE) with the register's own timestamp. This keeps the delta stream
    commutative, idempotent and immune to reordering or duplication.
    """
    deltas: list[Op] = []

    def covered(ts: HLC) -> bool:
        return _is_covered(clock, ts)

    for (table, row_id), row in sorted(rows.items()):
        existence = row.existence
        if not covered(existence.timestamp):
            if existence.alive:
                data = {col: reg.value for col, reg in row.columns.items()}
                deltas.append(Op.insert(table, row_id, data, existence.timestamp))
            else:
                deltas.append(Op.delete(table, row_id, existence.timestamp))
            continue

        if not existence.alive:
            # Dead rows (already confirmed by the peer) carry no visible columns.
            continue

        for col in sorted(row.columns):
            register = row.columns[col]
            if not covered(register.timestamp):
                deltas.append(
                    Op.update(
                        table,
                        row_id,
                        {col: register.value},
                        register.timestamp,
                    )
                )
    return deltas


def _is_covered(clock: VectorClock, ts: HLC) -> bool:
    """True iff *clock* provably observed every event from ``ts.node_id`` up
    to (and including) ``ts.counter``."""
    if ts.node_id not in clock:
        return False
    return clock.get(ts.node_id) >= ts.counter


def row_row_clock(row: CRDTRow) -> VectorClock:
    return row.row_clock()