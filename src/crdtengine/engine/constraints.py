"""Deterministic relational constraint resolution.

Every resolver here is a pure function of a materialized row set, so identical
inputs converge to byte-identical outputs on every replica. Repairs are applied
to *clones* of the raw CRDT rows; the underlying materialized state is never
destroyed by constraint logic.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Mapping

from crdtengine.errors import ConstraintViolationError, SchemaError
from crdtengine.types.hlc import HLC
from crdtengine.types.op import OpType
from crdtengine.types.row import CRDTRow
from crdtengine.types.schema import FKSchema, FkPolicy, TableSchema
from crdtengine.types.value import CellKind, CellValue, LWWRegister

#: Name suffix appended to a child table when FK orphans are quarantined.
QUARANTINE_SUFFIX = "__quarantine"
#: Row-id prefix for deterministically synthesized placeholder parents.
SYNTHETIC_PREFIX = "__synthetic__"
#: Fixed timestamp used for synthetic placeholder rows (deterministic).
SYNTHETIC_HLC = HLC(0, 0, "synthetic")


@dataclass(slots=True)
class ResolvedView:
    """The converged, constraint-repaired relational view of a row set."""

    tables: dict[str, list[tuple[str, dict]]] = field(default_factory=dict)
    quarantine: dict[str, list[tuple[str, dict]]] = field(default_factory=dict)

    def all_tables(self) -> list[str]:
        return sorted(set(self.tables) | set(self.quarantine))

    def canonical_bytes(self) -> bytes:
        """Deterministic byte encoding used for snapshot digests."""
        blocks: list[str] = []
        merged: dict[str, list[tuple[str, dict]]] = {}
        merged.update(self.tables)
        merged.update(self.quarantine)
        for table in sorted(merged):
            for row_id, row in merged[table]:
                columns = ",".join(
                    f"{col}={_canon(v)}" for col, v in sorted(row.items())
                )
                blocks.append(f"{table}|{row_id}|{columns}\n")
        return "".join(blocks).encode("utf-8")

    def row_count(self) -> int:
        return sum(len(rows) for rows in self.tables.values()) + sum(
            len(rows) for rows in self.quarantine.values()
        )


def snapshot_hash(view: ResolvedView) -> str:
    """SHA-256 over the canonical byte encoding of a resolved view."""
    import hashlib

    return hashlib.sha256(view.canonical_bytes()).hexdigest()


def _canon(value: object) -> str:
    return CellValue.coerce(value).canonical()


# ---------------------------------------------------------------------------
# primary key resolution
# ---------------------------------------------------------------------------


def _resolve_pk(table_rows: dict[str, CRDTRow], schema: TableSchema) -> None:
    pk_col = schema.pk_column
    winners: dict[str, str] = {}

    for row_id in sorted(table_rows):
        row = table_rows[row_id]
        if not row.is_alive():
            continue
        value = row.columns.get(pk_col)
        if value is None:
            continue
        key = value.value.canonical()
        current_winner = winners.get(key)
        if current_winner is None:
            winners[key] = row_id
            continue

        loser = row_id if row_id >= current_winner else current_winner
        keep = current_winner if row_id >= current_winner else row_id
        # Tombstone the loser at an HLC strictly newer than its highest
        # boundary: an equal timestamp would be a no-op LWW tie.
        table_rows[loser].tombstone(_newer_than(table_rows[loser]))
        winners[key] = keep


# ---------------------------------------------------------------------------
# unique constraint resolution
# ---------------------------------------------------------------------------


def _resolve_unique(table_rows: dict[str, CRDTRow], schema: TableSchema) -> None:
    for col in schema.unique_columns():
        _resolve_unique_column(table_rows, col)

    for group in schema.composite_unique:
        _resolve_composite_column(table_rows, group)


def _resolve_unique_column(table_rows: dict[str, CRDTRow], col: str) -> None:
    winners: dict[str, str] = {}
    for row_id in sorted(table_rows):
        row = table_rows[row_id]
        if not row.is_alive():
            continue
        register = row.columns.get(col)
        if register is None or register.value.is_null():
            continue
        key = register.value.canonical()
        current_winner = winners.get(key)
        if current_winner is None:
            winners[key] = row_id
            continue

        loser = row_id if row_id >= current_winner else current_winner
        keep = current_winner if row_id >= current_winner else row_id
        _mutate_with_conflict(table_rows[loser], col, loser)
        winners[key] = keep


def _resolve_composite_column(table_rows: dict[str, CRDTRow], cols: tuple[str, ...]) -> None:
    if not cols:
        return
    winners: dict[tuple[str, ...], str] = {}
    for row_id in sorted(table_rows):
        row = table_rows[row_id]
        if not row.is_alive():
            continue
        key_parts: list[str] = []
        skip = False
        for col in cols:
            register = row.columns.get(col)
            if register is None or register.value.is_null():
                skip = True
                break
            key_parts.append(register.value.canonical())
        if skip:
            continue
        key = tuple(key_parts)

        current_winner = winners.get(key)
        if current_winner is None:
            winners[key] = row_id
            continue

        loser = row_id if row_id >= current_winner else current_winner
        keep = current_winner if row_id >= current_winner else row_id
        last_col = cols[-1]
        _mutate_with_conflict(table_rows[loser], last_col, loser)
        winners[key] = keep


def _newer_than(row: CRDTRow, bumps: int = 1) -> HLC:
    """Deterministic HLC strictly newer than *row*'s highest watermark."""
    top = row.max_hlc()
    return HLC(top.wall_time_ms, top.counter + bumps, top.node_id)


def _mutate_with_conflict(row: CRDTRow, col: str, losing_row_id: str) -> None:
    register = row.columns.get(col)
    if register is None:
        return
    mutated = CellValue.string(
        f"{register.value.to_py()}#conflict#{losing_row_id}"
    )
    row.columns[col] = LWWRegister(mutated, row.max_hlc())


# ---------------------------------------------------------------------------
# foreign key resolution
# ---------------------------------------------------------------------------


def _resolve_fk(
    table_rows: dict[str, dict[str, CRDTRow]],
    fk_defs: list[FKSchema],
    policy: FkPolicy,
) -> dict[str, dict[str, CRDTRow]]:
    quarantine: dict[str, dict[str, CRDTRow]] = defaultdict(dict)
    synthesized: set[tuple[str, str]] = set()

    def parent_is_live(parent_table: str, ref_id: str) -> bool:
        parent = table_rows.get(parent_table, {}).get(ref_id)
        return parent is not None and parent.is_alive()

    changed = True
    guard = 0
    while changed:
        changed = False
        guard += 1
        if guard > _FK_ITER_LIMIT:
            raise ConstraintViolationError("FK resolution did not reach a fixpoint")

        for fk in fk_defs:
            children = table_rows.get(fk.child_table, {})
            for row_id in sorted(list(children)):
                row = children[row_id]
                if not row.is_alive():
                    continue
                register = row.columns.get(fk.child_column)
                if (
                    register is None
                    or register.value.is_null()
                    or register.value.kind is not CellKind.STRING
                ):
                    continue
                ref_id = register.value.value
                if parent_is_live(fk.parent_table, ref_id):
                    continue

                if policy is FkPolicy.CASCADE_PURGE:
                    parent = table_rows.get(fk.parent_table, {}).get(ref_id)
                    if (
                        parent is not None
                        and not parent.is_alive()
                        and parent.existence.timestamp > row.existence.timestamp
                    ):
                        row.tombstone(parent.existence.timestamp)
                        changed = True

                elif policy is FkPolicy.ORPHAN_QUARANTINE:
                    q_table = f"{fk.child_table}{QUARANTINE_SUFFIX}"
                    quarantine[q_table][row_id] = row
                    del children[row_id]
                    changed = True

                elif policy is FkPolicy.ORPHAN_SYNTHESIZE:
                    key = (fk.parent_table, ref_id)
                    if key not in synthesized:
                        table_rows.setdefault(fk.parent_table, {})[
                            ref_id
                        ] = _build_synthetic_parent(fk, ref_id)
                        synthesized.add(key)
                        changed = True

                elif policy is FkPolicy.TOMBSTONE:
                    pass
                else:  # pragma: no cover - guarded by enum
                    raise SchemaError(f"unknown FK policy {policy!r}")

    return quarantine


def _build_synthetic_parent(fk: FKSchema, ref_id: str) -> CRDTRow:
    """A deterministic placeholder parent flagged ``synthetic = True``."""
    row = CRDTRow(
        ref_id,
        fk.parent_table,
        crdt_rows_existence_alive(SYNTHETIC_HLC),
        {fk.parent_column: LWWRegister(CellValue.string(ref_id), SYNTHETIC_HLC)},
        synthetic=True,
    )
    return row


def crdt_rows_existence_alive(timestamp: HLC) -> object:
    from crdtengine.types.row import CRDTExistence

    return CRDTExistence.alive_at(timestamp)


# ---------------------------------------------------------------------------
# full snapshot resolution
# ---------------------------------------------------------------------------

_FK_ITER_LIMIT = 10_000


def resolve_snapshot(
    raw_rows: Mapping[tuple[str, str], CRDTRow],
    schemas: Mapping[str, TableSchema],
    fk_defs: list[FKSchema],
    policy: FkPolicy,
) -> ResolvedView:
    """Resolve a raw row map into a converged, constraint-repaired view.

    PK conflicts tombstone deterministically, unique conflicts mutate loser
    values, and FK paradoxes are repaired per the configured *policy*. The
    function is a pure map: identical inputs always yield identical views.
    """
    view, _ = resolve_view(raw_rows, schemas, fk_defs, policy)
    return view


def resolve_view(
    raw_rows: Mapping[tuple[str, str], CRDTRow],
    schemas: Mapping[str, TableSchema],
    fk_defs: list[FKSchema],
    policy: FkPolicy,
) -> tuple[ResolvedView, dict[tuple[str, str], CRDTRow]]:
    """Resolve a raw row map into a view plus the deterministic *repairs*.

    ``repairs`` maps every row whose repaired clone differs from the raw row
    (or that did not exist in raw at all) to its repaired clone. Callers may
    persist these back into the storage engine so that ``raw_row`` and the
    view agree; quarantined rows are intentionally excluded, as staging keeps
    the raw row intact so it can re-emerge when the parent appears.
    """
    table_rows: dict[str, dict[str, CRDTRow]] = defaultdict(dict)
    for (table, row_id), row in raw_rows.items():
        table_rows[table][row_id] = row.clone()

    for table, rows in table_rows.items():
        schema = schemas.get(table)
        if schema is not None:
            _resolve_pk(rows, schema)

    for table, rows in table_rows.items():
        schema = schemas.get(table)
        if schema is not None:
            _resolve_unique(rows, schema)

    # FK repairs are computed for every declared relationship, even when a
    # referenced table currently holds no rows (empty parents still demand
    # synthesis or quarantine staging).
    fk_quarantine = _resolve_fk(table_rows, fk_defs, policy)

    tables: dict[str, list[tuple[str, dict]]] = {}
    for table in sorted(table_rows):
        tables[table] = [
            (row_id, _materialize(row))
            for row_id, row in sorted(table_rows[table].items())
            if row.is_alive()
        ]

    quarantine: dict[str, list[tuple[str, dict]]] = {}
    for table_rows_quarantined in fk_quarantine:
        quarantine[table_rows_quarantined] = [
            (row_id, _materialize(row))
            for row_id, row in sorted(fk_quarantine[table_rows_quarantined].items())
            if row.is_alive()
        ]

    repairs: dict[tuple[str, str], CRDTRow] = {}
    for table, rows in table_rows.items():
        for row_id, row in rows.items():
            key = (table, row_id)
            raw = raw_rows.get(key)
            if raw is None or row != raw:
                repairs[key] = row.clone()

    return (
        ResolvedView(
            tables=dict(tables),
            quarantine=dict(quarantine),
        ),
        repairs,
    )


def _materialize(row: CRDTRow) -> dict:
    return {col: reg.value.to_py() for col, reg in row.columns.items()}