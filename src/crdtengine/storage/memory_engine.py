"""In-memory storage engine (fast, deterministic; used in simulations)."""

from __future__ import annotations

import hashlib
import threading

from crdtengine.engine.merge import apply_op, deltas_since
from crdtengine.errors import StorageError
from crdtengine.storage.base import RowMutation, StorageEngine
from crdtengine.types.op import Op, OpType
from crdtengine.types.row import CRDTRow
from crdtengine.types.vector_clock import VectorClock
from typing import Mapping


class MemoryEngine(StorageEngine):
    """A thread-safe in-memory materialization of merged CRDT rows."""

    __slots__ = ("_rows", "_lock")

    def __init__(self) -> None:
        self._rows: dict[tuple[str, str], CRDTRow] = {}
        self._lock = threading.RLock()

    # -- mutation --------------------------------------------------------

    def _apply(self, op: Op) -> None:
        apply_op(self._rows, op)

    def write_batch(self, mutations: list[RowMutation]) -> None:
        with self._lock:
            for mutation in mutations:
                self._apply(mutation.op)

    def replace_rows(self, rows: Mapping[tuple[str, str], CRDTRow]) -> None:
        with self._lock:
            self._rows.update({key: row.clone() for key, row in rows.items()})

    # -- point reads -----------------------------------------------------

    def get_row(self, table: str, row_id: str) -> CRDTRow | None:
        with self._lock:
            row = self._rows.get((table, row_id))
            return row.clone() if row is not None else None

    # -- replication -----------------------------------------------------

    def scan_deltas_since(self, clock: VectorClock) -> list[RowMutation]:
        with self._lock:
            ops = deltas_since(self._rows, clock)
        return [RowMutation(op) for op in ops]

    # -- maintenance -----------------------------------------------------

    def prune_tombstones(self, horizon: VectorClock) -> int:
        with self._lock:
            doomed = [
                key
                for key, row in self._rows.items()
                if not row.is_alive() and horizon.covers(row.row_clock())
            ]
            for key in doomed:
                del self._rows[key]
            return len(doomed)

    # -- introspection ---------------------------------------------------

    def all_rows(self) -> dict[tuple[str, str], CRDTRow]:
        with self._lock:
            return {key: row.clone() for key, row in self._rows.items()}

    def table_names(self) -> list[str]:
        with self._lock:
            names = {table for (table, _), _ in self._rows.items()}
        return sorted(names)

    def snapshot_hash(self) -> str:
        with self._lock:
            blocks = [
                _row_digest_block(table, row_id, row)
                for (table, row_id), row in sorted(self._rows.items())
                if row.is_alive()
            ]
        digest = hashlib.sha256()
        for block in blocks:
            digest.update(block.encode("utf-8"))
        return digest.hexdigest()

    def close(self) -> None:
        return None

    def sync(self) -> None:
        return None

    def __repr__(self) -> str:
        with self._lock:
            return f"MemoryEngine(rows={len(self._rows)})"


def _row_digest_block(table: str, row_id: str, row: CRDTRow) -> str:
    columns = ",".join(
        f"{col}={row.columns[col].value.canonical()}" for col in sorted(row.columns)
    )
    return f"{table}|{row_id}|{columns}\n"