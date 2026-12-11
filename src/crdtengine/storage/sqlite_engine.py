"""SQLite-backed storage engine.

The physical substrate is an embedded SQLite database running in ``WAL``
journal mode with ``synchronous=FULL``. Materialized CRDT rows are stored as
versioned binary blobs (:func:`row_to_wire` / :func:`row_from_wire`); the
engine keeps a hot in-memory mirror for reads and replication scans, so
queries never block on disk.

Crash recovery is the responsibility of the :class:`Wal` replay performed by
the :class:`~crdtengine.engine.database.Database`; this engine is a durable
checkpoint of the merged row set.
"""

from __future__ import annotations

import hashlib
import os
import sqlite3
import threading
from pathlib import Path
from typing import Mapping

from crdtengine.engine.merge import apply_op, deltas_since
from crdtengine.errors import StorageError, WalCorruptionError
from crdtengine.storage.base import RowMutation, StorageEngine, row_digest_block
from crdtengine.types.op import Op
from crdtengine.types.row import CRDTRow, row_from_wire, row_to_wire
from crdtengine.types.vector_clock import VectorClock

_SCHEMA = """
CREATE TABLE IF NOT EXISTS crdt_rows (
    table_name TEXT NOT NULL,
    row_id     TEXT NOT NULL,
    payload    BLOB NOT NULL,
    PRIMARY KEY (table_name, row_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS crdt_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class SQLiteEngine(StorageEngine):
    """Durable SQLite adapter sharing the merge semantics of MemoryEngine."""

    __slots__ = ("_path", "_lock", "_conn", "_rows")

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = Path(path)
        if self._path.parent and not self._path.parent.exists():
            self._path.parent.mkdir(parents=True, exist_ok=True)

        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self._path),
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(_SCHEMA)
        self._rows = self._load_rows()

    # -- durability helpers ---------------------------------------------

    def _load_rows(self) -> dict[tuple[str, str], CRDTRow]:
        rows: dict[tuple[str, str], CRDTRow] = {}
        cursor = self._conn.execute(
            "SELECT table_name, row_id, payload FROM crdt_rows"
        )
        for table, row_id, payload in cursor:
            try:
                rows[(table, row_id)] = row_from_wire(bytes(payload))
            except Exception as exc:  # pragma: no cover - defensive
                raise WalCorruptionError(
                    f"cannot decode stored row {table}/{row_id}: {exc}"
                ) from exc
        return rows

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise StorageError("SQLiteEngine is closed")
        return self._conn

    def _upsert_rows(self, rows: Mapping[tuple[str, str], CRDTRow]) -> None:
        if not rows:
            return
        conn = self._require_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            for (table, row_id), row in rows.items():
                conn.execute(
                    "INSERT INTO crdt_rows (table_name, row_id, payload) "
                    "VALUES (?, ?, ?) "
                    "ON CONFLICT (table_name, row_id) DO UPDATE SET payload=excluded.payload",
                    (table, row_id, sqlite3.Binary(row_to_wire(row))),
                )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def _delete_rows(self, keys: list[tuple[str, str]]) -> None:
        if not keys:
            return
        conn = self._require_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            for table, row_id in keys:
                conn.execute(
                    "DELETE FROM crdt_rows WHERE table_name=? AND row_id=?",
                    (table, row_id),
                )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    # -- mutation --------------------------------------------------------

    def write_batch(self, mutations: list[RowMutation]) -> None:
        with self._lock:
            self._require_conn()
            staged: dict[tuple[str, str], CRDTRow] = {}
            for mutation in mutations:
                op = mutation.op
                key = (op.table, op.row_id)
                if key not in staged:
                    existing = self._rows.get(key)
                    if existing is not None:
                        staged[key] = existing.clone()
                apply_op(staged, op)
            self._upsert_rows(staged)
            self._rows.update(staged)

    def replace_rows(self, rows: Mapping[tuple[str, str], CRDTRow]) -> None:
        with self._lock:
            self._require_conn()
            staged = {key: row.clone() for key, row in rows.items()}
            self._upsert_rows(staged)
            self._rows.update(staged)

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
            self._require_conn()
            doomed = [
                key
                for key, row in self._rows.items()
                if not row.is_alive() and horizon.covers(row.row_clock())
            ]
            self._delete_rows(doomed)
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
                row_digest_block(table, row_id, row)
                for (table, row_id), row in sorted(self._rows.items())
                if row.is_alive()
            ]
        digest = hashlib.sha256()
        for block in blocks:
            digest.update(block.encode("utf-8"))
        return digest.hexdigest()

    def close(self) -> None:
        with self._lock:
            if self._conn is None:
                return
            try:
                self._conn.execute("PRAGMA wal_checkpoint(FULL)")
            finally:
                self._conn.close()
                self._conn = None

    def sync(self) -> None:
        with self._lock:
            self._require_conn().execute("PRAGMA wal_checkpoint(PASSIVE)")

    def __repr__(self) -> str:
        with self._lock:
            return f"SQLiteEngine(path={self._path}, rows={len(self._rows)})"