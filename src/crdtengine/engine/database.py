"""Engine facade: DDL/DML, durability, replication, GC and convergence."""

from __future__ import annotations

import secrets
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Callable, Mapping

from crdtengine.engine.constraints import QUARANTINE_SUFFIX, ResolvedView, resolve_view
from crdtengine.engine.gc import StabilityTracker
from crdtengine.errors import (
    AuthError,
    ClockDriftError,
    SchemaError,
    StorageError,
)
from crdtengine.storage.base import RowMutation, StorageEngine
from crdtengine.storage.memory_engine import MemoryEngine
from crdtengine.storage.wal import FlushStrategy, Wal
from crdtengine.types.hlc import MAX_DRIFT_MS, DriftStatus, HLC, wall_now_ms
from crdtengine.types.op import Op
from crdtengine.types.op import OpType
from crdtengine.types.row import CRDTRow
from crdtengine.types.schema import FkPolicy, TableSchema
from crdtengine.types.value import CellValue
from crdtengine.types.vector_clock import VectorClock


def _uuid7() -> uuid.UUID:
    """An RFC 9562 v7 (time-ordered) UUID, portable across Python 3.10+.

    Python 3.14 ships ``uuid.uuid7`` natively; on older runtimes the same
    128-bit layout is assembled from a 48-bit millisecond timestamp, the
    version/variant markers, and CSPRNG entropy, so generated primary keys
    stay time-sortable and collision-resistant everywhere.
    """
    try:
        return uuid.uuid7()
    except AttributeError:  # pragma: no cover - Python < 3.14 fallback
        ts_ms = int(time.time() * 1000) & ((1 << 48) - 1)
        rand_a = secrets.randbits(12)
        rand_b = secrets.randbits(62)
        value = (ts_ms << 80) | (0x7 << 76) | (rand_a << 64) | (0x2 << 62) | rand_b
        return uuid.UUID(int=value)


@dataclass(slots=True, frozen=True)
class SyncReport:
    """Result of a bidirectional sync round."""

    sent_from_a: int
    sent_from_b: int
    ingested_by_a: int
    ingested_by_b: int


class Database:
    """A single-replica relational CRDT engine.

    Durability pipeline: every local mutation is appended to the binary WAL
    (``Wal``, CRC32-framed) *before* the materialized CRDT rows are updated in
    the storage engine. Crash recovery replays the WAL into the engine.

    Concurrency: the storage engine serializes writes internally; read paths
    use immutable snapshots of the resolved view. There are no coarse global
    database locks.
    """

    __slots__ = (
        "node_id",
        "_schemas",
        "_fk_defs",
        "_policy",
        "_max_drift_ms",
        "_engine",
        "_wal",
        "_hlc",
        "_local_clock",
        "_identity",
        "_tracker",
        "_version",
        "_view_cache",
        "_now",
        "_lock",
    )

    def __init__(
        self,
        node_id: str,
        schemas: Mapping[str, TableSchema] | None = None,
        fk_defs: list | None = None,
        fk_policy: FkPolicy | str = FkPolicy.TOMBSTONE,
        engine: StorageEngine | None = None,
        wal_path: str | None = None,
        flush_strategy: FlushStrategy = FlushStrategy.SYNC,
        max_drift_ms: int = MAX_DRIFT_MS,
        identity=None,
        tracker: StabilityTracker | None = None,
        now_provider: Callable[[], int] | None = None,
    ) -> None:
        self.node_id = node_id
        self._schemas = dict(schemas or {})
        self._fk_defs = list(fk_defs or [])
        self._policy = FkPolicy.parse(fk_policy)
        self._max_drift_ms = max_drift_ms
        self._engine = engine or MemoryEngine()
        self._wal = Wal(wal_path, flush_strategy) if wal_path else None
        self._identity = identity
        self._tracker = tracker or StabilityTracker()
        self._version = 0
        self._view_cache: ResolvedView | None = None
        self._now = now_provider or wall_now_ms
        self._lock = threading.RLock()

        self._hlc = HLC.at(self._now(), node_id)
        self._local_clock = VectorClock()

        if self._wal is not None:
            self._replay()

    # ------------------------------------------------------------------
    # schema management
    # ------------------------------------------------------------------

    def declare_table(self, schema: TableSchema) -> None:
        if schema.name.endswith(QUARANTINE_SUFFIX):
            raise SchemaError(
                f"table name {schema.name!r} uses reserved suffix {QUARANTINE_SUFFIX!r}"
            )
        with self._lock:
            if schema.name in self._schemas:
                if self._schemas[schema.name] == schema:
                    return
                raise SchemaError(f"table {schema.name!r} already declared")
            self._schemas[schema.name] = schema

    def declare_fk(self, fk) -> None:
        with self._lock:
            if fk.child_table not in self._schemas:
                raise SchemaError(f"FK child table {fk.child_table!r} not declared")
            if fk.parent_table not in self._schemas:
                raise SchemaError(f"FK parent table {fk.parent_table!r} not declared")
            self._fk_defs.append(fk)

    @property
    def schemas(self) -> dict[str, TableSchema]:
        return dict(self._schemas)

    @property
    def fk_defs(self) -> list:
        return list(self._fk_defs)

    @property
    def fk_policy(self) -> FkPolicy:
        return self._policy

    # ------------------------------------------------------------------
    # clock / durability plumbing
    # ------------------------------------------------------------------

    def _gen_timestamp(self) -> HLC:
        self._hlc = self._hlc.increment(self._now())
        return self._hlc

    def _apply_local(self, op: Op) -> None:
        with self._lock:
            if self._wal is not None:
                self._wal.append_batch([op])
            self._apply_core(op)

    def _apply_core(self, op: Op) -> None:
        with self._lock:
            self._hlc = self._hlc.update_with(op.timestamp)
            self._local_clock.update(op.timestamp.node_id, op.timestamp.counter)
            self._engine.write_batch([RowMutation(op)])
            self._bump()

    def _apply_remote(self, op: Op, peer_public: bytes | None = None, signature: bytes | None = None) -> None:
        with self._lock:
            # 1. physical drift gate: reject timestamps too far in the future
            local_wall_ms = max(self._hlc.wall_time_ms, self._now())
            if op.timestamp.wall_time_ms > local_wall_ms + self._max_drift_ms:
                raise ClockDriftError(
                    op.timestamp.wall_time_ms - local_wall_ms,
                    max_drift_ms=self._max_drift_ms,
                )

            # 2. cryptographic integrity gate: verify when sender/key requires auth
            if peer_public is not None and signature is None:
                raise AuthError("peer key supplied without signature")
            if signature is not None:
                if peer_public is None:
                    raise AuthError("signature present but no peer key supplied")
                from crdtengine.replication.auth import verify_signature

                if not verify_signature(peer_public, op.to_wire(), signature):
                    raise AuthError("remote delta failed signature verification")

            self._apply_core(op)

    def _bump(self) -> None:
        self._version += 1
        self._view_cache = None

    def _replay(self) -> None:
        assert self._wal is not None
        try:
            ops = self._wal.read_all()
        except StorageError as exc:
            raise StorageError(f"WAL replay failed for {self.node_id}: {exc}") from exc
        for op in ops:
            self._apply_core(op)

    # ------------------------------------------------------------------
    # DML
    # ------------------------------------------------------------------

    def insert(self, table: str, data: Mapping[str, object]) -> str:
        """Insert a row, returning its row id (a UUIDv7 when not supplied).

        Primary keys are time-sortable UUIDv7 unless the caller supplies an
        explicit non-null PK value, which is honored verbatim.
        """
        with self._lock:
            schema = self._schema(table)
            pk_col = schema.pk_column
            coerced = {col: CellValue.coerce(value) for col, value in data.items()}
            row_id_val = coerced.get(pk_col)
            if row_id_val is not None and not row_id_val.is_null():
                row_id = str(row_id_val.to_py())
            else:
                row_id = str(_uuid7())
                coerced[pk_col] = CellValue.string(row_id)

            op = Op.insert(table, row_id, coerced, self._gen_timestamp())
            self._apply_local(op)
            return row_id

    def update(self, table: str, row_id: str, data: Mapping[str, object]) -> None:
        with self._lock:
            self._schema(table)
            coerced = {col: CellValue.coerce(value) for col, value in data.items()}
            op = Op.update(table, row_id, coerced, self._gen_timestamp())
            self._apply_local(op)

    def delete(self, table: str, row_id: str) -> None:
        with self._lock:
            self._schema(table)
            op = Op.delete(table, row_id, self._gen_timestamp())
            self._apply_local(op)

    def _schema(self, table: str) -> TableSchema:
        try:
            return self._schemas[table]
        except KeyError:
            raise SchemaError(f"unknown table {table!r}") from None

    # ------------------------------------------------------------------
    # resolved view / queries
    # ------------------------------------------------------------------

    def view(self) -> ResolvedView:
        """The constraint-repaired, converged relational view (cached).

        Deterministic constraint repairs are folded back into the storage
        engine so the *raw* row set and the resolved view eventually agree
        (``raw_row`` reflects PK tombstones, unique mutations, synthesized FK
        parents and cascade purges on every replica) -- without ever emitting
        fabricated user operations.
        """
        with self._lock:
            if self._view_cache is not None:
                return self._view_cache
            raw = self._engine.all_rows()
            view, repairs = resolve_view(raw, self._schemas, self._fk_defs, self._policy)
            if repairs:
                self._engine.replace_rows(repairs)
            self._view_cache = view
            return self._view_cache

    def query(self, table: str, where: Mapping[str, object] | None = None) -> list[dict]:
        """Live rows of *table* (optionally filtered by ``where``)."""
        view = self.view()
        rows = [dict(row) for _, row in view.tables.get(table, [])]
        if where is not None:
            rows = [row for row in rows if _matches(row, where)]
        return rows

    def query_one(self, table: str, row_id: str) -> dict | None:
        view = self.view()
        for candidate_id, row in view.tables.get(table, []):
            if candidate_id == row_id:
                return dict(row)
        return None

    def raw_row(self, table: str, row_id: str) -> CRDTRow | None:
        return self._engine.get_row(table, row_id)

    # ------------------------------------------------------------------
    # convergence / introspection
    # ------------------------------------------------------------------

    def snapshot(self) -> dict[str, list[dict]]:
        view = self.view()
        return {
            table: [dict(row) for _, row in rows]
            for table, rows in sorted(view.tables.items())
        }

    def quarantine_snapshot(self) -> dict[str, list[dict]]:
        view = self.view()
        return {
            table: [dict(row) for _, row in rows]
            for table, rows in sorted(view.quarantine.items())
        }

    def snapshot_hash(self) -> str:
        from crdtengine.engine.constraints import snapshot_hash as _digest

        return _digest(self.view())

    @property
    def local_clock(self) -> VectorClock:
        with self._lock:
            return self._local_clock.copy()

    @property
    def engine(self) -> StorageEngine:
        return self._engine

    @property
    def tracker(self) -> StabilityTracker:
        return self._tracker

    def ingest_op(self, op: Op, peer_public: bytes | None = None, signature: bytes | None = None) -> None:
        """Validate (drift / signature) and apply a remote operation."""
        self._apply_remote(op, peer_public, signature)

    # ------------------------------------------------------------------
    # replication helpers
    # ------------------------------------------------------------------

    def scan_deltas(self, peer_clock: VectorClock) -> list[RowMutation]:
        return self._engine.scan_deltas_since(peer_clock)

    def sync_with(self, other: "Database") -> SyncReport:
        """Two-way delta exchange with *other* (same-process transport)."""
        from crdtengine.replication.sync import bidirectional_sync

        return bidirectional_sync(self, other)

    # ------------------------------------------------------------------
    # garbage collection
    # ------------------------------------------------------------------

    def gc(self, horizon: VectorClock | None = None) -> int:
        """Prune tombstones stable relative to the tracked peer clocks."""
        with self._lock:
            if horizon is None:
                horizon = self._tracker.stability_horizon()
            pruned = self._engine.prune_tombstones(horizon)
            if pruned:
                self._bump()
            return pruned

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    def flush_wal(self) -> None:
        with self._lock:
            if self._wal is not None:
                self._wal.flush()

    def close(self) -> None:
        with self._lock:
            if self._wal is not None:
                self._wal.close()
                self._wal = None
            self._engine.close()


def _matches(row: dict, where: Mapping[str, object]) -> bool:
    for key, expected in where.items():
        if key not in row or row[key] != expected:
            return False
    return True