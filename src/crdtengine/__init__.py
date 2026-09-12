"""crdtengine: enterprise-grade local-first relational CRDT database engine.

Guarantees:
  * Strong Eventual Consistency (SEC) via HLC-ordered per-cell LWW
    registers and OR-set row existence markers.
  * Deterministic PK / unique / foreign-key conflict resolution.
  * Bounded storage via vector-clock stability horizons and tombstone GC.
  * Crash-durable WAL with CRC32 frame checksums.
  * Fault-tolerant, authenticated delta replication with Merkle anti-entropy.

Public API surface.
"""

from crdtengine.types import (
    HLC,
    MAX_DRIFT_MS,
    DriftStatus,
    VectorClock,
    CellKind,
    CellValue,
    LWWRegister,
    Op,
    OpType,
    CRDTExistence,
    CRDTRow,
    ColumnSchema,
    TableSchema,
    FKSchema,
    FkPolicy,
)
from crdtengine.types.schema import build_schemas
from crdtengine.errors import (
    CrdtError,
    ClockDriftError,
    SchemaError,
    ConstraintViolationError,
    StorageError,
    WalCorruptionError,
    ProtocolError,
    AuthError,
)
from crdtengine.storage.base import RowMutation, StorageEngine
from crdtengine.storage.memory_engine import MemoryEngine
from crdtengine.storage.sqlite_engine import SQLiteEngine
from crdtengine.storage.wal import Wal, FlushStrategy, WAL_MAGIC, FRAME_HEADER_LEN
from crdtengine.engine.database import Database, SyncReport
from crdtengine.engine.merge import MergeEngine
from crdtengine.engine.constraints import resolve_snapshot, snapshot_hash
from crdtengine.engine.gc import StabilityTracker, GarbageCollector
from crdtengine.replication.auth import ReplicaIdentity
from crdtengine.replication.merkle import MerkleTree
from crdtengine.replication.sync import DeltaEnvelope, bidirectional_sync, build_deltas, ingest_envelopes

__version__ = "1.0.0"

__all__ = [
    "HLC",
    "MAX_DRIFT_MS",
    "DriftStatus",
    "VectorClock",
    "CellKind",
    "CellValue",
    "LWWRegister",
    "Op",
    "OpType",
    "CRDTExistence",
    "CRDTRow",
    "ColumnSchema",
    "TableSchema",
    "FKSchema",
    "FkPolicy",
    "build_schemas",
    "CrdtError",
    "ClockDriftError",
    "SchemaError",
    "ConstraintViolationError",
    "StorageError",
    "WalCorruptionError",
    "ProtocolError",
    "AuthError",
    "RowMutation",
    "StorageEngine",
    "MemoryEngine",
    "SQLiteEngine",
    "Wal",
    "FlushStrategy",
    "WAL_MAGIC",
    "FRAME_HEADER_LEN",
    "Database",
    "SyncReport",
    "MergeEngine",
    "resolve_snapshot",
    "snapshot_hash",
    "StabilityTracker",
    "GarbageCollector",
    "ReplicaIdentity",
    "MerkleTree",
    "DeltaEnvelope",
    "bidirectional_sync",
    "build_deltas",
    "ingest_envelopes",
]