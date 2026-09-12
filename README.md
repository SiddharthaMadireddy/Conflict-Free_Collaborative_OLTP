# Conflict-Free Collaborative OLTP

**A local-first, conflict-free relational OLTP engine for Python.** Rows are
decomposed into per-cell LWW registers with an add/remove-wins existence marker,
so concurrent writers on different replicas converge deterministically instead
of clobbering each other.

| | |
|---|---|
| ⚙️ CI | [![CI](https://github.com/MoulendraBalaji/Conflict-Free_Collaborative_OLTP/actions/workflows/ci.yml/badge.svg)](https://github.com/MoulendraBalaji/Conflict-Free_Collaborative_OLTP/actions/workflows/ci.yml) |
| 🐍 Runtime | Python 3.10+ |
| 📦 Package | [`crdt-relational-engine`](pyproject.toml) · v1.0.0 |
| 📜 License | [MIT](LICENSE) |

---

## Table of contents

- [What is this?](#what-is-this)
- [Key features](#key-features)
- [Architecture](#architecture)
- [Getting started](#getting-started)
- [Quickstart](#quickstart)
- [Core concepts](#core-concepts)
- [Configuration — foreign-key policies](#configuration--foreign-key-policies)
- [Internals](#internals)
  - [Wire protocol](#wire-protocol)
  - [WAL format](#wal-format)
- [Deterministic chaos testing (DST)](#deterministic-chaos-testing-dst)
- [Testing](#testing)
- [Contributing](#contributing)
- [License](#license)

---

## What is this?

`crdt-relational-engine` is a self-contained OLTP database for offline-first,
multi-device, and edge-collaborative applications. Every replica is a full
read-your-writes database with standard relational primitives — typed tables,
primary/unique keys, and foreign keys — augmented with CRDT semantics so that
replicas that sync over flaky or partitioned networks still converge on the
**same final state** without a central coordinator, a server round-trip, or
last-writer-wins data loss.

- **Embedded** — runs in-process on threads only (no async stack required).
- **Two engines** — in-memory and embedded SQLite; no external services.
- **Deterministic** — given the same raw state, every replica resolves
  constraint conflicts identically.

## Key features

- **Strong Eventual Consistency (SEC)** — independent cells never clobber each
  other; concurrent writes to disjoint columns both survive.
- **Deterministic constraint convergence** — primary-key, unique,
  composite-unique, and foreign-key conflicts resolve identically on every
  replica from the same raw state.
- **Causal, drift-gated timestamps** — a hybrid logical clock (HLC) with a
  shared physical-drift budget rejects hostile or future-skewed writes.
- **Crash durability** — every local write is appended to a CRC32-framed WAL
  *before* the materialized state mutates; recovery replays it on startup.
- **Bounded storage** — tombstone garbage collection is driven by
  component-wise-min vector-clock stability horizons.
- **Secure replication** — deltas are signed (Ed25519) by the originating
  replica and verified on ingestion; a Merkle-tree anti-entropy pass repairs
  divergence that delta exchange alone cannot heal.
- **Chaos-validated** — a deterministic test suite (DST) exercises partitions,
  clock skew, duplicates, reordering, and crash-restart.

## Architecture

```
src/crdtengine/
  types/          HLC, VectorClock, CellValue/LWWRegister, Op, CRDTRow, schemas
  storage/        StorageEngine ABC, MemoryEngine, SQLiteEngine, WAL
  engine/         merge (op application + delta extraction),
                  constraints (PK/unique/FK resolution),
                  gc (stability horizons + tombstones),
                  database (Database facade, crash replay)
  replication/    auth (Ed25519 identity), merkle (anti-entropy fingerprints),
                  sync (DeltaEnvelope + bidirectional delta sync), anti_entropy
proto/            replication.proto (normative wire contract)
tests/            unit, integration, and the DST chaos suite
```

A `Database` facade exposes the relational API and delegates to the storage
engine; replication streams *state deltas* (not an op log), signed with the
sender's Ed25519 identity. A Merkle sweep then fingerprints and repairs any
rows that drifted despite covered watermarks.

## Getting started

Requirements: **Python 3.10+**.

```bash
# editable install (development)
pip install -e .

# or just the dependencies
pip install -r requirements.txt
```

Run the test suite:

```bash
python -m pytest -q
```

## Quickstart

```python
from crdtengine import (
    ColumnSchema, TableSchema, FKSchema, FkPolicy,
    build_schemas, Database, MemoryEngine,
)

schemas, fks = build_schemas(
    [TableSchema("orgs", (ColumnSchema("id", "string", primary_key=True),
                          ColumnSchema("name", "string"))),
     TableSchema("users", (ColumnSchema("id", "string", primary_key=True),
                           ColumnSchema("email", "string", unique=True),
                           ColumnSchema("org_id", "string"))),
     TableSchema("tasks", (ColumnSchema("id", "string", primary_key=True),
                           ColumnSchema("title", "string"),
                           ColumnSchema("assignee_id", "string")))],
    [FKSchema("users", "org_id", "orgs", "id"),
     FKSchema("tasks", "assignee_id", "users", "id")],
)

a = Database("alice", schemas, fks, engine=MemoryEngine())
b = Database("bob",   schemas, fks, engine=MemoryEngine())

a.insert("orgs", {"id": "o1", "name": "Acme"})
a.insert("users", {"id": "u1", "email": "ada@acme.io", "org_id": "o1"})
b.insert("users", {"id": "u2", "email": "brad@acme.io", "org_id": "o1"})

a.sync_with(b)
assert a.snapshot_hash() == b.snapshot_hash()
```

For crash-durable storage, swap `MemoryEngine()` for `SQLiteEngine()` or pass
a `wal_path` — writes become WAL-framed before the in-memory state mutates.

## Core concepts

| Concept | Description |
|---|---|
| `HLC` | Hybrid logical clock — `(wall_time_ms, counter) + node_id`. Orders events causally and supplies the deterministic tie-break for concurrent writes. |
| `LWWRegister` | Last-writer-wins per-cell value. Merges compare `(wall, counter)` and break ties on the lexicographically smaller node id. |
| `CRDTExistence` | Add/remove-wins row marker (insert vs. tombstone), so deletes can never race away a concurrent create silently. |
| `CRDTRow` | A keyed bag of column registers plus the existence marker. |
| `VectorClock` | Node-id → sequence map used for delta watermarks and GC stability horizons. |
| `Op` | Versioned, self-delimiting wire operation carrying its own HLC. |
| `FkPolicy` | Cluster-wide strategy for resolving orphaned foreign keys (see below). |
| `Database` | The facade: `query`, `insert`, `update`, `delete`, `sync_with`, `snapshot_hash`. |

## Configuration — foreign-key policies

Configure one `FkPolicy` cluster-wide when the engine is instantiated:

| Policy               | Behavior                                                    |
|----------------------|-------------------------------------------------------------|
| `TOMBSTONE`          | Children survive; the FK keeps referencing the deleted parent. |
| `ORPHAN_SYNTHESIZE`  | A deterministic `synthetic` placeholder parent is created.   |
| `ORPHAN_QUARANTINE`  | The child is staged in `<table>__quarantine`.                |
| `CASCADE_PURGE`      | Delete propagates to referencing children when the parent tombstone is *newer* than the child insert. |

## Internals

### Wire protocol

The binary codec is documented by `proto/replication.proto` and implemented by
`Op.to_wire` / `Op.from_wire` (versioned, self-delimiting):

- `HLC` — 12-byte `[wall_time_ms u64 BE][counter u32 BE]` plus the replica id.
- `CellValue` — tagged union (string/int/float/bool/bytes/null).
- `DeltaOp` — op type, table, row_id, column values, HLC, optional Ed25519 signature.
- `VectorClock` — sorted node-id → seq entries (used for delta watermarks and
  stability horizons).

### WAL format

| Field              | Type            | Bytes |
|--------------------|-----------------|-------|
| magic              | `CRDTWAL\x01`   | 8     |
| frame: length      | `u32 BE`        | 4     |
| frame: crc32       | `u32 BE`        | 4     |
| frame: payload     | `Op.to_wire()`  | n     |

Recovery replays frames until the first checksum/framing violation; a clean
partial tail write is tolerated (an unwritten partial frame is treated as end).

## Deterministic chaos testing (DST)

`tests/test_dst_chaos.py` runs five replicas through scripted network
partitions, concurrent inserts/updates/deletes, clock skew, duplicated and
reordered deltas, signed sync, and WAL crash-restart. At quiescence every
replica must share an **identical `snapshot_hash()`** and satisfy PK-uniqueness,
email-uniqueness, and FK-integrity invariants.

```bash
CRDT_CHAOS_OPS=200 python -m pytest tests/test_dst_chaos.py -q
```

Scale the chaos with `CRDT_CHAOS_OPS` (default 40).

## Testing

```bash
python -m pytest -q                                  # everything (103 tests)
python -m pytest tests/test_dst_chaos.py -q          # time-travel chaos suite
CRDT_CHAOS_OPS=200 python -m pytest tests/test_dst_chaos.py -q   # stress it
```

Continuous integration (see `.github/workflows/ci.yml`) runs the full suite on
multiple Python versions and a chaos stress pass on every push and pull request
to `main`.

## Contributing

1. Fork the repository and create a feature branch.
2. Write a failing test for the change; keep behavior deterministic.
3. Run `python -m pytest -q` locally until green.
4. Open a pull request; CI verifies the suite before merge.

## License

[MIT](LICENSE) — see [`LICENSE`](LICENSE) for details.