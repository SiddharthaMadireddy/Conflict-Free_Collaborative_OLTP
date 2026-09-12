# Conflict-Free Collaborative OLTP

**A conflict-free replicated relational (OLTP) database engine for Python.**

Local-first by design. Every replica is a real relational database — typed
tables, primary/unique keys, foreign keys, WAL durability — with CRDT semantics
layered underneath, so replicas that sync across flaky or partitioned networks
still converge on the same final state without a coordinator, a server round
trip, or last-writer-wins data loss.

[![CI](https://github.com/MoulendraBalaji/Conflict-Free_Collaborative_OLTP/actions/workflows/ci.yml/badge.svg)](https://github.com/MoulendraBalaji/Conflict-Free_Collaborative_OLTP/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-%E2%89%A53.10-3776AB)](#requirements)
[![Version](https://img.shields.io/badge/version-1.0.0-2b7fff)](pyproject.toml)
[![License](https://img.shields.io/badge/license-MIT-brightgreen)](LICENSE)

---

## Why this exists

Offline-first products — collaborative editors, point-of-sale, field
inspections, edge/IoT — all hit the same wall: you want the *relational* model,
but you also need writes to succeed while a device is disconnected, and those
writes must *eventually agree* everywhere.

`crdt-relational-engine` removes that wall. It gives you:

- a real RDBMS surface (`query`, `insert`, `update`, `delete`), and
- CRDT convergence, so concurrent edits merge instead of clobbering.

No central coordinator. No conflict-resolution server. No async infrastructure.

## Highlights

:star: **Strong Eventual Consistency (SEC)** — every cell is an independent
`LWWRegister` guarded by an add/remove-wins row marker. Two replicas editing
disjoint columns both survive the merge.

:star: **Deterministic constraint convergence** — primary-key, unique,
composite-unique, and foreign-key conflicts resolve *identically* on every
replica from the same raw state.

:star: **Causal, drift-gated timestamps** — hybrid logical clocks (HLC) reject
hostile or badly-skewed wall clocks before a wrong timestamp poisons a merge.

:star: **Crash durability** — writes hit a CRC32-framed WAL *before* state
mutates; startup replay restores exactly where a crash left off.

:star: **Bounded storage** — tombstone GC uses vector-clock stability horizons,
so deleted data actually goes away instead of accumulating forever.

:star: **Secure replication** — every delta is Ed25519-signed by its origin and
verified on ingestion; a Merkle-tree anti-entropy sweep repairs the divergence
that pure delta exchange cannot.

:star: **Validated by chaos** — the deterministic test suite (DST) throws
partitions, clock skew, duplicated and reordered deltas, and crash-restart at
five replicas. At quiescence they must agree byte-for-byte.

> **Consistency model.** Replicas are *strongly eventually consistent*: reads see
> a database that converges as soon as replication catches up. `sync_with`
> guarantees both directions in a single bounded exchange.

## Contents

- [Getting started](#getting-started)
- [Quickstart](#quickstart)
- [Architecture](#architecture)
- [Core concepts](#core-concepts)
- [Replication & consistency](#replication--consistency)
- [Configuring foreign keys](#configuring-foreign-keys)
- [Internals](#internals)
  - [Wire protocol](#wire-protocol)
  - [Write-ahead log](#write-ahead-log)
- [Deterministic chaos testing](#deterministic-chaos-testing)
- [Project layout](#project-layout)
- [Contributing](#contributing)
- [License](#license)

## Getting started

<a name="requirements"></a>

**Requirements:** Python 3.10 or newer. The only runtime dependency is
`cryptography>=41` (Ed25519 signing).

```bash
# editable install (recommended for development)
pip install -e .

# or install dependencies directly
pip install -r requirements.txt

# run the full suite (unit, integration, and chaos)
python -m pytest -q
```

That's it. `crdt-engine` is a library — there is no server, daemon, or external
service to configure.

## Quickstart

```python
from crdtengine import (
    ColumnSchema, TableSchema, FKSchema,
    build_schemas, Database, MemoryEngine,
)

schemas, fks = build_schemas(
    [
        TableSchema("orgs", (
            ColumnSchema("id", "string", primary_key=True),
            ColumnSchema("name", "string"),
        )),
        TableSchema("users", (
            ColumnSchema("id", "string", primary_key=True),
            ColumnSchema("email", "string", unique=True),
            ColumnSchema("org_id", "string"),
        )),
        TableSchema("tasks", (
            ColumnSchema("id", "string", primary_key=True),
            ColumnSchema("title", "string"),
            ColumnSchema("assignee_id", "string"),
        )),
    ],
    [
        FKSchema("users", "org_id", "orgs", "id"),
        FKSchema("tasks", "assignee_id", "users", "id"),
    ],
)

alice = Database("alice", schemas, fks, engine=MemoryEngine())
bob   = Database("bob",   schemas, fks, engine=MemoryEngine())

alice.insert("orgs", {"id": "o1", "name": "Acme"})
alice.insert("users", {"id": "u1", "email": "ada@acme.io", "org_id": "o1"})
bob.insert("users",   {"id": "u2", "email": "brad@acme.io", "org_id": "o1"})

alice.sync_with(bob)
assert alice.snapshot_hash() == bob.snapshot_hash()
```

Durable storage is a one-line swap — pass `SQLiteEngine()` or a `wal_path` and
every write becomes WAL-framed before the in-memory state changes.

## Architecture

Replication copies **state, not an op log.** A `Database` facade exposes the
relational API and hands work to a pluggable `StorageEngine`; delta streams
carry full row state and each cell's own HLC, which is what keeps merges
commutative, idempotent, and immune to duplicate or reordered delivery.

```
                 ┌─────────────────────────────────────────────┐
                 │                    client                   │
                 │        query · insert · update · delete     │
                 └──────────────────────┬──────────────────────┘
                                        │
                 ┌──────────────────────▼──────────────────────┐
                 │                  Database                   │
                 │  constraints · HLC · GC · recovery · sync   │
                 └───────┬──────────────────────────┬──────────┘
                         │                          │
              ┌──────────▼──────────┐    ┌──────────▼──────────┐
              │    StorageEngine    │    │     Replication     │
              │ in-memory · SQLite  │    │  Ed25519 · Merkle   │
              │  WAL (CRC32-framed) │    │  delta · reconcile  │
              └─────────────────────┘    └─────────────────────┘
```

## Core concepts

| Concept | What it is | Why it matters |
|---|---|---|
| **HLC** | Hybrid logical clock — `(wall_time_ms, counter)` with a node id tie-break | Orders events causally across replicas; `(wall, counter)` wins merges, smaller node id breaks draws |
| **LWWRegister** | Last-writer-wins value per cell | Concurrent writers to *different* columns never interfere; a clear winner exists per column |
| **CRDTExistence** | Add/remove-wins row marker | A delete can never silently win against a concurrent insert that preceded it |
| **CRDTRow** | Keyed bag of column registers + existence marker | The atomic unit of storage, fingerprinting, and repair |
| **VectorClock** | `node → sequence` map | Delta watermarks + the proof that a tombstone can be garbage-collected |
| **Op** | Versioned, self-delimiting wire operation | Every delta carries its own timestamp and travels safely over any transport |
| **Snapshot hash** | SHA-256 over the resolved view | The single number two replicas compare to ask "are we converged?" |

## Replication & consistency

A sync round has three layers:

```text
1. Delta exchange   scan_deltas(peer_clock) -> signed Op stream
2. Anti-entropy     Merkle fingerprints -> rebuild rows whose digest disagrees
3. Watermark fold   peer clock feeds the tombstone-GC stability tracker
```

Step 1 is cheap and covers the common case. Step 2 exists because delta sync
assumes *reliable delivery of every observed watermark* — a dropped packet or a
long partition can leave a peer's clock "covering" a row it never actually
materialized. The Merkle sweep fingerprints both sides and re-emits exactly
those rows in full, which is what keeps chaos runs convergent.

Write conflict semantics per cell are last-writer-wins; per row they are
add/remove-wins. Structural conflicts — two writers inserting the same PK, or
deleting a parent a user still references — are resolved *deterministically*:
any two replicas that reach the same raw state reach the same answers.

## Configuring foreign keys

Foreign-key conflicts can't be left dangling. Pick one `FkPolicy` for the whole
cluster when constructing the engine:

| Policy | Behavior |
|---|---|
| `TOMBSTONE` | Children survive; the FK keeps pointing at the deleted parent |
| `ORPHAN_SYNTHESIZE` | A deterministic, `synthetic` placeholder parent is created |
| `ORPHAN_QUARANTINE` | The child is staged into `<table>__quarantine` |
| `CASCADE_PURGE` | Delete propagates to children only when the parent tombstone is *newer* than the child insert |

## Internals

### Wire protocol

`proto/replication.proto` is the normative contract; `Op.to_wire` /
`Op.from_wire` implement a versioned, self-delimiting binary codec:

| Payload | Encoding |
|---|---|
| `HLC` | 12 bytes — `wall_time_ms u64 BE`, `counter u32 BE` (the replica id rides in the op envelope, not the clock) |
| `CellValue` | Tagged union: string / int / float / bool / bytes / null, each with a length prefix where it needs one |
| `DeltaOp` | `version + op-type tag`, node id, HLC, table, row id, column count, then each `(column name, CellValue)`; a `DeltaEnvelope` sets transport and Ed25519 signature |
| `VectorClock` | `>` count, then `node → seq` (`str u16`, `seq u64`) |

### Write-ahead log

| Field | Type | Bytes |
|---|---|---|
| magic | `CRDTWAL\x01` | 8 |
| frame length | `u32 BE` | 4 |
| frame crc32 | `u32 BE` | 4 |
| frame payload | `Op.to_wire()` | n |

Recovery replays frames until the first framing/checksum violation. A partial
tail write is treated as end-of-log rather than corruption.

## Deterministic chaos testing

`tests/test_dst_chaos.py` is the engine's stress test. Five replicas run scripted
local mutations through **network partitions, fragment graphs, clock skew,
duplicated and shuffled deltas, signed sync, and WAL crash-restart**; then
every replica must produce an identical `snapshot_hash()`, keep `email` unique
across replicas, and satisfy every foreign key.

```bash
python -m pytest tests/test_dst_chaos.py -q                       # default scale
CRDT_CHAOS_OPS=200 python -m pytest tests/test_dst_chaos.py -q    # crank it up
```

Continuous integration runs the full suite and a `CRDT_CHAOS_OPS=80` chaos pass
on Python 3.11, 3.12, and 3.13 for every push and pull request (see
`.github/workflows/ci.yml`).

## Project layout

```
src/crdtengine/
  types/          HLC, VectorClock, CellValue/LWWRegister, Op, CRDTRow, schemas
  storage/        StorageEngine (ABC), MemoryEngine, SQLiteEngine, WAL
  engine/         merge, constraints, gc, database (facade + crash replay)
  replication/    auth (Ed25519), merkle, sync (delta + envelopes), anti_entropy
proto/            replication.proto        # normative wire contract
tests/            unit, integration, and the DST chaos suite
```

## Contributing

1. Fork and create a feature branch.
2. Add a failing test — this engine only changes through tests.
3. Keep everything deterministic; no wall-clock or RNG dependence in logic.
4. Run `python -m pytest -q` and the chaos suite locally.
5. Open a pull request. CI verifies the full matrix before merge.

## License

MIT. See [LICENSE](LICENSE).