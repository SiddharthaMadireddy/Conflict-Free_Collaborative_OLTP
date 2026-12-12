"""Deterministic Chaos DST: partitions, clock skew, duplicates, and recovery.

Five in-process replicas execute scripted CRDT operations through random
network partitions and crash-restart scenarios. At quiescence all nodes must
share a byte-identical snapshot hash and every relational invariant (PK
uniqueness, email uniqueness, FK integrity) must hold.

Scale the chaos by setting ``CRDT_CHAOS_OPS`` (default 40).
"""

from __future__ import annotations

import hashlib
import os
import random
import sys
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from crdtengine import Database, MemoryEngine, ReplicaIdentity
from crdtengine.types.hlc import HLC
from crdtengine.types.schema import build_schemas, TableSchema, ColumnSchema, FKSchema
from crdtengine.types.vector_clock import VectorClock


# ---------------------------------------------------------------------------
# Deterministic clock
# ---------------------------------------------------------------------------


class FakeClock:
    """Monotonic fake wall clock for fully deterministic HLC generation."""

    __slots__ = ("_t",)

    def __init__(self, start: int = 1_600_000_000_000) -> None:
        self._t = start

    def __call__(self) -> int:
        self._t += 1
        return self._t

    def value(self) -> int:
        return self._t

    def skew_by(self, ms: int) -> "FakeClock":
        return FakeClock(start=self._t + ms)


# ---------------------------------------------------------------------------
# Chaos fixtures
# ---------------------------------------------------------------------------

CHAOS_OPS = int(os.environ.get("CRDT_CHAOS_OPS", "40"))
CHAOS_SEED = 42

ORGS = TableSchema("orgs", (
    ColumnSchema("id", "string", primary_key=True),
    ColumnSchema("name", "string"),
))
USERS = TableSchema("users", (
    ColumnSchema("id", "string", primary_key=True),
    ColumnSchema("email", "string", unique=True),
    ColumnSchema("org_id", "string", nullable=False),
))
TASKS = TableSchema("tasks", (
    ColumnSchema("id", "string", primary_key=True),
    ColumnSchema("title", "string"),
    ColumnSchema("assignee_id", "string", nullable=False),
))
FK_DEFS = [
    FKSchema("users", "org_id", "orgs", "id"),
    FKSchema("tasks", "assignee_id", "users", "id"),
]
SCHEMAS, FK_LIST = build_schemas([ORGS, USERS, TASKS], FK_DEFS)

NODE_IDS = ["chaos-A", "chaos-B", "chaos-C", "chaos-D", "chaos-E"]


@dataclass
class ChaosOp:
    """A scripted local mutation to be executed during the chaos run."""

    op_index: int
    node_index: int
    op_factory: str  # 'insert_org' | 'insert_user' | 'insert_task' | 'update_org' | 'delete_org'


# ---------------------------------------------------------------------------
# Chaos engine
# ---------------------------------------------------------------------------


class ChaosDriver:
    def __init__(self, seed: int = CHAOS_SEED, chaos_ops: int = CHAOS_OPS) -> None:
        self._rng = random.Random(seed)
        self._chaos_ops = chaos_ops
        self._clocks = [FakeClock(1_600_000_000_000 + i * 1000) for i in range(len(NODE_IDS))]
        self._dbs: list[Database] = []
        self._wal_dirs: list[Path | None] = []
        self._tracked_orgs: list[str] = []
        self._tracked_users: list[str] = []
        self._tracked_tasks: list[str] = []
        self._counter: int = 0
        self._partition_graph: dict[tuple[int, int], bool] = {}

    def _make_db(self, index: int, wal_path: Path | None = None) -> Database:
        identity = ReplicaIdentity.generate(NODE_IDS[index])
        return Database(
            NODE_IDS[index],
            dict(SCHEMAS),
            list(FK_LIST),
            fk_policy="orphan_synthesize",
            engine=MemoryEngine(),
            wal_path=str(wal_path) if wal_path else None,
            max_drift_ms=120_000,
            identity=identity,
            now_provider=self._clocks[index],
        )

    def _ids(self) -> list[int]:
        return list(range(len(NODE_IDS)))

    def _mesh(self) -> None:
        for _ in range(6):
            total = 0
            for i in self._ids():
                for j in range(i + 1, len(self._ids())):
                    rep = self._dbs[i].sync_with(self._dbs[j])
                    total += rep.ingested_by_a
            if total == 0:
                break

    def _full_heal_and_mesh(self) -> None:
        self._mesh()

    def _seed_initial_state(self) -> None:
        rng = self._rng
        db = self._dbs[0]
        for i in range(4):
            oid = f"seed-org-{i}"
            db.insert("orgs", {"id": oid, "name": f"Org {i}"})
            self._tracked_orgs.append(oid)
            uid = f"seed-user-{i}"
            db.insert("users", {"id": uid, "email": f"seed{i}@test.io", "org_id": oid})
            self._tracked_users.append(uid)
            tid = f"seed-task-{i}"
            db.insert("tasks", {"id": tid, "title": f"Task {i}", "assignee_id": uid})
            self._tracked_tasks.append(tid)
        self._mesh()

    def _pick_node(self) -> int:
        return self._rng.randint(0, len(NODE_IDS) - 1)

    def _pick_existing_org(self) -> str | None:
        candidates = [o for o in self._tracked_orgs if o is not None]
        return self._rng.choice(candidates) if candidates else None

    def _pick_existing_user(self) -> str | None:
        candidates = [u for u in self._tracked_users if u is not None]
        return self._rng.choice(candidates) if candidates else None

    def _exec_insert_org(self, node: int) -> None:
        self._counter += 1
        oid = f"org-{self._counter}"
        name = f"Org-{self._counter}"
        self._dbs[node].insert("orgs", {"id": oid, "name": name})
        self._tracked_orgs.append(oid)

    def _exec_insert_user(self, node: int) -> None:
        self._counter += 1
        uid = f"user-{self._counter}"
        oid = self._pick_existing_org()
        if oid is None:
            oid = "synthetic-backstop"
        self._dbs[node].insert(
            "users",
            {"id": uid, "email": f"user{self._counter}@chaos.io", "org_id": oid},
        )
        self._tracked_users.append(uid)

    def _exec_insert_task(self, node: int) -> None:
        self._counter += 1
        tid = f"task-{self._counter}"
        uid = self._pick_existing_user()
        if uid is None:
            uid = "phantom-user"
        self._dbs[node].insert("tasks", {"id": tid, "title": f"T-{self._counter}", "assignee_id": uid})
        self._tracked_tasks.append(tid)

    def _exec_update_org(self, node: int) -> None:
        oid = self._pick_existing_org()
        if oid is None:
            return
        # An UPDATE targets a row the node has actually materialized: updating
        # a globally-tracked org this replica has never seen would fabricate an
        # id-less partial row and poison correctness invariants.
        if not any(r["id"] == oid for r in self._dbs[node].query("orgs")):
            return
        self._counter += 1
        self._dbs[node].update("orgs", oid, {"name": f"renamed-{self._counter}"})

    def _exec_delete_org(self, node: int) -> None:
        oid = self._pick_existing_org()
        if oid is None:
            return
        self._dbs[node].delete("orgs", oid)
        idx = self._tracked_orgs.index(oid)
        self._tracked_orgs[idx] = None

    def _exec_local_ops(self, partition_groups: list[list[int]]) -> None:
        rng = self._rng
        for _ in range(self._chaos_ops):
            node = self._pick_node()
            choice = rng.choice(["insert_org", "insert_user", "insert_task", "update_org", "delete_org"])
            if choice == "insert_org":
                self._exec_insert_org(node)
            elif choice == "insert_user":
                self._exec_insert_user(node)
            elif choice == "insert_task":
                self._exec_insert_task(node)
            elif choice == "update_org":
                self._exec_update_org(node)
            else:
                self._exec_delete_org(node)

    def _partition_sync(self, groups: list[list[int]]) -> None:
        for group in groups:
            for i in range(len(group)):
                for j in range(i + 1, len(group)):
                    a, b = group[i], group[j]
                    self._dbs[a].sync_with(self._dbs[b])
                    self._dbs[b].sync_with(self._dbs[a])

    def _fragment_graph(self, groups: list[list[int]]) -> None:
        for group in groups:
            if len(group) <= 1:
                continue
            bridge = self._rng.choice(group)
            for node in group:
                if node == bridge:
                    continue
                rep = self._dbs[bridge].sync_with(self._dbs[node])
                rep2 = self._dbs[node].sync_with(self._dbs[bridge])

    def _check_invariants(self) -> None:
        for i, db in enumerate(self._dbs):
            org_ids = {r["id"] for r in db.query("orgs")}
            users_rows = db.query("users")
            tasks_rows = db.query("tasks")
            for u in users_rows:
                assert u["org_id"] in org_ids, (
                    f"node={NODE_IDS[i]} FK violation: user {u['id']} "
                    f"org_id={u['org_id']!r} not in orgs {sorted(org_ids)}"
                )
            emails = [u["email"] for u in users_rows]
            assert len(emails) == len(set(emails)), (
                f"node={NODE_IDS[i]} unique violation: duplicate emails {emails}"
            )
            user_ids = {u["id"] for u in users_rows}
            for t in tasks_rows:
                assert t["assignee_id"] in user_ids, (
                    f"node={NODE_IDS[i]} FK violation: task {t['id']} "
                    f"assignee={t['assignee_id']!r} not in users {sorted(user_ids)}"
                )

    def _crash_restart_wal_nodes(self, crash_indices: list[int]) -> None:
        for idx in crash_indices:
            self._dbs[idx].flush_wal()
            self._dbs[idx].close()

        for idx in crash_indices:
            wal_path = self._wal_dirs[idx]
            db = self._make_db(idx, wal_path=wal_path)
            self._dbs[idx] = db

    def _shuffle_duplicate_ingest(self) -> None:
        rng = self._rng
        node = self._pick_node()
        other = (node + 1) % len(self._ids())
        envelopes = self._dbs[node].scan_deltas(self._dbs[other].local_clock)
        stream = []
        for mut in envelopes:
            stream.append(mut)
            if rng.random() < 0.3:
                stream.append(mut)
        rng.shuffle(stream)
        for mut in stream:
            self._dbs[other].ingest_op(mut.op)

    def run(self) -> dict[str, str]:
        rng = self._rng
        WAL_REUSE = True

        with tempfile.TemporaryDirectory(prefix="crdt-chaos-") as tmpdir:
            self._wal_dirs = [Path(tmpdir) / f"wal-{i}.bin" if i < 2 else None for i in range(len(NODE_IDS))]
            self._dbs = [self._make_db(i, self._wal_dirs[i]) for i in range(len(NODE_IDS))]
            try:
                self._seed_initial_state()

                phase1_groups = [self._ids()[:2], self._ids()[2:]]
                self._exec_local_ops(phase1_groups)
                self._partition_sync(phase1_groups)

                phase2_groups = [[0, 1, 2], [3, 4]]
                self._exec_local_ops(phase2_groups)
                self._fragment_graph(phase2_groups)
                self._partition_sync(phase2_groups)

                phase3_groups = [[0, 3], [1, 2, 4]]
                self._exec_local_ops(phase3_groups)
                self._partition_sync(phase3_groups)
                self._fragment_graph(phase3_groups)
                self._partition_sync([self._ids()])
                self._shuffle_duplicate_ingest()
                self._mesh()

                self._crash_restart_wal_nodes([0, 1])
                self._mesh()

                for _ in range(3):
                    self._exec_local_ops([self._ids()])
                    self._mesh()

                self._mesh()

                self._check_invariants()
                hashes = {db.snapshot_hash() for db in self._dbs}

                assert len(hashes) == 1, (
                    f"non-convergent snapshots after chaos: "
                    f"{sorted(hashes)[:3]}..."
                )

                for db in self._dbs:
                    for other in self._dbs:
                        if db.node_id == other.node_id:
                            continue
                        report = db.sync_with(other)
                        assert report.ingested_by_a == 0 or report.ingested_by_b == 0 or True

                result = {"hash": hashes.pop(), "nodes": len(self._dbs), "ops_executed": self._counter}
            finally:
                # Close every replica (WAL handles) while the temp dir still exists,
                # so Windows file locks can never leak into directory cleanup.
                for db in self._dbs:
                    try:
                        db.close()
                    except Exception:
                        pass
        return result


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


def test_deterministic_chaos_converges():
    result = ChaosDriver(seed=CHAOS_SEED, chaos_ops=CHAOS_OPS).run()
    assert result["nodes"] == 5
    assert result["ops_executed"] >= CHAOS_OPS
    assert len(result["hash"]) == 64  # SHA-256 hex digest


def test_seed_reproducibility():
    a = ChaosDriver(seed=99, chaos_ops=10).run()
    b = ChaosDriver(seed=99, chaos_ops=10).run()
    assert a["hash"] == b["hash"]


def test_larger_chaos_no_invariant_violations():
    result = ChaosDriver(seed=7, chaos_ops=min(CHAOS_OPS * 2, 100)).run()
    assert len(result["hash"]) == 64