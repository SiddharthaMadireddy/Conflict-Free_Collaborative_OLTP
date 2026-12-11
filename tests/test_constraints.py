"""Constraint resolution tests: PK, unique, composite unique, FK policies."""

from __future__ import annotations

import pytest

from crdtengine import (
    ColumnSchema,
    Database,
    FkPolicy,
    FKSchema,
    TableSchema,
)
from crdtengine.types.hlc import HLC
from crdtengine.types.op import Op
from crdtengine.types.schema import build_schemas
from crdtengine.types.value import CellValue
from tests.fixtures import catalog_schema, mem_db, node_id


def _ts(wall: int, node: str, counter: int = 0) -> HLC:
    return HLC(wall, counter, node)


def _org_insert(row_id: str, org_id: str, name: str, ts: HLC) -> Op:
    return Op.insert(
        "orgs",
        row_id,
        {"id": CellValue.string(org_id), "name": CellValue.string(name)},
        ts,
    )


class TestPrimaryKey:
    def test_conflicting_pk_value_tombstones_loser(self):
        schemas, fks = catalog_schema()
        db = Database(node_id(), schemas, fks, fk_policy=FkPolicy.TOMBSTONE)
        db.ingest_op(_org_insert("r1", "x", "first", _ts(100, "a")))
        db.ingest_op(_org_insert("r2", "x", "second", _ts(200, "b")))
        rows = db.query("orgs")
        assert len(rows) == 1
        assert rows[0]["id"] == "x"
        # deterministic winner: smaller row_id ("r1") keeps the value row.
        assert rows[0]["name"] == "first"
        assert db.query_one("orgs", "r2") is None
        assert db.raw_row("orgs", "r2").is_alive() is False


class TestUnique:
    def test_duplicate_email_mutates_loser(self):
        schemas, fks = catalog_schema()
        db = Database(node_id(), schemas, fks, fk_policy=FkPolicy.TOMBSTONE)
        db.ingest_op(
            Op.insert(
                "users",
                "u1",
                {"id": CellValue.string("u1"), "email": CellValue.string("dup@x.io")},
                _ts(100, "a"),
            )
        )
        db.ingest_op(
            Op.insert(
                "users",
                "u2",
                {"id": CellValue.string("u2"), "email": CellValue.string("dup@x.io")},
                _ts(200, "b"),
            )
        )
        rows = {r["id"]: r for r in db.query("users")}
        assert rows["u1"]["email"] == "dup@x.io"
        assert rows["u2"]["email"].startswith("dup@x.io#conflict#u2")
        emails = [r["email"] for r in db.query("users")]
        assert len(emails) == len(set(emails))

    def test_null_unique_values_do_not_conflict(self):
        schemas, fks = catalog_schema()
        db = Database(node_id(), schemas, fks, fk_policy=FkPolicy.TOMBSTONE)
        db.ingest_op(
            Op.insert(
                "users",
                "u1",
                {"id": CellValue.string("u1"), "email": CellValue.null()},
                _ts(100, "a"),
            )
        )
        db.ingest_op(
            Op.insert(
                "users",
                "u2",
                {"id": CellValue.string("u2"), "email": CellValue.null()},
                _ts(200, "b"),
            )
        )
        assert len(db.query("users")) == 2


class TestCompositeUnique:
    def _schema(self):
        pairs = TableSchema(
            "pairs",
            (
                ColumnSchema("id", "string", primary_key=True),
                ColumnSchema("a", "string"),
                ColumnSchema("b", "string"),
            ),
            composite_unique=(("a", "b"),),
        )
        return build_schemas([pairs], [])

    def test_duplicate_composite_mutates_last_column(self):
        schemas, fks = self._schema()
        db = Database(node_id(), schemas, fks)
        ts = _ts(100, "a")
        db.ingest_op(
            Op.insert(
                "pairs",
                "p1",
                {"id": CellValue.string("p1"), "a": CellValue.string("x"), "b": CellValue.string("y")},
                ts,
            )
        )
        db.ingest_op(
            Op.insert(
                "pairs",
                "p2",
                {"id": CellValue.string("p2"), "a": CellValue.string("x"), "b": CellValue.string("y")},
                _ts(200, "b"),
            )
        )
        rows = {r["id"]: r for r in db.query("pairs")}
        assert rows["p1"]["a"] == "x" and rows["p1"]["b"] == "y"
        assert rows["p2"]["a"] == "x"
        assert rows["p2"]["b"].startswith("y#conflict#p2")


class TestForeignKeyPolicies:
    def test_tombstone_keeps_reference(self):
        db = mem_db(policy=FkPolicy.TOMBSTONE, seed_orgs=1)
        [org] = db.query("orgs")
        db.delete("orgs", org["id"])
        users = db.query("users")
        assert users and users[0]["org_id"] == org["id"]
        assert not any(o["id"] == org["id"] for o in db.query("orgs"))

    def test_orphan_synthesize_creates_placeholder(self):
        db = mem_db(policy=FkPolicy.ORPHAN_SYNTHESIZE, seed_orgs=0)
        db.insert("users", {"id": "ghost-user", "email": "g@x.io", "org_id": "nope"})
        orgs = {o["id"] for o in db.query("orgs")}
        assert "nope" in orgs
        users = {u["id"] for u in db.query("users")}
        assert "ghost-user" in users
        # The synthesized parent row is flagged and consistent everywhere.
        raw = db.raw_row("orgs", "nope")
        assert raw is not None and raw.synthetic is True

    def test_orphan_quarantine_stages_child(self):
        db = mem_db(policy=FkPolicy.ORPHAN_QUARANTINE, seed_orgs=0)
        db.insert("users", {"id": "orphan-u", "email": "o@x.io", "org_id": "missing"})
        assert db.query("users") == []
        quarantine = db.quarantine_snapshot()
        staged = quarantine["users__quarantine"]
        assert any(row["id"] == "orphan-u" for row in staged)

    def test_cascade_purge_propagates_through_chain(self):
        schemas, fks = catalog_schema()
        db = Database(node_id(), schemas, fks, fk_policy=FkPolicy.CASCADE_PURGE)
        org = db.insert("orgs", {"id": "o1", "name": "Acme"})
        user = db.insert("users", {"id": "u1", "email": "a@x.io", "org_id": org})
        task = db.insert("tasks", {"id": "t1", "title": "work", "assignee_id": user})
        db.delete("orgs", org)
        assert db.query("orgs") == []
        assert db.query("users") == []
        assert db.query("tasks") == []
        assert db.query_one("users", user) is None
        assert db.query_one("tasks", task) is None

    def test_cascade_requires_newer_parent_delete(self):
        # Child inserted AFTER the parent delete: parent tombstone HLC (100) is
        # NOT newer than child's alive HLC (200), so the reference survives.
        schemas, fks = catalog_schema()
        db = Database(node_id(), schemas, fks, fk_policy=FkPolicy.CASCADE_PURGE)
        db.ingest_op(_org_insert("r1", "o1", "gone", _ts(100, "a")))
        db.ingest_op(Op.delete("orgs", "r1", _ts(150, "a")))
        db.ingest_op(
            Op.insert(
                "users",
                "u-new",
                {
                    "id": CellValue.string("u-new"),
                    "email": CellValue.string("late@x.io"),
                    "org_id": CellValue.string("o1"),
                },
                _ts(200, "b"),
            )
        )
        assert db.query_one("users", "u-new") is not None


class TestDeterminism:
    def test_same_raw_state_same_view(self):
        schemes, fks = catalog_schema()
        ops = [
            _org_insert("r1", "dup", "first", _ts(100, "a")),
            _org_insert("r2", "dup", "second", _ts(200, "b")),
            Op.insert(
                "users",
                "u1",
                {
                    "id": CellValue.string("u1"),
                    "email": CellValue.string("dup@x.io"),
                    "org_id": CellValue.null(),
                },
                _ts(110, "a"),
            ),
        ]
        from crdtengine.engine.merge import merge_ops
        from crdtengine.engine.constraints import resolve_snapshot, snapshot_hash

        for policy in FkPolicy:
            a = resolve_snapshot(merge_ops(ops), schemes, fks, policy)
            b = resolve_snapshot(merge_ops(list(reversed(ops))), schemes, fks, policy)
            assert snapshot_hash(a) == snapshot_hash(b)

    def test_db_level_deterministic_resolution(self):
        db_a = mem_db(policy=FkPolicy.ORPHAN_QUARANTINE, seed_orgs=2)
        db_b = mem_db(policy=FkPolicy.ORPHAN_QUARANTINE, seed_orgs=2)
        db_b.sync_with(db_a)
        assert db_a.snapshot_hash() == db_b.snapshot_hash()

    def test_schema_rejects_duplicate_columns_and_reserved_quarantine_suffix(self):
        from crdtengine.errors import SchemaError

        with pytest.raises(SchemaError):
            TableSchema(
                "dup",
                (
                    ColumnSchema("id", "string", primary_key=True),
                    ColumnSchema("id", "string"),
                ),
            )
        db = mem_db(seed_orgs=0)
        with pytest.raises(SchemaError):
            db.declare_table(
                TableSchema(
                    "users__quarantine",
                    (ColumnSchema("id", "string", primary_key=True),),
                )
            )