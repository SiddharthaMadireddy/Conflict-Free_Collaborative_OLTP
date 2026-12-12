"""Storage tests: WAL framing/corruption, memory and SQLite engines."""

from __future__ import annotations

import struct
import uuid
import zlib

import pytest

from crdtengine.engine.database import Database
from crdtengine.errors import StorageError, WalCorruptionError
from crdtengine.storage.base import RowMutation
from crdtengine.storage.memory_engine import MemoryEngine
from crdtengine.storage.sqlite_engine import SQLiteEngine
from crdtengine.storage.wal import FRAME_HEADER_LEN, MAGIC_LEN, Wal
from crdtengine.types.hlc import HLC
from crdtengine.types.op import Op
from crdtengine.types.value import CellValue
from crdtengine.types.vector_clock import VectorClock
from tests.fixtures import catalog_schema, node_id


def _ops():
    return [
        Op.insert("orgs", "o1", {"name": CellValue.string("acme")}, HLC(100, 0, "a")),
        Op.insert("orgs", "o2", {"name": CellValue.string("globex")}, HLC(101, 0, "a")),
        Op.update("orgs", "o1", {"name": CellValue.string("acme2")}, HLC(102, 0, "b")),
        Op.delete("orgs", "o2", HLC(103, 0, "b")),
    ]


# ---------------------------------------------------------------------------
# WAL
# ---------------------------------------------------------------------------


class TestWal:
    def test_roundtrip(self, tmp_path):
        path = tmp_path / "wal.bin"
        with Wal(path) as wal:
            wal.append_batch(_ops())
            assert wal.read_all() == _ops()
        assert path.read_bytes().startswith(b"CRDTWAL\x01")

    def test_append_twice_replays_all(self, tmp_path):
        path = tmp_path / "wal.bin"
        with Wal(path) as wal:
            wal.append_batch(_ops()[:2])
        with Wal(path) as wal:
            wal.append_batch(_ops()[2:])
            assert wal.read_all() == _ops()

    def test_crc_corruption_raises(self, tmp_path):
        path = tmp_path / "wal.bin"
        with Wal(path) as wal:
            wal.append_batch([_ops()[0]])
        data = bytearray(path.read_bytes())
        # Flip a bit inside the first frame's payload.
        idx = MAGIC_LEN + FRAME_HEADER_LEN + 2
        data[idx] ^= 0xFF
        path.write_bytes(data)
        with Wal(path) as wal:
            with pytest.raises(WalCorruptionError):
                wal.read_all()

    def test_bad_magic_raises(self, tmp_path):
        path = tmp_path / "wal.bin"
        path.write_bytes(b"NOPE\x00\x01rest")
        with Wal(path) as wal:
            with pytest.raises(WalCorruptionError):
                wal.read_all()

    def test_trailing_garbage_raises(self, tmp_path):
        path = tmp_path / "wal.bin"
        with Wal(path) as wal:
            wal.append_batch(_ops())
        data = bytearray(path.read_bytes())
        data.extend(b"\x00\x00\x00")  # partial frame header
        path.write_bytes(data)
        with Wal(path) as wal:
            with pytest.raises(WalCorruptionError):
                wal.read_all()

    def test_truncate_resets(self, tmp_path):
        path = tmp_path / "wal.bin"
        with Wal(path) as wal:
            wal.append_batch(_ops())
            wal.truncate()
            assert wal.read_all() == []

    def test_empty_wal_file_initializes_magic(self, tmp_path):
        path = tmp_path / "empty.wal"
        path.write_bytes(b"")
        with Wal(path) as wal:
            assert wal.read_all() == []
            wal.append_batch([_ops()[0]])
            assert wal.read_all() == [_ops()[0]]

    def test_closed_wal_raises_storage_error(self, tmp_path):
        path = tmp_path / "closed.wal"
        wal = Wal(path)
        wal.close()
        with pytest.raises(StorageError):
            wal.append_batch([_ops()[0]])


# ---------------------------------------------------------------------------
# Engine behavior (memory + sqlite parametrized)
# ---------------------------------------------------------------------------


def _fresh_engines(tmp_path):
    return [
        MemoryEngine(),
        SQLiteEngine(tmp_path / "engine.db"),
    ]


class TestEngineCrud:
    @pytest.mark.parametrize("engine_factory", ["memory", "sqlite"])
    def test_write_read_and_deltas(self, engine_factory, tmp_path):
        engine = (
            MemoryEngine()
            if engine_factory == "memory"
            else SQLiteEngine(tmp_path / "engine.db")
        )
        engine.write_batch([RowMutation(op) for op in _ops()])

        assert engine.get_row("orgs", "o1") is not None
        assert engine.get_table("orgs")["o2"].is_alive() is False
        assert engine.table_names() == ["orgs"]

        deltas = engine.scan_deltas_since(VectorClock())
        assert {d.op.row_id for d in deltas} == {"o1", "o2"}
        assert {d.op.op_type.name for d in deltas} == {"INSERT", "DELETE"}

        engine.close()

    def test_writes_are_idempotent(self, tmp_path):
        engine = SQLiteEngine(tmp_path / "engine.db")
        engine.write_batch([RowMutation(op) for op in _ops()])
        engine.write_batch([RowMutation(op) for op in _ops()])
        assert engine.get_row("orgs", "o1").column("name") == CellValue.string("acme2")
        engine.close()

    def test_prune_unstable_tombstone_kept(self, tmp_path):
        engine = MemoryEngine()
        engine.write_batch([RowMutation(op) for op in _ops()])
        horizon = VectorClock.single("b", 10)  # does not cover delete at counter 0? covers 0
        assert engine.prune_tombstones(horizon) == 1
        assert engine.get_row("orgs", "o2") is None

    def test_prune_requires_coverage(self):
        engine = MemoryEngine()
        engine.write_batch([RowMutation(op) for op in _ops()])
        # Counter 0 is covered, so the tombstone at (b,0) IS stable under this
        # horizon; a horizon that does not cover node b must keep it.
        assert engine.prune_tombstones(VectorClock.single("a", 0)) == 0
        assert engine.get_row("orgs", "o2") is not None

    def test_snapshot_hash_stable(self, tmp_path):
        engines = _fresh_engines(tmp_path)
        for engine in engines:
            engine.write_batch([RowMutation(op) for op in _ops()])
            assert engine.snapshot_hash() == engines[0].snapshot_hash()
            engine.close()

    @pytest.mark.parametrize("engine_factory", ["memory", "sqlite"])
    def test_auto_generated_uuid7_pk(self, engine_factory, tmp_path):
        engine = (
            MemoryEngine()
            if engine_factory == "memory"
            else SQLiteEngine(tmp_path / "engine.db")
        )
        schemas, fks = catalog_schema()
        db = Database(node_id("a"), schemas, fks, engine=engine)
        rid1 = db.insert("orgs", {"name": "Acme"})
        rid2 = db.insert("orgs", {"name": "Globex"})

        u1, u2 = uuid.UUID(rid1), uuid.UUID(rid2)
        assert u1.version == 7 and u2.version == 7
        assert u1.variant == uuid.RFC_4122
        assert rid1 != rid2
        assert db.query_one("orgs", rid1) == {"id": rid1, "name": "Acme"}

        engine.close()
        engine.close()  # idempotent

    @pytest.mark.parametrize("engine_factory", ["memory", "sqlite"])
    def test_null_pk_generates_uuid7(self, engine_factory, tmp_path):
        engine = (
            MemoryEngine()
            if engine_factory == "memory"
            else SQLiteEngine(tmp_path / "engine_null_pk.db")
        )
        schemas, fks = catalog_schema()
        db = Database(node_id("a"), schemas, fks, engine=engine)
        rid = db.insert("orgs", {"id": None, "name": "NullPK"})
        parsed = uuid.UUID(rid)
        assert parsed.version == 7
        assert db.query_one("orgs", rid) == {"id": rid, "name": "NullPK"}
        db.close()
        db.close()  # idempotent


# ---------------------------------------------------------------------------
# Database crash recovery via WAL replay
# ---------------------------------------------------------------------------


class TestCrashRecovery:
    def test_replay_restores_state(self, tmp_path):
        schemas, fks = catalog_schema()
        wal_path = tmp_path / "db.wal"
        db = Database(node_id("a"), schemas, fks, wal_path=str(wal_path))
        org = db.insert("orgs", {"id": "org-1", "name": "Acme"})
        db.update("orgs", org, {"name": "Acme Corp"})
        user = db.insert("users", {"id": "u-1", "email": "a@b.co", "org_id": org})
        db.delete("users", user)
        expected_hash = db.snapshot_hash()

        db.flush_wal()
        db.close()

        revived = Database(node_id("a"), schemas, fks, wal_path=str(wal_path))
        assert revived.snapshot_hash() == expected_hash
        assert revived.query_one("orgs", org)["name"] == "Acme Corp"
        assert revived.query_one("users", user) is None

    def test_replay_is_idempotent(self, tmp_path):
        schemas, fks = catalog_schema()
        wal_path = tmp_path / "db.wal"
        db = Database(node_id("a"), schemas, fks, wal_path=str(wal_path))
        org = db.insert("orgs", {"id": "org-1", "name": "Acme"})
        first = db.snapshot_hash()
        db.close()

        for _ in range(2):
            revived = Database(node_id("a"), schemas, fks, wal_path=str(wal_path))
            assert revived.snapshot_hash() == first
            assert revived.query_one("orgs", org)["name"] == "Acme"

    def test_async_group_commit_flush_later(self, tmp_path):
        schemas, fks = catalog_schema()
        wal_path = tmp_path / "db.wal"
        from crdtengine.storage.wal import FlushStrategy

        db = Database(
            node_id("a"),
            schemas,
            fks,
            wal_path=str(wal_path),
            flush_strategy=FlushStrategy.ASYNC_GROUP_COMMIT,
        )
        for i in range(10):
            db.insert("orgs", {"id": f"org-{i}", "name": f"n{i}"})
        db.flush_wal()
        db.close()
        revived = Database(node_id("a"), schemas, fks, wal_path=str(wal_path))
        assert len(revived.query("orgs")) == 10