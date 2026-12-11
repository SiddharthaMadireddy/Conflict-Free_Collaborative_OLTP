"""Replication tests: identity, signatures, Merkle trees, delta sync, repair."""

from __future__ import annotations

import pytest

from crdtengine import (
    Database,
    DeltaEnvelope,
    FkPolicy,
    MemoryEngine,
    ReplicaIdentity,
    bidirectional_sync,
    build_deltas,
    ingest_envelopes,
)
from crdtengine.engine.database import SyncReport
from crdtengine.errors import AuthError
from crdtengine.replication.anti_entropy import AntiEntropyService
from crdtengine.replication.auth import verify_signature
from crdtengine.replication.merkle import (
    MerkleTree,
    row_key_digest,
    row_payload_hash,
)
from crdtengine.replication.sync import ingest_envelopes as ingest
from tests.fixtures import catalog_schema, mem_db, node_id


def _db(policy: FkPolicy | str = FkPolicy.ORPHAN_SYNTHESIZE, identity=None) -> Database:
    schemas, fks = catalog_schema()
    return Database(
        node_id(),
        schemas,
        fks,
        fk_policy=policy,
        engine=MemoryEngine(),
        identity=identity,
    )


# ---------------------------------------------------------------------------
# Ed25519 identity / signatures
# ---------------------------------------------------------------------------


class TestReplicaIdentity:
    def test_sign_verify_roundtrip(self):
        identity = ReplicaIdentity.generate("node-1")
        payload = b"delta-payload"
        assert identity.verify(payload, identity.sign(payload))
        assert len(identity.public_bytes()) == 32
        assert len(identity.sign(payload)) == 64

    def test_restore_from_private_bytes(self):
        identity = ReplicaIdentity.generate("node-1")
        restored = ReplicaIdentity.from_private_bytes("node-1", identity.private_bytes())
        assert restored.public_bytes() == identity.public_bytes()

    def test_verify_rejects_tampering(self):
        identity = ReplicaIdentity.generate("node-1")
        sig = identity.sign(b"original")
        assert not identity.verify(b"tampered", sig)

    def test_verify_rejects_wrong_key(self):
        a = ReplicaIdentity.generate("a")
        b = ReplicaIdentity.generate("b")
        assert not b.verify(b"hello", a.sign(b"hello"))

    def test_verify_short_inputs_false(self):
        assert not verify_signature(b"short", b"data", b"sig")
        assert not verify_signature(b"\x00" * 32, b"data", b"")
        assert not verify_signature(b"", b"data", b"\x00" * 64)


# ---------------------------------------------------------------------------
# Merkle tree
# ---------------------------------------------------------------------------


class TestMerkleTree:
    def test_same_rows_same_root(self):
        db = mem_db(seed_orgs=3)
        rows = db.engine.all_rows().values()
        first = MerkleTree.from_rows(rows)
        second = MerkleTree.from_rows(list(rows))
        assert first.root == second.root
        assert first.diff(second) == []

    def test_diff_detects_single_row(self):
        db = mem_db(seed_orgs=3)
        rows = list(db.engine.all_rows().values())
        tree_a = MerkleTree.from_rows(rows)
        tree_b = MerkleTree.from_rows(rows[:-1])
        assert tree_a.diff(tree_b) == [row_key_digest(rows[-1].table, rows[-1].row_id)]

    def test_content_change_detected(self):
        db_a = mem_db(seed_orgs=1)
        db_b = mem_db(seed_orgs=1)
        org = db_a.query("orgs")[0]["id"]
        db_a.update("orgs", org, {"name": "renamed"})
        tree_a = MerkleTree.from_rows(db_a.engine.all_rows().values())
        tree_b = MerkleTree.from_rows(db_b.engine.all_rows().values())
        assert tree_a.diff(tree_b) != []
        assert tree_a.root != tree_b.root

    def test_payload_hash_deterministic(self):
        db = mem_db(seed_orgs=1)
        heavy = db.engine.all_rows()
        (table, row_id), row = next(iter(heavy.items()))
        assert row_payload_hash(row) == row_payload_hash(db.raw_row(table, row_id))


# ---------------------------------------------------------------------------
# Delta sync
# ---------------------------------------------------------------------------


class TestDeltaSync:
    def test_unsigned_bidirectional_converges(self):
        a = _db()
        b = _db()
        a.insert("orgs", {"id": "o1", "name": "Acme"})
        a.insert("users", {"id": "u1", "email": "a@x.io", "org_id": "o1"})
        b.insert("orgs", {"id": "o2", "name": "Globex"})
        for i in range(5):
            a.sync_with(b)
        assert a.snapshot_hash() == b.snapshot_hash()

    def test_signed_sync_converges(self):
        id_a = ReplicaIdentity.generate("a")
        id_b = ReplicaIdentity.generate("b")
        a = _db(identity=id_a)
        b = _db(identity=id_b)
        a.insert("tasks", {"id": "t1", "title": "work", "assignee_id": "missing-user"})
        b.insert("tasks", {"id": "t2", "title": "more", "assignee_id": "ghost"})
        for _ in range(5):
            a.sync_with(b) or b.sync_with(a)
        assert a.snapshot_hash() == b.snapshot_hash()

    def test_sync_report_counts(self):
        a = mem_db(seed_orgs=0)
        b = mem_db(seed_orgs=0)
        a.insert("orgs", {"id": "o1", "name": "A"})
        report: SyncReport = a.sync_with(b)
        assert isinstance(report, SyncReport)
        assert report.sent_from_a >= 1
        assert report.ingested_by_b >= 1

    def test_duplicate_ingestion_idempotent(self):
        a = mem_db(seed_orgs=2)
        b = mem_db(seed_orgs=2)
        for _ in range(3):
            b.sync_with(a)
            a.sync_with(b)
        assert a.snapshot_hash() == b.snapshot_hash()

    def test_out_of_order_ingestion_converges(self):
        a = _db(policy=FkPolicy.TOMBSTONE)
        receiver = _db(policy=FkPolicy.TOMBSTONE)
        a.insert("orgs", {"id": "o1", "name": "A"})
        a.insert("users", {"id": "u1", "email": "e@x.io", "org_id": "o1"})
        a.delete("orgs", "o1")
        envelopes = build_deltas(a, receiver.local_clock)
        # reverse order + every op duplicated
        import random

        rng = random.Random(3)
        stream = envelopes[::-1] * 2
        rng.shuffle(stream)
        ingest(receiver, stream)
        assert a.snapshot_hash() == receiver.snapshot_hash()


class TestSignedEnvelopes:
    def _signed_stream(self):
        identity = ReplicaIdentity.generate("sender")
        a = _db(identity=identity)
        a.insert("orgs", {"id": "o1", "name": "Acme"})
        a.insert("users", {"id": "u1", "email": "e@x.io", "org_id": "o1"})
        return identity, build_deltas(a, None, identity=identity)

    def test_verify_passes_with_key(self):
        identity, envelopes = self._signed_stream()
        a = _db(identity=identity)
        ingested = ingest(a, envelopes, peer_public=identity.public_bytes())
        assert ingested == len(envelopes)
        tick = a.query("users")
        assert any(r["id"] == "u1" for r in tick)

    def test_verify_rejects_bad_key(self):
        identity, envelopes = self._signed_stream()
        a = _db()
        with pytest.raises(AuthError):
            ingest(a, envelopes, peer_public=b"\x00" * 32)

    def test_verify_rejects_tampered_op(self):
        identity, envelopes = self._signed_stream()
        env = envelopes[0]
        # Corrupt the signed payload while keeping op + signature intact.
        tampered_payload = bytearray(env.wire_payload())
        tampered_payload[-4:] = b"\xff\xff\xff\xff"
        forged = DeltaEnvelope(
            op=env.op, signature=env.signature, payload=bytes(tampered_payload)
        )
        a = _db()
        with pytest.raises(AuthError):
            ingest(a, [forged], peer_public=identity.public_bytes())

    def test_signed_sync_is_double_verified(self):
        identity = ReplicaIdentity.generate("sender")
        a = _db(identity=identity)
        receiver = _db()
        a.insert("orgs", {"id": "o1", "name": "Acme"})
        envelopes = build_deltas(a, None, identity=identity)
        # Feeding the same stream twice must be idempotent and valid.
        ingest(receiver, envelopes, peer_public=identity.public_bytes())
        ingest(receiver, envelopes, peer_public=identity.public_bytes())
        assert a.snapshot_hash() == receiver.snapshot_hash()

    def test_build_deltas_without_identity_unsigned(self):
        a = mem_db(seed_orgs=1)
        envelopes = build_deltas(a, None)
        assert all(e.signature is None for e in envelopes)

    def test_verify_rejects_unsigned_when_peer_key_required(self):
        identity, envelopes = self._signed_stream()
        stripped = [DeltaEnvelope.unsigned(envelopes[0].op)]
        receiver = _db()
        with pytest.raises(AuthError):
            ingest(receiver, stripped, peer_public=identity.public_bytes())

    def test_ingest_op_rejects_unsigned_when_peer_key_supplied(self):
        identity, envelopes = self._signed_stream()
        receiver = _db()
        with pytest.raises(AuthError):
            receiver.ingest_op(envelopes[0].op, peer_public=identity.public_bytes(), signature=None)

    def test_idle_node_accepts_remote_op_within_wall_drift(self):
        clock = [1_000_000]
        schemas, fks = catalog_schema()
        db = Database(node_id("idle"), schemas, fks, now_provider=lambda: clock[0])
        # Simulate local node sitting idle for 120s while wall clock advances.
        clock[0] += 120_000
        from crdtengine.types.hlc import HLC
        from crdtengine.types.op import Op
        from crdtengine.types.value import CellValue

        op = Op.insert("orgs", "o1", {"id": CellValue.string("o1"), "name": CellValue.string("Acme")}, HLC(clock[0], 1, "peer"))
        db.ingest_op(op)
        assert db.query_one("orgs", "o1") == {"id": "o1", "name": "Acme"}


# ---------------------------------------------------------------------------
# Anti-entropy repair
# ---------------------------------------------------------------------------


class TestAntiEntropy:
    def test_reconcile_repairs_divergence(self):
        a = _db(policy=FkPolicy.TOMBSTONE)
        b = _db(policy=FkPolicy.TOMBSTONE)
        a.insert("orgs", {"id": "o1", "name": "Acme"})
        a.insert("users", {"id": "u1", "email": "e@x.io", "org_id": "o1"})
        # b never syncs; both converge via pure fingerprint repair.
        service = AntiEntropyService()
        report = service.reconcile(a, b)
        assert report.scanned_a > 0
        assert not report.root_equal or a.snapshot_hash() == b.snapshot_hash()
        assert a.snapshot_hash() == b.snapshot_hash()