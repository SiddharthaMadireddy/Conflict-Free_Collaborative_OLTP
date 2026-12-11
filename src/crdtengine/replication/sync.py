"""Bidirectional delta-state synchronization.

A node ``A`` syncing with ``B`` streams only operations whose HLC exceeds
``Clock_B`` per replica (state delta extraction). Every outgoing delta may be
signed with the sender's Ed25519 key; receivers verify before ingestion.
"""

from __future__ import annotations

from dataclasses import dataclass

from crdtengine.engine.database import Database, SyncReport
from crdtengine.errors import AuthError, ClockDriftError
from crdtengine.replication.anti_entropy import AntiEntropyService
from crdtengine.replication.auth import ReplicaIdentity, verify_signature
from crdtengine.types.op import Op
from crdtengine.types.vector_clock import VectorClock


@dataclass(slots=True, frozen=True)
class DeltaEnvelope:
    """A signed delta payload ready for transport."""

    op: Op
    signature: bytes | None = None
    payload: bytes | None = None

    def wire_payload(self) -> bytes:
        """The exact bytes that are authenticated by ``signature``."""
        if self.payload is not None:
            return self.payload
        return self.op.to_wire()

    @classmethod
    def unsigned(cls, op: Op) -> "DeltaEnvelope":
        return cls(op=op, signature=None, payload=None)

    @classmethod
    def signed(cls, op: Op, identity: ReplicaIdentity) -> "DeltaEnvelope":
        payload = op.to_wire()
        return cls(op=op, signature=identity.sign(payload), payload=payload)


def build_deltas(
    db: Database,
    peer_clock: VectorClock | None,
    identity: ReplicaIdentity | None = None,
) -> list[DeltaEnvelope]:
    """Extract state deltas not yet observed by *peer_clock*."""
    if peer_clock is None:
        peer_clock = VectorClock()
    mutations = db.scan_deltas(peer_clock)
    if identity is None:
        return [DeltaEnvelope.unsigned(mutation.op) for mutation in mutations]
    return [DeltaEnvelope.signed(mutation.op, identity) for mutation in mutations]


def ingest_envelopes(
    db: Database,
    envelopes: list[DeltaEnvelope],
    peer_public: bytes | None = None,
) -> int:
    """Verify and apply remote deltas; returns the number ingested."""
    count = 0
    for envelope in envelopes:
        raw = envelope.wire_payload()
        if peer_public is not None and envelope.signature is None:
            raise AuthError(
                f"unsigned delta received for {envelope.op.table}/{envelope.op.row_id} when peer key is required"
            )
        if envelope.signature is not None:
            if peer_public is None:
                raise AuthError("signed delta received without a peer key")
            if not verify_signature(peer_public, raw, envelope.signature):
                raise AuthError(
                    f"invalid signature on delta for {envelope.op.table}/{envelope.op.row_id}"
                )
        db.ingest_op(envelope.op, peer_public=peer_public, signature=envelope.signature)
        count += 1
    return count


def bidirectional_sync(
    db_a: Database,
    db_b: Database,
) -> SyncReport:
    """Exchange deltas until both replicas share every observable operation.

    Also folds each side's watermark into the other's stability tracker so
    tombstone GC can advance.
    """
    identity_a: ReplicaIdentity | None = db_a._identity  # type: ignore[attr-defined]
    identity_b: ReplicaIdentity | None = db_b._identity  # type: ignore[attr-defined]
    pub_a = identity_a.public_bytes() if identity_a is not None else None
    pub_b = identity_b.public_bytes() if identity_b is not None else None

    from_a = build_deltas(db_a, db_b.local_clock, identity_a)
    from_b = build_deltas(db_b, db_a.local_clock, identity_b)

    ingested_by_b = ingest_envelopes(db_b, from_a, peer_public=pub_a)
    ingested_by_a = ingest_envelopes(db_a, from_b, peer_public=pub_b)

    # Delta exchange is watermark-coverage based: a replica whose clock already
    # covers a peer's operations (observed through relays/partitions) will not
    # be re-sent rows it never actually materialized. Close that gap with a
    # Merkle fingerprint sweep so partial or missing rows are rebuilt in full.
    AntiEntropyService().reconcile(db_a, db_b)

    db_a.tracker.update_peer_clock(db_b.node_id, db_b.local_clock)
    db_b.tracker.update_peer_clock(db_a.node_id, db_a.local_clock)

    return SyncReport(
        sent_from_a=len(from_a),
        sent_from_b=len(from_b),
        ingested_by_a=ingested_by_a,
        ingested_by_b=ingested_by_b,
    )