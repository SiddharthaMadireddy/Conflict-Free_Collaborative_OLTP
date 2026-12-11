"""Periodic Merkle-tree anti-entropy.

Delta sync assumes reliable delivery of every observed watermark; a dropped
packet or a long network partition can silently leave replicas divergent while
still "covering" each other's clocks. A background anti-entropy sweep repeatedly
fingerprints the database with a Merkle tree and repairs exactly the rows whose
digests disagree.
"""

from __future__ import annotations

from dataclasses import dataclass

from crdtengine.engine.database import Database
from crdtengine.engine.merge import deltas_since
from crdtengine.replication.merkle import MerkleTree, row_key_digest
from crdtengine.types.row import CRDTRow
from crdtengine.types.vector_clock import VectorClock


@dataclass(slots=True)
class RepairReport:
    """Outcome of a single anti-entropy reconciliation round."""

    scanned_a: int
    scanned_b: int
    keys_a_missing: list[bytes]
    keys_b_missing: list[bytes]
    root_equal: bool


class AntiEntropyService:
    """Compares Merkle fingerprints and repairs divergent rows."""

    __slots__ = ("_identity",)

    def __init__(self, identity=None) -> None:
        self._identity = identity

    @staticmethod
    def fingerprint(db: Database) -> MerkleTree:
        rows = db.engine.all_rows().values()
        return MerkleTree.from_rows(rows)

    def reconcile(self, db_a: Database, db_b: Database) -> RepairReport:
        """Repair divergence between two in-process replicas."""
        tree_a = self.fingerprint(db_a)
        tree_b = self.fingerprint(db_b)

        missing_b = tree_a.diff(tree_b)  # rows in A not agreeing with B
        missing_a = tree_b.diff(tree_a)  # rows in B not agreeing with A

        repair_rows(db_a, db_b, missing_b)
        repair_rows(db_b, db_a, missing_a)

        # A second pass confirms both sides now agree.
        after_a = self.fingerprint(db_a)
        after_b = self.fingerprint(db_b)
        root_equal = after_a.root == after_b.root

        return RepairReport(
            scanned_a=tree_a.size(),
            scanned_b=tree_b.size(),
            keys_a_missing=sorted(missing_a),
            keys_b_missing=sorted(missing_b),
            root_equal=root_equal,
        )


def repair_rows(src: Database, dst: Database, keys: list[bytes]) -> int:
    """Rekindle every *src* row whose Merkle key is in *keys*.

    Per-component deltas are emitted (via ``deltas_since``) so the repair is
    commutative and idempotent under any delivery order. The peer is asked for
    a *full* rebuild, not a watermark-relative delta: a row the digests disagree
    on has already been inferred missing/stale on ``dst``, so ``dst.local_clock``
    may "cover" its timestamps while the row itself is incomplete -- exactly the
    dropped-packet/partition case Merkle repair exists to heal.
    """
    if not keys:
        return 0
    key_set = set(keys)
    rows_to_fix: list[CRDTRow] = [
        row
        for row in src.engine.all_rows().values()
        if row_key_digest(row.table, row.row_id) in key_set
    ]
    if not rows_to_fix:
        return 0

    from crdtengine.engine.merge import RowMap

    subset: RowMap = {(row.table, row.row_id): row for row in rows_to_fix}
    ops = deltas_since(subset, VectorClock())
    identity = src._identity  # type: ignore[attr-defined]
    peer_public = identity.public_bytes() if identity is not None else None
    for op in ops:
        signature = identity.sign(op.to_wire()) if identity is not None else None
        dst.ingest_op(op, peer_public=peer_public, signature=signature)
    return len(ops)