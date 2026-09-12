"""Merkle tree anti-entropy fingerprints.

Leaves digest every materialized row ``(table, row_id) -> payload hash``. The
tree root allows replicas to cheaply decide "we agree" and the diff routine
recovers the exact row keys that differ, so only those rows are re-transmitted.
"""

from __future__ import annotations

import hashlib
from typing import Iterable

from crdtengine.types.row import CRDTRow, row_to_wire

_EMPTY_HASH = b"\x00" * 32


def _hash(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def row_key_digest(table: str, row_id: str) -> bytes:
    return _hash(f"{table}\0{row_id}".encode("utf-8"))


def row_payload_hash(row: CRDTRow) -> bytes:
    return _hash(row_to_wire(row))


class MerkleTree:
    """A balanced binary Merkle tree over keyed row digests.

    ``items`` is an iterable of ``(key_digest, payload_hash)`` pairs. Keys sort
    the leaves and the tree is padded to a power of two.
    """

    __slots__ = ("_items", "_leaves", "_levels", "_root", "_leaf_map")

    def __init__(self, items: Iterable[tuple[bytes, bytes]]) -> None:
        entries = sorted(
            {(key, payload) for key, payload in items}, key=lambda e: e[0]
        )
        self._items = entries
        self._leaf_map = {key: payload for key, payload in entries}

        leaf_count = max(1, len(entries))
        size = 1
        while size < leaf_count:
            size <<= 1

        leaves: list[bytes] = [_EMPTY_HASH] * size
        for index, (_, payload) in enumerate(entries):
            leaves[index] = payload

        levels = [leaves]
        while len(levels[-1]) > 1:
            prev = levels[-1]
            level = [
                _hash(prev[i] + prev[i + 1]) for i in range(0, len(prev), 2)
            ]
            levels.append(level)

        self._leaves = leaves
        self._levels = levels
        self._root = levels[-1][0]

    # -- construction from rows -----------------------------------------

    @classmethod
    def from_rows(cls, rows: Iterable[CRDTRow]) -> "MerkleTree":
        return cls(
            (row_key_digest(row.table, row.row_id), row_payload_hash(row))
            for row in rows
        )

    # -- accessors -------------------------------------------------------

    @property
    def root(self) -> bytes:
        return self._root

    def size(self) -> int:
        return len(self._items)

    def leaf_count(self) -> int:
        return len(self._leaves)

    # -- comparison ------------------------------------------------------

    def diff(self, other: "MerkleTree") -> list[bytes]:
        """Row keys present here whose payload differs from *other*'s view."""
        if self._root == other._root:
            return []
        return [
            key
            for key, payload in self._leaf_map.items()
            if other._leaf_map.get(key) != payload
        ]

    def missing_rel(self, other: "MerkleTree") -> list[bytes]:
        """Row keys in *other* that this tree lacks or disagrees on."""
        if self._root == other._root:
            return []
        return [
            key
            for key, payload in other._leaf_map.items()
            if self._leaf_map.get(key) != payload
        ]

    def __contains__(self, key: bytes) -> bool:
        return key in self._leaf_map

    def __repr__(self) -> str:
        return (
            f"MerkleTree(rows={self.size()}, "
            f"root={self._root.hex()[:16]}...)"
        )