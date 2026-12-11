"""Storage engine abstraction."""

from __future__ import annotations

import abc
from dataclasses import dataclass
from typing import Mapping

from crdtengine.errors import StorageError
from crdtengine.types.op import Op
from crdtengine.types.row import CRDTRow
from crdtengine.types.vector_clock import VectorClock


@dataclass(slots=True, frozen=True)
class RowMutation:
    """A durable mutation applied to the materialized row set."""

    op: Op


class StorageEngine(abc.ABC):
    """Pluggable persistence substrate for materialized CRDT rows.

    Implementations must be safe for concurrent readers while a writer holds the
    batch lock; the SQLite and in-memory adapters serialize writes internally.
    """

    # -- mutation --------------------------------------------------------

    @abc.abstractmethod
    def write_batch(self, mutations: list[RowMutation]) -> None:
        """Atomically apply a batch of row mutations (idempotent)."""

    @abc.abstractmethod
    def replace_rows(self, rows: Mapping[tuple[str, str], CRDTRow]) -> None:
        """Overwrite specific rows with deterministic constraint repairs."""

    # -- point reads -----------------------------------------------------

    @abc.abstractmethod
    def get_row(self, table: str, row_id: str) -> CRDTRow | None:
        """Return the current merged decomposition of a row."""

    def get_table(self, table: str) -> dict[str, CRDTRow]:
        """Return every row (alive or dead) belonging to *table*."""
        return {
            row.row_id: row
            for (t, _), row in self.all_rows().items()
            if t == table
        }

    # -- replication -----------------------------------------------------

    @abc.abstractmethod
    def scan_deltas_since(self, clock: VectorClock) -> list[RowMutation]:
        """Stream state deltas that *clock* has not observed.

        For every row whose highest HLC isn't covered by *clock*, a single
        full-state INSERT (or DELETE for tombstones) delta is produced.
        """

    # -- maintenance -----------------------------------------------------

    @abc.abstractmethod
    def prune_tombstones(self, horizon: VectorClock) -> int:
        """Drop tombstoned rows whose extremity is stable (<= *horizon*)."""

    # -- introspection ---------------------------------------------------

    @abc.abstractmethod
    def all_rows(self) -> dict[tuple[str, str], CRDTRow]:
        """All rows keyed by ``(table, row_id)`` (durable source of truth)."""

    @abc.abstractmethod
    def table_names(self) -> list[str]:
        """Names of tables that currently hold rows."""

    @abc.abstractmethod
    def snapshot_hash(self) -> str:
        """A deterministic SHA-256 digest over the live materialized rows."""

    @abc.abstractmethod
    def close(self) -> None:
        """Flush and release underlying resources."""

    @abc.abstractmethod
    def sync(self) -> None:
        """Flush any buffered writes to durable storage."""


def row_digest_block(table: str, row_id: str, row: CRDTRow) -> str:
    """Canonical text line used by storage engines for snapshot digests."""
    columns = ",".join(
        f"{col}={row.columns[col].value.canonical()}" for col in sorted(row.columns)
    )
    return f"{table}|{row_id}|{columns}\n"