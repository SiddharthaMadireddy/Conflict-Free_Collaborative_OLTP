"""Relational schema declarations and FK convergence policies."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Iterable

from crdtengine.errors import SchemaError


@dataclass(frozen=True, slots=True)
class ColumnSchema:
    name: str
    column_type: str
    primary_key: bool = False
    unique: bool = False
    nullable: bool = True


@dataclass(frozen=True, slots=True)
class TableSchema:
    name: str
    columns: tuple[ColumnSchema, ...] = ()
    composite_unique: tuple[tuple[str, ...], ...] = ()

    def __post_init__(self) -> None:
        col_names = [c.name for c in self.columns]
        if len(set(col_names)) != len(col_names):
            raise SchemaError(f"table {self.name!r} has duplicate column names")
        pk = [c for c in self.columns if c.primary_key]
        if len(pk) != 1:
            raise SchemaError(f"table {self.name!r} must declare exactly one PK")
        for group in self.composite_unique:
            for col in group:
                if not any(c.name == col for c in self.columns):
                    raise SchemaError(
                        f"composite unique references unknown column {col!r}"
                    )

    # -- helpers ---------------------------------------------------------

    @property
    def pk_column(self) -> str:
        for col in self.columns:
            if col.primary_key:
                return col.name
        raise AssertionError("validated in __post_init__")

    def unique_columns(self) -> tuple[str, ...]:
        return tuple(
            c.name for c in self.columns if c.unique and not c.primary_key
        )

    def valid(self) -> bool:
        return self.pk_column in {c.name for c in self.columns}


@dataclass(frozen=True, slots=True)
class FKSchema:
    child_table: str
    child_column: str
    parent_table: str
    parent_column: str

    def __post_init__(self) -> None:
        for value, label in (
            (self.child_table, "child_table"),
            (self.child_column, "child_column"),
            (self.parent_table, "parent_table"),
            (self.parent_column, "parent_column"),
        ):
            if not value:
                raise SchemaError(f"FK field {label} must be non-empty")


class FkPolicy(Enum):
    """Deterministic convergence policies for the foreign-key paradox.

    When a child row is inserted while its parent is concurrently deleted:

    * ``ORPHAN_SYNTHESIZE`` -- a deterministic placeholder parent row flagged
      ``synthetic`` is generated so the reference stays valid.
    * ``ORPHAN_QUARANTINE`` -- the child is staged in ``<table>__quarantine``
      until the parent write is observed / restored.
    * ``CASCADE_PURGE``     -- deletion propagates to referencing children when
      the parent deletion carries a higher HLC than the child insert.
    * ``TOMBSTONE``         -- children survive; the FK keeps referencing the
      logically-deleted parent (compatibility policy).
    """

    ORPHAN_SYNTHESIZE = "orphan_synthesize"
    ORPHAN_QUARANTINE = "orphan_quarantine"
    CASCADE_PURGE = "cascade_purge"
    TOMBSTONE = "tombstone"

    @classmethod
    def parse(cls, value: str | "FkPolicy") -> "FkPolicy":
        if isinstance(value, FkPolicy):
            return value
        normalized = value.strip().lower().replace("-", "_")
        aliases = {
            "synthesize": cls.ORPHAN_SYNTHESIZE,
            "orphan_synthesize": cls.ORPHAN_SYNTHESIZE,
            "quarantine": cls.ORPHAN_QUARANTINE,
            "orphan_quarantine": cls.ORPHAN_QUARANTINE,
            "cascade": cls.CASCADE_PURGE,
            "cascade_purge": cls.CASCADE_PURGE,
            "tombstone": cls.TOMBSTONE,
        }
        try:
            return aliases[normalized]
        except KeyError:
            raise SchemaError(
                f"unknown FK policy {value!r}; choose from "
                "cascade_purge, orphan_synthesize, orphan_quarantine, tombstone"
            ) from None


def build_schemas(
    tables: Iterable[TableSchema], fk_defs: Iterable[FKSchema]
) -> tuple[dict[str, TableSchema], list[FKSchema]]:
    """Validate a schema set and return ``(by_name, fk_list)``.

    Raises :class:`SchemaError` on unknown table references in FKs.
    """
    by_name = {t.name: t for t in tables}
    fk_list = list(fk_defs)
    for fk in fk_list:
        if fk.child_table not in by_name:
            raise SchemaError(f"FK child table {fk.child_table!r} not declared")
        if fk.parent_table not in by_name:
            raise SchemaError(f"FK parent table {fk.parent_table!r} not declared")
        if not any(c.name == fk.child_column for c in by_name[fk.child_table].columns):
            raise SchemaError(
                f"FK child column {fk.child_column!r} missing on {fk.child_table!r}"
            )
        if not any(c.name == fk.parent_column for c in by_name[fk.parent_table].columns):
            raise SchemaError(
                f"FK parent column {fk.parent_column!r} missing on {fk.parent_table!r}"
            )
    return by_name, fk_list


def default_schema() -> tuple[dict[str, TableSchema], list[FKSchema]]:
    """A small canonical schema (orgs -> users -> tasks) used by the DST suite."""
    orgs = TableSchema(
        "orgs",
        (
            ColumnSchema("id", "string", primary_key=True),
            ColumnSchema("name", "string"),
        ),
    )
    users = TableSchema(
        "users",
        (
            ColumnSchema("id", "string", primary_key=True),
            ColumnSchema("email", "string", unique=True),
            ColumnSchema("org_id", "string", nullable=False),
        ),
    )
    tasks = TableSchema(
        "tasks",
        (
            ColumnSchema("id", "string", primary_key=True),
            ColumnSchema("title", "string"),
            ColumnSchema("assignee_id", "string", nullable=False),
        ),
    )
    fk_defs = [
        FKSchema("users", "org_id", "orgs", "id"),
        FKSchema("tasks", "assignee_id", "users", "id"),
    ]
    return build_schemas((orgs, users, tasks), fk_defs)