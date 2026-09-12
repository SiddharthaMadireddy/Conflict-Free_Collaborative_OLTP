"""Shared fixtures for tests: schemas, node ids, and minimal replicas."""

from __future__ import annotations

import uuid

from crdtengine import (
    ColumnSchema,
    Database,
    FkPolicy,
    FKSchema,
    MemoryEngine,
    TableSchema,
)
from crdtengine.types.schema import build_schemas


def node_id(tag: str = "") -> str:
    seed = f"n-{tag}" if tag else "node"
    return f"{seed}-{uuid.uuid4()}"


def catalog_schema():
    """orgs -> users -> tasks three-level FK schema used across the suite."""
    return build_schemas(
        [
            TableSchema(
                "orgs",
                (
                    ColumnSchema("id", "string", primary_key=True),
                    ColumnSchema("name", "string"),
                ),
            ),
            TableSchema(
                "users",
                (
                    ColumnSchema("id", "string", primary_key=True),
                    ColumnSchema("email", "string", unique=True),
                    ColumnSchema("org_id", "string", nullable=False),
                ),
            ),
            TableSchema(
                "tasks",
                (
                    ColumnSchema("id", "string", primary_key=True),
                    ColumnSchema("title", "string"),
                    ColumnSchema("assignee_id", "string", nullable=False),
                ),
            ),
        ],
        [
            FKSchema("users", "org_id", "orgs", "id"),
            FKSchema("tasks", "assignee_id", "users", "id"),
        ],
    )


def mem_db(
    policy: FkPolicy | str = FkPolicy.TOMBSTONE,
    seed_orgs: int = 0,
) -> Database:
    schemas, fks = catalog_schema()
    db = Database(node_id(), schemas, fks, fk_policy=policy, engine=MemoryEngine())
    for index in range(seed_orgs):
        oid = f"org-{index}"
        db.insert("orgs", {"id": oid, "name": f"Org {index}"})
        uid = f"user-{index}"
        db.insert(
            "users",
            {"id": uid, "email": f"u{index}@x.com", "org_id": oid},
        )
        db.insert(
            "tasks",
            {"id": f"task-{index}", "title": f"Task {index}", "assignee_id": uid},
        )
    return db