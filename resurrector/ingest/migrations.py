"""DuckDB schema migrations for the bag index.

Each entry in MIGRATIONS is applied once, in order, to bring an existing
index forward. New migrations append to the end and bump the file's
top-level SCHEMA_VERSION constant by one. Never edit a past migration —
add a new one instead.

The framework is intentionally simple: a single-column `_meta` table
tracks `schema_version`, and `BagIndex` applies whatever's missing when it
opens an index, all of it in one transaction (`_set_up()` in indexer.py).

Migration 1 was the v0.3.x → v0.4.0 SHA fingerprint rename — it renames
`bags.sha256` to `bags.fingerprint` and adds a nullable `bags.sha256_full`
column for users who opt into real full-file hashing via `scan --full-hash`.

Migration 2 added `bag_scores`: `scored_by`, so that a scan can leave out the
bags that haven't changed and still score those again that an older version
scored, and `damage`, what is wrong with a bag of which only a part reads. A
table of its own, because DuckDB 1.5 can't replay a WAL that adds a column to
`bags`: an upgrade killed before its checkpoint left an index that didn't open.
Later migrations: no ALTER TABLE on a table with a default like
current_timestamp, for the same reason.

Migration 3 gives the index an ID of its own, so that a page opened on one
that has since been deleted and built again can tell (dashboard/same_index.py).
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Migration:
    version: int
    description: str
    sql: str  # one or more statements, separated by ';'


# Append new migrations to the end. Never reorder. Never rewrite history.
MIGRATIONS: list[Migration] = [
    Migration(
        version=1,
        description="Rename bags.sha256 -> bags.fingerprint; add bags.sha256_full",
        sql="""
            ALTER TABLE bags RENAME COLUMN sha256 TO fingerprint;
            ALTER TABLE bags ADD COLUMN sha256_full VARCHAR;
        """,
    ),
    Migration(
        version=2,
        description="Add bag_scores: scored_by, the resurrector version that scored the bag and the score it "
                    "gave, and damage, the part of it that can't be read",
        sql="CREATE TABLE bag_scores (bag_id INTEGER PRIMARY KEY, scored_by VARCHAR, damage VARCHAR)",
    ),
    Migration(
        version=3,
        description="Add index_identity, a random ID made with the index",
        sql="CREATE TABLE index_identity AS SELECT uuid()::VARCHAR AS id",
    ),
]


SCHEMA_VERSION = max((m.version for m in MIGRATIONS), default=0)


def current_version(conn) -> int:
    """The version of an open index's tables, 0 for one without any."""
    # fetchall, or the read stays open and DuckDB refuses a CHECKPOINT.
    if not conn.execute("SELECT 1 FROM duckdb_tables() WHERE table_name = '_meta'").fetchall():
        return 0
    rows = conn.execute("SELECT schema_version FROM _meta").fetchall()
    return int(rows[0][0]) if rows else 0


def apply_pending(conn) -> list[int]:
    """Apply every migration with version > current schema_version.

    Returns the list of versions that were applied (empty if already up
    to date). Caller must hold any locks; this function does not lock.
    """
    # Ensure _meta exists. We use INSERT-if-empty rather than DEFAULT so
    # that brand-new databases start at 0 (and then have all migrations
    # applied) — same code path as upgrading from v0.3.x.
    conn.execute(
        "CREATE TABLE IF NOT EXISTS _meta ("
        "  schema_version INTEGER NOT NULL"
        ")"
    )
    row = conn.execute("SELECT schema_version FROM _meta").fetchone()
    if row is None:
        conn.execute("INSERT INTO _meta (schema_version) VALUES (0)")
        current = 0
    else:
        current = int(row[0])

    applied: list[int] = []
    for migration in MIGRATIONS:
        if migration.version <= current:
            continue
        for stmt in _split_statements(migration.sql):
            conn.execute(stmt)
        conn.execute(
            "UPDATE _meta SET schema_version = ?",
            [migration.version],
        )
        applied.append(migration.version)
    return applied


def _split_statements(sql: str) -> list[str]:
    """Split a multi-statement SQL string on ';' and strip whitespace.

    DuckDB's Python driver requires one statement per execute() call.
    """
    return [s.strip() for s in sql.split(";") if s.strip()]
