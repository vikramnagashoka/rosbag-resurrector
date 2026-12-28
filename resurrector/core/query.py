"""SQL-like query interface for searching across indexed bag files."""

from __future__ import annotations

import shlex
from pathlib import Path
from typing import Any

import duckdb

from resurrector.core.exceptions import IndexUnusableError
from resurrector.core.paths import default_index_path, user_path
from resurrector.ingest.indexer import BagIndex, has_changed, index_problem, is_missing, open_to_read


def search(
    query: str,
    db_path: str | Path | None = None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """Search bags in the index with a compact filter-string DSL.

    Query terms are space-separated. Multiple terms compose with AND. A term
    with a space in it goes in double quotes: ``tag:"note:night run"``.

    Supported terms:

      ===============================  ===========================================
      Term                             Meaning
      ===============================  ===========================================
      ``topic:<name>``                 Has this exact topic name
      ``health:>N``                    Health score strictly greater than N
      ``health:<N``                    Health score strictly less than N
      ``health:>=N`` / ``health:<=N``  Inclusive variants
      ``tag:<key>:<value>``            Has this exact tag
      ``after:YYYY-MM-DD``             Recorded on or after this date (UTC)
      ``before:YYYY-MM-DD``            Recorded before this date (UTC)
      ``<plain text>``                 Substring match against the file path
      ===============================  ===========================================

    Args:
        query: The filter string. Empty string returns every indexed bag.
        db_path: Custom index DB path. ``None`` uses the default index
            (``RESURRECTOR_DB_PATH``, else ``~/.resurrector/index.db``).
        limit: Return at most this many bags. ``None`` returns every match.

    Returns:
        List of bag dicts (each has ``id``, ``path``, ``health_score``,
        ``damage``, ``duration_sec``, ``start_time_ns``, ``topics``, etc.),
        newest first. ``damage`` says which part of a bag can't be read; such
        a bag has no score, so no ``health:`` term matches it. ``missing`` is
        True when the file is gone, ``changed`` when another one is in its
        place; the rest is then about the file that was scanned.
        Empty list if no matches.

    Raises:
        ValueError: A term can't be read, such as ``health:high``.
        IndexUnusableError: The index is damaged, or another program has it
            open. The message says what to do.

    Example::

        from resurrector import search

        # Clean recent bags with IMU data
        hits = search("topic:/imu/data health:>=80 after:2026-04-01")
        for bag in hits:
            print(bag["path"], "score:", bag["health_score"])
    """
    try:
        # Two seconds: another program has it open only while it writes a bag.
        index = open_to_read(BagIndex, db_path, wait_sec=2.0)
        try:
            bags = index.search(query, limit=limit)
        finally:
            index.close()
        return [{**bag, "missing": is_missing(bag["path"]), "changed": has_changed(bag)} for bag in bags]
    except duckdb.Error as e:
        path = user_path(db_path) if db_path else default_index_path()
        flag = f" --db {shlex.quote(str(path))}" if db_path else ""
        if problem := index_problem(path, e, flag, option="db_path="):
            raise IndexUnusableError(path, ". ".join(problem)) from e
        raise
