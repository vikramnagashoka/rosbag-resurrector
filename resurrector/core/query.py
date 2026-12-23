"""SQL-like query interface for searching across indexed bag files."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from resurrector.ingest.indexer import BagIndex


def search(
    query: str,
    db_path: str | Path | None = None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """Search bags in the index with a compact filter-string DSL.

    Query terms are space-separated. Multiple terms compose with AND.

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
        ``duration_sec``, ``start_time_ns``, ``topics``, etc.), newest first.
        Empty list if no matches.

    Raises:
        ValueError: A term can't be read, such as ``health:high``.

    Example::

        from resurrector import search

        # Clean recent bags with IMU data
        hits = search("topic:/imu/data health:>=80 after:2026-04-01")
        for bag in hits:
            print(bag["path"], "score:", bag["health_score"])
    """
    index = BagIndex(db_path)
    try:
        return index.search(query, limit=limit)
    finally:
        index.close()
