"""In-memory caches for dashboard responses.

- The topic cache: downsampled topic data and statistics, keyed on
  (bag_id, topic, start_sec, end_sec, max_points, bag_mtime).
  Invalidates automatically when the .mcap file's mtime changes,
  so a user editing the bag externally doesn't see stale plots.

- ``density_cache``: the timeline ribbon's histograms, keyed on the bag's
  mtime the same way. Each takes a full read of the bag.

- ``get_frame_build_lock``: one lock per (bag_id, topic). Serializes lazy
  frame-offset index builds so a burst of 20 semantic-search thumbnails
  for the same bag doesn't trigger 20 concurrent MCAP scans.

Requests run in worker threads, so all of it is safe to use from several.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any


class _LruCache:
    """The ``size`` responses used last."""

    def __init__(self, size: int):
        self._size = size
        self._items: OrderedDict[tuple, dict[str, Any]] = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key: tuple) -> dict[str, Any] | None:
        with self._lock:
            if key in self._items:
                self._items.move_to_end(key)
            return self._items.get(key)

    def set(self, key: tuple, value: dict[str, Any]) -> None:
        with self._lock:
            self._items[key] = value
            self._items.move_to_end(key)
            while len(self._items) > self._size:
                self._items.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._items.clear()


_topic_cache = _LruCache(64)
density_cache = _LruCache(32)

get_topic_cache = _topic_cache.get
set_topic_cache = _topic_cache.set
clear_topic_cache = _topic_cache.clear


def topic_cache_key(
    bag_id: int,
    topic: str,
    start_sec: float | None,
    end_sec: float | None,
    max_points: int,
    bag_path: str | Path,
) -> tuple:
    """Build a cache key that auto-invalidates when the .mcap is modified."""
    try:
        mtime_ns = Path(bag_path).stat().st_mtime_ns
    except OSError:
        mtime_ns = -1
    return (bag_id, topic, start_sec, end_sec, max_points, mtime_ns)


_FRAME_LOCK_DICT_LOCK = threading.Lock()
_FRAME_LOCKS: dict[tuple[int, str], threading.Lock] = {}


def get_frame_build_lock(bag_id: int, topic: str) -> threading.Lock:
    """The lock scoped to (bag_id, topic), created if needed."""
    with _FRAME_LOCK_DICT_LOCK:
        return _FRAME_LOCKS.setdefault((bag_id, topic), threading.Lock())
