"""In-memory caches for dashboard responses.

- The topic cache: downsampled topic data and statistics, keyed on
  (bag_id, bag_path, topic, start_sec, end_sec, max_points, bag_mtime).
  Invalidates automatically when the recording's file version changes,
  so a user editing the bag externally doesn't see stale plots.

- ``density_cache``: the timeline ribbon's histograms, keyed on the bag's
  version the same way. Each takes a full read of the bag.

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


class LruCache:
    """The ``size`` answers used last."""

    def __init__(self, size: int):
        self._size = size
        self._items: OrderedDict[tuple, Any] = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key: tuple | None) -> Any | None:
        if key is None:
            return None
        with self._lock:
            if key in self._items:
                self._items.move_to_end(key)
            return self._items.get(key)

    def set(self, key: tuple | None, value: Any) -> None:
        if key is None:
            return
        with self._lock:
            self._items[key] = value
            self._items.move_to_end(key)
            while len(self._items) > self._size:
                self._items.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._items.clear()


_topic_cache = LruCache(64)
density_cache = LruCache(32)

get_topic_cache = _topic_cache.get
set_topic_cache = _topic_cache.set
clear_topic_cache = _topic_cache.clear


def file_version(bag_path: str | Path, *, require_change_time: bool = False) -> str:
    """Another one whenever the bag file, or one of a rosbag2 folder's, is
    written, or other message definitions are loaded: the same bytes read as
    other values. Return "" when unavailable, including when a caller needs a
    change time and the filesystem cannot supply it."""
    from resurrector.ingest.custom_decoders import definitions_fingerprint
    from resurrector.ingest.scanner import recording_ctime_ns, recording_mtime_ns, recording_size

    path = Path(bag_path)
    try:
        changed = recording_ctime_ns(path)
        if require_change_time and changed is None:
            return ""
        return f"{recording_mtime_ns(path)}-{recording_size(path)}-{changed}-{definitions_fingerprint()}"
    except OSError:
        return ""


def topic_cache_key(
    bag_id: int,
    topic: str,
    start_sec: float | None,
    end_sec: float | None,
    max_points: int,
    bag_path: str | Path,
    layout: str = "",
) -> tuple | None:
    """Only reuse a result when a rewrite can be distinguished."""
    version = file_version(bag_path, require_change_time=True)
    return (bag_id, str(bag_path), topic, start_sec, end_sec, max_points, version, layout) if version else None


_FRAME_LOCK_DICT_LOCK = threading.Lock()
_FRAME_LOCKS: dict[tuple[int, str], threading.Lock] = {}


def get_frame_build_lock(bag_id: int, topic: str) -> threading.Lock:
    """The lock scoped to (bag_id, topic), created if needed."""
    with _FRAME_LOCK_DICT_LOCK:
        return _FRAME_LOCKS.setdefault((bag_id, topic), threading.Lock())
