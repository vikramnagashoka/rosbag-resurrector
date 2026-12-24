"""Frame offset cache build + lookup.

    First request                Subsequent requests
    ─────────────                ───────────────────

   build_frame_offsets()         get_frame_at()
         │                              │
         ▼                              ▼
   iter MCAP messages            SELECT timestamp_ns FROM
   on image topic(s)             frame_offsets WHERE (bag,
   and bulk-insert               topic, idx)  ← O(1)
   (frame_index,                       │
    timestamp_ns)                      ▼
         │                        reader.iter_messages(
         ▼                          start_time = ts,
   O(N) scan per                    topics=[topic])
   (bag, topic)                  → first message is the frame
         │                              │
         ▼                              ▼
   CACHED                         JPEG encode & return

Tests live in `tests/test_frame_offsets_annotations.py` for the index
CRUD and `tests/test_frame_index.py` for the build/lookup pipeline.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Iterable, Iterator

from resurrector.core.exceptions import DamagedBagError
from resurrector.ingest.indexer import BagIndex

logger = logging.getLogger("resurrector.ingest.frame_index")

IMAGE_TOPIC_TYPES = {
    "sensor_msgs/msg/Image",
    "sensor_msgs/msg/CompressedImage",
}


def image_topics(bag_path: str | Path) -> list[str]:
    """Return names of image topics in a bag (raw or compressed)."""
    from resurrector.ingest.parser import parse_bag
    parser = parse_bag(bag_path)
    meta = parser.get_metadata()
    return [t.name for t in meta.topics if t.message_type in IMAGE_TOPIC_TYPES]


def build_frame_offsets(
    index: BagIndex,
    bag_id: int,
    bag_path: str | Path,
    topics: Iterable[str] | None = None,
) -> dict[str, int]:
    """Scan a bag once and cache (frame_index, timestamp_ns) per image topic.

    Idempotent — topics already fully cached are skipped.

    Returns a map of topic -> frame count for topics that were built
    during this call. Topics that were already cached return 0.
    """
    from resurrector.ingest.parser import parse_bag

    target_topics = list(topics) if topics is not None else image_topics(bag_path)
    if not target_topics:
        return {}

    # Filter out topics that are already cached
    to_build = [t for t in target_topics if not index.has_frame_offsets(bag_id, t)]
    if not to_build:
        return {t: 0 for t in target_topics}

    logger.info(
        "Building frame offsets for bag %d (%s), topics: %s",
        bag_id, bag_path, to_build,
    )

    frame_times: dict[str, list[int]] = {t: [] for t in to_build}
    for topic, timestamp_ns in _frame_times(bag_path, to_build):
        frame_times[topic].append(timestamp_ns)

    for topic, times in frame_times.items():
        index.insert_frame_offsets(bag_id, topic, list(enumerate(times)))
        logger.info("Cached %d frames for %s on bag %d", len(times), topic, bag_id)

    # Merge results: already-cached topics report 0, newly built report their count.
    return {t: len(frame_times.get(t, ())) for t in target_topics}


def _frame_times(bag_path: str | Path, topics: list[str]) -> Iterator[tuple[str, int]]:
    """Each frame's topic and time, without those in damaged parts of the bag."""
    from resurrector.ingest.parser import parse_bag

    parser, start_ns = parse_bag(bag_path), None
    first_ns = parser.get_metadata().start_time_ns
    while True:
        try:
            for topic, timestamp_ns, _size in parser.iter_sizes(topics=topics, start_time_ns=start_ns):
                yield topic, timestamp_ns
            return
        except DamagedBagError as e:
            after_ns = first_ns + round(e.end_sec * 1e9)
            if start_ns is not None and after_ns <= start_ns:
                raise
            start_ns = after_ns


def get_frame_timestamp(
    index: BagIndex,
    bag_id: int,
    bag_path: str | Path,
    topic: str,
    frame_index: int,
) -> int | None:
    """Return the timestamp_ns for frame N on a topic.

    Lazily builds the offset cache on first access for this (bag, topic).
    Callers that want explicit control can call ``build_frame_offsets``
    first and rely on the returned timestamp being O(1).
    """
    ts = index.get_frame_timestamp(bag_id, topic, frame_index)
    if ts is not None:
        return ts

    if not index.has_frame_offsets(bag_id, topic):
        build_frame_offsets(index, bag_id, bag_path, topics=[topic])
        ts = index.get_frame_timestamp(bag_id, topic, frame_index)

    return ts


def read_single_frame(
    bag_path: str | Path, topic: str, timestamp_ns: int,
):
    """Read a single message at the given timestamp and decode as image.

    Uses MCAP's native start_time filter so we don't scan the whole bag.
    """
    from resurrector.ingest.parser import (
        parse_bag, get_image_array, get_compressed_image_array,
    )

    parser = parse_bag(bag_path)
    # Look in a 1-second window starting at the timestamp.
    # Different recorders have slightly different time bases so a tight
    # range is safer than an exact match.
    for msg in parser.read_messages(
        topics=[topic],
        start_time_ns=timestamp_ns,
        end_time_ns=timestamp_ns + 1_000_000_000,
    ):
        if msg.topic != topic:
            continue
        # Try both decoders; whichever succeeds wins.
        if "_compressed_data_offset" in msg.data:
            return get_compressed_image_array(msg), msg.timestamp_ns
        if "_pixel_data_offset" in msg.data:
            return get_image_array(msg), msg.timestamp_ns
    return None, None


def read_nearest_frame(
    bag_path: str | Path, topic: str, timestamp_ns: int, window_ns: int,
):
    """Read the image nearest to ``timestamp_ns`` within ``±window_ns``.

    Raises :class:`~resurrector.core.exceptions.UnsupportedImageEncodingError`
    when the frame's encoding can't be read.

    Unlike :func:`read_single_frame` (forward-only, used by the dashboard),
    this looks both ways, so a time inside a camera gap still finds the
    frame just before it. Reads the MCAP time range ``[t - w, t + w]`` and
    never touches the index. Memory holds one candidate message at a time.

    Returns:
        ``(array, frame_timestamp_ns)``; ``(None, None)`` when no image
        message falls in the window, ``(None, timestamp)`` when the nearest
        one is damaged.
    """
    from resurrector.ingest.parser import (
        parse_bag, get_image_array, get_compressed_image_array,
    )

    parser = parse_bag(bag_path)
    best = None
    best_dist = None
    for msg in parser.read_messages(
        topics=[topic],
        start_time_ns=max(0, timestamp_ns - window_ns),
        end_time_ns=timestamp_ns + window_ns + 1,
    ):
        if msg.topic != topic:
            continue
        dist = abs(msg.timestamp_ns - timestamp_ns)
        # Ties prefer the later frame, matching the sync engine's rule.
        if best is None or dist < best_dist or (dist == best_dist and msg.timestamp_ns > best.timestamp_ns):
            best, best_dist = msg, dist
        elif msg.timestamp_ns > timestamp_ns and dist > best_dist:
            break  # moving away from t; no closer frame follows
    if best is None:
        return None, None
    if "_compressed_data_offset" in best.data:
        return get_compressed_image_array(best), best.timestamp_ns
    if "_pixel_data_offset" in best.data:
        return get_image_array(best), best.timestamp_ns
    return None, None
