"""Cross-bag overlay alignment.

Given multiple bag paths and one topic name, returns a long-format
DataFrame with a ``bag_label`` column so a single Plotly call can color
one trace per bag.

   bag_a.mcap (start=t_a)        bag_b.mcap (start=t_b)
       │                                │
       ▼                                ▼
   read /imu/data                   read /imu/data
   relative_t = t - t_a             relative_t = t - t_b
   apply offset_a                   apply offset_b
       │                                │
       └──────────┬─────────────────────┘
                  ▼
       pl.concat(how="vertical")
                  ▼
       columns: bag_label, relative_t_sec, value_columns…

Default alignment is "relative-to-start" so two runs of the same task
(different absolute times) overlay sensibly. Per-bag offsets fine-tune
e.g. when one run was started a beat earlier than the other.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl

from resurrector.core.bag_frame import BagFrame
from resurrector.core.paths import user_path
from resurrector.core.streaming import series_of_view, stream_bucketed_minmax_from_view


def _checked_offsets(bag_paths: list, offsets_sec: list[float] | None) -> list[float]:
    if not bag_paths:
        raise ValueError("bag_paths must contain at least one path")
    n = len(bag_paths)
    offsets_sec = offsets_sec if offsets_sec is not None else [0.0] * n
    if len(offsets_sec) != n:
        raise ValueError(
            f"offsets_sec length {len(offsets_sec)} != bag_paths length {n}"
        )
    return offsets_sec


def _open_topic(path: Path, topic: str):
    """``(view, bag start, bag end)`` of one bag's topic, times in ns."""
    bf = BagFrame(path)
    try:
        view = bf[topic]
    except KeyError:
        raise ValueError(
            f"Bag {path.name!r} does not contain topic {topic!r}"
        )
    start = int(bf.metadata.start_time_ns or 0)
    return view, start, int(bf.metadata.end_time_ns or start + 1)


def series_of_bags(
    bag_paths: list[str | Path],
    topic: str,
    offsets_sec: list[float] | None = None,
    max_points_per_bag: int = 2000,
) -> list[tuple[dict[str, tuple[np.ndarray, np.ndarray]], int, float]]:
    """The same topic from several bags as lines to draw, for an overlay.

    Like :func:`align_bags_by_offset`, but every column keeps the times its
    values were recorded at instead of sharing rows. Memory is bounded per
    bag.

    Returns:
        Per bag, ``(series, start_ns, offset_sec)``: ``series`` as
        :func:`resurrector.core.streaming.stream_series` returns it, and
        what turns its times into the common axis,
        ``(t - start_ns) / 1e9 + offset_sec``.
    """
    out = []
    for raw_path, offset in zip(bag_paths, _checked_offsets(bag_paths, offsets_sec)):
        view, start, end = _open_topic(user_path(raw_path), topic)
        series = series_of_view(
            view, max_points=max(4, max_points_per_bag), bag_start_ns=start, bag_end_ns=end)
        out.append((series, start, float(offset)))
    return out


def align_bags_by_offset(
    bag_paths: list[str | Path],
    topic: str,
    offsets_sec: list[float] | None = None,
    labels: list[str] | None = None,
    max_points_per_bag: int = 2000,
) -> pl.DataFrame:
    """Read the same topic from multiple bags, overlay on a common time axis.

    Args:
        bag_paths: List of bag files. All must contain ``topic``.
        topic: The shared topic to overlay.
        offsets_sec: Per-bag time offsets applied AFTER the
            relative-to-start normalization. Defaults to all zeros.
            ``offsets_sec[i] > 0`` shifts ``bag_paths[i]`` to the right.
        labels: Per-bag display labels. Defaults to the bag's filename.
        max_points_per_bag: Each bag's series is bucket-downsampled to
            at most ``2 * (max_points_per_bag // 2)`` points before
            concatenation, so a 100-message bag and a 1M-message bag
            both render smoothly. Memory bounded per bag — never
            materializes the full topic.

    Returns:
        Long-format DataFrame with columns:
            - ``bag_label`` (str): for Plotly's color/group axis
            - ``relative_t_sec`` (float): seconds from the row's own bag's
              start, with its offset applied. A topic that starts 8 s into
              its bag starts at 8
            - all numeric columns from the topic, flattened by dot
              notation (whatever the BagFrame produces)

    Raises:
        ValueError: if ``bag_paths`` is empty, lengths don't match, or
            a bag is missing the topic.
    """
    offsets_sec = _checked_offsets(bag_paths, offsets_sec)
    n = len(bag_paths)
    if labels is not None and len(labels) != n:
        raise ValueError(
            f"labels length {len(labels)} != bag_paths length {n}"
        )

    num_buckets = max(1, max_points_per_bag // 2)

    pieces: list[pl.DataFrame] = []
    for i, raw_path in enumerate(bag_paths):
        path = user_path(raw_path)
        view, bag_start, bag_end = _open_topic(path, topic)
        # Stream-aggregate this bag's topic to bucketed min/max points.
        df = stream_bucketed_minmax_from_view(
            view, num_buckets=num_buckets, bag_start_ns=bag_start, bag_end_ns=bag_end,
        )
        if df.height == 0:
            continue

        # Seconds from this bag's start, then the user's offset. Not from the
        # topic's first message: that would slide a topic that starts late
        # out of line with everything else in its bag.
        offset_ns = int(offsets_sec[i] * 1e9)
        df = df.with_columns(
            (
                (pl.col("timestamp_ns") - bag_start + offset_ns)
                / 1e9
            ).alias("relative_t_sec")
        )
        label = labels[i] if labels else path.stem
        df = df.with_columns(pl.lit(label).alias("bag_label"))
        pieces.append(df)

    if not pieces:
        return pl.DataFrame({
            "bag_label": [], "relative_t_sec": [], "timestamp_ns": [],
        })

    # diagonal_relaxed handles the case where one bag has additional
    # nested columns the other doesn't — fills nulls instead of erroring.
    return pl.concat(pieces, how="diagonal_relaxed")
