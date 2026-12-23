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

from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import numpy as np
import polars as pl

from resurrector.core.bag_frame import BagFrame
from resurrector.core.paths import user_path
from resurrector.core.streaming import series_of_view, stream_bucketed_minmax_from_view, stream_series
from resurrector.ingest.scanner import BAG_EXTENSIONS


def unique_labels(bag_paths: list[str | Path], extension: bool = False) -> list[str]:
    """A name for each bag that no other one has: the file's name without its
    extension (with it for ``extension``), and as many folders before it as it
    takes (``run_a/run``).

    Recordings often share a file name, and an overlay that calls two bags
    ``run`` draws and averages them as one.
    """
    paths = [Path(p) for p in bag_paths]
    bags = list(dict.fromkeys(paths))
    names = [p.with_suffix("") if p.suffix.lower() in BAG_EXTENSIONS and not extension else p for p in bags]
    # run.bag and run.mcap in one folder keep their extensions.
    twins = Counter(names)
    parts = [(p if twins[name] > 1 else name).parts for name, p in zip(names, bags)]
    labels = [p[-1] if p else "" for p in parts]
    for depth in range(2, max(map(len, parts), default=0) + 1):
        shared = Counter(labels)
        labels = ["/".join(p[-depth:]) if shared[label] > 1 else label for p, label in zip(parts, labels)]
    label_of = dict(zip(bags, labels))
    picked: Counter[Path] = Counter()  # the same bag twice
    out = []
    for p in paths:
        picked[p] += 1
        out.append(label_of[p] if picked[p] == 1 else f"{label_of[p]} ({picked[p]})")
    return out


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


# How many of its usual intervals a topic may go without a message before a
# difference leaves the stretch out: interpolating across it would compare
# the other bag with values nobody recorded.
_GAP_INTERVALS = 10


def difference_of_bags(
    bag_a: str | Path,
    bag_b: str | Path,
    topic: str,
    column: str,
    offsets_sec: tuple[float, float] = (0.0, 0.0),
    max_points: int = 2000,
) -> tuple[np.ndarray, np.ndarray]:
    """``bag_b`` minus ``bag_a``, for one numeric column of a topic both have.

    Compared at the messages of the bag that has more of them, with the other
    one interpolated to those times: 0 where the two recorded the same. NaN
    where either has no data: before or after its topic runs, in a dropout,
    or without a value. Reads both bags side by side, one chunk of each in
    memory at a time.

    Returns:
        ``(seconds, values)`` on the axis of :func:`series_of_bags`, at most
        ``max_points`` points: past that, each time bucket's lowest and
        highest difference.

    Raises:
        ValueError: A bag doesn't have the topic or the column.
    """
    sides = []
    for path, offset, name in zip((bag_a, bag_b), offsets_sec, unique_labels([bag_a, bag_b])):
        view, start, _ = _open_topic(user_path(path), topic)
        # On one axis: nanoseconds from the bag's start, shifted by its offset.
        sides.append((view, start - round(offset * 1e9), name))
    flip = sides[0][0].message_count < sides[1][0].message_count
    if flip:
        sides.reverse()
    (base, base_zero, _), (other, _, _) = sides
    has_column = set()

    def chunks(view, zero: int, name: str) -> Iterator[tuple[np.ndarray, np.ndarray]]:
        for chunk in view.iter_chunks(chunk_size=50_000):
            kind = chunk.schema.get(column)
            if chunk.height and kind is not None and (kind.is_numeric() or kind == pl.Boolean):
                has_column.add(name)
                v = chunk[column].cast(pl.Float64, strict=False).to_numpy()
                yield chunk["timestamp_ns"].to_numpy() - zero, np.where(np.isfinite(v), v, np.nan)

    info = other._info  # noqa: SLF001
    span = (info.last_time_ns or 0) - (info.first_time_ns or 0)
    gap = _GAP_INTERVALS * span / max(other.message_count - 1, 1) if span else np.inf

    def frames() -> Iterator[pl.DataFrame]:
        for t, v, at in _interpolated(chunks(*sides[0]), chunks(*sides[1]), gap):
            yield pl.DataFrame({"timestamp_ns": t, column: (v - at) if flip else (at - v)})

    first, last = base._info.first_time_ns, base._info.last_time_ns  # noqa: SLF001
    t, v = stream_series(
        frames(), max_points=max(4, max_points), message_count=base.message_count,
        time_range=((first or 0) - base_zero, (last or 0) - base_zero),
    ).get(column, (np.array([], dtype=np.int64), np.array([])))
    for _, _, name in sides:
        if name not in has_column:
            raise ValueError(f"Bag {name!r} has no numbers in {column!r} on {topic!r}")
    return t / 1e9, v


def _interpolated(base, other, gap: float) -> Iterator[tuple[np.ndarray, np.ndarray, np.ndarray]]:
    """``base``'s chunks ``(times, values)``, in pieces, each with ``other``
    interpolated to its times. Both come in time order. NaN outside ``other``,
    and between two of its samples more than ``gap`` apart."""
    ot, ov = np.array([], dtype=np.int64), np.array([])
    more = True
    for t, v in base:
        while len(t):
            # Everything up to other's newest sample can be answered now.
            ready = len(t) if not more else int(np.searchsorted(t, ot[-1], side="right")) if len(ot) else 0
            if ready:
                yield t[:ready], v[:ready], _at(t[:ready], ot, ov, gap)
                t, v = t[ready:], v[ready:]
                continue
            nt, nv = next(other, (None, None))
            if nt is None:
                more = False
            else:
                ot, ov = np.concatenate((ot[-1:], nt)), np.concatenate((ov[-1:], nv))


def _at(t: np.ndarray, ot: np.ndarray, ov: np.ndarray, gap: float) -> np.ndarray:
    if not len(ot):
        return np.full(len(t), np.nan)
    v = np.interp(t, ot, ov, left=np.nan, right=np.nan)
    after = np.searchsorted(ot, t, side="left").clip(1, max(len(ot) - 1, 1))
    if len(ot) > 1:
        v[(ot[after] - ot[after - 1] > gap) & (t != ot[after]) & (t != ot[after - 1])] = np.nan
    return v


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
        labels: Per-bag display labels. Defaults to the bags' file names, with
            their folders where two are the same (:func:`unique_labels`).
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

    labels = labels or unique_labels(bag_paths)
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
        df = df.with_columns(pl.lit(labels[i]).alias("bag_label"))
        pieces.append(df)

    if not pieces:
        return pl.DataFrame({
            "bag_label": [], "relative_t_sec": [], "timestamp_ns": [],
        })

    # diagonal_relaxed handles the case where one bag has additional
    # nested columns the other doesn't — fills nulls instead of erroring.
    return pl.concat(pieces, how="diagonal_relaxed")
