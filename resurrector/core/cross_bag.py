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

import logging
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from functools import partial
from pathlib import Path
from typing import TypeVar

import numpy as np
import polars as pl

from resurrector.core.bag_frame import BagFrame, TopicView, share_warnings
from resurrector.core.part import named, naming
from resurrector.core.paths import user_path
from resurrector.core.streaming import (
    as_floats, concat_chunks, first_whole, series_of_view, silence_ns, stream_bucketed_minmax_from_view, stream_series,
    view_range,
)
from resurrector.core.topic_names import comma_note
from resurrector.core.units import number, sec_to_ns, whole_number
from resurrector.ingest.ros2msg import field_column
from resurrector.ingest.scanner import BAG_EXTENSIONS

logger = logging.getLogger(__name__)

_T = TypeVar("_T")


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
    return [number("offsets_sec", o, None, finite=True) for o in offsets_sec]


def _open_topic(path: Path, topic: str):
    """``(view, bag start, bag end)`` of one bag's topic, times in ns."""
    bf = BagFrame(path)
    try:
        view = bf[topic]
    except KeyError:
        raise ValueError(
            f"Bag {path.name!r} does not contain topic {topic!r}.{comma_note([topic], bf.topic_names)}"
        )
    start = int(bf.metadata.start_time_ns or 0)
    return view, start, int(bf.metadata.end_time_ns or start + 1)


def _of_each_bag(bag_paths: Sequence[str | Path], topic: str, labels: Sequence[str],
                 read: Callable[..., _T]) -> Iterator[tuple[_T, TopicView, int]]:
    """``(read(view), view, bag start)`` for each bag's ``topic``. What a read
    logs names its bag, but for the fields a table leaves out: once for all."""
    opened = [_open_topic(user_path(path), topic) for path in bag_paths]
    for i, (view, start, end) in enumerate(opened):
        with naming(bag=labels[i] if len(opened) > 1 else ""):
            got = read(view, bag_start_ns=start, bag_end_ns=end)
        share_warnings(view, [v for v, *_ in opened[i + 1:]])
        yield got, view, start


def series_of_bags(
    bag_paths: list[str | Path],
    topic: str,
    offsets_sec: list[float] | None = None,
    max_points_per_bag: int = 2000,
) -> list[tuple[dict[str, tuple[np.ndarray, np.ndarray]], int, float, int]]:
    """The same topic from several bags as lines to draw, for an overlay.

    Like :func:`align_bags_by_offset`, but every column keeps the times its
    values were recorded at instead of sharing rows. Memory is bounded per
    bag.

    Returns:
        Per bag, ``(series, start_ns, offset_sec, messages)``: ``series`` as
        :func:`resurrector.core.streaming.stream_series` returns it, what
        turns its times into the common axis,
        ``(t - start_ns) / 1e9 + offset_sec``, and how many messages it's of.
    """
    offsets = _checked_offsets(bag_paths, offsets_sec)
    max_points = max(4, whole_number("max_points_per_bag", max_points_per_bag))
    return [
        (series, start, float(offset), view.message_count)
        for offset, (series, view, start) in zip(offsets, _of_each_bag(
            bag_paths, topic, unique_labels(bag_paths), partial(series_of_view, max_points=max_points)))
    ]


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
    offsets = _checked_offsets([bag_a, bag_b], offsets_sec)
    for path, offset, name in zip((bag_a, bag_b), offsets, unique_labels([bag_a, bag_b])):
        view, start, end = _open_topic(user_path(path), topic)
        # On one axis: nanoseconds from the bag's start, shifted by its offset.
        sides.append((view, start - sec_to_ns(offset), name, view_range(view, start, end)))
    flip = sides[0][0].message_count < sides[1][0].message_count
    if flip:
        sides.reverse()
    (base, base_zero, _, (first, last)), (other, *_) = sides
    has_column = set()
    zero_value = None  # taken off both sides before they become floats

    def chunks(view, zero: int, name: str) -> Iterator[tuple[np.ndarray, np.ndarray]]:
        nonlocal zero_value
        for chunk in named(view.iter_chunks(chunk_size=50_000), bag=name):
            kind = chunk.schema.get(column)
            if chunk.height and kind is not None and (kind.is_numeric() or kind == pl.Boolean):
                has_column.add(name)
                if zero_value is None and chunk[column].null_count() < chunk.height:
                    zero_value = first_whole(chunk[column])
                v = as_floats(chunk[column], less=zero_value or 0).to_numpy()
                yield chunk["timestamp_ns"].to_numpy() - zero, v

    # Interpolating across a silence would compare the other bag with values nobody recorded.
    gap = silence_ns(other) or np.inf

    def frames() -> Iterator[pl.DataFrame]:
        for t, v, at in _interpolated(chunks(*sides[0][:3]), chunks(*sides[1][:3]), gap):
            yield pl.DataFrame({"timestamp_ns": t, column: (v - at) if flip else (at - v)})

    t, v = stream_series(
        frames(), max_points=max(4, whole_number("max_points", max_points)), message_count=base.message_count,
        time_range=(first - base_zero, last - base_zero), gap_ns=silence_ns(base),
    ).get(column, (np.array([], dtype=np.int64), np.array([])))
    for _, _, name, _ in sides:
        if name not in has_column:
            raise ValueError(f"Bag {name!r} has no numbers in {column!r} on {topic!r}")
    return t / 1e9, v


def _interpolated(base, other, gap: float) -> Iterator[tuple[np.ndarray, np.ndarray, np.ndarray]]:
    """``base``'s chunks ``(times, values)``, in pieces, each with ``other``
    interpolated to its times. Both come in time order. Where several samples
    have one time, as on simulated time, each goes with the other's in its place.
    NaN outside ``other``, and between two of its samples more than ``gap`` apart."""
    ot, ov = np.array([], dtype=np.int64), np.array([])
    more = True
    last = (None, 0)  # base's newest time, and how many samples it had there
    for t, v in base:
        first = np.searchsorted(t, t, side="left")  # of each sample's time
        place = np.arange(len(t)) - first
        if len(t):
            place[first == 0] += last[1] if t[0] == last[0] else 0
            last = (t[-1], place[-1] + 1)
        while len(t):
            # Everything before other's newest time can be answered now: more may come at that one.
            ready = len(t) if not more else int(np.searchsorted(t, ot[-1])) if len(ot) else 0
            if ready:
                yield t[:ready], v[:ready], _at(t[:ready], place[:ready], ot, ov, gap)
                t, v, place = t[ready:], v[ready:], place[ready:]
                continue
            nt, nv = next(other, (None, None))
            if nt is None:
                more = False
            else:
                newest = np.searchsorted(ot, ot[-1:]).sum()  # the first at the newest time
                ot, ov = np.concatenate((ot[newest:], nt)), np.concatenate((ov[newest:], nv))


def _at(t: np.ndarray, place: np.ndarray, ot: np.ndarray, ov: np.ndarray, gap: float) -> np.ndarray:
    if not len(ot):
        return np.full(len(t), np.nan)
    v = np.interp(t, ot, ov, left=np.nan, right=np.nan)
    first, end = np.searchsorted(ot, t, side="left"), np.searchsorted(ot, t, side="right")
    there = end > first
    after = first.clip(1, len(ot) - 1)
    v[~there & (ot[after] - ot[after - 1] > gap)] = np.nan
    v[there] = ov[np.minimum(first + place, end - 1)[there]]
    return v


_OWN_COLUMNS = ("bag_label", "relative_t_sec")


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
        max_points_per_bag: Each bag's series is reduced to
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
              notation (whatever the BagFrame produces). A field of the
              message called ``relative_t_sec`` or ``bag_label`` is
              ``@relative_t_sec`` or ``@bag_label``

        A bag without a message on ``topic`` has no rows, and a warning
        names it.

    Raises:
        ValueError: if ``bag_paths`` is empty, lengths don't match, or
            a bag is missing the topic, or an offset isn't a finite number.
    """
    offsets_sec = _checked_offsets(bag_paths, offsets_sec)
    n = len(bag_paths)
    if labels is not None and len(labels) != n:
        raise ValueError(
            f"labels length {len(labels)} != bag_paths length {n}"
        )

    labels = labels or unique_labels(bag_paths)
    num_buckets = max(1, whole_number("max_points_per_bag", max_points_per_bag) // 2)

    pieces: list[pl.DataFrame] = []
    # Stream-aggregate each bag's topic to bucketed min/max points.
    read = partial(stream_bucketed_minmax_from_view, num_buckets=num_buckets)
    for i, (df, _, bag_start) in enumerate(_of_each_bag(bag_paths, topic, labels, read)):
        if df.height == 0:
            logger.warning("%s has no messages on %s, so it isn't in the overlay.", labels[i], topic)
            continue

        # Seconds from this bag's start, then the user's offset. Not from the
        # topic's first message: that would slide a topic that starts late
        # out of line with everything else in its bag.
        into = df["timestamp_ns"].to_numpy() - bag_start + sec_to_ns(offsets_sec[i])
        df = df.rename({c: field_column(c, _OWN_COLUMNS) for c in df.columns})
        pieces.append(df.with_columns(  # NumPy divides exactly; polars turns 1.001 into 1.0010000000000001
            pl.Series("relative_t_sec", into / 1e9), pl.lit(labels[i]).alias("bag_label")))

    if not pieces:
        return pl.DataFrame({
            "bag_label": [], "relative_t_sec": [], "timestamp_ns": [],
        })

    # One bag can have nested columns the other doesn't: null there.
    return concat_chunks(pieces)
