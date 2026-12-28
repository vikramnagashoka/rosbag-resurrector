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
    as_floats, concat_chunks, series_of_view, silence_ns, stream_bucketed_minmax_from_view, stream_series,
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
    max_points = whole_number("max_points_per_bag", max_points_per_bag)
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

    def chunks(view, zero: int, name: str) -> Iterator[tuple[np.ndarray, np.ndarray]]:
        for chunk in named(view.iter_chunks(chunk_size=50_000), bag=name):
            if not chunk.height:
                continue
            kind = chunk.schema.get(column)
            if kind is None or not (kind.is_numeric() or kind == pl.Boolean):
                # A missing array element is a gap even if absent for a whole chunk.
                v = np.full(chunk.height, np.nan)
            else:
                has_column.add(name)
                if kind.is_integer():
                    # Python integers keep even a uint64 - int64 exact. Nulls
                    # mustn't force the rest of the column through Float64.
                    v = np.asarray(chunk[column].to_list(), dtype=object)
                    if chunk[column].null_count():
                        v[chunk[column].is_null().to_numpy()] = np.nan
                else:
                    v = as_floats(chunk[column]).to_numpy()
            yield chunk["timestamp_ns"].to_numpy() - zero, v

    # Interpolating across a silence would compare the other bag with values nobody recorded.
    gap = silence_ns(other) or np.inf

    def frames() -> Iterator[pl.DataFrame]:
        for t, _, delta in _interpolated(chunks(*sides[0][:3]), chunks(*sides[1][:3]), gap, difference=True):
            yield pl.DataFrame({"timestamp_ns": t, "delta": -delta if flip else delta})

    t, v = stream_series(
        frames(), max_points=whole_number("max_points", max_points), message_count=base.message_count,
        time_range=(first - base_zero, last - base_zero), gap_ns=silence_ns(base),
    ).get("delta", (np.array([], dtype=np.int64), np.array([])))
    for _, _, name, _ in sides:
        if name not in has_column:
            raise ValueError(f"Bag {name!r} has no numbers in {column!r} on {topic!r}")
    return t / 1e9, v


def _interpolated(
    base, other, gap: float, *, difference: bool = False,
) -> Iterator[tuple[np.ndarray, np.ndarray, np.ndarray]]:
    """Yield base times, values and the other stream at those times, optionally
    less the base values. Match samples at the same time by their order,
    repeating the last available sample when one stream has more of them.
    Carry one sample across chunks, even when simulated time has stopped.
    """
    ot, ov = np.array([], dtype=np.int64), np.array([])
    skipped = 0  # earlier samples at ot[0] already consumed
    more = True
    last = (None, 0)  # base's newest time, and how many samples it had there
    for t, v in base:
        if not len(t):
            continue
        place = np.arange(len(t)) - np.searchsorted(t, t)
        if t[0] == last[0]:
            place[:np.searchsorted(t, t[0], side="right")] += last[1]
        last = (t[-1], place[-1] + 1)
        while len(t):
            ready = len(t) if not more else 0
            if more and len(ot):
                # Before the newest time, both neighbours are known. At that
                # time we can already pair as many samples as we have seen.
                ready = int(np.searchsorted(t, ot[-1]))
                available = len(ot) - np.searchsorted(ot, ot[-1])
                if ot[0] == ot[-1]:
                    available += skipped
                if ready < len(t) and t[ready] == ot[-1]:
                    end = np.searchsorted(t, ot[-1], side="right")
                    ready = min(end, ready + max(0, available - place[ready]))
            if ready:
                less = v[:ready] if difference else None
                yield t[:ready], v[:ready], _at(t[:ready], place[:ready], ot, ov, gap, skipped, less)
                t, v, place = t[ready:], v[ready:], place[ready:]
                continue
            nt, nv = next(other, (None, None))
            if nt is None:
                more = False
            elif len(nt):
                if len(ot):
                    skipped = available - 1
                    ot, ov = np.concatenate((ot[-1:], nt)), np.concatenate((ov[-1:], nv))
                else:
                    ot, ov = nt, nv


def _at(t, place, ot, ov, gap, skipped, less) -> np.ndarray:
    """Value at each time, or NaN outside the other stream and in silences.
    Subtract before rounding a counter, even at interpolated times.
    """
    result = np.full(len(t), np.nan)
    if not len(ot):
        return result
    if less is not None and (ov.dtype == object) != (less.dtype == object):
        # A counter may be an integer in one recording and a float in the
        # other. Subtracting a float directly would round the integer too.
        def whole_values(values):
            if values.dtype == object:
                return values
            return np.asarray([int(x) if x.is_integer() else x for x in values.tolist()], dtype=object)
        ov, less = whole_values(ov), whole_values(less)
    first = np.searchsorted(ot, t)
    end = np.searchsorted(ot, t, side="right")
    there = end > first
    indices = first + place - (t == ot[0]) * skipped
    row = np.minimum(indices, end - 1)[there]
    result[there] = ov[row] if less is None else ov[row] - less[there]

    between = np.flatnonzero(~there & (first > 0) & (first < len(ot)))
    if len(between):
        right = first[between]
        between = between[ot[right] - ot[right - 1] <= gap]
        right = first[between]
        left = right - 1
        a, b = ov[left], ov[right]
        span, step = ot[right] - ot[left], t[between] - ot[left]
        if less is not None and a.dtype == less.dtype == object:
            # Weight the two exact differences in whole nanoseconds. Even a
            # line spanning a reset can pass within one tick of a sample.
            reference = less[between]
            result[between] = ((a - reference) * (span - step) + (b - reference) * step) / span
        else:
            a, b = a.astype(float), b.astype(float)
            interpolated = a + (b - a) * (step / span)
            result[between] = interpolated if less is None else interpolated - less[between]
    return result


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
            at most ``max_points_per_bag`` points before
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
    max_points_per_bag = whole_number("max_points_per_bag", max_points_per_bag)

    pieces: list[pl.DataFrame] = []
    # Stream-aggregate each bag's topic to bucketed min/max points.
    read = partial(stream_bucketed_minmax_from_view, max_points=max_points_per_bag)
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
