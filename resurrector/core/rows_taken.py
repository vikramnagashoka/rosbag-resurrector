"""What the rows of a LeRobot or RLDS dataset hold of its action topics.

LeRobot's frames end where the first topic does, a synced table has a row for
each message of its anchor, and a low rate passes over messages, so a dataset
can hold less of a topic than the recording. What is checked of its action is
about what is in it: a message after the last frame can't spoil the action,
and can't be the action either.

Whether a row has a value is asked of the code that makes the rows for the
export (:func:`~resurrector.core.sync.iter_synchronize`,
:func:`~resurrector.core.lerobot_export.asof_on_grid`), up to the first row
that has one. The rows need only the times of the anchor, so its messages
aren't decoded.
"""

from __future__ import annotations

import heapq
import itertools
import math
import re
from contextlib import closing
from dataclasses import dataclass, replace
from functools import cached_property
from typing import TYPE_CHECKING, Iterable, Iterator, Sequence

import numpy as np
import polars as pl

from resurrector.core.bag_text import sec_text
from resurrector.core.exceptions import (
    DecodeFailedError, SyncOutOfOrderError, SyncSchemaDriftError, UnreadableBagError,
)
from resurrector.core.part import unsaid
from resurrector.core.streaming import quietly
from resurrector.core.units import called
from resurrector.ingest.parser import parse_bag, peeking

if TYPE_CHECKING:
    from resurrector.core.bag_frame import BagFrame, TimeslicedBagFrame

_PER_CHUNK = 1_000
_TIMES_PER_CHUNK = 50_000
_ROWS = "the rows"  # no topic can be called that

# Numbers that are no command by themselves.
_NO_COMMAND = re.compile(r"(^|[._])(stamp|timestamp)([._](s|secs?|seconds|ms|msecs?|us|usecs?|ns|nsecs?|nanosecs?|nanoseconds))?$"
                         r"|^time(\.(secs?|nanosec|nsecs?))?$|(^|\.)layout\.data_offset$")


def command_numbers(schema: pl.Schema) -> list[str]:
    """The columns of a topic's table that can be a command: its numbers,
    without times and the layout of an array."""
    from resurrector.core.lerobot_export import numeric_columns

    return [c for c in numeric_columns(schema) if not _NO_COMMAND.search(c)]


def text_values(schema: pl.Schema) -> list[str]:
    """The columns of a topic's table that an RLDS action keeps beside its
    numbers, without the names of coordinate frames."""
    from resurrector.core.lerobot_export import other_columns

    return [c for c in other_columns(schema) if not c.endswith("frame_id")]


@dataclass(frozen=True)
class Rows:
    """The settings of an export that decide its rows."""

    format: str
    hz: float | None = None
    method: str = "nearest"
    tolerance_ms: float | None = None
    anchor: str | None = None

    def with_anchor(self, anchor: str | None) -> "Rows":
        return replace(self, anchor=anchor)

    @property
    def name(self) -> str:
        """What the dataset calls a row."""
        return "frame" if self.format == "lerobot" else "step"


class EpisodeRows:
    """The rows that ``rows`` makes of ``topics`` of ``bag``, a bag, a slice
    of one or concatenated bags."""

    def __init__(self, rows: Rows, bag, topics: Sequence[str], action_topics: Sequence[str]):
        self.rows, self.bag, self.action_topics = rows, bag, action_topics
        self.topics = [t for t in topics if t in bag and not getattr(bag[t], "undecodable_reason", None)]

    def value_of(self, topic: str) -> tuple[bool, list[str]]:
        """Whether a row has a value of ``topic``: a number that isn't NaN, or
        in RLDS text. If none has, also the columns that the rows have of it.
        True when no row can be made: the export says why."""
        from resurrector.core.bag_frame import LARGE_TOPIC_THRESHOLD

        large = any(self.bag[t].message_count > LARGE_TOPIC_THRESHOLD for t in self.topics)  # the export streams
        try:
            with unsaid(), peeking():
                if large or _in_order(self.bag[topic]) and _in_order(self.bag[self._anchor]):
                    try:
                        return self._value_in(self._columns_of(topic, "streaming"))
                    except (SyncOutOfOrderError, SyncSchemaDriftError):  # which the other engine takes
                        if large:
                            raise
                return self._value_in(self._columns_of(topic, "eager"))
        except (DecodeFailedError, UnreadableBagError, SyncOutOfOrderError, SyncSchemaDriftError):
            return True, []

    def _value_in(self, chunks: Iterator[pl.DataFrame]) -> tuple[bool, list[str]]:
        seen: dict[str, None] = {}
        chunk = None
        with closing(chunks):
            for chunk in chunks:
                if self._has_value(chunk).any():
                    return True, []
                seen |= dict.fromkeys(c for c in chunk.columns if chunk[c].null_count() < chunk.height)
        return chunk is None, list(seen)

    def taken(self, topic: str) -> tuple[int, int] | None:
        """The times of the first and the last message of ``topic`` that is in
        a row, or None when none is."""
        from resurrector.core.sync import _tolerance_ns

        rows = self.rows
        method, most = ("sample_and_hold", None) if rows.format == "lerobot" else (
            rows.method, _tolerance_ns(rows.method, rows.tolerance_ms))
        messages = heapq.merge(*(_times(v) for v in _views(self.bag[topic])))
        return _ends(_taken(self._times(), messages, method, most))

    def _has_value(self, chunk: pl.DataFrame) -> pl.Series:
        """Which rows of ``chunk`` have a value for an action."""
        numbers = command_numbers(chunk.schema)
        text = text_values(chunk.schema) if self.rows.format == "rlds" else []
        if not numbers and not text:
            return pl.repeat(False, chunk.height, dtype=pl.Boolean, eager=True)
        return chunk.select(pl.any_horizontal(
            *(pl.col(c).is_not_nan().fill_null(False) if chunk[c].dtype.is_float() else pl.col(c).is_not_null() for c in numbers),
            *((pl.col(c) != "").fill_null(False) if chunk[c].dtype == pl.String else pl.col(c).is_not_null() for c in text),
        ).alias("value"))["value"]

    def why_no_value(self, topic: str) -> tuple[str, bool | None]:
        """Why :meth:`value_of` found none, and whether a message has a value
        while the other topics are recorded, or None when none has at all."""
        row, n, having, within = self.rows.name, 0, 0, False
        times: list[int] = []
        failures: dict[str, list] = {}
        text = False
        start, end = self._others
        for chunk in quietly(self.bag[topic].iter_chunks(_PER_CHUNK), failures):
            n += chunk.height
            text = text or self.rows.format == "rlds" and bool(text_values(chunk.schema))
            if (found := chunk.filter(self._has_value(chunk))["timestamp_ns"]).len():
                having += found.len()
                times = [min([*times, found.min()]), max([*times, found.max()])]
                within = within or bool(found.is_between(start, end).any())
        n -= (lost := sum(count for count, _ in failures.values()))
        also = f" ({lost:,} more can't be decoded: {next(iter(failures.values()))[1]})" if lost else ""
        what = f"a number that isn't NaN{' or text' if text else ''}"
        if not having:
            return (f"its message doesn't have {what}" if n == 1 else f"none of its {n:,} messages has {what}") + also, None
        first, last = _ends(self._times()) or times
        if times[1] < first or times[0] > last:
            return f"it has values {self._at(*times)}{also}, and the dataset's {row}s are {self._at(first, last)}", within
        if having == n:
            return f"no {row} takes {'its message' if n == 1 else f'any of its {n:,} messages'}{also}", within
        return (f"{having:,} of its {n:,} messages {'has a value' if having == 1 else 'have a value'}{also}, and no {row} takes "
                f"{'it' if having == 1 else 'one of those'}"), within

    def ways_out(self, topic: str, within: bool) -> list[str]:
        """The changes that give a row a value of ``topic``, for a message to
        the user. ``within`` is what :meth:`why_no_value` gives."""
        from resurrector.core.lerobot_export import DEFAULT_FPS
        from resurrector.core.sync import effective_tolerance_ms

        rows, ways = self.rows, []
        if rows.format == "lerobot":
            if within:
                ways.append(f"raise the rate ({rows.hz or DEFAULT_FPS:g} frames a second, set with {called('downsample_hz')})")
        else:
            def works(**changed) -> bool:
                return EpisodeRows(replace(rows, **changed), self.bag, self.topics, self.action_topics).value_of(topic)[0]

            most = effective_tolerance_ms(rows.method, rows.tolerance_ms)
            if rows.hz and works(hz=None):
                ways.append(f"raise the rate ({rows.hz:g} steps a second, set with {called('downsample_hz')})")
            if most is not None and works(tolerance_ms=math.inf):
                ways.append(f"raise the tolerance ({most:g} ms, set with {called('tolerance_ms')})")
            if within and rows.anchor != topic:
                if works(anchor=topic):
                    ways.append(f"make a step of each of its messages ({topic} as {called('anchor')})")
                elif rows.hz and works(anchor=topic, hz=None):
                    ways.append(f"make a step of each of its messages ({topic} as {called('anchor')}, without {called('downsample_hz')})")
        if not within:
            ways.append("choose topics that have messages while the command is given")
        return ways

    def _at(self, first: int, last: int) -> str:
        """The range in seconds from the recording's start, which ``--start`` and every report count from."""
        start = min(parse_bag(v._bag_path).get_metadata().start_time_ns  # noqa: SLF001
                    for t in self.topics for v in _views(self.bag[t]))
        first, last = (sec_text((t - start) / 1e9) for t in (first, last))
        return f"at {first} s" if first == last else f"from {first} to {last} s"

    @cached_property
    def _anchor(self) -> str:
        return self.rows.anchor if self.rows.anchor in self.topics else max(self.topics, key=lambda t: self.bag[t].message_count)

    @cached_property
    def _others(self) -> tuple[int, int]:
        """From when to when the topics beside the action are recorded: each
        of them for frames, any of them for steps."""
        if self.rows.format == "lerobot":
            return self._episode or (0, -1)
        spans = [_span(v)[1:] for t in self.topics if t not in self.action_topics for v in _views(self.bag[t]) if v.message_count]
        return (min(first for first, _ in spans), max(last for _, last in spans)) if spans else (0, -1)

    @cached_property
    def _episode(self) -> tuple[int, int] | None:
        """From when to when a LeRobot episode has frames."""
        from resurrector.core.lerobot_export import TopicSpan, cameras, episode_ends, numeric_columns

        pictures = set(cameras(self.bag, self.topics, self.action_topics))
        spans = []
        for topic in self.topics:
            count, first, last = _span(self.bag[topic])
            if count:
                with closing(quietly(self.bag[topic].iter_chunks(_PER_CHUNK))) as chunks:
                    if topic in pictures or any(numeric_columns(c.schema) for c in chunks):
                        spans.append(TopicSpan(topic, first, last, count))
        if not spans:
            return None
        late, early = episode_ends(spans)
        return late.first, early.last

    @cached_property
    def _grid(self) -> np.ndarray:
        """The times of a LeRobot episode's frames."""
        from resurrector.core.lerobot_export import DEFAULT_FPS, build_grid

        return build_grid(*self._episode, int(self.rows.hz or DEFAULT_FPS)) if self._episode else np.empty(0, dtype=np.int64)

    def _times(self) -> Iterator[int]:
        """The times of the rows, in order."""
        from resurrector.core.transforms import iter_downsample_temporal

        if self.rows.format == "lerobot":
            return map(int, self._grid)
        anchor = self.bag[self._anchor]
        times = [_times(v) for v in _views(anchor)]
        if not self.rows.hz:
            return heapq.merge(*times)
        chunks = iter_downsample_temporal(_in_chunks(itertools.chain.from_iterable(times)), self.rows.hz)
        kept = (t for chunk in chunks for t in chunk["timestamp_ns"].to_list())
        return kept if _in_order(anchor) else iter(sorted(kept))

    def _columns_of(self, topic: str, engine: str) -> Iterator[pl.DataFrame]:
        """The columns of ``topic`` in the rows, from the code that makes them for the export."""
        from resurrector.core.lerobot_export import asof_on_grid
        from resurrector.core.sync import iter_synchronize
        from resurrector.core.topic_names import safe_names
        from resurrector.core.transforms import iter_downsample_temporal

        view, rows = self.bag[topic], self.rows
        if rows.format == "lerobot":
            # The first frames alone, before all of them: the first has a value in nearly every recording.
            for grid in (self._grid[:_PER_CHUNK], self._grid)[self._grid.size <= _PER_CHUNK:]:
                if grid.size:
                    with closing(view.iter_chunks(_PER_CHUNK)) as chunks:
                        until = itertools.takewhile(lambda c, end=grid[-1]: c["timestamp_ns"][0] <= end, chunks)
                        yield asof_on_grid(until, grid, None).drop("timestamp_ns")
            return
        before = ""
        if topic == self._anchor:
            chunks = view.iter_chunks(_PER_CHUNK)
        else:
            before = f"{safe_names([_ROWS, topic])[topic]}__"
            chunks = iter_synchronize(
                {_ROWS: _Times(self.bag[self._anchor]), topic: view}, method=rows.method, tolerance_ms=rows.tolerance_ms,
                anchor=_ROWS, engine=engine, chunk_size=_PER_CHUNK, late_columns="add")
        for chunk in iter_downsample_temporal(chunks, rows.hz) if rows.hz else chunks:
            yield chunk.drop("timestamp_ns").rename(lambda c: c[len(before):])


class _Times:
    """The message times of a topic, in place of it as the anchor of a sync."""

    def __init__(self, view):
        self._view, self.name, self.message_count = view, _ROWS, view.message_count

    def iter_chunks(self, chunk_size: int = 0) -> Iterator[pl.DataFrame]:
        return _in_chunks(itertools.chain.from_iterable(map(_times, _views(self._view))))

    def to_polars(self, force: bool = False) -> pl.DataFrame:
        return pl.concat(self.iter_chunks())


def _taken(rows: Iterable[int], messages: Iterable[int], method: str, most: int | None) -> Iterator[int]:
    """The times of the messages that rows at ``rows`` take, both in order, as
    :mod:`resurrector.core.sync` matches them within ``most`` nanoseconds."""
    messages = iter(messages)
    before, after = None, next(messages, None)
    for row in rows:
        while after is not None and after <= row:
            before, after = after, next(messages, None)
        beside = [t for t in (before, after) if t is not None]
        if before == row or not beside:
            beside = beside[:1]
        elif method == "nearest":  # of two equally close, the later
            beside = [min(reversed(beside), key=lambda t: abs(t - row))]
        elif method == "sample_and_hold":
            beside = [before] if before is not None else []
        elif len(beside) == 1:  # interpolate takes both
            beside = []
        reach = beside[1] - beside[0] if len(beside) == 2 else abs(beside[0] - row) if beside else 0
        if most is None or reach <= most:
            yield from beside


def between(bag: "BagFrame", start: int, end: int) -> "TimeslicedBagFrame":
    """``bag`` with the messages from ``start`` to ``end`` only."""
    from resurrector.core.bag_frame import TimeslicedBagFrame

    part = TimeslicedBagFrame(bag, None, None)
    part._start_ns, part._end_ns = start, end + 1  # noqa: SLF001
    return part


def _ends(times: Iterable[int]) -> tuple[int, int] | None:
    """The first and the last of ``times``."""
    first = last = None
    for t in times:
        first = t if first is None else min(first, t)
        last = t if last is None else max(last, t)
    return None if first is None else (first, last)


def _views(view) -> list:
    return getattr(view, "_views", [view])  # of concatenated bags


def _in_order(view) -> bool:
    """Whether a topic's messages come in the order of their times. Those of
    bags that overlap, or were given in another order, don't."""
    spans = [_span(v)[1:] for v in _views(view) if v.message_count]
    return all(before[1] <= after[0] for before, after in zip(spans, spans[1:]))


def _span(view) -> tuple[int, int | None, int | None]:
    """How many messages a topic of one bag has, and the times of the first and the last."""
    from resurrector.core.bag_frame import _count_window

    info = view._info  # noqa: SLF001
    if info.message_count and (info.first_time_ns is None or info.last_time_ns is None):
        info = _count_window(parse_bag(view._bag_path), [info], view._start_time_ns, view._end_time_ns)[info.name]  # noqa: SLF001
    return info.message_count, info.first_time_ns, info.last_time_ns


def _times(view) -> Iterator[int]:
    """The times of a topic's messages in one bag, from their headers."""
    for _, t, _ in parse_bag(view._bag_path).iter_sizes([view.name], view._start_time_ns, view._end_time_ns):  # noqa: SLF001
        yield t


def _in_chunks(times: Iterator[int]) -> Iterator[pl.DataFrame]:
    while part := list(itertools.islice(times, _TIMES_PER_CHUNK)):
        yield pl.DataFrame({"timestamp_ns": pl.Series(part, dtype=pl.Int64)})
