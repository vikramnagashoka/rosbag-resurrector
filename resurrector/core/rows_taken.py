"""Which messages of a topic the rows of a LeRobot or RLDS dataset take.

LeRobot's frames end where the first topic does, and a synced table has a row
for each message of its anchor, so a dataset can hold less of a topic than the
recording. What is checked of the dataset is about the messages in it: one
after the last frame can't spoil the action, and can't be the action either.

The range is from the first message a row takes to the last. With fewer rows
than messages some in between are in none; the writers, which have the rows,
refuse an action without a value in any. Memory: one message time at a time.
"""

from __future__ import annotations

import itertools
from contextlib import closing
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Iterable, Iterator, Sequence

import polars as pl

from resurrector.core.streaming import quietly
from resurrector.core.units import called
from resurrector.ingest.parser import parse_bag

if TYPE_CHECKING:
    from resurrector.core.bag_frame import BagFrame, TimeslicedBagFrame

NONE_TAKEN = (1, 0)
_TIMES_PER_CHUNK = 50_000


@dataclass(frozen=True)
class Rows:
    """The settings of an export that decide its rows."""

    format: str
    hz: float | None = None
    method: str = "nearest"
    tolerance_ms: float | None = None
    anchor: str | None = None
    boundary: str = "null"

    def with_anchor(self, anchor: str | None) -> "Rows":
        return replace(self, anchor=anchor)

    @property
    def reach(self) -> str:
        """How a row of a synced table takes a message, for a message to the user."""
        from resurrector.core.sync import tolerance_used

        most = tolerance_used(self.method, self.tolerance_ms)
        return f"{self.method}, {most if isinstance(most, str) else f'{most:g} ms, set with ' + called('tolerance_ms')}"

    def taken(
        self, bag, topics: Sequence[str], action_topics: Sequence[str], topic: str, alike: bool = False,
    ) -> tuple[int, int] | None:
        """The times of the first and the last message of ``topic`` that is in
        a row of ``bag``'s ``topics``: :data:`NONE_TAKEN` when none is, and
        None for all of them, or when no row can be made.

        ``alike`` says that each of its messages has what the others have, so
        that only :data:`NONE_TAKEN` matters: that rarely takes any reading."""
        lerobot = self.format == "lerobot"
        if lerobot and alike:  # each frame has a value of every topic
            return None
        topics = [t for t in topics if t in bag and not getattr(bag[t], "undecodable_reason", None)]
        ends = _frames(bag, topics, action_topics, self.hz) if lerobot else self._rows(bag, topics, exact=not alike)
        _, first, last = _span(bag[topic])
        if ends is None or first is None or alike and first <= ends[1] and last >= ends[0]:
            return None
        start, end = self._ends(_times(bag[topic]), *ends)
        if start is None or end is None or end < start:
            return NONE_TAKEN
        return None if (start, end) == (first, last) else (start, end)

    def _rows(self, bag, topics: Sequence[str], exact: bool) -> tuple[int, int] | None:
        """The times of the first and the last row of the synced table."""
        from resurrector.core.transforms import iter_downsample_temporal

        anchor = self.anchor if self.anchor in topics else max(topics, key=lambda t: bag[t].message_count)
        _, first, last = _span(bag[anchor])
        if first is not None and self.hz and exact:
            for chunk in iter_downsample_temporal(_in_chunks(_times(bag[anchor])), self.hz):
                last = int(chunk["timestamp_ns"][-1])
        return None if first is None else (first, last)

    def _ends(self, times: Iterable[int], first: int, last: int) -> tuple[int | None, int | None]:
        """The first and the last of the sorted ``times`` that the rows from
        ``first`` to ``last`` take, as :mod:`resurrector.core.sync` matches them."""
        from resurrector.core.sync import _tolerance_ns

        before = after = until = beyond = None  # the times beside the first row, and beside the last
        for t in times:
            if t <= first:
                before = t
            elif after is None:
                after = t
            if t > last:
                beyond = t
                break
            until = t

        method, most = "sample_and_hold", None  # LeRobot's frames
        if self.format != "lerobot":
            method, most = self.method, _tolerance_ns(self.method, self.tolerance_ms)

        def near(a: int | None, b: int | None) -> bool:
            return a is not None and b is not None and (most is None or b - a <= most)

        if method == "nearest":  # of two equally close, the later
            start = before if near(before, first) and (after is None or first - before < after - first) else after
            end = beyond if near(last, beyond) and (until is None or beyond - last <= last - until) else until
        elif method == "sample_and_hold":
            start, end = before if near(before, first) else after, until
        else:
            hold = self.boundary == "hold"  # a row before a topic's first message, or after its last, takes that one
            start = before if before == first or near(before, after) or hold and after is None and near(before, first) else after
            end = beyond if until != last and near(until, beyond) or hold and until is None and near(last, beyond) else until
        return start, end


def between(bag: "BagFrame", start: int, end: int) -> "TimeslicedBagFrame":
    """``bag`` with the messages from ``start`` to ``end`` only."""
    from resurrector.core.bag_frame import TimeslicedBagFrame

    part = TimeslicedBagFrame(bag, None, None)
    part._start_ns, part._end_ns = start, end + 1  # noqa: SLF001
    return part


def _frames(
    bag: "BagFrame", topics: Sequence[str], action_topics: Sequence[str], fps: float | None,
) -> tuple[int, int] | None:
    """The times of an episode's first and last frame."""
    from resurrector.core.lerobot_export import DEFAULT_FPS, TopicSpan, build_grid, cameras, episode_ends, numeric_columns

    pictures = set(cameras(bag, topics, action_topics))
    spans = []
    for topic in topics:
        count, first, last = _span(bag[topic])
        if first is None:
            continue
        with closing(quietly(bag[topic].iter_chunks(1000))) as chunks:
            if topic in pictures or any(numeric_columns(c.schema) for c in chunks):
                spans.append(TopicSpan(topic, first, last, count))
    if not spans:
        return None
    late, early = episode_ends(spans)
    grid = build_grid(late.first, early.last, int(fps or DEFAULT_FPS))
    return (int(grid[0]), int(grid[-1])) if len(grid) else None


def _views(view) -> list:
    return getattr(view, "_views", [view])  # of concatenated bags


def _span(view) -> tuple[int, int | None, int | None]:
    """How many messages a topic has, and the times of the first and the last."""
    from resurrector.core.bag_frame import _count_window

    infos = []
    for v in _views(view):
        info = v._info  # noqa: SLF001
        if info.message_count and (info.first_time_ns is None or info.last_time_ns is None):
            info = _count_window(parse_bag(v._bag_path), [info], v._start_time_ns, v._end_time_ns)[info.name]  # noqa: SLF001
        if info.message_count:
            infos.append(info)
    if not infos:
        return 0, None, None
    return (sum(i.message_count for i in infos), min(i.first_time_ns for i in infos), max(i.last_time_ns for i in infos))


def _times(view) -> Iterator[int]:
    """The times of a topic's messages, from their headers."""
    for v in _views(view):
        for _, t, _ in parse_bag(v._bag_path).iter_sizes([v.name], v._start_time_ns, v._end_time_ns):  # noqa: SLF001
            yield t


def _in_chunks(times: Iterator[int]) -> Iterator[pl.DataFrame]:
    while part := list(itertools.islice(times, _TIMES_PER_CHUNK)):
        yield pl.DataFrame({"timestamp_ns": pl.Series(part, dtype=pl.Int64)})
