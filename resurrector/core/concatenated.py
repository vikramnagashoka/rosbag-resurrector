"""N-bag concatenated stream API (v0.6.0 — Sub-feature B.2).

Lets you treat a sequence of bags as a single time-aligned stream:

    import resurrector
    bf = resurrector.concatenate_bags(["a.mcap", "b.mcap", "c.mcap"], mode="time")
    df = bf["/imu/data"].to_polars()  # rows from all 3 bags, sorted by ts

Two modes:

- ``mode="time"`` — order bags by their ``start_time_ns``; messages
  flow in absolute-time order (assumes the bags are time-disjoint;
  overlapping bags' messages will appear interleaved by their per-bag
  iteration order, which may not be globally sorted).

- ``mode="index"`` — preserve the user-supplied list order regardless
  of timestamps. Useful when bags share a logical sequence (e.g.
  trial 1 / trial 2 / trial 3) that doesn't align with wall-clock.

:meth:`ConcatenatedBagFrame.sync` matches by time across the bags, whatever
their order, and gives the rows in the order the bags are read. Where a row of
one recording has a value of another, a warning counts the rows. A bag that
starts within a second of the end of one with a synced topic in common goes on
with its recording (within two messages of its busiest topic, up to 10 s, where
that is slower), and bags without one can be parts of one.

Over 1M messages of a topic, bags that overlap are read again for each of them,
with a chunk of each in memory: 20 that all overlap take about 20 times as long.

Memory-bounded: composes ``BagFrame.iter_chunks()`` per bag, so the
peak memory is bounded by ``chunk_size`` × max bag size. Doesn't
materialize anything across bags ahead of time.
"""

from __future__ import annotations

from collections import defaultdict
from functools import cached_property
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator

import numpy as np
import polars as pl

from resurrector.core.bag_frame import LARGE_TOPIC_THRESHOLD, BagFrame, left_out_together, message_span, share_warnings
from resurrector.core.bag_text import length_text
from resurrector.core.cross_bag import unique_labels
from resurrector.core.exceptions import LargeTopicError
from resurrector.core.part import named
from resurrector.core.paths import user_path
from resurrector.core.streaming import concat_chunks
from resurrector.ingest.parser import FailuresSaid, Message, TopicInfo


# The column of a topic's rows that has their bag's number, for the sync. No field can be called that.
BAG = "\0bag"

# A bag of the same recording starts this long after another's end at most, or
# twice as long as its busiest topic takes for a message, up to the second. Or it
# starts this long before the end: a recorder doesn't sort across two files.
_GOES_ON_NS = (1_000_000_000, 10_000_000_000)
_LATE_NS = 100_000_000

_LEAST_ROWS = 100  # read at a time of each bag that is merged with others


class ConcatenatedTopicView:
    """A virtual TopicView that spans multiple bags' instances of one topic.

    Mirrors the subset of :class:`resurrector.core.bag_frame.TopicView`
    surface that's safe to compose across bags: ``iter_chunks``,
    ``to_polars``, ``message_count``, ``message_type``. Eager bulk
    operations like ``to_numpy`` aren't supported because they'd
    require concatenating across bags in memory — explicit caller
    intent should drive that.
    """

    _may_go_back = True  # the times of its rows, where the next bag starts

    def __init__(self, parent: "ConcatenatedBagFrame", topic: str):
        self._parent = parent
        self._topic = topic
        # Find the per-bag views that have this topic; bags missing the
        # topic are silently skipped (the schema may differ across bags).
        self._numbers = [i for i, bf in enumerate(parent._bag_frames)
                         if topic in {ti.name for ti in bf.metadata.topics}]
        self._views = [parent._bag_frames[i][topic] for i in self._numbers]
        self._labels = [parent._labels[i] if parent.n_bags > 1 else "" for i in self._numbers]

    @property
    def name(self) -> str:
        """The topic's name."""
        return self._topic

    @property
    def message_count(self) -> int:
        """The topic's messages in all the bags together."""
        return sum(v.message_count for v in self._views)

    @property
    def message_type(self) -> str:
        """The topic's type in the first bag that has it. Bags can differ:
        ``resurrector qc FOLDER`` names a topic whose type does."""
        return self._views[0].message_type if self._views else "unknown"

    @cached_property
    def _spans(self) -> list[tuple[int, int, int]]:
        """The times of the topic's first and last message in each bag that
        has one, and the bag's place in ``_views``, in the order they are read."""
        return [(*message_span(view)[1:], i) for i, view in enumerate(self._views) if view.message_count]

    @cached_property
    def _in_time_order(self) -> bool:
        """Whether the messages come in the order of their times. Those of
        bags that overlap, or were joined in another order, don't."""
        return all(b[0] >= a[1] for a, b in zip(self._spans, self._spans[1:]))

    def left_out_fields(self, *, scan: bool = True) -> dict[str, str]:
        """:meth:`TopicView.left_out_fields` over the messages of all the bags."""
        return {name: what for name, (_, what) in left_out_together(self._views, scan).fields().items()}

    @property
    def n_bags_with_topic(self) -> int:
        """How many of the bags have this topic."""
        return len(self._views)

    def iter_chunks(self, chunk_size: int = 50_000) -> Iterator[pl.DataFrame]:
        """Yield DataFrames from each bag's view in concatenation order.

        Each yielded DataFrame is a chunk from a single bag — chunks
        don't span bag boundaries. If you want a single contiguous
        DataFrame, call ``to_polars()`` (which collects + concats).
        """
        for i in range(len(self._views)):
            yield from self._read(i, chunk_size)

    def _read(self, i: int, chunk_size: int, numbered: bool = False, failed: dict[int, FailuresSaid] | None = None,
              look: Callable[[pl.DataFrame], None] | None = None) -> Iterator[pl.DataFrame]:
        """The chunks of one bag, each given to ``look`` first. ``numbered``
        ones have the column :data:`BAG`. ``failed`` has, for each bag, what
        earlier reads said of messages that don't decode."""
        view = self._views[i]
        number = pl.lit(self._numbers[i], pl.Int64).alias(BAG)
        chunks = view.iter_chunks(chunk_size=chunk_size)
        for chunk in named(chunks if failed is None else failed[i].read(chunks), bag=self._labels[i]):
            if look:
                look(chunk)
            yield chunk.with_columns(number) if numbered else chunk
        # The other bags leave out the same fields: one warning for all.
        share_warnings(view, [v for v in self._views if v is not view])

    def _in_order(self, chunk_size: int, numbered: bool, failed: dict[int, FailuresSaid] | None = None) -> Iterator[pl.DataFrame]:
        """:meth:`iter_chunks` with what :meth:`_read` can add."""
        for i in range(len(self._views)):
            yield from self._read(i, chunk_size, numbered, failed)

    def _by_time(self, chunk_size: int, since: int, failed: dict[int, FailuresSaid], numbered: bool,
                 look: Callable[[pl.DataFrame], None]) -> Iterator[pl.DataFrame]:
        """The rows in the order of their times, whatever the order of the
        bags. Of those at one time, the first bag's come first. A bag that
        ends before the last message up to ``since`` is left out: no row from
        ``since`` on can take one of it. ``failed`` is as :meth:`_read` has it.
        ``look`` gets each bag's chunks before they are merged, where a type
        that holds both can round a number.

        Memory: ``chunk_size`` rows, or ``_LEAST_ROWS`` of each bag where many overlap."""
        last = max((t for span in self._spans for t in span[:2] if t <= since), default=None)
        spans = sorted(span for span in self._spans if last is None or span[1] >= last)
        while spans:
            n, end = 1, spans[0][1]
            while n < len(spans) and spans[n][0] <= end:
                n, end = n + 1, max(end, spans[n][1])
            together, spans = sorted(i for *_, i in spans[:n]), spans[n:]
            size = max(chunk_size // n, _LEAST_ROWS) if n > 1 else chunk_size
            bags = [self._read(i, size, numbered, failed, look) for i in together]
            yield from _merged(bags) if n > 1 else bags[0]

    def to_polars(self, force: bool = False) -> pl.DataFrame:
        """Concatenate all bags' messages into one DataFrame.

        Memory: O(sum of message counts × per-row size). For very large
        N-bag concatenations, prefer ``iter_chunks()`` and process
        chunk-by-chunk.

        Raises:
            LargeTopicError: The bags have over ``LARGE_TOPIC_THRESHOLD``
                messages together, and ``force`` is False.
        """
        if not force and self.message_count > LARGE_TOPIC_THRESHOLD:
            raise LargeTopicError(self._topic, self.message_count, LARGE_TOPIC_THRESHOLD)
        return concat_chunks(self.iter_chunks())

    def __len__(self) -> int:
        return self.message_count

    def __repr__(self) -> str:
        return (
            f"<ConcatenatedTopicView name='{self._topic}' "
            f"bags={self.n_bags_with_topic} "
            f"messages={self.message_count}>"
        )


def _merged(bags: list[Iterator[pl.DataFrame]]) -> Iterator[pl.DataFrame]:
    """The rows of ``bags``, each in time order, as one table in time order.
    Of those at one time, the first bag's come first. Holds a chunk of each."""
    bags = [_whole_times(bag) for bag in bags]
    held = {i: chunk for i, bag in enumerate(bags) if (chunk := next(bag, None)) is not None}
    while held:
        until = min(chunk["timestamp_ns"][-1] for chunk in held.values())
        ready = []
        for i, chunk in list(held.items()):
            n = int(np.searchsorted(chunk["timestamp_ns"].to_numpy(), until, side="right"))
            ready.append(chunk[:n])
            rest = chunk[n:] if n < chunk.height else next(bags[i], None)
            if rest is None:
                del held[i]
            else:
                held[i] = rest
        yield concat_chunks(c for c in ready if c.height).sort("timestamp_ns", maintain_order=True)


def _whole_times(chunks: Iterable[pl.DataFrame]) -> Iterator[pl.DataFrame]:
    """``chunks`` cut so that rows at one time are in one chunk."""
    rest = None
    for chunk in chunks:
        if not chunk.height:
            continue
        chunk = chunk if rest is None else concat_chunks([rest, chunk])
        times = chunk["timestamp_ns"].to_numpy()
        n = int(np.searchsorted(times, times[-1], side="left"))
        if n:
            yield chunk[:n]
        rest = chunk[n:]
    if rest is not None:
        yield rest


class ConcatenatedBagFrame:
    """N bags presented as a single time-aligned stream.

    Built by :func:`concatenate_bags`. Read-only — mutation operations
    (close, scan, etc.) aren't propagated to the underlying bags.

    Surface: ``[topic]`` returns a :class:`ConcatenatedTopicView`,
    ``topics`` is the union of all underlying bags' topics, ``mode``
    is the ordering strategy used at construction.
    """

    def __init__(
        self,
        bag_paths: list[str | Path],
        mode: str = "time",
        bag_ids: list[int] | None = None,
        labels: list[str] | None = None,
    ):
        if not bag_paths:
            raise ValueError("concatenate_bags requires at least one bag")
        if mode not in ("time", "index"):
            raise ValueError(
                f"mode must be 'time' or 'index'; got {mode!r}"
            )
        self._mode = mode
        self._bag_paths = [user_path(p) for p in bag_paths]
        self._bag_frames = [BagFrame(p) for p in self._bag_paths]
        self._bag_ids = list(bag_ids) if bag_ids else list(range(len(self._bag_paths)))
        self._labels = list(labels) if labels else unique_labels(self._bag_paths)
        for name, given in (("labels", self._labels), ("bag_ids", self._bag_ids)):
            if len(given) != len(self._bag_paths):
                raise ValueError(f"{name} length {len(given)} != bags length {len(self._bag_paths)}")

        # Sort by mode
        if mode == "time":
            order = sorted(
                range(len(self._bag_frames)),
                key=lambda i: self._bag_frames[i].metadata.start_time_ns,
            )
            self._bag_frames = [self._bag_frames[i] for i in order]
            self._bag_paths = [self._bag_paths[i] for i in order]
            self._bag_ids = [self._bag_ids[i] for i in order]
            self._labels = [self._labels[i] for i in order]
        # "index" mode: already in user-supplied order

    @property
    def mode(self) -> str:
        """How the bags were ordered: ``"time"`` or ``"index"``."""
        return self._mode

    @property
    def n_bags(self) -> int:
        """How many bags there are."""
        return len(self._bag_frames)

    @property
    def topics(self) -> list[str]:
        """Union of every underlying bag's topic names, sorted."""
        out: set[str] = set()
        for bf in self._bag_frames:
            for ti in bf.metadata.topics:
                out.add(ti.name)
        return sorted(out)

    @property
    def topic_info(self) -> list[TopicInfo]:
        """Aggregate TopicInfo per topic.

        message_count is the sum across bags. message_type is the
        first bag's type — drift across bags is the caller's problem
        (run the bag-side QC tool to detect it).
        """
        # topic name -> (first message_type, summed message_count, first encoding, first schema)
        agg: dict[str, dict] = {}
        for bf in self._bag_frames:
            for ti in bf.metadata.topics:
                if ti.name not in agg:
                    agg[ti.name] = {
                        "message_type": ti.message_type,
                        "message_count": ti.message_count,
                        "schema_encoding": ti.schema_encoding,
                        "schema_data": ti.schema_data,
                        "frequency_hz": ti.frequency_hz,
                    }
                else:
                    agg[ti.name]["message_count"] += ti.message_count
        return [
            TopicInfo(
                name=name,
                message_type=v["message_type"],
                message_count=v["message_count"],
                schema_encoding=v["schema_encoding"],
                schema_data=v["schema_data"],
                frequency_hz=v["frequency_hz"],
            )
            for name, v in sorted(agg.items())
        ]

    @property
    def bag_paths(self) -> list[Path]:
        """The bags' files, in the order they are read."""
        return list(self._bag_paths)

    @property
    def labels(self) -> list[str]:
        """Each bag's name in :attr:`bag_paths` order, no two the same."""
        return list(self._labels)

    @property
    def total_duration_sec(self) -> float:
        """Sum of underlying bag durations (no overlap detection)."""
        return sum(bf.metadata.duration_sec for bf in self._bag_frames)

    duration_sec = total_duration_sec  # as BagFrame has it

    def _apart(self, topics: Iterable[str]) -> tuple[np.ndarray, np.ndarray] | None:
        """For each two bags, by number, whether a row of one shouldn't have a
        message of the other: they are of different recordings. And the
        recording of each bag. One that starts where another with one of
        ``topics`` ends goes on with its recording, and recordings without one
        in common can be parts of one. None when no two bags are apart."""
        topics = set(topics)
        held = [{t.name for t in bf.metadata.topics if t.message_count} & topics for bf in self._bag_frames]
        recording = list(range(self.n_bags))
        spans = sorted((m.start_time_ns, m.end_time_ns, i) for i, bf in enumerate(self._bag_frames)
                       if (m := bf.metadata).message_count)
        ends: list[tuple[int, int, int]] = []  # of the bags that none goes on from so far, and how long after one can
        for start, end, i in spans:
            before = min((e for e in ends if -_LATE_NS <= start - e[0] <= e[2] and held[e[1]] & held[i]),
                         key=lambda e: abs(start - e[0]), default=None)
            if before is not None:
                ends.remove(before)
                recording[i] = recording[before[1]]
            interval = (end - start) // max(max(t.message_count for t in self._bag_frames[i].metadata.topics) - 1, 1)
            ends.append((end, i, min(max(2 * interval, _GOES_ON_NS[0]), _GOES_ON_NS[1])))
        having: dict[int, set[str]] = defaultdict(set)
        for i, names in enumerate(held):
            having[recording[i]] |= names
        apart = np.array([[a != b and bool(having[a] & having[b]) for b in recording] for a in recording])
        return (apart, np.array(recording)) if apart.any() else None

    def sync(
        self, topics: list[str], method: str = "nearest", tolerance_ms: float | None = None, anchor: str | None = None,
        **options: Any,
    ) -> pl.DataFrame:
        """:meth:`BagFrame.sync` over the bags together: the same arguments and
        columns. The rows come in the order the bags are read.

        Example::

            bf = concatenate_bags(["part1.mcap", "part2.mcap"])
            df = bf.sync(["/imu/data", "/joint_states"], tolerance_ms=20)
        """
        from resurrector.core.sync import synchronize, views_of
        return synchronize(views_of(self, topics), method, tolerance_ms, anchor, **options)

    def undecodable_topics(self, topics: list[str] | None = None) -> list:
        """:meth:`BagFrame.undecodable_topics` over every bag, one entry per topic."""
        found: dict = {}
        for bf in self._bag_frames:
            for t in bf.undecodable_topics(topics):
                found.setdefault(t.topic, t)
        return [found[t] for t in sorted(found)]

    def __getitem__(self, topic: str) -> ConcatenatedTopicView:
        if topic not in self.topics:
            raise KeyError(
                f"Topic {topic!r} not found in any of the {self.n_bags} bags"
            )
        return ConcatenatedTopicView(self, topic)

    def __contains__(self, topic: str) -> bool:
        return topic in self.topics

    def __iter__(self) -> Iterator[str]:
        """The topic names, as for :class:`BagFrame`."""
        return iter(self.topics)

    def __len__(self) -> int:
        """Number of topics (:attr:`n_bags` counts bags)."""
        return len(self.topics)

    def __bool__(self) -> bool:
        return True

    def iter_messages(self, topic: str) -> Iterator[Message]:
        """Stream every message on a topic from every bag in order."""
        if topic in self:
            view = self[topic]
            for label, one in zip(view._labels, view._views):
                yield from named(one.iter_messages(), bag=label)

    def __repr__(self) -> str:
        return (
            f"<ConcatenatedBagFrame mode='{self._mode}' "
            f"bags={self.n_bags} topics={len(self.topics)} "
            f"total_duration={length_text(self.total_duration_sec)}>"
        )


def concatenate_bags(
    bags: list[str | Path],
    mode: str = "time",
    labels: list[str] | None = None,
) -> ConcatenatedBagFrame:
    """Build a ConcatenatedBagFrame from N bag paths.

    Args:
        bags: List of bag file paths.
        mode: ``"time"`` (sort by start_time_ns) or ``"index"`` (preserve
            user order). Default: ``"time"``.
        labels: Optional human-friendly labels per bag, paired by index.
            Defaults to the bags' file names, with their folders where two
            are the same (:func:`~resurrector.core.cross_bag.unique_labels`).

    Returns:
        :class:`ConcatenatedBagFrame` — supports ``[topic]`` →
        :class:`ConcatenatedTopicView`, ``topics``, ``iter_messages``, ``sync``.

    Raises:
        ValueError: If ``bags`` is empty, ``mode`` is invalid, or there
            isn't one label per bag.

    Example::

        from resurrector import concatenate_bags

        bf = concatenate_bags(["session1.mcap", "session2.mcap"])
        df = bf["/imu/data"].to_polars()  # rows from both bags
        print(f"{len(df)} total IMU messages across {bf.n_bags} bags")
    """
    return ConcatenatedBagFrame(bag_paths=bags, mode=mode, labels=labels)
