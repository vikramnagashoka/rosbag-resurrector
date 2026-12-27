"""Multi-stream temporal synchronization.

Aligns multiple topics that publish at independent rates to a single
anchor stream. Two engines, producing the same columns except where
listed further down:

- **eager** (v0.3.x behavior): materializes every topic via
  ``view.to_polars()`` and matches via ``np.searchsorted``. Sees each
  whole topic at once (sorts it, unifies its dtypes) at O(N) memory
  per topic. Available for backward compat and small bags via
  ``engine="eager"``.

- **streaming** (v0.4.0): two samples of each topic around the current
  anchor timestamp, whatever the method and the tolerance, plus one chunk
  of each topic. Same per-method rules as eager. Selected via
  ``engine="streaming"``.

``engine="auto"`` (the default) routes to eager when every topic is
under ``LARGE_TOPIC_THRESHOLD`` and to streaming otherwise — small bags
keep the v0.3.x behavior, big bags get the bounded-memory path.

Both engines produce output in chunks through :func:`iter_synchronize`;
:func:`synchronize` concatenates them. The output schema is fixed
before the first chunk, so every chunk can go to the same streaming
writer (this is how synced exports stay bounded).

Output columns, both engines: ``timestamp_ns`` (the anchor's), the
anchor topic's columns, then each other topic's columns in the order
the topics were passed, each topic's in its own column order. Each
topic's columns start with its name (``/imu/data`` -> ``imu_data__``);
topics that would get the same prefix (``/a/b`` and ``/a_b``) get
different ones, with a warning (:mod:`resurrector.core.topic_names`).
A topic with no messages in the range keeps its columns, without values,
when the bag has messages of it elsewhere, and is left out when it has
none; a warning names it either way, and a topic whose messages have no
fields (``std_msgs/Empty``), which has no column to give unless it is the
anchor. Anchor columns keep their dtype
(Float32, UInt and Int32 included). A non-anchor integer (signed or
unsigned) or float column (Float32 included) is Float64, with NaN,
never null, where a row has no match or the source value is null; a
warning names one with integers past 2**53, which Float64 rounds.
``interpolate`` makes non-anchor Booleans Float64 too. Other non-anchor
columns (Boolean, String, List, ...) keep their dtype, null where
unmatched.

What counts as a match, both engines (``tolerance_ms=None`` is 50 ms for
``nearest``, no limit for the others):

- ``nearest``: the sample closest in time, if within the tolerance. Of two
  equally close, or at one time, the later one.
- ``sample_and_hold``: the last sample at or before the row, if no older
  than the tolerance.
- ``interpolate``: a row at a sample's exact time takes that sample.
  Between two samples no further apart than the tolerance, numbers (bools
  too) are on the line between them, NaN if either side has none, and
  strings and lists are the earlier sample's. Before a topic's first
  sample and after its last there is no match, unless ``boundary`` says
  otherwise.

Without a limit, a topic's last value goes on filling rows after the topic
stopped (and its first one, rows before it started). A warning names the topic,
how many rows, and how old the value gets. Not for a latched topic (``/map``),
whose value does hold.

Every method is tested to give the same frame on both engines
(``tests/test_sync_streaming.py``) apart from the differences below.

Where the streaming engine differs from eager:

- Columns and dtypes come from each topic's first ``SCHEMA_ROWS``
  messages (50,000, whatever the chunk size), where eager unifies them
  across the whole topic. Later values the output column can't hold
  raise :class:`SyncSchemaDriftError` (all null, then values; ints then
  floats in an anchor Int64 column). Ints and floats mix freely in a
  Float64 output column. A column that first appears later than that
  comes after the other columns; ``iter_synchronize`` leaves it out, with
  a warning, unless asked to add it (``late_columns="add"``, which
  exports use).
- A non-anchor column with no value in the whole topic is a Null column;
  eager makes it Float64, all NaN.
- Fixed-size Array columns keep their dtype, null where unmatched;
  eager's ``nearest`` and ``sample_and_hold`` turn numeric Arrays into
  Array(Float64), NaN-filled where unmatched.
- A column no message has until the anchor has ended, and then without a
  value (a list that grows, empty): eager has it, all empty. Streaming never
  reads that far.
- ``out_of_order``, ``max_buffer_messages`` and ``max_lateness_ms`` apply
  to streaming only. Eager sorts each non-anchor topic and keeps anchor
  rows in recorded order. Bags are read in log-time order, so neither
  engine sees an out-of-order bag topic.

Failure modes are surfaced as typed exceptions:

- :class:`SyncBufferExceededError` — only when ``out_of_order="reorder"``
  held back more than ``max_buffer_messages`` samples of a topic.
- :class:`SyncOutOfOrderError` — only when ``out_of_order="error"``.
- :class:`SyncBoundaryError` — only when ``boundary="error"`` and a row
  is before a topic's first sample or after its last.
- :class:`SyncSchemaDriftError` — a topic's column changed dtype
  partway through in a way its output column can't hold.
"""

from __future__ import annotations

import functools
import itertools
import logging
import math
from collections import deque
from typing import Any, Callable, Iterable, Iterator

import numpy as np
import polars as pl

from resurrector.core.bag_frame import LARGE_TOPIC_THRESHOLD, TopicView
from resurrector.core.bag_text import sec_text
from resurrector.core.exceptions import (
    AnchorNotSyncedError,
    SyncBoundaryError,
    SyncBufferExceededError,
    SyncOutOfOrderError,
    SyncSchemaDriftError,
    UndecodableTopic,
    UndecodableTopicError,
)
from resurrector.core.streaming import concat_chunks
from resurrector.core.topic_names import anchor_name, safe_name, safe_names, topic_list, topic_of_column
from resurrector.core.units import called, limit_as_json, ms_to_ns, number, read_limit, whole_number
from resurrector.ingest.latched import is_latched
from resurrector.ingest.parser import peeking

log = logging.getLogger("resurrector.core.sync")

# Rows per chunk yielded by iter_synchronize, and per input chunk the
# streaming engine reads. The streaming engine holds one input chunk per
# topic plus one output chunk as Python row dicts, so its peak memory
# follows this number: 10K rows take about a quarter of the memory of
# 50K, at the same speed.
SYNC_CHUNK_SIZE = 10_000

# Messages per topic the streaming engine reads before it fixes the
# output's columns and dtypes. Separate from the chunk size: a JointState
# whose velocity starts at message 20,000 must not lose it because the
# chunks got smaller. The same number of rows an unsynced export takes its
# columns from (export.CHUNK_SIZE).
SCHEMA_ROWS = 50_000

# How much of those messages the topics of one sync may keep in memory,
# together, until they are used. 50,000 messages of a 7-joint JointState
# are 10 MB. A topic over its share is read twice (_read_ahead).
READ_AHEAD_BYTES = 64_000_000

# Floor on the streaming engine's input chunk: a tiny output chunk
# shouldn't turn every message into its own DataFrame.
_MIN_READ_CHUNK = 1_000

# The ``method=`` values synchronize accepts. Public so callers that
# validate a method before syncing (dataset versions) list the same ones.
SYNC_METHODS = ("nearest", "interpolate", "sample_and_hold")
_METHODS = SYNC_METHODS  # the old private name

_CHOICES = {
    "engine": ("auto", "eager", "streaming"),
    "out_of_order": ("error", "warn_drop", "reorder"),
    "boundary": ("null", "drop", "hold", "error"),
    "late_columns": ("drop", "add"),
}

# ``tolerance_ms=None`` under ``nearest``. The other methods have no limit
# unless one is passed.
DEFAULT_TOLERANCE_MS = 50.0
_FOREVER_NS = 2**62  # added to a time in a bag, it still fits 64 bits

# Messages read from elsewhere in the bag for the columns of a topic that
# has none in the synced range.
_COLUMNS_PROBE = 20


# ---------------------------------------------------------------------------
# Public entry points
# ---------------------------------------------------------------------------


def views_of(bag, topics: Iterable[str]) -> dict[str, "TopicView"]:
    """The ``topic_views`` argument for some of a bag's (or time slice's) topics."""
    return {name: bag[name] for name in topic_list(topics, may_be_empty=True)}


def synchronize(
    topic_views: dict[str, "TopicView"],
    method: str = "nearest",
    tolerance_ms: float | None = None,
    anchor: str | None = None,
    *,
    engine: str = "auto",
    out_of_order: str = "error",
    boundary: str = "null",
    max_buffer_messages: int = 100_000,
    max_lateness_ms: float = 0.0,
    on_anchor: Callable[[str], None] | None = None,
) -> pl.DataFrame:
    """Synchronize multiple topics by timestamp.

    Args:
        topic_views: dict mapping topic name -> TopicView.
        method: ``"nearest"`` | ``"interpolate"`` | ``"sample_and_hold"``.
        tolerance_ms: the largest time difference, in milliseconds, that
            still counts as a match. ``None`` (default) is 50 ms for
            ``nearest`` and no limit for the other two. When you pass it,
            ``sample_and_hold`` gives no match for a held sample older
            than it, and ``interpolate`` none across a gap between two
            samples longer than it.
        anchor: topic name to use as the time reference. Defaults to
            the topic with the most messages.
        engine: ``"eager"`` (load everything, v0.3.x behavior),
            ``"streaming"`` (per-topic bounded buffers), or ``"auto"``
            (eager when all topics are under ``LARGE_TOPIC_THRESHOLD``,
            streaming otherwise, the default).
        out_of_order: what the streaming engine does when a topic's
            timestamps go backwards. Never needed for a bag: its messages
            are read in log-time order, whatever order they were written
            in. It covers views of your own that yield rows out of order.
              - ``"error"`` (default): raise SyncOutOfOrderError.
              - ``"warn_drop"``: log a warning, drop the late sample.
              - ``"reorder"``: hold samples back ``max_lateness_ms`` and
                sort them; one later than that is dropped, with a warning.
        boundary: interpolate-only. What to do with an anchor row before
            a topic's first sample or after its last:
              - ``"null"`` (default): no value for that topic's columns
                (NaN in numeric ones, null otherwise).
              - ``"drop"``: leave out the whole row.
              - ``"hold"``: take the first or last sample, unless it is
                further away than a ``tolerance_ms`` you passed.
              - ``"error"``: raise SyncBoundaryError.
        max_buffer_messages: the most messages of one topic that
            ``out_of_order="reorder"`` holds back; past it,
            SyncBufferExceededError. Ignored otherwise: every method
            matches with two samples per topic.
        max_lateness_ms: how long ``out_of_order="reorder"`` holds a
            sample back. Ignored otherwise, and never needed for a bag.
        on_anchor: Called with the anchor's name, also when it was picked
            for you. Not when there are no rows.

    Returns:
        Unified Polars DataFrame with columns prefixed by topic name
        (except ``timestamp_ns``, which is the anchor topic's
        timestamp). A topic with no messages in the range keeps its
        columns, with no values in them, when the bag has messages of it
        elsewhere; a warning names it either way. With no rows at all
        the frame is empty and a warning says why. Built by concatenating
        :func:`iter_synchronize`; use that directly to process a long
        sync chunk by chunk.

    Raises:
        ValueError: an unknown ``method``, ``engine``, ``out_of_order`` or
            ``boundary``, or a negative ``tolerance_ms``.
        AnchorNotSyncedError: ``anchor`` isn't one of the topics (also a
            ``KeyError`` and a ``ValueError``).
    """
    chunks, completed = whole_table_chunks(
        topic_views,
        method=method,
        tolerance_ms=tolerance_ms,
        anchor=anchor,
        engine=engine,
        out_of_order=out_of_order,
        boundary=boundary,
        max_buffer_messages=max_buffer_messages,
        max_lateness_ms=max_lateness_ms,
        on_anchor=on_anchor,
    )
    chunks = list(chunks)
    return completed(concat_chunks(chunks).rechunk()) if chunks else pl.DataFrame()


def whole_table_chunks(
    topic_views: dict[str, "TopicView"],
    method: str = "nearest",
    tolerance_ms: float | None = None,
    anchor: str | None = None,
    *,
    engine: str = "auto",
    out_of_order: str = "error",
    boundary: str = "null",
    max_buffer_messages: int = 100_000,
    max_lateness_ms: float = 0.0,
    on_anchor: Callable[[str], None] | None = None,
) -> tuple[Iterator[pl.DataFrame], Callable[[pl.DataFrame], pl.DataFrame]]:
    """The table of :func:`synchronize`, for a caller that can't hold it.

    Returns its chunks and what completes any run of its rows. A field that
    starts late in a large topic is a column of the later chunks only, and a
    column's type can change between chunks. So put the rows in the columns
    :func:`~resurrector.core.streaming.concat_chunks` gives all the chunks,
    then call that function on them: it fills in the gaps.
    """
    chunks, streaming_anchor = _start(
        topic_views,
        method=method,
        tolerance_ms=tolerance_ms,
        anchor=anchor,
        engine=engine,
        out_of_order=out_of_order,
        boundary=boundary,
        max_buffer_messages=max_buffer_messages,
        max_lateness_ms=max_lateness_ms,
        chunk_size=SYNC_CHUNK_SIZE,
        late_columns="add",
        on_anchor=on_anchor,
    )
    if streaming_anchor is None:
        return chunks, lambda df: df
    names = safe_names(topic_views, quiet=True)

    def completed(df: pl.DataFrame) -> pl.DataFrame:
        # A late field's gaps are null so far; in every other topic's numbers
        # than the anchor's a gap is NaN.
        return df.with_columns(
            pl.col(c).fill_null(float("nan")) for c, dtype in df.schema.items()
            if dtype == pl.Float64 and topic_of_column(c, names) != streaming_anchor
        )

    return chunks, completed


def iter_synchronize(
    topic_views: dict[str, "TopicView"],
    method: str = "nearest",
    tolerance_ms: float | None = None,
    anchor: str | None = None,
    *,
    engine: str = "auto",
    out_of_order: str = "error",
    boundary: str = "null",
    max_buffer_messages: int = 100_000,
    max_lateness_ms: float = 0.0,
    chunk_size: int = SYNC_CHUNK_SIZE,
    late_columns: str = "drop",
    on_anchor: Callable[[str], None] | None = None,
) -> Iterator[pl.DataFrame]:
    """Synchronize topics, yielding the result in chunks of ``chunk_size`` rows.

    Same arguments and semantics as :func:`synchronize`; concatenating
    the chunks gives its DataFrame, without any column that starts too
    late in a large topic (see ``late_columns``). Every chunk has the same
    schema unless ``late_columns="add"``, and no chunk is empty.

    Memory:
        - streaming: one output chunk, one input chunk per topic and, at
          the start, up to ``READ_AHEAD_BYTES`` (64 MB) of messages read
          ahead to set the columns. Never the whole result.
        - eager: every input topic is materialized (eager only runs when
          they are all under ``LARGE_TOPIC_THRESHOLD``, or when asked
          for), but output is built one chunk at a time.

    Sync errors (:class:`SyncOutOfOrderError`,
    :class:`SyncBoundaryError`, :class:`SyncBufferExceededError`,
    :class:`SyncSchemaDriftError`) are raised during iteration, possibly
    after earlier chunks were yielded.

    Args:
        chunk_size: Maximum rows per yielded DataFrame. The streaming
            engine also reads its inputs in chunks of this size (at
            least 1,000 rows).
        late_columns: streaming-only. What to do with a column that
            first appears after a topic's first ``SCHEMA_ROWS`` messages:
              - ``"drop"`` (default): leave it out, with a warning, so
                every chunk has the same schema.
              - ``"add"``: later chunks gain it, after the other columns,
                null (NaN is not filled in) where it has no value, and
                Float64 from the chunk where ints turn to floats. For
                writers that can add a column or report it.
        on_anchor: Called with the anchor's name before the first chunk,
            also when it was picked for you.

    Raises:
        ValueError: Unknown ``method``, ``engine``, ``out_of_order``,
            ``boundary`` or ``late_columns``, a ``tolerance_ms`` or
            ``max_lateness_ms`` that is negative or NaN, or ``chunk_size < 1``. Raised by the call itself, before
            iteration.
        UndecodableTopicError: A topic's message type can't be decoded
            (also a ``ValueError``). Raised by the call itself.
        AnchorNotSyncedError: ``anchor`` isn't one of the topics (also a
            ``KeyError``). Raised by the call itself.

    Example::

        from resurrector.core.sync import iter_synchronize
        views = {t: bf[t] for t in ["/imu/data", "/joint_states"]}
        for chunk in iter_synchronize(views, method="nearest"):
            writer.write_table(chunk.to_arrow())
    """
    chunks, _ = _start(
        topic_views,
        method=method,
        tolerance_ms=tolerance_ms,
        anchor=anchor,
        engine=engine,
        out_of_order=out_of_order,
        boundary=boundary,
        max_buffer_messages=max_buffer_messages,
        max_lateness_ms=max_lateness_ms,
        chunk_size=chunk_size,
        late_columns=late_columns,
        on_anchor=on_anchor,
    )
    return chunks


def _start(
    topic_views: dict[str, "TopicView"],
    *,
    method: str,
    tolerance_ms: float | None,
    anchor: str | None,
    engine: str,
    out_of_order: str,
    boundary: str,
    max_buffer_messages: int,
    max_lateness_ms: float,
    chunk_size: int,
    late_columns: str,
    on_anchor: Callable[[str], None] | None = None,
) -> tuple[Iterator[pl.DataFrame], str | None]:
    """Check the arguments and start an engine. Returns its chunks and, when
    it is the streaming one, the anchor (:func:`synchronize` needs it to
    fill a late field's gaps)."""
    chunk_size = whole_number("chunk_size", chunk_size)
    max_buffer_messages = whole_number("max_buffer_messages", max_buffer_messages)
    check_method(method)
    for option, value in (
        ("engine", engine), ("out_of_order", out_of_order),
        ("boundary", boundary), ("late_columns", late_columns),
    ):
        if value not in _CHOICES[option]:
            raise ValueError(
                f"Unknown {option}: {value!r}. Use {_names(_CHOICES[option], 'or')}."
            )
    tolerance_ns = _tolerance_ns(method, tolerance_ms)
    max_lateness_ns = min(ms_to_ns(number("max_lateness_ms", max_lateness_ms)), _FOREVER_NS)
    anchor = anchor_name(anchor)
    if anchor is not None and topic_views and anchor not in topic_views:
        raise AnchorNotSyncedError(anchor, topic_views)
    undecodable = [
        UndecodableTopic(name, view.message_type, reason)
        for name, view in topic_views.items()
        if (reason := getattr(view, "undecodable_reason", None)) is not None
    ]
    if undecodable:
        its_own = [t for t in undecodable if t.topic == anchor]
        raise UndecodableTopicError(its_own or undecodable, anchor=anchor if its_own else None)
    if not topic_views:
        log.warning("No topics to sync, so the synced table is empty.")
        return iter(()), None
    if boundary != "null" and method != "interpolate":
        log.warning(
            "boundary=%r only applies to method='interpolate', so it does nothing here.", boundary,
        )

    names = safe_names(topic_views)
    if engine == "auto":
        engine = (
            "streaming"
            if any(
                v.message_count > LARGE_TOPIC_THRESHOLD
                for v in topic_views.values()
            )
            else "eager"
        )
    if engine == "eager":
        return _iter_eager(
            topic_views, names,
            method=method,
            tolerance_ns=tolerance_ns,
            anchor=anchor,
            boundary=boundary,
            chunk_size=chunk_size,
            on_anchor=on_anchor,
        ), None
    # The most messages in the time range, a proxy for the highest frequency.
    anchor = anchor or max(topic_views, key=lambda t: topic_views[t].message_count)
    return _streaming_chunks(
        topic_views, names,
        anchor=anchor,
        method=method,
        tolerance_ns=tolerance_ns,
        out_of_order=out_of_order,
        boundary=boundary,
        max_buffer_messages=max_buffer_messages,
        max_lateness_ns=max_lateness_ns,
        chunk_size=chunk_size,
        late_columns=late_columns,
        on_anchor=on_anchor,
    ), anchor


def _names(items: Iterable[str], last: str) -> str:
    """``'a', 'b' or 'c'``."""
    *rest, end = [repr(i) for i in items]
    return f"{', '.join(rest)} {last} {end}" if rest else end


def unknown_method(method: Any) -> str:
    """What to say of a ``method`` that isn't one of :data:`SYNC_METHODS`."""
    name = called("sync_method")
    what = (f"{'The sync method' if name == 'sync_method' else name} is empty" if method == ""
            else f"Unknown sync method {str(method)!r}")
    return f"{what}. Choose one of: {', '.join(SYNC_METHODS)}."


def check_method(method: Any) -> None:
    """ValueError unless ``method`` is one of :data:`SYNC_METHODS`."""
    if method not in SYNC_METHODS:
        raise ValueError(unknown_method(method))


def effective_tolerance_ms(method: str, tolerance_ms: float | None) -> float | None:
    """The tolerance a sync uses: ``tolerance_ms``, or when it is None, the
    method's default (None for no limit). ValueError for one that
    :func:`~resurrector.core.units.read_limit` can't read."""
    if tolerance_ms is None:
        return DEFAULT_TOLERANCE_MS if method == "nearest" else None
    return read_limit("tolerance_ms", tolerance_ms)


def tolerance_used(method: str, tolerance_ms: Any) -> float | str:
    """:func:`effective_tolerance_ms` as files and answers give it:
    ``"no limit"`` when there is none."""
    ms = effective_tolerance_ms(method, tolerance_ms)
    return limit_as_json(math.inf if ms is None else ms)


def _tolerance_ns(method: str, tolerance_ms: float | None) -> int | None:
    ms = effective_tolerance_ms(method, tolerance_ms)
    return None if ms is None else min(ms_to_ns(ms), _FOREVER_NS)


# ---------------------------------------------------------------------------
# Topics with too little to match
# ---------------------------------------------------------------------------


def _columns_elsewhere(view: "TopicView") -> pl.Schema | None:
    """The columns of a topic with no messages in its view's time range,
    from its first messages in the bag. None when it has none there."""
    if not isinstance(view, TopicView) or (view._start_time_ns is None and view._end_time_ns is None):
        return None
    whole = TopicView(view._bag_path, view.name, view._topic_info)
    with peeking():
        chunks = whole.iter_chunks(_COLUMNS_PROBE)
        first = next(chunks, None)
        chunks.close()
    return first.schema if first is not None and first.height else None


def _warn_rounded(topic: str, df: pl.DataFrame, warned: set[str]) -> None:
    """Name a non-anchor topic's integer fields that Float64 can't hold
    exactly, once each: IDs and nanosecond times come out changed."""
    from resurrector.core.export import _beyond_float64_exact

    found = [
        col for col, dtype in df.schema.items()
        if dtype.is_integer() and col != "timestamp_ns" and col not in warned
        and _beyond_float64_exact(df[col])
    ]
    if found:
        warned.update(found)
        log.warning(
            "%s has integers beyond +/-2**53 in %s, and the synced table rounds them "
            "(its columns are Float64). To keep them exact, read or export %s without sync.",
            topic, ", ".join(found), topic,
        )


def _warn_no_fields(
    topic_views: dict[str, "TopicView"], columns: dict[str, Iterable[str]], anchor: str,
) -> None:
    """Name the topics whose messages hold nothing but their time
    (``std_msgs/Empty``), which the synced table has no column for."""
    bare = [
        name for name, cols in columns.items()
        if name != anchor and set(cols) == {"timestamp_ns"}
        and isinstance(topic_views[name], TopicView) and not topic_views[name].left_out_fields(scan=False)
    ]
    if bare:
        one = len(bare) == 1
        log.warning(
            "%s: the messages have no fields, only a time, so the synced table has no column for %s. "
            "Make %s the anchor for a row per message, or read %s without sync.",
            ", ".join(bare), "it" if one else "them", "it" if one else "one", "it" if one else "them",
        )


def _warn_too_few(
    method: str, anchor: str | None, rows: dict[str, int], columns: dict[str, bool],
) -> bool:
    """Name the topics with no messages, or under ``interpolate`` just one.
    ``rows`` has each topic's message count (only 0, 1 and more matter),
    ``columns`` says whether the output has columns for it. Returns False
    when the sync has no rows because its anchor is one of them."""
    empty = [t for t, n in rows.items() if n == 0]
    if len(empty) == len(rows):
        log.warning(
            "None of the topics (%s) has a message in this range, so the synced table is empty.",
            ", ".join(rows),
        )
        return False
    if anchor in empty:
        log.warning(
            "The anchor %s has no messages in this range, so there are no rows to align "
            "to and the synced table is empty.", anchor,
        )
        return False
    for has_columns, what in (
        (True, "no messages in this range, so there are no values (NaN, or null) in its columns"),
        (False, "no messages in this bag, so the synced table has no columns for it"),
    ):
        for t in empty:
            if columns[t] == has_columns:
                log.warning("%s has %s.", t, what)
    if method == "interpolate":
        for t, n in rows.items():
            if n == 1 and t != anchor:
                log.warning(
                    "%s has one message in this range, too few to interpolate: only a row "
                    "at that exact time has a value.", t,
                )
    return True


class _Held:
    """Counts the rows that show a topic's last value after the topic stopped,
    or its first before it started: in the table they look like any match."""

    def __init__(self, view: "TopicView", tolerance_ns: int | None):
        info = getattr(view, "_topic_info", None)
        self.topic = view.name
        # Within a limit someone asked for, it is a match. A latched topic's value does hold.
        self.counts = (tolerance_ns is None or tolerance_ns >= _FOREVER_NS) and not (
            info and is_latched(info.name, info.channel_metadata))
        self.messages, self.first, self.last = 0, 0, 0
        # Rows, and the most time between one of them and the value.
        self.after, self.old_ns = 0, 0
        self.before, self.early_ns = 0, 0
        self.has_value = False

    def watch(self, samples: Iterator[tuple[int, dict]]) -> Iterator[tuple[int, dict]]:
        """``samples``, noting how many there are and when."""
        for sample in samples:
            if not self.messages:
                self.first = sample[0]
            self.messages += 1
            self.last = sample[0]
            yield sample

    def shown(self, ns: int, row: dict, n: int = 1) -> None:
        """``n`` more rows show ``row``, the furthest ``ns`` after it (before it if negative)."""
        if ns > 0:
            self.after, self.old_ns = self.after + n, max(self.old_ns, ns)
        else:
            self.before, self.early_ns = self.before + n, max(self.early_ns, -ns)
        if not self.has_value:
            self.has_value = any(v is not None and v == v for k, v in row.items() if k != "timestamp_ns")

    def warn(self) -> None:
        # While the topic runs, too, a row's value is up to one interval old.
        usual = max(2 * (self.last - self.first) / max(self.messages - 1, 1), ms_to_ns(DEFAULT_TOLERANCE_MS))
        for rows, ns, where, how in ((self.after, self.old_ns, "after the last", "old"),
                                     (self.before, self.early_ns, "before the first", "early")):
            if self.has_value and ns > usual:
                log.warning(
                    "%s %s message of %s and %s its value, up to %s s %s. Set %s to leave %s empty.",
                    f"{rows:,} row is" if rows == 1 else f"{rows:,} rows are", where, self.topic,
                    "shows" if rows == 1 else "show", sec_text(ns / 1e9), how, called("tolerance_ms"),
                    "it" if rows == 1 else "them",
                )


# ---------------------------------------------------------------------------
# Eager engine — v0.3.x behavior, kept for backward compat
# ---------------------------------------------------------------------------


def _iter_eager(
    topic_views: dict[str, "TopicView"],
    names: dict[str, str],
    *,
    method: str,
    tolerance_ns: int | None,
    anchor: str | None,
    boundary: str,
    chunk_size: int,
    on_anchor: Callable[[str], None] | None,
) -> Iterator[pl.DataFrame]:
    """Eager sync: materializes every topic.

    Memory: O(N) per input topic, plus one output chunk. Matching is
    planned once per topic (a source row, or two to interpolate between,
    and a match flag per anchor row), then each chunk is cut from the
    plans. Use ``engine="streaming"`` for large bags.
    """
    # Eager engine MUST materialize. The LargeTopicError guard would refuse
    # big topics under the contract; pass force=True so the user explicitly
    # chose this engine.
    dfs = {name: view.to_polars(force=True) for name, view in topic_views.items()}
    rows = {name: df.height for name, df in dfs.items()}
    columns: dict[str, bool] = {}
    for name, n in rows.items():
        schema = _columns_elsewhere(topic_views[name]) if n == 0 else None
        columns[name] = n > 0 or schema is not None
        if n == 0:
            dfs[name] = pl.DataFrame(schema=schema or {"timestamp_ns": pl.Int64})
    if not _warn_too_few(method, anchor, rows, columns):
        return
    if anchor is None:
        anchor = max(rows, key=lambda k: rows[k])
    if on_anchor:
        on_anchor(anchor)
    _warn_no_fields(topic_views, {name: dfs[name].columns for name, n in rows.items() if n}, anchor)

    for name, df in dfs.items():
        if name != anchor:
            _warn_rounded(name, df, set())
        dfs[name] = df.rename({c: f"{names[name]}__{c}" for c in df.columns if c != "timestamp_ns"})
    anchor_df = dfs[anchor]
    anchor_timestamps = anchor_df["timestamp_ns"].to_numpy()
    others = {name: df for name, df in dfs.items() if name != anchor}
    if method == "interpolate":
        plans: list[_GatherPlan] = [
            _InterpolatePlan(df, anchor_timestamps, tolerance_ns, hold_edges=boundary == "hold")
            for df in others.values()
        ]
    else:
        plans = [_GatherPlan(df, anchor_timestamps, method, tolerance_ns) for df in others.values()]

    keep = None
    if method == "interpolate" and boundary in ("drop", "error") and plans:
        outside = np.array([plan.outside for plan in plans])
        if boundary == "drop":
            keep = ~outside.any(axis=0)
            _warn_all_dropped(bool(keep.any()))
        elif outside.any():
            row = int(outside.any(axis=0).argmax())
            topic = list(others)[int(outside[:, row].argmax())]
            ts = int(anchor_timestamps[row])
            if not rows[topic]:
                position = "no_data"
            else:
                position = "before_first" if ts < others[topic]["timestamp_ns"].min() else "after_last"
            raise SyncBoundaryError(topic_name=topic, anchor_ts=ts, position=position)
    for name, plan in zip(others, plans):
        plan.warn_held(_Held(topic_views[name], tolerance_ns), others[name], anchor_timestamps)

    for start in range(0, anchor_df.height, chunk_size):
        out = anchor_df.slice(start, chunk_size)
        for plan in plans:
            out = plan.apply(out, start)
        if keep is not None:
            out = out.filter(pl.Series(keep[start:start + chunk_size]))
        if out.height:
            yield out


def _warn_all_dropped(any_kept: bool) -> None:
    if not any_kept:
        log.warning(
            "boundary='drop' left out every row: on none of them does each topic have a "
            "sample on both sides. The synced table is empty.",
        )


class _GatherPlan:
    """Eager ``nearest`` / ``sample_and_hold`` for one non-anchor topic.

    Precomputes, for every anchor row, which source row it takes and
    whether that is a match; ``apply`` gathers one chunk's worth:

    - numeric (NumPy kind ``f``/``i``/``u``): Float64, NaN where
      unmatched or null.
    - anything else: the source dtype, null where unmatched.
    """

    def __init__(
        self,
        df: pl.DataFrame,
        anchor_timestamps: np.ndarray,
        method: str,
        tolerance_ns: int | None,
    ):
        times = df["timestamp_ns"].to_numpy()
        # Eager mode handles out-of-order silently. Stable: of samples at one
        # time, the last recorded stays last.
        order = np.argsort(times, kind="stable")
        if len(times):
            self.rows, self.valid = self._match(
                times[order], order, anchor_timestamps, method, tolerance_ns,
            )
        else:
            df = df.clear(1)  # one row of nulls to gather from
            self.rows = np.zeros(len(anchor_timestamps), dtype=np.int64)
            self.valid = np.zeros(len(anchor_timestamps), dtype=bool)
        self.columns = [
            (col, df[col], self._is_numeric(df[col])) for col in df.columns if col != "timestamp_ns"
        ]

    def _match(
        self, times: np.ndarray, order: np.ndarray, anchor: np.ndarray,
        method: str, tolerance_ns: int | None,
    ) -> tuple[np.ndarray, np.ndarray]:
        """For every anchor time, the source row it takes and whether that is
        a match. ``times`` is sorted; ``order`` gives each one's source row."""
        last = len(times) - 1
        if method == "nearest":
            idx = np.clip(np.searchsorted(times, anchor), 0, last)
            # Equal distances resolve to the later sample (idx, the
            # searchsorted upper bound). The streaming engine mirrors this.
            d_at = np.abs(times[idx] - anchor)
            d_before = np.abs(times[np.maximum(idx - 1, 0)] - anchor)
            best = np.where((idx == 0) | (d_at <= d_before), idx, idx - 1)
            best = np.searchsorted(times, times[best], side="right") - 1  # the last at that time
            return order[best], np.abs(times[best] - anchor) <= tolerance_ns
        held = np.searchsorted(times, anchor, side="right") - 1
        best = np.clip(held, 0, last)
        valid = held >= 0
        if tolerance_ns is not None:
            valid &= anchor - times[best] <= tolerance_ns
        return order[best], valid

    def warn_held(self, held: _Held, df: pl.DataFrame, anchor: np.ndarray) -> None:
        """Name the rows outside the topic's time that show a value of it."""
        if not (held.counts and df.height):
            return
        times = df["timestamp_ns"].to_numpy()
        held.messages, held.first, held.last = df.height, int(times.min()), int(times.max())
        for outside in (self.valid & (anchor > held.last), self.valid & (anchor < held.first)):
            if n := int(outside.sum()):
                row = int(self.rows[outside.argmax()])  # the same one for each of them
                ns = anchor[outside] - times[row]
                held.shown(int(ns[np.abs(ns).argmax()]), df.row(row, named=True), n)
        held.warn()

    @staticmethod
    def _is_numeric(series: pl.Series) -> bool:
        # The whole column's NumPy kind decides, as it did when the column
        # was matched in one piece (Int64 with nulls is "f"). Unsigned ints
        # count as numeric too, so that no integer column comes out nullable
        # (the streaming engine applies the same rule from the dtype alone).
        return series.to_numpy().dtype.kind in ("f", "i", "u")

    def apply(self, out: pl.DataFrame, start: int) -> pl.DataFrame:
        stop = start + out.height
        rows = self.rows[start:stop]
        valid = self.valid[start:stop]
        for col, series, numeric in self.columns:
            if numeric:
                matched = self._numbers(series, start, stop)
                matched[~valid] = float("nan")
                out = out.with_columns(pl.Series(col, matched))
            else:
                # Not Series.set: older polars has none for lists.
                out = out.with_columns(pl.when(pl.Series(valid)).then(series.gather(rows)).alias(col))
        return out

    def _numbers(self, series: pl.Series, start: int, stop: int) -> np.ndarray:
        """The rows' values as a new Float64 array."""
        return series.gather(self.rows[start:stop]).to_numpy().astype(float)


class _InterpolatePlan(_GatherPlan):
    """Eager ``interpolate`` for one non-anchor topic.

    A row at a sample's exact time takes that sample. One between two
    samples gets, for each int, float or bool column, the value on the line
    between them, unless they are further apart than the tolerance; other
    columns take the earlier sample's. ``outside`` marks the rows before
    the first sample or after the last, which have no value unless
    ``hold_edges``.
    """

    def __init__(
        self,
        df: pl.DataFrame,
        anchor_timestamps: np.ndarray,
        tolerance_ns: int | None,
        *,
        hold_edges: bool,
    ):
        n = len(anchor_timestamps)
        self.hold_edges = hold_edges
        self.outside = np.ones(n, dtype=bool)
        self.next_rows = np.zeros(n, dtype=np.int64)
        self.alpha = np.zeros(n)
        super().__init__(df, anchor_timestamps, "interpolate", tolerance_ns)

    def _match(
        self, times: np.ndarray, order: np.ndarray, anchor: np.ndarray,
        method: str, tolerance_ns: int | None,
    ) -> tuple[np.ndarray, np.ndarray]:
        last = len(times) - 1
        before = np.searchsorted(times, anchor, side="right") - 1
        row = np.clip(before, 0, last)
        at_sample = times[row] == anchor
        between = (before >= 0) & (before < last) & ~at_sample
        self.outside = ~(between | at_sample)
        following = np.where(between, row + 1, row)
        gap = times[following] - times[row]
        self.next_rows = order[following]
        self.alpha = np.divide(anchor - times[row], gap, out=np.zeros(len(anchor)), where=between)
        valid = ~self.outside
        # How far apart the samples used are, or a held edge is from the row.
        reach = gap
        if self.hold_edges:
            valid = np.ones(len(anchor), dtype=bool)
            reach = np.where(self.outside, np.abs(anchor - times[row]), gap)
        if tolerance_ns is not None:
            valid = valid & (reach <= tolerance_ns)
        return order[row], valid

    @staticmethod
    def _is_numeric(series: pl.Series) -> bool:
        return series.dtype == pl.Boolean or (
            not isinstance(series.dtype, pl.Array) and _GatherPlan._is_numeric(series)
        )

    def _numbers(self, series: pl.Series, start: int, stop: int) -> np.ndarray:
        def values(rows: np.ndarray) -> np.ndarray:
            return series.gather(rows[start:stop]).cast(pl.Float64).to_numpy()

        v0, v1 = values(self.rows), values(self.next_rows)
        with np.errstate(invalid="ignore", over="ignore"):
            line = v0 + (v1 - v0) * self.alpha[start:stop]
        # The same value on both sides is that value (inf - inf is NaN), and so
        # is a row at a sample, where both sides are that sample.
        return np.where(v0 == v1, v0, line)


# ---------------------------------------------------------------------------
# Streaming engine
# ---------------------------------------------------------------------------


def _streaming_chunks(
    topic_views: dict[str, "TopicView"],
    names: dict[str, str],
    *,
    anchor: str,
    method: str,
    tolerance_ns: int | None,
    out_of_order: str,
    boundary: str,
    max_buffer_messages: int,
    max_lateness_ns: int,
    chunk_size: int,
    late_columns: str,
    on_anchor: Callable[[str], None] | None,
) -> Iterator[pl.DataFrame]:
    """Streaming sync: a chunk and two samples of each topic in memory."""
    rows_read = dict.fromkeys(topic_views, 0)
    rounded: dict[str, set[str]] = {name: set() for name in topic_views}

    def read(name: str) -> Iterator[pl.DataFrame]:
        for chunk in topic_views[name].iter_chunks(max(chunk_size, _MIN_READ_CHUNK)):
            rows_read[name] += chunk.height
            if name != anchor:
                _warn_rounded(name, chunk, rounded[name])
            yield chunk

    # Read ahead on each topic so the output schema is fixed before the
    # first row is matched.
    sources = {
        name: _read_ahead(
            functools.partial(read, name),
            name, SCHEMA_ROWS, READ_AHEAD_BYTES // len(topic_views),
        )
        for name in topic_views
    }
    for name, (schema, chunks) in sources.items():
        if schema is None:
            sources[name] = (_columns_elsewhere(topic_views[name]), chunks)
    # Read ahead past the first row, so a count of 0 or 1 is the whole topic's.
    if not _warn_too_few(
        method, anchor, rows_read, {name: schema is not None for name, (schema, _) in sources.items()},
    ):
        return
    if on_anchor:
        on_anchor(anchor)
    _warn_no_fields(topic_views, {name: sources[name][0] or () for name, n in rows_read.items() if n}, anchor)
    schema, as_float = _streaming_schema(
        anchor, {name: s for name, (s, _) in sources.items()}, names, method,
    )

    def rows_of(name: str) -> Iterator[tuple[int, dict]]:
        topic_schema, chunks = sources[name]
        prefix = names[name]
        if topic_schema is not None:
            added: set[str] = set()

            def add_column(col: str, dtype: pl.DataType) -> pl.DataType | None:
                out_col = f"{prefix}__{col}"
                if out_col in schema and col not in topic_schema and out_col not in added:
                    return None  # /p's field q__x and /p/_q's x are both p__q__x
                added.add(out_col)
                schema[out_col] = _output_dtype(dtype, name == anchor, method)
                return schema[out_col]

            chunks = _check_chunk_schemas(
                chunks, name, topic_schema,
                float_out={
                    col for col in topic_schema
                    if schema.get(f"{prefix}__{col}") == pl.Float64
                },
                add_column=add_column if late_columns == "add" else None,
            )
        return _rows_from_chunks(
            chunks, name,
            prefix=prefix,
            out_of_order=out_of_order,
            max_lateness_ns=max_lateness_ns,
            max_buffer_messages=max_buffer_messages,
        )

    # Build per-non-anchor-topic row iterators that yield
    # (timestamp_ns, row_dict) tuples — flattening across chunks so the
    # strategy code can pull row-by-row. The anchor streams the same way;
    # each output row is merged onto one anchor row.
    held = {name: h for name, view in topic_views.items()
            if name != anchor and (h := _Held(view, tolerance_ns)).counts}
    non_anchor_iters = {
        name: held[name].watch(rows_of(name)) if name in held else rows_of(name)
        for name in topic_views if name != anchor
    }
    anchor_iter = rows_of(anchor)

    if method == "nearest":
        rows = _streaming_nearest(anchor_iter, non_anchor_iters, held, tolerance_ns=tolerance_ns)
    elif method == "sample_and_hold":
        rows = _streaming_sample_and_hold(
            anchor_iter, non_anchor_iters, held, tolerance_ns=tolerance_ns,
        )
    else:
        rows = _streaming_interpolate(
            anchor_iter, non_anchor_iters, held,
            tolerance_ns=tolerance_ns,
            boundary=boundary,
        )
    any_rows = False
    for chunk in _row_chunks(rows, schema, as_float, chunk_size):
        any_rows = True
        yield chunk
    if boundary == "drop":
        _warn_all_dropped(any_rows)
    for topic in held.values():
        topic.warn()


def _read_ahead(
    read: Callable[[], Iterator[pl.DataFrame]], topic_name: str, rows: int, max_bytes: int,
) -> tuple[pl.Schema | None, Iterator[pl.DataFrame]]:
    """Read a topic's first ``rows`` rows (whole chunks) and return the
    schema that holds all of them, plus an iterator over every chunk of
    the topic, those rows cast to that schema. ``(None, empty)`` for an
    empty topic. ``read()`` starts the topic's chunks from the beginning.

    The schema is the one a single DataFrame of those rows would have:
    every column any of them has, ints and floats as Float64, an all-null
    start typed by the values after it.

    The chunks read are kept, and released one by one as they are used,
    up to ``max_bytes``. Past that only their schema is, and the topic is
    read again from the start: memory stays with the chunk size, and a
    sparse topic, which spans the whole bag but is small, is read once.
    """
    held: deque[pl.DataFrame] | None = deque()
    held_bytes = ahead = seen = 0
    schema: pl.Schema | None = None
    chunks = read()
    for chunk in chunks:
        if chunk.height == 0:
            continue
        schema = chunk.schema if schema is None else _merge_schemas(
            schema, chunk.schema, topic_name,
        )
        ahead += 1
        seen += chunk.height
        if held is not None:
            held.append(chunk)
            held_bytes += chunk.estimated_size()
            if held_bytes > max_bytes:
                held = None
        if seen >= rows:
            break

    def fit(chunk: pl.DataFrame) -> pl.DataFrame:
        return chunk.cast({
            col: schema[col] for col, dtype in chunk.schema.items()
            if dtype != schema[col]
        })

    def replay() -> Iterator[pl.DataFrame]:
        while held:
            yield fit(held.popleft())
        yield from chunks

    def reread() -> Iterator[pl.DataFrame]:
        filled = (c for c in read() if c.height)
        for chunk in itertools.islice(filled, ahead):
            yield fit(chunk)
        yield from filled

    return schema, reread() if held is None else replay()


def _merge_schemas(a: pl.Schema, b: pl.Schema, topic_name: str) -> pl.Schema:
    """The columns of both, each with the dtype that holds both sides."""
    if a == b:
        return a
    try:
        return concat_chunks([pl.DataFrame(schema=a), pl.DataFrame(schema=b)]).schema
    except pl.exceptions.SchemaError:
        # No common dtype (a list, then a number): name the column.
        for col, dtype in b.items():
            try:
                pl.concat([pl.DataFrame(schema={col: a.get(col, dtype)}),
                           pl.DataFrame(schema={col: dtype})], how="vertical_relaxed")
            except pl.exceptions.SchemaError:
                raise SyncSchemaDriftError(
                    topic_name=topic_name, column=col, expected=str(a[col]), got=str(dtype),
                ) from None
        raise


def _streaming_schema(
    anchor: str,
    topic_schemas: dict[str, pl.Schema | None],
    names: dict[str, str],
    method: str,
) -> tuple[dict[str, pl.DataType], list[str]]:
    """Output schema in row-merge order: anchor, then the other topics.

    Returns the schema and the non-anchor columns widened to Float64.
    Those follow the eager engine's rule: every non-anchor integer or
    float column is Float64, with NaN (never null) where a row has no
    match or the source value is null. Under ``interpolate`` Boolean
    columns are widened too (interpolation yields fractions; boundary
    ``sample_and_hold`` values are cast to match). Anchor columns keep their dtype.
    """
    out: dict[str, pl.DataType] = {}
    as_float: list[str] = []
    order = [anchor] + [name for name in topic_schemas if name != anchor]
    for name in order:
        topic_schema = topic_schemas[name]
        if topic_schema is None:
            continue
        prefix = names[name]
        for col, dtype in topic_schema.items():
            if col == "timestamp_ns":
                if name == anchor:
                    out[col] = dtype
                continue
            out_col = f"{prefix}__{col}"
            out[out_col] = _output_dtype(dtype, name == anchor, method)
            if name != anchor and out[out_col] == pl.Float64:
                as_float.append(out_col)
    return out, as_float


def _output_dtype(dtype: pl.DataType, is_anchor: bool, method: str) -> pl.DataType:
    """A topic column's dtype in the output (see :func:`_streaming_schema`)."""
    if not is_anchor and (
        dtype.is_integer() or dtype.is_float()
        or (method == "interpolate" and dtype == pl.Boolean)
    ):
        return pl.Float64()
    return dtype


def _check_chunk_schemas(
    chunks: Iterator[pl.DataFrame],
    topic_name: str,
    first: pl.Schema,
    *,
    float_out: set[str],
    add_column: Callable[[str, pl.DataType], pl.DataType] | None = None,
) -> Iterator[pl.DataFrame]:
    """Pass a topic's chunks through, checking each against ``first``,
    the schema of the rows read ahead.

    The output dtype of every column was fixed from those rows, so
    a later chunk must fit it: the same dtype, or all-null (Null), or,
    for a column whose output is Float64 (``float_out``: every
    non-anchor numeric column, and anchor columns that started as
    Float64), any integer or float dtype. Anything else would fail
    inside polars or be truncated, so it raises
    :class:`SyncSchemaDriftError`.

    A column ``first`` doesn't have is passed to ``add_column(col,
    dtype)`` once it has a value, which adds it to the output and returns
    its output dtype. If numbers of the other kind follow, it is added
    again as Float64. Without ``add_column``, or when that returns None
    (another topic has a column of that name), it is left out, with a
    warning that names it.
    """
    known = dict(first)
    float_out = set(float_out)
    late: set[str] = set()
    left_out: set[str] = set()
    for chunk in chunks:
        dropped = []
        for col, dtype in chunk.schema.items():
            if dtype == pl.Null:
                continue
            expected = known.get(col)
            if expected is None:
                out = None
                if add_column is not None and col not in left_out:
                    out = add_column(col, dtype)
                if out is None:
                    dropped.append(col)
                    continue
                known[col] = dtype
                late.add(col)
                if out == pl.Float64:
                    float_out.add(col)
                continue
            if dtype == expected or (dtype, expected) == (pl.Int64, pl.UInt64):
                continue
            if dtype.is_integer() or dtype.is_float():
                if col in float_out:
                    continue
                if (dtype, expected) == (pl.UInt64, pl.Int64) and add_column is not None:
                    add_column(col, dtype)  # a uint64 field's first value of 2**63 or more
                    known[col] = dtype
                    continue
                if col in late and (expected.is_integer() or expected.is_float()):
                    add_column(col, pl.Float64())
                    float_out.add(col)
                    continue
            raise SyncSchemaDriftError(
                topic_name=topic_name,
                column=col,
                expected=str(expected),
                got=str(dtype),
            )
        new = [col for col in dropped if col not in left_out]
        if new:
            left_out.update(new)
            log.warning(
                "Topic %s gained columns %s after its first %s messages; "
                "the synced output's columns are fixed from those, so "
                "these are left out.",
                topic_name, new, f"{SCHEMA_ROWS:,}",
            )
        yield chunk.drop(dropped) if dropped else chunk


def _row_chunks(
    rows: Iterator[dict],
    schema: dict[str, pl.DataType],
    as_float: list[str],
    chunk_size: int,
) -> Iterator[pl.DataFrame]:
    """Group merged row dicts into DataFrames of ``chunk_size`` rows.

    Missing keys (no match within tolerance) become nulls, then NaN in
    the ``as_float`` columns. ``schema`` can gain columns while ``rows``
    is read (``late_columns="add"``); each frame uses it as it is then.
    """
    nan = [pl.col(c).fill_null(float("nan")) for c in as_float]
    batch: list[dict] = []
    for row in rows:
        batch.append(row)
        if len(batch) >= chunk_size:
            df = pl.from_dicts(batch, schema=schema).with_columns(nan)
            batch = []
            yield df
    if batch:
        yield pl.from_dicts(batch, schema=schema).with_columns(nan)


def _row_iter(
    view,
    topic_name: str,
    *,
    out_of_order: str,
    max_lateness_ns: int,
) -> Iterator[tuple[int, dict]]:
    """Stream rows from a topic view; see :func:`_rows_from_chunks`."""
    yield from _rows_from_chunks(
        view.iter_chunks(), topic_name,
        out_of_order=out_of_order,
        max_lateness_ns=max_lateness_ns,
    )


def _rows_from_chunks(
    chunks: Iterable[pl.DataFrame],
    topic_name: str,
    *,
    prefix: str | None = None,
    out_of_order: str,
    max_lateness_ns: int,
    max_buffer_messages: int | None = None,
) -> Iterator[tuple[int, dict]]:
    """Stream rows from a topic's chunks, applying the out-of-order policy.

    Yields (timestamp_ns, row_dict) tuples. The row_dict has columns
    prefixed with ``<prefix>__`` (default: the topic's :func:`safe_name`)
    so multiple topics can share an output frame. Row dicts are built
    lazily, not a chunk's worth at a time.

    Out-of-order policy:
      - "error": raise SyncOutOfOrderError on the first regression.
      - "warn_drop": log + drop regressing samples.
      - "reorder": bounded watermark reorder buffer, of up to
        ``max_buffer_messages`` samples.
    """
    safe_prefix = prefix if prefix is not None else safe_name(topic_name)
    last_ts: int | None = None

    if out_of_order == "reorder":
        # Watermark-style reorder buffer. Keep messages in a min-heap
        # by timestamp; emit anything older than (max_seen - lateness).
        import heapq
        # The counter keeps samples at one time in their order, and the heap
        # from comparing two rows.
        heap: list[tuple[int, int, dict]] = []
        arrival = itertools.count()
        max_seen: int | None = None

        for chunk in chunks:
            if chunk.height == 0:
                continue
            ts_arr = chunk["timestamp_ns"].to_numpy()
            for ts, row in zip(ts_arr, chunk.iter_rows(named=True)):
                ts = int(ts)
                if max_seen is None or ts > max_seen:
                    max_seen = ts
                # Late arrival check: drop if it's already past the watermark.
                if max_seen is not None and ts < max_seen - max_lateness_ns:
                    log.warning(
                        "Dropping late arrival on %s: ts=%d, watermark=%d",
                        topic_name, ts, max_seen - max_lateness_ns,
                    )
                    continue
                renamed = {
                    f"{safe_prefix}__{k}" if k != "timestamp_ns" else "timestamp_ns": v
                    for k, v in row.items()
                }
                heapq.heappush(heap, (ts, next(arrival), renamed))
                # Emit anything safe to release.
                while heap and heap[0][0] <= max_seen - max_lateness_ns:
                    out_ts, _, out_row = heapq.heappop(heap)
                    yield out_ts, out_row
                if max_buffer_messages is not None and len(heap) > max_buffer_messages:
                    raise SyncBufferExceededError(
                        topic_name=topic_name,
                        buffer_size=len(heap),
                        max_buffer_messages=max_buffer_messages,
                    )
        # Drain remaining heap at end of stream.
        while heap:
            out_ts, _, out_row = heapq.heappop(heap)
            yield out_ts, out_row
        return

    # Non-reorder policies: "error" or "warn_drop".
    for chunk in chunks:
        if chunk.height == 0:
            continue
        ts_arr = chunk["timestamp_ns"].to_numpy()
        for ts, row in zip(ts_arr, chunk.iter_rows(named=True)):
            ts = int(ts)
            if last_ts is not None and ts < last_ts:
                if out_of_order == "error":
                    raise SyncOutOfOrderError(
                        topic_name=topic_name,
                        prev_ts=last_ts,
                        regressing_ts=ts,
                    )
                # "warn_drop"
                log.warning(
                    "Dropping out-of-order sample on %s: ts=%d after %d",
                    topic_name, ts, last_ts,
                )
                continue
            last_ts = ts
            renamed = {
                f"{safe_prefix}__{k}" if k != "timestamp_ns" else "timestamp_ns": v
                for k, v in row.items()
            }
            yield ts, renamed


def _last_at_each_time(samples: Iterator[tuple[int, dict]]) -> Iterator[tuple[int, dict]]:
    """``samples``, which are in time order, with only the last of those at one time."""
    held = None
    for sample in samples:
        if held is not None and sample[0] != held[0]:
            yield held
        held = sample
    if held is not None:
        yield held


def _streaming_nearest(
    anchor_iter: Iterator[tuple[int, dict]],
    non_anchor_iters: dict[str, Iterator[tuple[int, dict]]],
    held: dict[str, _Held],
    *,
    tolerance_ns: int,
) -> Iterator[dict]:
    """The sample of each topic closest in time to each anchor row, if it is
    within ``tolerance_ns``. Only the last one before the row and the first
    one at or after it can be that, so it holds two samples per topic, also
    without a limit."""
    samples = {name: _last_at_each_time(it) for name, it in non_anchor_iters.items()}
    before: dict[str, tuple[int, dict] | None] = dict.fromkeys(samples)
    after = {name: next(it, None) for name, it in samples.items()}

    for anchor_ts, anchor_row in anchor_iter:
        merged = dict(anchor_row)
        for name, it in samples.items():
            while (ahead := after[name]) is not None and ahead[0] < anchor_ts:
                before[name], after[name] = ahead, next(it, None)
            # Of two equally close the later one, which `min` meets first:
            # eager's `idx if d_at <= d_before else idx - 1`.
            near = min((s for s in (after[name], before[name]) if s is not None),
                       key=lambda s: abs(s[0] - anchor_ts), default=None)
            if near is not None and abs(near[0] - anchor_ts) <= tolerance_ns:
                if name in held and near[0] != anchor_ts and (after[name] is None or before[name] is None):
                    held[name].shown(anchor_ts - near[0], near[1])
                # Not its timestamp_ns, which is the anchor's.
                merged.update((k, v) for k, v in near[1].items() if k != "timestamp_ns")
        yield merged


def _streaming_sample_and_hold(
    anchor_iter: Iterator[tuple[int, dict]],
    non_anchor_iters: dict[str, Iterator[tuple[int, dict]]],
    held: dict[str, _Held],
    *,
    tolerance_ns: int | None,
) -> Iterator[dict]:
    """Use the most recent non-anchor sample at or before each anchor ts,
    if it is no older than ``tolerance_ns``. Holds two samples per topic."""
    # Per-topic state: most recent sample (ts, row) at or before current
    # anchor, plus a peeked sample that's after.
    latest: dict[str, tuple[int, dict] | None] = {
        name: None for name in non_anchor_iters
    }
    peeked: dict[str, tuple[int, dict] | None] = {
        name: None for name in non_anchor_iters
    }
    exhausted: dict[str, bool] = {name: False for name in non_anchor_iters}

    for anchor_ts, anchor_row in anchor_iter:
        merged = dict(anchor_row)

        for name, it in non_anchor_iters.items():
            # If we have a peeked sample that's now <= anchor_ts, it
            # becomes the latest sample.
            if peeked[name] is not None and peeked[name][0] <= anchor_ts:
                latest[name] = peeked[name]
                peeked[name] = None

            # Pull forward until the next sample is > anchor_ts.
            while peeked[name] is None and not exhausted[name]:
                try:
                    ts, row = next(it)
                except StopIteration:
                    exhausted[name] = True
                    break
                if ts <= anchor_ts:
                    latest[name] = (ts, row)
                else:
                    peeked[name] = (ts, row)
                    break

            sample = latest[name]
            if sample is not None and (
                tolerance_ns is None or anchor_ts - sample[0] <= tolerance_ns
            ):
                if name in held and peeked[name] is None and sample[0] != anchor_ts:
                    held[name].shown(anchor_ts - sample[0], sample[1])
                for k, v in sample[1].items():
                    if k != "timestamp_ns":
                        merged[k] = v

        yield merged


def _streaming_interpolate(
    anchor_iter: Iterator[tuple[int, dict]],
    non_anchor_iters: dict[str, Iterator[tuple[int, dict]]],
    held: dict[str, _Held],
    *,
    tolerance_ns: int | None,
    boundary: str,
) -> Iterator[dict]:
    """Linear interpolation per anchor timestamp. Holds two samples per topic.

    A row at a sample's exact time takes that sample. Otherwise it needs a
    `prev` sample before it and a `next` one after, no further apart than
    ``tolerance_ns``; the boundary policy decides what happens when one is
    missing. The arithmetic is the eager engine's, so the two agree to the
    last bit.
    """
    prev: dict[str, tuple[int, dict] | None] = {
        name: None for name in non_anchor_iters
    }
    next_: dict[str, tuple[int, dict] | None] = {
        name: None for name in non_anchor_iters
    }
    exhausted: dict[str, bool] = {name: False for name in non_anchor_iters}

    for anchor_ts, anchor_row in anchor_iter:
        merged = dict(anchor_row)
        drop_row = False

        for name, it in non_anchor_iters.items():
            # Advance prev to the last sample at or before the anchor and
            # next_ to the first one after it.
            while True:
                if next_[name] is None and not exhausted[name]:
                    next_[name] = next(it, None)
                    exhausted[name] = next_[name] is None
                if next_[name] is None or next_[name][0] > anchor_ts:
                    break
                prev[name] = next_[name]
                next_[name] = None

            p = prev[name]
            n = next_[name]
            values: dict = {}  # a missing column comes out as NaN or null
            if p is not None and p[0] == anchor_ts:
                values = p[1]
            elif p is not None and n is not None:
                if tolerance_ns is None or n[0] - p[0] <= tolerance_ns:
                    values = _between(p[1], n[1], (anchor_ts - p[0]) / (n[0] - p[0]))
            elif boundary == "error":
                raise SyncBoundaryError(
                    topic_name=name,
                    anchor_ts=anchor_ts,
                    position="after_last" if p is not None else "before_first" if n is not None else "no_data",
                )
            elif boundary == "drop":
                drop_row = True
                break
            elif boundary == "hold":
                edge = p if p is not None else n
                if edge is not None and (
                    tolerance_ns is None or abs(anchor_ts - edge[0]) <= tolerance_ns
                ):
                    values = edge[1]
                    if name in held:
                        held[name].shown(anchor_ts - edge[0], values)
            for k, v in values.items():
                if k != "timestamp_ns":
                    merged[k] = v

        if not drop_row:
            yield merged


def _between(row: dict, following: dict, alpha: float) -> dict:
    """``row``'s values, its numbers moved ``alpha`` of the way to
    ``following``'s. A number with none on the other side gives None.
    Ints become floats first, as in the eager engine: over 2**53 the
    difference would round differently after."""
    out = {}
    for k, v0 in row.items():
        if isinstance(v0, (int, float)) and k != "timestamp_ns":
            v1 = following.get(k)
            if not isinstance(v1, (int, float)):
                v0 = None
            else:
                v0, v1 = float(v0), float(v1)
                if v0 != v1:
                    v0 = v0 + (v1 - v0) * alpha
        out[k] = v0
    return out
