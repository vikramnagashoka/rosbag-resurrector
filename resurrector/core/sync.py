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
none; a warning names it either way. Another names a topic that has no column
to give (``std_msgs/Empty``, a list that is empty in every message), and why.
Anchor columns keep their dtype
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
whose value does hold. Another names a topic that no row has a value of, or
under 1% of them, and why: how far its messages are from the rows, that they are
few or have no value, or that the rows ``downsample_hz`` keeps aren't those with one.

Joined bags (``concatenate_bags``) match by time across the bags, in whatever
order they were joined, and the rows come in the order the bags are read. When
the bags are of different recordings, a warning counts the rows of one that
have a value of another, and a topic that stops is looked for in each recording.
A bag goes on with the recording of another when the two have a topic of the
sync in common and it starts when the other ends.

Every method is tested to give the same frame on both engines
(``tests/test_sync_streaming.py``) apart from the differences below.

Where the streaming engine differs from eager:

- Columns and dtypes come from each topic's first ``SCHEMA_ROWS``
  messages (50,000, whatever the chunk size), where eager unifies them
  across the whole topic. A column that first appears later than that
  comes after the other columns, and one whose later values don't fit
  its dtype (ints then floats in an anchor column; no value, then one)
  gets the dtype that holds both. ``iter_synchronize``, whose chunks all
  have the same columns, leaves the first out, with a warning, and raises
  :class:`SyncSchemaDriftError` for the second, unless asked to add them
  (``late_columns="add"``, which exports use). A number after text is text,
  as in eager. Text after numbers raises it always, past those messages.
- A non-anchor column with no value in the whole topic is a Null column;
  eager makes it Float64, all NaN.
- Fixed-size Array columns keep their dtype, null where unmatched;
  eager's ``nearest`` and ``sample_and_hold`` turn numeric Arrays into
  Array(Float64), NaN-filled where unmatched.
- A column no message has until the anchor has ended, and then without a
  value (a list that grows, empty): eager has it, all empty. Streaming never
  reads that far.
- ``out_of_order``, ``max_buffer_messages`` and ``max_lateness_ms`` apply
  to streaming only, and to views of your own: a bag is read in log-time
  order, and joined bags are merged into it. Eager sorts each non-anchor
  topic and keeps anchor rows in recorded order. Streaming reads a view until
  it is past the last row, so a message that comes later than that is never
  met, also when it is from before.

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
import math
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Iterator, Mapping

import numpy as np
import polars as pl

from resurrector.core.bag_frame import _WARNED_LEFT_OUT, LARGE_TOPIC_THRESHOLD, TopicView, left_out_together
from resurrector.core.bag_text import sec_text
from resurrector.core.concatenated import BAG, ConcatenatedTopicView
from resurrector.core.exceptions import (
    AnchorNotSyncedError,
    SyncBoundaryError,
    SyncBufferExceededError,
    SyncOutOfOrderError,
    SyncSchemaDriftError,
    UndecodableTopicError,
)
from resurrector.core.part import part_logger
from resurrector.core.streaming import below_0, concat_chunks, type_of_both
from resurrector.core.topic_names import anchor_name, safe_name, safe_names, topic_list, topic_of_column
from resurrector.core.units import called, limit_as_json, ms_to_ns, number, read_limit, whole_number
from resurrector.ingest.latched import is_latched
from resurrector.ingest.parser import FailuresSaid, peeking

log = part_logger("resurrector.core.sync")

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
            timestamps go backwards. Never needed for a bag, or for joined
            ones: their messages are read in log-time order, whatever order
            they were written in. It covers views of your own that yield
            rows out of order.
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
    gaps = NanGaps(topic_views)
    chunks = start_sync(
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
        gaps=gaps,
    )
    return chunks, lambda df: df.with_columns(  # null so far, in the rows before a late field
        pl.col(c).fill_null(float("nan")) for c, dtype in df.schema.items() if dtype == pl.Float64 and c in gaps)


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
                with NaN or null where it has no value. A column
                whose later values don't fit its dtype gets a wider one from
                there on: Float64 where ints turn to floats. For writers that
                can add a column or report it.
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
    return start_sync(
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


def start_sync(
    topic_views: dict[str, "TopicView"],
    *,
    method: str = "nearest",
    tolerance_ms: float | None = None,
    anchor: str | None = None,
    engine: str = "auto",
    out_of_order: str = "error",
    boundary: str = "null",
    max_buffer_messages: int = 100_000,
    max_lateness_ms: float = 0.0,
    chunk_size: int = SYNC_CHUNK_SIZE,
    late_columns: str = "drop",
    on_anchor: Callable[[str], None] | None = None,
    gaps: "NanGaps | None" = None,
    downsample_hz: float | None = None,
    said: Iterable[str] = (),
    says_left_out: bool = False,
) -> Iterator[pl.DataFrame]:
    """Check the arguments and start an engine. Returns its chunks.
    ``gaps`` is told the anchor before the first one, as ``on_anchor`` is.

    With ``downsample_hz`` the chunks have the rows nearest to that rate, and
    what is said of the rows is said of those. ``said`` are topics that the
    caller names itself when no row has a value of them. With
    ``says_left_out`` it names the fields that no table has, too."""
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
    max_lateness_ns = min(ms_to_ns(number("max_lateness_ms", max_lateness_ms), bound="max"), _FOREVER_NS)
    anchor = anchor_name(anchor)
    if anchor is not None and topic_views and anchor not in topic_views:
        raise AnchorNotSyncedError(anchor, topic_views)
    undecodable = [
        why for view in topic_views.values() if isinstance(view, TopicView) and (why := view._undecodable())]
    if undecodable:
        its_own = [t for t in undecodable if t.topic == anchor]
        raise UndecodableTopicError(its_own or undecodable, anchor=anchor if its_own else None)
    if not topic_views:
        log.warning("No topics to sync, so the synced table is empty.")
        return iter(())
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
    bags = _joined_bags(topic_views, names)
    shown: dict[str, _Shown] = {}

    def picked(topic: str) -> None:
        if gaps is not None:
            gaps.anchor = topic
        if on_anchor:
            on_anchor(topic)

    then_say = functools.partial(
        _then_say, shown=shown, topic_views=topic_views, names=names, bags=bags, method=method, tolerance_ns=tolerance_ns,
        boundary=boundary, downsample_hz=downsample_hz, said=said, says_left_out=says_left_out)
    if engine == "eager":
        return then_say(_iter_eager(
            topic_views, names,
            method=method,
            tolerance_ns=tolerance_ns,
            anchor=anchor,
            boundary=boundary,
            chunk_size=chunk_size,
            on_anchor=picked,
            shown=shown,
            bags=bags,
        ))
    # The most messages in the time range, a proxy for the highest frequency.
    anchor = anchor or max(topic_views, key=lambda t: topic_views[t].message_count)
    return then_say(_streaming_chunks(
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
        on_anchor=picked,
        shown=shown,
        bags=bags,
    ))


@dataclass
class _Bags:
    """Joined bags of which some are of different recordings, for a warning
    where a row of one has a message of another."""

    apart: np.ndarray  # for each two bags, by number, whether they are
    recording: np.ndarray  # of each bag
    labels: list[str]
    columns: dict[str, str]  # each topic's column with the number of the bag that its message in a row is from


def _joined_bags(topic_views: dict[str, "TopicView"], names: dict[str, str]) -> _Bags | None:
    views = list(topic_views.values())
    if not all(isinstance(v, ConcatenatedTopicView) and v._parent is views[0]._parent for v in views):
        return None
    found = views[0]._parent._apart(topic_views)
    return found and _Bags(*found, views[0]._parent.labels, {t: f"{names[t]}__{BAG}" for t in topic_views})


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
    return None if ms is None else min(ms_to_ns(ms, bound="max"), _FOREVER_NS)


# ---------------------------------------------------------------------------
# Topics with too little to match
# ---------------------------------------------------------------------------


def columns_elsewhere(view: "TopicView") -> pl.Schema | None:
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


def _rounded(df: pl.DataFrame) -> set[str]:
    """The integer columns of a topic's rows that Float64 can't hold exactly:
    IDs and nanosecond times come out changed."""
    from resurrector.core.export import _beyond_float64_exact

    return {col for col, dtype in df.schema.items()
            if dtype.is_integer() and col != "timestamp_ns" and _beyond_float64_exact(df[col])}


def _warn_rounded(topic: str, view: "TopicView", columns: Iterable[str]) -> None:
    if columns := list(columns):
        exact = f"{topic} from each bag" if isinstance(view, ConcatenatedTopicView) else f"or export {topic}"
        log.warning(
            "%s has integers beyond +/-2**53 in %s, and the synced table rounds them "
            "(its columns are Float64). To keep them exact, read %s without sync.",
            topic, ", ".join(columns), exact,
        )


def _warn_no_columns(topics: dict[str, "TopicView"], anchor: str, says_left_out: bool, named: set[tuple[str, ...]]) -> None:
    """Say why the synced table has no column for ``topics``, which have
    messages: they hold nothing but their time (``std_msgs/Empty``), or only
    empty lists, or data that no table has (bytes). That the caller names when
    it ``says_left_out``, and a read of the topic did if it isn't in ``named``."""
    bare = []
    for name, view in topics.items():
        bags = getattr(view, "_views", [view])
        if not all(isinstance(bag, TopicView) for bag in bags):
            continue
        # The first messages tell, unless their lists are empty.
        fields = (left := left_out_together(bags, scan=False)).fields() or (left := left_out_together(bags, scan=True)).fields()
        if fields:
            if not says_left_out and not all(
                    any((str(bag._bag_path), name, f) in _WARNED_LEFT_OUT - named for bag in bags) for f in fields):
                log.warning(
                    "%s: the synced table has no column for it, because all that its messages hold is left out of tables: %s. "
                    "To get it, use iter_messages() in Python.", name, "; ".join(f"{f} ({what})" for f, (_, what) in fields.items()),
                )
        elif empty := left.lists():  # and nothing was left out of them
            log.warning(
                "%s: the synced table has no column for it, because up to the last row its messages hold %s: %s.",
                name, "only an empty list" if len(empty) == 1 else "only empty lists", ", ".join(empty),
            )
        elif name != anchor:  # the rows are its messages, which is all there is
            bare.append(name)
    if bare:
        one = len(bare) == 1
        log.warning(
            "%s: the messages have no fields, only a time, so the synced table has no column for %s. "
            "Make %s the anchor for a row per message, or read %s without sync.",
            ", ".join(bare), "it" if one else "them", "it" if one else "one", "it" if one else "them",
        )


def _warn_too_few(
    method: str, boundary: str, anchor: str, rows: dict[str, int], columns: dict[str, bool],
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
    if method == "interpolate" and boundary != "hold":
        for t, n in rows.items():
            if n == 1 and t != anchor:
                log.warning(
                    "%s has one message in this range, too few to interpolate: only a row "
                    "at that exact time can have a value.", t,
                )
    return True


def has_value(schema: pl.Schema, columns: Iterable[str]) -> pl.Expr:
    """Whether a row has a value in one of ``columns``, of which there is at
    least one. NaN isn't a value: it is how a synced table leaves a number out."""
    return pl.any_horizontal([
        pl.col(c).is_not_null() & pl.col(c).is_not_nan() if schema[c].is_float() else pl.col(c).is_not_null()
        for c in columns
    ])


def by_topic(columns: Iterable[str], names: dict[str, str]) -> dict[str, list[str]]:
    """The columns of a synced table by the topic they are from, for those that have any."""
    found: dict[str, list[str]] = {}
    for column in columns:
        if (topic := topic_of_column(column, names)) is not None:
            found.setdefault(topic, []).append(column)
    return found


class NanGaps:
    """The columns of a synced table of ``topics`` that have NaN, and not
    null, where a row has no value, those of Float64: every topic's but the
    anchor's."""

    def __init__(self, topics: Iterable[str], anchor: str | None = None):
        self._names, self.anchor = safe_names(topics, quiet=True), anchor

    def __contains__(self, column: str) -> bool:
        return topic_of_column(column, self._names) not in (self.anchor, None)


class RowsWithValues:
    """How many of the rows of a synced table looked at so far (``total``)
    have a value of each topic with a column (``of``). ``names`` is what
    :func:`safe_names` gave the topics."""

    def __init__(self, names: dict[str, str]):
        self._columns = functools.lru_cache(2)(lambda columns: by_topic((c for c in columns if "\0" not in c), names))
        self.total, self.of = 0, {}

    def look(self, rows: pl.DataFrame) -> None:
        self.total += rows.height
        if columns := self._columns(tuple(rows.columns)):
            counts = rows.select(has_value(rows.schema, cols).sum().alias(t) for t, cols in columns.items())
            for topic, n in counts.row(0, named=True).items():
                self.of[topic] = self.of.get(topic, 0) + n

    def few(self, topic: str) -> bool:
        """Whether some rows have a value of it, but under 1%: its columns look empty."""
        return 0 < self.of.get(topic, 0) * 100 < self.total

    def text(self, topic: str) -> str:
        n = self.of[topic]
        return f"{n:,} of {self.total:,} rows {'has' if n == 1 else 'have'} a value of {topic}"


# Hidden columns, as BAG is: what a row misses of a topic (see _Shown.note).
_FAR = "\0far"
_LATE = "\0late"  # in a message: it has a value in a column that was left out because it started late
_NONE = np.iinfo(np.int64).max  # a distance, where there is no message


class _Part:
    """A topic's messages in one recording, and the rows that show its value
    from after the last of them, or from before the first."""

    def __init__(self, messages: int = 0, first: int = _NONE, last: int = -_NONE):
        self.messages, self.first, self.last = messages, first, last
        # Rows, and the most time between one of them and the message.
        self.after, self.old_ns = 0, 0
        self.before, self.early_ns = 0, 0

    def look(self, times: pl.Series) -> None:
        """``times`` are those of some more rows with a value of it."""
        if (late := times.filter(times > self.last)).len():
            self.after, self.old_ns = self.after + late.len(), max(self.old_ns, late.max() - self.last)
        if (early := times.filter(times < self.first)).len():
            self.before, self.early_ns = self.before + early.len(), max(self.early_ns, self.first - early.min())

    @property
    def usual_ns(self) -> float:
        """While the topic runs, too, a row's value is up to one interval old."""
        return max(2 * (self.last - self.first) / max(self.messages - 1, 1), ms_to_ns(DEFAULT_TOLERANCE_MS))


class _Shown:
    """What the rows of a synced table show of a topic with messages, for what
    is said of it after the last row: nothing at all, its last value after it
    stopped (its first before it started), which looks like any match, or a
    value from another recording."""

    def __init__(self, view: "TopicView", tolerance_ns: int | None, name: str, bags: _Bags | None, is_anchor: bool = False):
        """``name`` is what the topic's columns start with."""
        self.is_anchor = is_anchor
        infos = [info for v in getattr(view, "_views", [view]) if (info := getattr(v, "_topic_info", None))]
        # Within a limit someone asked for, it is a match. A latched topic's value does hold.
        self.can_hold = not is_anchor and (tolerance_ns is None or tolerance_ns >= _FOREVER_NS) and not any(
            is_latched(info.name, info.channel_metadata) for info in infos)
        self.all = _Part()
        self.parts: dict[int, _Part] = {}  # by recording, where a row of one can have a value of another
        for first, last, i in view._spans if bags else ():
            of, n = int(bags.recording[view._numbers[i]]), view._views[i].message_count
            was = self.parts.get(of, _Part())
            self.parts[of] = _Part(was.messages + n, min(was.first, first), max(was.last, last))
        # By bag, whether one of its messages is of the same recording.
        self.has_some = (~bags.apart[:, [view._numbers[i] for *_, i in view._spans]]).any(axis=1) if bags else None
        self.far, self.bag, self.in_late = f"{name}__{_FAR}", f"{name}__{BAG}", f"{name}__{_LATE}"
        # Of the rows left at a lower rate, those without a value of it: for how many the message has none (bare), or has one
        # in a late column only, or is over the limit, and for how many of those there is one before. The least that one is over it, and whether all of
        # those are from before the first or after the last.
        self.bare = self.bare_late = self.over = self.over_later = 0
        self.alone = 0  # those in a recording without a message of it, which aren't in the counts above
        self.nearest: tuple[int, bool] | None = None
        self.apart = bags is not None and bool(bags.apart.any())  # some rows are of another recording than some messages
        self.ends = "first", "last"  # what the rows at the ends of the table's time are called
        self.late: set[str] = set()  # columns left out because they started late, which is said then
        self.of_another = 0  # rows of one recording with a value of another
        self.such_as: tuple[int, int, int] | None = None  # the first: its place in the table, its bag and the value's

    def read(self, messages: int, times: pl.Series) -> None:
        """``times`` are those of some more of its messages, of ``messages`` read so far."""
        its = self.all
        its.messages, its.first, its.last = max(its.messages, messages), min(its.first, times.min()), max(its.last, times.max())

    def note(self, row: dict, values: dict, over_ns: int | None = None) -> None:
        """Put beside a row what it misses of the topic: how far its message
        with ``values`` is, over the limit, or -1 where that has no value
        either, -2 when it has one in a late column. The rate decides after
        this which rows are left."""
        for k, v in values.items():  # for each row: a loop takes half the time of any()
            if v is not None and v == v and k != "timestamp_ns" and "\0" not in k:
                if over_ns is not None:
                    row[self.far] = over_ns
                return
        row[self.far] = -2 if values.get(self.in_late) else -1

    def look(self, rows: pl.DataFrame, columns: list[str], at: int, own: np.ndarray | None, bags: _Bags | None) -> None:
        """Take note of some more rows of the finished table, from its row
        ``at`` on. ``own`` are the numbers of their bags."""
        times = rows["timestamp_ns"]
        if self.far in rows.columns:
            far = rows[self.far].fill_null(_NONE).to_numpy()
            if bags:
                far = np.where(self.has_some[own], far, _NONE)
            self.bare += int((far < 0).sum())
            self.bare_late += int((far == -2).sum())
            far = np.where(far < 0, _NONE, far)
            if (least := int(far.min())) != _NONE:
                over = times.to_numpy()[far != _NONE]
                self.over += len(over)
                self.over_later += int((over >= self.all.first).sum())
                at_least = times.to_numpy()[far == least]
                outside = bool(((at_least < self.all.first) | (at_least > self.all.last)).all())
                self.nearest = min(self.nearest or (_NONE, True), (least, outside))
        if self.is_anchor:
            return
        if not bags:
            if self.can_hold and (times.min() < self.all.first or times.max() > self.all.last):
                self.all.look(times.filter(rows.select(has_value(rows.schema, columns).alias("v"))["v"]))
            return
        of = rows[self.bag].cast(pl.Float64).fill_null(float("nan")).to_numpy()
        valued = rows.select(has_value(rows.schema, columns).alias("v"))["v"].to_numpy()
        of = np.where(np.isnan(of) | ~valued, -1, of).astype(int)  # the bag of each row's value
        self.alone += int((~valued & ~self.has_some[own]).sum())
        mixed = (of >= 0) & bags.apart[own, of]
        if mixed.any():
            first = int(mixed.argmax())
            self.of_another += int(mixed.sum())
            self.such_as = self.such_as or (at + first, int(own[first]), int(of[first]))
        if self.can_hold:
            its_own = np.where((of < 0) | mixed, -1, bags.recording[of])
            for part in set(its_own.tolist()) - {-1}:
                self.parts[part].look(times.filter(pl.Series(its_own == part)))

    def held(self, topic: str) -> dict[str, str]:
        """What there is to say of the rows that show its value from after it
        stopped, and from before it started, and what to call those rows."""
        parts, found = self.parts.values() or [self.all], {}
        for ends, where, how in (([(p.after, p.old_ns) for p in parts if p.old_ns > p.usual_ns], "after the last", "old"),
                                 ([(p.before, p.early_ns) for p in parts if p.early_ns > p.usual_ns], "before the first", "early")):
            if ends:
                one = (rows := sum(n for n, _ in ends)) == 1
                recording = (" in its recording" if one else " in their recording") if self.parts else ""
                text = (f"{rows:,} {'row is' if one else 'rows are'} {where} message of {topic}{recording} and "
                        f"{'shows' if one else 'show'} its value, up to {sec_text(max(ns for _, ns in ends) / 1e9)} s {how}")
                found[text] = "it" if one else "them"
        return found

    def _have_none(self, method: str, rows: str) -> str:
        """That the messages at ``rows`` have no value, as far as the table can tell."""
        return _LEFT_OUT if self.bare_late * 2 > self.bare else _BARE[method].format(rows)

    def why_few(
        self, valued: int, without: int, messages: int, method: str, tolerance_ns: int | None, first: int, last: int, hz: float | None, in_table: bool,
    ) -> str:
        """Why ``valued`` rows have a value of it and the ``without`` others,
        over 99% of the table's, don't: what the most of them have in common.
        They go from ``first`` to ``last``. ``messages`` is how many it has, and ``in_table`` whether
        most of the rows with one were lost with the lower rate, ``hz``."""
        def others(n: int) -> str:
            return "the others" if n == without else f"{n:,} of the others"

        if in_table:
            return (f"most of those that have one aren't among the rows kept at {hz:g} Hz. "
                    f"Raise the rate ({called('downsample_hz')}) to get more")
        if self.is_anchor:
            return _LEFT_OUT if self.bare_late * 2 > self.bare else "the rows are its messages, and the others have none"
        ours = without - self.alone
        if self.alone > ours and valued * 100 >= valued + ours:  # in its own recordings it isn't rare
            return f"{others(self.alone)} are {_ALONE}"
        no_message = ours - self.bare - self.over  # before the row, or on both sides of it
        if self.bare >= max(self.over, no_message):
            return self._have_none(method, others(self.bare))
        within, span = min(self.all.last, last) - max(self.all.first, first), _away(last - first)
        # With a message for one row in 50 or more, and a value in under one in 100, most of them match no row.
        many = messages * 50 > ours
        if text := self._outside(first, last):
            pass
        elif method == "sample_and_hold" and no_message > self.over:
            text = f"its first message comes {_away(self.all.first - first)} after the {self.ends[0]} row"
        elif many and self.over > no_message and (self.parts or within * 2 > last - first):
            text = _FAR_ONES[method].format(_away(self.nearest[0]), others(self.over))
        else:
            text = "it has 1 message" if messages == 1 else f"it has {messages:,} messages"
            if messages > 1 and not self.parts:
                inside = first <= self.all.first and self.all.last <= last
                text += f", in {_away(self.all.last - self.all.first)} of the table's {span}" if inside else f", some of them outside the table's {span}"
        if not self.over:
            return text
        # Of one that is sent once, at the start, no limit in reason matches most rows. With many messages, one without a
        # value can be the last before each row, and the nearest to none.
        holds = method == "nearest" and self.over_later * 2 > without and not self.bare and not self.apart and not many
        held = ", or use sample_and_hold and no limit," if holds else ""
        return f"{text}, and {called('tolerance_ms')} is {_ms(tolerance_ns)} ms. Raise it{held} to match more"

    def _outside(self, first: int, last: int) -> str:
        """How far its messages are from the table, when all are before or after it."""
        if self.all.first > last:
            return f"its first message comes {_away(self.all.first - last)} after the {self.ends[1]} row"
        if self.all.last < first:
            return f"its last message comes {_away(first - self.all.last)} before the {self.ends[0]} row"
        return ""

    def why_empty(self, rows: int, method: str, tolerance_ns: int | None, first: int, last: int, hz: float | None, in_table: bool) -> str:
        """Why none of the table's ``rows``, from ``first`` to ``last``, has a
        value of it. ``in_table`` is as for :meth:`why_few`."""
        far, outside = self.nearest or (None, False)
        if in_table:
            limit = "" if far is None else f", or {called('tolerance_ms')} to {_ms(_up(far))},"
            return (f"those that have one aren't among the rows kept at {hz:g} Hz. "
                    f"Raise the rate ({called('downsample_hz')}){limit} to get some")
        if self.is_anchor:
            return _LEFT_OUT if self.bare_late * 2 > self.bare else "the rows are its messages, and they have none"
        limit = "" if far is None else f", and {called('tolerance_ms')} is {_ms(tolerance_ns)} ms"
        if text := self._outside(first, last):
            # One that is sent once, at the start, is no closer to the other rows.
            holds = ". With sample_and_hold and no limit, every row has its value" if limit and method == "nearest" and self.all.last < first and not self.apart else ""
            return f"{text}{limit or (', and has none either' if self.bare and not self.bare_late else '')}{holds}"
        if self.alone == rows:
            return f"the rows are {_ALONE}"
        missed = limit and f"{_MISSED['nearest' if outside else method].format(_away(far))}{limit}. Raise it to match them"
        if self.bare:
            rest = f", and for others {missed}" if missed else f", and the others are {_ALONE}" if self.alone else ""
            return self._have_none(method, "some rows" if rest else "the rows") + rest
        return missed or "no row is between two of its messages" + (" in its own recording" if self.alone else "")


# What the least distance over the limit is of. By method, and "nearest" for a held edge too.
_MISSED = {"nearest": "the nearest message is {} from a row",
           "sample_and_hold": "the last message before a row is {} old or older",
           "interpolate": "the messages on both sides of a row are {} apart or more"}
# The same where some rows do have a value.
_FAR_ONES = {"nearest": "the nearest message is {} or more from {}",
             "sample_and_hold": "the last message before is {} old or older for {}",
             "interpolate": "the messages on both sides are {} apart or more for {}"}
_LEFT_OUT = "its fields that start later aren't in the table"
_ALONE = "in a recording without a message of it"
_BARE = {"nearest": "the messages nearest to {} have none",
         "sample_and_hold": "the last messages before {} have none",
         "interpolate": "the messages around {} have no field with a value on both sides"}


def _ms(ns: int) -> str:
    """Nanoseconds in milliseconds, exactly."""
    return f"{ns / 1e6:.6f}".rstrip("0").rstrip(".")


def _up(ns: int) -> int:
    """A time difference in three digits, or to 10 ms. Rounded up: as a limit, it is enough."""
    unit = 10_000_000 if ns >= 10**9 else 10 ** max(len(str(ns)) - 3, 0)
    return -(-ns // unit) * unit


def _away(ns: int) -> str:
    ns = _up(ns)
    return f"{ns / 1e9:.2f} s" if ns >= 10**9 else f"{_ms(ns)} ms"


_COUNTED_TOGETHER = 5_000  # rows


def _looked_at(chunks: Iterable[pl.DataFrame], look: Callable[[pl.DataFrame], None]) -> Iterator[pl.DataFrame]:
    """``chunks`` as they come. ``look`` gets small ones together, as it takes
    as long for one row as for a thousand. Of a text or a list, which can be
    long, it gets whether there is one."""
    held, rows = [], 0
    for chunk in chunks:
        held.append(chunk.with_columns(
            pl.when(pl.col(c).is_not_null()).then(True).alias(c) for c, dtype in chunk.schema.items()
            if not (dtype.is_numeric() or dtype.is_temporal() or dtype in (pl.Boolean, pl.Null))))
        rows += chunk.height
        if rows >= _COUNTED_TOGETHER or rows * chunk.width >= 1_000_000:
            look(concat_chunks(held))
            held, rows = [], 0
        yield chunk
    if held:
        look(concat_chunks(held))


def _then_say(
    chunks: Iterator[pl.DataFrame], shown: dict[str, _Shown], topic_views: dict[str, "TopicView"], names: dict[str, str],
    bags: _Bags | None, *, method: str, tolerance_ns: int | None, boundary: str, downsample_hz: float | None,
    said: Iterable[str], says_left_out: bool,
) -> Iterator[pl.DataFrame]:
    """``chunks`` at the rate asked for, without the hidden columns, then what
    isn't plain from the rows: a topic that none of them has a value of, or
    that has no column, and values that are held past a topic's end or are from
    another recording. ``shown`` is filled by the engine before its first chunk."""
    from resurrector.core.transforms import iter_downsample_temporal

    named = set(_WARNED_LEFT_OUT)
    columns_of = functools.lru_cache(2)(lambda columns: [
        (shown[t], cols) for t, cols in by_topic((c for c in columns if "\0" not in c), names).items() if t in shown])
    kept = RowsWithValues(names)
    table = RowsWithValues(names) if downsample_hz else kept

    rows, first, last = 0, _NONE, -_NONE
    top = bottom = 0  # the times of the first row and the last, which joined bags can have in another order

    def look(chunk: pl.DataFrame) -> None:
        nonlocal rows, first, last, top, bottom
        kept.look(chunk)
        times = chunk["timestamp_ns"]
        first, last = min(first, times.min()), max(last, times.max())
        top, bottom = top if rows else times[0], times[-1]
        own = chunk[next(its.bag for its in shown.values() if its.is_anchor)].to_numpy() if bags else None
        for its, columns in columns_of(tuple(chunk.columns)):
            its.look(chunk, columns, rows, own, bags)
        rows += chunk.height

    if downsample_hz:
        chunks = iter_downsample_temporal(_looked_at(chunks, table.look), downsample_hz)
    for chunk in _looked_at(chunks, look):
        yield chunk.drop([c for c in chunk.columns if "\0" in c])
    for topic, its in shown.items() if rows else ():
        its.ends = "first" if top == first else "earliest", "last" if bottom == last else "latest"
        held = its.held(topic)
        # One message is said to be too few to interpolate. That is why, unless a row is at its time.
        alone = method == "interpolate" and boundary != "hold" and its.all.messages == 1 and not its.is_anchor
        args = method, tolerance_ns, first, last, downsample_hz
        if kept.of.get(topic):
            if not kept.few(topic) or alone:
                for text, them in held.items():
                    log.warning("%s. Set %s to leave %s empty.", text, called("tolerance_ms"), them)
            else:
                valued, messages = kept.of[topic], topic_views[topic].message_count
                lost = not table.few(topic) and kept.of[topic] * 2 < table.of[topic]
                log.warning("Only %s: %s.", kept.text(topic), ". ".join([its.why_few(valued, rows - valued, messages, *args, lost), *held]))
        elif topic in table.of and topic not in said and (table.of[topic] or its.bare or not alone):
            log.warning("No row has a value of %s: %s.", topic, its.why_empty(rows, *args, table.of[topic] > 0))
    if rows:
        _warn_no_columns({t: topic_views[t] for t, its in shown.items() if t not in table.of and not its.late},
                         next(t for t, its in shown.items() if its.is_anchor), says_left_out, named)
    if mixed := {t: its for t, its in shown.items() if its.of_another}:
        topic, its = min(mixed.items(), key=lambda m: m[1].such_as[0])
        _, own, other = its.such_as
        log.warning(
            "Rows of one bag have values of another: %s. The first is a row of %s with %s of %s. "
            "To keep the bags apart, sync each on its own.",
            ", ".join(f"{t} in {i.of_another:,} row{'s' if i.of_another > 1 else ''}" for t, i in mixed.items()),
            bags.labels[own], topic, bags.labels[other],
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
    shown: dict[str, _Shown],
    bags: _Bags | None,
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
    rounded: dict[str, set[str]] = {name: set() for name in topic_views}

    def table(name: str, view: "TopicView") -> pl.DataFrame:
        # Joined bags can have a field as whole numbers and as fractions, and the type that holds both rounds.
        chunks = ([view.to_polars(force=True)] if not isinstance(view, ConcatenatedTopicView)
                  else view._in_order(SCHEMA_ROWS, bags is not None))
        return concat_chunks(rounded[name].update(_rounded(chunk)) or chunk for chunk in chunks)

    dfs = {name: table(name, view) for name, view in topic_views.items()}
    rows = {name: df.height for name, df in dfs.items()}
    columns: dict[str, bool] = {}
    for name, n in rows.items():
        schema = columns_elsewhere(topic_views[name]) if n == 0 else None
        columns[name] = n > 0 or schema is not None
        if n == 0:
            dfs[name] = pl.DataFrame(schema=schema or {"timestamp_ns": pl.Int64})
    anchor = anchor or max(rows, key=lambda k: rows[k])
    if not _warn_too_few(method, boundary, anchor, rows, columns):
        return
    if on_anchor:
        on_anchor(anchor)

    for name, df in dfs.items():
        _warn_rounded(name, topic_views[name], (
            c for c in df.columns if c in rounded[name] and (name != anchor or df.schema[c] == pl.Float64)))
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
    shown[anchor] = _Shown(topic_views[anchor], tolerance_ns, names[anchor], bags, is_anchor=True)
    for (name, df), plan in zip(others.items(), plans):
        if df.height:
            plan.its = shown[name] = _Shown(topic_views[name], tolerance_ns, names[name], bags)
            plan.its.read(df.height, df["timestamp_ns"])
            if bags:
                plan.show_bags(anchor_df[bags.columns[anchor]].to_numpy(), bags.apart)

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
            self.rows, self.away = self._match(times[order], order, anchor_timestamps, method)
        else:
            df = df.clear(1)  # one row of nulls to gather from
            self.rows = np.zeros(len(anchor_timestamps), dtype=np.int64)
            self.away = np.full(len(anchor_timestamps), _NONE)
        self.valid = self.away != _NONE if tolerance_ns is None else self.away <= tolerance_ns
        self.columns = [
            (col, df[col], self._is_numeric(df[col])) for col in df.columns if col != "timestamp_ns"
        ]
        self.bag: pl.Series | None = None
        self.its: _Shown | None = None

    def _match(
        self, times: np.ndarray, order: np.ndarray, anchor: np.ndarray, method: str,
    ) -> tuple[np.ndarray, np.ndarray]:
        """For every anchor time, the source row it takes and how far away
        that is, ``_NONE`` for no row, which the limit is for. ``times`` is
        sorted; ``order`` gives each one's source row."""
        last = len(times) - 1
        if method == "nearest":
            idx = np.clip(np.searchsorted(times, anchor), 0, last)
            # Equal distances resolve to the later sample (idx, the
            # searchsorted upper bound). The streaming engine mirrors this.
            d_at = np.abs(times[idx] - anchor)
            d_before = np.abs(times[np.maximum(idx - 1, 0)] - anchor)
            best = np.where((idx == 0) | (d_at <= d_before), idx, idx - 1)
            best = np.searchsorted(times, times[best], side="right") - 1  # the last at that time
            return order[best], np.abs(times[best] - anchor)
        held = np.searchsorted(times, anchor, side="right") - 1
        best = np.clip(held, 0, last)
        return order[best], np.where(held >= 0, anchor - times[best], _NONE)

    def show_bags(self, own: np.ndarray, apart: np.ndarray) -> None:
        """Add the number of the bag that each row's message is from. Of two,
        one ``apart`` from the row's ``own`` bag comes first."""
        [numbers] = [series.to_numpy() for col, series, _ in self.columns if col == self.its.bag]
        self.columns = [c for c in self.columns if c[0] != self.its.bag]
        first, then = numbers[self._sides()[0]], numbers[self._sides()[-1]]
        self.bag = pl.Series(self.its.bag, np.where(self.valid, np.where(apart[own, first], first, then), np.nan))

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
        has_one = np.zeros(len(rows), dtype=bool)  # the message for the row, also over the limit
        for col, series, numeric in self.columns:
            if numeric:
                matched = self._numbers(series, start, stop)
                if self.its is not None:
                    has_one |= ~np.isnan(matched) if matched.ndim == 1 else series.gather(rows).is_not_null().to_numpy()
                matched[~valid] = float("nan")
                out = out.with_columns(pl.Series(col, matched))
            else:
                values = series.gather(rows)
                if self.its is not None:
                    has_one |= values.is_not_null().to_numpy()
                # Not Series.set: older polars has none for lists.
                out = out.with_columns(pl.when(pl.Series(valid)).then(values).alias(col))
        if self.its is not None:  # as _Shown.note does
            away = self.away[start:stop]
            over = np.where(valid, _NONE, away)
            out = out.with_columns(pl.Series(self.its.far, np.where(has_one | (away == _NONE), over, -1)))
        return out if self.bag is None else out.with_columns(self.bag[start:stop])

    def _sides(self) -> list[np.ndarray]:
        """The source rows that each row takes: one, or two to interpolate between."""
        return [self.rows]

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

    def _sides(self) -> list[np.ndarray]:
        return [self.rows, self.next_rows]

    def _match(
        self, times: np.ndarray, order: np.ndarray, anchor: np.ndarray, method: str,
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
        # How far apart the samples used are, or a held edge is from the row.
        edge = np.abs(anchor - times[row]) if self.hold_edges else _NONE
        return order[row], np.where(self.outside, edge, gap)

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


def _streaming_chunks(topic_views: dict[str, "TopicView"], *args, **kwargs) -> Iterator[pl.DataFrame]:
    """Streaming sync: a chunk and two samples of each topic in memory."""
    failed: dict[str, dict[int, FailuresSaid]] = {name: defaultdict(FailuresSaid) for name in topic_views}  # by joined bag
    try:
        yield from _streamed(topic_views, *args, failed=failed, **kwargs)
    finally:
        for reads in failed.values():
            for its in reads.values():
                its.close()


def _streamed(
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
    shown: dict[str, _Shown],
    bags: _Bags | None,
    failed: dict[str, dict[int, FailuresSaid]],
) -> Iterator[pl.DataFrame]:
    topics = {name: _Shown(view, tolerance_ns, names[name], bags, name == anchor) for name, view in topic_views.items()}
    rounded: dict[str, set[str]] = {name: set() for name in topic_views}
    added: dict[str, set[str]] = {name: set() for name in topic_views}
    size = max(chunk_size, _MIN_READ_CHUNK)

    def look(name: str, chunk: pl.DataFrame) -> None:
        new = _rounded(chunk) - rounded[name]
        rounded[name] |= new
        if name != anchor:
            _warn_rounded(name, topic_views[name], (c for c in chunk.columns if c in new))

    def whole(name: str) -> Iterator[pl.DataFrame]:
        view = topic_views[name]
        if isinstance(view, ConcatenatedTopicView):
            return view._in_order(size, bags is not None, failed[name])
        return failed[name][0].read(view.iter_chunks(size))

    def read(name: str, chunks: Iterator[pl.DataFrame] | None = None) -> Iterator[pl.DataFrame]:
        n = 0
        for chunk in chunks or whole(name):
            if chunk.height:
                n += chunk.height
                topics[name].read(n, chunk["timestamp_ns"])
            look(name, chunk)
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
            sources[name] = (columns_elsewhere(topic_views[name]), chunks)
    # Read ahead past the first row, so a count of 0 or 1 is the whole topic's.
    if not _warn_too_few(
        method, boundary, anchor, {name: t.all.messages for name, t in topics.items()},
        {name: schema is not None for name, (schema, _) in sources.items()},
    ):
        return
    if on_anchor:
        on_anchor(anchor)
    shown.update((name, topics[name]) for name in (anchor, *topics) if topics[name].all.messages)
    schema, as_float = _streaming_schema(
        anchor, {name: s for name, (s, _) in sources.items()}, names, method,
    )
    drops = late_columns == "drop"
    schema.update((its.far, pl.Int64()) for its in shown.values() if drops or not its.is_anchor)

    def rows_of(name: str, chunks: Iterator[pl.DataFrame], order: str = out_of_order) -> Iterator[tuple[int, dict]]:
        topic_schema = sources[name][0]
        prefix = names[name]
        if topic_schema is not None:
            def add_column(col: str, dtype: pl.DataType) -> pl.DataType | None:
                out_col = f"{prefix}__{col}"
                if out_col in schema and col not in topic_schema and out_col not in added[name]:
                    return None  # /p's field q__x and /p/_q's x are both p__q__x
                added[name].add(out_col)
                schema[out_col] = _output_dtype(dtype, name == anchor, method)
                if schema[out_col] == pl.Float64 and name != anchor and out_col not in as_float:
                    as_float.append(out_col)
                return schema[out_col]

            chunks = _check_chunk_schemas(
                chunks, name, topic_schema,
                float_out={
                    col for col in topic_schema
                    if schema.get(f"{prefix}__{col}") == pl.Float64
                },
                add_column=None if drops else add_column,
                left_out=topics[name].late,
            )
        return _rows_from_chunks(
            chunks, name,
            prefix=prefix,
            out_of_order=order,
            max_lateness_ns=max_lateness_ns,
            max_buffer_messages=max_buffer_messages,
        )

    def match(run: Iterator[tuple[int, dict]], others: dict[str, Iterator[tuple[int, dict]]]) -> Iterator[dict]:
        """The rows of ``run``, which is in time order. (Iterators that yield
        (timestamp_ns, row_dict), so that each output row is one of the
        anchor's with the others' merged onto it.)"""
        if drops:
            run = map(noted, run)
        if method == "nearest":
            return _streaming_nearest(run, others, topics, tolerance_ns=tolerance_ns)
        if method == "sample_and_hold":
            return _streaming_sample_and_hold(run, others, topics, tolerance_ns=tolerance_ns)
        return _streaming_interpolate(
            run, others, topics, tolerance_ns=tolerance_ns, boundary=boundary, bags=bags, anchor=anchor)

    def noted(sample: tuple[int, dict]) -> tuple[int, dict]:
        topics[anchor].note(sample[1], sample[1])
        return sample

    others = [name for name in topic_views if name != anchor]

    def runs() -> Iterator[dict]:
        """The rows. Joined bags give the anchor's in the order that the bags
        are read, and each time theirs goes back the others are read again."""
        if not getattr(topic_views[anchor], "_may_go_back", False):
            yield from match(rows_of(anchor, sources[anchor][1]), {name: from_time(name, -_NONE) for name in others})
            return
        for since, run in _where_time_goes_back(rows_of(anchor, sources[anchor][1], order="keep")):
            yield from match(run, {name: from_time(name, since) for name in others})

    def from_time(name: str, since: int) -> Iterator[tuple[int, dict]]:
        """A topic's rows, for those of the anchor from ``since`` on."""
        view, (topic_schema, chunks) = topic_views[name], sources[name]
        sources[name] = (topic_schema, None)  # the first messages, kept from reading ahead
        joined = isinstance(view, ConcatenatedTopicView)
        if chunks is not None and (not joined or view._in_time_order):
            return rows_of(name, chunks)
        if not joined:
            chunks = whole(name)
        elif view._spans:
            topics[name].read(view.message_count, pl.Series([t for span in view._spans for t in span[:2]]))
            chunks = view._by_time(size, since, failed[name], bags is not None, functools.partial(look, name))
        return rows_of(name, read(name, chunks))

    any_rows = False
    for chunk in _row_chunks(runs(), schema, as_float, chunk_size):
        any_rows = True
        yield chunk
    if boundary == "drop":
        _warn_all_dropped(any_rows)
    start = len(f"{names[anchor]}__")
    _warn_rounded(anchor, topic_views[anchor], (
        c[start:] for c in by_topic(schema, names).get(anchor, ()) if schema[c] == pl.Float64 and c[start:] in rounded[anchor]))


def _where_time_goes_back(rows: Iterator[tuple[int, dict]]) -> Iterator[tuple[int, Iterator[tuple[int, dict]]]]:
    """``rows`` cut where their time goes back: when each part starts, and the
    part, which has to be read before the next."""
    part, last = 0, -_NONE

    def part_of(row: tuple[int, dict]) -> int:
        nonlocal part, last
        part, last = part + (row[0] < last), row[0]
        return part

    for _, run in itertools.groupby(rows, part_of):
        first = next(run)
        yield first[0], itertools.chain([first], run)


def _read_ahead(
    read: Callable[[], Iterator[pl.DataFrame]], topic_name: str, rows: int, max_bytes: int,
) -> tuple[pl.Schema | None, Iterator[pl.DataFrame]]:
    """Read a topic's first ``rows`` rows (whole chunks) and return the
    schema that holds all of them, plus an iterator over every chunk of
    the topic. ``(None, empty)`` for an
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
    held_bytes = seen = 0
    schema: pl.Schema | None = None
    negative: set[str] = set()
    chunks = read()
    for chunk in chunks:
        if chunk.height == 0:
            continue
        schema = chunk.schema if schema is None else _merge_schemas(
            schema, chunk.schema, topic_name,
        )
        negative.update(c for c, dtype in chunk.schema.items() if below_0(chunk[c]))
        seen += chunk.height
        if held is not None:
            held.append(chunk)
            held_bytes += chunk.estimated_size()
            if held_bytes > max_bytes:
                held = None
        if seen >= rows:
            break

    if schema is not None:  # joined bags can have a field as uint64 and as int32: only Float64 holds both
        schema = pl.Schema({c: pl.Float64() if dtype == pl.UInt64 and c in negative else dtype for c, dtype in schema.items()})

    def replay() -> Iterator[pl.DataFrame]:
        while held:
            yield held.popleft()
        yield from chunks

    return schema, (c for c in read() if c.height) if held is None else replay()


def _fit(chunk: pl.DataFrame, schema: Mapping[str, pl.DataType], topic_name: str) -> pl.DataFrame:
    """``chunk`` with the dtypes of ``schema``, where those hold its values."""
    differ = {col: dtype for col, dtype in chunk.schema.items() if dtype != schema.get(col, dtype)}
    return chunk.cast({
        col: schema[col] for col, dtype in differ.items()
        if _merge_schemas(pl.Schema({col: schema[col]}), pl.Schema({col: dtype}), topic_name)[col] == schema[col]
        and not (schema[col] == pl.UInt64 and below_0(chunk[col]))
    }) if differ else chunk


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
    add_column: Callable[[str, pl.DataType], pl.DataType | None] | None = None,
    left_out: set[str],
) -> Iterator[pl.DataFrame]:
    """Pass a topic's chunks through, checking each against ``first``,
    the schema of the rows read ahead.

    The output dtype of every column was fixed from those rows, so
    a later chunk must fit it: a dtype that it holds, such as a number in a
    column of text (:func:`_fit`), or all-null (Null), or,
    for a column whose output is Float64 (``float_out``: every
    non-anchor numeric column, and anchor columns that started as
    Float64), any integer or float dtype.

    A column ``first`` doesn't have is passed to ``add_column(col,
    dtype)`` once it has a value, which adds it to the output and returns
    its output dtype. Without ``add_column``, or when that returns None
    (another topic has a column of that name), it is left out, with a
    warning that names it, once: ``left_out`` has the ones named.

    A column whose values stop fitting is added again as the dtype that
    holds them all (:func:`~resurrector.core.streaming.type_of_both`): an
    int then a float, or no value then one. Without ``add_column``, or
    when there is no such dtype, it raises :class:`SyncSchemaDriftError`:
    polars would fail or truncate.
    """
    known = dict(first)
    negative: set[str] = set()
    for chunk in chunks:
        chunk = _fit(chunk, known, topic_name)
        dropped = []
        for col, dtype in chunk.schema.items():
            if dtype == pl.Null:
                continue
            expected = known.get(col)
            if col not in float_out and below_0(chunk[col]):
                negative.add(col)
            if expected is None:
                out = None
                if add_column is not None and col not in left_out:
                    out = add_column(col, dtype)
                if out is None:
                    dropped.append(col)
                    continue
                known[col] = dtype
                continue
            if dtype == expected or dtype.is_numeric() and col in float_out:
                continue
            both = type_of_both(expected, dtype, col in negative)
            if both == expected:
                continue
            if both is None or add_column is None:
                raise SyncSchemaDriftError(
                    topic_name=topic_name,
                    column=col,
                    expected=str(expected),
                    got=str(dtype),
                    addable=both is not None,
                )
            known[col] = both
            add_column(col, both)
        new = [col for col in dropped if col not in left_out]
        if new:
            left_out.update(new)
            log.warning(
                "Topic %s gained columns %s after its first %s messages; "
                "the synced output's columns are fixed from those, so "
                "these are left out.%s",
                topic_name, new, f"{SCHEMA_ROWS:,}", "" if add_column else " Pass late_columns='add' to iter_synchronize() to have them.",
            )
        if dropped:
            chunk = chunk.with_columns(pl.when(has_value(chunk.schema, dropped)).then(True).alias(_LATE)).drop(dropped)
        yield chunk


def _row_chunks(
    rows: Iterator[dict],
    schema: dict[str, pl.DataType],
    as_float: list[str],
    chunk_size: int,
) -> Iterator[pl.DataFrame]:
    """Group merged row dicts into DataFrames of ``chunk_size`` rows.

    Missing keys (no match within tolerance) become nulls, then NaN in
    the ``as_float`` columns. Both can gain columns while ``rows``
    is read (``late_columns="add"``); each frame uses them as they are then.
    """
    def table() -> pl.DataFrame:
        return pl.from_dicts(batch, schema=schema).with_columns(pl.col(c).fill_null(float("nan")) for c in as_float)

    batch: list[dict] = []
    for row in rows:
        batch.append(row)
        if len(batch) >= chunk_size:
            df = table()
            batch = []
            yield df
    if batch:
        yield table()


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
      - "keep": leave them as they come.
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
            if last_ts is not None and ts < last_ts and out_of_order != "keep":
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
    topics: dict[str, _Shown],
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
            if near is None:
                continue
            if (away := abs(near[0] - anchor_ts)) > tolerance_ns:
                topics[name].note(merged, near[1], away)
                continue
            topics[name].note(merged, near[1])
            # Not its timestamp_ns, which is the anchor's.
            merged.update((k, v) for k, v in near[1].items() if k != "timestamp_ns")
        yield merged


def _streaming_sample_and_hold(
    anchor_iter: Iterator[tuple[int, dict]],
    non_anchor_iters: dict[str, Iterator[tuple[int, dict]]],
    topics: dict[str, _Shown],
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
            if sample is None:
                continue
            if tolerance_ns is not None and anchor_ts - sample[0] > tolerance_ns:
                topics[name].note(merged, sample[1], anchor_ts - sample[0])
                continue
            topics[name].note(merged, sample[1])
            for k, v in sample[1].items():
                if k != "timestamp_ns":
                    merged[k] = v

        yield merged


def _streaming_interpolate(
    anchor_iter: Iterator[tuple[int, dict]],
    non_anchor_iters: dict[str, Iterator[tuple[int, dict]]],
    topics: dict[str, _Shown],
    *,
    tolerance_ns: int | None,
    boundary: str,
    bags: _Bags | None,
    anchor: str,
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
            values: dict | None = None  # a missing column comes out as NaN or null
            away = 0
            if p is not None and p[0] == anchor_ts:
                values = p[1]
            elif p is not None and n is not None:
                values, away = _between(p[1], n[1], (anchor_ts - p[0]) / (n[0] - p[0])), n[0] - p[0]
                if bags:
                    bag = bags.columns[name]
                    its_own = not bags.apart[anchor_row[bags.columns[anchor]], p[1][bag]]
                    values[bag] = (n if its_own else p)[1][bag]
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
                if edge is not None:
                    values, away = edge[1], abs(anchor_ts - edge[0])
            if values is None:
                continue
            if tolerance_ns is not None and away > tolerance_ns:
                topics[name].note(merged, values, away)
                continue
            topics[name].note(merged, values)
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
