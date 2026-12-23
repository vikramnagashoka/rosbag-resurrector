"""Multi-stream temporal synchronization.

Aligns multiple topics that publish at independent rates to a single
anchor stream. Two engines, producing the same columns except where
listed further down:

- **eager** (v0.3.x behavior): materializes every topic via
  ``view.to_polars()`` and matches via ``np.searchsorted``. Sees each
  whole topic at once (sorts it, unifies its dtypes) at O(N) memory
  per topic. Available for backward compat and small bags via
  ``engine="eager"``.

- **streaming** (v0.4.0): per-topic bounded lookahead buffers around
  the current anchor timestamp. Memory bounded by
  ``max_topic_rate * 2 * tolerance``. Picks ``nearest`` /
  ``interpolate`` / ``sample_and_hold`` per the same per-method rules
  as eager, with explicit policies for out-of-order timestamps and
  interpolation boundaries. Selected via ``engine="streaming"``.

``engine="auto"`` (the default) routes to eager when every topic is
under ``LARGE_TOPIC_THRESHOLD`` and to streaming otherwise — small bags
keep the v0.3.x behavior, big bags get the bounded-memory path.

Both engines produce output in chunks through :func:`iter_synchronize`;
:func:`synchronize` concatenates them. The output schema is fixed
before the first chunk, so every chunk can go to the same streaming
writer (this is how synced exports stay bounded).

Output columns, both engines: ``timestamp_ns`` (the anchor's), the
anchor topic's columns, then each other topic's columns in the order
the topics were passed, each topic's in its own column order (topics
with no messages are left out). Anchor columns keep their dtype
(Float32, UInt and Int32 included). A non-anchor integer (signed or
unsigned) or float column (Float32 included) is Float64, with NaN,
never null, where a row has no match or the source value is null;
``interpolate`` makes non-anchor Booleans Float64 too. Other non-anchor
columns (Boolean, String, List, ...) keep their dtype, null where
unmatched. ``nearest`` and ``sample_and_hold`` are tested to give the
same frame on both engines (``tests/test_sync_streaming.py``) apart
from the differences below.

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
- A non-numeric non-anchor column with no match on any row keeps its
  dtype (all null); eager gives it the Null dtype.
- Fixed-size Array columns keep their dtype, null where unmatched;
  eager turns numeric Arrays into Array(Float64), NaN-filled where
  unmatched, and its ``interpolate`` raises ``ValueError`` on them.
  Variable-length List columns match under ``nearest`` and
  ``sample_and_hold``.
- ``nearest`` with duplicate timestamps in a non-anchor topic:
  streaming takes the last of the duplicates; eager takes the first
  when the anchor is at or before them.
- ``interpolate``: eager converts every column it can to float (strings
  holding numbers included), runs ``np.interp`` (so a null sample turns
  both neighbouring intervals NaN, and values past a topic's first and
  last sample hold the edge value), and drops the columns it can't
  convert and topics with fewer than two samples. Streaming
  interpolates int, float and bool values only, holds the earlier
  sample's value for anything else (strings, lists, a null on either
  side), keeps every column and topic, and follows ``boundary``
  (default: missing, NaN in numeric columns) for anchor rows without a
  sample at or before them or strictly after them (so at a topic's
  last sample, too).
- An empty anchor topic: streaming returns an empty frame; eager raises
  ``KeyError`` as for an unknown anchor.
- ``out_of_order``, ``boundary``, ``max_buffer_messages`` and
  ``max_lateness_ms`` apply to streaming only. Eager sorts each
  non-anchor topic and keeps anchor rows in recorded order.

Failure modes are surfaced as typed exceptions:

- :class:`SyncBufferExceededError` — a non-anchor topic produced more
  than ``max_buffer_messages`` samples inside the lookahead window
  (likely a pathological rate mismatch).
- :class:`SyncOutOfOrderError` — only when ``out_of_order="error"``.
- :class:`SyncBoundaryError` — only when ``boundary="error"`` and an
  interpolation lacks bracketing samples.
- :class:`SyncSchemaDriftError` — a topic's column changed dtype
  partway through in a way its output column can't hold.
"""

from __future__ import annotations

import functools
import itertools
import logging
from collections import deque
from typing import TYPE_CHECKING, Callable, Iterable, Iterator

import numpy as np
import polars as pl

from resurrector.core.bag_frame import LARGE_TOPIC_THRESHOLD
from resurrector.core.exceptions import (
    SyncBoundaryError,
    SyncBufferExceededError,
    SyncOutOfOrderError,
    SyncSchemaDriftError,
    UndecodableTopic,
    UndecodableTopicError,
)

if TYPE_CHECKING:
    from resurrector.core.bag_frame import TopicView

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


def _sync_column(prefix: str, field: str, occupied: set | dict) -> str:
    """Shared prefixes are fine if the actual output columns differ."""
    column = f"{prefix}__{field}"
    if column in occupied:
        raise ValueError(f"Two topics would write the same sync column {column!r}. Export them separately.")
    return column


# ---------------------------------------------------------------------------
# Public entry points
# ---------------------------------------------------------------------------


def synchronize(
    topic_views: dict[str, "TopicView"],
    method: str = "nearest",
    tolerance_ms: float = 50.0,
    anchor: str | None = None,
    *,
    engine: str = "auto",
    out_of_order: str = "error",
    boundary: str = "null",
    max_buffer_messages: int = 100_000,
    max_lateness_ms: float = 0.0,
) -> pl.DataFrame:
    """Synchronize multiple topics by timestamp.

    Args:
        topic_views: dict mapping topic name -> TopicView.
        method: ``"nearest"`` | ``"interpolate"`` | ``"sample_and_hold"``.
        tolerance_ms: maximum time difference for a ``nearest`` match,
            in milliseconds. Holding and interpolation ignore this limit.
        anchor: topic name to use as the time reference. Defaults to
            the highest-frequency topic per the topic metadata.
        engine: ``"eager"`` (load everything, v0.3.x behavior),
            ``"streaming"`` (per-topic bounded buffers), or ``"auto"``
            (eager when all topics are under ``LARGE_TOPIC_THRESHOLD``,
            streaming otherwise — the default).
        out_of_order: streaming-only. How to handle a regression in
            timestamps within a topic:
              - ``"error"`` (default): raise SyncOutOfOrderError.
              - ``"warn_drop"``: log a warning, drop the regression.
              - ``"reorder"``: bounded watermark reorder buffer; emit
                samples older than ``current - max_lateness_ms``. Late
                arrivals beyond the window get dropped.
        boundary: streaming-only, interpolate-only. How to handle an
            anchor timestamp that lacks bracketing samples on a topic:
              - ``"null"`` (default): emit a missing value for that
                topic's columns (NaN in numeric ones, null otherwise).
              - ``"drop"``: skip the entire anchor row.
              - ``"hold"``: use whichever edge sample exists.
              - ``"error"``: raise SyncBoundaryError.
        max_buffer_messages: streaming-only, per-topic cap on the
            lookahead buffer. Tripped raises SyncBufferExceededError.
        max_lateness_ms: streaming-only. Watermark lateness window
            for the ``reorder`` policy. Ignored otherwise.

    Returns:
        Unified Polars DataFrame with columns prefixed by topic name
        (except ``timestamp_ns``, which is the anchor topic's
        timestamp). Built by concatenating :func:`iter_synchronize`;
        use that directly to process a long sync chunk by chunk.
    """
    chunks = list(iter_synchronize(
        topic_views,
        method=method,
        tolerance_ms=tolerance_ms,
        anchor=anchor,
        engine=engine,
        out_of_order=out_of_order,
        boundary=boundary,
        max_buffer_messages=max_buffer_messages,
        max_lateness_ms=max_lateness_ms,
        late_columns="add",
    ))
    if not chunks:
        return pl.DataFrame()
    # The last chunk's columns differ from the first's when a field starts
    # late in a large topic.
    same = chunks[-1].schema == chunks[0].schema
    df = pl.concat(chunks, how="vertical" if same else "diagonal_relaxed", rechunk=True)
    # A late field's gaps are null so far; in every other topic's numbers
    # than the anchor's a gap is NaN.
    own = _anchor_or_default(topic_views, anchor).lstrip("/").replace("/", "_") + "__"
    return df.with_columns(
        pl.col(c).fill_null(float("nan")) for c, dtype in df.schema.items()
        if dtype == pl.Float64 and not c.startswith(own)
    )


def iter_synchronize(
    topic_views: dict[str, "TopicView"],
    method: str = "nearest",
    tolerance_ms: float = 50.0,
    anchor: str | None = None,
    *,
    engine: str = "auto",
    out_of_order: str = "error",
    boundary: str = "null",
    max_buffer_messages: int = 100_000,
    max_lateness_ms: float = 0.0,
    chunk_size: int = SYNC_CHUNK_SIZE,
    late_columns: str = "drop",
) -> Iterator[pl.DataFrame]:
    """Synchronize topics, yielding the result in chunks of ``chunk_size`` rows.

    Same arguments and semantics as :func:`synchronize`; concatenating
    the chunks gives its DataFrame, without any column that starts too
    late in a large topic (see ``late_columns``). Every chunk has the same
    schema unless ``late_columns="add"``, and no chunk is empty.

    Memory:
        - streaming: one output chunk, one input chunk per topic, the
          per-topic lookahead buffers and, at the start, up to
          ``READ_AHEAD_BYTES`` (64 MB) of messages read ahead to set the
          columns. Never the whole result.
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

    Raises:
        ValueError: Unknown ``engine``, ``method`` or ``late_columns``,
            or ``chunk_size < 1``. Raised by the call itself, before
            iteration.
        UndecodableTopicError: A topic's message type can't be decoded
            (also a ``ValueError``). Raised by the call itself.
        KeyError: Unknown ``anchor``. Streaming raises it on the call;
            eager on the first ``next()`` (it must read the topics to
            know which are empty).

    Example::

        from resurrector.core.sync import iter_synchronize
        views = {t: bf[t] for t in ["/imu/data", "/joint_states"]}
        for chunk in iter_synchronize(views, method="nearest"):
            writer.write_table(chunk.to_arrow())
    """
    if chunk_size < 1:
        raise ValueError(f"chunk_size must be >= 1, got {chunk_size}")
    if late_columns not in ("drop", "add"):
        raise ValueError(f"Unknown late_columns: {late_columns!r}. Use 'drop' or 'add'.")
    undecodable = [
        UndecodableTopic(name, view.message_type, reason)
        for name, view in topic_views.items()
        if (reason := getattr(view, "undecodable_reason", None)) is not None
    ]
    if undecodable:
        raise UndecodableTopicError(undecodable)
    if not topic_views:
        return iter(())

    if engine == "auto":
        engine = (
            "streaming"
            if any(
                v.message_count > LARGE_TOPIC_THRESHOLD
                for v in topic_views.values()
            )
            else "eager"
        )
    if engine not in ("eager", "streaming"):
        raise ValueError(
            f"Unknown engine: {engine!r}. Use 'eager', 'streaming', or 'auto'."
        )
    if method not in SYNC_METHODS:
        raise ValueError(
            f"Unknown sync method: {method}. "
            f"Use 'nearest', 'interpolate', or 'sample_and_hold'."
        )

    if engine == "eager":
        return _iter_eager(
            topic_views,
            method=method,
            tolerance_ms=tolerance_ms,
            anchor=anchor,
            chunk_size=chunk_size,
        )
    return _iter_streaming(
        topic_views,
        method=method,
        tolerance_ms=tolerance_ms,
        anchor=anchor,
        out_of_order=out_of_order,
        boundary=boundary,
        max_buffer_messages=max_buffer_messages,
        max_lateness_ms=max_lateness_ms,
        chunk_size=chunk_size,
        late_columns=late_columns,
    )


# ---------------------------------------------------------------------------
# Eager engine — v0.3.x behavior, kept for backward compat
# ---------------------------------------------------------------------------


def _iter_eager(
    topic_views: dict[str, "TopicView"],
    *,
    method: str,
    tolerance_ms: float,
    anchor: str | None,
    chunk_size: int,
) -> Iterator[pl.DataFrame]:
    """Eager sync — materializes every topic. v0.3.x behavior.

    Memory: O(N) per input topic, plus one output chunk. Matching is
    planned once per topic (``nearest`` / ``sample_and_hold``: a source
    row and a match flag per anchor row; ``interpolate``: the topic's
    sorted float columns), then each chunk is cut from the plans. Use
    ``engine="streaming"`` for large bags.
    """
    dfs: dict[str, pl.DataFrame] = {}
    occupied: set[str] = set()
    for name, view in topic_views.items():
        # Eager engine MUST materialize. The LargeTopicError guard
        # would refuse big topics under the contract; pass force=True
        # so the user explicitly chose this engine.
        df = view.to_polars(force=True)
        if df.height == 0:
            continue
        safe_name = name.lstrip("/").replace("/", "_")
        renamed = {}
        for col in df.columns:
            if col == "timestamp_ns":
                renamed[col] = col
            else:
                renamed[col] = _sync_column(safe_name, col, occupied)
                occupied.add(renamed[col])
        dfs[name] = df.rename(renamed)

    if not dfs:
        return

    if anchor is None:
        anchor = max(dfs.keys(), key=lambda k: dfs[k].height)
    elif anchor not in dfs:
        raise KeyError(f"Anchor topic '{anchor}' not found in provided topics")

    anchor_df = dfs[anchor]
    anchor_timestamps = anchor_df["timestamp_ns"].to_numpy()
    others = [df for name, df in dfs.items() if name != anchor]

    plans: list[_GatherPlan] | list[_InterpolatePlan]
    if method == "interpolate":
        anchor_float = anchor_timestamps.astype(float)
        plans = [_InterpolatePlan(df, anchor_float) for df in others]
    else:
        tolerance_ns = int(tolerance_ms * 1e6)
        plans = [
            _GatherPlan(df, anchor_timestamps, method, tolerance_ns)
            for df in others
        ]

    for start in range(0, anchor_df.height, chunk_size):
        out = anchor_df.slice(start, chunk_size)
        for plan in plans:
            out = plan.apply(out, start)
        yield out


class _GatherPlan:
    """Eager ``nearest`` / ``sample_and_hold`` for one non-anchor topic.

    Precomputes, for every anchor row, which source row it takes and
    whether that is a match; ``apply`` gathers one chunk's worth.
    Column handling matches the v0.3.x one-shot build:

    - numeric (NumPy kind ``f``/``i``/``u``): Float64, NaN where
      unmatched or null.
    - anything else: the source dtype, null where unmatched; Null dtype
      if no anchor row gets a non-null value (what inference gave).
    """

    def __init__(
        self,
        df: pl.DataFrame,
        anchor_timestamps: np.ndarray,
        method: str,
        tolerance_ns: int,
    ):
        other_timestamps = df["timestamp_ns"].to_numpy()
        # Sort the non-anchor topic — eager mode handles out-of-order silently.
        sort_idx = np.argsort(other_timestamps)
        other_timestamps = other_timestamps[sort_idx]
        last = len(other_timestamps) - 1

        if method == "nearest":
            idx = np.clip(np.searchsorted(other_timestamps, anchor_timestamps), 0, last)
            # Equal distances resolve to the later sample (idx, the
            # searchsorted upper bound). The streaming engine mirrors this.
            d_at = np.abs(other_timestamps[idx] - anchor_timestamps)
            d_before = np.abs(other_timestamps[np.maximum(idx - 1, 0)] - anchor_timestamps)
            best = np.where((idx == 0) | (d_at <= d_before), idx, idx - 1)
            self.valid = np.abs(other_timestamps[best] - anchor_timestamps) <= tolerance_ns
        else:  # sample_and_hold
            held = np.searchsorted(other_timestamps, anchor_timestamps, side="right") - 1
            self.valid = held >= 0
            best = np.clip(held, 0, last)
        self.rows = sort_idx[best]

        # (column, source series, mode): "numeric", "typed", or "null".
        self.columns: list[tuple[str, pl.Series, str]] = []
        for col in df.columns:
            if col == "timestamp_ns":
                continue
            series = df[col]
            # The whole column's NumPy kind decides, as it did when the
            # column was matched in one piece (Int64 with nulls is "f").
            # Unsigned ints count as numeric too, so that no integer
            # column comes out nullable (the streaming engine applies
            # the same rule from the dtype alone).
            if series.to_numpy().dtype.kind in ("f", "i", "u"):
                mode = "numeric"
            elif (series.is_not_null().to_numpy()[self.rows] & self.valid).any():
                mode = "typed"
            else:
                mode = "null"
            self.columns.append((col, series, mode))

    def apply(self, out: pl.DataFrame, start: int) -> pl.DataFrame:
        stop = start + out.height
        rows = self.rows[start:stop]
        valid = self.valid[start:stop]
        for col, series, mode in self.columns:
            if mode == "numeric":
                matched = series.gather(rows).to_numpy().astype(float)
                matched[~valid] = float("nan")
                out = out.with_columns(pl.Series(col, matched))
            elif mode == "typed":
                out = out.with_columns(series.gather(rows).set(pl.Series(~valid), None))
            else:
                out = out.with_columns(pl.Series(col, [None] * out.height))
        return out


class _InterpolatePlan:
    """Eager ``interpolate`` for one non-anchor topic.

    Holds the topic's sorted timestamps and each float-convertible
    column (columns that won't convert are dropped, as in v0.3.x);
    ``apply`` runs ``np.interp`` for one chunk of anchor rows.
    """

    def __init__(self, df: pl.DataFrame, anchor_float: np.ndarray):
        self.anchor_float = anchor_float
        self.columns: list[tuple[str, np.ndarray]] = []
        other_timestamps = df["timestamp_ns"].to_numpy().astype(float)
        if len(other_timestamps) < 2:
            return
        sort_idx = np.argsort(other_timestamps)
        self.other_timestamps = other_timestamps[sort_idx]
        for col in df.columns:
            if col == "timestamp_ns":
                continue
            try:
                values = df[col].to_numpy()[sort_idx].astype(float)
            except (ValueError, TypeError):
                continue
            self.columns.append((col, values))

    def apply(self, out: pl.DataFrame, start: int) -> pl.DataFrame:
        anchor = self.anchor_float[start:start + out.height]
        for col, values in self.columns:
            interpolated = np.interp(anchor, self.other_timestamps, values)
            out = out.with_columns(pl.Series(col, interpolated))
        return out


# ---------------------------------------------------------------------------
# Streaming engine
# ---------------------------------------------------------------------------


def _iter_streaming(
    topic_views: dict[str, "TopicView"],
    *,
    method: str,
    tolerance_ms: float,
    anchor: str | None,
    out_of_order: str,
    boundary: str,
    max_buffer_messages: int,
    max_lateness_ms: float,
    chunk_size: int,
    late_columns: str,
) -> Iterator[pl.DataFrame]:
    """Streaming sync — bounded-memory per-topic buffers."""
    anchor = _anchor_or_default(topic_views, anchor)
    if anchor not in topic_views:
        raise KeyError(f"Anchor topic '{anchor}' not found in provided topics")

    return _streaming_chunks(
        topic_views,
        anchor=anchor,
        method=method,
        tolerance_ns=int(tolerance_ms * 1e6),
        out_of_order=out_of_order,
        boundary=boundary,
        max_buffer_messages=max_buffer_messages,
        max_lateness_ns=int(max_lateness_ms * 1e6),
        chunk_size=chunk_size,
        late_columns=late_columns,
    )


def _anchor_or_default(topic_views: dict[str, "TopicView"], anchor: str | None) -> str:
    """``anchor``, or the topic with the most messages (a proxy for the
    highest frequency; the eager engine's rule too)."""
    if anchor is not None:
        return anchor
    return max(topic_views, key=lambda k: topic_views[k].message_count)


def _streaming_chunks(
    topic_views: dict[str, "TopicView"],
    *,
    anchor: str,
    method: str,
    tolerance_ns: int,
    out_of_order: str,
    boundary: str,
    max_buffer_messages: int,
    max_lateness_ns: int,
    chunk_size: int,
    late_columns: str,
) -> Iterator[pl.DataFrame]:
    # Read ahead on each topic so the output schema is fixed before the
    # first row is matched.
    sources = {
        name: _read_ahead(
            functools.partial(view.iter_chunks, max(chunk_size, _MIN_READ_CHUNK)),
            name, SCHEMA_ROWS, READ_AHEAD_BYTES // len(topic_views),
        )
        for name, view in topic_views.items()
    }
    schema, as_float = _streaming_schema(
        anchor, {name: s for name, (s, _) in sources.items()}, method,
    )

    def rows_of(name: str) -> Iterator[tuple[int, dict]]:
        topic_schema, chunks = sources[name]
        if topic_schema is not None:
            prefix = name.lstrip("/").replace("/", "_")

            added: set[str] = set()

            def add_column(col: str, dtype: pl.DataType) -> pl.DataType | None:
                out_col = f"{prefix}__{col}"
                if out_col in schema and out_col not in added:
                    return None  # /p/q and /p_q share a prefix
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
            out_of_order=out_of_order,
            max_lateness_ns=max_lateness_ns,
        )

    # Build per-non-anchor-topic row iterators that yield
    # (timestamp_ns, row_dict) tuples — flattening across chunks so the
    # strategy code can pull row-by-row. The anchor streams the same way;
    # each output row is merged onto one anchor row.
    non_anchor_iters = {
        name: rows_of(name) for name in topic_views if name != anchor
    }
    anchor_iter = rows_of(anchor)

    if method == "nearest":
        rows = _streaming_nearest(
            anchor, anchor_iter, non_anchor_iters,
            tolerance_ns=tolerance_ns,
            max_buffer_messages=max_buffer_messages,
        )
    elif method == "sample_and_hold":
        rows = _streaming_sample_and_hold(
            anchor, anchor_iter, non_anchor_iters,
            max_buffer_messages=max_buffer_messages,
        )
    else:
        rows = _streaming_interpolate(
            anchor, anchor_iter, non_anchor_iters,
            boundary=boundary,
            max_buffer_messages=max_buffer_messages,
        )
    yield from _row_chunks(rows, schema, as_float, chunk_size)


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
        return pl.concat(
            [pl.DataFrame(schema=a), pl.DataFrame(schema=b)], how="diagonal_relaxed",
        ).schema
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
    method: str,
) -> tuple[dict[str, pl.DataType], list[str]]:
    """Output schema in row-merge order: anchor, then the other topics.

    Returns the schema and the non-anchor columns widened to Float64.
    Those follow the eager engine's rule: every non-anchor integer or
    float column is Float64, with NaN (never null) where a row has no
    match or the source value is null. Under ``interpolate`` Boolean
    columns are widened too (interpolation yields fractions; boundary
    ``hold`` values are cast to match). Anchor columns keep their dtype.
    """
    out: dict[str, pl.DataType] = {}
    as_float: list[str] = []
    order = [anchor] + [name for name in topic_schemas if name != anchor]
    for name in order:
        topic_schema = topic_schemas[name]
        if topic_schema is None:
            continue
        prefix = name.lstrip("/").replace("/", "_")
        for col, dtype in topic_schema.items():
            if col == "timestamp_ns":
                if name == anchor:
                    out[col] = dtype
                continue
            out_col = _sync_column(prefix, col, out)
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
            if dtype == expected:
                continue
            if dtype.is_integer() or dtype.is_float():
                if col in float_out:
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
    out_of_order: str,
    max_lateness_ns: int,
) -> Iterator[tuple[int, dict]]:
    """Stream rows from a topic's chunks, applying the out-of-order policy.

    Yields (timestamp_ns, row_dict) tuples. The row_dict has columns
    prefixed with ``topic_name__`` (slashes -> underscores) so multiple
    topics can share an output frame without column collisions. Row
    dicts are built lazily, not a chunk's worth at a time.

    Out-of-order policy:
      - "error": raise SyncOutOfOrderError on the first regression.
      - "warn_drop": log + drop regressing samples.
      - "reorder": bounded watermark reorder buffer.
    """
    safe_prefix = topic_name.lstrip("/").replace("/", "_")
    last_ts: int | None = None

    if out_of_order == "reorder":
        # Watermark-style reorder buffer. Keep messages in a min-heap
        # by timestamp; emit anything older than (max_seen - lateness).
        import heapq
        heap: list[tuple[int, dict]] = []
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
                heapq.heappush(heap, (ts, renamed))
                # Emit anything safe to release.
                while heap and heap[0][0] <= max_seen - max_lateness_ns:
                    out_ts, out_row = heapq.heappop(heap)
                    yield out_ts, out_row
        # Drain remaining heap at end of stream.
        while heap:
            out_ts, out_row = heapq.heappop(heap)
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


def _streaming_nearest(
    anchor_name: str,
    anchor_iter: Iterator[tuple[int, dict]],
    non_anchor_iters: dict[str, Iterator[tuple[int, dict]]],
    *,
    tolerance_ns: int,
    max_buffer_messages: int,
) -> Iterator[dict]:
    """Lookahead-window nearest matching.

    Memory bound: O(rate * 2 * tolerance) per topic.

    For each non-anchor topic we maintain a deque of samples whose
    timestamps fall in [anchor - tolerance, anchor + tolerance]. We
    advance each topic forward until the next sample crosses
    (anchor + tolerance), then pick the closest to the anchor.
    """
    # Per-topic state: deque of (ts, row_dict) pairs in time order, plus
    # a single look-ahead "peeked" sample that we couldn't push to the
    # deque yet because it was already past the current window.
    buffers: dict[str, deque[tuple[int, dict]]] = {
        name: deque() for name in non_anchor_iters
    }
    peeked: dict[str, tuple[int, dict] | None] = {
        name: None for name in non_anchor_iters
    }
    exhausted: dict[str, bool] = {name: False for name in non_anchor_iters}

    for anchor_ts, anchor_row in anchor_iter:
        window_lo = anchor_ts - tolerance_ns
        window_hi = anchor_ts + tolerance_ns

        merged = dict(anchor_row)

        for name, it in non_anchor_iters.items():
            buf = buffers[name]

            # Drop stale entries (older than window_lo).
            while buf and buf[0][0] < window_lo:
                buf.popleft()

            # If we have a peeked sample, see if it fits in the window now.
            if peeked[name] is not None:
                pts, prow = peeked[name]
                if pts <= window_hi:
                    buf.append((pts, prow))
                    peeked[name] = None

            # Pull forward until the next sample is past window_hi.
            while peeked[name] is None and not exhausted[name]:
                try:
                    ts, row = next(it)
                except StopIteration:
                    exhausted[name] = True
                    break
                if ts < window_lo:
                    # Already stale relative to the current anchor — drop.
                    continue
                if ts > window_hi:
                    # Past the window — peek and stop.
                    peeked[name] = (ts, row)
                    break
                buf.append((ts, row))
                if len(buf) > max_buffer_messages:
                    raise SyncBufferExceededError(
                        topic_name=name,
                        buffer_size=len(buf),
                        max_buffer_messages=max_buffer_messages,
                    )

            # Pick closest to anchor_ts. Tie-break: prefer the LATER
            # sample, matching eager's `idx if d1 <= d2 else idx - 1`
            # rule. `idx` is the upper bound from np.searchsorted, so
            # equal-distance ties resolve to the later sample.
            best: tuple[int, dict] | None = None
            best_delta = tolerance_ns + 1
            for ts, row in buf:
                delta = abs(ts - anchor_ts)
                if delta < best_delta or (delta == best_delta and best is not None and ts >= best[0]):
                    best = (ts, row)
                    best_delta = delta

            if best is not None:
                # Merge non-anchor columns into the output row. Skip the
                # non-anchor topic's own timestamp_ns to avoid clobbering
                # the anchor's.
                for k, v in best[1].items():
                    if k != "timestamp_ns":
                        merged[k] = v
            # else: no sample within tolerance → no columns added →
            # downstream sees them as null. That matches eager.

        yield merged


def _streaming_sample_and_hold(
    anchor_name: str,
    anchor_iter: Iterator[tuple[int, dict]],
    non_anchor_iters: dict[str, Iterator[tuple[int, dict]]],
    *,
    max_buffer_messages: int,
) -> Iterator[dict]:
    """Use the most recent non-anchor sample at or before each anchor ts."""
    # Per-topic state: most recent sample (ts, row) at or before current
    # anchor, plus a peeked sample that's after.
    held: dict[str, tuple[int, dict] | None] = {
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
            # becomes the new held sample.
            if peeked[name] is not None and peeked[name][0] <= anchor_ts:
                held[name] = peeked[name]
                peeked[name] = None

            # Pull forward until the next sample is > anchor_ts.
            while peeked[name] is None and not exhausted[name]:
                try:
                    ts, row = next(it)
                except StopIteration:
                    exhausted[name] = True
                    break
                if ts <= anchor_ts:
                    held[name] = (ts, row)
                else:
                    peeked[name] = (ts, row)
                    break

            if held[name] is not None:
                for k, v in held[name][1].items():
                    if k != "timestamp_ns":
                        merged[k] = v

        yield merged


def _streaming_interpolate(
    anchor_name: str,
    anchor_iter: Iterator[tuple[int, dict]],
    non_anchor_iters: dict[str, Iterator[tuple[int, dict]]],
    *,
    boundary: str,
    max_buffer_messages: int,
) -> Iterator[dict]:
    """Linear interpolation per anchor timestamp.

    For each anchor row, each non-anchor topic needs a `prev` sample
    at or before the anchor and a `next` sample at or after. Boundary
    policy decides what happens when one is missing.
    """
    prev: dict[str, tuple[int, dict] | None] = {
        name: None for name in non_anchor_iters
    }
    next_: dict[str, tuple[int, dict] | None] = {
        name: None for name in non_anchor_iters
    }
    exhausted: dict[str, bool] = {name: False for name in non_anchor_iters}

    for anchor_ts, anchor_row in anchor_iter:
        # Per-topic merged columns (built locally so we can drop the
        # whole row if boundary=="drop").
        per_topic_cols: dict[str, dict[str, float | None] | None] = {}
        drop_row = False

        for name, it in non_anchor_iters.items():
            # Advance: if next_ is set and <= anchor, slide it into prev
            # and pull a new next_.
            while next_[name] is not None and next_[name][0] <= anchor_ts:
                prev[name] = next_[name]
                next_[name] = None
            while next_[name] is None and not exhausted[name]:
                try:
                    ts, row = next(it)
                except StopIteration:
                    exhausted[name] = True
                    break
                if ts <= anchor_ts:
                    prev[name] = (ts, row)
                else:
                    next_[name] = (ts, row)

            p = prev[name]
            n = next_[name]

            if p is not None and n is not None and n[0] != p[0]:
                # Interpolate every numeric column.
                t0 = p[0]
                t1 = n[0]
                alpha = (anchor_ts - t0) / (t1 - t0)
                interp_cols: dict[str, float | None] = {}
                for k, v0 in p[1].items():
                    if k == "timestamp_ns":
                        continue
                    v1 = n[1].get(k)
                    if isinstance(v0, (int, float)) and isinstance(v1, (int, float)):
                        interp_cols[k] = v0 + (v1 - v0) * alpha
                    else:
                        # Non-numeric — hold the prev value.
                        interp_cols[k] = v0
                per_topic_cols[name] = interp_cols
            else:
                # Boundary case.
                if boundary == "error":
                    pos = (
                        "before_first" if p is None
                        else "after_last" if n is None
                        else "no_data"
                    )
                    raise SyncBoundaryError(
                        topic_name=name,
                        anchor_ts=anchor_ts,
                        position=pos,
                    )
                if boundary == "drop":
                    drop_row = True
                    break
                if boundary == "hold":
                    edge = p if p is not None else n
                    if edge is not None:
                        per_topic_cols[name] = {
                            k: v for k, v in edge[1].items() if k != "timestamp_ns"
                        }
                    else:
                        per_topic_cols[name] = None
                else:  # "null"
                    per_topic_cols[name] = None

        if drop_row:
            continue

        merged = dict(anchor_row)
        for name, cols in per_topic_cols.items():
            if cols is None:
                # Inject NaN/None for the topic's columns. We need to
                # know its column names; pull from prev or next.
                source = prev[name] if prev[name] is not None else next_[name]
                if source is None:
                    continue
                for k in source[1]:
                    if k != "timestamp_ns":
                        merged[k] = None
            else:
                for k, v in cols.items():
                    merged[k] = v
        yield merged

