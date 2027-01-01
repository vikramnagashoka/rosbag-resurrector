"""Streaming aggregations for bounded-memory plot data.

The dashboard plot endpoint can't ``view.to_polars()`` a multi-million
message topic — that defeats the v0.4.0 performance contract. Instead,
it streams ``view.iter_chunks()`` through a single-pass aggregator that
emits a fixed number of representative points regardless of input size.

The chosen aggregator is **bucketed min/max**: divide the requested
time range into N buckets and track each column's lowest and highest
value in each bucket, with the time it happened. Drops, spikes and
clipping all stay visible. Cheaper and more robust than streaming LTTB,
which needs out-of-band area computations.

A chart is only right if those points sit where the values were
recorded. :func:`stream_series` gives every column its own times, so a
falling line falls and a spike stands at its own second, and it returns
the messages as recorded when they fit in ``max_points``.
:func:`stream_bucketed_minmax` gives whole messages instead, for callers
that need rows.

:func:`stream_field_stats` is the other half: mean, sigma, min, max and
count over every message. Statistics are never computed from plot
points, which are picked for being extreme.

With known time bounds, memory depends on the row budget and schema,
independent of chunk count and topic size. Whole-row summaries retain
extra candidate extrema until the last chunk fixes the column count.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Iterable, Iterator, TypeVar

import numpy as np
import polars as pl

from resurrector.core.units import whole_number


# How many of its usual intervals a topic may go without a message before a
# line stops: drawn across, the silence looks like a slow, steady change.
GAP_INTERVALS = 5
SHORTEST_GAP_NS = 100_000_000


def silence_ns(view) -> float | None:
    """How long a TopicView's topic may be silent before its line breaks.
    From its usual interval over the whole bag, or a window around an outage
    would call the outage normal. None when it has no rate."""
    from resurrector.ingest.parser import parse_bag

    usual = parse_bag(view._bag_path).usual_interval_ns(view.name)  # noqa: SLF001
    return silence_from(usual) if usual else None


def silence_from(usual_ns: float) -> float:
    """The shortest silence of a topic with this usual interval, in ns."""
    return max(SHORTEST_GAP_NS, GAP_INTERVALS * usual_ns)


def _broken(
    t: np.ndarray, v: np.ndarray, before: np.ndarray, after: np.ndarray, gap_ns: float | None,
) -> tuple[np.ndarray, np.ndarray]:
    """The line with a NaN point in every silence longer than ``gap_ns``.
    ``before`` and ``after`` are the times of messages that follow each other."""
    silent = np.flatnonzero(after - before > gap_ns) if gap_ns else ()
    if not len(silent):
        return t, v
    middle = before[silent] + (after[silent] - before[silent]) // 2
    at = np.searchsorted(t, middle)
    return np.insert(t, at, middle), np.insert(v, at, np.nan)


def concat_chunks(chunks: Iterable[pl.DataFrame]) -> pl.DataFrame:
    """``chunks`` as one table, with every column any of them has.

    A column whose dtype differs between chunks gets the one that holds
    both, an int then a float being Float64. One case isn't left to polars:
    a uint64 field is Int64 in a chunk of small values and UInt64 in one with
    a value of 2**63 or more. Those stay UInt64 here, or are Float64 with a
    value below 0. polars makes Float64 of any two, which rounds, and from 2.0
    on Int128, which NumPy doesn't have.
    """
    chunks = list(chunks)
    if len(chunks) < 2:
        return chunks[0] if chunks else pl.DataFrame()
    if all(c.schema == chunks[0].schema for c in chunks):
        return pl.concat(chunks)
    whole = {}
    for col in {col for c in chunks for col, dtype in c.schema.items() if dtype == pl.UInt64}:
        parts = [c[col] for c in chunks if col in c.columns]
        if all(part.dtype.is_integer() or part.dtype in (pl.Boolean, pl.Null) for part in parts):
            whole[col] = pl.Float64 if any(map(below_0, parts)) else pl.UInt64
    return pl.concat([c.cast({col: dtype for col, dtype in whole.items() if col in c.columns}) for c in chunks],
                     how="diagonal_relaxed")


def type_of_both(a: pl.DataType, b: pl.DataType, negative: bool) -> pl.DataType | None:
    """The type :func:`concat_chunks` gives a column that is ``a`` in one chunk
    and ``b`` in another, for a table made a chunk at a time. ``negative``: a
    whole number in it was below 0. None for text, a list, ... beside another
    type, which aren't converted, and for two that no type holds."""
    if a == b or b == pl.Null:
        return a
    if a == pl.Null:
        return b
    if not all(t.is_numeric() or t == pl.Boolean for t in (a, b)):
        return None
    if negative and pl.UInt64 in (a, b):
        return pl.Float64()
    try:
        return concat_chunks([pl.DataFrame(schema={"x": t}) for t in (a, b)]).schema["x"]
    except pl.exceptions.SchemaError:  # a Boolean and a Decimal
        return None


def below_0(values: pl.Series) -> bool:
    """Whether a column of whole numbers has one that UInt64 can't hold."""
    return values.dtype.is_signed_integer() and (values.min() or 0) < 0


_T = TypeVar("_T")


def quietly(items: Iterable[_T], failures: dict[str, list] | None = None) -> Iterator[_T]:
    """``items`` of a pass over messages that an earlier pass read too: what
    doesn't decode was reported and counted there, so here in ``failures`` alone."""
    from resurrector.ingest.parser import peeking

    it, done = iter(items), object()
    try:
        while True:
            with peeking(failures):
                item = next(it, done)
            if item is done:
                return
            yield item
    finally:
        with peeking():  # a read that is stopped says what it left out, too
            getattr(it, "close", lambda: None)()


_Table = TypeVar("_Table", pl.DataFrame, pl.LazyFrame)


def for_expression(df: _Table, beside: Iterable[str] = ()) -> _Table:
    """``df`` to run a polars expression on: whole numbers as Int128. In 64
    bits the sum of six clock times is negative, ``0 - 1`` in UInt64 is
    18446744073709551615, and polars says nothing of either. The columns
    ``beside`` are there as they were as well, as :func:`kept_beside` calls them."""
    return df.with_columns(pl.selectors.integer().cast(pl.Int128),
                           *(pl.col(name).alias(kept_beside(name)) for name in beside))


def kept_beside(name: str) -> str:
    return f"{name} (as recorded)"


def fitting(values: pl.Series) -> pl.Series:
    """Int128 values as Int64 or UInt64, which NumPy, Arrow and Pandas have too, where all of them fit."""
    if values.dtype != pl.Int128:
        return values
    low, high = values.min() or 0, values.max() or 0
    if -2**63 <= low and high < 2**63:
        return values.cast(pl.Int64)
    return values.cast(pl.UInt64) if low >= 0 and high < 2**64 else values


def as_floats(values: pl.Series) -> pl.Series:
    """A column of numbers or booleans as Float64 with null for NaN and infinity.

    Raises:
        ValueError: The column holds text, or anything else that isn't a number.
    """
    if not (_plottable(values.dtype) or values.dtype == pl.Null):
        raise ValueError(f"{values.name!r} is {'text' if values.dtype == pl.String else values.dtype}, not numbers")
    values = values.cast(pl.Float64)
    return values if values.is_finite().all() else pl.select(pl.when(values.is_finite()).then(values)).to_series()


def _plottable(dtype: pl.DataType) -> bool:
    return dtype.is_numeric() or dtype == pl.Boolean


def _values(chunk: pl.DataFrame, col: str) -> np.ndarray:
    """A column as float64, NaN where there's no value. Booleans are 0 and 1."""
    return chunk[col].cast(pl.Float64, strict=False).to_numpy()


class _Buckets:
    """Each column's lowest and highest value per time bucket, and when each happened."""

    def __init__(self, time_range: tuple[int, int], num_buckets: int, time_col: str = "timestamp_ns"):
        self.start, end = int(time_range[0]), int(time_range[1])
        self.end = max(end, self.start + 1)
        self.n = num_buckets
        self.width = (self.end - self.start) / num_buckets
        self.time_col = time_col
        # First and last message in each bucket, whatever its columns hold.
        self.first = np.full(num_buckets, np.iinfo(np.int64).max, dtype=np.int64)
        self.last = np.full(num_buckets, np.iinfo(np.int64).min, dtype=np.int64)
        # col -> [low, low's time, high, high's time], one value per bucket
        self.cols: dict[str, list[np.ndarray]] = {}
        # col -> its first and last value in the range, with their times
        self.ends: dict[str, list[tuple[int, float]]] = {}

    def add(self, chunk: pl.DataFrame) -> None:
        if chunk.height == 0:
            return
        ts = chunk[self.time_col].to_numpy()
        inside = (ts >= self.start) & (ts <= self.end)
        if not inside.all():
            chunk, ts = chunk.filter(pl.Series(inside)), ts[inside]
            if not len(ts):
                return
        if (ts[1:] < ts[:-1]).any():
            chunk = chunk.sort(self.time_col, maintain_order=True)
            ts = chunk[self.time_col].to_numpy()

        bucket = np.minimum(((ts - self.start) / self.width).astype(np.int64), self.n - 1)
        # Times ascend, so each bucket is one run of rows: ``begin`` is where
        # the runs start, ``run`` the run each row is in.
        new = np.concatenate(([True], bucket[1:] != bucket[:-1]))
        begin, run = np.flatnonzero(new), np.cumsum(new) - 1
        at = bucket[begin]
        self.first[at] = np.minimum(self.first[at], ts[begin])
        self.last[at] = np.maximum(self.last[at], ts[np.concatenate((begin[1:], [len(ts)])) - 1])

        # Columns are found chunk by chunk: a joint added an hour into the
        # recording isn't in the first chunk.
        for col in chunk.columns:
            if col == self.time_col or not _plottable(chunk.schema[col]):
                continue
            v = _values(chunk, col)
            ok = np.isfinite(v)
            if not ok.any():
                self._state(col)
                continue
            v = np.where(ok, v, np.nan)  # an infinity can't be drawn
            low, low_t, high, high_t = self._state(col)
            self._keep(np.fmin.reduceat(v, begin), v, run, at, ts, low, low_t, np.less)
            self._keep(np.fmax.reduceat(v, begin), v, run, at, ts, high, high_t, np.greater)
            hits = np.flatnonzero(ok)
            head, tail = ((int(ts[i]), float(v[i])) for i in (hits[0], hits[-1]))
            seen = self.ends.get(col)
            self.ends[col] = [head, tail] if seen is None else [
                min(seen[0], head, key=lambda p: p[0]), max(tail, seen[1], key=lambda p: p[0]),
            ]

    def _state(self, col: str) -> list[np.ndarray]:
        if col not in self.cols:
            self.cols[col] = [
                np.full(self.n, np.inf), np.zeros(self.n, dtype=np.int64),
                np.full(self.n, -np.inf), np.zeros(self.n, dtype=np.int64),
            ]
        return self.cols[col]

    @staticmethod
    def _keep(best, v, run, at, ts, kept, kept_t, better) -> None:
        """Fold each run's extreme ``best`` into the bucket's ``kept`` one."""
        rows = np.flatnonzero(v == best[run])  # NaN equals nothing
        runs, first = np.unique(run[rows], return_index=True)
        won = better(best[runs], kept[at[runs]])
        kept[at[runs[won]]] = best[runs[won]]
        kept_t[at[runs[won]]] = ts[rows[first[won]]]

    def _ordered(self, col: str):
        """Buckets with messages, and each one's two extremes, earlier one first.
        NaN where the bucket has no value for ``col``."""
        low, low_t, high, high_t = self._state(col)
        used = np.flatnonzero(self.last >= self.first)
        low, low_t, high, high_t = low[used], low_t[used], high[used], high_t[used]
        none = low > high  # still inf and -inf
        low_first = low_t <= high_t
        a, b = np.where(low_first, low, high), np.where(low_first, high, low)
        a_t, b_t = np.where(low_first, low_t, high_t), np.where(low_first, high_t, low_t)
        a[none] = b[none] = np.nan
        a_t[none] = b_t[none] = self.first[used][none]
        return used, a_t, a, b_t, b

    def series(self, col: str, max_points: int, gap_ns: float | None = None) -> tuple[np.ndarray, np.ndarray]:
        """One column's extremes, plus its endpoints where they fit.
        NaN is a gap. ``gap_ns`` as in :func:`stream_series`."""
        used, a_t, a, b_t, b = self._ordered(col)
        t = np.column_stack((a_t, b_t)).ravel()
        v = np.column_stack((a, b)).ravel()
        if len(t) > 1:
            # One message in a bucket, or a bucket with one value throughout,
            # is one point; so is a run of gaps.
            same = (v[1:] == v[:-1]) & (t[1:] == t[:-1])
            gap = np.isnan(v[1:]) & np.isnan(v[:-1])
            fresh = np.concatenate(([True], ~(same | gap)))
            t, v = t[fresh], v[fresh]
        # A one-point request can only show the earlier extreme. With two
        # or three, endpoints give way to the extremes, as in _peaks.
        t, v = t[:max_points], v[:max_points]
        for i, (at, value) in enumerate(self.ends.get(col, ())):
            if len(t) == max_points:
                break
            k = int(np.searchsorted(t, at, side="right" if i else "left"))
            near = k - i  # the point with this time, if there is one
            if not (0 <= near < len(t) and t[near] == at and v[near] == value):
                t, v = np.insert(t, k, at), np.insert(v, k, value)
        # A silence within one bucket is narrower than a pixel or two.
        return _broken(t, v, self.last[used[:-1]], self.first[used[1:]], gap_ns)


def stream_series(
    chunks: Iterable[pl.DataFrame],
    *,
    max_points: int,
    time_range: tuple[int, int],
    message_count: int,
    time_col: str = "timestamp_ns",
    gap_ns: float | None = None,
) -> dict[str, tuple[np.ndarray, np.ndarray]]:
    """Every numeric column as a line to draw: ``{column: (times_ns, values)}``.

    With at most ``max_points`` messages, the messages as recorded.
    Otherwise at most ``max_points`` points per column: each time bucket's
    lowest and highest value at the times they were recorded, plus the
    column's first and last value where they fit. NaN is a gap: messages without a value
    for the column, or whose value is NaN or infinite. Booleans are 0 and 1.

    Args:
        chunks: DataFrames in time order, e.g. ``view.iter_chunks()``.
            Columns may differ between chunks.
        max_points: Most recorded points per column. With one, the earlier extreme.
        time_range: ``(start_ns, end_ns)``, both ends included. Pass the
            topic's own first and last time: buckets over an empty stretch
            are wasted.
        message_count: Messages the chunks hold.
        time_col: Name of the timestamp column.
        gap_ns: The longest silence a line is drawn across. In a longer one
            every column gets one more point, a NaN. None: draw across all.
    """
    max_points = whole_number("max_points", max_points)
    if message_count <= max_points:
        rows = [c for c in chunks if c.height]
        if not rows:
            return {}
        df = concat_chunks(rows)
        t = df[time_col].to_numpy()
        out = {}
        for col in df.columns:
            if col != time_col and _plottable(df.schema[col]):
                v = _values(df, col)
                out[col] = _broken(t, np.where(np.isfinite(v), v, np.nan), t[:-1], t[1:], gap_ns)
        return out
    buckets = _Buckets(time_range, max(1, (max_points - 2) // 2), time_col)
    for chunk in chunks:
        buckets.add(chunk)
    return {col: buckets.series(col, max_points, gap_ns=gap_ns) for col in buckets.cols}


@dataclass
class FieldStats:
    """Running statistics of one column (Welford, merged chunk by chunk)."""

    count: int = 0       # finite values, the ones the statistics cover
    infinite: int = 0
    base: int = 0        # what the mean counts from: 2**62 + 1 isn't a float64
    offset: float = 0.0
    m2: float = 0.0
    min: float = math.inf  # an int for a column of 64-bit integers
    max: float = -math.inf
    integer_sum: int | None = 0  # None after the first finite float

    @property
    def mean(self) -> float | int:
        """Divide the exact integer sum before rounding large means to whole ticks."""
        if self.count and self.integer_sum is not None:
            # Opposite int64 extremes average -0.5. Converting an absolute
            # 64-bit counter to float can put its mean outside its own range.
            if abs(self.integer_sum) >= 10**15 * self.count:
                from fractions import Fraction

                return round(Fraction(self.integer_sum, self.count))
            return self.integer_sum / self.count
        return self.base + self.offset

    @property
    def std(self) -> float:
        """Population standard deviation (divides by ``count``)."""
        return math.sqrt(self.m2 / self.count) if self.count else math.nan

    def add_integers(self, values: pl.Series) -> None:
        """Fold in 64-bit integers exactly: as steps up from the lowest one."""
        values = values.drop_nulls()
        if len(values):
            if self.integer_sum is not None:
                self.integer_sum += values.cast(pl.Int128).sum()
            low = int(values.min())
            # Wraps around twice and lands right, even over the full range.
            steps = values.to_numpy().astype(np.uint64) - np.uint64(low % 2**64)
            self._add(steps.astype(np.float64), low, (low, int(values.max())))

    def add(self, values: np.ndarray) -> None:
        """Fold in float64 ``values``; NaN is a missing value."""
        self.infinite += int(np.isinf(values).sum())
        values = values[np.isfinite(values)]
        if len(values):
            self.integer_sum = None
            self._add(values, 0, (float(values.min()), float(values.max())))

    def _add(self, values: np.ndarray, base: int, ends: tuple[float, float]) -> None:
        """Fold in finite ``values``, counted from ``base``, with their lowest and highest."""
        if not self.count:
            self.base = base
        n, mean = len(values), float(values.mean())
        total, delta = self.count + n, (base - self.base) + (mean - self.offset)
        self.m2 += float(((values - mean) ** 2).sum()) + delta * delta * self.count * n / total
        self.offset += delta * n / total
        self.count = total
        self.min = min(self.min, ends[0])
        self.max = max(self.max, ends[1])


def stream_field_stats(
    chunks: Iterable[pl.DataFrame], *, time_col: str = "timestamp_ns",
) -> tuple[int, dict[str, FieldStats]]:
    """Count, mean, sigma, min and max of every numeric column, over every message.

    One pass; memory is one chunk plus a few numbers per column.

    Returns:
        ``(messages, {column: FieldStats})``. A message without a value for
        a column (or with NaN) isn't in that column's ``count``.
    """
    messages = 0
    stats: dict[str, FieldStats] = {}
    for chunk in chunks:
        messages += chunk.height
        for col in chunk.columns:
            if col != time_col and _plottable(chunk.schema[col]):
                field = stats.setdefault(col, FieldStats())
                if chunk.schema[col] in (pl.Int64, pl.UInt64):
                    field.add_integers(chunk[col])
                else:
                    field.add(_values(chunk, col))
    return messages, stats


def stream_bucketed_minmax(
    chunks: Iterable[pl.DataFrame],
    *,
    time_col: str = "timestamp_ns",
    value_cols: list[str] | None = None,
    num_buckets: int | None = None,
    max_points: int | None = None,
    time_range: tuple[int, int] | None = None,
) -> pl.DataFrame:
    """The messages that hold every column's lowest and highest values, as one table.

    At most ``max_points`` (or ``2 * num_buckets``) rows, in time order. A row is a message: all
    of its values were recorded at its time. All messages are there when they
    fit. Otherwise we keep the endpoints when space permits and of each time bucket the
    ones with a column's lowest or highest value; with several columns, which
    peak at different times, the buckets are wider. :func:`stream_series`
    has more detail per column, each with its own times.

    Args:
        chunks: iterator of DataFrames, each containing the time column.
            Empty chunks are skipped, and columns may differ between them.
        time_col: name of the timestamp column. Defaults to
            ``"timestamp_ns"``.
        value_cols: list of value columns to track. If ``None``, every
            numeric (or boolean) column found in any chunk is used.
        num_buckets: half of the most rows to return. Must be >= 1.
        max_points: exact row budget instead of num_buckets, including odd budgets.
        time_range: optional (start_ns, end_ns) bounds. If provided,
            buckets span this range exactly; values outside the range
            are dropped. If None, the range is taken from the first and
            last timestamps observed across the stream — meaning we
            need a peek-ahead pass that holds every chunk. To avoid that,
            callers that know the bag's bounds should pass them in.

    Returns:
        Polars DataFrame with columns ``[time_col, *value_cols]``, the values
        as Float64 (booleans are 0 and 1). NaN where a message has no value
        for the column, or an infinite one. Empty input gives an empty frame
        with the schema preserved.

    Raises:
        ValueError: unless given one positive budget.
    """
    if num_buckets is not None and max_points is not None:
        raise ValueError("Give either num_buckets or max_points")
    most = (2 * whole_number("num_buckets", num_buckets) if max_points is None
            else whole_number("max_points", max_points))

    if time_range is None:
        chunks = [c for c in chunks if c.height]
        if not chunks:
            return pl.DataFrame({time_col: [], **{c: [] for c in (value_cols or [])}})
        time_range = (
            min(int(c[time_col].min()) for c in chunks), max(int(c[time_col].max()) for c in chunks),
        )

    start, end = int(time_range[0]), max(int(time_range[1]), int(time_range[0]) + 1)
    kept, retained = None, 0
    for chunk in chunks:
        cols = [c for c in (value_cols or chunk.columns)
                if c != time_col and c in chunk.columns and _plottable(chunk.schema[c])]
        chunk = chunk.lazy().filter(pl.col(time_col).is_between(start, end)).select(
            time_col, *(pl.col(c).cast(pl.Float64) for c in cols)).collect()
        if chunk.height:
            kept = chunk if kept is None else concat_chunks([kept, chunk])
            if kept.height > retained + 4 * most:
                kept = _peaks(kept, time_col, start, end, most, interim=True)
                retained = kept.height
    if kept is None:
        return pl.DataFrame(schema={time_col: pl.Int64, **{c: pl.Float64 for c in value_cols or []}})
    kept = kept.with_columns(pl.lit(None, pl.Float64).alias(c) for c in value_cols or [] if c not in kept.columns)
    # After an interim pass the remaining rows are candidates. Apply the
    # final grid even if the candidates happen to fit in the budget.
    if retained or kept.height > most:
        kept = _peaks(kept, time_col, start, end, most)
    else:
        kept = kept.sort(time_col, maintain_order=True)
    if kept.height > most:  # more columns than there are rows to give
        kept = kept[np.linspace(0, kept.height - 1, most).astype(np.int64)]
    values = pl.selectors.exclude(time_col)
    return kept.with_columns(pl.when(values.is_finite()).then(values).otherwise(math.nan))


def _peak_edges(most: int, columns: int, interim: bool) -> np.ndarray:
    """Time fractions separating buckets. Two extrema per field plus endpoints.

    A new joint may first appear in the last chunk. Three buckets can then
    become two, splitting the middle bucket. Until the schema is final, cut
    at the union of possible boundaries so neither half loses its extrema.
    There are at most sum(floor(pairs/k)) such cuts, independent of bag size.
    """
    pairs = max(1, (most - 2) // 2)
    fields = max(1, columns)
    if interim and fields < pairs:
        counts = np.unique(pairs // np.arange(fields, pairs + 1))
        return np.unique(np.concatenate([np.arange(1, n) / n for n in counts]))
    count = max(1, pairs // fields)
    return np.arange(1, count) / count


def _peaks(df: pl.DataFrame, time_col: str, start: int, end: int, most: int, *, interim: bool = False) -> pl.DataFrame:
    """Select whole messages containing each bucket's extrema in time order."""
    df = df.sort(time_col, maintain_order=True)
    cols = [c for c in df.columns if c != time_col]
    edges = _peak_edges(most, len(cols), interim)
    ts = df[time_col].to_numpy()
    bucket = np.searchsorted(edges, (ts - start) / (end - start), side="right")
    begin = np.flatnonzero(np.concatenate(([True], bucket[1:] != bucket[:-1])))
    run = np.repeat(np.arange(len(begin)), np.diff(np.append(begin, len(ts))))
    pick = np.zeros(len(ts), dtype=bool)
    for col in cols:
        v = _values(df, col)
        v = np.where(np.isfinite(v), v, np.nan)
        for extreme in (np.fmin, np.fmax):
            rows = np.flatnonzero(v == extreme.reduceat(v, begin)[run])  # NaN equals nothing
            pick[rows[np.unique(run[rows], return_index=True)[1]]] = True
    # With two or three points an endpoint must sometimes yield to a spike.
    remaining = most - np.count_nonzero(pick)
    for i in (0, -1):
        if not pick[i] and (interim or remaining > 0):
            pick[i] = True
            remaining -= 1
    empty = np.setdiff1d(np.arange(len(begin)), run[pick])  # messages without a value: a gap in the lines
    pick[begin[empty]] = True
    return df.filter(pl.Series(pick))


def series_of_view(
    view, *, max_points: int, bag_start_ns: int, bag_end_ns: int, chunk_size: int = 50_000,
) -> dict[str, tuple[np.ndarray, np.ndarray]]:
    """:func:`stream_series` of a TopicView, over the time it has messages
    for, with a break where the topic was silent (:func:`silence_ns`)."""
    return stream_series(
        view.iter_chunks(chunk_size=chunk_size), max_points=max_points,
        time_range=view_range(view, bag_start_ns, bag_end_ns), message_count=view.message_count,
        gap_ns=silence_ns(view),
    )


def view_range(view, bag_start_ns: int, bag_end_ns: int) -> tuple[int, int]:
    """First and last message time of the view, or its time range where the
    bag's summary doesn't say."""
    info = view._info  # noqa: SLF001
    if info.first_time_ns is not None and info.last_time_ns is not None:
        return int(info.first_time_ns), int(info.last_time_ns)
    start = view._start_time_ns if view._start_time_ns is not None else bag_start_ns  # noqa: SLF001
    end = view._end_time_ns if view._end_time_ns is not None else bag_end_ns  # noqa: SLF001
    return int(start), int(end)


def stream_bucketed_minmax_from_view(
    view,
    *,
    num_buckets: int | None = None,
    max_points: int | None = None,
    bag_start_ns: int,
    bag_end_ns: int,
    chunk_size: int = 50_000,
) -> pl.DataFrame:
    """Convenience wrapper for a TopicView.

    Pulls the time range from the topic's first and last message, or the
    parent bag's (passed in by the caller). Streams
    ``view.iter_chunks(chunk_size)`` through ``stream_bucketed_minmax``.
    Saves dashboard endpoints from re-implementing the wiring at every
    callsite.
    """
    return stream_bucketed_minmax(
        view.iter_chunks(chunk_size=chunk_size),
        num_buckets=num_buckets,
        max_points=max_points,
        time_range=view_range(view, bag_start_ns, bag_end_ns),
    )
