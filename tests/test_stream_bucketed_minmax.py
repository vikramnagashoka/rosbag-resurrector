"""Tests for the bucketed min/max streaming aggregator.

The aggregator replaces eager view.to_polars() + LTTB downsampling on
the dashboard plot endpoint. It must:
- Produce a bounded number of points (~ 2 * num_buckets per column).
- Preserve the visual envelope of the input (global min and max land
  in the output).
- Handle empty inputs and out-of-range timestamps.
- Cope with cross-chunk schema drift gracefully.
"""

from __future__ import annotations

import math
import statistics

import numpy as np
import polars as pl
import pytest

from resurrector.core.streaming import (
    stream_bucketed_minmax, stream_field_stats, stream_series,
)


def _synth_chunks(n_total: int, n_chunks: int, value_fn) -> list[pl.DataFrame]:
    """Build n_chunks DataFrames each with ~n_total/n_chunks rows.

    timestamp_ns is monotonically increasing 1, 2, 3, .... value_fn(i)
    produces the value column.
    """
    rows_per_chunk = math.ceil(n_total / n_chunks)
    chunks = []
    for c in range(n_chunks):
        lo = c * rows_per_chunk
        hi = min(lo + rows_per_chunk, n_total)
        if lo >= hi:
            break
        ts = list(range(lo, hi))
        vals = [value_fn(i) for i in ts]
        chunks.append(pl.DataFrame({"timestamp_ns": ts, "v": vals}))
    return chunks


class TestBucketedMinmax:
    def test_late_fields_cannot_erase_extrema_across_the_final_bucket_boundary(self):
        first = pl.DataFrame({
            "timestamp_ns": range(500), "left": [int(t in (210, 350)) for t in range(500)],
            "a": 0, "b": 0,
        })
        last = pl.DataFrame({"timestamp_ns": [600], "left": [0], "right": [1]})
        together = pl.concat([first, last], how="diagonal")
        for chunks in ([together], [first, last], [*_chunks(first, 37), last]):
            rows = stream_bucketed_minmax(chunks, num_buckets=10, time_range=(0, 600))
            assert rows.filter(pl.col("left") == 1)["timestamp_ns"].to_list() == [210, 350]
            assert rows.height <= 20

    def test_flat_trace_does_not_return_leftover_intermediate_points(self):
        df = pl.DataFrame({"timestamp_ns": range(61), "x": [1] * 61})
        for size in (7, 61):
            rows = stream_bucketed_minmax(df.iter_slices(size), num_buckets=6, time_range=(0, 60))
            assert rows["timestamp_ns"].to_list() == [0, 12, 24, 36, 48, 60]

    def test_a_small_budget_gives_priority_to_measured_extremes(self):
        samples = pl.DataFrame({"timestamp_ns": range(5), "force": [0, 8, 0, -4, 0]})
        for budget in (2, 3):
            rows = stream_bucketed_minmax([samples], max_points=budget)
            assert rows.height == budget
            assert rows["force"].min() == -4 and rows["force"].max() == 8

    def test_output_size_bounded_by_buckets(self):
        chunks = _synth_chunks(10_000, n_chunks=20, value_fn=lambda i: float(i))
        out = stream_bucketed_minmax(
            chunks, num_buckets=50, time_range=(0, 9999),
        )
        # At most 2 points per bucket — but min and max can coincide
        # at the same timestamp (boundary), so the bound is loose.
        assert out.height <= 2 * 50
        assert out.height > 0
        # Output must be sorted by time.
        ts = out["timestamp_ns"].to_list()
        assert ts == sorted(ts)

    def test_global_min_and_max_preserved(self):
        # Inject a clear spike at t=5000 and a dip at t=8000.
        def vfn(i):
            if i == 5000:
                return 999.0
            if i == 8000:
                return -999.0
            return float(i % 10)
        chunks = _synth_chunks(10_000, n_chunks=20, value_fn=vfn)
        out = stream_bucketed_minmax(
            chunks, num_buckets=20, time_range=(0, 9999),
        )
        assert out["v"].max() == 999.0
        assert out["v"].min() == -999.0

    def test_single_bucket_returns_global_extremes(self):
        chunks = _synth_chunks(1000, n_chunks=4, value_fn=lambda i: float(i))
        out = stream_bucketed_minmax(
            chunks, num_buckets=1, time_range=(0, 999),
        )
        # 1 bucket -> at most 2 points (min and max)
        assert out.height <= 2
        assert out["v"].max() == 999.0
        assert out["v"].min() == 0.0

    def test_empty_chunks_return_empty_frame(self):
        out = stream_bucketed_minmax(
            iter([]), num_buckets=10, value_cols=["v"],
        )
        assert out.height == 0
        # Schema preserved when value_cols is supplied.
        assert "timestamp_ns" in out.columns
        assert "v" in out.columns

    def test_out_of_range_rows_dropped(self):
        # Bag spans ts 0-9999 but we request range 1000-2000.
        chunks = _synth_chunks(10_000, n_chunks=4, value_fn=lambda i: float(i))
        out = stream_bucketed_minmax(
            chunks, num_buckets=10, time_range=(1000, 2000),
        )
        # Every output ts must be inside [1000, 2000].
        ts_arr = out["timestamp_ns"].to_numpy()
        assert (ts_arr >= 1000).all()
        assert (ts_arr <= 2000).all()
        assert out["v"].max() <= 2000.0
        assert out["v"].min() >= 1000.0

    def test_schema_drift_tolerated(self):
        # First chunk has columns v + extra; second chunk only has v.
        c1 = pl.DataFrame({"timestamp_ns": [0, 1, 2], "v": [1.0, 2.0, 3.0], "extra": [0, 0, 0]})
        c2 = pl.DataFrame({"timestamp_ns": [3, 4, 5], "v": [4.0, 5.0, 6.0]})
        out = stream_bucketed_minmax(
            [c1, c2], num_buckets=2, value_cols=["v"], time_range=(0, 5),
        )
        assert out["v"].min() == 1.0
        assert out["v"].max() == 6.0

    def test_value_col_auto_detect(self):
        c = pl.DataFrame({"timestamp_ns": [0, 1, 2, 3], "a": [1.0, 2.0, 3.0, 4.0]})
        out = stream_bucketed_minmax(
            [c], num_buckets=1, time_range=(0, 3),
        )
        # Auto-detected the numeric "a" column.
        assert "a" in out.columns
        assert out["a"].max() == 4.0

    def test_invalid_num_buckets_raises(self):
        with pytest.raises(ValueError):
            stream_bucketed_minmax(iter([]), num_buckets=0)

    def test_memory_bound_independent_of_input_size(self):
        """Smoke test: feeding 100k rows uses the same state as 10k rows."""
        # Not a memory measurement — just verifies output size doesn't
        # scale with input.
        chunks_small = _synth_chunks(10_000, n_chunks=10, value_fn=lambda i: float(i))
        chunks_big = _synth_chunks(100_000, n_chunks=100, value_fn=lambda i: float(i))
        small = stream_bucketed_minmax(chunks_small, num_buckets=50, time_range=(0, 9999))
        big = stream_bucketed_minmax(chunks_big, num_buckets=50, time_range=(0, 99999))
        # Both bounded by 2 * num_buckets
        assert small.height <= 100
        assert big.height <= 100


def _chunks(df: pl.DataFrame, rows: int) -> list[pl.DataFrame]:
    return [df[i:i + rows] for i in range(0, df.height, rows)]


class TestTrueTimes:
    """Points sit where their values were recorded."""

    def _random_walk(self) -> pl.DataFrame:
        rng = np.random.default_rng(3)
        n = 20_000
        return pl.DataFrame({
            "timestamp_ns": np.cumsum(rng.integers(1, 2_000_000, n)) + 1_700_000_000_000_000_000,
            "a": np.cumsum(rng.normal(size=n)), "b": -np.arange(n, dtype=float),
        })

    @pytest.mark.parametrize("chunk_rows", [1, 77, 5_000, 20_000])
    def test_series_points_are_recorded_ones(self, chunk_rows):
        # Would catch: extremes put at bucket edges, or lost between chunks.
        df = self._random_walk()
        if chunk_rows == 1:
            df = df[:600]
        ts = df["timestamp_ns"]
        got = stream_series(
            _chunks(df, chunk_rows), max_points=200, message_count=df.height,
            time_range=(ts[0], ts[-1]),
        )
        for col in ("a", "b"):
            t, v = got[col]
            recorded = dict(zip(ts.to_list(), df[col].to_list()))
            assert len(t) <= 200 and (np.diff(t) > 0).all()
            assert [recorded[x] for x in t.tolist()] == v.tolist()
            assert (t[0], t[-1]) == (ts[0], ts[-1])
            assert (v.min(), v.max()) == (df[col].min(), df[col].max())
        assert (np.diff(got["b"][1]) < 0).all()  # a falling line falls

    def test_a_message_alone_in_its_bucket_is_drawn(self):
        """Would catch: a lone spike between two busy stretches left out of the plot."""
        df = pl.DataFrame({"timestamp_ns": [*range(1000), 5000, *range(9000, 10_000)],
                           "x": [0.0] * 1000 + [7.0] + [0.0] * 1000})
        t, v = stream_series(_chunks(df, 300), max_points=100, message_count=df.height, time_range=(0, 9999))["x"]
        assert (t[v == 7.0].tolist(), len(t) <= 100) == ([5000], True)
        table = stream_bucketed_minmax(_chunks(df, 300), num_buckets=50, time_range=(0, 9999))
        assert table.filter(pl.col("x") == 7.0)["timestamp_ns"].to_list() == [5000]

    def test_table_keeps_each_columns_order(self):
        # Would catch: every bucket's lows on one row and highs on the next,
        # which draws a falling column as a sawtooth.
        df = self._random_walk()
        ts = df["timestamp_ns"]
        out = stream_bucketed_minmax(_chunks(df, 3_000), num_buckets=50, time_range=(ts[0], ts[-1]))
        assert (np.diff(out["b"].to_numpy()) < 0).all()
        assert out["timestamp_ns"].is_sorted() and out.height <= 100

    def test_late_column_and_gaps(self):
        chunks = [
            pl.DataFrame({"timestamp_ns": [0, 1, 2, 3], "x": [1.0, None, float("nan"), 4.0]}),
            pl.DataFrame({"timestamp_ns": [4, 5], "x": [5.0, float("inf")], "late": [True, False]}),
        ]
        got = stream_series(chunks, max_points=10, time_range=(0, 5), message_count=6)
        assert np.isnan(got["x"][1]).tolist() == [False, True, True, False, False, True]
        assert np.isnan(got["late"][1]).tolist() == [True] * 4 + [False, False]
        assert got["late"][1][-2:].tolist() == [1.0, 0.0]
        few = stream_series(chunks, max_points=4, time_range=(0, 5), message_count=6)
        assert few["late"][0].tolist()[-1] == 5 and few["x"][1][~np.isnan(few["x"][1])].max() == 5.0
        asked = stream_bucketed_minmax(chunks, num_buckets=6, time_range=(0, 5), value_cols=["late"])
        assert asked["late"].drop_nans().to_list() == [1.0, 0.0]


class TestSilences:
    """A plot drew a straight line across 1.5 s without messages."""

    @staticmethod
    def _df(n=2_000, hole=(800, 1_100)):
        keep = [i for i in range(n) if not hole[0] <= i < hole[1]]
        return pl.DataFrame({"timestamp_ns": [i * 5_000_000 for i in keep], "x": [float(i) for i in keep]})

    @pytest.mark.parametrize("max_points", [5_000, 200, 20])
    def test_the_line_breaks_once_in_the_middle(self, max_points):
        df = self._df()
        ts = df["timestamp_ns"]
        got = {gap: stream_series(_chunks(df, 300), max_points=max_points, message_count=df.height,
                                  time_range=(ts[0], ts[-1]), gap_ns=gap) for gap in (None, 1e8, 2e9)}
        t, v = got[1e8]["x"]
        assert (np.diff(t) > 0).all() and np.flatnonzero(np.isnan(v)).size == 1
        at = int(np.flatnonzero(np.isnan(v))[0])
        assert t[at] == (799 + 1_100) * 5_000_000 // 2
        whole_t, whole_v = got[None]["x"]
        assert np.delete(t, at).tolist() == whole_t.tolist() and np.delete(v, at).tolist() == whole_v.tolist()
        assert got[2e9]["x"][0].tolist() == whole_t.tolist()  # 1.5 s is under 2 s

    def test_the_rate_is_the_whole_topics(self, tmp_path):
        # Would catch: a window that is mostly outage calling it the usual interval.
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.cross_bag import difference_of_bags
        from resurrector.core.streaming import series_of_view
        from tests.fixtures.typed_bag import FLOAT, write_typed_bag

        def bag(name, ats):
            return write_typed_bag(tmp_path / name, {"/x": FLOAT}, [(t, "/x", {"data": 1.0}) for t in ats])

        every = range(0, 10_000_000_000, 5_000_000)
        gap = bag("gap.mcap", [t for t in every if not 4_000_000_000 <= t < 5_500_000_000])
        bf = BagFrame(gap)
        ends = {"bag_start_ns": bf.metadata.start_time_ns, "bag_end_ns": bf.metadata.end_time_ns}
        for view in (bf["/x"], bf.time_slice(3.99, 5.51)["/x"]):
            assert np.isnan(series_of_view(view, max_points=1_000, **ends)["data"][1]).sum() == 1
        whole = bag("whole.mcap", every)
        for pair in ((gap, whole), (whole, gap)):
            t, v = difference_of_bags(*pair, "/x", "data", max_points=400)
            assert np.isnan(v).any() and not ((t > 4.01) & (t < 5.49) & np.isfinite(v)).any()
        # Both silent at once: nothing to subtract, and no line across.
        t, v = difference_of_bags(gap, gap, "/x", "data", max_points=400)
        assert np.isnan(v[(t > 4.01) & (t < 5.49)]).all() and np.isnan(v).sum() == 1


class TestFieldStats:
    @pytest.mark.parametrize("rows", [1, 13, 4_000])
    def test_matches_polars(self, rows):
        # Would catch: per-chunk means averaged without their counts.
        rng = np.random.default_rng(5)
        n = 400 if rows == 1 else 4_000
        df = pl.DataFrame({
            "timestamp_ns": np.arange(n), "v": rng.normal(1e6, 3.0, n),
            "flag": rng.random(n) > 0.5, "text": ["x"] * n,
        })
        messages, stats = stream_field_stats(_chunks(df, rows))
        assert messages == n and set(stats) == {"v", "flag"}
        v = stats["v"]
        assert (v.count, v.min, v.max) == (n, df["v"].min(), df["v"].max())
        assert v.mean == pytest.approx(df["v"].mean(), rel=1e-12)
        assert v.std == pytest.approx(df["v"].std(ddof=0), rel=1e-6)
        assert stats["flag"].mean == pytest.approx(df["flag"].mean())

    @pytest.mark.parametrize("base, dtype", [
        (2**62, pl.Int64), (-(2**63), pl.Int64), (2**64 - 5_000, pl.UInt64), (-500, pl.Int64)])
    def test_integers_past_float64_are_exact(self, base, dtype):
        # Would catch: a sigma of 733 for values whose sigma is 289, because
        # float64 only holds every 1,024th integer near 2**62.
        steps = np.random.default_rng(5).integers(0, 1001, 4_000).tolist()
        df = pl.DataFrame({"timestamp_ns": np.arange(4_000),
                           "v": pl.Series([base + s for s in steps], dtype=dtype)})
        _, stats = stream_field_stats(_chunks(df, 13))
        v = stats["v"]
        assert v.std == pytest.approx(statistics.pstdev(steps), rel=1e-9)
        assert v.mean == pytest.approx(base + statistics.fmean(steps), rel=1e-15)
        assert (str(v.min), str(v.max)) == (str(base + min(steps)), str(base + max(steps)))  # ints, not floats

    def test_the_whole_integer_range(self):
        df = pl.DataFrame({"timestamp_ns": [0, 1, 2], "v": [-(2**63), None, 2**63 - 1]})
        v = stream_field_stats([df])[1]["v"]
        assert (v.count, v.std, v.min, v.max) == (2, 2.0**63, -(2**63), 2**63 - 1)
        assert v.mean == -0.5

    @pytest.mark.parametrize("rows", [1, 2, 16])
    def test_counter_mean_within_the_readings(self, rows):
        df = pl.DataFrame({"ticks": pl.Series([2**60 + i for i in range(144, 160)], dtype=pl.UInt64)})
        ticks = stream_field_stats(_chunks(df, rows))[1]["ticks"]
        assert ticks.min <= ticks.mean <= ticks.max
        assert ticks.mean == 2**60 + 152

    def test_missing_and_infinite_values_are_left_out(self):
        df = pl.DataFrame({"timestamp_ns": range(5), "v": [1.0, None, float("nan"), float("inf"), 3.0]})
        messages, stats = stream_field_stats([df])
        v = stats["v"]
        assert (messages, v.count, v.infinite, v.mean, v.std) == (5, 2, 1, 2.0, 1.0)
        _, empty = stream_field_stats([df[1:3]])
        assert empty["v"].count == 0 and math.isnan(empty["v"].std)
