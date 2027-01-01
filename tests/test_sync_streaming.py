"""Streaming sync engine — equivalence and contract tests.

Spec source: tests/fixtures/sync_fixtures.py builds 9 timing-pathology
fixtures plus a memory-regression scenario. For each fixture we assert
streaming engine output matches eager engine output (with the most-
permissive streaming config: out_of_order='reorder', boundary='null').

Documented divergence cases are tested separately — sync with
out_of_order='error' must raise on the out-of-order fixture, etc.
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import (
    SyncBoundaryError,
    SyncBufferExceededError,
    SyncOutOfOrderError,
)
from resurrector.core.sync import synchronize
from tests.fixtures.sync_fixtures import (
    ALL_FIXTURE_BUILDERS,
    bursty_fast,
    fast_vs_slow,
    missing_before_first,
    topic_stops_halfway,
)


@pytest.fixture(scope="session")
def sync_fixtures_dir():
    """Build all sync fixtures once per session."""
    with tempfile.TemporaryDirectory() as d:
        out = Path(d)
        for builder in ALL_FIXTURE_BUILDERS:
            builder(out)
        yield out


def _topic_views(bag_path: Path):
    bf = BagFrame(bag_path)
    return {
        "/joint_states": bf["/joint_states"],
        "/imu/data": bf["/imu/data"],
    }


def _frames_equivalent(a: pl.DataFrame, b: pl.DataFrame) -> bool:
    """Compare two sync frames for equivalence.

    NaN == NaN treated as True. Tolerates float drift up to 1e-9.
    """
    if a.height != b.height:
        return False
    if set(a.columns) != set(b.columns):
        return False
    for col in a.columns:
        ac = a[col]
        bc = b[col]
        # Cast both to consistent dtypes for comparison.
        if ac.dtype.is_numeric() and bc.dtype.is_numeric():
            an = ac.to_numpy().astype(float)
            bn = bc.to_numpy().astype(float)
            import numpy as np
            both_nan = np.isnan(an) & np.isnan(bn)
            close = np.isclose(an, bn, equal_nan=False, rtol=1e-9, atol=1e-9)
            if not (both_nan | close).all():
                return False
        else:
            if ac.to_list() != bc.to_list():
                return False
    return True


# ---------------------------------------------------------------------------
# Equivalence: streaming with permissive config matches eager on every
# pathology fixture.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("builder", ALL_FIXTURE_BUILDERS, ids=lambda b: b.__name__)
def test_nearest_streaming_matches_eager(builder, sync_fixtures_dir):
    """Streaming nearest with permissive config == eager nearest."""
    fixture = builder(sync_fixtures_dir)
    eager = synchronize(
        _topic_views(fixture.path),
        method="nearest",
        tolerance_ms=50.0,
        anchor="/joint_states",
        engine="eager",
    )
    streaming = synchronize(
        _topic_views(fixture.path),
        method="nearest",
        tolerance_ms=50.0,
        anchor="/joint_states",
        engine="streaming",
        out_of_order="reorder",
        max_lateness_ms=100.0,
    )
    assert _frames_equivalent(eager, streaming), (
        f"{builder.__name__}: streaming != eager\n"
        f"eager:\n{eager}\n\nstreaming:\n{streaming}"
    )


def test_sample_and_hold_streaming_matches_eager(sync_fixtures_dir):
    """Streaming sample_and_hold matches eager on a representative bag."""
    fixture = topic_stops_halfway(sync_fixtures_dir)
    eager = synchronize(
        _topic_views(fixture.path),
        method="sample_and_hold",
        anchor="/joint_states",
        engine="eager",
    )
    streaming = synchronize(
        _topic_views(fixture.path),
        method="sample_and_hold",
        anchor="/joint_states",
        engine="streaming",
        out_of_order="reorder",
        max_lateness_ms=100.0,
    )
    assert _frames_equivalent(eager, streaming), (
        f"streaming != eager\neager:\n{eager}\n\nstreaming:\n{streaming}"
    )


# ---------------------------------------------------------------------------
# Documented divergence: stricter streaming configs deliberately raise.
# ---------------------------------------------------------------------------


def test_out_of_order_error_raises_at_row_iter():
    """The MCAP reader returns time-sorted messages, so the out-of-order
    fixture loses its regressions before the sync engine sees them.
    Test the policy directly at the _row_iter helper that owns it.
    """
    from resurrector.core.sync import _row_iter

    class FakeView:
        """Minimal stand-in that yields chunks with non-monotonic timestamps."""
        def iter_chunks(self):
            # Two chunks: 1st with ts=0,10,20; 2nd with ts=15 (regression!).
            yield pl.DataFrame({"timestamp_ns": [0, 10, 20], "x": [1.0, 2.0, 3.0]})
            yield pl.DataFrame({"timestamp_ns": [15], "x": [4.0]})

    with pytest.raises(SyncOutOfOrderError) as exc:
        list(_row_iter(
            FakeView(), "/fake",
            out_of_order="error", max_lateness_ns=0,
        ))
    assert exc.value.topic_name == "/fake"
    assert exc.value.prev_ts == 20
    assert exc.value.regressing_ts == 15


def test_out_of_order_warn_drop_at_row_iter():
    """warn_drop silently skips regressing samples."""
    from resurrector.core.sync import _row_iter

    class FakeView:
        def iter_chunks(self):
            yield pl.DataFrame({"timestamp_ns": [0, 10, 20], "x": [1.0, 2.0, 3.0]})
            yield pl.DataFrame({"timestamp_ns": [15], "x": [4.0]})

    out = list(_row_iter(
        FakeView(), "/fake",
        out_of_order="warn_drop", max_lateness_ns=0,
    ))
    # Regression at ts=15 dropped; 3 rows remain.
    assert len(out) == 3
    assert [t for t, _ in out] == [0, 10, 20]


@pytest.mark.parametrize("tolerance_ms", [200.0, float("inf")])
def test_a_burst_around_a_row_needs_no_buffer(sync_fixtures_dir, tolerance_ms):
    """Would catch: every sample within the tolerance held for one row, so
    that 10,000 of them, or no limit at all, stopped the sync."""
    views = _topic_views(bursty_fast(sync_fixtures_dir).path)
    eager, streaming = (synchronize(views, tolerance_ms=tolerance_ms, anchor="/joint_states", engine=engine,
                                    max_buffer_messages=1) for engine in ("eager", "streaming"))
    assert_frame_equal(eager, streaming)
    assert not streaming["imu_data__linear_acceleration.x"].is_nan().any()


def test_interpolate_boundary_null_default(sync_fixtures_dir):
    """boundary='null' (default) emits a missing value for unmatched
    edges: NaN, since the column is numeric.

    Setup: anchors at 0,100,200,300,400 ms; IMU at 200,300,400 ms.
    - Anchors 0, 100: before the first IMU sample → missing.
    - Anchors 200, 300, 400: at a sample's exact time → that sample. The
      last one used to be missing here and present on the eager engine.
    """
    fixture = missing_before_first(sync_fixtures_dir)
    result = synchronize(
        _topic_views(fixture.path),
        method="interpolate",
        anchor="/joint_states",
        engine="streaming",
        out_of_order="reorder",
        max_lateness_ms=100.0,
        boundary="null",
    )
    assert result.height == 5
    imu_col = [c for c in result.columns if "imu_data__linear_acceleration.x" == c][0]
    values = result[imu_col]
    assert values.null_count() == 0
    assert values.is_nan().to_list() == [True, True, False, False, False]


def test_interpolate_boundary_drop(sync_fixtures_dir):
    """boundary='drop' skips anchor rows outside a topic's samples.

    Same setup as the null test: the first two rows go.
    """
    fixture = missing_before_first(sync_fixtures_dir)
    result = synchronize(
        _topic_views(fixture.path),
        method="interpolate",
        anchor="/joint_states",
        engine="streaming",
        out_of_order="reorder",
        max_lateness_ms=100.0,
        boundary="drop",
    )
    assert result.height == 3


def test_interpolate_boundary_error(sync_fixtures_dir):
    """boundary='error' raises SyncBoundaryError on missing brackets."""
    fixture = missing_before_first(sync_fixtures_dir)
    with pytest.raises(SyncBoundaryError) as exc:
        synchronize(
            _topic_views(fixture.path),
            method="interpolate",
            anchor="/joint_states",
            engine="streaming",
            out_of_order="reorder",
            max_lateness_ms=100.0,
            boundary="error",
        )
    assert exc.value.topic_name == "/imu/data"
    assert exc.value.position == "before_first"


# ---------------------------------------------------------------------------
# Engine="auto" routing.
# ---------------------------------------------------------------------------


def test_auto_picks_eager_for_small_topics(sync_fixtures_dir, monkeypatch):
    """With default threshold (1M), the small fixture topics route to eager."""
    fixture = fast_vs_slow(sync_fixtures_dir)
    # We can't easily spy on private functions — instead, verify that the
    # auto-selected engine produces equivalent output to explicit eager.
    auto = synchronize(
        _topic_views(fixture.path),
        method="nearest",
        anchor="/joint_states",
        engine="auto",
    )
    eager = synchronize(
        _topic_views(fixture.path),
        method="nearest",
        anchor="/joint_states",
        engine="eager",
    )
    assert _frames_equivalent(auto, eager)


def test_auto_picks_streaming_when_threshold_lowered(sync_fixtures_dir, monkeypatch):
    """Lower the threshold so even a small topic routes to streaming."""
    from resurrector.core import bag_frame as bag_frame_module
    monkeypatch.setattr(bag_frame_module, "LARGE_TOPIC_THRESHOLD", 5)
    # Re-import sync to pick up the patched value at module-level.
    from resurrector.core import sync as sync_module
    monkeypatch.setattr(sync_module, "LARGE_TOPIC_THRESHOLD", 5)
    fixture = fast_vs_slow(sync_fixtures_dir)
    # Must succeed (streaming with default permissive config).
    result = synchronize(
        _topic_views(fixture.path),
        method="nearest",
        anchor="/joint_states",
        engine="auto",
        out_of_order="reorder",
        max_lateness_ms=100.0,
    )
    assert result.height == 10


# ---------------------------------------------------------------------------
# iter_synchronize: the chunked form behind synced exports. Concatenating
# its chunks must reproduce synchronize() exactly (values, dtypes, column
# order), for every fixture, both engines, and chunk sizes that put
# boundaries everywhere.
# ---------------------------------------------------------------------------

_PERMISSIVE = {"out_of_order": "reorder", "max_lateness_ms": 100.0}

_ITER_CASES = [
    ("eager", "nearest", {}),
    ("eager", "sample_and_hold", {}),
    ("eager", "interpolate", {}),
    ("streaming", "nearest", _PERMISSIVE),
    ("streaming", "sample_and_hold", _PERMISSIVE),
    ("streaming", "interpolate", {**_PERMISSIVE, "boundary": "null"}),
    ("streaming", "interpolate", {**_PERMISSIVE, "boundary": "hold"}),
    ("streaming", "interpolate", {**_PERMISSIVE, "boundary": "drop"}),
]


def _chunk_sizes(n_rows: int) -> tuple[int, ...]:
    """Small enough to split every fixture, with boundaries that drift."""
    if n_rows <= 60:
        return (1, 3)
    return (n_rows // 7 + 1,)


_DECODED: dict[tuple[str, str], pl.DataFrame] = {}


class _DecodedView:
    """A fixture topic decoded once per session.

    Stands in for TopicView (the engines only use ``message_count``,
    ``iter_chunks`` and ``to_polars``) so the equivalence matrix below
    doesn't re-parse the 10K-message burst fixture for every case.
    """

    def __init__(self, bag_path: Path, name: str):
        key = (str(bag_path), name)
        if key not in _DECODED:
            _DECODED[key] = BagFrame(bag_path)[name].to_polars()
        self._df = _DECODED[key]
        self.name = name
        self.message_count = self._df.height

    def to_polars(self, force: bool = False) -> pl.DataFrame:
        return self._df

    def iter_chunks(self, chunk_size: int = 50_000):
        for start in range(0, self._df.height, chunk_size):
            yield self._df.slice(start, chunk_size)


def _decoded_views(bag_path: Path):
    return {
        "/joint_states": _DecodedView(bag_path, "/joint_states"),
        "/imu/data": _DecodedView(bag_path, "/imu/data"),
    }


@pytest.mark.parametrize("anchor", ["/joint_states", "/imu/data"])
@pytest.mark.parametrize(
    "engine,method,extra", _ITER_CASES,
    ids=[f"{e}-{m}-{x.get('boundary', '')}" for e, m, x in _ITER_CASES],
)
@pytest.mark.parametrize("builder", ALL_FIXTURE_BUILDERS, ids=lambda b: b.__name__)
def test_iter_synchronize_chunks_concat_to_synchronize(
    builder, engine, method, extra, anchor, sync_fixtures_dir,
):
    """Would catch: a chunk boundary changing which sample is matched,
    or chunks with drifting schemas (a streaming writer can't append
    those)."""
    from resurrector.core.sync import iter_synchronize

    fixture = builder(sync_fixtures_dir)
    kwargs = dict(
        method=method, tolerance_ms=50.0, anchor=anchor, engine=engine, **extra,
    )
    whole = synchronize(_decoded_views(fixture.path), **kwargs)

    for chunk_size in _chunk_sizes(whole.height):
        chunks = list(iter_synchronize(
            _decoded_views(fixture.path), chunk_size=chunk_size, **kwargs,
        ))
        assert all(0 < c.height <= chunk_size for c in chunks)
        assert all(c.schema == chunks[0].schema for c in chunks)
        joined = pl.concat(chunks) if chunks else pl.DataFrame()
        assert_frame_equal(joined, whole)


class _ProbeView:
    """TopicView stand-in that counts how many input chunks were pulled."""

    def __init__(self, name: str, n_chunks: int, rows: int, period_ns: int):
        self.name = name
        self.n_chunks = n_chunks
        self.rows = rows
        self.period_ns = period_ns
        self.message_count = n_chunks * rows
        self.pulled = 0

    def iter_chunks(self, chunk_size: int = 50_000):
        import numpy as np
        for c in range(self.n_chunks):
            self.pulled += 1
            ts = (np.arange(self.rows) + c * self.rows) * self.period_ns
            yield pl.DataFrame({"timestamp_ns": ts, "x": ts.astype(float)})


@pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
def test_streaming_iter_synchronize_yields_before_reading_everything(method, monkeypatch):
    """The streaming engine must hand out output as it goes, not after
    reading the whole bag. Would catch: output rows accumulated into one
    list and converted at the end (the behaviour through 0.8.4)."""
    from resurrector.core.sync import iter_synchronize

    monkeypatch.setattr("resurrector.core.sync.SCHEMA_ROWS", 10)
    anchor = _ProbeView("/anchor", n_chunks=50, rows=10, period_ns=10_000_000)
    other = _ProbeView("/other", n_chunks=50, rows=10, period_ns=10_000_000)
    it = iter_synchronize(
        {"/anchor": anchor, "/other": other},
        method=method, anchor="/anchor", engine="streaming", chunk_size=10,
    )
    first = next(it)
    assert first.height == 10
    assert anchor.pulled <= 2 and other.pulled <= 2

    rest = list(it)
    assert sum(c.height for c in rest) == 490
    assert anchor.pulled == 50 and other.pulled == 50


def test_streaming_warns_when_a_topic_gains_columns(caplog, monkeypatch):
    """The output schema comes from each topic's first SCHEMA_ROWS
    messages. A column that only appears later can't be added, so say so
    instead of dropping it silently."""
    from resurrector.core.sync import iter_synchronize

    monkeypatch.setattr("resurrector.core.sync.SCHEMA_ROWS", 2)

    class GrowingView:
        name = "/grow"
        message_count = 4

        def iter_chunks(self, chunk_size=50_000):
            yield pl.DataFrame({"timestamp_ns": [0, 10], "x": [1.0, 2.0]})
            yield pl.DataFrame({"timestamp_ns": [20, 30], "x": [3.0, 4.0], "y": [5.0, 6.0]})

    anchor = _ProbeView("/anchor", n_chunks=1, rows=4, period_ns=10)
    with caplog.at_level("WARNING", logger="resurrector.core.sync"):
        out = pl.concat(list(iter_synchronize(
            {"/anchor": anchor, "/grow": GrowingView()},
            anchor="/anchor", engine="streaming", tolerance_ms=1.0,
        )))

    assert "grow__y" not in out.columns
    assert out["grow__x"].to_list() == [1.0, 2.0, 3.0, 4.0]
    assert "/grow gained columns ['y'] after its first 2 messages" in caplog.text


def test_iter_synchronize_rejects_bad_chunk_size(sync_fixtures_dir):
    from resurrector.core.sync import iter_synchronize

    fixture = fast_vs_slow(sync_fixtures_dir)
    with pytest.raises(ValueError, match="chunk_size"):
        iter_synchronize(_topic_views(fixture.path), chunk_size=0)


def test_streaming_schema_fixed_when_a_topic_matches_late(sync_fixtures_dir):
    """A topic that has no match in the first chunk still gets its
    columns (typed, NaN) in that chunk, so every chunk can go to the
    same Parquet writer. Would catch: schema inferred per chunk, which
    breaks a synced export when e.g. a camera starts recording late."""
    from resurrector.core.sync import iter_synchronize

    fixture = missing_before_first(sync_fixtures_dir)
    chunks = list(iter_synchronize(
        _topic_views(fixture.path),
        method="nearest", tolerance_ms=5.0, anchor="/joint_states",
        engine="streaming", chunk_size=1,
    ))
    imu_col = "imu_data__linear_acceleration.x"
    assert chunks[0][imu_col].is_nan().to_list() == [True]
    assert chunks[0].schema[imu_col] == pl.Float64
    assert chunks[2][imu_col].is_nan().to_list() == [False]
    assert all(c.schema == chunks[0].schema for c in chunks)


# ---------------------------------------------------------------------------
# Output dtypes: the streaming engine applies eager's rule (non-anchor
# integer and float columns become Float64, NaN where unmatched), so a
# column's dtype never depends on whether a chunk has an unmatched row.
# ---------------------------------------------------------------------------


class _ChunkedView:
    """TopicView stand-in that yields a fixed list of chunks (whatever
    chunk_size is asked for) and concatenates them for the eager engine."""

    def __init__(self, name: str, chunks: list[pl.DataFrame]):
        self.name = name
        self._chunks = chunks
        self.message_count = sum(c.height for c in chunks)

    def iter_chunks(self, chunk_size: int = 50_000):
        yield from self._chunks

    def to_polars(self, force: bool = False) -> pl.DataFrame:
        from resurrector.core.streaming import concat_chunks

        return concat_chunks(self._chunks)


def _typed_views(anchor_last: bool = False):
    """Anchor every 10 ns from 0 to 90; the other topic only covers
    30..60, so both ends of the anchor are unmatched."""
    anchor = pl.DataFrame({
        "timestamp_ns": list(range(0, 100, 10)),
        "a": range(10),
        "a_u32": pl.Series(range(10), dtype=pl.UInt32),
        "a_f32": pl.Series([i / 2 for i in range(10)], dtype=pl.Float32),
        "a_flag": [i % 3 == 0 for i in range(10)],
    })
    ts = [30, 40, 50, 60]
    other = pl.DataFrame({
        "timestamp_ns": ts,
        "i64": [1, 2, None, 4],
        "u32": pl.Series([1, 2, 3, 4], dtype=pl.UInt32),
        "f32": pl.Series([0.5, 1.5, 2.5, 3.5], dtype=pl.Float32),
        "f64": [0.25, None, 0.75, 1.0],
        "flag": [True, False, None, True],
        "label": ["a", "b", "c", "d"],
    })
    views = {
        "/anchor": _ChunkedView("/anchor", [anchor.slice(0, 5), anchor.slice(5)]),
        "/other": _ChunkedView("/other", [other.slice(0, 2), other.slice(2)]),
    }
    return dict(reversed(views.items())) if anchor_last else views


@pytest.mark.parametrize("anchor_last", [False, True], ids=["anchor-first", "anchor-last"])
@pytest.mark.parametrize("method", ["nearest", "sample_and_hold"])
def test_streaming_output_equals_eager_for_every_dtype(method, anchor_last):
    """Would catch: the streaming engine keeping Int64 / UInt32 / Float32
    columns (null where unmatched) where eager makes them Float64 (NaN),
    which broke synced HDF5/Zarr exports whose first chunk was fully
    matched. Also pins what both engines share: anchor columns keep
    their dtype, and the anchor's columns come first whatever order the
    topics were passed in."""
    kwargs = dict(method=method, tolerance_ms=1e-6, anchor="/anchor")
    eager = synchronize(_typed_views(anchor_last), engine="eager", **kwargs)
    streaming = synchronize(_typed_views(anchor_last), engine="streaming", **kwargs)

    for col in ["i64", "u32", "f32", "f64"]:
        assert eager.schema[f"other__{col}"] == pl.Float64
        assert eager[f"other__{col}"].null_count() == 0
    assert eager.schema["other__flag"] == pl.Boolean
    assert [eager.schema[f"anchor__{c}"] for c in ["a", "a_u32", "a_f32", "a_flag"]] == [
        pl.Int64, pl.UInt32, pl.Float32, pl.Boolean,
    ]
    assert eager.columns[:5] == [
        "timestamp_ns", "anchor__a", "anchor__a_u32", "anchor__a_f32", "anchor__a_flag",
    ]
    assert_frame_equal(streaming, eager)


def test_streaming_interpolate_numeric_columns_never_null():
    """interpolate, boundary='null': a missing value in a numeric column
    is NaN, as in nearest and sample_and_hold."""
    out = synchronize(
        _typed_views(), method="interpolate", anchor="/anchor", engine="streaming",
    )
    for col in ["i64", "u32", "f32", "f64", "flag"]:
        assert out.schema[f"other__{col}"] == pl.Float64
        assert out[f"other__{col}"].null_count() == 0
        assert out[f"other__{col}"][0] != out[f"other__{col}"][0]  # NaN


@pytest.mark.parametrize("method", ["nearest", "sample_and_hold"])
@pytest.mark.parametrize("builder", ALL_FIXTURE_BUILDERS, ids=lambda b: b.__name__)
def test_streaming_equals_eager_exactly_on_fixtures(builder, method, sync_fixtures_dir):
    """Same rows, dtypes, NaN placement and column order as eager on every
    pathology fixture (the looser _frames_equivalent check above casts
    everything to float, which hid the Int64-vs-Float64 split)."""
    fixture = builder(sync_fixtures_dir)
    kwargs = dict(method=method, tolerance_ms=50.0, anchor="/joint_states")
    eager = synchronize(_topic_views(fixture.path), engine="eager", **kwargs)
    streaming = synchronize(
        _topic_views(fixture.path), engine="streaming",
        out_of_order="reorder", max_lateness_ms=100.0, **kwargs,
    )
    assert_frame_equal(streaming, eager)


# ---------------------------------------------------------------------------
# Schema drift: the streaming engine fixes each column's dtype from the
# topic's first SCHEMA_ROWS messages. A later chunk that dtype can't hold
# raises SyncSchemaDriftError instead of a raw polars error or silent
# truncation.
# ---------------------------------------------------------------------------


@pytest.fixture
def schema_from_first_two_rows(monkeypatch):
    monkeypatch.setattr("resurrector.core.sync.SCHEMA_ROWS", 2)


def _anchor_view(n: int = 4) -> _ChunkedView:
    return _ChunkedView("/anchor", [pl.DataFrame({
        "timestamp_ns": [i * 10 for i in range(n)], "a": [float(i) for i in range(n)],
    })])


@pytest.mark.parametrize("anchor, first, later", [
    ("/other", [None, None], [1.5, 2.5]), ("/anchor", [None, None], [1.5, 2.5]), ("/anchor", [None, None], [True, None]),
    ("/anchor", [1, 2], [2.5, 3.5]), ("/anchor", [True, False], [2, None]), ("/anchor", [None, None], ["a", "b"]),
])
def test_drift_gives_the_type_that_holds_both(schema_from_first_two_rows, anchor, first, later):
    """Would catch: polars' ComputeError ("could not append value") when a
    column is all null at first, 2.5 cut to 2 in the anchor's Int64 column,
    and an error for a table that the eager engine makes."""
    from resurrector.core.exceptions import SyncSchemaDriftError
    from resurrector.core.sync import iter_synchronize

    def views():
        drifts = _ChunkedView(anchor, [pl.DataFrame({"timestamp_ns": [0, 10], "x": first}),
                                       pl.DataFrame({"timestamp_ns": [20, 30], "x": later})])
        return {anchor: drifts, "/at": _anchor_view()} if anchor == "/anchor" else {"/anchor": _anchor_view(), anchor: drifts}

    settings = {"anchor": "/anchor", "tolerance_ms": 1e-6}
    streaming, eager = (synchronize(views(), engine=engine, **settings) for engine in ("streaming", "eager"))
    assert_frame_equal(streaming, eager, check_column_order=False)
    assert [v for v in streaming[f"{anchor[1:]}__x"] if v == v] == [v for v in first + later if v is not None or anchor == "/anchor"]
    # Chunks that must all have the same columns can't have it.
    with pytest.raises(SyncSchemaDriftError, match=r"late_columns='add' to iter_synchronize\(\)") as exc:
        list(iter_synchronize(views(), engine="streaming", chunk_size=1, **settings))
    types = [str(pl.Series(v).dtype) for v in (first, later)]
    assert (exc.value.topic_name, exc.value.column, exc.value.expected, exc.value.got) == (anchor, "x", *types)


@pytest.mark.parametrize("anchor", ["/anchor", "/other"])
@pytest.mark.parametrize("chunks", [
    [("Int64", [-3, 5]), ("UInt64", [2**63 + 2048, 1])], [("UInt64", [2**63 + 2048, 1]), ("Int64", [-3, 5])],
    [("Int64", [3, 5]), ("UInt64", [2**63 + 2049, 1])], [("Int64", [1, 2]), ("Float64", [0.5, 1.5]), ("Int64", [-3, 5]), ("UInt64", [2**63 + 2048, 1])],
    [(None, [None, None]), ("Int64", [-3, 5]), ("UInt64", [2**63 + 2048, 1]), ("Boolean", [True, False])],
    [("no field", [None, None]), ("Int64", [-3, 5]), ("UInt64", [2**63 + 2048, 1])],
    [("Int64", [3, 5]), ("Boolean", [True, False]), ("UInt64", [2**63 + 2049, 1])],
], ids=lambda c: "-".join(str(t) for t, _ in c))
def test_numbers_that_change_their_type_keep_their_values(schema_from_first_two_rows, anchor, chunks):
    """Would catch: a -3 that comes before the first uint64 as an error or 1.8e19, 2^63 + 2049 rounded
    where nothing is below 0, and polars 2's Int128, which NumPy doesn't have."""
    drifts = _ChunkedView(anchor, [
        pl.DataFrame({"timestamp_ns": [20 * i, 20 * i + 10], **({"x": pl.Series(v, dtype=getattr(pl, t or "Null"))} if t != "no field" else {})})
        for i, (t, v) in enumerate(chunks)])
    views = {anchor: drifts, "/at": _anchor_view(2 * len(chunks))} if anchor == "/anchor" else {"/anchor": _anchor_view(2 * len(chunks)), anchor: drifts}
    streaming, eager = (synchronize(views, engine=engine, anchor="/anchor", tolerance_ms=1e-6) for engine in ("streaming", "eager"))
    assert_frame_equal(streaming, eager, check_column_order=False)
    numbers = [v for _, values in chunks for v in values if v is not None]
    assert [v for v in streaming[f"{anchor[1:]}__x"] if v is not None and v == v] == (numbers if anchor == "/anchor" else [float(v) for v in numbers])


def test_drift_from_numbers_to_text_raises_typed_error(schema_from_first_two_rows):
    from resurrector.core.exceptions import SyncSchemaDriftError

    other = _ChunkedView("/other", [pl.DataFrame({"timestamp_ns": [0, 10], "x": [1, 2]}),
                                    pl.DataFrame({"timestamp_ns": [20, 30], "x": ["a", "b"]})])
    with pytest.raises(SyncSchemaDriftError, match="engine='eager'") as exc:
        synchronize({"/anchor": _anchor_view(), "/other": other}, anchor="/anchor", engine="streaming", tolerance_ms=1e-6)
    assert (exc.value.expected, exc.value.got) == ("Int64", "String")


def test_drift_floats_then_ints_on_anchor_float_column_is_fine(schema_from_first_two_rows):
    """An anchor column that starts Float64 holds later integer chunks
    exactly; no reason to stop the sync."""
    anchor = _ChunkedView("/anchor", [
        pl.DataFrame({"timestamp_ns": [0, 10], "v": [0.5, 1.5]}),
        pl.DataFrame({"timestamp_ns": [20, 30], "v": [2, 3]}),
    ])
    other = _ChunkedView("/other", [pl.DataFrame({"timestamp_ns": [0], "x": [1.0]})])
    out = synchronize(
        {"/anchor": anchor, "/other": other},
        anchor="/anchor", engine="streaming", tolerance_ms=1e-6,
    )
    assert out.schema["anchor__v"] == pl.Float64
    assert out["anchor__v"].to_list() == [0.5, 1.5, 2.0, 3.0]


def test_drift_ints_then_floats_on_non_anchor_is_kept_exactly(schema_from_first_two_rows):
    """A non-anchor numeric column is Float64 in the output whatever the
    input chunks hold, so int -> float drift there loses nothing."""
    other = _ChunkedView("/other", [
        pl.DataFrame({"timestamp_ns": [0, 10], "x": [1, 2]}),
        pl.DataFrame({"timestamp_ns": [20, 30], "x": [2.5, 3.5]}),
    ])
    out = synchronize(
        {"/anchor": _anchor_view(), "/other": other},
        anchor="/anchor", engine="streaming", tolerance_ms=1e-6,
    )
    assert out["other__x"].to_list() == [1.0, 2.0, 2.5, 3.5]


def test_drift_all_null_later_chunk_is_fine():
    """A later chunk where a column is entirely null (Null dtype) fits
    any column: nothing to raise."""
    other = _ChunkedView("/other", [
        pl.DataFrame({"timestamp_ns": [0, 10], "label": ["a", "b"]}),
        pl.DataFrame({"timestamp_ns": [20, 30], "label": [None, None]}),
    ])
    out = synchronize(
        {"/anchor": _anchor_view(), "/other": other},
        anchor="/anchor", engine="streaming", tolerance_ms=1e-6,
    )
    assert out["other__label"].to_list() == ["a", "b", None, None]


# ---------------------------------------------------------------------------
# The schema window (SCHEMA_ROWS) is separate from the chunk size: columns
# and dtypes don't change when the chunks get smaller.
# ---------------------------------------------------------------------------


def _late_views(rows: int = 25_000, late: int = 20_000) -> dict[str, _ChunkedView]:
    """Two topics whose fields change at row ``late``, in the 10,000-row
    chunks the engine reads by default: ``vel`` appears, ``n`` and the
    anchor's ``v`` go from int to float, ``s`` from null to text, ``b``
    from bool to int."""
    def chunks(make):
        out = []
        for start in range(0, rows, 10_000):
            r = range(start, min(start + 10_000, rows))
            cut = max(r.start, min(late, r.stop))
            before, after = range(r.start, cut), range(cut, r.stop)
            out.append(pl.concat(
                [make(part, is_late) for part, is_late in ((before, False), (after, True)) if len(part)],
                how="diagonal_relaxed",
            ))
        return out

    def anchor(r, is_late):
        return pl.DataFrame({
            "timestamp_ns": [i * 10 for i in r],
            "v": [i + 0.5 for i in r] if is_late else list(r),
        })

    def other(r, is_late):
        data = {
            "timestamp_ns": [i * 10 for i in r],
            "pos": [float(i) for i in r],
            "n": [i + 0.25 for i in r] if is_late else list(r),
            "s": [f"m{i}" for i in r] if is_late else [None] * len(r),
            "b": [2] * len(r) if is_late else [True] * len(r),
        }
        if is_late:
            data["vel"] = [i * 2.0 for i in r]
        return pl.DataFrame(data)

    return {"/anchor": _ChunkedView("/anchor", chunks(anchor)),
            "/other": _ChunkedView("/other", chunks(other))}


@pytest.mark.parametrize("method", ["nearest", "sample_and_hold"])
def test_fields_that_change_after_the_first_chunk_equal_eager_at_default_sizes(method):
    """Would catch: the columns taken from the first 10,000-row chunk. A
    velocity that starts at message 20,000 then vanished from the synced
    table, and an int column that turns float stopped the sync."""
    from resurrector.core.sync import SCHEMA_ROWS, SYNC_CHUNK_SIZE

    assert SYNC_CHUNK_SIZE < 20_000 < SCHEMA_ROWS  # or this tests nothing
    kwargs = dict(method=method, tolerance_ms=1e-6, anchor="/anchor")
    streaming = synchronize(_late_views(), engine="streaming", **kwargs)
    assert streaming["other__vel"].is_not_nan().sum() == 5_000
    assert_frame_equal(streaming, synchronize(_late_views(), engine="eager", **kwargs))


def test_columns_do_not_depend_on_chunk_size():
    """Same columns and values for a small chunk and for one as large as
    the old default, interpolate included."""
    from resurrector.core.sync import iter_synchronize

    def run(chunk_size):
        return pl.concat(list(iter_synchronize(
            _late_views(), method="interpolate", anchor="/anchor", engine="streaming",
            chunk_size=chunk_size,
        )))

    small = run(1_000)
    assert "other__vel" in small.columns
    assert_frame_equal(small, run(50_000))


def test_late_columns_add_puts_a_late_field_in_later_chunks(schema_from_first_two_rows):
    """late_columns="add": a chunk written before the field was read is as
    it was, later ones gain the column at the end, with NaN where it has no
    value, like any number of a topic that isn't the anchor. Without it every
    chunk has the same columns."""
    from resurrector.core.sync import iter_synchronize

    def views():
        return {
            "/anchor": _anchor_view(8),
            "/other": _ChunkedView("/other", [
                pl.DataFrame({"timestamp_ns": [0, 10], "x": [1, 2]}),
                pl.DataFrame({"timestamp_ns": [20, 30], "x": [3, 4]}),
                pl.DataFrame({"timestamp_ns": [40, 50], "x": [5, 6], "y": [None, 7], "z": [None, None]}),
                pl.DataFrame({"timestamp_ns": [60], "x": [7], "y": [8.5]}),
            ]),
        }

    kwargs = dict(anchor="/anchor", engine="streaming", tolerance_ms=1e-6, chunk_size=2)
    base = ["timestamp_ns", "anchor__a", "other__x"]
    chunks = list(iter_synchronize(views(), late_columns="add", **kwargs))
    assert chunks[0].columns == base
    assert [c.columns for c in chunks[2:]] == [[*base, "other__y"]] * 2  # z never has a value
    assert chunks[2].schema["other__y"] == pl.Float64  # ints on a non-anchor topic, as ever
    assert [v if v == v else "NaN" for c in chunks[2:] for v in c["other__y"]] == ["NaN", 7.0, 8.5, "NaN"]

    dropped = list(iter_synchronize(views(), **kwargs))
    assert [c.columns for c in dropped] == [base] * 4


def test_late_column_that_changes_dtype_still_raises(schema_from_first_two_rows):
    from resurrector.core.exceptions import SyncSchemaDriftError
    from resurrector.core.sync import iter_synchronize

    other = _ChunkedView("/other", [
        pl.DataFrame({"timestamp_ns": [0, 10], "x": [1, 2]}),
        pl.DataFrame({"timestamp_ns": [20], "x": [3], "y": [1.5]}),
        pl.DataFrame({"timestamp_ns": [30], "x": [4], "y": ["text"]}),
    ])
    with pytest.raises(SyncSchemaDriftError) as exc:
        list(iter_synchronize(
            {"/anchor": _anchor_view(), "/other": other}, anchor="/anchor",
            engine="streaming", tolerance_ms=1e-6, late_columns="add",
        ))
    assert (exc.value.column, exc.value.expected, exc.value.got) == ("y", "Float64", "String")


def test_types_with_no_common_dtype_name_the_column():
    """Inside the schema window too: a list, then a number. Would catch a
    raw polars SchemaError that names neither topic nor column."""
    from resurrector.core.exceptions import SyncSchemaDriftError

    other = _ChunkedView("/other", [
        pl.DataFrame({"timestamp_ns": [0], "ok": [1], "x": [[1, 2]]}),
        pl.DataFrame({"timestamp_ns": [10], "ok": [1.5], "x": [3]}),
    ])
    with pytest.raises(SyncSchemaDriftError) as exc:
        synchronize({"/anchor": _anchor_view(), "/other": other}, anchor="/anchor", engine="streaming")
    assert (exc.value.topic_name, exc.value.column) == ("/other", "x")


def test_iter_synchronize_rejects_unknown_late_columns():
    from resurrector.core.sync import iter_synchronize

    with pytest.raises(ValueError, match="late_columns"):
        iter_synchronize({"/anchor": _anchor_view()}, late_columns="keep")


def _counting_source(n: int):
    """``read()`` for _read_ahead: ``n`` one-row chunks, with a weak
    reference to each one made, per pass."""
    import weakref

    passes: list[list] = []

    def read():
        refs: list = []
        passes.append(refs)
        for i in range(n):
            df = pl.DataFrame({"timestamp_ns": [i], "x": [i if i < 2 else i + 0.5]})
            refs.append(weakref.ref(df))
            yield df

    return read, passes


def test_read_ahead_stops_at_the_window_and_releases_what_it_used():
    """Would catch: a whole topic read (and held) before the first row,
    or the frames read ahead kept for the whole sync."""
    import gc

    from resurrector.core.sync import _read_ahead

    read, passes = _counting_source(6)
    schema, chunks = _read_ahead(read, "/t", 3, 10**6)
    assert len(passes) == 1 and len(passes[0]) == 3
    assert schema["x"] == pl.Float64
    next(chunks), next(chunks)
    gc.collect()
    assert passes[0][0]() is None
    assert [c["x"].item() for c in chunks] == [2.5, 3.5, 4.5, 5.5]
    assert len(passes) == 1  # small: read once


def test_read_ahead_over_its_memory_share_keeps_the_schema_and_reads_again():
    """Would catch: 50,000 large messages held per topic whatever the
    chunk size, or the topic losing / repeating rows on the second read."""
    import gc

    from resurrector.core.sync import _read_ahead

    read, passes = _counting_source(6)
    schema, chunks = _read_ahead(read, "/t", 3, 20)  # one frame is 16 bytes
    gc.collect()
    assert len(passes[0]) == 3 and all(ref() is None for ref in passes[0])
    assert schema["x"] == pl.Float64  # still from all three
    got = list(chunks)
    assert [c["x"].item() for c in got] == [0.0, 1.0, 2.5, 3.5, 4.5, 5.5]
    assert len(passes) == 2


@pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
def test_reading_again_gives_the_same_table(monkeypatch, method):
    from resurrector.core import sync

    def run():
        return synchronize(_late_views(), method=method, tolerance_ms=1e-6, anchor="/anchor", engine="streaming")

    once = run()
    monkeypatch.setattr(sync, "READ_AHEAD_BYTES", 0)
    assert_frame_equal(run(), once)


@pytest.mark.parametrize("late_topic", ["/anchor", "/other"])
def test_synchronize_keeps_a_field_that_starts_after_the_window(schema_from_first_two_rows, late_topic):
    """bf.sync() holds the whole result, so it has no reason to leave a
    late field out. Same values as eager: a missing number is NaN, or null
    in the anchor's own columns. The late column comes last."""
    def views():
        plain = _anchor_view(8)
        late = _ChunkedView(late_topic, [
            pl.DataFrame({"timestamp_ns": [0, 10], "a": [0, 1]}),
            pl.DataFrame({"timestamp_ns": [20, 30], "a": [2, 3]}),
            pl.DataFrame({"timestamp_ns": [40, 50], "a": [4, 5], "y": [0.5, None], "s": ["p", None]}),
            pl.DataFrame({"timestamp_ns": [60, 70], "a": [6, 7], "y": [1.5, 2.5], "s": ["q", "r"]}),
        ])
        return {"/anchor": late, "/other": plain} if late_topic == "/anchor" else {"/anchor": plain, "/other": late}

    kwargs = dict(anchor="/anchor", tolerance_ms=1e-6)
    got = synchronize(views(), engine="streaming", **kwargs)
    p = late_topic.lstrip("/")
    assert got.columns[-2:] == [f"{p}__y", f"{p}__s"]
    assert_frame_equal(got, synchronize(views(), engine="eager", **kwargs), check_column_order=False)


def test_late_int_that_turns_float_becomes_float64(schema_from_first_two_rows):
    """On the anchor, where ints stay ints. Would catch: an export that
    used to finish stopping halfway."""
    anchor = _ChunkedView("/anchor", [
        pl.DataFrame({"timestamp_ns": [0, 10], "a": [0, 1]}),
        pl.DataFrame({"timestamp_ns": [20, 30], "a": [2, 3], "y": [1, 2]}),
        pl.DataFrame({"timestamp_ns": [40, 50], "a": [4, 5], "y": [2.5, 3.5]}),
        pl.DataFrame({"timestamp_ns": [60], "a": [6], "y": [4]}),
    ])
    got = synchronize({"/anchor": anchor, "/other": _anchor_view(7)}, anchor="/anchor", engine="streaming")
    assert got["anchor__y"].to_list() == [None, None, 1.0, 2.0, 2.5, 3.5, 4.0]


def test_every_field_left_out_is_named(schema_from_first_two_rows, caplog):
    """Would catch: only the first late field in the log, the ones that
    start in later chunks lost with no mention."""
    from resurrector.core.sync import iter_synchronize

    other = _ChunkedView("/other", [
        pl.DataFrame({"timestamp_ns": [0, 10], "x": [1, 2]}),
        pl.DataFrame({"timestamp_ns": [20], "x": [3], "y": [1.0], "never": [None]}),
        pl.DataFrame({"timestamp_ns": [30], "x": [4], "y": [2.0], "z": [1.0]}),
    ])
    with caplog.at_level("WARNING", logger="resurrector.core.sync"):
        chunks = list(iter_synchronize({"/anchor": _anchor_view(), "/other": other}, anchor="/anchor",
                                       engine="streaming", tolerance_ms=1e-6))
    assert chunks[0].columns == ["timestamp_ns", "anchor__a", "other__x"]
    named = [r.args[1] for r in caplog.records if "gained columns" in r.msg]
    assert named == [["y"], ["z"]]


@pytest.mark.parametrize("anchor", ["/p/q", "/p_q"])
def test_late_field_never_replaces_another_topics_column(schema_from_first_two_rows, caplog, anchor):
    """/p/q and /p_q both flatten to p_q. Would catch: a late number
    overwriting the other topic's text, or left out because of it."""
    late = _ChunkedView("/p/q", [
        pl.DataFrame({"timestamp_ns": [0, 10], "x": [1, 2]}),
        pl.DataFrame({"timestamp_ns": [20, 30], "x": [3, 4], "y": [7, 8]}),
    ])
    text = _ChunkedView("/p_q", [pl.DataFrame({"timestamp_ns": [0, 10, 20, 30], "y": ["a", "b", "c", "d"]})])
    with caplog.at_level("WARNING"):
        got = synchronize({"/p/q": late, "/p_q": text}, anchor=anchor, engine="streaming", tolerance_ms=1e-6)
    assert got["p_q_2__y"].to_list() == ["a", "b", "c", "d"]
    assert got["p_q__y"].to_list()[2:] == [7, 8]
    assert "/p/q -> p_q, /p_q -> p_q_2" in caplog.text


@pytest.mark.parametrize("anchor", ["/p", "/p/_q"])
def test_late_field_that_spells_another_topics_column_is_left_out(schema_from_first_two_rows, caplog, anchor):
    """/p's field q__x and /p/_q's field x are both p__q__x. Would catch:
    the late one replacing the other's values."""
    late = _ChunkedView("/p", [
        pl.DataFrame({"timestamp_ns": [0, 10], "y": [1, 2]}),
        pl.DataFrame({"timestamp_ns": [20, 30], "y": [3, 4], "q__x": [7, 8]}),
    ])
    text = _ChunkedView("/p/_q", [pl.DataFrame({"timestamp_ns": [0, 10, 20, 30], "x": ["a", "b", "c", "d"]})])
    with caplog.at_level("WARNING", logger="resurrector.core.sync"):
        got = synchronize({"/p": late, "/p/_q": text}, anchor=anchor, engine="streaming", tolerance_ms=1e-6)
    assert got["p__q__x"].to_list() == ["a", "b", "c", "d"]
    assert any("gained columns" in r.msg for r in caplog.records)


# ---------------------------------------------------------------------------
# Both engines give the same frame for every method, with and without a
# tolerance, over topics that go silent, start late, end early or have a
# single message. pandas.merge_asof and np.interp check both from outside.
# ---------------------------------------------------------------------------

MS = 1_000_000
T0 = 1_700_000_000_000_000_000


def _uneven_times(rng, start_ms, end_ms, period_ms, silent=(0, 0)):
    n = int((end_ms - start_ms) / period_ms)
    t = T0 + (start_ms + np.arange(n) * period_ms + rng.uniform(-0.4, 0.4, n) * period_ms) * MS
    t = np.unique(t.astype(np.int64))
    return t[(t < T0 + silent[0] * MS) | (t >= T0 + silent[1] * MS)]


def _uneven_views(seed: int):
    """An anchor and five topics; some samples sit exactly on an anchor row."""
    rng = np.random.default_rng(seed)
    anchor = _uneven_times(rng, 0, 3000, 10)

    def topic(name, times):
        times = np.unique(np.concatenate([times, rng.choice(
            anchor[(anchor >= times[0]) & (anchor <= times[-1])], len(times) // 5)]))
        n = len(times)

        def holes(values, every):
            return [None if rng.random() < every else v for v in values]
        df = pl.DataFrame({
            "timestamp_ns": times,
            "f64": rng.normal(size=n),
            "special": rng.choice([1.5, 1.5, 2.0, np.nan, np.inf, -np.inf], n),
            "i64": holes(rng.integers(-2**62, 2**62, n).tolist(), 0.1),  # past what a float holds exactly
            "u32": pl.Series(rng.integers(0, 2**32, n), dtype=pl.UInt32),
            "f32": pl.Series(rng.normal(size=n), dtype=pl.Float32),
            "flag": holes(rng.integers(0, 2, n).astype(bool).tolist(), 0.1),
            "label": holes([f"s{i}" for i in range(n)], 0.1),
            "number_text": [str(i) for i in range(n)],
            "vec": [[float(i), 0.5] for i in range(n)],
        })
        return _ChunkedView(name, [df.slice(i, 37) for i in range(0, n, 37)])

    return {
        "/slow": topic("/slow", _uneven_times(rng, 0, 3000, 70)),
        "/anchor": topic("/anchor", anchor),
        "/gap": topic("/gap", _uneven_times(rng, 0, 3000, 15, silent=(600, 1900))),
        "/late": topic("/late", _uneven_times(rng, 1000, 3000, 15)),
        "/early": topic("/early", _uneven_times(rng, -200, 2000, 15)),
        "/one": _ChunkedView("/one", [pl.DataFrame({"timestamp_ns": [int(anchor[40])], "x": [1], "s": ["o"]})]),
    }


_TOLERANCES = [None, 0, 4.0, 30.0, 500.0, float("inf")]


@pytest.mark.parametrize("seed", range(4))
@pytest.mark.parametrize("tolerance_ms", _TOLERANCES)
@pytest.mark.parametrize("method,boundary", [
    ("nearest", "null"), ("sample_and_hold", "null"),
    ("interpolate", "null"), ("interpolate", "hold"), ("interpolate", "drop"),
])
def test_engines_agree_exactly_for_every_method_and_tolerance(method, boundary, tolerance_ms, seed):
    """Would catch: a tolerance only one engine or method follows; edge
    values held on one engine and NaN on the other; text columns dropped
    by the eager interpolate; a value that differs in the last bit."""
    kwargs = dict(method=method, tolerance_ms=tolerance_ms, anchor="/anchor", boundary=boundary)
    views = _uneven_views(seed)
    if boundary == "drop":
        del views["/one"]
    eager = synchronize(views, engine="eager", **kwargs)
    streaming = synchronize(views, engine="streaming", **kwargs)
    assert_frame_equal(eager, streaming, check_exact=True)
    assert eager.columns[:2] == ["timestamp_ns", "anchor__f64"]
    assert eager.columns[10] == "slow__f64"
    assert eager.schema["gap__label"] == eager.schema["gap__number_text"] == pl.String
    assert eager.schema["gap__vec"] == pl.List(pl.Float64)
    assert eager.schema["gap__flag"] == (pl.Float64 if method == "interpolate" else pl.Boolean)
    rows = views["/anchor"].message_count
    assert 0 < eager.height < rows if boundary == "drop" else eager.height == rows


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("tolerance_ms", [None, 0, 4.0, 30.0])
@pytest.mark.parametrize("method,direction", [("nearest", "nearest"), ("sample_and_hold", "backward")])
def test_nearest_and_hold_equal_pandas_merge_asof(method, direction, tolerance_ms, engine):
    """Would catch: both engines wrong in the same way, such as a held value
    5.9 s old with tolerance_ms=50."""
    import pandas as pd

    views = _uneven_views(7)
    got = synchronize(views, method=method, tolerance_ms=tolerance_ms, anchor="/anchor", engine=engine)
    limit = 50.0 if method == "nearest" and tolerance_ms is None else tolerance_ms
    left = views["/anchor"].to_polars().select("timestamp_ns").to_pandas()
    for topic in ("/slow", "/gap", "/late", "/early"):
        right = views[topic].to_polars().select("timestamp_ns", "f64", "number_text").to_pandas()
        want = pd.merge_asof(left, right, on="timestamp_ns", direction=direction,
                             tolerance=None if limit is None else int(limit * MS))
        name = topic.lstrip("/")
        np.testing.assert_array_equal(got[f"{name}__f64"].to_numpy(), want["f64"].to_numpy())
        text = [None if pd.isna(v) else v for v in want["number_text"]]
        assert got[f"{name}__number_text"].to_list() == text
        assert limit is None or got[f"{name}__f64"].is_nan().any()


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("tolerance_ms", [None, 30.0])
def test_interpolate_is_np_interp_inside_a_topic_and_nan_outside(tolerance_ms, engine):
    """Would catch: the first or last sample copied over the time a topic
    didn't exist (eager, through 0.9), or a line drawn across a gap longer
    than the tolerance."""
    views = _uneven_views(7)
    got = synchronize(views, method="interpolate", tolerance_ms=tolerance_ms, anchor="/anchor", engine=engine)
    rows = got["timestamp_ns"].to_numpy()
    for topic in ("/slow", "/gap", "/late", "/early"):
        df = views[topic].to_polars()
        t = df["timestamp_ns"].to_numpy()
        want = np.interp(rows - T0, t - T0, df["f64"].to_numpy(), left=np.nan, right=np.nan)
        after = np.clip(np.searchsorted(t, rows), 1, len(t) - 1)
        if tolerance_ms is not None:
            want[(t[after] - t[after - 1] > tolerance_ms * MS) & ~np.isin(rows, t)] = np.nan
        np.testing.assert_allclose(got[f"{topic[1:]}__f64"].to_numpy(), want, rtol=1e-9)
    assert got["late__f64"].is_nan()[0] and got["early__f64"].is_nan()[-1]
    assert got["gap__f64"].is_nan().sum() > 100 if tolerance_ms else not got["gap__f64"].is_nan()[100]


def _late_early_views():
    """/anchor at 0..90 ns, /other at 30..60."""
    return {
        "/anchor": _anchor_view(10),
        "/other": _ChunkedView("/other", [pl.DataFrame({
            "timestamp_ns": [30, 40, 60], "x": [3.0, 4.0, 6.0], "s": ["c", "d", "f"],
        })]),
    }


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("boundary,x,s", [
    ("null", [None] * 3 + [3.0, 4.0, 5.0, 6.0] + [None] * 3, [None] * 3 + ["c", "d", "d", "f"] + [None] * 3),
    ("hold", [3.0] * 4 + [4.0, 5.0, 6.0] + [6.0] * 3, ["c"] * 4 + ["d", "d", "f"] + ["f"] * 3),
    ("drop", [3.0, 4.0, 5.0, 6.0], ["c", "d", "d", "f"]),
])
def test_boundary_works_on_both_engines(engine, boundary, x, s):
    """Would catch: boundary= ignored by the eager engine, the default one."""
    out = synchronize(_late_early_views(), method="interpolate", anchor="/anchor", engine=engine, boundary=boundary)
    assert [None if v != v else v for v in out["other__x"].to_list()] == x
    assert out["other__s"].to_list() == s


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_boundary_hold_follows_the_tolerance(engine):
    out = synchronize(_late_early_views(), method="interpolate", anchor="/anchor", engine=engine,
                      boundary="hold", tolerance_ms=20 / MS)
    assert out["other__x"].is_nan().to_list() == [True] + [False] * 8 + [True]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_boundary_error_names_the_topic_and_the_place(engine):
    views = _late_early_views()
    views["/other"] = _ChunkedView("/other", [pl.DataFrame({"timestamp_ns": [0, 40], "x": [0.0, 4.0]})])
    with pytest.raises(SyncBoundaryError) as exc:
        synchronize(views, method="interpolate", anchor="/anchor", engine=engine, boundary="error")
    assert (exc.value.topic_name, exc.value.anchor_ts, exc.value.position) == ("/other", 50, "after_last")


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_dropping_every_row_says_so(engine, caplog):
    views = {"/anchor": _anchor_view(3), "/other": _ChunkedView(
        "/other", [pl.DataFrame({"timestamp_ns": [500, 600], "x": [1.0, 2.0]})])}
    out = synchronize(views, method="interpolate", anchor="/anchor", engine=engine, boundary="drop")
    assert out.height == 0
    assert "boundary='drop' left out every row" in caplog.text


@pytest.mark.parametrize("option,value", [
    ("method", "linear"), ("engine", "fast"), ("out_of_order", "dropp"), ("boundary", "nan"),
    ("late_columns", "keep"),
])
@pytest.mark.parametrize("engine", ["auto", "streaming"])
def test_unknown_option_values_raise_and_name_the_choices(option, value, engine):
    """On the call, before anything is read. Would catch: a typo accepted
    and ignored."""
    from resurrector.core.sync import iter_synchronize

    kwargs = {"engine": engine, option: value}
    with pytest.raises(ValueError, match=f"{value}.*(Use '.* or '|Choose one of: nearest, interpolate, sample_and_hold)"):
        iter_synchronize(_late_early_views(), **kwargs)


@pytest.mark.parametrize("tolerance_ms", [-1, float("nan")])
def test_negative_tolerance_raises(tolerance_ms):
    """Would catch: a table where nothing matches, and no word why."""
    with pytest.raises(ValueError, match="tolerance_ms must be a number, 0 or more"):
        synchronize(_late_early_views(), tolerance_ms=tolerance_ms)


def test_boundary_with_another_method_warns(caplog):
    synchronize(_late_early_views(), anchor="/anchor", boundary="drop")
    assert "boundary='drop' only applies to method='interpolate'" in caplog.text


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_unknown_anchor_raises_on_the_call(engine):
    from resurrector.core.sync import iter_synchronize

    with pytest.raises(KeyError, match="The anchor /nope isn't one of the synced topics: /anchor, /other"):
        iter_synchronize(_late_early_views(), anchor="/nope", engine=engine)


# ---------------------------------------------------------------------------
# max_buffer_messages caps the one buffer there is.
# ---------------------------------------------------------------------------


def _dense(name, start, n, period=1):
    t = [start + i * period for i in range(n)]
    return _ChunkedView(name, [pl.DataFrame({"timestamp_ns": t, "x": [float(i) for i in t]})])


@pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
def test_buffer_cap_covers_the_reorder_buffer(method):
    """Would catch: out_of_order="reorder" with a long max_lateness_ms
    holding a whole topic, whatever the cap."""
    def run(cap):
        views = {"/anchor": _dense("/anchor", 0, 60, 10), "/other": _dense("/other", 0, 600)}
        return synchronize(views, method=method, anchor="/anchor", engine="streaming", tolerance_ms=1 / MS,
                           out_of_order="reorder", max_lateness_ms=100 / MS, max_buffer_messages=cap)

    assert run(100).height == 60
    with pytest.raises(SyncBufferExceededError, match="Lower max_lateness_ms"):
        run(99)


def test_reorder_takes_samples_at_the_same_time():
    """Would catch: a TypeError comparing two row dicts in the reorder heap."""
    def view(name, times):
        return _ChunkedView(name, [pl.DataFrame({"timestamp_ns": times, "v": list(range(len(times)))})])
    views = {"/a": view("/a", [0, 10, 20]), "/b": view("/b", [0, 10, 10, 5, 20])}
    df = synchronize(views, anchor="/a", engine="streaming", out_of_order="reorder", max_lateness_ms=15 / MS)
    assert df["b__v"].to_list() == [0.0, 2.0, 4.0]


@pytest.mark.parametrize("tolerance_ms", [None, float("inf")])
@pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
def test_every_method_keeps_two_samples(method, tolerance_ms):
    """They need no buffer, so the smallest cap is never reached."""
    views = {"/anchor": _dense("/anchor", 0, 60, 10), "/other": _dense("/other", 0, 600)}
    assert synchronize(views, method=method, anchor="/anchor", engine="streaming", tolerance_ms=tolerance_ms,
                       max_buffer_messages=1).height == 60
