"""Synced exports stream: the synced table is never built in memory.

``Exporter.export(sync=True)`` (CLI ``--sync``; the ``rlds``,
``training-tabular`` and ``multimodal`` presets) consumes
:func:`resurrector.core.sync.iter_synchronize` chunk by chunk and
downsamples with :func:`iter_downsample_temporal`, which carries its
grid across chunk boundaries. The output must be identical to the
whole-table path it replaced: ``downsample_temporal(bf.sync(...))``.

The memory bound itself is checked in ``test_streaming_oom.py``.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from resurrector.core import export as export_module
from resurrector.core import sync as sync_module
from resurrector.core.bag_frame import BagFrame
from resurrector.core.export import ExportError, Exporter
from resurrector.core.transforms import downsample_temporal, iter_downsample_temporal
from resurrector.demo.sample_bag import SCHEMAS
from resurrector.ingest.parser import register_decoder, unregister_decoder
from tests.fixtures.generate_test_bags import BagConfig, generate_bag
from tests.fixtures.sync_fixtures import BASE_TIME_NS, _encode_imu_at, _encode_joint_at

TOPICS = ["/imu/data", "/joint_states"]


@pytest.fixture(scope="module")
def bag(tmp_path_factory) -> Path:
    path = tmp_path_factory.mktemp("sync_export") / "bag.mcap"
    return generate_bag(path, BagConfig(
        duration_sec=3.0, camera_hz=5.0, lidar_hz=2.0, include_compressed=False,
    ))


@pytest.fixture
def small_chunks(monkeypatch):
    """Shrink the export and sync chunks so a 3 s bag spans many chunks."""
    monkeypatch.setattr(export_module, "CHUNK_SIZE", 64)
    monkeypatch.setattr(sync_module, "SYNC_CHUNK_SIZE", 64)
    return 64


@pytest.fixture(params=["eager", "streaming"])
def sync_engine(request, monkeypatch):
    """Exports use engine='auto'; lowering the threshold routes them to
    the streaming engine without needing a 1M-message bag."""
    if request.param == "streaming":
        monkeypatch.setattr(sync_module, "LARGE_TOPIC_THRESHOLD", 5)
    return request.param


def _spy_parquet_chunks(monkeypatch) -> list[int]:
    heights: list[int] = []
    real = export_module._stream_parquet

    def spy(chunks, output_path, name, *rest):
        def tap():
            for chunk in chunks:
                heights.append(chunk.height)
                yield chunk
        return real(tap(), output_path, name, *rest)

    monkeypatch.setattr(export_module, "_stream_parquet", spy)
    return heights


# ---------------------------------------------------------------------------
# Exporter: the synced path writes bounded chunks, same bytes-for-rows
# output as the old whole-table path.
# ---------------------------------------------------------------------------


def test_synced_export_writes_bounded_chunks(
    bag, tmp_path, monkeypatch, small_chunks, sync_engine,
):
    """Would catch: the synced table built in one piece and handed to
    the writer as a single chunk (the behaviour through 0.8.4)."""
    heights = _spy_parquet_chunks(monkeypatch)
    bf = BagFrame(bag)

    Exporter().export(
        bag_frame=bf, topics=TOPICS, format="parquet",
        output_dir=str(tmp_path), sync=True,
    )

    expected = bf.sync(TOPICS)
    assert expected.height > 3 * small_chunks
    assert len(heights) > 1
    assert max(heights) <= small_chunks
    assert_frame_equal(pl.read_parquet(tmp_path / "synced.parquet"), expected)


@pytest.mark.parametrize("hz", [7.0, 50.0, 333.0])
@pytest.mark.parametrize("method", ["nearest", "interpolate"])
def test_synced_downsampled_export_matches_whole_table(
    bag, tmp_path, small_chunks, sync_engine, hz, method,
):
    """Chunk boundaries must not shift the downsample grid: the streamed
    export has to equal downsampling the whole synced table at once."""
    bf = BagFrame(bag)

    Exporter().export(
        bag_frame=bf, topics=TOPICS, format="parquet",
        output_dir=str(tmp_path), sync=True, sync_method=method,
        downsample_hz=hz,
    )

    expected = downsample_temporal(bf.sync(TOPICS, method=method), hz)
    assert_frame_equal(pl.read_parquet(tmp_path / "synced.parquet"), expected)


def test_synced_csv_export_matches_whole_table(bag, tmp_path, small_chunks):
    """One header, rows in order, across many chunks."""
    bf = BagFrame(bag)

    Exporter().export(
        bag_frame=bf, topics=TOPICS, format="csv",
        output_dir=str(tmp_path), sync=True, downsample_hz=50.0,
    )

    expected = downsample_temporal(bf.sync(TOPICS), 50.0)
    assert (tmp_path / "synced.csv").read_text() == expected.write_csv()


def test_synced_export_with_no_rows_writes_nothing(bag, tmp_path):
    """A time slice past the end of the bag syncs to nothing. Would catch:
    a header-only synced.parquet and a reported success, where the same
    export without sync fails with EmptyExportError."""
    from resurrector.core.exceptions import EmptyExportError

    sliced = BagFrame(bag).time_slice(100.0, 101.0)
    out = tmp_path / "out"
    with pytest.raises(EmptyExportError):
        Exporter().export(
            bag_frame=sliced, topics=TOPICS, format="parquet",
            output_dir=str(out), sync=True, downsample_hz=10.0,
        )
    assert not out.exists()


def test_synced_export_missing_topic_still_raises(bag, tmp_path):
    with pytest.raises(KeyError, match="/nope"):
        Exporter().export(
            bag_frame=BagFrame(bag), topics=["/imu/data", "/nope"],
            format="parquet", output_dir=str(tmp_path), sync=True,
        )


# ---------------------------------------------------------------------------
# HDF5 / Zarr: a column's dataset dtype is fixed when the first chunk is
# written, so it must not depend on whether that chunk happens to hold an
# unmatched row. The bag below syncs to fully matched leading chunks and
# unmatched trailing ones.
# ---------------------------------------------------------------------------

FLAG_TYPE = "resurrector_test/msg/Flag"
GAP_TOPICS = ["/imu/data", "/joint_states", "/flag"]
GAP_ROWS = 24      # /imu/data, the anchor: 0 .. 2.3 s every 100 ms
GAP_MATCHED = 8    # /joint_states and /flag stop after 0.7 s


def _decode_flag(data: bytes) -> dict:
    return {"data": bool(data[4])}


@pytest.fixture
def flag_decoder():
    """A one-field Boolean message type, decoded through the public
    decoder registry (none of the built-in types carry a bool)."""
    register_decoder(FLAG_TYPE, _decode_flag)
    yield
    unregister_decoder(FLAG_TYPE)


@pytest.fixture(scope="module")
def gap_bag(tmp_path_factory) -> Path:
    from mcap.writer import Writer

    path = tmp_path_factory.mktemp("gap") / "gap.mcap"
    with open(path, "wb") as f:
        writer = Writer(f)
        writer.start(profile="ros2", library="resurrector-test")
        channels = {}
        for topic, msg_type, schema_text in [
            ("/imu/data", "sensor_msgs/msg/Imu", SCHEMAS["sensor_msgs/msg/Imu"]["data"]),
            ("/joint_states", "sensor_msgs/msg/JointState",
             SCHEMAS["sensor_msgs/msg/JointState"]["data"]),
            ("/flag", FLAG_TYPE, "bool data\n"),
        ]:
            sid = writer.register_schema(
                name=msg_type, encoding="ros2msg", data=schema_text.encode(),
            )
            channels[topic] = writer.register_channel(
                topic=topic, message_encoding="cdr", schema_id=sid,
            )
        for i in range(GAP_ROWS):
            t = BASE_TIME_NS + i * 100_000_000
            writer.add_message(channels["/imu/data"], log_time=t, publish_time=t,
                               data=_encode_imu_at(t))
            if i < GAP_MATCHED:
                writer.add_message(channels["/joint_states"], log_time=t,
                                   publish_time=t, data=_encode_joint_at(t))
                writer.add_message(channels["/flag"], log_time=t, publish_time=t,
                                   data=b"\x00\x01\x00\x00" + bytes([i % 2 == 0]))
        writer.finish()
    return path


def _read_columns(out_dir: Path, fmt: str) -> dict[str, np.ndarray]:
    if fmt == "hdf5":
        import h5py
        with h5py.File(out_dir / "synced.h5", "r") as f:
            return {k: f["synced"][k][:] for k in f["synced"]}
    import zarr
    group = zarr.open_group(str(out_dir / "synced.zarr"), mode="r")
    return {k: group[k][:] for k in group.array_keys()}


def _export_gap(bf: BagFrame, topics: list[str], fmt: str, out: Path) -> set[str]:
    """Synced export of ``topics``; returns the columns that failed."""
    try:
        Exporter().export(
            bag_frame=bf, topics=topics, format=fmt, output_dir=str(out), sync=True,
        )
    except ExportError as e:
        return {f.column for f in e.failures}
    return set()


def _assert_written_like(got: dict[str, np.ndarray], expected: pl.DataFrame,
                         strings: set[str]) -> None:
    """Every non-string column written as float64 with the reference's
    values, NaN exactly where the reference has NaN or null."""
    assert got["timestamp_ns"].dtype == np.int64
    np.testing.assert_array_equal(got["timestamp_ns"], expected["timestamp_ns"].to_numpy())
    for col in set(expected.columns) - strings - {"timestamp_ns"}:
        assert got[col].dtype == np.float64, col
        np.testing.assert_array_equal(
            got[col], expected[col].cast(pl.Float64).to_numpy(), err_msg=col,
        )


@pytest.mark.parametrize("fmt", ["hdf5", "zarr"])
def test_synced_hdf5_zarr_int_columns_unmatched_after_first_chunk(
    gap_bag, tmp_path, monkeypatch, sync_engine, fmt,
):
    """The multimodal preset (Zarr + sync) on the streaming engine.

    Would catch: the streaming engine keeping the non-anchor Int64
    columns (the header stamps every ROS topic carries) as Int64 with
    nulls where unmatched, while the writer sized the dataset as int64
    from a fully matched first chunk: every unmatched stamp was then
    stored as 0, silently, in both formats.
    """
    if fmt == "zarr":
        pytest.importorskip("zarr")
    topics = ["/imu/data", "/joint_states"]
    monkeypatch.setattr(export_module, "CHUNK_SIZE", 4)
    bf = BagFrame(gap_bag)
    expected = bf.sync(topics, engine="eager")
    stamp = "joint_states__header.stamp_sec"
    assert expected.height == GAP_ROWS
    assert expected.schema[stamp] == pl.Float64
    assert expected[stamp][:4].is_not_nan().all()  # first chunk fully matched
    assert expected[stamp][GAP_MATCHED:].is_nan().all()

    failed = _export_gap(bf, topics, fmt, tmp_path)
    strings = {c for c, dt in expected.schema.items() if dt == pl.String}
    assert failed == set()

    got = _read_columns(tmp_path, fmt)
    assert got[stamp][0] == expected[stamp][0] > 1.6e9
    assert np.isnan(got[stamp][GAP_MATCHED:]).all(), got[stamp]
    _assert_written_like(got, expected, strings)


@pytest.mark.parametrize("fmt", ["hdf5", "zarr"])
def test_synced_hdf5_zarr_bool_column_unmatched_after_first_chunk(
    gap_bag, tmp_path, monkeypatch, flag_decoder, sync_engine, fmt,
):
    """A non-anchor Boolean column stays Boolean in the synced frame,
    null where unmatched (both engines). HDF5 / Zarr write Booleans as
    float64: 1.0 / 0.0, NaN for a missing value, whatever chunk the
    first null lands in.

    Would catch: the dataset sized as bool from a fully matched first
    chunk, after which the chunk with nulls (an object array) failed the
    column, on both engines.
    """
    if fmt == "zarr":
        pytest.importorskip("zarr")
    monkeypatch.setattr(export_module, "CHUNK_SIZE", 4)
    bf = BagFrame(gap_bag)
    expected = bf.sync(GAP_TOPICS, engine="eager")
    assert expected.schema["flag__data"] == pl.Boolean
    assert expected["flag__data"][:4].null_count() == 0
    assert expected["flag__data"][GAP_MATCHED:].is_null().all()

    failed = _export_gap(bf, GAP_TOPICS, fmt, tmp_path)
    strings = {c for c, dt in expected.schema.items() if dt == pl.String}
    assert failed == set()

    got = _read_columns(tmp_path, fmt)
    np.testing.assert_array_equal(got["flag__data"][:GAP_MATCHED], [1.0, 0.0] * 4)
    assert np.isnan(got["flag__data"][GAP_MATCHED:]).all()
    _assert_written_like(got, expected, strings)


# ---------------------------------------------------------------------------
# A field that starts after the messages the synced table takes its columns
# from. Same outcome as without sync: HDF5, Zarr and .npz keep it, CSV and
# Parquet name it and fail.
# ---------------------------------------------------------------------------

LATE_ROWS = 120
LATE_FROM = 75  # velocity is [] before this message
LATE_TOPICS = ["/imu/data", "/joint_states"]


@pytest.fixture(scope="module")
def late_bag(tmp_path_factory) -> Path:
    from mcap.writer import Writer

    from resurrector.demo.sample_bag import _encode_joint_state

    path = tmp_path_factory.mktemp("late") / "late.mcap"
    with open(path, "wb") as f:
        writer = Writer(f)
        writer.start(profile="ros2", library="resurrector-test")
        channels = {}
        for topic, msg_type in [("/imu/data", "sensor_msgs/msg/Imu"),
                                ("/joint_states", "sensor_msgs/msg/JointState")]:
            sid = writer.register_schema(
                name=msg_type, encoding="ros2msg", data=SCHEMAS[msg_type]["data"].encode(),
            )
            channels[topic] = writer.register_channel(
                topic=topic, message_encoding="cdr", schema_id=sid,
            )
        for i in range(LATE_ROWS):
            t = BASE_TIME_NS + i * 10_000_000
            writer.add_message(channels["/imu/data"], log_time=t, publish_time=t, data=_encode_imu_at(t))
            writer.add_message(
                channels["/joint_states"], log_time=t, publish_time=t,
                data=_encode_joint_state(t // 10**9, t % 10**9, ["a"], [float(i)],
                                         [i * 2.0] if i >= LATE_FROM else [], [1.0]),
            )
        writer.finish()
    return path


@pytest.fixture
def late_setup(monkeypatch):
    """Streaming engine, 16-row chunks, columns from the first 32 messages."""
    monkeypatch.setattr(sync_module, "LARGE_TOPIC_THRESHOLD", 5)
    monkeypatch.setattr(sync_module, "_MIN_READ_CHUNK", 1)
    monkeypatch.setattr(sync_module, "SYNC_CHUNK_SIZE", 16)
    monkeypatch.setattr(sync_module, "SCHEMA_ROWS", 32)
    monkeypatch.setattr(export_module, "CHUNK_SIZE", 50)


VEL = "joint_states__velocity.0"


@pytest.mark.parametrize("hz", [None, 50.0])
@pytest.mark.parametrize("fmt", ["hdf5", "zarr", "numpy"])
def test_synced_export_keeps_a_field_that_starts_late(late_bag, tmp_path, late_setup, fmt, hz):
    """Would catch: the field dropped with a log line and exit 0, or the
    downsampler failing where the chunks gain a column."""
    if fmt == "zarr":
        pytest.importorskip("zarr")
    bf = BagFrame(late_bag)
    expected = bf.sync(LATE_TOPICS, engine="eager")
    if hz:
        expected = downsample_temporal(expected, hz)
    Exporter().export(
        bag_frame=bf, topics=LATE_TOPICS, format=fmt, output_dir=str(tmp_path),
        sync=True, downsample_hz=hz,
    )
    if fmt == "numpy":
        with np.load(tmp_path / "synced.npz") as z:
            got = {k: z[k] for k in z.files}
    else:
        got = _read_columns(tmp_path, fmt)
    assert set(got) == set(expected.columns)
    assert np.isfinite(got[VEL]).sum() == expected[VEL].is_not_nan().sum() > 0
    _assert_written_like(got, expected, {c for c, dt in expected.schema.items() if dt == pl.String})


@pytest.mark.parametrize("anchor", LATE_TOPICS)
@pytest.mark.parametrize("hz", [None, 50, 95, 85, 70, 60, 45, 35])
@pytest.mark.parametrize("fmt", ["parquet", "csv"])
@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_a_synced_table_with_a_late_field_is_the_eager_engines(late_bag, tmp_path, late_setup, monkeypatch, fmt, hz, anchor, engine):
    """Would catch: the export stopping at a field that starts late, or null
    in place of NaN in the rows before it (a number is only null in the
    anchor's own columns), or in the last of them, where a rate takes that
    row with the chunk that has the field."""
    from polars.testing import assert_frame_equal

    if engine == "eager":
        monkeypatch.setattr(sync_module, "LARGE_TOPIC_THRESHOLD", 10**6)
    bf = BagFrame(late_bag)
    want = bf.sync(LATE_TOPICS, engine="eager", anchor=anchor)
    want = downsample_temporal(want, hz) if hz else want
    Exporter().export(bag_frame=bf, topics=LATE_TOPICS, format=fmt, output_dir=str(tmp_path), sync=True, downsample_hz=hz, sync_anchor=anchor)
    assert [p.name for p in tmp_path.iterdir() if not p.name.startswith(".")] == [f"synced.{fmt}"]
    path = tmp_path / f"synced.{fmt}"
    got = pl.read_parquet(path) if fmt == "parquet" else pl.read_csv(path, schema_overrides=want.schema)
    assert got.columns == ([c for c in want.columns if c != VEL] + [VEL] if engine == "streaming" else want.columns)
    before = (want["timestamp_ns"] < BASE_TIME_NS + LATE_FROM * 10_000_000).sum()
    assert got[VEL].is_null().sum() == (before if anchor == LATE_TOPICS[1] else 0) and got[VEL].is_finite().sum() == got.height - before > 0
    assert_frame_equal(got.select(want.columns), want)


def test_random_split_of_a_synced_table_keeps_a_late_field(late_bag, tmp_path, late_setup):
    BagFrame(late_bag).export(
        topics=LATE_TOPICS, format="hdf5", output=str(tmp_path), sync=True,
        split={"train": 0.5, "val": 0.5}, split_strategy="random",
    )
    values = np.concatenate([_read_columns(tmp_path / s, "hdf5")[VEL] for s in ("train", "val")])
    assert sorted(values[np.isfinite(values)]) == [i * 2.0 for i in range(LATE_FROM, LATE_ROWS)]


# ---------------------------------------------------------------------------
# Zarr: small chunks are gathered to whole Zarr chunks before appending.
# ---------------------------------------------------------------------------


def test_in_chunks_of_recuts_rows_and_never_joins_different_columns():
    from resurrector.core.export import _in_chunks_of

    def frame(start, n, **extra):
        return pl.DataFrame({"i": list(range(start, start + n)), **{k: [v] * n for k, v in extra.items()}},
                            schema={"i": pl.Int64, **{k: pl.Float64 for k in extra}})

    chunks = [frame(0, 3), frame(3, 0), frame(3, 4), frame(7, 12), frame(19, 2), frame(21, 6, y=1.0)]
    out = list(_in_chunks_of(chunks, 5))
    assert [c.height for c in out] == [5, 5, 5, 5, 1, 5, 1]
    assert [i for c in out for i in c["i"]] == list(range(27))
    assert [c.columns for c in out][-3:] == [["i"], ["i", "y"], ["i", "y"]]
    assert [c.height for c in _in_chunks_of([frame(0, 0)], 5)] == [0]  # its columns still reach the file
    assert list(_in_chunks_of([], 5)) == []


def test_zarr_appends_whole_chunks_for_a_synced_export(bag, tmp_path, monkeypatch, small_chunks):
    """Would catch: a 64-row append five times into each 320-row Zarr
    chunk, which rewrites the chunk file each time (21% slower on a
    1M-row bag)."""
    pytest.importorskip("zarr")
    monkeypatch.setattr(export_module, "CHUNK_SIZE", 320)
    heights: list[int] = []
    real = export_module._write_numpy_columns

    def spy(chunks, append, *rest):
        def tap():
            for chunk in chunks:
                heights.append(chunk.height)
                yield chunk
        return real(tap(), append, *rest)

    monkeypatch.setattr(export_module, "_write_numpy_columns", spy)
    bf = BagFrame(bag)
    Exporter().export(bag_frame=bf, topics=TOPICS, format="zarr", output_dir=str(tmp_path), sync=True)
    rows = bf.sync(TOPICS).height
    assert heights == [320] * (rows // 320) + ([rows % 320] if rows % 320 else [])
    assert len(_read_columns(tmp_path, "zarr")["timestamp_ns"]) == rows


# ---------------------------------------------------------------------------
# iter_downsample_temporal == each target's nearest row on the concatenation,
# for any chunking. Duplicate timestamps on chunk boundaries are the
# tricky case: the nearest-row pick must still land on the first of a
# run, as np.searchsorted does on the whole column.
# ---------------------------------------------------------------------------


def _nearest_rows(df: pl.DataFrame, hz: float) -> pl.DataFrame:
    """What downsampling means, target by target."""
    ts = df["timestamp_ns"].to_list()
    picks = []
    for target in range(ts[0], ts[-1] + 1, int(1e9 / hz)):
        at = next(i for i, t in enumerate(ts) if t >= target)
        if at > 0 and target - ts[at - 1] < ts[at] - target:
            at -= 1
        picks.append(at)
    return df[list(dict.fromkeys(picks))]


def _split(df: pl.DataFrame, rng: np.random.Generator) -> list[pl.DataFrame]:
    cuts = np.sort(rng.integers(0, df.height + 1, size=rng.integers(0, 8)))
    bounds = [0, *cuts.tolist(), df.height]
    return [df.slice(a, b - a) for a, b in zip(bounds[:-1], bounds[1:])]


@pytest.mark.parametrize("seed", range(40))
def test_iter_downsample_matches_whole_frame(seed):
    rng = np.random.default_rng(seed)
    n = int(rng.integers(1, 300))
    steps = rng.choice([0, 0, 1, 3, 10, 37], size=n)
    ts = 1_000_000 + np.cumsum(steps)
    df = pl.DataFrame({"timestamp_ns": ts, "row": np.arange(n)})
    hz = 1e9 / float(rng.choice([1, 2, 5, 13, 50, 400]))

    chunks = _split(df, rng)
    got = list(iter_downsample_temporal(iter(chunks), hz))

    expected = _nearest_rows(df, hz)
    assert_frame_equal(pl.concat(got), expected)
    assert_frame_equal(downsample_temporal(df, hz), expected)


@pytest.mark.parametrize("ts,cuts", [
    ([0, 5, 5, 5, 9], [2]),        # run of duplicates split across chunks
    ([0, 5, 5, 5, 9], [1, 2, 3]),  # every row its own chunk inside the run
    ([0, 5, 5, 5], [2]),           # stream ends on the run
    ([5, 5, 5, 5], [1, 3]),        # all one timestamp: nothing selected
    ([7], []),                     # single row
    ([0, 10, 20, 30], [1, 2, 3]),
])
def test_iter_downsample_edge_chunkings(ts, cuts):
    df = pl.DataFrame({"timestamp_ns": ts, "row": list(range(len(ts)))})
    bounds = [0, *cuts, df.height]
    chunks = [df.slice(a, b - a) for a, b in zip(bounds[:-1], bounds[1:])]

    for hz in (1e9 / 5, 1e9 / 4, 1e9 / 1):
        got = list(iter_downsample_temporal(iter(chunks), hz))
        assert_frame_equal(pl.concat(got), _nearest_rows(df, hz))


@pytest.mark.parametrize("hz", [1e9, 1e12, 1e300])
def test_a_rate_far_above_the_topics_keeps_every_row(hz):
    """Would have caught: ZeroDivisionError past 1 GHz, and below it one array
    entry per target, 1e12 of them for this topic's silence."""
    df = pl.DataFrame({"timestamp_ns": [0, 5, 10**12, 10**12 + 7]})
    assert_frame_equal(downsample_temporal(df, hz), df)
    assert downsample_temporal(df, 1e-300).height == 1


def test_iter_downsample_empty_stream_yields_nothing():
    assert list(iter_downsample_temporal(iter([]), 10.0)) == []


def test_iter_downsample_is_lazy():
    """Each input chunk is resolved before the next one is pulled."""
    pulled = []

    def chunks():
        for i in range(4):
            pulled.append(i)
            yield pl.DataFrame({"timestamp_ns": np.arange(i * 100, (i + 1) * 100)})

    it = iter_downsample_temporal(chunks(), 1e9 / 10)
    first = next(it)
    assert first.height > 0
    assert pulled == [0]


def test_sync_error_is_one_line_from_the_cli(late_bag, tmp_path, late_setup, monkeypatch):
    """Would catch: a traceback when a sync error stops an export, or the
    file it had started left behind."""
    from typer.testing import CliRunner

    from resurrector.cli.main import app
    from resurrector.core.exceptions import SyncSchemaDriftError

    def stop(*args, **kwargs):
        raise SyncSchemaDriftError(topic_name="/joint_states", column="mode", expected="String", got="Int64")
        yield

    monkeypatch.setattr(sync_module, "_streaming_chunks", stop)
    out = tmp_path / "out"
    result = CliRunner().invoke(app, ["export", str(late_bag), "-t", LATE_TOPICS[0], "-t", LATE_TOPICS[1],
                                      "-f", "hdf5", "-o", str(out), "--sync", "nearest"])
    flat = " ".join(result.output.split())
    assert result.exit_code == 1 and isinstance(result.exception, SystemExit)
    assert "Export failed: Topic '/joint_states' column 'mode' changed dtype" in flat
    assert "Leave '/joint_states' out of the sync" in flat
    assert not out.exists()
