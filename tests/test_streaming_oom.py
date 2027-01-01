"""Memory-regression tests for the v0.4.0 performance contract.

Builds synthetic bags once per session and asserts that every workflow
advertised as bounded-memory in the README keeps peak RSS delta under
its budget. Marked ``@pytest.mark.slow``; opt in via ``pytest -m slow``.
CI runs them in the ``memory-regression`` job.

The bags have 32,500 to 960,000 messages, so the suite runs in minutes. A fixed budget only catches a whole-topic load when that load
costs more than the budget on the fixture; the synced-export bag is
sized for that (its whole synced table costs several hundred MB).
"""

from __future__ import annotations

import gc
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import polars as pl
import psutil
import pytest

from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import LargeTopicError
from resurrector.core.export import Exporter
from resurrector.core.streaming import series_of_view, stream_bucketed_minmax, stream_field_stats
from resurrector.demo.sample_bag import BagConfig, generate_bag


pytestmark = pytest.mark.slow


_LARGE_BAG_DURATION_SEC = 100.0  # 100s × 200 Hz IMU = 20K IMU messages
_LARGE_BAG_CONFIG = BagConfig(
    duration_sec=_LARGE_BAG_DURATION_SEC,
    imu_hz=200.0,
    joint_hz=100.0,
    camera_hz=10.0,
    lidar_hz=5.0,
)


@pytest.fixture(scope="session")
def large_bag(tmp_path_factory):
    """Build a session-scoped synthetic bag for memory tests.

    Cached on disk inside the pytest tmp dir. Built once per session
    even though the suite has many tests.
    """
    cache_dir = tmp_path_factory.mktemp("oom_fixtures")
    bag_path = cache_dir / "large_synth.mcap"
    if not bag_path.exists():
        generate_bag(bag_path, _LARGE_BAG_CONFIG)
    yield bag_path


def _peak_rss_delta_mb(callable_, *args, **kwargs) -> tuple[float, object]:
    """Run ``callable_`` and return (peak RSS delta in MB, return value).

    Forces GC before/after to remove allocator noise. Uses the mid-call
    RSS sampled at the end as the peak — Python's resource module gives
    true peaks but isn't cross-platform; this approximation is fine for
    enforcing "is the peak roughly bounded" rather than measuring exact
    headroom.
    """
    proc = psutil.Process(os.getpid())
    gc.collect()
    baseline = proc.memory_info().rss
    result = callable_(*args, **kwargs)
    gc.collect()
    after = proc.memory_info().rss
    delta_mb = max(0.0, (after - baseline) / (1024 * 1024))
    return delta_mb, result


# ---------------------------------------------------------------------------
# Each test runs one workflow on the synthetic bag and checks the RSS delta.
# Budgets are deliberately generous — we're verifying "bounded by chunk
# size, not bag size", not "uses exactly X MB".
# ---------------------------------------------------------------------------


def test_iter_chunks_bounded(large_bag):
    """Iterating chunks in a tight loop should stay near baseline."""
    bf = BagFrame(large_bag)
    def consume():
        total = 0
        for chunk in bf["/imu/data"].iter_chunks(chunk_size=5_000):
            total += chunk.height
        return total
    delta_mb, total = _peak_rss_delta_mb(consume)
    assert total > 0
    assert delta_mb < 100, f"iter_chunks RSS delta {delta_mb:.1f} MB > 100 MB"


def test_health_report_bounded(large_bag):
    """Streaming health checks should stay bounded."""
    bf = BagFrame(large_bag)
    delta_mb, report = _peak_rss_delta_mb(lambda: bf.health_report())
    assert report.score >= 0
    assert delta_mb < 200, f"health_report RSS delta {delta_mb:.1f} MB > 200 MB"


def test_density_bounded(large_bag):
    """Streaming density should stay bounded."""
    from resurrector.ingest.density import compute_density
    delta_mb, result = _peak_rss_delta_mb(
        lambda: compute_density(large_bag, bins=200),
    )
    assert "/imu/data" in result
    assert delta_mb < 100, f"compute_density RSS delta {delta_mb:.1f} MB > 100 MB"


def test_lerobot_grid_resample_bounded(large_bag):
    """LeRobot's resampler streams chunks onto the frame grid, through the
    path export uses (``_resample_topics``, which finds each topic's
    columns as it goes). Doesn't need LeRobot itself.
    (test_export_lerobot_columns.py::test_resample_topics_streams_its_chunks
    checks the streaming itself; this bag is too small for a whole-topic
    copy to show in RSS.)
    """
    from resurrector.core.lerobot_export import _resample_topics, build_grid

    bf = BagFrame(large_bag)
    grid = build_grid(int(bf.metadata.start_time_ns), int(bf.metadata.end_time_ns), 30)
    delta_mb, (state, names) = _peak_rss_delta_mb(
        lambda: _resample_topics(bf, ["/imu/data"], grid),
    )
    assert state.shape == (len(grid), len(names)) and names
    assert delta_mb < 100, f"_resample_topics RSS delta {delta_mb:.1f} MB > 100 MB"


def test_late_column_peak_candidates_stay_bounded():
    def chunks():
        for i in range(200):
            t = pl.arange(i * 5000, (i + 1) * 5000, eager=True)
            frame = pl.DataFrame({"timestamp_ns": t, "force": t % 137})
            if i == 199:
                frame = frame.with_columns(pl.lit(1).alias("new_joint"))
            yield frame

    delta_mb, df = _peak_rss_delta_mb(
        lambda: stream_bucketed_minmax(chunks(), num_buckets=1000, time_range=(0, 999_999)))
    assert df.height <= 2000 and df["force"].max() == 136
    assert delta_mb < 100, f"Peak candidates used {delta_mb:.1f} MB"


def test_stream_bucketed_minmax_bounded(large_bag):
    """Stream-aggregating /imu through bucketed min/max should stay bounded."""
    bf = BagFrame(large_bag)
    view = bf["/imu/data"]
    bag_start = int(bf.metadata.start_time_ns)
    bag_end = int(bf.metadata.end_time_ns)
    delta_mb, df = _peak_rss_delta_mb(
        lambda: stream_bucketed_minmax(
            view.iter_chunks(),
            num_buckets=200,
            time_range=(bag_start, bag_end),
        ),
    )
    assert df.height > 0
    assert df.height <= 2 * 200
    assert delta_mb < 100, (
        f"stream_bucketed_minmax RSS delta {delta_mb:.1f} MB > 100 MB"
    )


@pytest.mark.parametrize("what", ["series", "stats"])
def test_plot_series_and_stats_bounded(large_bag, what):
    """The dashboard's plots and Statistics cell read a whole topic in one bounded pass."""
    bf = BagFrame(large_bag)
    view = bf["/imu/data"]
    if what == "series":
        delta_mb, out = _peak_rss_delta_mb(lambda: series_of_view(
            view, max_points=800,
            bag_start_ns=int(bf.metadata.start_time_ns), bag_end_ns=int(bf.metadata.end_time_ns)))
        assert out and all(len(t) <= 800 for t, _ in out.values())
    else:
        delta_mb, (messages, out) = _peak_rss_delta_mb(lambda: stream_field_stats(view.iter_chunks()))
        assert messages == view.message_count and out
    assert delta_mb < 100, f"{what} RSS delta {delta_mb:.1f} MB > 100 MB"


def test_streaming_sync_bounded(large_bag):
    """Streaming sync of /imu vs /joint_states should stay bounded."""
    bf = BagFrame(large_bag)
    delta_mb, result = _peak_rss_delta_mb(
        lambda: bf.sync(
            ["/joint_states", "/imu/data"],
            method="nearest",
            tolerance_ms=50.0,
            anchor="/joint_states",
            engine="streaming",
            out_of_order="reorder",
            max_lateness_ms=100.0,
        ),
    )
    assert result.height > 0
    assert delta_mb < 300, (
        f"streaming sync RSS delta {delta_mb:.1f} MB > 300 MB"
    )


_SYNC_EXPORT_BAG_CONFIG = BagConfig(
    duration_sec=100.0,
    imu_hz=1000.0,   # 100K anchor rows: enough that the whole synced table
    joint_hz=100.0,  # costs several hundred MB, far past the budget below
    camera_hz=0.0,
    lidar_hz=0.0,
    include_tf=False,
    include_compressed=False,
)

# Runs in a fresh interpreter so ru_maxrss (the true peak, which
# _peak_rss_delta_mb can't see: it samples RSS after the call) belongs
# to this export alone.
_SYNC_EXPORT_CHILD = """
import json, resource, sys
from resurrector.core import export as export_module
from resurrector.core import sync as sync_module
from resurrector.core.bag_frame import BagFrame
from resurrector.core.export import ExportError, Exporter

bag, out, downsample, fmt = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
# Default chunk sizes: the budget is checked at what users get.
# Route engine='auto' to the streaming engine, the one big bags get.
sync_module.LARGE_TOPIC_THRESHOLD = 0

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

bf = BagFrame(bag)
bf.metadata
before = peak_bytes()
failed = []
try:
    Exporter().export(
        bag_frame=bf, topics=["/imu/data", "/joint_states"], format=fmt,
        output_dir=out, sync=True,
        downsample_hz=float(downsample) if downsample != "none" else None,
    )
except ExportError as e:
    failed = sorted(f.column for f in e.failures)
delta_mb = (peak_bytes() - before) / 2**20
strings = "joint_states__header.frame_id"
if fmt == "parquet":
    import pyarrow.parquet as pq
    rows = string_rows = pq.read_metadata(f"{out}/synced.parquet").num_rows
elif fmt == "hdf5":
    import h5py
    with h5py.File(f"{out}/synced.h5", "r") as f:
        rows = f["synced/timestamp_ns"].shape[0]
        string_rows = f["synced"][strings].shape[0]
else:
    import zarr
    group = zarr.open_group(f"{out}/synced.zarr", mode="r")
    rows = group["timestamp_ns"].shape[0]
    string_rows = group[strings].shape[0]
print(json.dumps({
    "delta_mb": delta_mb, "rows": rows, "string_rows": string_rows, "failed": failed,
}))
"""


@pytest.fixture(scope="session")
def sync_export_bag(tmp_path_factory):
    path = tmp_path_factory.mktemp("oom_sync_export") / "sync_export.mcap"
    generate_bag(path, _SYNC_EXPORT_BAG_CONFIG)
    yield path


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("fmt,downsample", [
    ("parquet", "none"), ("parquet", "50"), ("hdf5", "none"), ("zarr", "none"),
])
def test_synced_export_bounded(sync_export_bag, tmp_path, fmt, downsample):
    """Synced export (CLI --sync, the rlds / training-tabular / multimodal
    presets) streams, so its peak RSS doesn't grow with the bag.

    Would catch: the synced table built in memory before writing. On
    this bag that path peaked around 500 MB (and grows with the bag);
    the streamed path stays near 130 MB at the default chunk sizes, the
    same at 3x the rows. Also catches a sync chunk default as large as
    the old 50K rows (350-385 MB here). HDF5 and Zarr (the multimodal
    preset) go through the same stream plus a per-chunk dtype
    conversion, the header.frame_id strings included.
    """
    import resurrector

    if fmt == "zarr":
        pytest.importorskip("zarr")

    src_root = str(Path(resurrector.__file__).resolve().parents[1])
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        p for p in (src_root, env.get("PYTHONPATH")) if p
    )
    proc = subprocess.run(
        [sys.executable, "-c", _SYNC_EXPORT_CHILD,
         str(sync_export_bag), str(tmp_path / "out"), downsample, fmt],
        capture_output=True, text=True, env=env, check=False,
    )
    assert proc.returncode == 0, proc.stderr
    result = json.loads(proc.stdout.strip().splitlines()[-1])

    expected_rows = 100_000 if downsample == "none" else 5_000
    assert abs(result["rows"] - expected_rows) <= 1
    assert result["failed"] == []
    assert result["string_rows"] == result["rows"]
    assert result["delta_mb"] < 200, (
        f"synced export peak RSS delta {result['delta_mb']:.1f} MB > 200 MB"
    )


_JOINED_SYNC_CHILD = """
import json, resource, sys
from resurrector import concatenate_bags
from resurrector.core.sync import iter_synchronize, views_of

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

views = views_of(concatenate_bags(sys.argv[1:], mode="index"), ["/a", "/b"])
for _ in views["/a"].iter_chunks(1000):  # load the decoder
    break
before, rows = peak_bytes(), 0
for chunk in iter_synchronize(views, tolerance_ms=1, anchor="/a", engine="streaming"):
    rows += int(chunk["b__x"].is_not_nan().sum())
print(json.dumps({"delta_mb": (peak_bytes() - before) / 2**20, "matched": rows}))
"""


@pytest.fixture(scope="session")
def bags_to_join(tmp_path_factory):
    """Four bags of /a and /b at 1 kHz: ``{(messages of a topic, seconds from one bag's start to the next's): paths}``."""
    from tests.fixtures import mcap_bytes

    root, made = tmp_path_factory.mktemp("oom_joined"), {}
    for n in 25_000, 100_000:
        for apart in 1000, 2:
            made[n, apart] = [root / f"{n}_{apart}_{i}.mcap" for i in range(4)]
            for i, path in enumerate(made[n, apart]):
                times = range((1000 + i * apart) * 10**9, (1000 + i * apart) * 10**9 + n * 10**6, 10**6)
                chunks = [[(topic, t + 1000 * (topic == "/b")) for t in times[k:k + 2000] for topic in ("/a", "/b")] for k in range(0, n, 2000)]
                mcap_bytes.write(path, chunks)
    return made


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("apart", [1000, 2], ids=["later first", "at once"])
def test_sync_of_joined_bags_bounded(bags_to_join, apart):
    """Joined bags that are read again for the rows of each, or merged by
    time. Would catch: what was read of them kept. Measured Dec 30: 35 and 38 MB
    for 100,000 and 400,000 messages of each topic, and 44 and 46 MB at once."""
    got = {}
    for n in 25_000, 100_000:
        paths = bags_to_join[n, apart][::-1]
        done = subprocess.run([sys.executable, "-c", _JOINED_SYNC_CHILD, *map(str, paths)], capture_output=True, text=True, timeout=600)
        assert done.returncode == 0, done.stderr[-2000:]
        got[n] = json.loads(done.stdout.strip().splitlines()[-1])
        assert got[n]["matched"] == 4 * n
    assert got[100_000]["delta_mb"] < 100, got
    assert got[100_000]["delta_mb"] - got[25_000]["delta_mb"] < 12, got


_SYNC_SMALL_CHUNK_CHILD = """
import json, resource, sys
import polars as pl
from resurrector.core.sync import iter_synchronize

class Text:
    \"\"\"60,000 messages of 4 KB text, made as they are read.\"\"\"
    message_type, undecodable_reason, message_count = "std_msgs/msg/String", None, 60_000
    def __init__(self, name): self.name = name
    def iter_chunks(self, chunk_size=50_000):
        for start in range(0, self.message_count, chunk_size):
            r = range(start, min(start + chunk_size, self.message_count))
            yield pl.DataFrame({"timestamp_ns": [i * 1000 for i in r], "data": [f"{i:08d}" * 512 for i in r]})

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

views = {t: Text(t) for t in ("/a", "/b", "/c", "/d")}
for c in views["/a"].iter_chunks(1000): pass
before, rows = peak_bytes(), 0
for c in iter_synchronize(views, engine="streaming", tolerance_ms=float(sys.argv[1]), chunk_size=1000): rows += c.height
print(json.dumps({"delta_mb": (peak_bytes() - before) / 2**20, "rows": rows}))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("tolerance_ms", ["1e-6", "inf"])
def test_sync_memory_follows_a_small_chunk_size(tolerance_ms):
    """Would catch: the 50,000 messages read for the columns held in
    memory whatever ``chunk_size`` is (about 800 MB of text here), or every
    message within the tolerance."""
    import resurrector

    src_root = str(Path(resurrector.__file__).resolve().parents[1])
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(p for p in (src_root, env.get("PYTHONPATH")) if p)
    proc = subprocess.run([sys.executable, "-c", _SYNC_SMALL_CHUNK_CHILD, tolerance_ms],
                          capture_output=True, text=True, env=env, check=False)
    assert proc.returncode == 0, proc.stderr
    result = json.loads(proc.stdout.strip().splitlines()[-1])
    assert result["rows"] == 60_000
    assert result["delta_mb"] < 300, f"small-chunk sync peak RSS delta {result['delta_mb']:.1f} MB > 300 MB"


_SYNC_HELD_TEXT_CHILD = """
import json, resource, sys
import polars as pl
from resurrector.core.sync import start_sync

class View:
    message_type, undecodable_reason = "t/msg/X", None
    def __init__(self, name, columns): self.name, self.columns, self.message_count = name, columns, len(columns["timestamp_ns"])
    def iter_chunks(self, chunk_size=50_000): yield pl.DataFrame(self.columns)

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

rows, hz, size = 10_000, float(sys.argv[1]) or None, int(sys.argv[2])
views = {"/a": View("/a", {"timestamp_ns": [i * 10_000_000 for i in range(rows)], "n": range(rows)}),
         "/b": View("/b", {"timestamp_ns": [0], "data": ["x" * 100_000]})}
before, got = peak_bytes(), 0
for c in start_sync(views, method="sample_and_hold", anchor="/a", engine="streaming", downsample_hz=hz, chunk_size=size): got += c["b__data"].count()
print(json.dumps({"delta_mb": (peak_bytes() - before) / 2**20, "rows": got}))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("hz, rows", [(0, 10_000), (10, 1_000)])
def test_sync_with_a_long_text_in_each_row_bounded(hz, rows):
    """A robot description of 100 KB, held in each row, read 100 rows (10 MB)
    at a time. Would catch: 5,000 rows of it held to be counted together, 500 MB."""
    proc = subprocess.run([sys.executable, "-c", _SYNC_HELD_TEXT_CHILD, str(hz), "100"],
                          capture_output=True, text=True, timeout=600)
    assert proc.returncode == 0, proc.stderr[-2000:]
    got = json.loads(proc.stdout.strip().splitlines()[-1])
    assert got["rows"] == rows
    assert got["delta_mb"] < 150, got


def test_parquet_export_bounded(large_bag):
    """Streaming parquet export should stay bounded."""
    # The export's first call imports pyarrow.parquet, which is ~20 MB of
    # RSS on its own and grows with each pyarrow release. Import it first so
    # the delta measures the export, which is what this test bounds.
    import pyarrow.parquet  # noqa: F401

    bf = BagFrame(large_bag)
    with tempfile.TemporaryDirectory() as d:
        delta_mb, _ = _peak_rss_delta_mb(
            lambda: Exporter().export(
                bag_frame=bf, topics=["/imu/data"], format="parquet",
                output_dir=str(d),
            ),
        )
    assert delta_mb < 100, f"parquet export RSS delta {delta_mb:.1f} MB > 100 MB"


def test_random_split_export_bounded(large_bag):
    """The random split streams one pass per split (it used to concatenate
    each whole topic). tests/test_splits.py checks the chunk bound
    structurally; this is the RSS view of the same path."""
    from resurrector.core.splits import split_export

    bf = BagFrame(large_bag)
    with tempfile.TemporaryDirectory() as d:
        delta_mb, _ = _peak_rss_delta_mb(
            lambda: split_export(
                bag_frame=bf, topics=["/imu/data", "/joint_states"], output=Path(d),
                split={"train": 0.8, "val": 0.2}, strategy="random", format="hdf5",
            ),
        )
    assert delta_mb < 150, f"random split RSS delta {delta_mb:.1f} MB > 150 MB"


def test_hdf5_export_bounded(large_bag):
    """Streaming HDF5 export uses resizable datasets (append per chunk).

    Peak RSS should stay near baseline like parquet. h5py's gzip
    compression adds some allocator noise; budget is generous.
    """
    bf = BagFrame(large_bag)
    with tempfile.TemporaryDirectory() as d:
        delta_mb, _ = _peak_rss_delta_mb(
            lambda: Exporter().export(
                bag_frame=bf, topics=["/imu/data"], format="hdf5",
                output_dir=str(d),
            ),
        )
    assert delta_mb < 150, f"hdf5 export RSS delta {delta_mb:.1f} MB > 150 MB"


def test_zarr_export_bounded(large_bag):
    """Streaming Zarr export appends to chunked arrays per chunk, the
    header.frame_id strings (variable-length UTF-8) included.

    Skips if zarr (in [all-exports]) isn't installed in this venv.
    """
    zarr = pytest.importorskip("zarr")
    bf = BagFrame(large_bag)
    with tempfile.TemporaryDirectory() as d:
        delta_mb, _ = _peak_rss_delta_mb(
            lambda: Exporter().export(
                bag_frame=bf, topics=["/imu/data"], format="zarr",
                output_dir=str(d),
            ),
        )
        frame_ids = zarr.open(f"{d}/imu_data.zarr", mode="r")["header.frame_id"]
        assert frame_ids.shape[0] == bf["/imu/data"].message_count
    assert delta_mb < 150, f"zarr export RSS delta {delta_mb:.1f} MB > 150 MB"


def test_csv_export_bounded(large_bag):
    """Streaming CSV export writes per-chunk; only one chunk in memory at a time."""
    bf = BagFrame(large_bag)
    with tempfile.TemporaryDirectory() as d:
        delta_mb, _ = _peak_rss_delta_mb(
            lambda: Exporter().export(
                bag_frame=bf, topics=["/imu/data"], format="csv",
                output_dir=str(d),
            ),
        )
    assert delta_mb < 100, f"csv export RSS delta {delta_mb:.1f} MB > 100 MB"


def test_numpy_export_under_cap_bounded(large_bag):
    """NumPy export of a topic under NUMPY_HARD_CAP succeeds with reasonable
    memory. /imu at 200Hz × 100s = 20K rows, well under 1M."""
    bf = BagFrame(large_bag)
    with tempfile.TemporaryDirectory() as d:
        delta_mb, _ = _peak_rss_delta_mb(
            lambda: Exporter().export(
                bag_frame=bf, topics=["/imu/data"], format="numpy",
                output_dir=str(d),
            ),
        )
    # NumPy isn't streaming — bounded by total array size, not chunk
    # size. For 20K IMU rows this is ~few MB; loose budget for safety.
    assert delta_mb < 200, f"numpy export RSS delta {delta_mb:.1f} MB > 200 MB"


_LATE_COLUMNS_CHILD = """
import json, resource, sys
from pathlib import Path
import numpy as np
import polars as pl
from resurrector.core.export import _stream_csv, _stream_parquet

out, fmt = Path(sys.argv[1]), sys.argv[2]
chunk, chunks, late, columns = 20_000, 100, 90, 10
values = np.random.default_rng(0).random((columns, chunk))

def table():
    for i in range(chunks):
        yield pl.DataFrame({f"{c}": values[c] for c in range(columns)} | ({"late": values[0]} if i >= late else {}))

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

before = peak_bytes()
(_stream_parquet if fmt == "parquet" else _stream_csv)(table(), out, "t")
delta_mb = (peak_bytes() - before) / 2**20
read = (pl.scan_parquet if fmt == "parquet" else pl.scan_csv)(out / f"t.{fmt}")
print(json.dumps({"delta_mb": delta_mb, "rows": read.select(pl.len(), pl.col("late").count().alias("late")).collect().row(0)}))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("fmt", ["parquet", "csv"])
def test_file_with_a_late_column_is_written_again_bounded(tmp_path, fmt):
    """A column that starts after 1.8M of 2M rows: those rows are written
    again with it, a piece at a time. Would catch: them read back whole."""
    proc = subprocess.run([sys.executable, "-c", _LATE_COLUMNS_CHILD, str(tmp_path), fmt],
                          capture_output=True, text=True, timeout=600)
    assert proc.returncode == 0, proc.stderr[-2000:]
    got = json.loads(proc.stdout.strip().splitlines()[-1])
    assert got["rows"] == [2_000_000, 200_000]
    assert got["delta_mb"] < 100, got


_NPZ_TEXT_CHILD = """
import json, resource, sys
from pathlib import Path
import polars as pl
from resurrector.core.export import _stream_numpy

out, rows, chunk, width = Path(sys.argv[1]), 150_000, 50_000, 500

def chunks():
    for start in range(0, rows, chunk):
        s = ["base_link"] * chunk
        s[0] = "x" * width
        yield pl.DataFrame({"timestamp_ns": range(start, start + chunk), "s": s})

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

before = peak_bytes()
_stream_numpy(chunks(), out, "t")
print(json.dumps({
    "delta_mb": (peak_bytes() - before) / 2**20,
    "fixed_mb": rows * width * 4 / 2**20,
}))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
def test_npz_text_column_holds_one_fixed_width_copy(tmp_path):
    """``.npz`` text is fixed width, so a column costs rows x its longest
    value, unavoidably. Writing it must not cost that twice: per-chunk
    ``<U`` arrays plus their concatenation peaked near 2x here (each chunk
    holds one 500-character value); the column filled part by part from
    object arrays stays near 1x.
    """
    import resurrector

    src_root = str(Path(resurrector.__file__).resolve().parents[1])
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        p for p in (src_root, env.get("PYTHONPATH")) if p
    )
    proc = subprocess.run(
        [sys.executable, "-c", _NPZ_TEXT_CHILD, str(tmp_path)],
        capture_output=True, text=True, env=env, check=False,
    )
    assert proc.returncode == 0, proc.stderr
    result = json.loads(proc.stdout.strip().splitlines()[-1])
    assert result["delta_mb"] < 1.5 * result["fixed_mb"], (
        f".npz text export peak RSS delta {result['delta_mb']:.0f} MB for a "
        f"{result['fixed_mb']:.0f} MB fixed-width column"
    )


_WIDE_TYPE = "resurrector_test/msg/Wide"
_WIDE_ROWS, _WIDE_LATE_FROM, _WIDE_COLS = 120_000, 100_000, 50

_IPC_WIDEN_CHILD = f"""
import json, resource, struct, sys
import polars as pl
from resurrector.core.bag_frame import BagFrame
from resurrector.ingest.parser import register_decoder

def decode(data):
    (i,) = struct.unpack_from("<I", data, 4)
    row = {{f"f{{k}}": float(i + k) for k in range({_WIDE_COLS})}}
    if i >= {_WIDE_LATE_FROM}:
        row["late"] = float(i)
    return row

register_decoder("{_WIDE_TYPE}", decode)

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

view = BagFrame(sys.argv[1])["/wide"]
view.message_count
before = peak_bytes()
with view.materialize_ipc_cache(chunk_size=2_000) as cache:
    delta_mb = (peak_bytes() - before) / 2**20
    late = cache.scan().select(pl.col("late").drop_nulls().len()).collect().item()
    rows = cache.scan().select(pl.len()).collect().item()
print(json.dumps({{"delta_mb": delta_mb, "rows": rows, "late": late}}))
"""


@pytest.fixture(scope="session")
def wide_bag(tmp_path_factory):
    """/wide: 50 float fields per message, plus ``late`` from message
    100 000 on, so the IPC cache is widened after 100k rows."""
    import struct

    from mcap.writer import Writer

    path = tmp_path_factory.mktemp("oom_wide") / "wide.mcap"
    with open(path, "wb") as f:
        writer = Writer(f)
        writer.start(profile="ros2", library="resurrector-test")
        sid = writer.register_schema(name=_WIDE_TYPE, encoding="ros2msg", data=b"uint32 i\n")
        cid = writer.register_channel(topic="/wide", message_encoding="cdr", schema_id=sid)
        for i in range(_WIDE_ROWS):
            t = 1_700_000_000_000_000_000 + i * 1_000_000
            writer.add_message(cid, log_time=t, publish_time=t,
                               data=b"\x00\x01\x00\x00" + struct.pack("<I", i))
        writer.finish()
    yield path


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
def test_ipc_cache_widening_bounded(wide_bag):
    """A column that first appears after 100k rows widens the cached IPC
    file, which rewrites those rows. The rewrite goes a batch at a time:
    about 59 MB here against 48 MB with no widening, the same at 300k
    rows. Reading the cached rows back whole peaked at 125 MB here and
    251 MB at 300k rows."""
    import resurrector

    src_root = str(Path(resurrector.__file__).resolve().parents[1])
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        p for p in (src_root, env.get("PYTHONPATH")) if p
    )
    proc = subprocess.run(
        [sys.executable, "-c", _IPC_WIDEN_CHILD, str(wide_bag)],
        capture_output=True, text=True, env=env, check=False,
    )
    assert proc.returncode == 0, proc.stderr
    result = json.loads(proc.stdout.strip().splitlines()[-1])
    assert result["rows"] == _WIDE_ROWS
    assert result["late"] == _WIDE_ROWS - _WIDE_LATE_FROM
    assert result["delta_mb"] < 90, (
        f"IPC cache widening peak RSS delta {result['delta_mb']:.1f} MB > 90 MB"
    )


def test_numpy_export_over_cap_raises(large_bag, monkeypatch):
    """NumPy export above NUMPY_HARD_CAP must raise LargeTopicError."""
    from resurrector.core import export as export_module
    monkeypatch.setattr(export_module, "NUMPY_HARD_CAP", 100)
    bf = BagFrame(large_bag)
    with tempfile.TemporaryDirectory() as d:
        with pytest.raises(LargeTopicError):
            Exporter().export(
                bag_frame=bf, topics=["/imu/data"], format="numpy",
                output_dir=str(d),
            )


# ---------------------------------------------------------------------------
# Agent tools: each whole-bag tool runs on a 1x and an 8x bag in a fresh
# interpreter. The result must fit the output budget, and peak RSS must not
# grow with the bag (a tool that loaded the whole topic would add ~100 MB
# on the 8x bag).
# ---------------------------------------------------------------------------

_AGENT_BAG_BASE = dict(
    imu_hz=1000.0, joint_hz=100.0, camera_hz=0.0, lidar_hz=0.0,
    include_tf=False, include_compressed=False,
)

_AGENT_TOOL_CHILD = """
import json, resource, sys
from resurrector.agent import budget, tools

name, args, out = sys.argv[1], json.loads(sys.argv[2]), sys.argv[3]
if name == "sync_topics":
    # Route engine='auto' to the streaming engine, the one big bags get.
    # Under 1M messages per topic, sync is eager by design (see sync.py).
    from resurrector.core import sync as sync_module
    sync_module.LARGE_TOPIC_THRESHOLD = 0

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

ctx = tools.make_context(out)
# Warm decoders, pydantic and the bag summary on a tiny window, without
# touching the health cache the measured call may need to fill.
warm_bag = sys.argv[4] if len(sys.argv) > 4 else args["bag"]  # compare_bags, run_qc, find_bags take no bag
warm = tools.call("read_series", {"bag": warm_bag, "topic": "/imu/data",
                                  "fields": ["linear_acceleration.x"], "start": 0.0, "end": 0.01}, ctx)
assert "error" not in warm, warm
before = peak_bytes()
result = tools.call(name, args, ctx)
print(json.dumps({
    "delta_mb": (peak_bytes() - before) / 2**20,
    "bytes": len(json.dumps(result)),
    "max_bytes": budget.max_bytes(),
    "error": result.get("error"),
}))
"""


@pytest.fixture(scope="session")
def agent_bags(tmp_path_factory):
    root = tmp_path_factory.mktemp("oom_agent")
    bags = {}
    for label, seconds in (("1x", 100.0), ("8x", 800.0)):
        path = root / f"agent_{label}.mcap"
        generate_bag(path, BagConfig(duration_sec=seconds, **_AGENT_BAG_BASE))
        bags[label] = path
    yield bags


def _run_agent_tool(name, args, tmp_path, label, warm_bag=None, child=_AGENT_TOOL_CHILD):
    env = {**os.environ, "RESURRECTOR_HOME": str(tmp_path / f"home_{label}")}
    env.pop("RESURRECTOR_AGENT_LOG", None)
    proc = subprocess.run(
        [sys.executable, "-c", child, name, json.dumps(args), str(tmp_path / f"out_{label}"),
         *([str(warm_bag)] if warm_bag else [])],
        capture_output=True, text=True, env=env, timeout=600,
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    return json.loads(proc.stdout.strip().splitlines()[-1])


def _fill(template, bag, contract=None):
    values = {"{bag}": str(bag), "{dir}": str(Path(bag).parent), "{contract}": str(contract)}
    return {k: values.get(v, v) if isinstance(v, str) else v for k, v in template.items()}


_RLDS_CHILD = """
import json, resource, sys
from tests.fixtures.rlds import fake_tensorflow

sys.modules["tensorflow"] = fake_tensorflow()
from resurrector.core import sync as sync_module
from resurrector.core.bag_frame import BagFrame

sync_module.LARGE_TOPIC_THRESHOLD = 0  # the streaming engine, the one big bags get

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

bag, out = sys.argv[1:]
bf = BagFrame(bag)
next(bf["/imu/data"].iter_chunks(1000))  # load the decoder
before = peak_bytes()
bf.export(topics=["/imu/data", "/joint_states"], format="rlds", sync=True, output=out)
print(json.dumps({"delta_mb": (peak_bytes() - before) / 2**20}))
"""


_SYNC_ROUTE_CHILD = """
import json, resource, sys
from fastapi.testclient import TestClient
from resurrector.dashboard.api import app
from resurrector.dashboard.synced_table import synced_tables
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

db, client, ids = BagIndex(), TestClient(app), []
for bag in sys.argv[1:]:
    ids.append(index_bag(db, scan_path(bag)[0])[0])
db.close()
peaks = []
for i in ids:
    r = client.get(f"/api/bags/{i}/sync", params={"topics": "/imu/data,/joint_states", "limit": 50, "around_sec": 50})
    assert r.status_code == 200, r.text
    peaks.append((r.json()["total"], peak_bytes() / 2**20))
print(json.dumps(peaks))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
def test_dashboard_sync_bounded(agent_bags, tmp_path):
    """50 rows of a synced table, asked for as the page does. Would catch: a
    table, or its topics, loaded whole. Measured Dec 26: 0 MB more for 8x the
    rows, and 153 MB with the topics loaded."""
    env = {**os.environ, "RESURRECTOR_HOME": str(tmp_path), "RESURRECTOR_ALLOWED_ROOTS": str(agent_bags["1x"].parent)}
    done = subprocess.run([sys.executable, "-c", _SYNC_ROUTE_CHILD, *(str(agent_bags[k]) for k in ("1x", "8x"))],
                          capture_output=True, text=True, env=env, timeout=600)
    assert done.returncode == 0, done.stderr[-2000:]
    (small, before), (large, after) = json.loads(done.stdout.strip().splitlines()[-1])
    assert (small, large) == (100_000, 800_000)
    assert after - before < 60, f"8x the rows took {after - before:.0f} MB more"


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
def test_rlds_export_bounded(agent_bags, tmp_path):
    """An episode is one record, which TFDS reads whole, but it is written
    in pieces. Would catch: the record (273 MB for the 800 s bag) built in
    memory. Measured Dec 23: 86 and 105 MB."""
    root = Path(__file__).resolve().parents[1]
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, (str(root), os.environ.get("PYTHONPATH"))))}
    got = {}
    for label, bag in agent_bags.items():
        proc = subprocess.run([sys.executable, "-c", _RLDS_CHILD, str(bag), str(tmp_path / label)],
                              capture_output=True, text=True, env=env, timeout=600)
        assert proc.returncode == 0, proc.stderr[-2000:]
        got[label] = json.loads(proc.stdout.strip().splitlines()[-1])
    assert got["1x"]["delta_mb"] < 150, got
    assert got["8x"]["delta_mb"] - got["1x"]["delta_mb"] < 40, got


# The other tools, so every tool has a case or a reason (DA-E2E-13). Not here:
# get_frame decodes one frame found through the frame index (the agent bags
# have no camera); load_definitions reads .msg files, never a bag. export
# takes /imu/data only: /joint_states at 100 Hz is under one 50,000-row
# chunk on the 1x bag (29 MB) and one full chunk on the 8x (146 MB of
# JointState rows), so its 1x-to-8x growth measures the chunk filling up.
# The export's memory levels off later than the other tools': 128, 150, 172,
# 174 and 176 MB for 0.1, 0.25, 0.8, 1.6 and 3.2 million messages (Python
# 3.12, polars 2.2, Dec 24; 120 to 145 MB on polars 1.42), hence its limit.
@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("name,template,cap_mb,growth_mb", [
    ("bag_summary", {"bag": "{bag}"}, 150, 40),
    ("compare_bags", {"a": "{bag}", "b": "{bag}"}, 150, 40),
    ("find_bags", {"path": "{dir}"}, 150, 40),
    ("run_qc", {"path": "{bag}"}, 150, 40),
    ("run_qc", {"path": "{bag}", "contract": "{contract}"}, 150, 40),
    ("export", {"bag": "{bag}", "topics": ["/imu/data"]}, 200, 65),
])
def test_agent_tool_bounded_more(agent_bags, tmp_path, name, template, cap_mb, growth_mb):
    contract = tmp_path / "contract.json"
    contract.write_text(json.dumps({"version": 1, "topics": {"/imu/data": {"type": "sensor_msgs/msg/Imu"}, "/gone": {
        "type": "std_msgs/msg/Bool"}}, "tf_frames": []}))
    runs = {label: _run_agent_tool(name, _fill(template, path, contract), tmp_path, label, warm_bag=path)
            for label, path in agent_bags.items()}
    for label, r in runs.items():
        assert r["error"] is None, f"{name} on {label}: {r['error']}"
        assert r["bytes"] <= r["max_bytes"], f"{name} on {label}: {r['bytes']} B over the output budget"
    small, big = runs["1x"]["delta_mb"], runs["8x"]["delta_mb"]
    assert big < cap_mb, f"{name} peak RSS delta {big:.1f} MB > {cap_mb} MB on the 8x bag"
    assert big - small < growth_mb, f"{name} peak RSS grew {big - small:.1f} MB from the 1x to the 8x bag"


@pytest.fixture(scope="session")
def joint_state_bags(tmp_path_factory):
    """/joint_states alone, 200K and 800K messages: four and sixteen full chunks."""
    from mcap.reader import make_reader
    from mcap.writer import Writer

    root = tmp_path_factory.mktemp("oom_joint_states")
    generate_bag(root / "one.mcap", BagConfig(duration_sec=100.0, **_AGENT_BAG_BASE))
    with open(root / "one.mcap", "rb") as f:
        rows = [(m.log_time, m.data, s) for s, _, m in make_reader(f).iter_messages(topics=["/joint_states"])]
    bags = {}
    for label, times in (("4x", 20), ("16x", 80)):
        with open(root / f"{label}.mcap", "wb") as f:
            w = Writer(f)
            w.start(profile="ros2", library="resurrector-tests")
            schema = rows[0][2]
            channel = w.register_channel("/joint_states", "cdr", w.register_schema(schema.name, schema.encoding, schema.data))
            for k in range(times):
                for t, data, _ in rows:
                    w.add_message(channel, log_time=t + k * 100 * 10**9, publish_time=t, data=data)
            w.finish()
        bags[label] = root / f"{label}.mcap"
    yield bags


# On the 1x and 8x bags /joint_states only fills its first chunk, so neither shows whether memory levels
# off after it. Measured Dec 25 at 240K, 720K and 1.44M messages: export 207-219, 242-255 and 201-243 MB,
# topic_stats 165-196, 193-209 and 176-205 MB.
@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("name,extra", [
    ("export", {"topics": ["/joint_states"]}), ("topic_stats", {"topic": "/joint_states"}),
])
def test_agent_tool_levels_off_after_the_first_chunk(joint_state_bags, tmp_path, name, extra):
    child = _AGENT_TOOL_CHILD.replace('"/imu/data"', '"/joint_states"').replace('["linear_acceleration.x"]', '["position.0"]')
    runs = {label: _run_agent_tool(name, {"bag": str(path), **extra}, tmp_path, label, child=child)
            for label, path in joint_state_bags.items()}
    assert not [r["error"] for r in runs.values() if r["error"]]
    small, big = runs["4x"]["delta_mb"], runs["16x"]["delta_mb"]
    assert big < 300, f"{name} peak RSS delta {big:.1f} MB on 800K messages"
    assert big - small < 65, f"{name} peak RSS grew {big - small:.1f} MB from 200K to 800K messages"


_ACTION_CHECK_CHILD = """
import json, resource, sys
from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import NotAnActionError
from resurrector.core.export import check_actions
from resurrector.core.rows_taken import Rows

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

path, topic, format, hz = sys.argv[1:]
bag = BagFrame(path)
next(bag[topic].iter_chunks(10))  # load the decoder
before = peak_bytes()
refused = ""
try:
    check_actions([(bag, bag.topic_names)], [topic], Rows(format, float(hz) or None, anchor="/obs"))
except NotAnActionError as e:
    refused = str(e)
print(json.dumps({"delta_mb": (peak_bytes() - before) / 2**20, "whole": bag[topic]._find_left_out(False).complete, "refused": refused}))
"""


def _action_check(bags, topic, format, hz, refused=""):
    got = {}
    for label, bag in bags.items():
        proc = subprocess.run([sys.executable, "-c", _ACTION_CHECK_CHILD, str(bag), topic, format, str(hz)],
                              capture_output=True, text=True, timeout=600)
        assert proc.returncode == 0, proc.stderr[-2000:]
        got[label] = json.loads(proc.stdout.strip().splitlines()[-1])
    for run in got.values():
        assert refused in run["refused"] if refused else run["whole"] and not run["refused"], got
    assert got["16x"]["delta_mb"] < 60 and got["16x"]["delta_mb"] - got["4x"]["delta_mb"] < 20, got


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
def test_action_topic_check_bounded(joint_state_bags):
    """The check of an action topic reads it to the end when a list in it can
    change length. Would catch: the rows kept."""
    _action_check(joint_state_bags, "/joint_states", "lerobot", 0)


@pytest.fixture(scope="session")
def changing_command_bags(tmp_path_factory):
    """/cmd with 7 numbers, and 200 in its last message, 200K and 800K messages; /nan with as many, of NaN; and /obs with
    a tenth as many, so the last row is before the 200 numbers."""
    from mcap.reader import make_reader
    from mcap.writer import Writer

    from tests.fixtures.typed_bag import write_typed_bag

    root = tmp_path_factory.mktemp("oom_commands")
    one = write_typed_bag(root / "one.mcap", {"/obs": ("m/msg/Obs", "float64 x\n"), "/cmd": ("m/msg/Cmd", "float64[] q\n")},
                          [(0, "/obs", {"x": 1.0}), (1, "/cmd", {"q": [1.0] * 7}), (2, "/cmd", {"q": [1.0] * 200}),
                           (3, "/cmd", {"q": [float("nan")]})])
    with open(one, "rb") as f:
        (obs, obs_schema), (seven, cmd_schema), (many, _), (nan, _) = [(m.data, s) for s, _, m in make_reader(f).iter_messages()]
    bags = {}
    for label, n in (("4x", 200_000), ("16x", 800_000)):
        bags[label] = root / f"{label}.mcap"
        with open(bags[label], "wb") as f:
            w = Writer(f)
            w.start(profile="ros2", library="resurrector-tests")
            of = {topic: w.register_channel(topic, "cdr", w.register_schema(s.name, s.encoding, s.data))
                  for topic, s in (("/obs", obs_schema), ("/cmd", cmd_schema), ("/nan", cmd_schema))}
            for i in range(n):
                if i % 10 == 0:
                    w.add_message(of["/obs"], log_time=i * 10**6, publish_time=i * 10**6, data=obs)
                w.add_message(of["/cmd"], log_time=i * 10**6, publish_time=i * 10**6, data=seven if i < n - 1 else many)
                w.add_message(of["/nan"], log_time=i * 10**6, publish_time=i * 10**6, data=nan)
            w.finish()
    yield bags


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("format, hz", [("lerobot", 30), ("rlds", 0), ("rlds", 30)])
def test_check_of_a_changing_action_bounded(changing_command_bags, format, hz):
    """A list that is once too long is looked for in the messages that the
    dataset's rows take. Would catch: their times, or the anchor's, kept."""
    _action_check(changing_command_bags, "/cmd", format, hz)


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("format, hz", [("lerobot", 30), ("rlds", 0), ("rlds", 30)])
def test_check_of_an_action_without_a_value_bounded(changing_command_bags, format, hz):
    """Every row is looked at, and then every message for the reason. Would catch: the rows of the whole dataset kept."""
    _action_check(changing_command_bags, "/nan", format, hz, refused="messages has a number that isn't NaN")


@pytest.fixture(scope="session")
def many_topic_agent_bags(tmp_path_factory):
    """600 topics at 2 Hz, 100 s and 800 s: the topic-count axis (DA-E2E-01)."""
    from types import SimpleNamespace as NS

    from mcap.writer import Writer
    from mcap_ros2._dynamic import serialize_dynamic

    from tests.fixtures import undecodable_bag as ub

    enc = serialize_dynamic("acme_msgs/Widget", ub.WIDGET_MSG + ub._HEADER_BLOCKS)["acme_msgs/Widget"]
    root = tmp_path_factory.mktemp("oom_many_topics")
    bags = {}
    for label, seconds in (("1x", 100), ("8x", 800)):
        path = root / f"many_{label}.mcap"
        with open(path, "wb") as f:
            w = Writer(f)
            w.start(profile="ros2", library="resurrector-tests")
            schema = w.register_schema(ub.WIDGET_TYPE, "ros2msg", (ub.WIDGET_MSG + ub._HEADER_BLOCKS).encode())
            chans = [w.register_channel(f"/vehicle/diagnostics/sensor_{i:03d}/status", "cdr", schema)
                     for i in range(600)]
            for k in range(seconds * 2):
                t = ub.T0 + k * 500_000_000
                data = enc(NS(header=NS(stamp=NS(sec=t // 10**9, nanosec=t % 10**9), frame_id="f"), y=float(k)))
                for ch in chans:
                    w.add_message(ch, log_time=t, publish_time=t, data=data, sequence=k)
            w.finish()
        bags[label] = path
    yield bags


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("name,template", [
    ("health_check", {"bag": "{bag}"}),
    ("bag_summary", {"bag": "{bag}"}),
    ("explain_window", {"bag": "{bag}", "start": 10.0, "end": 20.0}),
    ("run_qc", {"path": "{bag}"}),
    ("compare_bags", {"a": "{bag}", "b": "{bag}"}),
])
def test_agent_tool_bounded_many_topics(many_topic_agent_bags, tmp_path, name, template):
    child = _AGENT_TOOL_CHILD.replace('"/imu/data"', '"/vehicle/diagnostics/sensor_000/status"').replace(
        '["linear_acceleration.x"]', '["y"]')
    runs = {}
    for label, path in many_topic_agent_bags.items():
        env = {**os.environ, "RESURRECTOR_HOME": str(tmp_path / f"home_{label}")}
        env.pop("RESURRECTOR_AGENT_LOG", None)
        proc = subprocess.run([sys.executable, "-c", child, name, json.dumps(_fill(template, path)),
                               str(tmp_path / f"out_{label}"), str(path)],
                              capture_output=True, text=True, env=env, timeout=600)
        assert proc.returncode == 0, proc.stderr[-2000:]
        runs[label] = json.loads(proc.stdout.strip().splitlines()[-1])
    for label, r in runs.items():
        assert r["error"] is None, f"{name} on {label}: {r['error']}"
        assert r["bytes"] <= r["max_bytes"], f"{name} on {label}: {r['bytes']} B over the output budget"
    small, big = runs["1x"]["delta_mb"], runs["8x"]["delta_mb"]
    assert big - small < 40, f"{name} peak RSS grew {big - small:.1f} MB from the 1x to the 8x bag"


@pytest.fixture(scope="session")
def text_agent_bags(tmp_path_factory):
    """/mode (a new string in every message) and /flag (a bool that flips every message) at 1 kHz, 100 s and 800 s."""
    from mcap.writer import Writer

    root = tmp_path_factory.mktemp("oom_text")
    bags = {}
    for label, seconds in (("1x", 100), ("8x", 800)):
        path = root / f"text_{label}.mcap"
        with open(path, "wb") as f:
            w = Writer(f)
            w.start(profile="ros2", library="resurrector-tests")
            chans = [w.register_channel(topic, "cdr", w.register_schema(f"std_msgs/msg/{kind}", "ros2msg", f"{t} data\n".encode()))
                     for topic, kind, t in (("/mode", "String", "string"), ("/flag", "Bool", "bool"))]
            for k in range(seconds * 1000):
                text = b"state %08d of the arm" % k + b"\0"
                for ch, data in zip(chans, (len(text).to_bytes(4, "little") + text, bytes([k % 2]))):
                    t = 1_700_000_000_000_000_000 + k * 1_000_000
                    w.add_message(ch, log_time=t, publish_time=t, data=b"\0\1\0\0" + data, sequence=k)
            w.finish()
        bags[label] = path
    yield bags


# Bools and strings are counted and listed by change (AGT-11). Here every message is a change and
# every string a new one, so a tool that kept either would grow with the bag.
@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
@pytest.mark.parametrize("name,extra,cap_mb", [
    ("topic_stats", {"topic": "/mode"}, 150),
    ("topic_stats", {"topic": "/flag"}, 150),
    ("read_series", {"topic": "/mode", "fields": ["data"]}, 150),
    ("read_series", {"topic": "/flag", "fields": ["data"], "max_points": 2000}, 150),
    ("find_events", {"topic": "/flag", "where": "data == true", "limit": 200}, 150),
    ("find_events", {"topic": "/mode", "where": 'data != "x"'}, 150),
])
def test_agent_tool_bounded_text_and_bools(text_agent_bags, tmp_path, name, extra, cap_mb):
    child = _AGENT_TOOL_CHILD.replace('"/imu/data"', '"/mode"').replace('["linear_acceleration.x"]', '["data"]')
    runs = {label: _run_agent_tool(name, {"bag": str(path), **extra}, tmp_path, label, child=child)
            for label, path in text_agent_bags.items()}
    for label, r in runs.items():
        assert r["error"] is None, f"{name} on {label}: {r['error']}"
        assert r["bytes"] <= r["max_bytes"], f"{name} on {label}: {r['bytes']} B over the output budget"
    small, big = runs["1x"]["delta_mb"], runs["8x"]["delta_mb"]
    assert big < cap_mb, f"{name} peak RSS delta {big:.1f} MB > {cap_mb} MB on the 8x bag"
    assert big - small < 40, f"{name} peak RSS grew {big - small:.1f} MB from the 1x to the 8x bag"


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
# Measured on macOS (1x -> 8x, Dec 24): health_check and explain_window 3-6 MB
# (they read timestamps only); topic_stats, read_series and find_events
# 106-131 MB, one decoded 50K-row chunk; sync_topics 80-121 MB.
@pytest.mark.parametrize("name,extra,cap_mb", [
    ("health_check", {}, 150),
    ("topic_stats", {"topic": "/imu/data"}, 150),
    ("read_series", {"topic": "/imu/data", "fields": ["linear_acceleration.x", "angular_velocity.z"]}, 150),
    # Exact 17-digit values are twice as long as rounded ones: fewer buckets must fit, never fewer digits.
    ("read_series", {"topic": "/imu/data", "max_points": 2000, "fields": [
        f"{v}.{a}" for v in ("linear_acceleration", "angular_velocity") for a in "xyz"]}, 150),
    ("find_events", {"topic": "/imu/data", "where": 'pl.col("linear_acceleration.x") > 0.0'}, 150),
    ("explain_window", {"start": 10.0, "end": 20.0}, 150),
    ("sync_topics", {"topics": ["/joint_states", "/imu/data"], "anchor": "/joint_states"}, 200),
])
def test_agent_tool_bounded(agent_bags, tmp_path, name, extra, cap_mb):
    runs = {
        label: _run_agent_tool(name, {"bag": str(path), **extra}, tmp_path, label)
        for label, path in agent_bags.items()
    }
    # The 1x peak sometimes reads ~25 MB low (allocator timing; sync_topics read 104.7 MB
    # once against its usual ~128 MB), which made 1x-to-8x growth look like 48 MB. The
    # higher of two 1x runs is the baseline.
    again = _run_agent_tool(name, {"bag": str(agent_bags["1x"]), **extra}, tmp_path, "1x_again")
    runs["1x"]["delta_mb"] = max(runs["1x"]["delta_mb"], again["delta_mb"])
    for label, r in runs.items():
        assert r["error"] is None, f"{name} on {label}: {r['error']}"
        assert r["bytes"] <= r["max_bytes"], f"{name} on {label}: {r['bytes']} B over the output budget"
    small, big = runs["1x"]["delta_mb"], runs["8x"]["delta_mb"]
    assert big < cap_mb, f"{name} peak RSS delta {big:.1f} MB > {cap_mb} MB on the 8x bag"
    assert big - small < 40, (
        f"{name} peak RSS grew {big - small:.1f} MB from the 1x to the 8x bag "
        f"({small:.1f} -> {big:.1f} MB); it should not grow with the bag"
    )


# ---------------------------------------------------------------------------
# The python skill's scripts/chunked_template.py, which the skill hands to
# agents as the bounded way to read a topic: run on the 1x and 8x agent bags
# in a fresh interpreter, peak RSS must not grow with the bag.
# ---------------------------------------------------------------------------

_TEMPLATE = (Path(__file__).resolve().parents[1] / "resurrector" / "agent" / "skills"
             / "resurrector-python" / "scripts" / "chunked_template.py")

_TEMPLATE_CHILD = """
import contextlib, io, json, resource, runpy, sys
from resurrector import BagFrame

template, bag = sys.argv[1], sys.argv[2]

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

# Warm imports and the decoder on a 10 ms window, as the agent-tool child does.
for _ in BagFrame(bag).time_slice(0, 0.01)["/imu/data"].iter_chunks():
    pass
before = peak_bytes()
sys.argv = [template, bag, "/imu/data"]
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    try:
        runpy.run_path(template, run_name="__main__")
    except SystemExit as e:
        assert e.code in (0, None), e.code
out = json.loads(buf.getvalue())
print(json.dumps({"delta_mb": (peak_bytes() - before) / 2**20, "count": out["count"]}))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
def test_chunked_template_bounded(agent_bags):
    runs = {}
    for label, path in agent_bags.items():
        proc = subprocess.run([sys.executable, "-c", _TEMPLATE_CHILD, str(_TEMPLATE), str(path)],
                              capture_output=True, text=True, timeout=600)
        assert proc.returncode == 0, proc.stderr[-2000:]
        runs[label] = json.loads(proc.stdout.strip().splitlines()[-1])
    assert runs["8x"]["count"] == 8 * runs["1x"]["count"]
    small, big = runs["1x"]["delta_mb"], runs["8x"]["delta_mb"]
    assert big < 150, f"template peak RSS delta {big:.1f} MB > 150 MB on the 8x bag"
    assert big - small < 40, (
        f"template peak RSS grew {big - small:.1f} MB from the 1x to the 8x bag "
        f"({small:.1f} -> {big:.1f} MB); it should not grow with the bag"
    )


# ---------------------------------------------------------------------------
# Compare runs' difference: two bags read side by side
# ---------------------------------------------------------------------------

_DIFFERENCE_CHILD = """
import json, resource, sys
from resurrector import BagFrame
from resurrector.core.cross_bag import difference_of_bags

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

for _ in BagFrame(sys.argv[1]).time_slice(0, 0.01)["/imu/data"].iter_chunks():
    pass
before = peak_bytes()
t, v = difference_of_bags(sys.argv[1], sys.argv[1], "/imu/data", "linear_acceleration.x")
print(json.dumps({"delta_mb": (peak_bytes() - before) / 2**20, "points": len(t), "largest": float(abs(v).max())}))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
def test_difference_of_bags_bounded(agent_bags):
    """One chunk of each bag in memory, not two whole topics."""
    runs = {}
    for label, path in agent_bags.items():
        proc = subprocess.run([sys.executable, "-c", _DIFFERENCE_CHILD, str(path)],
                              capture_output=True, text=True, timeout=600)
        assert proc.returncode == 0, proc.stderr[-2000:]
        runs[label] = json.loads(proc.stdout.strip().splitlines()[-1])
        assert runs[label]["points"] <= 2000 and runs[label]["largest"] == 0.0
    small, big = runs["1x"]["delta_mb"], runs["8x"]["delta_mb"]
    print(f"difference_of_bags: {small:.0f} MB on 100 s, {big:.0f} MB on 800 s")
    assert big < 300, f"peak RSS delta {big:.1f} MB > 300 MB on the 8x bag"
    assert big - small < 40, f"peak RSS grew from {small:.1f} to {big:.1f} MB with the bag"


# ---------------------------------------------------------------------------
# index-frames: one batch of frames and embeddings in memory
# ---------------------------------------------------------------------------

_INDEX_FRAMES_CHILD = """
import json, resource, sys
import numpy as np
from resurrector.core.vision import FrameSearchEngine

class NoClip:
    def embed_images_batch(self, images, batch_size):
        return np.random.default_rng(len(images)).random((len(images), 512), np.float32)

class Sink:
    # Not DuckDB, whose cache would hide what the engine itself holds.
    def count_frame_embeddings(self, bag_id, topic):
        return 0
    def replace_frame_embeddings(self, bag_id, topic, batches):
        return sum(len(ts) for ts, _, _ in batches)

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

engine = FrameSearchEngine(Sink(), NoClip())
engine.index_bag(1, sys.argv[1], sample_hz=0.05)  # warm up the decoder
before = peak_bytes()
frames = engine.index_bag(1, sys.argv[1], sample_hz=100)
print(json.dumps({"delta_mb": (peak_bytes() - before) / 2**20, "frames": frames}))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="ru_maxrss is POSIX-only")
def test_index_frames_bounded(tmp_path):
    """Would catch: a camera's frames or embeddings gathered in memory before they're stored."""
    import numpy as np

    from tests.test_images import raw_msg, write_images

    runs = {}
    for label, frames in {"1x": 2_000, "8x": 16_000}.items():
        rng = np.random.default_rng(0)  # no two frames alike, so all are indexed
        bag = write_images(tmp_path / f"{label}.mcap", {"/cam": [
            raw_msg("mono8", rng.integers(0, 256, 1024, np.uint8).tobytes(), 32, h=32, w=32)
            for _ in range(frames)]}, hz=50)
        proc = subprocess.run([sys.executable, "-c", _INDEX_FRAMES_CHILD, str(bag)],
                              capture_output=True, text=True, timeout=600)
        assert proc.returncode == 0, proc.stderr[-2000:]
        runs[label] = json.loads(proc.stdout.strip().splitlines()[-1])
        assert runs[label]["frames"] == frames
    small, big = runs["1x"]["delta_mb"], runs["8x"]["delta_mb"]
    assert big - small < 20, f"index-frames peak RSS grew {small:.1f} -> {big:.1f} MB with 8x the frames"


_NO_CHUNKS_CHILD = """
import json, resource, sys
from resurrector.ingest.parser import parse_bag

def peak_bytes():
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return ru if sys.platform == "darwin" else ru * 1024

parser = parse_bag(sys.argv[1])
parser.get_metadata()
before = peak_bytes()
frames = sum(1 for _ in parser.iter_raw(["/cam"]))
print(json.dumps({"delta_mb": (peak_bytes() - before) / 2**20, "frames": frames}))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="os.pread is POSIX-only")
def test_reading_a_file_without_chunks_bounded(tmp_path):
    """rosbag2's ``fastwrite`` preset writes no chunks. A topic is still read
    a few frames at a time, not held whole to put it in log-time order."""
    from mcap.writer import Writer

    path = tmp_path / "fastwrite.mcap"
    frame = bytes(1_000_000)
    with open(path, "wb") as f:
        w = Writer(f, use_chunking=False)
        w.start(profile="ros2", library="resurrector-tests")
        cam = w.register_channel("/cam", "cdr", 0)
        for i in range(200):
            w.add_message(cam, 10**18 + i * 33_000_000, frame, 0)
        w.finish()
    proc = subprocess.run([sys.executable, "-c", _NO_CHUNKS_CHILD, str(path)],
                          capture_output=True, text=True, timeout=600)
    assert proc.returncode == 0, proc.stderr[-2000:]
    run = json.loads(proc.stdout.strip().splitlines()[-1])
    assert run["frames"] == 200
    assert run["delta_mb"] < 40, f"reading 200 MB of frames took {run['delta_mb']:.0f} MB"
