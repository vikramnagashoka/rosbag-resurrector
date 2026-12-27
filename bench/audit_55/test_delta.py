"""Additional robotics checks for PR #55. Run pytest from the target checkout with PYTHONPATH set to its root."""

import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest
from mcap.writer import Writer, CompressionType
from mcap_ros2.writer import Writer as ROSWriter
from resurrector import BagFrame
from resurrector.ingest.indexer import BagIndex
from resurrector.ingest.frame_index import read_single_frame
from resurrector.core.dataset import BagRef, DatasetManager
from resurrector.core import publish
from resurrector.core.benchmark import MetricSpec, run_benchmark, capture_baseline

START = 1_755_000_000_999_000_000


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("HF_HUB_OFFLINE", "1")
    monkeypatch.setenv("NO_COLOR", "1")
    for k in ("RESURRECTOR_DB_PATH", "RESURRECTOR_ALLOWED_ROOTS", "RESURRECTOR_DECODERS"):
        monkeypatch.delenv(k, raising=False)


def camera(path, revised):
    from tests.fixtures.ros2_definitions import DEFINITIONS
    from tests.test_images import raw_msg

    kind = "sensor_msgs/msg/Image"
    with path.open("wb") as f:
        w = Writer(f, compression=CompressionType.NONE, chunk_size=120_000)
        w.start(profile="ros2", library="probe")
        cam = w.register_channel(
            "/front", "cdr", w.register_schema(kind, "ros2msg", DEFINITIONS[kind].encode())
        )
        for i in range(80):
            stamp = START + i * 100_000_000 - (5_000_000 if revised and i == 64 else 0)
            data = raw_msg("rgb8", bytes([i]) * 30_000, 300, h=100, w=100)
            w.add_message(cam, log_time=stamp, publish_time=stamp, data=data)
        w.finish()


def scan(path, *args):
    proc = subprocess.run(
        [sys.executable, "-m", "resurrector", "scan", str(path), *args],
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert proc.returncode == 0, (proc.stdout, proc.stderr)
    index = BagIndex()
    try:
        ((i, digest, score),) = index.conn.execute(
            "SELECT id, sha256_full, health_score FROM bags"
        ).fetchall()
        ts = index.get_frame_timestamp(i, "/front", 64)
        arr, actual = read_single_frame(str(path), "/front", ts)
        print("scan", args, "score", score, "frame 64 at", ts, "read", actual, "pixel", arr[0, 0, 0])
        return ts, int(arr[0, 0, 0]), digest
    finally:
        index.close()


@pytest.mark.parametrize("full", [False, True])
def test_replace_healthy_camera(tmp_path, full):
    p = tmp_path / "robot.mcap"
    camera(p, False)
    old = p.read_bytes()
    ts, value, sha = scan(p, "--full-hash")
    assert value == 64 and sha == hashlib.sha256(old).hexdigest()
    st = p.stat()
    time.sleep(0.01)
    camera(p, True)
    os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))
    new = p.read_bytes()
    assert len(new) == len(old) and new[:1048576] == old[:1048576] and new != old
    actual = scan(p, *(["--full-hash"] if full else []))
    expected_ts = ts - 5_000_000
    truth, at = read_single_frame(str(p), "/front", expected_ts)
    assert at == expected_ts and truth[0, 0, 0] == 64
    assert actual[2] in (None, hashlib.sha256(new).hexdigest()), "stale SHA-256 after rescan"
    assert actual[:2] == (expected_ts, 64), "stale frame offset after rescan"


def timing(path, value=7):
    with ROSWriter(str(path), compression=CompressionType.NONE) as w:
        s = w.register_msgdef(
            "arm_lab/msg/Timing", "uint64 ticks\nuint8 timestamp_valid\nint32 timestamp_error\n"
        )
        for i in range(6):
            w.write_message(
                "/servo",
                s,
                dict(ticks=value, timestamp_valid=1, timestamp_error=9),
                log_time=START + i * 200_000_000,
            )
    return path


def test_preserve_timing_flags(tmp_path):
    from resurrector.core.lerobot_export import _plan_episode
    import inspect

    bag = BagFrame(timing(tmp_path / "arm.mcap"))
    kwargs = {"use_videos": False} if "use_videos" in inspect.signature(_plan_episode).parameters else {}
    ep = _plan_episode(bag, ["/servo"], [], 5, **kwargs)
    print("state", ep.state_names, "omitted", getattr(ep, "left_out", {}))
    for name in ("timestamp_valid", "timestamp_error"):
        assert name in str(ep.state_names) or name in str(getattr(ep, "left_out", {}))


def test_upload_config_quotes(tmp_path):
    path = timing(tmp_path / 'arm "B".mcap')
    manager = DatasetManager(tmp_path / "index.db")
    try:
        manager.create("arm")
        manager.create_version("arm", "v1", [BagRef(str(path))])
        out = manager.export_version("arm", "v1", tmp_path / "out")
        publish.publish_dataset(out, "arm/dry", dry_run=True)
        cleaned = publish._without_paths(out, publish._uploaded_files(out))
        metadata = json.loads(cleaned["dataset_config.json"])
        assert metadata["config"]["bag_refs"][0]["path"] == path.name
    finally:
        manager.close()


def test_changed_before_export(tmp_path):
    path = timing(tmp_path / "arm.mcap")
    manager = DatasetManager(tmp_path / "index.db")
    try:
        manager.create("arm")
        manager.create_version("arm", "v1", [BagRef(str(path))])
        stat = path.stat()
        timing(path, 8)
        os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        assert stat.st_size == path.stat().st_size
        v = manager.list_datasets()[0]["versions"][0]
        print("version", v)
        with pytest.raises(Exception, match="changed"):
            manager.export_version("arm", "v1", tmp_path / "out")
        if "changed" not in v:
            pytest.skip("This revision does not expose changed in dataset versions")
        assert v["changed"], "export detects the replacement but dataset listing does not"
    finally:
        manager.close()


@pytest.mark.parametrize("value", [2**53, 2**53 + 1])
def test_one_tick_increase(tmp_path, value):
    a = timing(tmp_path / "nominal.mcap", value)
    b = timing(tmp_path / "shifted.mcap", value + 1)
    spec = [MetricSpec(name="max:/servo:ticks", tolerance=0, direction="lower_is_better")]
    baseline = capture_baseline(a, spec)
    result = run_benchmark(b, spec, baseline)
    print(result.checks[0])
    assert result.regressed and result.checks[0].delta == 1


def test_one_topic_path_object(tmp_path):
    manager = DatasetManager(tmp_path / "index.db")
    try:
        manager.create("arm")
        manager.create_version("arm", "v1", [BagRef(path=timing(tmp_path / "arm.mcap"))])
    finally:
        manager.close()


@pytest.mark.parametrize("text_first", [True, False])
def test_robot_order(tmp_path, monkeypatch, text_first):
    from tests.fixtures.typed_bag import write_typed_bag, FLOAT, TEXT
    from tests.test_lerobot_export import fake_lerobot
    from resurrector.core.lerobot_export import export_lerobot

    def record(label, topics):
        path = tmp_path / (label + ".mcap")
        messages = [
            (i * 10**9, topic, {"data": "move" if topic == "/text" else float(i)})
            for i in range(2)
            for topic in topics
        ]
        return BagFrame(write_typed_bag(path, topics, messages))

    calls = fake_lerobot.__wrapped__(monkeypatch)
    bags = [record("labeled", {"/arm": FLOAT, "/text": TEXT}), record("plain", {"/arm": FLOAT})]
    if not text_first:
        bags.reverse()
    export_lerobot(bags, None, tmp_path / "out", fps=1)
    assert len(calls.frames) == 4


@pytest.mark.parametrize("agg", ["min", "max"])
def test_unusable_metric_fails_gate(tmp_path, agg):
    def values(p, samples):
        with ROSWriter(str(p)) as writer:
            s = writer.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
            for i, value in enumerate(samples):
                writer.write_message("/level", s, {"data": value}, log_time=START + i * 20_000_000)
        return p

    metric = MetricSpec(name=f"{agg}:/level:data", tolerance=0)
    clean = values(tmp_path / "clean.mcap", [2.0, 2.0, 2.0])
    bad = values(tmp_path / "bad.mcap", [2.0, float("nan"), 2.0])
    baseline = capture_baseline(clean, [metric])
    assert run_benchmark(bad, [metric], baseline).regressed


@pytest.mark.parametrize("extra", [0, 1])
def test_integer_gate_exact_boundary(tmp_path, extra):
    from typer.testing import CliRunner
    from resurrector.cli.main import app

    before = timing(tmp_path / "nominal.mcap", 10**12)
    after = timing(tmp_path / "test.mcap", 1_100_000_000_000 + extra)
    spec = tmp_path / "spec.json"
    spec.write_text(
        json.dumps([{"name": "max:/servo:ticks", "direction": "lower_is_better", "tolerance": 0.1}])
    )
    args = ["--metrics", str(spec), "--baseline", str(tmp_path / "base.json")]
    runner = CliRunner()
    initial = runner.invoke(app, ["benchmark", str(before), *args, "--update-baseline"])
    assert initial.exit_code == 0, initial.output
    result = runner.invoke(app, ["benchmark", str(after), *args, "--fail-on-regression", "--json", "-"])
    print(result.stdout)
    assert result.exit_code == extra, result.output


@pytest.mark.parametrize("check", ["identities", "topic"])
def test_publish_keeps_topic_and_report_identity(tmp_path, check):
    from typer.testing import CliRunner
    from resurrector.cli.main import app

    bags = tmp_path / "logs"
    out = tmp_path / "published"
    runner = CliRunner()
    for label in ["warehouse", "parking"]:
        folder = bags / label
        folder.mkdir(parents=True)
        p = folder / "run.mcap"
        with ROSWriter(str(p)) as w:
            s = w.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
            for i in range(3):
                w.write_message("/dev/imu", s, {"data": float(i)}, log_time=START + i * 50_000_000)
    for args in (["export", p, "-o", out, "-f", "csv"], ["health", bags, "--json", out / "health.json"]):
        r = runner.invoke(app, list(map(str, args)))
        assert r.exit_code == 0, r.output
    publish.publish_dataset(out, "lab/dry", dry_run=True)
    before = (out / "health.json").read_bytes()
    after = publish._without_paths(out, publish._uploaded_files(out)).get("health.json", before)
    assert len(json.loads(before)) == 2 and b"/dev/imu" in before
    if check == "identities":
        assert len(json.loads(after)) == 2, "two health records collapsed under the same JSON key"
    else:
        assert b"/dev/imu" in after, "a ROS topic was mistaken for a local path"


def test_late_column_does_not_erase_an_earlier_peak(tmp_path):
    from resurrector.core.streaming import stream_bucketed_minmax

    p = tmp_path / "current.mcap"
    with ROSWriter(str(p)) as w:
        s = w.register_msgdef("arm_lab/msg/Signal", "int32 x\nint64[] flags\n")
        for i in range(80_000):
            val = 45 if i == 40060 else 51 if i == 40100 else 0
            w.write_message(
                "/t", s, {"x": val, "flags": [] if i < 50000 else [1]}, log_time=START + 1_000_000 * i
            )
    view = BagFrame(p)["/t"]

    def peaks(chunk):
        df = stream_bucketed_minmax(
            view.iter_chunks(chunk), num_buckets=1000, time_range=(START, START + 79_999_000_000)
        )
        return sorted(x for x in df["x"].to_list() if x and x > 0)

    assert peaks(80000) == [45, 51]
    assert peaks(50000) == [45, 51]


@pytest.mark.parametrize("tail", [9, 19])
def test_rate_change_keeps_earlier_gap(tmp_path, tail, monkeypatch):
    import math
    import numpy as np
    from resurrector.agent import tools
    from resurrector.core.cross_bag import difference_of_bags

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))

    def signal(p, samples):
        with ROSWriter(str(p)) as w:
            s = w.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
            for ms in samples:
                w.write_message("/t", s, {"data": 1.0}, log_time=START + ms * 1_000_000)
        return p

    ref = signal(tmp_path / "ref.mcap", range(3000))
    actual = signal(
        tmp_path / "actual.mcap",
        [*range(1000), *range(1400, 2400), *(2399 + j * 250 for j in range(1, tail + 1))],
    )
    stat = tools.call(
        "topic_stats", {"bag": str(actual), "topic": "/t"}, tools.make_context(tmp_path / "out")
    )
    ts, diff = difference_of_bags(ref, actual, "/t", "data", max_points=6000)
    k = np.argmin(np.abs(ts - 1.2))
    print("after slow tail", tail, stat.get("gaps"), ts[k], diff[k])
    assert abs(ts[k] - 1.2) < 0.001
    assert stat["gaps"]["count"] > 0 and math.isnan(diff[k])
