"""Independent acceptance tests for rosbag-resurrector PR 54.

Use a checkout with dev dependencies and PYTHONPATH set to its root. All
recordings are generated in pytest temp directories, no network required.
Every test asserts the desired behavior, so outstanding issues fail.
"""

import json
import math
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys

from mcap.writer import CompressionType
from mcap_ros2.writer import Writer
import pyarrow.parquet as pq
import pytest
import yaml

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.core.splits import split_export

T0 = 1_780_000_000_123_456_789


@pytest.fixture(autouse=True)
def private(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("HF_HUB_OFFLINE", "1")
    monkeypatch.setenv("NO_COLOR", "1")


def cli(*args, home=None):
    env = os.environ.copy()
    if home is not None:
        env["RESURRECTOR_HOME"] = str(home)
    return subprocess.run(
        [sys.executable, "-m", "resurrector", *map(str, args)],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def record(path, times, topics=("/encoder",), shift=0, nan=False, gps=False):
    with Writer(str(path), compression=CompressionType.NONE, enable_crcs=True) as writer:
        schema = writer.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
        for i, offset in enumerate(times):
            for topic in topics:
                if gps and topic == "/gps" and i % 10:
                    continue
                val = float("nan") if nan else i + 0.25 + (shift if topic == "/encoder" else 0)
                writer.write_message(
                    topic, schema, {"data": val}, log_time=T0 + offset, publish_time=T0 + offset
                )
    return path


def normal(path, **kwargs):
    return record(path, range(0, 2_010_000_000, 10_000_000), **kwargs)


def test_qc_same_stat_replacement(tmp_path):
    p = normal(tmp_path / "arm.mcap")

    def run(home):
        proc = cli("tool", "run_qc", "--path", p, home=home)
        assert proc.returncode == 0, proc.stderr
        return json.loads(proc.stdout)

    warm = tmp_path / "warm"
    assert run(warm)["passed"] is True
    st, data = p.stat(), p.read_bytes()
    old, new = struct.pack("<d", 100.25), struct.pack("<d", 100.75)
    assert data.count(old) == 1
    p.write_bytes(data.replace(old, new))  # stale CRC, same bytes on disk in length
    os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert (p.stat().st_size, p.stat().st_mtime_ns) == (st.st_size, st.st_mtime_ns)
    cached, clean = run(warm), run(tmp_path / "cold")
    direct = cli("qc", p)
    print("QC warm, cold, CLI exit", cached["passed"], clean["passed"], direct.returncode)
    assert direct.returncode == 1 and not clean["passed"]
    assert cached["passed"] is False, cached


def test_gate_51(tmp_path):
    fleet = tmp_path / "fleet"
    fleet.mkdir()
    p = normal(fleet / "00.mcap", topics=("/encoder", "/imu"))
    for i in range(1, 50):
        shutil.copyfile(p, fleet / f"{i:02}.mcap")
    normal(fleet / "50.mcap")
    spec = tmp_path / "contract.json"
    spec.write_text(json.dumps({"version": 1, "topics": {"/imu": {"type": "std_msgs/msg/Float64"}}}))
    out = tools.call("run_qc", {"path": str(fleet), "contract": str(spec)})
    assert out["passed"] is False and out["summary"]["contract_failed"] == 1
    assert out["bags_total"] == 51 and Path(out["bags"][0]["bag_path"]).name == "50.mcap"
    assert out["bags"][0]["contract_violations"][0]["code"] == "missing_topic"


@pytest.mark.parametrize("baseline,nan,expected", [(None, False, 2), (1, True, 1), (0, True, 1)])
def test_benchmark(tmp_path, baseline, nan, expected):
    p = normal(tmp_path / "residual.mcap", nan=nan)
    metric, spec, ref = "mean:/encoder:data", tmp_path / "spec.json", tmp_path / "base.json"
    spec.write_text(json.dumps([{"name": metric, "direction": "stable", "tolerance": 0.1}]))
    if baseline is not None:
        ref.write_text(json.dumps({metric: baseline}))
    proc = cli("benchmark", p, "--metrics", spec, "--baseline", ref, "--fail-on-regression", "--json", "-")
    print("benchmark", baseline, proc.returncode, proc.stdout[:420], proc.stderr[:220])
    assert proc.returncode == expected, proc.stdout


@pytest.mark.parametrize("case", ["normal", "burst", "one_ns"])
def test_chronological_partition(tmp_path, case):
    times = {"normal": range(0, 10**10, 10**7), "burst": [0] * 4, "one_ns": [0, 1]}[case]
    bag = BagFrame(record(tmp_path / "grip.mcap", times))
    ratios = {"train": 0.6, "val": 0.2, "test": 0.2}
    try:
        out = split_export(bag, bag.topic_names, tmp_path / "tables", ratios)
    except ValueError:
        if case != "normal":
            return  # refusing an unsplittable recording is also acceptable
        raise
    parts = [
        [v for p in (out / k).glob("*.parquet") for v in pq.read_table(p)["data"].to_pylist()] for k in ratios
    ]
    sizes = [len(values) for values in parts]
    print(case, "input", len(times), "partition", sizes)
    assert sum(sizes) == len(times), sizes
    assert sum(parts, []) == [i + 0.25 for i in range(len(times))]
    if case == "normal":
        assert sizes == [600, 200, 200]


def test_edited_output(tmp_path):
    p, out = normal(tmp_path / "drive.mcap"), tmp_path / "csv"
    bag = BagFrame(p)
    bag.export(format="csv", output=str(out))
    csv = out / "encoder.csv"
    st, data = csv.stat(), csv.read_bytes()
    assert data.count(b",100.25") == 1
    edited = data.replace(b",100.25", b",108.25")
    csv.write_bytes(edited)
    os.utime(csv, ns=(st.st_atime_ns, st.st_mtime_ns))
    try:
        bag.export(format="csv", output=str(out))
    except FileExistsError:
        pass
    assert csv.read_bytes() == edited, "edited CSV was replaced without overwrite"


def test_json_does_not_replace_parquet(tmp_path):
    p, out = normal(tmp_path / "drive.mcap"), tmp_path / "tables"
    dest = out / "encoder.parquet"
    proc = cli("export", p, "-o", out, "-f", "parquet", "--json", dest)
    if dest.exists():
        assert dest.read_bytes()[:4] == b"PAR1", (proc.returncode, dest.read_bytes()[:50])
    assert proc.returncode != 0, "expected a destination collision error"


def test_dry_run_keeps_local_paths_private(tmp_path):
    from resurrector.core.publish import publish_dataset

    p, out = normal(tmp_path / "drive.mcap"), tmp_path / "publish"
    summary = out / "summary.json"
    proc = cli("export", p, "-o", out, "-f", "parquet", "--json", summary)
    assert proc.returncode == 0, proc.stderr
    result = publish_dataset(out, "review/dryrun", dry_run=True)
    assert (
        "summary.json" not in result.files
        or "summary.json" in result.without_paths
        or str(tmp_path) not in summary.read_text()
    ), (result.files, result.without_paths)


def configs(out):
    from resurrector.core.publish import publish_dataset

    dry = publish_dataset(out, "review/dryrun", dry_run=True)
    front = Path(dry.card_path).read_text().split("---", 2)[1]
    return yaml.safe_load(front)["configs"]


def test_publish_split_names(tmp_path):
    bag = BagFrame(normal(tmp_path / "drive.mcap"))
    out = split_export(
        bag, bag.topic_names, tmp_path / "tables", {"train": 0.5, "validation-1": 0.25, "validation_1": 0.25}
    )
    card = configs(out)
    assert len({part["split"] for part in card[0]["data_files"]}) == 3, card


def test_publish_topic_identity(tmp_path):
    from resurrector.core.dataset import DatasetManager, BagRef

    manager = DatasetManager(tmp_path / "index.db")
    manager.create("gripper")
    a = normal(tmp_path / "a.mcap", topics=("/grip/limit",))
    b = normal(tmp_path / "b.mcap", topics=("/grip_limit",))
    manager.create_version("gripper", "v1", [BagRef(str(a), start_time=0.5), BagRef(str(b), start_time=1.0)])
    out = manager.export_version("gripper", "v1", tmp_path / "store")
    assert sorted(pq.read_metadata(p).num_rows for p in out.rglob("*.parquet")) == [101, 151]
    card = configs(out)
    assert len(card) == 2, card


def test_two_clocks(tmp_path):
    p = tmp_path / "sensor.mcap"
    with Writer(str(p)) as w:
        s = w.register_msgdef(
            "lab_msgs/msg/Clock",
            "uint64 timestamp_ns\nlab_msgs/Reading msg\n"
            + "=" * 80
            + "\nMSG: lab_msgs/Reading\nuint64 timestamp_ns\n",
        )
        for i in range(3):
            w.write_message(
                "/sensor",
                s,
                {"timestamp_ns": 11111 + i, "msg": {"timestamp_ns": 44444 + i}},
                log_time=T0 + i * 1_000_000,
            )
    row = BagFrame(p)["/sensor"].to_polars().to_dicts()[0]
    assert {T0, 11111, 44444} <= set(row.values()), row


def test_series_clock(tmp_path):
    p = tmp_path / "timing.mcap"
    with Writer(str(p)) as w:
        s = w.register_msgdef("lab_msgs/msg/Clock", "float64 t_sec\nint32 mode\n")
        for i in range(3):
            w.write_message("/control", s, {"t_sec": 3 + i / 1000, "mode": 1}, log_time=T0 + i * 1_000_000)
    r = tools.call("read_series", dict(bag=str(p), topic="/control", fields=["t_sec", "mode"]))
    assert r["columns"]["t_sec"] == [0, 0.001, 0.002], (r["columns"], r["time_note"])
    assert [3, 3.001, 3.002] in r["columns"].values()


def test_late_samples(tmp_path):
    p = tmp_path / "sparse.mcap"
    with Writer(str(p)) as w:
        s = w.register_msgdef("lab_msgs/msg/Motor", "int32 mode\nfloat64[] velocity\n")
        for i in range(50003):
            w.write_message(
                "/control",
                s,
                {"mode": 1, "velocity": [] if i < 50000 else [1.0]},
                log_time=T0 + i * 1_000_000,
            )
    query = dict(bag=str(p), topic="/control")
    stat = tools.call("topic_stats", query)["fields"]["velocity.0"]
    results = [tools.call(k, dict(query, fields=["velocity.0"])) for k in ("topic_stats", "read_series")]
    results.append(tools.call("find_events", dict(query, where='pl.col("velocity.0")>0')))
    errors = [r["error"]["code"] for r in results if "error" in r]
    assert (stat["count"], stat["nulls"], errors) == (3, 50000, [])


@pytest.mark.parametrize("engine", ["streaming", "eager"])
def test_tolerance_boundary(tmp_path, engine):
    p = tmp_path / "tolerance.mcap"
    with Writer(str(p)) as w:
        s = w.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
        for t in [0, 500500, 1001000, 1001001]:
            w.write_message("/enc", s, {"data": float(t)}, log_time=T0 + t)
            if not t:
                w.write_message("/hold", s, {"data": 1.0}, log_time=T0 + t)
    frame = BagFrame(p).sync(
        ["/enc", "/hold"], method="sample_and_hold", anchor="/enc", tolerance_ms=1.001, engine=engine
    )
    values = frame["hold__data"].to_list()
    assert [v is not None and math.isfinite(v) for v in values] == [True, True, True, False], values


def dashboard_url(client, p):
    result = client.post("/api/scan", params={"path": str(p)})
    assert result.status_code == 200, result.text
    rows = client.get("/api/bags").json()
    if isinstance(rows, dict):
        rows = rows["bags"]
    key = next(entry["id"] for entry in rows if entry["path"] == str(p))
    return f"/api/bags/{key}"


def test_sync_refresh(tmp_path):
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app

    p = normal(tmp_path / "repeat.mcap", topics=("/encoder", "/ref"))
    st = p.stat()
    with TestClient(app, base_url="http://localhost") as c:

        def read():
            url = dashboard_url(c, p)
            return c.get(url + "/sync?topics=/encoder,/ref").json()["data"][0]["encoder__data"]

        assert read() == 0.25
        normal(p, topics=("/encoder", "/ref"), shift=100)
        os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))
        assert p.stat().st_size == st.st_size
        assert BagFrame(p)["/encoder"].to_polars()["data"][0] == 100.25
        assert read() == 100.25


def test_notebook_anchor(tmp_path):
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app

    p = record(tmp_path / "anchor.mcap", range(0, 210000000, 10000000), topics=("/encoder", "/gps"), gps=True)
    assert BagFrame(p).sync(["/gps", "/encoder"], anchor="/gps").height == 3
    with TestClient(app, base_url="http://localhost") as c:
        url = dashboard_url(c, p)
        response = c.get(url + "/sync", params={"topics": "/gps,/encoder", "anchor": "/gps"})
        assert response.status_code == 200
        assert response.json()["total"] == 3


def test_benchmark_after_gap(tmp_path):
    p = tmp_path / "gap.mcap"
    with Writer(str(p)) as w:
        s = w.register_msgdef("lab_msgs/msg/Motor", "int32 mode\nfloat64[] error\n")
        for i in range(100002):
            value = [1.0] if i < 50000 else [] if i < 100000 else [99.0]
            w.write_message("/ctrl", s, {"mode": 1, "error": value}, log_time=T0 + i * 1_000_000)
    metric, spec, ref = "max:/ctrl:error.0", tmp_path / "spec.json", tmp_path / "ref.json"
    spec.write_text(json.dumps([{"name": metric, "direction": "lower_is_better", "tolerance": 0.01}]))
    ref.write_text(json.dumps({metric: 1.0}))
    proc = cli("benchmark", p, "--metrics", spec, "--baseline", ref, "--fail-on-regression", "--json", "-")
    assert proc.returncode == 1, proc.stdout
    assert json.loads(proc.stdout)["checks"][0]["current"] == 99


def test_own_source_refused(tmp_path):
    from resurrector.core.trim import trim_to_mcap

    p = normal(tmp_path / "own.mcap")
    before = p.read_bytes()
    with pytest.raises((ValueError, FileExistsError)):
        trim_to_mcap(p, p, 0.0, 1.0)
    assert p.read_bytes() == before


def test_topic_names_in_one_bag(tmp_path):
    p = normal(tmp_path / "collide.mcap", topics=("/a/b", "/a_b"))
    out = tmp_path / "result"
    BagFrame(p).export(format="parquet", output=str(out))
    assert [pq.read_metadata(f).num_rows for f in out.glob("*.parquet")] == [201, 201]


def test_time_slice_and_hold(tmp_path):
    p = normal(tmp_path / "hold.mcap", topics=("/encoder", "/gps"), gps=True)
    bag = BagFrame(p)
    assert bag.time_slice(1.0, None)["/encoder"].to_polars().height == 101
    frame = bag.sync(["/encoder", "/gps"], method="sample_and_hold", anchor="/encoder", tolerance_ms=50)
    assert sum(v is not None and math.isfinite(v) for v in frame["gps__data"]) == 121


def test_clean_edit_refused(tmp_path):
    out = tmp_path / "csv"
    bag = BagFrame(normal(tmp_path / "source.mcap"))
    bag.export(format="csv", output=str(out))
    p = out / "encoder.csv"
    edited = p.read_bytes() + b"\n"
    p.write_bytes(edited)
    with pytest.raises(FileExistsError):
        bag.export(format="csv", output=str(out))
    assert p.read_bytes() == edited
