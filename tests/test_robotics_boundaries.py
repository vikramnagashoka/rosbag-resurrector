"""End-to-end time and quality gates on small, independently encoded ROS 2 bags."""
import json
import math

import pyarrow.parquet as pq
import pytest
from mcap_ros2.writer import Writer
from typer.testing import CliRunner

from resurrector import BagFrame
from resurrector.cli.main import app
from resurrector.core.benchmark import MetricSpec, _evaluate, compute_metrics

START = 1_780_000_000_123_456_789


def _record(path, topics):
    with Writer(str(path)) as writer:
        schema = writer.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
        for offset, topic, value in sorted((offset, name, value) for name, rows in topics.items()
                                            for offset, value in rows):
            writer.write_message(topic, schema, {"data": value}, log_time=START + offset)
    return BagFrame(path)


@pytest.mark.parametrize("offsets", [[0], [0] * 4, [0, 1], [0, 1, 2, 2], list(range(101))])
def test_time_partitions_keep_every_source_id_once(tmp_path, offsets):
    bag = _record(tmp_path / "grip.mcap", {"/grip": [(t, i) for i, t in enumerate(offsets)]})
    ratios = {"train": 0.6, "validation": 0.2, "test": 0.2}
    out = tmp_path / "tables"
    bag.export(format="parquet", output=str(out), split=ratios)
    values = [v for name in ratios for f in (out / name).glob("*.parquet")
              for v in pq.read_table(f)["data"].to_pylist()]
    assert values == list(range(len(offsets)))
    assert bag.time_slice(0, bag.duration_sec).message_count == len(offsets)


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
def test_decimal_millisecond_cut_is_inclusive_to_one_ns(tmp_path, engine, method):
    times = [0, 500_500, 1_001_000, 1_001_001]
    sensor = [(0, 0)]
    if method == "interpolate":
        sensor += [(1_001_000, 10), (2_002_001, 20)]
    bag = _record(tmp_path / "wrist.mcap", {
        "/sensor": sensor, "/clock": [(t, i) for i, t in enumerate(times)],
    })
    table = bag.sync(["/clock", "/sensor"], anchor="/clock", method=method,
                     tolerance_ms=1.001, engine=engine)
    values = table["sensor__data"].to_list()
    assert values[:3] == ([0, 5, 10] if method == "interpolate" else [0, 0, 0])
    assert math.isnan(values[-1])


@pytest.mark.parametrize("baseline", [0, 1e-10, 1])
@pytest.mark.parametrize("current", [math.nan, math.inf, -math.inf])
def test_invalid_measurement_never_passes_a_gate(baseline, current):
    for direction in ("stable", "lower_is_better", "higher_is_better"):
        result = _evaluate(MetricSpec("error", direction), current, baseline)
        assert result.regressed and result.note
        json.dumps(result.to_dict(), allow_nan=False)


def test_zero_baseline_nan_cli_returns_failure_and_json(tmp_path):
    bag = _record(tmp_path / "bad.mcap", {"/residual": [(0, 0), (10, math.nan), (20, 0)]})
    metric = "mean:/residual:data"
    spec, ref = tmp_path / "metrics.json", tmp_path / "base.json"
    spec.write_text(json.dumps([{"name": metric}]))
    ref.write_text(json.dumps({metric: 0}))
    proc = CliRunner().invoke(app, ["benchmark", str(bag.path), "--metrics", str(spec),
                                    "--baseline", str(ref), "--fail-on-regression", "--json", "-"])
    assert proc.exit_code == 1
    check = json.loads(proc.stdout)["checks"][0]
    assert check["regressed"] and check["current"] is None and check["delta"] is None


def test_benchmark_includes_readings_after_empty_array_chunks(tmp_path, monkeypatch):
    from resurrector.core.bag_frame import TopicView

    path = tmp_path / "gap.mcap"
    with Writer(str(path)) as w:
        schema = w.register_msgdef("lab_msgs/msg/Motor", "int32 mode\nfloat64[] error\n")
        for i, values in enumerate([[], [], [1], [1], [], [], [99], [99]]):
            w.write_message("/motor", schema, {"mode": 1, "error": values}, log_time=START + i)
    chunks = TopicView.iter_chunks
    monkeypatch.setattr(TopicView, "iter_chunks", lambda self: chunks(self, 2))
    names = [f"{kind}:/motor:error.0" for kind in ("min", "mean", "max")]
    assert compute_metrics(path, names) == dict(zip(names, [1, 50, 99]))


@pytest.mark.parametrize("values", [[START + i for i in range(6)], [2**60 + 1, -(2**60)]])
def test_mean_of_epoch_timestamps_does_not_wrap(tmp_path, values):
    path = tmp_path / "ticks.mcap"
    with Writer(str(path)) as w:
        schema = w.register_msgdef("std_msgs/msg/Int64", "int64 data\n")
        for i, value in enumerate(values):
            w.write_message("/ticks", schema, {"data": value}, log_time=START + i)
    metric = "mean:/ticks:data"
    assert compute_metrics(path, [metric])[metric] == sum(values) / len(values)


def test_exact_duration_counts_but_one_ns_less_does_not(tmp_path, monkeypatch):
    from resurrector.agent import tools

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    bag = _record(tmp_path / "pulse.mcap", {"/pulse": [
        (0, 1), (2_006_999, 1), (3_000_000, 0), (4_000_000, 1), (6_007_000, 1),
    ]})
    result = tools.call("find_events", {"bag": str(bag.path), "topic": "/pulse",
                                        "where": "data > 0", "min_duration_ms": 2.007})
    assert [event["start_ns"] for event in result["events"]] == [START + 4_000_000]
    for limit in (-1, "NaN"):
        result = tools.call("find_events", {"bag": str(bag.path), "topic": "/pulse",
                                            "where": "data > 0", "min_duration_ms": limit})
        assert result["error"]["code"] == "invalid_arguments"
