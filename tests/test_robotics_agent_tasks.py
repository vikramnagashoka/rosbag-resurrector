"""Cross-check scripted agent answers against independent MCAP truth, without a model."""

from __future__ import annotations

import pytest
from mcap_ros2.writer import Writer

pytest.importorskip("yaml")

from bench.agent_eval import arms, bags, checkers, fake_agent, runner, truth
from resurrector.agent import tools


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path / "runs"))
    monkeypatch.setenv("AGENT_EVAL_WS", str(tmp_path / "ws"))


class RegistryAgent(fake_agent.FakeAgent):
    """Run the same prescribed calls as the CLI solvers in process for fast CI."""

    def call(self, tool, args):
        result = tools.call(tool, args)
        assert "error" not in result, result
        self.results.setdefault(tool, []).append(result)
        return result


def check_solver(task, path):
    bag = bags.Bag(task["bag"], path, "fixture")
    expected = truth.answer(task, {bag.key: bag}, use_cache=False)
    workspace = arms.make_workspace(task, bag, 2, "claude", None, bags.REPO)
    agent = RegistryAgent(task, 2, workspace, {}, None)
    answer = fake_agent.SOLVERS[task["id"]](agent)
    ok, why = checkers.check(task, f"ANSWER: {answer}", expected, workspace.ws)
    assert ok, why
    return expected


@pytest.mark.parametrize("prefix, mistakes", [
    ("t13", [
        {"feedback": 0.221, "delay_ms": 21},  # isolated spike
        {"feedback": 0.321, "delay_ms": 121},  # one wheel at the threshold
        {"feedback": 0.343, "delay_ms": 143},  # sensor header instead of log time
        {"feedback": 0.421, "delay_ms": 221},  # second sample in the pair
    ]),
    ("t14", [
        {"cmd_a": 3},  # including a stop command
        {"state_a": "zero"},  # treating no evidence as stationary
        {"state_b": "unknown"},  # confusing measured zero with no samples
        {"joints_b": 7, "state_b": "nonzero"},  # including the right endpoint
    ]),
    ("t15", [
        {"difference": 2.0},  # lost sign
        {"time": 0.521, "left": -0.5, "right": -2.5, "difference": 2.0},  # later tie
        {"left": -3.5, "right": -2.5, "difference": -1.0},  # extrema from different rows
    ]),
])
def test_drive_answers_and_plausible_mistakes(tmp_path, prefix, mistakes):
    path = tmp_path / "drive.mcap"
    bags.write_drive_bag(path)
    task, = runner.load_tasks("robotics", [prefix])[1]
    expected = check_solver(task, path)
    for mistake in mistakes:
        fields = " ".join(f"{k}={v}" for k, v in {**expected, **mistake}.items())
        ok, _ = checkers.check(task, f"ANSWER: {fields}", expected, tmp_path)
        assert not ok, mistake


def test_t10_excludes_exact_end_and_keeps_last_nanosecond(tmp_path):
    task, = runner.load_tasks("pilot", ["t10"])[1]
    path = tmp_path / "edges.mcap"
    t0 = 1_700_000_000_123_456_789
    with path.open("wb") as f, Writer(f) as writer:
        schema = writer.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
        for dt in [0, 4_999_999_999, 5_000_000_000, 12_499_999_999, 12_500_000_000]:
            for topic in task["truth"]["topics"]:
                writer.write_message(topic, schema, {"data": 0.0}, log_time=t0 + dt, publish_time=t0 + dt)
    assert check_solver(task, path) == {"n1": 2, "n2": 2}


def test_t11_uses_sample_rate_over_the_topics_own_span(tmp_path):
    from tests.fixtures.sync_fixtures import BASE_TIME_NS, write_sync_fixture

    task, = runner.load_tasks("full", ["t11"])[1]
    imu = [BASE_TIME_NS + i * 10_000_000 for i in range(5, 17)]
    path = write_sync_fixture(tmp_path / "late.mcap", imu, [BASE_TIME_NS])
    assert check_solver(task, path) == {"rate": pytest.approx(100.0)}


def test_sync_preview_preserves_sensor_clock_and_missing_values(tmp_path):
    """A ROS header's seconds and nanoseconds can be floats after alignment."""
    import pyarrow.parquet as pq

    path = tmp_path / "wrist.mcap"
    bags.write_arm_bag(path)
    task, = runner.load_tasks("robotics", ["t16"])[1]
    args = next(p["args"] for p in task["prescribed"] if p["tool"] == "sync_topics")
    result = tools.call("sync_topics", {**args, "bag": str(path)}, tools.make_context(tmp_path / "out"))
    assert "error" not in result, result
    sec, nsec = "imu_data__header.stamp_sec", "imu_data__header.stamp_nsec"
    table = pq.read_table(result["path"], columns=[sec, nsec])
    first = result["preview"][0]
    assert (first[sec], first[nsec]) == (table[sec][0].as_py(), table[nsec][0].as_py())
    assert (first[sec], first[nsec]) == divmod(int(truth.log_times(path)["/imu/data"][0]), 10**9)
    assert result["preview"][3][sec] is None and result["preview"][3][nsec] is None
    assert result["preview_columns_truncated"]
    assert result["columns_total"] == len(pq.read_schema(result["path"]))


def test_custom_sensor_clock_does_not_corrupt_time_axis(tmp_path):
    path = tmp_path / "custom.mcap"
    with path.open("wb") as stream, Writer(stream) as writer:
        schema = writer.register_msgdef("device_msgs/msg/Tick", "float64 t_sec\nuint64 timestamp_ns\n")
        for i in range(2):
            t = (i + 1) * 10**9
            msg = {"t_sec": 10.0 + i, "timestamp_ns": 10**18 + i}
            writer.write_message("/device", schema, msg, log_time=t, publish_time=t)
    args = {"bag": str(path), "topic": "/device"}
    result = tools.call("read_series", {**args, "fields": ["t_sec", "@timestamp_ns"]})
    assert result["columns"]["t_sec"] == [0, 1]
    assert result["columns"][result["field_aliases"]["t_sec"]] == [10, 11]
    assert result["columns"]["@timestamp_ns"] == [10**18, 10**18 + 1]
    assert tools.call("topic_stats", args)["sample_rate_hz"] == 1
    events = tools.call("find_events", {**args, "where": 'pl.col("t_sec") > 10'})["events"]
    assert events[0]["start_ns"] == 2 * 10**9


def test_registered_decoder_clocks_preserve_log_time_in_both_flatteners():
    from resurrector.ingest.parser import _compile_flattener, flatten_into

    sample = {"timestamp_ns": 50, "sensor": {"timestamp_ns": 49}}
    for flatten in (_compile_flattener(sample), flatten_into):
        row = {"timestamp_ns": 123}
        flatten(sample, row)
        assert row == {"timestamp_ns": 123, "@timestamp_ns": 50, "sensor.timestamp_ns": 49}


def test_another_ros_reader_agrees_on_every_robotics_message():
    """Guard against an encoder and decoder from one package sharing a layout bug."""
    pytest.importorskip("rosbags")
    from dataclasses import fields, is_dataclass

    import numpy as np
    from mcap.reader import make_reader
    from mcap_ros2.decoder import DecoderFactory
    from rosbags.highlevel import AnyReader

    def compare(ros, mcap):
        if is_dataclass(ros):
            for field in fields(ros):
                if field.name != "__msgtype__":
                    compare(getattr(ros, field.name), getattr(mcap, field.name))
        else:
            np.testing.assert_equal(ros, mcap)

    for bag in bags.build_robotics().values():
        with bag.path.open("rb") as stream, AnyReader([bag.path]) as reader:
            mcap = make_reader(stream, decoder_factories=[DecoderFactory()])
            # Compare per topic. Different topics can have messages at the same instant.
            topics = {c.topic for c in reader.connections}
            assert topics and topics == set(truth.topic_counts(bag.path))
            for topic in sorted(topics):
                messages = mcap.iter_decoded_messages(topics=[topic])
                second = reader.messages(connections=[c for c in reader.connections if c.topic == topic])
                for (schema, _, msg, decoded), (conn, t, raw) in zip(messages, second, strict=True):
                    assert (msg.log_time, schema.name) == (t, conn.msgtype)
                    compare(reader.deserialize(raw, conn.msgtype), decoded)
