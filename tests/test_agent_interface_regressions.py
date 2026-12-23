"""Robotics answers must not depend on how the agent tools split a recording."""

import pytest
from mcap.writer import Writer

from resurrector.agent import tools
from resurrector.demo.sample_bag import SCHEMAS, _encode_joint_state
from tests.fixtures.sync_fixtures import BASE_TIME_NS, write_sync_fixture


@pytest.fixture
def call(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setattr(tools, "CHUNK_SIZE", 5)
    ctx = tools.make_context(out_dir=tmp_path / "out")
    path = tmp_path / "feedback.mcap"
    name = "sensor_msgs/msg/JointState"
    with path.open("wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        sid = w.register_schema(name, "ros2msg", SCHEMAS[name]["data"].encode())
        cid = w.register_channel("/joints", "cdr", sid)
        other = w.register_channel("/other", "cdr", sid)
        # Optional velocity starts after one full chunk and ends before the last.
        for i in range(12):
            t = BASE_TIME_NS + i * 10_000_000
            vel = [2.0 * i] if 7 <= i < 10 else []
            data = _encode_joint_state(*divmod(t, 10**9), ["j"], [float(i)], vel, [0.0])
            w.add_message(cid, log_time=t, publish_time=t, data=data)
            if i in (0, 11):
                w.add_message(other, log_time=t, publish_time=t, data=data)
        w.finish()

    def run(tool, **args):
        params = {"bag": str(path), **args}
        if tool in {"topic_stats", "find_events", "read_series"}:
            params.setdefault("topic", "/joints")
        return tools.call(tool, params, ctx)

    return run


def test_late_field_counts_nulls_across_missing_chunks(call):
    auto = call("topic_stats")
    requested = call("topic_stats", fields=["velocity.0"])
    values = auto["fields"]["velocity.0"]
    assert values == requested["fields"]["velocity.0"]
    assert values["count"] == 3 and values["nulls"] == 9
    assert values["mean"] == 16


def test_late_field_raw_and_envelope_stay_aligned(call):
    raw = call("read_series", fields=["velocity.0", "header.frame_id"])
    assert raw["skipped_fields"] == ["header.frame_id"]
    assert raw["columns"]["velocity.0"] == [None] * 7 + [14, 16, 18, None, None]
    env = call("read_series", fields=["velocity.0"], max_points=4)
    assert env["kind"] == "minmax_envelope"
    assert env["columns"]["velocity.0.min"] == [None, 14]
    assert env["columns"]["velocity.0.max"] == [None, 18]
    assert sum(env["columns"]["count"]) == 12


def test_repeated_fields_do_not_duplicate_rows_or_statistics(call):
    fields = ["position.0"] * 2
    stats = call("topic_stats", fields=fields)
    assert stats["fields"]["position.0"]["count"] == stats["count"] == 12
    series = call("read_series", fields=fields)["columns"]
    assert series["position.0"] == list(range(len(series["t_sec"])))


def test_late_field_events_distinguish_missing_from_zero(call):
    events = call("find_events", where='pl.col("velocity.0").abs() > 0')["events"]
    assert [(e["start_sec"], e["end_sec"], e["messages"]) for e in events] == [(0.07, 0.09, 3)]
    gaps = call("find_events", where='pl.col("velocity.0").is_null()')["events"]
    assert [e["messages"] for e in gaps] == [7, 2]


def test_constant_condition_applies_to_every_message(call):
    event, = call("find_events", where="pl.lit(True)")["events"]
    assert (event["start_sec"], event["end_sec"], event["messages"]) == (0, 0.11, 12)


@pytest.mark.parametrize("tool, kwargs, code", [
    ("read_series", {"fields": ["typo"]}, "not_found"),
    ("topic_stats", {"fields": ["typo"]}, "not_found"),
    ("find_events", {"where": 'pl.col("typo").is_null()'}, "bad_expression"),
    ("find_events", {"where": 'pl.lit(True)', "min_duration_ms": -1}, "invalid_arguments"),
    ("find_events", {"where": 'pl.lit(True)', "min_duration_ms": float("nan")}, "invalid_arguments"),
    ("sync_topics", {"topics": ["/joints", "/joints"]}, "invalid_arguments"),
    ("sync_topics", {"topics": ["/joints", "/other"], "tolerance_ms": -1}, "invalid_arguments"),
    ("sync_topics", {"topics": ["/joints", "/other"], "tolerance_ms": float("inf")}, "invalid_arguments"),
])
def test_no_false_success_on_invalid_inputs(call, tool, kwargs, code):
    assert call(tool, **kwargs)["error"]["code"] == code


def test_window_density_and_sample_frequency_are_distinct(call):
    stats = call("topic_stats")
    assert stats["sample_rate_hz"] == 100
    assert stats["rate_hz"] == 109.091
    assert call("topic_stats", start=0.01, end=0.029)["sample_rate_hz"] == 100
    for start in (0, 0.001):
        one_or_none = call("topic_stats", start=start, end=0.001)
        assert one_or_none["count"] == (1 if start == 0 else 0)
        assert one_or_none["sample_rate_hz"] is None


@pytest.mark.parametrize("method", ["sample_and_hold", "interpolate"])
def test_only_nearest_enforces_tolerance(call, method):
    args = dict(topics=["/joints", "/other"], anchor="/joints", tolerance_ms=0)
    nearest = call("sync_topics", **args)
    assert nearest["match_rate"]["other"] == 0.1667
    filled = call("sync_topics", method=method, **args)
    assert filled["match_rate"]["other"] == 1.0
    assert "ignores tolerance_ms" in filled["tolerance_note"]


def test_field_limit_is_signalled(call, monkeypatch):
    monkeypatch.setattr(tools, "FIELD_CAP", 1)
    assert call("topic_stats")["fields_truncated"] is True
    assert call("topic_stats", fields=["velocity.0"])["fields"]["velocity.0"]["count"] == 3
    assert call("topic_stats", fields=["velocity.0", "position.0"])["error"]["code"] == "invalid_arguments"


def test_sync_cannot_silently_overwrite_a_topic(call, tmp_path):
    from mcap_ros2.writer import Writer as RosWriter

    from resurrector import BagFrame

    path = tmp_path / "prefix.mcap"
    topics = ["/imu/data", "/imu_data"]
    with path.open("wb") as stream, RosWriter(stream) as writer:
        schema = writer.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
        for i, topic in enumerate(topics):
            writer.write_message(topic, schema, {"data": i * 100.0}, log_time=BASE_TIME_NS, publish_time=BASE_TIME_NS)
    err = call("sync_topics", bag=str(path), topics=topics, anchor=topics[0])["error"]
    assert err["code"] == "invalid_arguments" and all(t in err["message"] for t in topics)
    from resurrector.core.sync import synchronize

    bf = BagFrame(path)
    for engine in ("eager", "streaming"):
        with pytest.raises(ValueError, match="same sync column"):
            synchronize({t: bf[t] for t in topics}, anchor=topics[0], engine=engine)


def test_half_open_query_subtracts_one_nanosecond(call, tmp_path):
    times = [BASE_TIME_NS + t for t in (0, 999_999, 4_999_999_999, 5_000_000_000, 12_499_999_999, 12_500_000_000)]
    path = write_sync_fixture(tmp_path / "edge.mcap", times, times)
    args = dict(bag=str(path), topic="/imu/data", start=5.0)
    assert call("topic_stats", **args, end=12.5)["count"] == 3
    assert call("topic_stats", **args, end=12.499999999)["count"] == 2
    w = call("explain_window", bag=str(path), start=5.0, end=12.499999999)
    assert w["window"]["end_sec"] == 12.499999999
    assert w["messages_in_window"] == 4
    # 0.000999999 * 1e9 is just under 999999 in floating point.
    w = call("explain_window", bag=str(path), start=0.0, end=0.000999999)
    assert w["messages_in_window"] == 4
