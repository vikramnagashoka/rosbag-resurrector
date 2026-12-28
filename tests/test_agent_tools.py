"""Agent tools (``resurrector.agent``): results, errors, budget, cache, cancel.

Every tool runs through ``tools.call`` here, the same path ``resurrector mcp``
and ``resurrector tool`` use. Bags are small synthetic ones; the slow tier in
test_streaming_oom.py checks the same tools for flat memory on a large bag.
"""

from __future__ import annotations

import json
import math
import os
import re
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

from resurrector.agent import budget, tools
from resurrector.agent.cache import AgentCache
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import custom_decoders
from resurrector.ingest.parser import unregister_decoder
from tests.fixtures.console_script import write_console_script
from tests.fixtures.undecodable_bag import write_msg_folder, write_undecodable_bag

GIZMO_TYPE = "acme_msgs/msg/Gizmo"


def write_two_joint_topics(path: Path, rows: int, velocity_from: int, topics=("/a", "/b"),
                           width: int = 1, second_rows: int | None = None) -> Path:
    """Two JointState topics at 100 Hz, ``/a`` and ``/b`` unless named. The second's velocity
    (``width`` joints) is [] before message ``velocity_from``; It stops after ``second_rows`` messages."""
    from mcap.writer import Writer

    from resurrector.demo.sample_bag import SCHEMAS, _encode_joint_state

    name = "sensor_msgs/msg/JointState"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        sid = w.register_schema(name=name, encoding="ros2msg", data=SCHEMAS[name]["data"].encode())
        ids = {t: w.register_channel(topic=t, message_encoding="cdr", schema_id=sid) for t in topics}
        for i in range(rows):
            t = 1_700_000_000 * 10**9 + i * 10_000_000
            for topic, cid in ids.items():
                second = topic == topics[1]
                if second and second_rows is not None and i >= second_rows:
                    continue
                vel = [i * 2.0] * width if second and i >= velocity_from else []
                w.add_message(cid, log_time=t, publish_time=t,
                              data=_encode_joint_state(t // 10**9, t % 10**9, ["j"], [float(i)], vel, [0.0]))
        w.finish()
    return path


@pytest.fixture
def late_sync(monkeypatch):
    """The streaming sync engine on small bags: 16-row chunks, columns from the first 32 messages."""
    from resurrector.core import sync

    monkeypatch.setattr(sync, "LARGE_TOPIC_THRESHOLD", 5)
    monkeypatch.setattr(sync, "_MIN_READ_CHUNK", 1)
    monkeypatch.setattr(sync, "SYNC_CHUNK_SIZE", 16)
    monkeypatch.setattr(sync, "SCHEMA_ROWS", 32)


@pytest.fixture(autouse=True)
def _isolated(monkeypatch, tmp_path):
    """Own RESURRECTOR_HOME, no inherited agent env, no decoders leaking between tests."""
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    for var in ("RESURRECTOR_ALLOWED_ROOTS", "RESURRECTOR_TOOL_TIMEOUT", "RESURRECTOR_AGENT_LOG",
                "RESURRECTOR_AGENT_MAX_BYTES", "RESURRECTOR_OUT", custom_decoders.ENV_VAR):
        monkeypatch.delenv(var, raising=False)
    custom_decoders._reset_for_tests()
    yield
    custom_decoders._reset_for_tests()
    unregister_decoder(GIZMO_TYPE)


@pytest.fixture(scope="module")
def demo_bag(tmp_path_factory) -> Path:
    p = tmp_path_factory.mktemp("agent_bags") / "demo.mcap"
    generate_bag(p, BagConfig(duration_sec=5.0))
    return p


@pytest.fixture(scope="module")
def fault_bag(tmp_path_factory) -> Path:
    """Camera gap from 4.0 s to 5.5 s; lidar drops from 3 s to 5 s."""
    p = tmp_path_factory.mktemp("agent_bags") / "fault.mcap"
    generate_bag(p, BagConfig(
        duration_sec=10.0, time_gap=True, gap_topic="/camera/rgb", gap_start_sec=4.0,
        gap_duration_sec=1.5, drop_messages=True, drop_topic="/lidar/scan",
    ))
    return p


@pytest.fixture
def ctx(tmp_path):
    return tools.make_context(tmp_path / "out")


def ok(result: dict) -> dict:
    assert "error" not in result, result
    return result


def err(result: dict, code: str) -> dict:
    assert "error" in result, result
    assert result["error"]["code"] == code, result
    return result["error"]


# ---------------------------------------------------------------- summaries and health


class TestSummaryAndHealth:
    def test_bag_summary_lists_topics_and_wall_clock_start(self, ctx, demo_bag):
        r = ok(tools.call("bag_summary", {"bag": str(demo_bag)}, ctx))
        names = {t["topic"] for t in r["topics"]}
        assert {"/imu/data", "/joint_states", "/camera/rgb"} <= names
        assert r["start_utc"].startswith("2023-11-14")
        assert r["duration_sec"] == pytest.approx(5.0, abs=0.05)
        assert r["health_score"] is None and "health_check" in r["health_hint"]

    @pytest.mark.parametrize("change_time", [123, None])
    def test_health_is_one_pass_then_cached(self, ctx, demo_bag, monkeypatch, change_time):
        monkeypatch.setattr("resurrector.ingest.scanner.recording_ctime_ns", lambda path: change_time)
        ok(tools.call("health_check", {"bag": str(demo_bag)}, ctx))
        hits = ctx.cache.hits
        r = ok(tools.call("health_check", {"bag": str(demo_bag)}, ctx))
        assert ctx.cache.hits == hits + int(change_time is not None)
        assert 0 <= r["score"] <= 100
        score = ok(tools.call("bag_summary", {"bag": str(demo_bag)}, ctx))["health_score"]
        assert score == (r["score"] if change_time is not None else None)

    def test_issue_times_are_bag_relative_and_feed_explain_window(self, ctx, fault_bag):
        h = ok(tools.call("health_check", {"bag": str(fault_bag), "topics": ["/camera/rgb"]}, ctx))
        gaps = [i for i in h["issues"] if i["check"] == "time_gaps"]
        assert gaps, h
        g = gaps[0]
        assert 3.9 <= g["start_sec"] <= 4.1, g
        w = ok(tools.call("explain_window", {"bag": str(fault_bag), "start": g["start_sec"] - 0.2,
                                             "end": g["end_sec"] + 0.2}, ctx))
        assert any(i["check"] == "time_gaps" and i["topic"] == "/camera/rgb" for i in w["health_issues"])
        assert w["window"]["start_sec"] == pytest.approx(g["start_sec"] - 0.2, abs=1e-6)

    def test_advice_is_about_the_topics_asked_for(self, ctx, fault_bag):
        """Would catch: the advice about one topic left out because another one was asked for too."""
        def advice(*topics):
            return ok(tools.call("health_check", {"bag": str(fault_bag), "topics": list(topics)}, ctx))["recommendations"]

        camera = advice("/camera/rgb")
        assert camera and any("/camera/rgb" in r for r in camera)
        assert advice("/camera/rgb", "/joint_states") == camera and advice("/joint_states") == []

    def test_window_past_the_end_is_refused_with_the_bag_range(self, ctx, demo_bag):
        e = err(tools.call("topic_stats", {"bag": str(demo_bag), "topic": "/imu/data", "start": 1.7e9}, ctx),
                "invalid_arguments")
        assert "wall-clock" in e["hint"]


# ---------------------------------------------------------------- reading values


class TestSeries:
    def test_small_window_returns_raw_samples(self, ctx, demo_bag):
        r = ok(tools.call("read_series", {"bag": str(demo_bag), "topic": "/imu/data",
                                          "fields": ["linear_acceleration.x"], "start": 1.0, "end": 1.5}, ctx))
        assert r["kind"] == "samples"
        cols = r["columns"]
        assert len(cols["t_sec"]) == r["messages_in_window"] == len(cols["linear_acceleration.x"])
        assert 1.0 <= cols["t_sec"][0] < 1.01 and cols["t_sec"][-1] <= 1.5
        assert r["t0_ns"] > 0

    def test_large_window_returns_counted_envelope_in_bag_time(self, ctx, demo_bag):
        r = ok(tools.call("read_series", {"bag": str(demo_bag), "topic": "/imu/data",
                                          "fields": ["linear_acceleration.x"]}, ctx))
        assert r["kind"] == "minmax_envelope"
        env = r["columns"]
        assert sum(env["count"]) == r["messages_in_window"] == 1000
        assert env["t_start_sec"][0] >= 0 and env["t_end_sec"][-1] <= 5.0 + 1e-6
        assert all(lo <= hi for lo, hi in zip(env["linear_acceleration.x.min"], env["linear_acceleration.x.max"]))

    def test_samples_past_the_budget_become_fewer_points_not_fewer_digits(self, ctx, demo_bag):
        """500 rows of three float64 fields are 30 KB at full precision. Would catch rounding them to fit."""
        args = {"bag": str(demo_bag), "topic": "/imu/data",
                "fields": ["linear_acceleration.x", "linear_acceleration.y", "angular_velocity.z"], "start": 0.0}
        r = ok(tools.call("read_series", {**args, "end": 2.49}, ctx))
        assert r["kind"] == "minmax_envelope" and r["truncated"] is True and r["messages_in_window"] >= 495
        assert len(json.dumps(r)) <= budget.max_bytes()
        rows = int(re.search(r"about (\d+) of", r["hint"]).group(1))
        # The hint is right: a window with that many messages returns every sample.
        r = ok(tools.call("read_series", {**args, "end": (rows - 5) / 200}, ctx))
        assert r["kind"] == "samples" and len(r["columns"]["t_sec"]) == r["messages_in_window"] >= rows - 6
        assert len(json.dumps(r)) <= budget.max_bytes() and "truncated" not in r

    def test_topic_stats_matches_the_data(self, ctx, demo_bag):
        import polars as pl
        from resurrector import BagFrame

        r = ok(tools.call("topic_stats", {"bag": str(demo_bag), "topic": "/imu/data",
                                          "fields": ["linear_acceleration.x"]}, ctx))
        df = BagFrame(demo_bag)["/imu/data"].to_polars()
        s = r["fields"]["linear_acceleration.x"]
        assert r["count"] == df.height
        assert s["mean"] == pytest.approx(df["linear_acceleration.x"].mean(), rel=1e-5)
        assert s["std"] == pytest.approx(df["linear_acceleration.x"].std(ddof=0), rel=1e-4)
        assert s["min"] == pytest.approx(df["linear_acceleration.x"].min(), rel=1e-5)
        assert isinstance(pl, object)


class TestEvents:
    WHERE = 'pl.col("linear_acceleration.x") > 0.0'

    def test_intervals_are_the_same_across_chunk_boundaries(self, ctx, demo_bag, monkeypatch):
        args = {"bag": str(demo_bag), "topic": "/imu/data", "where": self.WHERE, "limit": 200}
        whole = ok(tools.call("find_events", args, ctx))
        monkeypatch.setattr(tools, "CHUNK_SIZE", 7)
        chunked = ok(tools.call("find_events", args, ctx))
        assert whole["events_total"] > 1
        assert chunked["events"] == whole["events"]

    def test_min_duration_drops_short_intervals(self, ctx, demo_bag):
        base = {"bag": str(demo_bag), "topic": "/imu/data", "where": self.WHERE, "limit": 200}
        all_events = ok(tools.call("find_events", base, ctx))["events"]
        longest_ms = max(e["duration_sec"] for e in all_events) * 1000
        kept = ok(tools.call("find_events", {**base, "min_duration_ms": longest_ms}, ctx))["events"]
        assert len(kept) >= 1 and all(e["duration_sec"] * 1000 >= longest_ms - 1e-6 for e in kept)

    @pytest.mark.parametrize("where", [
        'pl.col("linear_acceleration.x").rolling_mean(5) > 0',
        'pl.col("linear_acceleration.x").cum_sum() > 0',
        'pl.col("linear_acceleration.x") > pl.col("linear_acceleration.x").mean()',
        'pl.col("linear_acceleration.x").shift(1) > 0',
    ])
    def test_cross_row_methods_are_rejected(self, ctx, demo_bag, where):
        e = err(tools.call("find_events", {"bag": str(demo_bag), "topic": "/imu/data", "where": where}, ctx),
                "bad_expression")
        assert "chunk" in e["message"]

    @pytest.mark.parametrize("where, says", [
        ('__import__("os").system("true")', "__import__() isn't something"),
        ("abs(linear_acceleration.x) > 1", "abs() isn't something"),
        ('pl.col("linear_acceleration.x").map_elements(1) > 1', ".map_elements isn't allowed in an expression"),
        ("linear_acceleration.x >", "`where` is not a valid expression: invalid syntax."),
        ("not " * 20_000 + "linear_acceleration.x > 1", "`where` is nested too deep to be read"),
        ("linear_acceleration.x" + " + 1" * 20_000 + " > 1", "`where` is nested too deep to be read"),
        (" | ".join(["(linear_acceleration.x > 1)"] * 1_500), "use one .is_in([...])."),
        ("linear_acceleration.x" + " + 1" * 490 + " > 1", None),   # an answer, whichever this Python can give
    ])
    def test_a_refused_call_gets_a_reason_that_fits(self, ctx, demo_bag, where, says):
        """Would have caught: "it looks across rows" for os.system, "'Expr' object is not callable" for abs()."""
        got = tools.call("find_events", {"bag": str(demo_bag), "topic": "/imu/data", "where": where}, ctx)
        if says is None and "error" not in got:
            return
        e = err(got, "bad_expression")
        assert (says or "nested too deep") in e["message"] and "across rows" not in e["message"]
        assert ("nested too deep" in e["message"]) == ("use one .is_in([...])" in e["message"])

    def test_row_wise_when_then_and_cast_are_allowed(self, ctx, demo_bag):
        where = ('pl.when(pl.col("linear_acceleration.x").cast(pl.Float64).abs() > 0.05)'
                 '.then(pl.lit(True)).otherwise(pl.lit(False))')
        ok(tools.call("find_events", {"bag": str(demo_bag), "topic": "/imu/data", "where": where}, ctx))

    def test_non_boolean_expression_is_explained(self, ctx, demo_bag):
        e = err(tools.call("find_events", {"bag": str(demo_bag), "topic": "/imu/data",
                                           "where": 'pl.col("linear_acceleration.x") * 2'}, ctx), "bad_expression")
        assert "true/false" in e["message"]


# ---------------------------------------------------------------- frames, sync, export


class TestFramesSyncExport:
    def test_frame_inside_a_camera_gap_is_the_nearest_one_before_it(self, ctx, fault_bag):
        r = ok(tools.call("get_frame", {"bag": str(fault_bag), "topic": "/camera/rgb", "time_sec": 4.6}, ctx))
        assert r["frame_sec"] < 4.05 and r["offset_ms"] < 0
        assert Path(r["path"]).is_file() and Path(r["path"]).stat().st_size > 0

    def test_no_frame_in_window_is_not_found(self, ctx, fault_bag):
        e = err(tools.call("get_frame", {"bag": str(fault_bag), "topic": "/camera/rgb", "time_sec": 4.75,
                                         "window_sec": 0.1}, ctx), "not_found")
        assert "window_sec" in e["hint"]

    def test_a_time_that_is_not_in_the_bag(self, ctx, fault_bag):
        for sec in (99.0, -1.0, float("nan")):  # it said "start", which get_frame doesn't take
            e = err(tools.call("get_frame", {"bag": str(fault_bag), "topic": "/camera/rgb", "time_sec": sec}, ctx), "invalid_arguments")
            assert e["message"].startswith(f"time_sec ({sec} s) isn't in the bag"), e

    def test_non_image_topic_is_refused(self, ctx, demo_bag):
        err(tools.call("get_frame", {"bag": str(demo_bag), "topic": "/imu/data", "time_sec": 1.0}, ctx),
            "invalid_arguments")

    def test_sync_writes_parquet_matching_the_engine(self, ctx, tmp_path):
        import polars as pl
        from resurrector import BagFrame
        from tests.fixtures.sync_fixtures import fast_vs_slow

        fx = fast_vs_slow(tmp_path / "fx")
        r = ok(tools.call("sync_topics", {"bag": str(fx.path), "topics": ["/joint_states", "/imu/data"],
                                          "anchor": "/joint_states", "tolerance_ms": 50}, ctx))
        expected = BagFrame(fx.path).sync(["/joint_states", "/imu/data"], method="nearest",
                                          tolerance_ms=50, anchor="/joint_states")
        got = pl.read_parquet(r["path"])
        assert r["rows"] == got.height == expected.height
        assert got.columns == expected.columns
        assert not list(ctx.out_dir.glob(".partial-*"))
        assert len(r["preview"]) == min(5, expected.height)
        assert "left_out_columns" not in r

    @pytest.mark.parametrize("engine", ["eager", "streaming"])
    def test_sync_match_rate_counts_only_matched_rows(self, ctx, tmp_path, monkeypatch, engine):
        """Would catch: match_rate 1.0 for a topic that covers half the
        rows (unmatched numbers are NaN, which isn't null)."""
        from resurrector.core import sync
        from tests.fixtures.sync_fixtures import write_sync_fixture

        if engine == "streaming":
            monkeypatch.setattr(sync, "LARGE_TOPIC_THRESHOLD", 5)
        t0 = 1_700_000_000 * 10**9
        stamps = [t0 + i * 100_000_000 for i in range(20)]
        bag = tmp_path / "half.mcap"
        write_sync_fixture(bag, stamps, stamps[:10])
        for method, rate in [("nearest", 0.5), ("sample_and_hold", 1.0)]:
            r = ok(tools.call("sync_topics", {"bag": str(bag), "topics": ["/imu/data", "/joint_states"],
                                              "anchor": "/imu/data", "method": method}, ctx))
            assert r["match_rate"] == {"imu_data": 1.0, "joint_states": rate}, method

    def test_sync_names_fields_the_table_left_out(self, ctx, tmp_path, late_sync):
        """Would catch: a field that starts late missing from the Parquet
        file with nothing about it in the result."""
        import polars as pl

        bag = write_two_joint_topics(tmp_path / "late.mcap", rows=100, velocity_from=70)
        r = ok(tools.call("sync_topics", {"bag": str(bag), "topics": ["/a", "/b"], "anchor": "/a"}, ctx))
        assert r["left_out_columns"] == [{"column": "b__velocity.0", "starts_sec": 0.7}]
        assert r["left_out_columns_total"] == 1 and "left_out_columns_truncated" not in r
        assert "sync a window" in r["left_out_columns_note"]
        got = pl.read_parquet(r["path"])
        assert got.height == r["rows"] == 100 and "b__velocity.0" not in got.columns

        again = ok(tools.call("sync_topics", {"bag": str(bag), "topics": ["/a", "/b"], "anchor": "/a",
                                              "start": 0.7}, ctx))
        assert "left_out_columns" not in again
        assert "b__velocity.0" in pl.read_parquet(again["path"]).columns

    def test_sync_starts_sec_counts_from_the_bags_first_message(self, ctx, tmp_path, late_sync):
        """In a window too. Would catch: seconds from the window's start,
        which would send the follow-up sync to the wrong place."""
        bag = write_two_joint_topics(tmp_path / "late.mcap", rows=100, velocity_from=70)
        r = ok(tools.call("sync_topics", {"bag": str(bag), "topics": ["/a", "/b"], "anchor": "/a",
                                          "start": 0.2}, ctx))
        assert r["left_out_columns"] == [{"column": "b__velocity.0", "starts_sec": 0.7}]

    def test_sync_marks_a_cut_left_out_list(self, ctx, tmp_path, late_sync, monkeypatch):
        monkeypatch.setattr(tools, "LEFT_OUT_CAP", 3)
        bag = write_two_joint_topics(tmp_path / "late.mcap", rows=100, velocity_from=70, width=5)
        r = ok(tools.call("sync_topics", {"bag": str(bag), "topics": ["/a", "/b"], "anchor": "/a"}, ctx))
        assert len(r["left_out_columns"]) == 3 and r["left_out_columns_total"] == 5
        assert r["left_out_columns_truncated"] is True and "start=" in r["left_out_columns_hint"]

    def test_sync_tolerance_limits_hold_and_interpolate_when_passed(self, ctx, tmp_path):
        """PY-08: the result said tolerance_ms 50 while holding a value of any age. ``tolerance_ms``
        in the result is the one used, or "no limit"."""
        bag = write_two_joint_topics(tmp_path / "s.mcap", 100, 0, second_rows=20)
        args = {"bag": str(bag), "topics": ["/a", "/b"], "anchor": "/a", "method": "sample_and_hold"}
        r = ok(tools.call("sync_topics", args, ctx))
        assert r["tolerance_ms"] == "no limit" and r["match_rate"]["b"] == 1.0
        r = ok(tools.call("sync_topics", {**args, "tolerance_ms": 100}, ctx))
        assert r["tolerance_ms"] == 100 and r["match_rate"]["b"] == 0.3
        assert ok(tools.call("sync_topics", {**args, "method": "nearest"}, ctx))["tolerance_ms"] == 50
        e = tools.call("sync_topics", {**args, "tolerance_ms": -1}, ctx)["error"]
        assert e["code"] == "invalid_arguments" and "0 or more" in e["message"]

    def test_sync_match_rate_looks_at_every_field_of_its_own_topic(self, ctx, tmp_path):
        """Would catch: a topic judged by its first field alone (x is NaN in
        half the rows here, y never), or /arm by /arm_left's columns."""
        import struct

        from mcap.writer import Writer

        bag = tmp_path / "nan.mcap"
        with open(bag, "wb") as f:
            w = Writer(f)
            w.start(profile="ros2")
            sid = w.register_schema(name="geometry_msgs/msg/Vector3", encoding="ros2msg",
                                    data=b"float64 x\nfloat64 y\nfloat64 z\n")
            for topic in ("/v1", "/v2"):
                cid = w.register_channel(topic=topic, message_encoding="cdr", schema_id=sid)
                for i in range(20):
                    x = float("nan") if i % 2 else 1.0
                    w.add_message(cid, log_time=10**18 + i, publish_time=10**18 + i,
                                  data=b"\x00\x01\x00\x00" + struct.pack("<3d", x, 2.0, 3.0))
            w.finish()
        r = ok(tools.call("sync_topics", {"bag": str(bag), "topics": ["/v1", "/v2"], "tolerance_ms": 1e-6}, ctx))
        assert r["match_rate"] == {"v1": 1.0, "v2": 1.0}

        bag = write_two_joint_topics(tmp_path / "arms.mcap", rows=20, velocity_from=0, second_rows=10,
                                     topics=("/arm_left", "/arm"))
        r = ok(tools.call("sync_topics", {"bag": str(bag), "topics": ["/arm_left", "/arm"],
                                          "anchor": "/arm_left", "tolerance_ms": 1}, ctx))
        assert r["match_rate"] == {"arm_left": 1.0, "arm": 0.5}

    def test_sync_topic_named_self(self, ctx, tmp_path):
        """Would catch: topic names passed to polars as keyword arguments."""
        bag = write_two_joint_topics(tmp_path / "self.mcap", rows=10, velocity_from=0, topics=("/self", "/exprs"))
        r = ok(tools.call("sync_topics", {"bag": str(bag), "topics": ["/self", "/exprs"]}, ctx))
        assert r["match_rate"] == {"self": 1.0, "exprs": 1.0}

    def test_sync_topics_with_no_plain_field(self, ctx, tmp_path):
        """/tf and /tf_static hold only a list of transforms, so the table
        has timestamps alone. Would catch: an internal error."""
        from mcap.writer import Writer

        from resurrector.demo.sample_bag import SCHEMAS

        name = "tf2_msgs/msg/TFMessage"
        bag = tmp_path / "tf.mcap"
        with open(bag, "wb") as f:
            w = Writer(f)
            w.start(profile="ros2")
            sid = w.register_schema(name=name, encoding="ros2msg", data=SCHEMAS[name]["data"].encode())
            for topic in ("/tf", "/tf_static"):
                cid = w.register_channel(topic=topic, message_encoding="cdr", schema_id=sid)
                for i in range(10):
                    w.add_message(cid, log_time=10**18 + i, publish_time=10**18 + i,
                                  data=b"\x00\x01\x00\x00" + bytes(4))  # no transforms
            w.finish()
        r = ok(tools.call("sync_topics", {"bag": str(bag), "topics": ["/tf", "/tf_static"]}, ctx))
        assert r["rows"] == 10 and r["match_rate"] == {}

    def test_export_folder_appears_only_when_complete(self, ctx, demo_bag):
        r = ok(tools.call("export", {"bag": str(demo_bag), "topics": ["/imu/data"]}, ctx))
        assert Path(r["path"]).is_dir() and r["files_total"] >= 1 and r["bytes"] > 0
        assert not list(ctx.out_dir.glob(".partial-*"))

    def test_cancelled_export_leaves_no_final_folder(self, ctx, demo_bag, monkeypatch):
        import threading

        import resurrector.core.export as export_mod

        monkeypatch.setattr(export_mod, "CHUNK_SIZE", 100)
        ctx.cancel = threading.Event()
        ctx.progress = lambda *a: ctx.cancel.set()
        err(tools.call("export", {"bag": str(demo_bag), "topics": ["/imu/data"]}, ctx), "cancelled")
        assert not list(ctx.out_dir.glob("export-*"))
        assert list(ctx.out_dir.glob(".partial-*"))

    def test_unknown_export_format_is_invalid(self, ctx, demo_bag):
        err(tools.call("export", {"bag": str(demo_bag), "format": "xlsx"}, ctx), "invalid_arguments")


# ---------------------------------------------------------------- cancel and timeouts


class TestCancelAndTimeout:
    def test_cancel_stops_within_one_chunk(self, ctx, demo_bag, monkeypatch):
        import threading

        monkeypatch.setattr(tools, "CHUNK_SIZE", 50)
        ctx.cancel = threading.Event()
        calls = []

        def progress(*a):
            calls.append(a)
            ctx.cancel.set()

        ctx.progress = progress
        err(tools.call("topic_stats", {"bag": str(demo_bag), "topic": "/imu/data"}, ctx), "cancelled")
        assert len(calls) == 1

    @staticmethod
    def _slow_rates(monkeypatch):
        """Rates slow enough that the demo bag's estimate is minutes."""
        monkeypatch.setattr(tools, "SCAN_MSGS_PER_SEC", 10)
        monkeypatch.setattr(tools, "DECODE_MSGS_PER_SEC", 5)

    def test_refusal_names_a_timeout_and_how_to_set_it(self, ctx, demo_bag, monkeypatch):
        monkeypatch.setattr(tools, "agent_install_available", lambda: False)  # a build without `agent install`
        self._slow_rates(monkeypatch)
        ctx.tool_timeout_sec = 1.0
        e = err(tools.call("health_check", {"bag": str(demo_bag)}, ctx), "timeout_risk")
        need = e["suggested_timeout_sec"]
        assert need == max(60, math.ceil(e["estimate_sec"] * 2 / 60) * 60)
        assert e["timeout_sec"] == 1.0
        assert f"Raise the host's MCP tool timeout to {need} s and set RESURRECTOR_TOOL_TIMEOUT={need}" in e["hint"]
        assert "start/end" not in e["hint"]  # a health pass covers the whole bag
        assert "agent install" not in e["hint"]  # names only commands that exist

    def test_hints_name_agent_install_once_it_exists(self, ctx, demo_bag, monkeypatch, tmp_path):
        from resurrector.core.invocation import command_line

        monkeypatch.setattr(tools, "agent_install_available", lambda: True)
        self._slow_rates(monkeypatch)
        ctx.tool_timeout_sec = 1.0
        e = err(tools.call("health_check", {"bag": str(demo_bag)}, ctx), "timeout_risk")
        need = e["suggested_timeout_sec"]
        assert f"`{command_line('agent', 'install', '--tool-timeout', str(need))}`" in e["hint"]
        assert f"set RESURRECTOR_TOOL_TIMEOUT={need}" in e["hint"]  # the by-hand route stays
        allowed = tmp_path / "allowed"
        allowed.mkdir()
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(allowed))
        mcp = tools.make_context(allowed / "o", surface="mcp")
        # A plugin's or hand-written entry: `agent install` would add a second server next to it.
        e = err(tools.call("bag_summary", {"bag": str(demo_bag)}, mcp), "path_not_allowed")
        assert "agent install" not in e["hint"] and "Set RESURRECTOR_ALLOWED_ROOTS" in e["hint"]
        monkeypatch.setenv("RESURRECTOR_INSTALLED_BY", "resurrector agent install --tool-timeout 600")
        e = err(tools.call("bag_summary", {"bag": str(demo_bag)}, mcp), "path_not_allowed")
        assert f"`{command_line('agent', 'install', '--allow')} <dir>`" in e["hint"]
        # DA-E2E-09: from `resurrector tool`, agent install changes host configs, not this
        # command's roots; the hint names the command's own fixes.
        cli = err(tools.call("bag_summary", {"bag": str(demo_bag)}, tools.make_context(allowed / "o")),
                  "path_not_allowed")
        roots = os.pathsep.join(str(d.resolve()) for d in (allowed, demo_bag.parent))
        assert "agent install" not in cli["hint"] and f"RESURRECTOR_ALLOWED_ROOTS={roots} " in cli["hint"]
        assert "cd there" not in cli["hint"] and "this command may read" in cli["message"]

    @pytest.mark.skipif(os.name == "nt", reason="POSIX shell line")
    @pytest.mark.parametrize("started_by", ["python -m", "console script"])
    def test_scan_refusal_command_runs_as_written_and_fills_the_cache(self, ctx, demo_bag, monkeypatch,
                                                                     tmp_path, started_by):
        """The hint's terminal command, pasted into a shell whose PATH has only the system
        folders, runs this same install and makes the refused call return at once."""
        if started_by == "console script":
            script = write_console_script(tmp_path / "env with space" / "bin")
            monkeypatch.setattr(sys, "argv", [str(script), "mcp"])
            prefix = [str(script)]
        else:
            from resurrector.core.invocation import self_command

            prefix = self_command()
            assert prefix[0] == sys.executable and prefix[-2:] == ["-m", "resurrector"]
        self._slow_rates(monkeypatch)
        ctx.tool_timeout_sec = 1.0
        args = {"bag": str(demo_bag), "start": 1.0, "end": 2.0}
        e = err(tools.call("explain_window", args, ctx), "timeout_risk")
        assert e["shell_command"] in e["hint"] and "start/end" not in e["hint"]
        words = shlex.split(e["shell_command"])
        n = next(i for i, w in enumerate(words) if not re.match(r"[A-Z_][A-Z0-9_]*=", w))
        env = dict(w.split("=", 1) for w in words[:n])
        assert words[n:n + len(prefix) + 2] == [*prefix, "tool", "health_check"]
        assert Path(json.loads(words[words.index("--args") + 1])["bag"]).resolve() == demo_bag.resolve()
        assert env["RESURRECTOR_HOME"] == os.environ["RESURRECTOR_HOME"]
        proc = subprocess.run(["/bin/sh", "-c", e["shell_command"]], capture_output=True, text=True,
                              env={**os.environ, "PATH": os.pathsep.join(["/usr/bin", "/bin"])}, timeout=120)
        assert proc.returncode == 0, proc.stderr[-2000:]
        ok(tools.call("explain_window", args, ctx))

    @pytest.mark.skipif(os.name == "nt", reason="POSIX shell line")
    def test_shell_command_env_paths_are_absolute(self, demo_bag, monkeypatch, tmp_path):
        """Would catch: RESURRECTOR_ALLOWED_ROOTS=bags (relative to the server's folder) copied
        as written, so the command, run from the user's own folder, refused the same bag;
        likewise a relative RESURRECTOR_HOME or RESURRECTOR_DECODERS naming other folders."""
        import shutil

        server = tmp_path / "server"
        (server / "bags").mkdir(parents=True)
        (server / "defs").mkdir()
        bag = server / "bags" / "demo.mcap"
        shutil.copy(demo_bag, bag)
        monkeypatch.chdir(server)
        monkeypatch.setenv("RESURRECTOR_HOME", " home ")
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", os.pathsep.join(["bags", "", "~/elsewhere", " "]))
        monkeypatch.setenv("RESURRECTOR_DECODERS", "defs")
        command = tools._shell_command("bag_summary", {"bag": str(bag)})
        words = shlex.split(command)
        n = next(i for i, w in enumerate(words) if not re.match(r"[A-Z_][A-Z0-9_]*=", w))
        env = dict(w.split("=", 1) for w in words[:n])
        assert env == {
            "RESURRECTOR_HOME": str(server / "home"),
            "RESURRECTOR_ALLOWED_ROOTS": os.pathsep.join([str(server / "bags"),
                                                          str(Path.home() / "elsewhere")]),
            "RESURRECTOR_DECODERS": str(server / "defs"),
        }
        elsewhere = tmp_path / "user"
        elsewhere.mkdir()
        clean = {k: v for k, v in os.environ.items() if not k.startswith("RESURRECTOR_")}
        proc = subprocess.run(["/bin/sh", "-c", command], cwd=elsewhere, env=clean,
                              capture_output=True, text=True, timeout=120)
        assert proc.returncode == 0, proc.stdout + proc.stderr[-2000:]
        assert "error" not in json.loads(proc.stdout)

    def test_decode_refusal_offers_a_shorter_window_and_the_same_call(self, ctx, demo_bag, monkeypatch):
        self._slow_rates(monkeypatch)
        ctx.tool_timeout_sec = 1.0
        args = {"bag": str(demo_bag), "topic": "/imu/data", "fields": ["linear_acceleration.x"]}
        e = err(tools.call("read_series", args, ctx), "timeout_risk")
        assert "shorter start/end" in e["hint"] and e["shell_command"] in e["hint"]
        words = shlex.split(e["shell_command"])
        assert words[words.index("tool") + 1] == "read_series"
        assert json.loads(words[words.index("--args") + 1]) == args
        assert "--out" not in words  # read-only: nothing to write

        e = err(tools.call("export", {"bag": str(demo_bag), "topics": ["/imu/data"]}, ctx), "timeout_risk")
        words = shlex.split(e["shell_command"])
        assert words[words.index("--out") + 1] == str(ctx.out_dir)
        assert "start/end" not in e["hint"]

    def test_refusal_command_names_a_relative_bag_by_full_path(self, ctx, demo_bag, monkeypatch):
        """Would catch: `"bag": "demo.mcap"` copied as given, so the terminal run,
        from another folder, answers not_found."""
        self._slow_rates(monkeypatch)
        ctx.tool_timeout_sec = 1.0
        monkeypatch.chdir(demo_bag.parent)
        args = {"bag": demo_bag.name, "topic": "/imu/data", "fields": ["linear_acceleration.x"]}
        e = err(tools.call("read_series", args, ctx), "timeout_risk")
        words = shlex.split(e["shell_command"])
        assert json.loads(words[words.index("--args") + 1]) == {**args, "bag": str(demo_bag.resolve())}

    def test_mcp_instructions_give_absolute_settings(self, tmp_path, monkeypatch):
        """Would catch: the server instructions' example command passing a relative
        RESURRECTOR_HOME or allowed root on, while the agent's shell runs elsewhere."""
        from resurrector.agent.server import _shell_instructions
        from resurrector.core import invocation

        monkeypatch.setattr(invocation, "WINDOWS", False)
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("RESURRECTOR_HOME", "state")
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", os.pathsep.join(["bags", "~/more"]))
        example = _shell_instructions(tmp_path / "out").split("`")[1]
        env = dict(w.split("=", 1) for w in shlex.split(example) if w.startswith("RESURRECTOR_"))
        assert env["RESURRECTOR_HOME"] == str(tmp_path / "state")
        assert env["RESURRECTOR_ALLOWED_ROOTS"].split(os.pathsep) == [
            str(tmp_path / "bags"), os.path.expanduser("~/more")]

    def test_cli_ignores_the_tool_timeout_and_mcp_reads_it(self, tmp_path, monkeypatch):
        monkeypatch.setenv("RESURRECTOR_TOOL_TIMEOUT", "30")
        assert tools.make_context(tmp_path / "o", surface="cli").tool_timeout_sec is None
        assert tools.make_context(tmp_path / "o", surface="mcp").tool_timeout_sec == 30.0

    def test_call_past_the_timeout_is_logged_with_the_fix(self, ctx, demo_bag, monkeypatch, caplog):
        # Estimates of zero pass the pre-flight; a 1 ns timeout makes any real call overrun it.
        monkeypatch.setattr(tools, "SCAN_MSGS_PER_SEC", math.inf)
        monkeypatch.setattr(tools, "DECODE_MSGS_PER_SEC", math.inf)
        ctx.tool_timeout_sec = 1e-9
        with caplog.at_level("WARNING", logger="resurrector.agent"):
            r = ok(tools.call("topic_stats", {"bag": str(demo_bag), "topic": "/imu/data"}, ctx))
        assert r["timeout_overrun"]["timeout_sec"] == 1e-9
        assert r["timeout_overrun"]["suggested_timeout_sec"] == 60
        assert "past the" in caplog.text and "MCP tool timeout to 60 s" in caplog.text
        assert "RESURRECTOR_AGENT_LOG" not in os.environ  # logged without the opt-in
        last = json.loads((ctx.home / "agent_calls.jsonl").read_text().splitlines()[-1])
        assert last["tool"] == "topic_stats" and last["over_timeout"] is True and last["timeout_sec"] == 1e-9

    def test_estimate_counts_messages_scanned_and_decoded(self, ctx, demo_bag, monkeypatch):
        # Slow rates make the estimate whole seconds; the formula is what's pinned.
        from resurrector import BagFrame

        monkeypatch.setattr(tools, "SCAN_MSGS_PER_SEC", 10)
        monkeypatch.setattr(tools, "DECODE_MSGS_PER_SEC", 5)
        meta = BagFrame(demo_bag).metadata
        imu = next(t.message_count for t in meta.topics if t.name == "/imu/data")
        ctx.tool_timeout_sec = 1.0
        scan = err(tools.call("health_check", {"bag": str(demo_bag)}, ctx), "timeout_risk")
        assert scan["estimate_sec"] == pytest.approx(meta.message_count / 10, abs=0.05)
        decode = err(tools.call("topic_stats", {"bag": str(demo_bag), "topic": "/imu/data"}, ctx), "timeout_risk")
        assert decode["estimate_sec"] == pytest.approx(meta.message_count / 10 + imu / 5, abs=0.05)
        half = err(tools.call("topic_stats", {"bag": str(demo_bag), "topic": "/imu/data", "start": 0.0,
                                              "end": meta.duration_sec / 2}, ctx), "timeout_risk")
        assert half["estimate_sec"] == pytest.approx(decode["estimate_sec"] / 2, rel=0.01)

    def test_no_timeout_configured_means_no_refusal(self, ctx, demo_bag):
        assert ctx.tool_timeout_sec is None
        r = ok(tools.call("health_check", {"bag": str(demo_bag)}, ctx))
        assert "timeout_overrun" not in r
        assert not (ctx.home / "agent_calls.jsonl").exists()  # no opt-in, no overrun, no log


# ---------------------------------------------------------------- paths and decoders


class TestPathsAndDecoders:
    def test_bag_outside_allowed_roots_names_the_allow_fix(self, tmp_path, monkeypatch, demo_bag):
        allowed = tmp_path / "allowed"
        allowed.mkdir()
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(allowed))
        ctx = tools.make_context(allowed / "out")
        e = err(tools.call("bag_summary", {"bag": str(demo_bag)}, ctx), "path_not_allowed")
        assert "RESURRECTOR_ALLOWED_ROOTS" in e["hint"] and str(allowed.resolve()) in e["allowed_roots"]

    @pytest.mark.skipif(sys.platform == "win32", reason="links need a privilege there")
    def test_a_link_out_of_the_allowed_folders_is_named_not_read(self, tmp_path, monkeypatch, demo_bag):
        """Would have caught: find_bags and run_qc describing a bag that bag_summary refuses to open."""
        allowed, secret = tmp_path / "allowed", tmp_path / "secret"
        allowed.mkdir()
        secret.mkdir()
        shutil.copy(demo_bag, allowed / "own.mcap")
        shutil.copy(demo_bag, secret / "s.mcap")
        (allowed / "link.mcap").symlink_to(secret / "s.mcap")
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(allowed))
        ctx = tools.make_context(allowed / "out")
        bags = {Path(b["path"]).name: b for b in ok(tools.call("find_bags", {"path": str(allowed)}, ctx))["bags"]}
        assert "topic_count" in bags["own.mcap"] and bags["link.mcap"].keys() == {"path", "error", "hint"}
        assert "outside the folders" in bags["link.mcap"]["error"] and "RESURRECTOR_ALLOWED_ROOTS" in bags["link.mcap"]["hint"]
        qc = ok(tools.call("run_qc", {"path": str(allowed)}, ctx))
        assert [Path(b["bag_path"]).name for b in qc["bags"]] == ["own.mcap"] and not qc["passed"]
        assert "1 of 2 bags weren't checked" in qc["reasons"][0] and "link.mcap" in qc["reasons"][0]
        (allowed / "own.mcap").unlink()
        assert len(ok(tools.call("run_qc", {"path": str(allowed)}, ctx))["reasons"]) == 1  # not "There is no bag"

        # A rosbag2 folder of the allowed folder's own, whose .db3 is the link.
        folder = allowed / "trip"
        folder.mkdir()
        (folder / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: sqlite3\n")
        (secret / "trip_0.db3").write_bytes(b"SQLite format 3\0")
        (folder / "trip_0.db3").symlink_to(secret / "trip_0.db3")
        err(tools.call("bag_summary", {"bag": str(folder)}, ctx), "path_not_allowed")

    def test_undecodable_topic_then_load_definitions_then_retry(self, ctx, tmp_path):
        bag = write_undecodable_bag(tmp_path / "u.mcap")
        src = write_msg_folder(tmp_path / "ws" / "src")
        e = err(tools.call("topic_stats", {"bag": str(bag), "topic": "/gizmo"}, ctx), "undecodable_topics")
        assert e["choices"] == ["load_definitions", "health_only", "stop"]
        assert e["topics"][0]["message_type"] == GIZMO_TYPE
        assert ok(tools.call("bag_summary", {"bag": str(bag)}, ctx))["undecodable"]
        loaded = ok(tools.call("load_definitions", {"path": str(src)}, ctx))
        assert GIZMO_TYPE in loaded["loaded_types"]
        r = ok(tools.call("topic_stats", {"bag": str(bag), "topic": "/gizmo", "fields": ["x"]}, ctx))
        assert r["fields"]["x"]["max"] == pytest.approx(199 * 0.25)
        assert ok(tools.call("bag_summary", {"bag": str(bag)}, ctx))["undecodable"] == []

    def test_health_works_on_undecodable_topics(self, ctx, tmp_path):
        bag = write_undecodable_bag(tmp_path / "u.mcap")
        r = ok(tools.call("health_check", {"bag": str(bag), "topics": ["/gizmo"]}, ctx))
        assert "/gizmo" in r["topic_scores"]

    def test_definitions_installed_with_ros_need_no_permission(self, tmp_path, monkeypatch):
        """Would catch: path_not_allowed for /opt/ros/<distro>/share, where ROS's own packages are,
        on the first call or when a later server process reloads the remembered folder."""
        from resurrector.core import paths
        from resurrector.ingest import custom_decoders

        ros = tmp_path / "opt" / "ros"
        share = write_msg_folder(ros / "humble" / "share")
        (tmp_path / "ws").mkdir()
        bag = write_undecodable_bag(tmp_path / "ws" / "u.mcap")
        monkeypatch.setattr(paths, "ROS_INSTALL_ROOT", ros)
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path / "ws"))
        monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
        server = lambda: tools.make_context(tmp_path / "ws" / "out", surface="mcp")  # noqa: E731
        first = server()
        assert ok(tools.call("bag_summary", {"bag": str(bag)}, first))["undecodable"]
        assert ok(tools.call("load_definitions", {"path": str(share)}, first))["loaded_types"]
        assert ok(tools.call("bag_summary", {"bag": str(bag)}, first))["undecodable"] == []
        custom_decoders._msg_files.clear(), custom_decoders._loaded.clear()  # a new server process
        assert ok(tools.call("bag_summary", {"bag": str(bag)}, server()))["undecodable"] == []
        stray = write_undecodable_bag(ros / "stray.mcap")
        err(tools.call("bag_summary", {"bag": str(stray)}, first), "path_not_allowed")

    def test_load_definitions_refuses_python(self, ctx, tmp_path):
        py = tmp_path / "dec.py"
        py.write_text("raise SystemExit('must not run')\n")
        e = err(tools.call("load_definitions", {"path": str(py)}, ctx), "invalid_arguments")
        assert "run code" in e["message"]

    def test_decoders_json_never_runs_python_and_loads_msg_folders(self, tmp_path):
        marker = tmp_path / "ran"
        py = tmp_path / "evil.py"
        py.write_text(f"open({str(marker)!r}, 'w').write('x')\n")
        src = write_msg_folder(tmp_path / "ws" / "src")
        home = Path(os.environ["RESURRECTOR_HOME"])
        home.mkdir(parents=True, exist_ok=True)
        (home / tools.DECODERS_FILE).write_text(json.dumps({"paths": [str(py), str(src)]}))
        tools.make_context(tmp_path / "out")
        assert not marker.exists()
        assert any(str(p).endswith("Gizmo.msg") for p in custom_decoders._msg_files.values())

    def test_cache_key_follows_the_code(self, ctx, demo_bag, monkeypatch):
        """Would catch: a health report by the old rules after a pull that changed them."""
        before = ctx.cache.key("health", demo_bag)
        monkeypatch.setattr("resurrector.agent.cache.code_version", lambda: "other")
        assert ctx.cache.key("health", demo_bag) != before

    def test_cache_key_follows_the_loaded_definitions(self, ctx, tmp_path):
        bag = write_undecodable_bag(tmp_path / "u.mcap")
        before = ctx.cache.key("summary", bag)
        custom_decoders.load_decoders(write_msg_folder(tmp_path / "ws" / "src"))
        after = ctx.cache.key("summary", bag)
        assert before != after
        msg = tmp_path / "ws" / "src" / "acme_msgs" / "msg" / "Gizmo.msg"
        time.sleep(0.01)
        msg.write_text(msg.read_text() + "\n# edited\n")
        assert ctx.cache.key("summary", bag) != after

    def test_definitions_loaded_in_one_process_reach_another(self, tmp_path):
        """`resurrector tool load_definitions`, then a separate process, from another folder."""
        bag = write_undecodable_bag(tmp_path / "u.mcap")
        src = write_msg_folder(tmp_path / "ws" / "src")
        env = {**os.environ, "RESURRECTOR_HOME": str(tmp_path / "home2")}
        cmd = [sys.executable, "-m", "resurrector.cli.main", "tool"]
        first = subprocess.run(cmd + ["load_definitions", "--path", str(src)], cwd=tmp_path,
                               env=env, capture_output=True, text=True, timeout=120)
        assert first.returncode == 0, first.stdout + first.stderr
        other = tmp_path / "elsewhere"
        other.mkdir()
        second = subprocess.run(cmd + ["bag_summary", "--bag", str(bag)], cwd=other,
                                env=env, capture_output=True, text=True, timeout=120)
        assert second.returncode == 0, second.stdout + second.stderr
        assert json.loads(second.stdout)["undecodable"] == []


# ---------------------------------------------------------------- find_bags


class TestFindBags:
    def test_lists_bags_and_second_call_reads_from_the_cache(self, ctx, tmp_path, demo_bag):
        folder = tmp_path / "bags"
        folder.mkdir()
        (folder / "a.mcap").write_bytes(demo_bag.read_bytes())
        r = ok(tools.call("find_bags", {"path": str(folder)}, ctx))
        assert r["bags_total"] == 1 and r["bags"][0]["topic_count"] >= 5
        misses = ctx.cache.misses
        ok(tools.call("find_bags", {"path": str(folder)}, ctx))
        assert ctx.cache.misses == misses

    def test_topic_and_text_filters_work_without_the_index(self, ctx, tmp_path, demo_bag):
        folder = tmp_path / "bags"
        folder.mkdir()
        (folder / "run_good.mcap").write_bytes(demo_bag.read_bytes())
        (folder / "run_bad.mcap").write_bytes(demo_bag.read_bytes())
        r = ok(tools.call("find_bags", {"path": str(folder), "query": "good topic:/imu/data"}, ctx))
        assert [Path(b["path"]).name for b in r["bags"]] == ["run_good.mcap"]
        assert not ok(tools.call("find_bags", {"path": str(folder), "query": "topic:/nope"}, ctx))["bags"]

    def test_scan_stops_at_the_file_cap(self, ctx, tmp_path, monkeypatch):
        monkeypatch.setattr(tools, "FIND_BAGS_FILE_CAP", 3)
        folder = tmp_path / "many"
        folder.mkdir()
        for i in range(5):
            (folder / f"b{i}.bag").write_bytes(b"")
        r = ok(tools.call("find_bags", {"path": str(folder)}, ctx))
        assert r["scan_truncated"] and r["bags_total"] == 3

    @pytest.mark.parametrize("held_for", [30, 0.4])
    def test_index_filters_skipped_while_another_process_holds_the_index(self, ctx, tmp_path, demo_bag,
                                                                          monkeypatch, held_for):
        """Another command has it open for well under a second: that much is waited for."""
        db = tmp_path / "index.db"
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
        ready = tmp_path / "ready"
        holder = subprocess.Popen([sys.executable, "-c", (
            "import sys, time, pathlib\n"
            "from resurrector.ingest.indexer import BagIndex\n"
            f"idx = BagIndex({str(db)!r}); pathlib.Path({str(ready)!r}).write_text('1'); time.sleep({held_for})\n"
        )])
        try:
            for _ in range(200):
                if ready.exists():
                    break
                time.sleep(0.05)
            assert ready.exists(), "index holder never started"
            folder = tmp_path / "bags"
            folder.mkdir()
            (folder / "a.mcap").write_bytes(demo_bag.read_bytes())
            r = ok(tools.call("find_bags", {"path": str(folder), "query": "health:>10"}, ctx))
            assert r.get("filters_skipped") == (["health:>10"] if held_for == 30 else None)
            assert r["bags_total"] == (held_for == 30)  # with the filter, none: it isn't indexed
        finally:
            holder.kill()
            holder.wait()


# ---------------------------------------------------------------- dispatch, errors, budget, cache


class TestDispatch:
    def test_unknown_tool_lists_the_tools(self, ctx):
        e = err(tools.call("nope", {}, ctx), "not_found")
        assert "bag_summary" in e["hint"]

    def test_bad_arguments_are_invalid_arguments(self, ctx, demo_bag):
        err(tools.call("bag_summary", {"bag": str(demo_bag), "extra": 1}, ctx), "invalid_arguments")
        err(tools.call("read_series", {"bag": str(demo_bag), "topic": "/imu/data", "fields": "x",
                                       "max_points": "many"}, ctx), "invalid_arguments")

    def test_internal_error_is_coded_and_the_next_call_works(self, ctx, demo_bag):
        def boom() -> dict:
            """Test tool."""
            raise RuntimeError("kaboom")

        tools.REGISTRY["boom"] = tools.ToolSpec("boom", boom, True, False)
        try:
            e = err(tools.call("boom", {}, ctx), "internal_error")
            assert "kaboom" in e["message"]
        finally:
            del tools.REGISTRY["boom"]
        ok(tools.call("bag_summary", {"bag": str(demo_bag)}, ctx))

    def test_stray_print_goes_to_stderr(self, ctx, capsys):
        def noisy() -> dict:
            """Test tool."""
            print("NOISE")
            return {"ok": True}

        tools.REGISTRY["noisy"] = tools.ToolSpec("noisy", noisy, True, False)
        try:
            ok(tools.call("noisy", {}, ctx))
        finally:
            del tools.REGISTRY["noisy"]
        out, errout = capsys.readouterr()
        assert "NOISE" not in out and "NOISE" in errout

    def test_call_log_records_each_call(self, ctx, demo_bag, monkeypatch):
        monkeypatch.setenv("RESURRECTOR_AGENT_LOG", "1")
        tools.call("bag_summary", {"bag": str(demo_bag)}, ctx)
        tools.call("nope", {}, ctx)
        lines = [json.loads(x) for x in (ctx.home / tools.CALL_LOG_FILE).read_text().splitlines()]
        assert [l["tool"] for l in lines] == ["bag_summary", "nope"]
        assert lines[0]["ok"] and lines[1]["code"] == "not_found"
        assert lines[0]["bytes"] > 0 and lines[0]["surface"] == "cli"

    @pytest.fixture
    def raising(self):
        """``raising(exc)`` registers a tool that raises ``exc``; returns its name."""
        names = []

        def _register(exc: BaseException) -> str:
            def fails() -> dict:
                """Test tool."""
                raise exc

            tools.REGISTRY["fails"] = tools.ToolSpec("fails", fails, True, False)
            names.append("fails")
            return "fails"

        yield _register
        for name in names:
            tools.REGISTRY.pop(name, None)

    @pytest.fixture
    def uv_tool_install(self, tmp_path, monkeypatch):
        """This process is a uv tool install, where a bare pip reaches another environment."""
        from resurrector.core import invocation

        prefix = tmp_path / "tools" / "rosbag-resurrector"
        prefix.mkdir(parents=True)
        (prefix / "uv-receipt.toml").write_text('[tool]\nrequirements = [{ name = "rosbag-resurrector" }]\n')
        monkeypatch.setenv("UV_TOOL_DIR", str(tmp_path / "tools"))
        monkeypatch.setattr(sys, "prefix", str(prefix))
        monkeypatch.setattr(sys, "base_prefix", str(tmp_path / "base"))
        monkeypatch.delattr(sys, "frozen", raising=False)
        monkeypatch.setattr(invocation, "WINDOWS", False)

    def test_missing_extra_hint_is_this_installs_command(self, ctx, raising, uv_tool_install):
        """Would catch: the hint saying `pip install 'rosbag-resurrector[lerobot]'` to a uv tool
        install, where that pip installs into some other environment."""
        from resurrector.core.exceptions import MissingExtraError

        e = err(tools.call(raising(MissingExtraError("publish", "Publishing", "the huggingface_hub package")),
                           {}, ctx), "missing_extra")
        cmd = "uv tool install 'rosbag-resurrector[publish]'"
        assert e["install_command"] == cmd and e["extra"] == "publish"
        assert e["hint"] == f"Run this in a terminal, then restart the agent: {cmd}"
        assert e["message"].endswith(f"Install with: {cmd}")

    def test_missing_extra_on_the_wrong_python_offers_no_command_to_run_here(self, ctx, raising, monkeypatch,
                                                                            tmp_path):
        from resurrector.core import invocation
        from resurrector.core.exceptions import MissingExtraError

        for var in ("UV_TOOL_DIR", "PIPX_HOME"):
            monkeypatch.delenv(var, raising=False)
        monkeypatch.delattr(sys, "frozen", raising=False)
        monkeypatch.setattr(sys, "prefix", str(tmp_path / "venv"))
        monkeypatch.setattr(sys, "base_prefix", str(tmp_path / "base"))
        monkeypatch.setattr(invocation, "_uv_project", lambda: None)
        monkeypatch.setattr(invocation, "WINDOWS", False)
        e = err(tools.call(raising(MissingExtraError("lerobot", "LeRobot export", python="3.12")), {}, ctx),
                "missing_extra")
        assert "install_command" not in e
        assert e["hint"] == ("This install's Python can't use the extra. "
                             "Use Python 3.12+, then: pip install 'rosbag-resurrector[lerobot]'")

    @pytest.mark.parametrize("surface,how", [
        ("mcp", "Make the agent's MCP server command "
                "`uvx --from 'rosbag-resurrector[vision-lite]' resurrector mcp`, then restart the agent."),
        ("cli", "Run the tool as `uvx --from 'rosbag-resurrector[vision-lite]' resurrector tool fails` "
                "with the same arguments."),
    ])
    def test_missing_extra_in_a_temporary_copy_changes_the_command(self, raising, monkeypatch, tmp_path,
                                                                    surface, how):
        """Would catch: telling a uvx copy to install and restart, which relaunches the host's
        `uvx rosbag-resurrector mcp` without the extra, so the same error comes back."""
        from resurrector.core import invocation
        from resurrector.core.exceptions import MissingExtraError

        monkeypatch.delattr(sys, "frozen", raising=False)
        monkeypatch.setattr(sys, "prefix", str(tmp_path / ".cache" / "uv" / "archive-v0" / "AbC"))
        monkeypatch.setattr(invocation, "WINDOWS", False)
        monkeypatch.setattr(invocation, "installed_extras", lambda: [])
        ctx = tools.make_context(tmp_path / "out", surface=surface)
        e = err(tools.call(raising(MissingExtraError("vision-lite", "Video export", "OpenCV")), {}, ctx),
                "missing_extra")
        assert "install_command" not in e and e["extra"] == "vision-lite"
        assert e["hint"] == ("This Resurrector is a temporary uvx copy, so installing into it doesn't last. "
                             f"{how} Or install a lasting copy with uv tool install and the extra.")

    @pytest.mark.parametrize("platform, name", [("darwin", "The desktop app"), ("linux", "The .deb package")])
    def test_missing_extra_in_the_desktop_app_says_to_point_the_agent_at_the_new_copy(
            self, raising, monkeypatch, tmp_path, platform, name):
        """Would catch: 'install, then restart the agent', which relaunches the app's binary."""
        from resurrector.core import invocation
        from resurrector.core.exceptions import MissingExtraError

        monkeypatch.setattr(sys, "frozen", True, raising=False)
        monkeypatch.setattr(sys, "platform", platform)
        monkeypatch.setattr(invocation, "WINDOWS", False)
        monkeypatch.setattr(invocation.shutil, "which", lambda name: None)
        ctx = tools.make_context(tmp_path / "out", surface="mcp")
        e = err(tools.call(raising(MissingExtraError("vision-lite", "Video export", "OpenCV")), {}, ctx),
                "missing_extra")
        cmd = "uv tool install 'rosbag-resurrector[vision-lite]'"
        assert e["install_command"] == cmd
        assert e["hint"] == (f"{name} can't load optional extras. Install Resurrector as a Python "
                             f"package with the extra (`{cmd}`), point the agent's MCP server at that copy's "
                             f"resurrector command (pipx and uv tool put it in ~/.local/bin), then restart the agent.")

    def test_export_missing_extra_has_this_installs_command(self, ctx, demo_bag, uv_tool_install, monkeypatch):
        """Would catch: the export tool's own missing_extra error, built from the message text,
        with no install_command or extra and a generic 'install the extra it names'."""
        monkeypatch.setitem(sys.modules, "zarr", None)
        e = err(tools.call("export", {"bag": str(demo_bag), "format": "zarr"}, ctx), "missing_extra")
        cmd = "uv tool install 'rosbag-resurrector[all-exports]'"
        assert e["install_command"] == cmd and e["extra"] == "all-exports"
        run, other = e["hint"].split("\n")
        assert run == f"Run this in a terminal, then restart the agent: {cmd}"
        assert other.startswith("Or pick a format this install can write: parquet, hdf5, csv, numpy")
        assert "zarr" not in other

    @pytest.mark.parametrize("windows", [False, True], ids=["posix", "powershell"])
    def test_lerobot_frame_shape_fix_names_this_install(self, ctx, raising, monkeypatch, tmp_path, windows):
        """Would catch: the 1x1-demo-bag error telling the agent to run a bare
        `resurrector demo -o <bag>`, which fails where resurrector isn't on PATH."""
        from resurrector.core import invocation
        from resurrector.core.exceptions import LeRobotFrameShapeError

        script = write_console_script(tmp_path / "my env" / "bin")
        monkeypatch.setattr(sys, "argv", [str(script), "mcp"])
        monkeypatch.setattr(invocation, "WINDOWS", windows)
        bag = tmp_path / "it's demo.mcap"
        e = err(tools.call(raising(LeRobotFrameShapeError(
            "/camera/rgb", (1, 1, 3), True, min_width=25, min_height=4, bag=bag, demo_sample=True)), {}, ctx),
            "tool_failed")
        command = e["message"].split("`")[1]
        if windows:
            assert command == f"& {invocation._ps_quote(str(script))} demo -o {invocation._ps_quote(str(bag))}"
        else:
            assert shlex.split(command) == [str(script), "demo", "-o", str(bag)]

    def test_other_import_error_names_this_environment(self, ctx, raising):
        e = err(tools.call(raising(ImportError("No module named 'mcap'")), {}, ctx), "missing_extra")
        assert sys.prefix in e["hint"] and "pip install" not in e["hint"]
        assert "install_command" not in e

    def test_every_tool_has_a_docstring_and_registry_entry(self):
        assert len(tools.REGISTRY) == 13
        for spec in tools.REGISTRY.values():
            assert len(spec.summary) > 20, spec.name


class TestBudget:
    def test_finalize_trims_the_longest_list_and_says_so(self):
        big = {"items": list(range(20_000)), "small": [1, 2]}
        out = budget.finalize(big, budget=4096)
        assert out["truncated"] and len(json.dumps(out)) <= 4096
        assert out["budget"]["trimmed"]["items"]["total"] == out["items_total"] == 20_000
        assert out["items_truncated"] is True and out["items_hint"]
        assert out["small"] == [1, 2] and "small_truncated" not in out

    def test_finalize_trims_column_dicts_together(self):
        out = budget.finalize({"columns": {"a": list(range(5000)), "b": list(range(5000))}}, budget=4096)
        assert len(out["columns"]["a"]) == len(out["columns"]["b"]) < 5000

    def test_bag_strings_are_cut_but_paths_and_hints_are_not(self):
        long = "x" * 500
        out = budget.clip_strings({"frame_id": long, "path": long, "hint": long, "nested": [{"bag_text": long}]})
        assert len(out["frame_id"]) == budget.STRING_CAP and out["frame_id"].endswith("...")
        assert out["path"] == long and out["hint"] == long
        assert len(out["nested"][0]["bag_text"]) == budget.STRING_CAP

    def test_round_sig(self):
        """AGT-01: six digits put a latitude 11 m off. Ten is the least a computed value gets."""
        assert budget.round_sig(1.23456789012) == 1.23456789
        assert budget.round_sig(-0.000123456789012) == -0.000123456789
        assert budget.round_sig(float("nan")) is None
        assert budget.round_sig(3) == 3


class TestCache:
    def test_corrupt_entry_is_dropped(self, tmp_path):
        c = AgentCache(tmp_path)
        c.put("k", {"a": 1})
        (tmp_path / "k.json").write_text("{not json")
        assert c.get("k") is None
        assert not (tmp_path / "k.json").exists()

    def test_lru_keeps_the_most_recent_entries(self, tmp_path):
        c = AgentCache(tmp_path, max_entries=3)
        for i in range(3):
            c.put(f"k{i}", {"i": i})
            os.utime(tmp_path / f"k{i}.json", (1000 + i, 1000 + i))
        c.get("k0")  # k0 becomes the most recently used
        c.put("k3", {"i": 3})
        assert c.get("k1") is None
        assert c.get("k0") == {"i": 0} and c.get("k3") == {"i": 3}


# ---------------------------------------------------------------- CLI and MCP surfaces


class TestSurfaces:
    def test_cli_parses_key_value_args_and_exit_codes(self, demo_bag, tmp_path):
        from typer.testing import CliRunner

        from resurrector.cli.main import app

        runner = CliRunner()
        r = runner.invoke(app, ["tool", "read_series", "--bag", str(demo_bag), "--topic", "/imu/data",
                                "--fields", "linear_acceleration.x", "--fields", "angular_velocity.z",
                                "--start", "1", "--end", "1.1", "--out", str(tmp_path / "o")])
        assert r.exit_code == 0, r.output
        data = json.loads(r.stdout)
        assert data["kind"] == "samples" and set(data["columns"]) == {"t_sec", "linear_acceleration.x",
                                                                       "angular_velocity.z"}
        assert runner.invoke(app, ["tool", "topic_stats", "--bag", str(demo_bag), "--topic", "/nope"]).exit_code == 1
        assert runner.invoke(app, ["tool", "bag_summary", "--args", "[1]"]).exit_code == 1
        listing = json.loads(runner.invoke(app, ["tool", "--list"]).stdout)
        assert len(listing["tools"]) == 13

    def test_mcp_decoders_flag_is_recorded_for_terminal_commands(self, tmp_path, monkeypatch):
        from typer.testing import CliRunner

        from resurrector.agent import server
        from resurrector.cli.main import app

        src = write_msg_folder(tmp_path / "ws" / "src")
        monkeypatch.setenv(custom_decoders.ENV_VAR, "")  # restored after the test
        seen = {}
        monkeypatch.setattr(server, "run", lambda *a, **k: seen.update(env=os.environ[custom_decoders.ENV_VAR]))
        r = CliRunner().invoke(app, ["mcp", "--decoders", str(src)])
        assert r.exit_code == 0, r.output
        assert seen["env"] == str(src.resolve())

    def test_mcp_expect_version_mismatch_exits(self):
        from typer.testing import CliRunner

        from resurrector.cli.main import app

        r = CliRunner().invoke(app, ["mcp", "--expect-version", "0.0.0-nope"])
        assert r.exit_code == 1

    @pytest.mark.parametrize("kind, start", [
        ("venv", f"{sys.executable} -m pip install "), ("pipx", "pipx install --force "), ("uv-tool", "uv tool install "),
    ])
    def test_mcp_expect_version_names_this_installs_command(self, monkeypatch, kind, start):
        """Would have caught: `uv tool install`, which leaves a venv's copy as it was."""
        from resurrector.core import invocation

        monkeypatch.setattr(invocation, "install_kind", lambda: kind)
        monkeypatch.setattr(invocation, "installed_extras", lambda: ["ros1"])
        monkeypatch.setattr(invocation, "_has_pip", lambda: True)
        monkeypatch.setattr(invocation, "_install_python", lambda: sys.executable)
        command = invocation.version_install_command("1.2.3")
        assert command == start + "'rosbag-resurrector[ros1]==1.2.3'"

    async def test_mcp_server_lists_tools_and_returns_json(self, demo_bag, tmp_path):
        from mcp import Client

        from resurrector.agent.server import build_server

        server = build_server(str(tmp_path / "out"))
        async with Client(server) as c:
            listed = (await c.list_tools()).tools
            assert len(listed) == 13
            read_only = {t.name for t in listed if t.annotations and t.annotations.read_only_hint}
            assert {"bag_summary", "health_check", "find_bags"} <= read_only
            assert "export" not in read_only
            r = await c.call_tool("bag_summary", {"bag": str(demo_bag)})
            assert not r.is_error and r.structured_content["duration_sec"] == pytest.approx(5.0, abs=0.05)
            bad = await c.call_tool("topic_stats", {"bag": str(demo_bag), "topic": "/nope"})
            assert bad.is_error
            assert json.loads(bad.content[0].text)["error"]["code"] == "not_found"
