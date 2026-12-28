"""What an agent reads in a tool result is true: numbers as recorded, every field reachable,
every cut said and undone by the argument its hint names, one rule for a window's end.

The findings are from the v0.10.0 claims audit (AGT-*, RAINY-*, GAP-19, DOC-17).
"""

from __future__ import annotations

import ast
import errno
import inspect
import json
import math
import re
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import pytest

from resurrector.agent import budget, tools
from resurrector.core.export import EXPORT_FORMATS, dependency_error
from resurrector.demo.sample_bag import BagConfig, generate_bag
from tests.fixtures.typed_bag import BOOL, FIX, FLOAT, T0, TEXT, write_typed_bag

MS = 1_000_000


@pytest.fixture(autouse=True)
def env(monkeypatch, tmp_path):
    for var in ("RESURRECTOR_ALLOWED_ROOTS", "RESURRECTOR_TOOL_TIMEOUT", "RESURRECTOR_AGENT_LOG",
                "RESURRECTOR_AGENT_MAX_BYTES", "RESURRECTOR_OUT", "RESURRECTOR_INSTALLED_BY", "RESURRECTOR_WORKSPACE"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "rr"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))


@pytest.fixture
def ctx(tmp_path):
    return tools.make_context(tmp_path / "out")


def ok(name, args, ctx):
    r = tools.call(name, {k: str(v) if isinstance(v, Path) else v for k, v in args.items()}, ctx)
    assert "error" not in r, r
    assert len(json.dumps(r)) <= budget.max_bytes(), name
    return r


def err(name, args, ctx):
    r = tools.call(name, {k: str(v) if isinstance(v, Path) else v for k, v in args.items()}, ctx)
    assert "error" in r, r
    assert r["error"]["hint"], r
    return r["error"]


def latitude(i: int) -> float:
    return 37.7749295 + i * 1e-6


@pytest.fixture(scope="module")
def robot(tmp_path_factory) -> Path:
    """20 s: /fix at 100 Hz, /estop (true from 5 to 7 s) and /mode at 10 Hz, /x at 100 Hz with every fifth NaN."""
    messages = [(i * 10 * MS, "/fix", {"latitude": latitude(i), "accuracy": 0.1 + i, "ticks": 2**60 + i,
                                       "sats": 12_345_678 + i}) for i in range(2000)]
    messages += [(i * 100 * MS + 1, "/estop", {"data": 50 <= i < 70}) for i in range(200)]
    messages += [(i * 100 * MS + 2, "/mode", {"data": "AUTO" if i < 120 else "MANUAL"}) for i in range(200)]
    messages += [(i * 10 * MS + 3, "/x", {"data": math.nan if i % 5 == 0 else i / 2000}) for i in range(2000)]
    return write_typed_bag(tmp_path_factory.mktemp("robot") / "robot.mcap",
                           {"/fix": FIX, "/estop": BOOL, "/mode": TEXT, "/x": FLOAT}, messages)


# ---------------------------------------------------------------- AGT-01, AGT-09: numbers as recorded


def test_sample_time_is_not_a_payload_clock(tmp_path, ctx):
    schema = ("robot_msgs/msg/Timing", "float64 t_sec\nint32 mode\n")
    bag = write_typed_bag(tmp_path / "timing.mcap", {"/control": schema},
                          [(i * MS, "/control", {"t_sec": 3 + i / 1000, "mode": 1}) for i in range(3)])
    result = ok("read_series", {"bag": bag, "topic": "/control", "fields": ["t_sec", "mode"]}, ctx)
    assert result["columns"]["t_sec"] == [0, 0.001, 0.002]
    assert result["columns"][result["field_aliases"]["t_sec"]] == [3, 3.001, 3.002]


def test_sparse_field_spans_missing_chunks(tmp_path, ctx, monkeypatch):
    """A field that starts late and ends early is reachable by every tool, with the missing rows intact."""
    monkeypatch.setattr(tools, "CHUNK_SIZE", 5)
    schema = ("robot_msgs/msg/Motor", "float64[] velocity\nbool active\nstring mode\n")
    bag = write_typed_bag(tmp_path / "motor.mcap", {"/joints": schema},
                          [(i * MS, "/joints", {"velocity": [i] if 7 <= i < 10 else [],
                                               "active": True, "mode": "ON"}) for i in range(12)])
    args = {"bag": bag, "topic": "/joints"}
    fields = ["velocity.0", "mode", "active"] * 2
    stats = ok("topic_stats", args, ctx)["fields"]
    assert stats == ok("topic_stats", {**args, "fields": fields}, ctx)["fields"]
    assert stats["velocity.0"]["count"] == 3 and stats["velocity.0"]["nulls"] == 9
    assert stats["mode"]["count"] == stats["active"]["true"] == 12
    raw = ok("read_series", {**args, "fields": fields}, ctx)["columns"]
    assert raw["velocity.0"] == [None] * 7 + [7, 8, 9, None, None]
    assert raw["mode"] == ["ON"] * 12 and raw["active"] == [True] * 12
    envelope = ok("read_series", {**args, "fields": ["velocity.0"], "max_points": 4}, ctx)["columns"]
    assert sum(envelope["count"]) == 12
    assert envelope["velocity.0.min"] == [None, 7] and envelope["velocity.0.max"] == [None, 9]
    for where, expected in [('pl.col("velocity.0").abs() > 0', [3]), ("velocity[0] == null", [7, 2]),
                            ("pl.lit(True)", [12]), ("pl.lit(False)", [])]:
        events = ok("find_events", {**args, "where": where}, ctx)["events"]
        assert [e["messages"] for e in events] == expected


ARM = ("robot_msgs/msg/Arm", "float64[] velocity\nbool[] limit\nfloat64[] scan\nfloat64[3] pose\n")


@pytest.mark.parametrize("name, args", [
    ("topic_stats", {"fields": ["velocity.0", "limit.1"]}),
    ("read_series", {"fields": ["velocity.0", "limit.1"]}),
    ("read_series", {"fields": ["velocity.0", "limit.1"], "max_points": 3}),
    ("find_events", {"where": "velocity[0] > 1 and limit[1] == true"}),
])
def test_a_list_nothing_filled_in_this_window_is_a_known_field(tmp_path, ctx, name, args):
    """Over the seconds before the arm moves, velocity.0 was "No field 'velocity.0' on /arm"."""
    bag = write_typed_bag(tmp_path / "arm.mcap", {"/arm": ARM}, [
        (i * MS, "/arm", {"velocity": [2.0] if i >= 10 else [], "limit": [True, True] if i >= 10 else [],
                          "scan": [0.0] * 200, "pose": [0.0] * 3}) for i in range(20)])
    args = {"bag": bag, "topic": "/arm", **args}
    still = ok(name, {**args, "end": 0.01}, ctx)
    assert still["no_value_in_window"] == ["velocity.0", "limit.1"]
    if name == "topic_stats":
        assert (still["fields"]["velocity.0"]["count"], still["fields"]["velocity.0"]["nulls"]) == (0, 10)
        assert still["fields"]["limit.1"]["true"] == 0
    elif name == "find_events":
        assert still["events"] == []
    elif "max_points" not in args:
        assert still["columns"]["velocity.0"] == still["columns"]["limit.1"] == [None] * 10
    assert "no_value_in_window" not in ok(name, args, ctx)
    # A name no message can have, and a list too long for a table, are still errors there.
    for field, said in [("velocity", "No field"), ("velocity.128", "No field"), ("pose.3", "No field"),
                        ("speed.0", "No field"), ("scan.0", "no table holds it: 200 numbers")]:
        wrong = {"where": f'pl.col("{field}") > 1'} if name == "find_events" else {"fields": [field]}
        e = err(name, {**args, **wrong, "end": 0.01}, ctx)
        assert e["code"] == "not_found" and said in e["message"], e
    whole = {"where": "velocity[3] > 1"} if name == "find_events" else {"fields": ["velocity.3"]}
    assert err(name, {**args, **whole}, ctx)["code"] == "not_found"


class TestExactNumbers:
    FIELDS = ["latitude", "accuracy", "ticks", "sats"]

    def test_samples_are_the_recorded_numbers(self, robot, ctx):
        """Six digits made every latitude 37.7749 and every tick 12345700.0."""
        c = ok("read_series", {"bag": robot, "topic": "/fix", "fields": self.FIELDS, "end": 0.5}, ctx)["columns"]
        assert c["latitude"] == [latitude(i) for i in range(50)]
        assert c["ticks"] == [2**60 + i for i in range(50)] and c["sats"] == [12_345_678 + i for i in range(50)]
        assert c["accuracy"][:3] == [0.1, 1.1, 2.1]  # a float32, as short as it can be said, not 0.10000000149011612

    def test_stats_and_the_envelope_keep_the_extremes(self, robot, ctx):
        s = ok("topic_stats", {"bag": robot, "topic": "/fix"}, ctx)["fields"]
        assert (s["latitude"]["min"], s["latitude"]["max"]) == (latitude(0), latitude(1999))
        assert (s["ticks"]["min"], s["ticks"]["max"]) == (2**60, 2**60 + 1999)
        assert s["latitude"]["mean"] == pytest.approx(latitude(0) + 999.5e-6, rel=1e-14)
        assert s["ticks"]["min"] <= s["ticks"]["mean"] <= s["ticks"]["max"]
        r = ok("read_series", {"bag": robot, "topic": "/fix", "fields": self.FIELDS}, ctx)
        assert r["kind"] == "minmax_envelope"
        c = r["columns"]
        assert c["latitude.min"][0] == latitude(0) and c["latitude.max"][-1] == latitude(1999)
        assert c["ticks.min"][0] == 2**60 and c["ticks.max"][-1] == 2**60 + 1999
        edges = [0]
        for n in c["count"]:
            edges.append(edges[-1] + n)
        assert c["latitude.max"] == [latitude(b - 1) for b in edges[1:]]
        # Exact numbers are long: when the buckets asked for don't fit, there are fewer and the result says so.
        r = ok("read_series", {"bag": robot, "topic": "/fix", "fields": self.FIELDS, "max_points": 1000}, ctx)
        assert r["truncated"] is True and 60 < r["buckets"] < 500 and sum(r["columns"]["count"]) == 2000
        assert r["columns"]["ticks.max"][-1] == 2**60 + 1999

    def test_times_give_back_the_messages_nanoseconds(self, tmp_path, ctx):
        """AGT-09's float seconds since the epoch were up to 64 ns off, so joining on them found no row."""
        at = [i * 9_999_991 + (i % 7) for i in range(400)]
        at = [t for t in at if not 1.5e9 < t < 2.5e9]  # a gap, for the health issue
        bag = write_typed_bag(tmp_path / "t.mcap", {"/x": FLOAT}, [(t, "/x", {"data": float(t > 3e9)}) for t in at])
        c = ok("read_series", {"bag": bag, "topic": "/x", "fields": ["data"]}, ctx)["columns"]
        assert [T0 + round(t * 1e9) for t in c["t_sec"]] == [T0 + t for t in at]
        (gap,) = [i for i in ok("health_check", {"bag": bag}, ctx)["issues"] if i["check"] == "time_gaps"]
        before = max(t for t in at if t < 1.5e9)
        after = min(t for t in at if t > 2.5e9)
        assert (gap["start_ns"], gap["end_ns"]) == (T0 + before, T0 + after)
        assert (round(gap["start_sec"] * 1e9), round(gap["end_sec"] * 1e9)) == (before, after)
        (event,) = ok("find_events", {"bag": bag, "topic": "/x", "where": "data > 0.5"}, ctx)["events"]
        assert event["start_ns"] == T0 + min(t for t in at if t > 3e9) and event["end_ns"] == T0 + at[-1]

    def test_the_synced_preview_is_the_file(self, robot, ctx):
        import polars as pl

        r = ok("sync_topics", {"bag": robot, "topics": ["/fix", "/x"], "end": 1.0}, ctx)
        rows = pl.read_parquet(r["path"]).head(5)
        assert [p["fix__latitude"] for p in r["preview"]] == rows["fix__latitude"].to_list()
        assert r["anchor"] == "/fix"  # AGT-25: it was null, so nothing said what the rows follow


# ---------------------------------------------------------------- AGT-11: bools and strings


class TestBoolAndText:
    def test_an_estop_can_be_found_counted_and_read(self, robot, ctx):
        """A std_msgs/Bool gave fields {} and "topic_stats lists numeric fields": a dead end."""
        s = ok("topic_stats", {"bag": robot, "topic": "/estop"}, ctx)["fields"]["data"]
        assert (s["true"], s["false"], s["changes"]) == (20, 180, 2)
        (e,) = ok("find_events", {"bag": robot, "topic": "/estop", "where": "data == true"}, ctx)["events"]
        assert (e["start_sec"], e["end_sec"], e["messages"]) == (5.000000001, 6.900000001, 20)
        c = ok("read_series", {"bag": robot, "topic": "/estop", "fields": ["data"], "max_points": 50}, ctx)
        assert c["kind"] == "changes" and [(x["t_sec"], x["value"]) for x in c["changes"]] == [
            (1e-9, False), (5.000000001, True), (7.000000001, False)]
        c = ok("read_series", {"bag": robot, "topic": "/estop", "fields": ["data"], "start": 4.9, "end": 5.2}, ctx)
        assert c["kind"] == "samples" and c["columns"]["data"] == [False, True, True]

    def test_a_mode_is_counted_and_searched_as_text(self, robot, ctx):
        s = ok("topic_stats", {"bag": robot, "topic": "/mode"}, ctx)["fields"]["data"]
        assert s["distinct"] == 2 and s["changes"] == 1
        assert s["top"][0] == {"value": "AUTO", "count": 120}
        for where in ('data == "MANUAL"', "data != 'AUTO'", 'pl.col("data") == "MANUAL"', 'data in ["MANUAL", "OFF"]',
                      'not (data == "AUTO")'):
            (e,) = ok("find_events", {"bag": robot, "topic": "/mode", "where": where}, ctx)["events"]
            assert e["messages"] == 80, where

    def test_the_count_of_distinct_values_is_capped(self, tmp_path, ctx, monkeypatch):
        monkeypatch.setattr(tools, "DISTINCT_CAP", 50)
        bag = write_typed_bag(tmp_path / "s.mcap", {"/s": TEXT}, [(i * MS, "/s", {"data": f"v{i}"}) for i in range(300)])
        s = ok("topic_stats", {"bag": bag, "topic": "/s"}, ctx)["fields"]["data"]
        assert s["count"] == 300 and s["distinct"] == 50 and "More than 50" in s["distinct_note"]

    @pytest.mark.parametrize("name,args", [
        ("topic_stats", {"fields": ["speed"]}), ("read_series", {"fields": ["speed"]}),
        ("find_events", {"where": "speed > 1"})])
    def test_a_wrong_field_names_the_right_ones_with_their_types(self, robot, ctx, name, args):
        e = err(name, {"bag": robot, "topic": "/estop", **args}, ctx)
        assert e["fields"] == [{"field": "data", "type": "bool"}], e
        assert "speed" in e["message"]

    def test_a_topic_with_no_plain_field_says_what_it_has(self, tmp_path, ctx):
        tf = ("robot_msgs/msg/Motors", "robot_msgs/Motor[] motors\n" + "=" * 80 +
              "\nMSG: robot_msgs/Motor\nfloat64 q\nfloat64 dq\n")
        bag = write_typed_bag(tmp_path / "m.mcap", {"/motors": tf},
                              [(i * 10 * MS, "/motors", {"motors": [{"q": 1.0, "dq": 2.0}] * 3}) for i in range(20)])
        r = ok("topic_stats", {"bag": bag, "topic": "/motors"}, ctx)
        assert r["fields"] == {} and "motors" in json.dumps(r["fields_left_out"])


# ---------------------------------------------------------------- RAINY-06, RAINY-20: NaN, inf, bad messages


class TestNaNAndBadMessages:
    @pytest.mark.parametrize("where", [
        "data > 0.0", "data >= 0.0", 'pl.col("data") > 0.0', "data != 5", "not data < 0", "0 < data",
        'pl.col("data").gt(0.0)', 'pl.col("data").gt(other=0.0)', 'pl.lit(0.0).lt(other=pl.col("data"))', 'pl.col("data").is_between(0, 2)', 'pl.col("data").abs() > 0.0'])
    def test_nan_matches_no_comparison(self, robot, ctx, where):
        """Polars orders NaN above every number, so an all-NaN topic was one event over the whole bag."""
        r = ok("find_events", {"bag": robot, "topic": "/x", "where": where, "limit": 200}, ctx)
        assert r["events_total"] == 400 and {e["messages"] for e in r["events"]} == {4}
        assert r["nan_messages_skipped"] == 400 and "is_nan" in r["nan_note"]

    def test_nan_can_be_looked_for(self, robot, ctx):
        r = ok("find_events", {"bag": robot, "topic": "/x", "where": 'pl.col("data").is_nan()', "limit": 200}, ctx)
        assert r["events_total"] == 400 and {e["messages"] for e in r["events"]} == {1}
        r = ok("find_events", {"bag": robot, "topic": "/fix", "where": "latitude > 0"}, ctx)
        assert "nan_messages_skipped" not in r

    def test_a_message_in_an_event_isnt_counted_as_skipped(self, robot, ctx):
        """is_nan() | (x > 0.9) reported messages as skipped beside the event that held them."""
        x = 'pl.col("data")'
        r = ok("find_events", {"bag": robot, "topic": "/x", "where": f"{x}.is_nan() | ({x} > 0.9)", "start": 18}, ctx)
        assert [e["messages"] for e in r["events"]] == [200] and "nan_messages_skipped" not in r
        r = ok("find_events", {"bag": robot, "topic": "/x", "where": f"({x} > 0.9) | ({x}.is_nan() & ({x} > 2))"}, ctx)
        assert r["nan_messages_skipped"] == 400

    def test_infinities_are_counted_and_dont_hide_the_range(self, tmp_path, ctx):
        values = [math.inf, -math.inf, 1.5, 2.5, math.nan]
        bag = write_typed_bag(tmp_path / "i.mcap", {"/x": FLOAT},
                              [(i * 10 * MS, "/x", {"data": values[i % 5]}) for i in range(100)])
        s = ok("topic_stats", {"bag": bag, "topic": "/x"}, ctx)["fields"]["data"]
        assert (s["count"], s["min"], s["max"], s["mean"], s["inf"], s["nulls"]) == (40, 1.5, 2.5, 2.0, 40, 20)
        r = ok("read_series", {"bag": bag, "topic": "/x", "fields": ["data"], "end": 0.05}, ctx)
        assert r["columns"]["data"] == [None, None, 1.5, 2.5, None] and r["not_finite"] == {"data": {"nan": 1, "inf": 2}}

    def test_messages_that_dont_decode_are_counted_in_the_result(self, tmp_path, ctx):
        """The only word was on stderr, which no agent reads."""
        from mcap.writer import Writer

        bag = tmp_path / "short.mcap"
        good = b"\x00\x01\x00\x00" + (1).to_bytes(8, "little")
        with open(bag, "wb") as f:
            w = Writer(f)
            w.start(profile="ros2")
            sid = w.register_schema(name="robot_msgs/msg/N", encoding="ros2msg", data=b"int64 n\n")
            for topic in ("/n", "/m"):
                cid = w.register_channel(topic=topic, message_encoding="cdr", schema_id=sid)
                for i in range(100):
                    w.add_message(cid, log_time=T0 + i * 10 * MS, publish_time=T0,
                                  data=good[:7] if i % 10 == 0 and topic == "/n" else good)
            w.finish()
        for name, args in [("topic_stats", {"topic": "/n"}), ("read_series", {"topic": "/n", "fields": ["n"]}),
                           ("find_events", {"topic": "/n", "where": "n == 1"}),
                           ("sync_topics", {"topics": ["/n", "/m"]}), ("export", {"topics": ["/n"]})]:
            r = ok(name, {"bag": bag, **args}, ctx)
            assert r["decode_failures"]["robot_msgs/msg/N"]["messages"] == 10, name
            assert "buffer" in r["decode_failures"]["robot_msgs/msg/N"]["first_error"], name
        # A format that reads a topic twice, or a look at what no table holds, doesn't count one twice.
        for fmt in [f for f in EXPORT_FORMATS if dependency_error(f) is None]:
            r = ok("export", {"bag": bag, "topics": ["/n"], "format": fmt}, ctx)
            assert r["decode_failures"]["robot_msgs/msg/N"]["messages"] == 10, fmt
        assert "decode_failures" not in ok("topic_stats", {"bag": bag, "topic": "/m"}, ctx)

    def test_an_empty_bag_has_no_times(self, tmp_path, ctx):
        """AGT-20: start_utc was 1970-01-01."""
        bag = write_typed_bag(tmp_path / "empty.mcap", {"/x": FLOAT}, [])
        s = ok("bag_summary", {"bag": bag}, ctx)
        assert s["start_utc"] is s["end_utc"] is s["start_ns"] is None and s["message_count"] == 0
        r = ok("run_qc", {"path": bag}, ctx)
        assert r["passed"] is False and r["reasons"]

    def test_a_bag_of_one_instant_has_no_rates(self, tmp_path, ctx):
        """Would catch: a division by the window's length, which is 0 here."""
        bag = write_typed_bag(tmp_path / "one.mcap", {"/x": FLOAT}, [(0, "/x", {"data": 1.0})])
        r = ok("explain_window", {"bag": bag, "start": 0, "end": 0}, ctx)
        assert [(t["topic"], t["rate_in_window_hz"]) for t in r["active_topics"]] == [("/x", None)]


# ---------------------------------------------------------------- AGT-08: a topic's own rate


def test_a_late_topics_rate_and_gaps_are_its_own(tmp_path, ctx):
    """/late runs at 10 Hz from 15 s on with a 0.6 s hole. count / bag duration said 2.5 Hz,
    and the hole was too short for that rate's gap limit."""
    late = [i * 100 * MS for i in range(150, 200) if not 170 < i <= 175]
    bag = write_typed_bag(tmp_path / "late.mcap", {"/base": FLOAT, "/late": FLOAT},
                          [(i * 10 * MS, "/base", {"data": 0.0}) for i in range(2000)]
                          + [(t, "/late", {"data": 0.0}) for t in late])
    s = ok("topic_stats", {"bag": bag, "topic": "/late"}, ctx)
    assert s["rate_hz"] == pytest.approx(44 / 4.9, rel=1e-9)
    assert (s["first_sec"], s["last_sec"]) == (15.0, 19.9)
    assert s["gaps"]["count"] == 1 and s["gaps"]["largest"][0]["duration_sec"] == pytest.approx(0.6)


# ---------------------------------------------------------------- AGT-13, AGT-21: every cut list says so


_NAME = re.compile(r"(?<![\w.])([a-z][a-z_]*)=(?!=)")
_CALL = re.compile(r"\b([a-z_]+)\(([^()]*)\)")
ALL_ARGUMENTS = {p for s in tools.REGISTRY.values() for p in inspect.signature(s.fn).parameters}


def check_hint(hint: str, tool: str | None) -> None:
    """Every ``name=`` in ``hint`` is an argument of ``tool``, and in ``other(name=...)`` of that other tool."""
    text = re.sub(r"`[^`]*`", "", hint)  # terminal commands
    for name, inner in _CALL.findall(text):
        if name in tools.REGISTRY:
            wrong = set(_NAME.findall(inner)) - set(inspect.signature(tools.REGISTRY[name].fn).parameters)
            assert not wrong, f"{name} has no {wrong}: {hint}"
    own = set(_NAME.findall(_CALL.sub("", text)))
    wrong = own - (set(inspect.signature(tools.REGISTRY[tool].fn).parameters) if tool else ALL_ARGUMENTS)
    assert not wrong, f"{tool} has no {wrong}: {hint}"


def _text(node: ast.AST) -> list[str]:
    """The literal text in an expression, f-string pieces joined."""
    out = []
    for n in ast.walk(node):
        if isinstance(n, ast.JoinedStr):
            out.append("".join(v.value if isinstance(v, ast.Constant) else "1" for v in n.values))
        elif isinstance(n, ast.Constant) and isinstance(n.value, str):
            out.append(n.value)
    return out


def test_every_hint_in_the_source_names_arguments_that_exist():
    """bag_summary said "narrow the time window or the field list" and took only a bag. Walks
    each tool's hints (list cuts, budget trims, errors) against its own signature."""
    from resurrector.agent import server

    checked = 0
    for module in (tools, server):
        tree = ast.parse(Path(module.__file__).read_text())
        for fn in [n for n in tree.body if isinstance(n, ast.FunctionDef)]:
            tool = fn.name if module is tools and fn.name in tools.REGISTRY else None
            hints = [k.value for d in fn.decorator_list if isinstance(d, ast.Call)
                     for k in d.keywords if k.arg == "trim_hint"]
            for call in [n for n in ast.walk(fn) if isinstance(n, ast.Call)]:
                name = getattr(call.func, "attr", getattr(call.func, "id", ""))
                if name == "put_list" and len(call.args) > 4:
                    hints.append(call.args[4])
                hints += [k.value for k in call.keywords if k.arg == "hint"]
            for value in hints:
                for text in _text(value):
                    check_hint(text, tool)
                    checked += 1
    assert checked > 60
    with pytest.raises(AssertionError):
        check_hint("Pass fields=[...] for the rest.", "bag_summary")
    with pytest.raises(AssertionError):
        check_hint("Use topic_stats(depth=1).", None)


def check_lists(r: dict, tool: str, where: str = "") -> set[str]:
    """Every shortened list in ``r`` has its total, flag and hint, and no flag stands without a cut."""
    cut = set()
    for key, total in r.items():
        if key.endswith("_total") and isinstance(r.get(key[:-6]), (list, dict)):
            name = key[:-6]
            shown = len(r[name]) + (r.get("offset") or 0)
            assert (r.get(f"{name}_truncated") is True) == (shown < total), (tool, where, name, shown, total)
            if shown < total:
                cut.add(where + name)
                assert r[f"{name}_hint"], (tool, name)
                if tool in tools.REGISTRY:
                    check_hint(r[f"{name}_hint"], tool)
    for key in r:
        if key.endswith("_truncated"):
            assert f"{key[:-10]}_total" in r or key == "scan_truncated", (tool, key)
    for key, value in r.items():
        if isinstance(value, list) and value and isinstance(value[0], dict):
            for v in value:
                cut |= check_lists(v, tool, f"{where}{key}.")
        elif isinstance(value, dict) and key not in ("budget", "error"):
            cut |= check_lists(value, tool, f"{where}{key}.")
    return cut


@pytest.fixture(scope="module")
def crowded(tmp_path_factory) -> dict[str, Path]:
    """Bags that go past every cap: 250 topics that each stop for a while, a 130-field topic, 60 small bags."""
    root = tmp_path_factory.mktemp("crowded")
    names = [f"/s/{k:03d}" for k in range(250)]
    messages = [(i * 50 * MS + k, t, {"data": float(i)}) for k, t in enumerate(names) for i in range(40)
                if not 10 <= i < 25 + k % 5]
    messages += [(i * 10 * MS + 999, "/clock", {"data": float(i % 2)}) for i in range(200)]
    many = write_typed_bag(root / "many.mcap", {**{t: FLOAT for t in names}, "/clock": FLOAT}, messages)
    wide = ("robot_msgs/msg/Wide", "".join(f"float64 joint_position_{k:03d}\n" for k in range(130)))
    fields = {f"joint_position_{k:03d}": 0.123456789 * k for k in range(130)}
    wide_bag = write_typed_bag(root / "wide.mcap", {"/wide": wide}, [(i * 10 * MS, "/wide", fields) for i in range(50)])
    fleet = root / "fleet"
    fleet.mkdir()
    for k in range(60):
        n = 0 if k == 40 else 20
        write_typed_bag(fleet / f"run_{k:02d}.mcap", {"/x": FLOAT, **({"/y": FLOAT} if k % 2 else {})},
                        [(i * 10 * MS, "/x", {"data": 1.0}) for i in range(n)])
    other = write_typed_bag(root / "other.mcap", {"/clock": FLOAT}, [(i * 10 * MS, "/clock", {"data": 1.0}) for i in range(9)])
    return {"many": many, "wide": wide_bag, "fleet": fleet, "other": other}


CROWDED = [
    ("find_bags", {"path": "fleet"}, {"bags"}),
    ("bag_summary", {"bag": "many"}, {"topics"}),
    ("health_check", {"bag": "many"}, {"topic_scores", "issues"}),
    ("topic_stats", {"bag": "wide", "topic": "/wide"}, {"fields"}),
    ("find_events", {"bag": "many", "topic": "/clock", "where": "data == 1", "limit": 5}, {"events"}),
    ("explain_window", {"bag": "many", "start": 0.7, "end": 1.0}, {"silent_topics", "health_issues"}),
    ("explain_window", {"bag": "many", "start": 0.0, "end": 0.5}, {"active_topics"}),
    ("compare_bags", {"a": "many", "b": "other"}, {"topics_removed"}),
    ("run_qc", {"path": "fleet"}, {"bags"}),
    ("run_qc", {"path": "many"}, {"bags.issues"}),
]


@pytest.mark.parametrize("name,args,expected", CROWDED, ids=[f"{n}-{i}" for i, (n, _, _) in enumerate(CROWDED)])
def test_every_cut_list_has_its_total_flag_and_a_hint_that_fits_the_tool(crowded, ctx, name, args, expected):
    """compare_bags showed 100 of 600 topics and run_qc 50 of 61 bags with only a total."""
    r = ok(name, {k: crowded.get(v, v) if isinstance(v, str) else v for k, v in args.items()}, ctx)
    cut = check_lists(r, name)
    assert {c for c in expected if c in cut or (name == "topic_stats" and f"other_{c}" in str(sorted(r)))} == expected, (cut, sorted(r))


def pages(name, args, key, ctx):
    """Every entry of ``key``, following the offset its hint gives."""
    rows, offset = [], 0
    for _ in range(40):
        r = ok(name, {**args, "offset": offset}, ctx)
        rows += list(r[key])
        if not r.get(f"{key}_truncated"):
            return rows
        after = int(re.search(r"offset=(\d+)", r[f"{key}_hint"]).group(1))
        assert after > offset
        offset = after
    raise AssertionError("no last page")


def test_following_the_hints_reaches_everything(crowded, ctx):
    names = [f"/s/{k:03d}" for k in range(250)]
    assert sorted(t["topic"] for t in pages("bag_summary", {"bag": crowded["many"]}, "topics", ctx)) == ["/clock", *names]
    assert sorted(pages("compare_bags", {"a": crowded["many"], "b": crowded["other"]}, "topics_removed", ctx)) == names
    bags = pages("run_qc", {"path": crowded["fleet"]}, "bags", ctx)
    assert len({b["bag_path"] for b in bags}) == 60

    clock = {"bag": crowded["many"], "topic": "/clock", "where": "data == 1", "limit": 7}
    found, start = [], 0.0
    while True:
        r = ok("find_events", {**clock, "start": start}, ctx)
        found += [e["start_ns"] for e in r["events"]]
        if not r.get("events_truncated"):
            break
        start = float(re.search(r"start=([\d.]+)", r["events_hint"]).group(1))
    assert found == [T0 + i * 10 * MS + 999 for i in range(1, 200, 2)]

    r = ok("topic_stats", {"bag": crowded["wide"], "topic": "/wide"}, ctx)
    rest = r["other_fields"]
    assert len(r["fields"]) + len(rest) == 130
    more = ok("topic_stats", {"bag": crowded["wide"], "topic": "/wide", "fields": rest}, ctx)
    assert set(more["fields"]) == set(rest)


@pytest.mark.parametrize("name,args", [(n, a) for n, a, _ in CROWDED] + [
    ("sync_topics", {"bag": "many", "topics": "all"}), ("export", {"bag": "many"})],
    ids=lambda v: v if isinstance(v, str) else "")
def test_every_hint_gets_the_rest_at_a_small_budget(crowded, ctx, monkeypatch, name, args):
    """sync_topics said "Output was trimmed to fit the agent budget", which names nothing to do."""
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", "4096")
    args = {k: crowded.get(v, v) if isinstance(v, str) else v for k, v in args.items()}
    if args.get("topics") == "all":
        args["topics"] = [f"/s/{k:03d}" for k in range(250)]
    r = ok(name, args, ctx)
    assert check_lists(r, name)
    assert budget.TRIM_HINT not in json.dumps({k: v for k, v in r.items() if k != "budget"})


def test_a_sync_of_many_topics_keeps_every_list_whole_in_a_file(crowded, ctx, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", "4096")
    names = [f"/s/{k:03d}" for k in range(250)]
    r = ok("sync_topics", {"bag": crowded["many"], "topics": names, "tolerance_ms": 1}, ctx)
    assert len(r["match_rate"]) < 250 and "result.json" in r["match_rate_hint"]
    whole = json.loads((Path(r["path"]).parent / "result.json").read_text())
    assert whole["topics"] == names and len(whole["match_rate"]) == 250
    assert dict(list(whole["match_rate"].items())[:len(r["match_rate"])]) == r["match_rate"]
    assert (Path(r["path"]).parent / whole["path"]).samefile(r["path"])


# ---------------------------------------------------------------- AGT-01: what the core logs reaches the agent


class TestNotes:
    IDS = ("robot_msgs/msg/Ids", "uint64 id\nuint64 stamp\n")

    def bag(self, path, topics):
        return write_typed_bag(path, {"/base": FLOAT, **{t: self.IDS for t in topics}},
                               [(i * 10 * MS, "/base", {"data": 1.0}) for i in range(20)]
                               + [(i * 20 * MS + 1, t, {"id": 2**60 + i, "stamp": T0 + i}) for i in range(10) for t in topics])

    def test_a_sync_that_rounds_integers_says_so(self, tmp_path, ctx):
        """Would catch: 2**60 + 1 read back as 2**60, with the only word about it on stderr."""
        bag = self.bag(tmp_path / "n.mcap", ["/hw"])
        r = ok("sync_topics", {"bag": bag, "topics": ["/base", "/hw"]}, ctx)
        (note,) = r["notes"]
        assert "/hw has integers beyond +/-2**53 in id, stamp" in note and "export /hw without sync" in note
        assert json.loads((Path(r["path"]).parent / "result.json").read_text())["notes"] == [note]
        assert "notes" not in ok("sync_topics", {"bag": bag, "topics": ["/base", "/hw"], "anchor": "/hw"}, ctx)

    def test_an_export_names_the_topics_it_left_out(self, tmp_path, ctx):
        from tests.fixtures.undecodable_bag import write_undecodable_bag

        bag = write_undecodable_bag(tmp_path / "u.mcap")
        r = ok("export", {"bag": bag, "skip_undecodable": True}, ctx)
        assert any("Left out" in n and "can't be decoded" in n for n in r["notes"]), r

    def test_notes_are_bounded(self, tmp_path, ctx):
        topics = [f"/hw_{k:02d}" for k in range(15)]
        r = ok("sync_topics", {"bag": self.bag(tmp_path / "m.mcap", topics), "topics": ["/base", *topics]}, ctx)
        assert len(r["notes"]) == tools.NOTE_CAP and r["notes_total"] == 15 and "result.json" in r["notes_hint"]
        assert len(json.loads((Path(r["path"]).parent / "result.json").read_text())["notes"]) == 15

    def test_only_the_calls_own_warnings_and_not_twice(self, monkeypatch, robot, ctx):
        """The MCP server runs calls at the same time on one logger."""
        import logging

        log = logging.getLogger("resurrector.core.sync")

        def fake(bag: str) -> dict:
            log.warning("%s was cut", "x" * 900)
            for _ in range(3):
                log.warning("said once")
            log.warning("%s has %s.", "/a", "no messages")  # the result's no_messages says it
            other = threading.Thread(target=log.warning, args=("another call's",))
            other.start()
            other.join()
            return {"no_messages": ["/a"]}

        monkeypatch.setitem(tools.REGISTRY, "bag_summary", tools.ToolSpec("bag_summary", fake, True, False))
        notes = ok("bag_summary", {"bag": robot}, ctx)["notes"]
        assert len(notes) == 2 and notes[1] == "said once"
        assert len(notes[0]) <= 500 and notes[0].endswith("was cut")
        assert not [h for h in logging.getLogger("resurrector").handlers if isinstance(h, tools._CoreWarnings)]


# ---------------------------------------------------------------- hints and messages that fit the call


def test_an_export_of_an_empty_bag_says_it_is_empty(tmp_path, ctx, caplog):
    """It said "No topics selected", though nobody had selected any."""
    from resurrector import BagFrame

    bag = write_typed_bag(tmp_path / "empty.mcap", {}, [])
    e = err("export", {"bag": bag}, ctx)
    assert e["message"].startswith("empty.mcap has no messages") and "find_bags" in e["hint"]
    with pytest.raises(ValueError, match="empty.mcap has no messages, so nothing was exported"):
        BagFrame(bag).export(output=tmp_path / "o", sync=True)
    assert "sync needs two topics" not in caplog.text


def test_a_numpy_export_too_big_points_at_a_format_not_at_itself(robot, ctx, monkeypatch):
    from resurrector.core import export as export_module

    monkeypatch.setattr(export_module, "NUMPY_HARD_CAP", 100)
    e = err("export", {"bag": robot, "topics": ["/fix"], "format": "numpy"}, ctx)
    assert e["code"] == "large_topic" and 'format="parquet"' in e["hint"] and "window" not in e["hint"]


def test_a_frame_in_an_encoding_it_cant_read_points_at_the_raw_messages(tmp_path, ctx):
    """The hint said to list the arguments; none of them changes a camera's encoding."""
    from resurrector import BagFrame

    image = ("sensor_msgs/msg/Image", "std_msgs/Header header\nuint32 height\nuint32 width\nstring encoding\n"
             "uint8 is_bigendian\nuint32 step\nuint8[] data\n" + "=" * 80 + "\nMSG: std_msgs/Header\n"
             "builtin_interfaces/Time stamp\nstring frame_id\n" + "=" * 80 + "\nMSG: builtin_interfaces/Time\n"
             "int32 sec\nuint32 nanosec\n")
    frame = {"header": {"stamp": {"sec": 1, "nanosec": 0}, "frame_id": "c"}, "height": 2, "width": 2,
             "encoding": "nv21", "is_bigendian": 0, "step": 2, "data": bytes(6)}
    bag = write_typed_bag(tmp_path / "c.mcap", {"/cam": image}, [(i * 100 * MS, "/cam", frame) for i in range(5)])
    e = err("get_frame", {"bag": bag, "topic": "/cam", "time_sec": 0.2}, ctx)
    assert "nv21" in e["message"] and "m.raw_data" in e["hint"] and "--describe" not in e["hint"]
    assert all(m.raw_data for m in BagFrame(bag)["/cam"].iter_messages())


# ---------------------------------------------------------------- AGT-10: a read-only sandbox


READ_TOOLS = [("bag_summary", {}), ("health_check", {}), ("topic_stats", {"topic": "/imu/data"}),
              ("read_series", {"topic": "/imu/data", "fields": ["linear_acceleration.x"]}),
              ("find_events", {"topic": "/imu/data", "where": "linear_acceleration.x > 0"}),
              ("explain_window", {"start": 0.5, "end": 1})]


@pytest.mark.parametrize("decoders", [False, True])
def test_read_tools_work_with_no_temp_folder_and_a_read_only_disk(tmp_path, monkeypatch, decoders):
    """`codex exec` runs shell commands that way. Every tool said not_found, "No usable temporary
    directory found", or with a saved decoders.json printed a traceback."""
    generate_bag(tmp_path / "run.mcap", BagConfig(duration_sec=2.0, include_compressed=False))
    home = Path(tools.make_context(tmp_path / "out").home)
    home.mkdir(parents=True, exist_ok=True)
    if decoders:
        (tmp_path / "msgs" / "p" / "msg").mkdir(parents=True)
        (tmp_path / "msgs" / "p" / "msg" / "Thing.msg").write_text("float64 x\n")
        (home / tools.DECODERS_FILE).write_text(json.dumps({"paths": [str(tmp_path / "msgs")]}))

    def denied(*a, **k):
        raise OSError(errno.EROFS, "Read-only file system", str(k.get("dir") or (a[0] if a else "")))

    def no_temp():
        raise FileNotFoundError(errno.ENOENT, "No usable temporary directory found in ['/tmp', ...]")

    monkeypatch.setenv("TMPDIR", str(tmp_path / "nothing"))
    monkeypatch.setattr(tempfile, "gettempdir", no_temp)
    for fn in ("mkstemp", "mkdtemp", "NamedTemporaryFile"):
        monkeypatch.setattr(tempfile, fn, denied)
    monkeypatch.setattr(Path, "mkdir", denied)
    monkeypatch.setattr(Path, "write_text", denied)
    monkeypatch.setattr(Path, "unlink", denied)
    monkeypatch.chdir(tmp_path)
    ctx = tools.make_context(tmp_path / "out")  # where the traceback came from
    for name, args in READ_TOOLS:
        ok(name, {"bag": "run.mcap", **args}, ctx)
    ok("run_qc", {"path": "run.mcap"}, ctx)
    ok("compare_bags", {"a": "run.mcap", "b": "run.mcap"}, ctx)
    ok("find_bags", {"path": "."}, ctx)
    e = err("sync_topics", {"bag": "run.mcap", "topics": ["/imu/data", "/joint_states"]}, ctx)
    assert e["code"] == "tool_failed" and "Can't write to the output folder" in e["message"] and "--out" in e["hint"]
    e = err("bag_summary", {"bag": "/etc/hosts.mcap"}, ctx)
    assert e["code"] == "path_not_allowed"


@pytest.mark.skipif(sys.platform != "darwin", reason="sandbox-exec is macOS's")
def test_the_shell_fallback_runs_in_a_sandbox_that_denies_every_write(tmp_path):
    bag = generate_bag(tmp_path / "run.mcap", BagConfig(duration_sec=1.0, include_compressed=False))
    profile = ('(version 1)(allow default)(deny file-write*)(allow file-write* (literal "/dev/null") '
               '(literal "/dev/dtracehelper"))')
    argv = ["sandbox-exec", "-p", profile, sys.executable, "-B", "-m", "resurrector", "tool", "health_check",
            "--bag", str(bag)]
    r = subprocess.run(argv, capture_output=True, text=True, cwd=tmp_path, timeout=120)
    if "sandbox_apply" in r.stderr:
        pytest.skip("already in a sandbox")
    assert r.returncode == 0 and "score" in json.loads(r.stdout), r.stdout + r.stderr


# ---------------------------------------------------------------- AGT-14, 15, 22: run_qc


def _cut(obj, key=""):
    """The strings in a result that end in "...", by their keys."""
    if isinstance(obj, str) and obj.endswith("..."):
        yield key
    for k, v in obj.items() if isinstance(obj, dict) else enumerate(obj) if isinstance(obj, list) else ():
        yield from _cut(v, f"{key}.{k}" if isinstance(obj, dict) else key)


def test_a_path_is_never_cut(tmp_path):
    """Would catch: compare_bags, find_bags and run_qc giving back a path cut at 200
    characters, which no next call can use, and run_qc's "so nothing was checked" cut off."""
    folder = tmp_path / ("a long folder name for the runs of the second day " * 4).strip() / "fleet"
    (folder / "none").mkdir(parents=True)
    a, b = (str(generate_bag(folder / n, BagConfig(duration_sec=1))) for n in ("a.mcap", "b.mcap"))
    (folder / "c.json").write_text('{"topics": {"/imu/data": {}}}')
    one, imu = {"bag": a}, {"bag": a, "topic": "/imu/data"}
    calls = [("find_bags", {"path": folder}), ("bag_summary", one), ("health_check", one), ("topic_stats", imu),
             ("read_series", {**imu, "fields": ["linear_acceleration.x"]}),
             ("find_events", {**imu, "where": "linear_acceleration.x > 0"}),
             ("explain_window", {**one, "start": 0, "end": 1}), ("export", {**one, "topics": ["/imu/data"]}),
             ("sync_topics", {**one, "topics": ["/imu/data", "/joint_states"]}),
             ("get_frame", {**one, "topic": "/camera/rgb", "time_sec": 0.5}), ("compare_bags", {"a": a, "b": b}),
             ("run_qc", {"path": folder, "contract": folder / "c.json"}), ("run_qc", {"path": folder / "none"})]
    assert {name for name, _ in calls} == set(tools.REGISTRY) - {"load_definitions"}
    ctx = tools.make_context(folder / "out")
    assert {name: cut for name, args in calls if (cut := list(_cut(ok(name, args, ctx))))} == {}


class TestRunQC:
    def fleet(self, tmp_path, gappy=(2,), n=4) -> Path:
        folder = tmp_path / "fleet"
        folder.mkdir()
        for k in range(n):
            write_typed_bag(folder / f"r{k}.mcap", {"/x": FLOAT}, [
                (i * 10 * MS, "/x", {"data": 1.0}) for i in range(300) if not (k in gappy and 100 < i < 260)])
        return folder

    def test_says_pass_or_fail_and_why(self, tmp_path, ctx):
        """It promised pass/fail and had no such key."""
        folder = self.fleet(tmp_path, gappy=())
        r = ok("run_qc", {"path": folder}, ctx)
        assert r["passed"] is True and r["reasons"] == [] and all(b["passed"] for b in r["bags"])
        folder = self.fleet(tmp_path / "b" if (tmp_path / "b").mkdir() is None else tmp_path)
        r = ok("run_qc", {"path": folder}, ctx)
        assert r["passed"] is False and r["summary"]["failed"] == 1
        assert "r2.mcap" in r["reasons"][0] and "1 of 4 bags" in r["reasons"][0]
        assert [Path(b["bag_path"]).name for b in r["bags"]][0] == "r2.mcap" and not r["bags"][0]["passed"]

    def test_contract_failures_count(self, tmp_path, ctx, monkeypatch):
        """A broken contract was in no summary, and bags past the 50 listed were never checked."""
        monkeypatch.setattr(tools, "QC_BAG_CAP", 2)
        folder = self.fleet(tmp_path, gappy=())
        rules = tmp_path / "c.json"
        rules.write_text(json.dumps({"version": 1, "topics": {"/camera": {"type": "sensor_msgs/msg/Image"}}, "tf_frames": []}))
        r = ok("run_qc", {"path": folder, "contract": rules}, ctx)
        assert r["passed"] is False and r["summary"]["contract_failed"] == r["summary"]["failed"] == 4
        assert "break the contract" in r["reasons"][0] and "/camera" in r["reasons"][0]
        assert len(r["bags"]) == 2 and r["bags"][0]["contract_violations"][0]["topic"] == "/camera"

    def test_an_empty_folder_is_no_pass(self, tmp_path, ctx):
        (tmp_path / "none").mkdir()
        r = ok("run_qc", {"path": tmp_path / "none"}, ctx)
        assert r["passed"] is False and r["reasons"] == [f"Nothing was checked: there is no bag under {tmp_path / 'none'}."]

    def test_reports_each_bag_and_stops_when_cancelled(self, tmp_path, ctx):
        """One progress message, then nothing; a cancel after 0.5 s ran 9 s to the end and logged ok."""
        folder = self.fleet(tmp_path)
        seen = []
        ctx.progress = lambda done, total, message: seen.append((done, total, message))
        ok("run_qc", {"path": folder}, ctx)
        bags = [m for _, _, m in seen if m.startswith("bag ")]
        assert bags == [f"bag {i + 1} of 4" for i in range(4)]
        counts = [(d, t) for d, t, _ in seen if d is not None]
        assert counts == sorted(counts) and counts[-1][0] == counts[-1][1]

        ctx.cancel = threading.Event()
        started = []

        def stop_in_the_second(done, total, message):
            started.append(message)
            if message.startswith("bag 2"):
                ctx.cancel.set()

        ctx.progress = stop_in_the_second
        assert err("run_qc", {"path": folder}, ctx)["code"] == "cancelled"
        assert not any(m.startswith("bag 3") for m in started)

    def test_a_cancel_inside_a_bag_is_not_a_bag_it_cant_read(self, tmp_path, ctx, monkeypatch):
        """core.qc turns any failure into a finding; the last bag's cancel must still end the call."""
        folder = self.fleet(tmp_path, n=1)
        ctx.cancel = threading.Event()

        def health(bf, on_progress=None):
            ctx.cancel.set()
            on_progress(1)

        monkeypatch.setattr(tools, "_health", health)
        assert err("run_qc", {"path": folder}, ctx)["code"] == "cancelled"

    @pytest.mark.parametrize("change_time", [123, None])
    def test_refuses_what_the_hosts_timeout_would_cut_off(self, tmp_path, ctx, monkeypatch, change_time):
        folder = self.fleet(tmp_path)
        ctx.tool_timeout_sec = 60
        monkeypatch.setattr("resurrector.ingest.scanner.recording_ctime_ns", lambda path: change_time)
        monkeypatch.setattr(tools, "SCAN_MSGS_PER_SEC", 1)
        assert err("run_qc", {"path": folder}, ctx)["code"] == "timeout_risk"
        ctx.tool_timeout_sec = None
        ok("run_qc", {"path": folder}, ctx)
        ctx.tool_timeout_sec = 60
        if change_time is None:
            assert err("run_qc", {"path": folder}, ctx)["code"] == "timeout_risk"
        else:
            ok("run_qc", {"path": folder}, ctx)  # every bag's health is cached now

    def test_contract_errors_point_the_right_way(self, tmp_path, ctx, monkeypatch):
        """A missing contract said "find_bags lists the bags"; without pyyaml, a bare `pip install`."""
        folder = self.fleet(tmp_path, n=1)
        e = err("run_qc", {"path": folder, "contract": tmp_path / "no.json"}, ctx)
        assert e["code"] == "not_found" and "contract init" in e["hint"] and "find_bags" not in e["hint"]
        (tmp_path / "c.yaml").write_text("version: 1\ntopics: {}\n")
        monkeypatch.setitem(sys.modules, "yaml", None)
        e = err("run_qc", {"path": folder, "contract": tmp_path / "c.yaml"}, ctx)
        assert e["code"] == "missing_extra" and e["install_command"] in e["hint"]
        assert e["install_command"] != "pip install pyyaml"


# ---------------------------------------------------------------- AGT-19: find_bags filters


class TestFindBagsFilters:
    @pytest.mark.parametrize("query,why", [
        ("bogus:5", "bogus"), ("health:abc", "score"), ("after:yesterday", "yesterday"), ("tag:", "tag")])
    def test_a_filter_it_cant_read_is_an_error_not_an_empty_list(self, tmp_path, ctx, query, why):
        e = err("find_bags", {"path": tmp_path, "query": query}, ctx)
        assert e["code"] == "invalid_arguments" and why in e["message"] and "health:>80" in e["hint"]

    def test_a_tag_with_a_space_in_quotes(self, tmp_path, ctx):
        """Would catch: a tag that `tag --add "note:night run"` made and no search could find."""
        from resurrector.ingest.indexer import BagIndex
        from resurrector.ingest.parser import parse_bag
        from resurrector.ingest.scanner import scan_path

        folder = tmp_path / "my bags"
        folder.mkdir()
        for name in ("a", "b"):
            write_typed_bag(folder / f"{name}.mcap", {"/x": FLOAT}, [(i * MS, "/x", {"data": 1.0}) for i in range(5)])
        index = BagIndex(tmp_path / "index.db")
        for f in scan_path(folder):
            bag_id = index.upsert_bag(f, parse_bag(f.path).get_metadata())
            index.add_tag(bag_id, "note", "night run" if f.path.name == "a.mcap" else "night")
        try:
            for query, names in {'tag:"note:night run"': ["a"], '"tag:note:night run" topic:/x': ["a"], "tag:note:night": ["b"],
                                 'tag:note:"night run"': ["a"], '"my bags"': ["a", "b"], '"my bag" a.mcap': ["a"], 'a"b': []}.items():
                assert sorted(Path(b["path"]).stem for b in index.search(query)) == names, query
        finally:
            index.close()
        for query, names in {'tag:"note:night run"': ["a"], '"my bags/b"': ["b"]}.items():
            r = ok("find_bags", {"path": folder, "query": query}, ctx)
            assert [Path(b["path"]).stem for b in r["bags"]] == names, query

    def test_counts_the_bags_the_index_doesnt_know(self, tmp_path, ctx):
        """health:>10 left out every bag that was never scanned, without a word."""
        from resurrector.ingest.indexer import BagIndex
        from resurrector.ingest.parser import parse_bag
        from resurrector.ingest.scanner import scan_path

        folder = tmp_path / "bags"
        folder.mkdir()
        for name in ("a", "b"):
            write_typed_bag(folder / f"{name}.mcap", {"/x": FLOAT}, [(i * MS, "/x", {"data": 1.0}) for i in range(20)])
        index = BagIndex(tmp_path / "index.db")
        for f in scan_path(folder):
            if f.path.name == "a.mcap":
                index.upsert_bag(f, parse_bag(f.path).get_metadata())
        index.close()
        r = ok("find_bags", {"path": folder, "query": "after:2020-01-01"}, ctx)
        assert [Path(b["path"]).name for b in r["bags"]] == ["a.mcap"]
        assert r["not_in_index"] == 1 and "scan" in r["not_in_index_hint"] and "unreadable" not in r

    def test_names_a_bag_no_scan_can_add(self, tmp_path, ctx):
        """It said to scan the folder, and said so again after the scan."""
        from resurrector.ingest.indexer import BagIndex

        folder = tmp_path / "bags"
        folder.mkdir()
        bag = write_typed_bag(folder / "a.mcap", {"/x": FLOAT}, [(i * MS, "/x", {"data": 1.0}) for i in range(2000)])
        (folder / "cut.mcap").write_bytes(bag.read_bytes()[:3000])
        BagIndex(tmp_path / "index.db").close()
        r = ok("find_bags", {"path": folder, "query": "health:>80"}, ctx)
        assert r["not_in_index"] == 1
        (cut,) = r["unreadable"]
        assert Path(cut["path"]).name == "cut.mcap" and "cut off" in cut["error"] and "scan" in r["unreadable_note"]

    def test_says_which_bags_a_filter_cant_answer_for(self, tmp_path, ctx):
        """A .bag was left out of topic:, a bag damaged in part out of health:<50, and RUN.MCAP out of
        everything, each without a word. A bag compressed as a whole wasn't listed at all."""
        from mcap.reader import make_reader
        from typer.testing import CliRunner

        from resurrector.cli.main import app

        folder = tmp_path / "bags"
        folder.mkdir()
        for name in ("a.mcap", "RUN.MCAP", "damaged.mcap"):
            write_typed_bag(folder / name, {"/x": FLOAT}, [(i * MS, "/x", {"data": 1.0}) for i in range(60_000)])
        damaged = bytearray((folder / "damaged.mcap").read_bytes())
        with open(folder / "damaged.mcap", "rb") as f:
            chunk = make_reader(f).get_summary().chunk_indexes[0]
        middle = chunk.chunk_start_offset + chunk.chunk_length // 2
        damaged[middle:middle + 200] = bytes(200)
        (folder / "damaged.mcap").write_bytes(damaged)
        assert CliRunner().invoke(app, ["scan", str(folder)]).exit_code == 0
        (folder / "old.bag").write_bytes(b"#ROSBAG V2.0\n" + bytes(99))
        (folder / "flat.db3").write_bytes(b"SQLite format 3\0" + bytes(99))
        (folder / "small.mcap.zstd").write_bytes(b"(\xb5/\xfd")

        def find(query=""):
            r = ok("find_bags", {"path": folder, "query": query}, ctx)
            return r, {Path(b["path"]).name: b for b in r["bags"]}

        r, bags = find()
        assert set(bags) == {"a.mcap", "RUN.MCAP", "damaged.mcap", "old.bag", "flat.db3", "small.mcap.zstd"}
        assert bags["RUN.MCAP"]["format"] == "mcap" and bags["RUN.MCAP"]["message_count"] == 60_000
        assert "zstd -d" in bags["small.mcap.zstd"]["error"]
        r, bags = find("topic:/x")
        assert {"a.mcap", "RUN.MCAP"} < set(bags) and "old.bag" not in bags
        assert r["not_converted"] == 2 and "topic:" in r["not_converted_hint"]
        r, bags = find("health:<50 after:2020-01-01")
        assert "a.mcap" not in bags and [Path(p).name for p in r["no_score"]] == ["damaged.mcap"]
        assert "health_check" in r["no_score_note"]
        assert "no_score" not in find("after:2020-01-01")[0] and not find("health:<50 before:2020-01-01")[0].get("no_score")

    @pytest.mark.parametrize("index, says, not_says", [
        (None, "there is none yet", "damaged"),
        (b"DUCK" * 5000, "it's damaged. Build it again", "fills it"),
        (b"text", "it isn't a resurrector index. Pass another path with RESURRECTOR_DB_PATH", "fills it")])
    def test_says_what_is_wrong_with_the_index(self, tmp_path, ctx, index, says, not_says):
        """A damaged one was "missing or held by another process", and `scan`, which it said to run, refuses it."""
        write_typed_bag(tmp_path / "a.mcap", {"/x": FLOAT}, [(0, "/x", {"data": 1.0})])
        if index:
            (tmp_path / "index.db").write_bytes(index)
        r = ok("find_bags", {"path": tmp_path, "query": "health:>80"}, ctx)
        assert r["filters_skipped"] == ["health:>80"] and r["bags_total"] == 1
        assert says in r["filters_note"] and not_says not in r["filters_note"] and "--db" not in r["filters_note"]


# ---------------------------------------------------------------- GAP-19: one rule for a window's end


def test_every_reader_counts_the_same_messages_in_a_window(tmp_path, ctx):
    """On a 200 Hz bag, 11 to 14 s held 601 messages in the report and explain_window and 600 in
    time_slice and trim: the one at exactly 14 s."""
    import polars as pl

    from resurrector import BagFrame
    from resurrector.core.report import build_incident_report
    from resurrector.core.trim import trim_to_format

    bag = write_typed_bag(tmp_path / "w.mcap", {"/x": FLOAT, "/y": FLOAT}, [
        (i * 5 * MS, t, {"data": float(i)}) for i in range(801) for t in ("/x", "/y")])
    for start, end, n in [(1.0, 2.0, 200), (0.0, 4.0, 801), (2.0, 2.005, 1), (3.0, 99.0, 201), (4.0, 4.0, 1)]:
        w = {"bag": bag, "start": start, "end": end}
        one = {**w, "topic": "/x"}
        got = {
            "topic_stats": ok("topic_stats", one, ctx)["count"],
            "read_series": ok("read_series", {**one, "fields": ["data"], "max_points": 2000}, ctx)["messages_in_window"],
            "find_events": sum(e["messages"] for e in ok("find_events", {**one, "where": "data >= 0"}, ctx)["events"]),
        }
        r = ok("sync_topics", {**w, "topics": ["/x", "/y"], "anchor": "/x"}, ctx)
        got["sync_topics"] = r["rows"]
        assert pl.read_parquet(r["path"]).height == r["rows"]
        if start < 4.0:
            got["explain_window"] = ok("explain_window", w, ctx)["messages_in_window"] / 2
            got["report"] = build_incident_report(bag, start, end, include_thumbnail=False)["totals"]["messages_in_window"] / 2
            got["time_slice"] = BagFrame(bag).time_slice(start, end)["/x"].message_count
            trim_to_format(bag, tmp_path / f"{start}.mcap", start, end, ["/x"], "mcap")
            got["trim"] = BagFrame(tmp_path / f"{start}.mcap")["/x"].message_count
        assert set(got.values()) == {n}, (start, end, got)


def test_a_window_with_nothing_between_start_and_end_is_refused(robot, ctx):
    """Its messages would be none: end isn't in the window. Zero messages would read as a silent topic."""
    for name, args in [("topic_stats", {}), ("read_series", {"fields": ["data"]}), ("find_events", {"where": "data > 0"})]:
        e = err(name, {"bag": robot, "topic": "/x", "start": 3.0, "end": 3.0, **args}, ctx)
        assert e["code"] == "invalid_arguments" and "is empty" in e["message"], name


# ---------------------------------------------------------------- DOC-17: every error has a hint


def test_every_tool_error_has_a_hint():
    """ARCHITECTURE says every failure has one; the first mistake people make had none."""
    from resurrector.agent import server

    assert inspect.signature(tools.ToolError).parameters["hint"].default is inspect.Parameter.empty
    calls = 0
    for module in (tools, server):
        for n in ast.walk(ast.parse(Path(module.__file__).read_text())):
            if isinstance(n, ast.Call) and getattr(n.func, "attr", getattr(n.func, "id", "")) == "ToolError":
                hint = n.args[2] if len(n.args) > 2 else next((k.value for k in n.keywords if k.arg == "hint"), None)
                assert hint is not None, f"{module.__name__}:{n.lineno}"
                assert not (isinstance(hint, ast.Constant) and not hint.value), f"{module.__name__}:{n.lineno}"
                calls += 1
    assert calls > 50


@pytest.mark.parametrize("name,args", [
    ("bag_summary", {}), ("bag_summary", {"bag": "no.mcap"}), ("bag_summary", {"bag": "/etc/x.mcap"}),
    ("topic_stats", {"topic": "/nope"}), ("topic_stats", {"topic": "/x", "start": 5, "end": 1}),
    ("read_series", {"topic": "/x", "fields": []}), ("find_events", {"topic": "/x", "where": "data >"}),
    ("find_events", {"topic": "/x", "where": "data.shift(1) > 0"}), ("sync_topics", {"topics": ["/x"]}),
    ("sync_topics", {"topics": ["/x", "/fix"], "tolerance_ms": -5}), ("sync_topics", {"topics": ["/x", "/fix"], "method": "m"}),
    ("sync_topics", {"topics": ["/x", "/fix"], "anchor": "/mode"}), ("export", {"format": "foo"}),
    ("export", {"topics": ["/nope"]}), ("get_frame", {"topic": "/x", "time_sec": 1}),
    ("explain_window", {"start": 90, "end": 99}), ("compare_bags", {"a": "no.mcap", "b": "no.mcap"}),
    ("run_qc", {"path": "nowhere"}), ("load_definitions", {"path": "nowhere"}), ("find_bags", {"path": "nowhere"})])
def test_errors_as_agents_meet_them_have_a_hint(robot, ctx, name, args):
    takes_a_bag = "bag" in inspect.signature(tools.REGISTRY[name].fn).parameters
    err(name, {**({"bag": robot} if takes_a_bag and args else {}), **args}, ctx)


@pytest.mark.parametrize("words,says", [
    (["bag_summary", "run.mcap"], "tool bag_summary --bag run.mcap`"),
    (["topic_stats", "run.mcap", "--topic", "/x"], "tool topic_stats --bag run.mcap --topic /x`"),
    (["sync_topics", "--bag", "run.mcap", "--topics", "/a", "/b"], "--topics /a --topics /b`"),
    (["bag_summary", "--bag", "run.mcap", "extra"], "--describe`"),
    (["nope", "x"], "tool --list`"),
    (["bag_summary", "--args", "{bag: 1}"], '--args \'{"bag": "run.mcap"}\''),
])
def test_a_mistyped_shell_call_gets_the_right_one_back(words, says):
    """`resurrector tool bag_summary run.mcap`, as every other command takes its bag."""
    from typer.testing import CliRunner

    from resurrector.cli.main import app

    r = CliRunner().invoke(app, ["tool", *words])
    e = json.loads(r.stdout)["error"]
    assert r.exit_code == 1 and e["code"] == "invalid_arguments" and says in e["hint"], e


@pytest.mark.parametrize("raw,used,says", [
    ("", 24576, ""), ("4096", 4096, ""), ("2048", 2048, ""),
    ("2047", 2048, "RESURRECTOR_AGENT_MAX_BYTES=2047 is under the least a result needs; using 2048"),
    ("-5", 2048, "RESURRECTOR_AGENT_MAX_BYTES=-5 is under"),
    ("24KB", 24576, "RESURRECTOR_AGENT_MAX_BYTES='24KB' isn't a whole number of bytes; using 24576"),
])
def test_an_output_size_that_cant_be_used_says_what_is(monkeypatch, caplog, raw, used, says):
    """1000 gave the 24 KB default, without a word."""
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", raw)
    tools.make_context()
    assert budget.max_bytes() == used
    assert [r.getMessage()[:len(says)] for r in caplog.records if "MAX_BYTES" in r.getMessage()] == ([says] if says else [])


@pytest.mark.parametrize("raw,used", [("900", 900.0), ("1", 1.0), ("0", None), ("-3", None), ("nan", None), ("5m", None)])
def test_a_tool_timeout_is_a_number_of_seconds_from_one(monkeypatch, caplog, raw, used):
    monkeypatch.setenv("RESURRECTOR_TOOL_TIMEOUT", raw)
    assert tools.make_context(surface="mcp").tool_timeout_sec == used
    assert ("isn't a number of seconds from 1; ignoring it" in caplog.text) == (used is None)


def test_filtered_window_reports_the_same_grouped_issues_as_health(tmp_path, ctx):
    bag = write_typed_bag(tmp_path / "drive.mcap", {"/speed": FLOAT, "/bumper": BOOL, "/relay": BOOL},
                          [(i * MS, "/speed", {"data": 0.0}) for i in range(50)]
                          + [(MS, "/bumper", {"data": True}), (MS, "/relay", {"data": False})])
    for topics in [["/speed"], ["/bumper"], None, ["/relay"], ["/speed"]]:
        args = {"bag": bag, "topics": topics}
        issues = ok("health_check", args, ctx)["issues"]
        assert ok("explain_window", {**args, "start": 0, "end": 0.1}, ctx)["health_issues"] == issues
        if topics == ["/speed"]:
            assert issues == []


def test_event_pages_keep_separate_intervals_with_one_stamp(tmp_path, ctx, monkeypatch):
    """A batch of contact states can share one recorder timestamp. The next nanosecond skips some."""
    monkeypatch.setattr(tools, "CHUNK_SIZE", 13)
    bag = write_typed_bag(tmp_path / "contacts.mcap", {"/bumper": BOOL},
                          [(i // 40 * MS, "/bumper", {"data": i % 2 == 0}) for i in range(81)])
    args = {"bag": bag, "topic": "/bumper", "where": "data", "limit": 4, "start": 0.001}
    events = pages("find_events", args, "events", ctx)
    assert [e["start_ns"] - T0 for e in events] == [MS] * 20 + [2 * MS]
    assert err("find_events", {**args, "offset": -1}, ctx)["code"] == "invalid_arguments"


def test_camera_burst_keeps_both_frames(tmp_path, ctx):
    from tests.fixtures.ros2_definitions import DEFINITIONS

    name = "sensor_msgs/msg/Image"
    frame = {"header": {"stamp": {"sec": 1, "nanosec": 0}, "frame_id": "c"}, "height": 4, "width": 4,
             "encoding": "mono8", "is_bigendian": 0, "step": 4}
    bag = write_typed_bag(tmp_path / "burst.mcap", {"/cam": (name, DEFINITIONS[name])},
                          [(i * 200_000, "/cam", {**frame, "data": bytes([i * 255]) * 16}) for i in range(2)])
    args = {"bag": bag, "topic": "/cam", "window_sec": 0}
    first = ok("get_frame", {**args, "time_sec": 0}, ctx)
    original = Path(first["path"]).read_bytes()
    second = ok("get_frame", {**args, "time_sec": 0.0002}, ctx)
    assert second["frame_ns"] - first["frame_ns"] == 200_000
    assert Path(first["path"]).read_bytes() == original != Path(second["path"]).read_bytes()
    assert first["path"] == ok("get_frame", {**args, "time_sec": 0}, ctx)["path"]


@pytest.fixture
def many_unknown(tmp_path):
    from mcap.writer import Writer

    bag = tmp_path / "unknown.mcap"
    names = [f"/rover/{i:02d}/" + "e" * 188 for i in range(30)]
    with bag.open("wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        schema = w.register_schema("motor_msgs/msg/Unknown", "ros2idl", b"")
        for topic in names:
            channel = w.register_channel(topic, "cdr", schema)
            w.add_message(channel, log_time=T0, publish_time=T0, data=b"")
        w.finish()
    return bag, names


@pytest.mark.parametrize("name", ["bag_summary", "run_qc", "health_check", "explain_window", "export"])
def test_small_budget_reaches_topics_and_bags_with_many_undecodable_topics(many_unknown, name, ctx, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", "2048")
    bag, topics = many_unknown
    if name == "export":
        error = err(name, {"bag": bag}, ctx)
        assert error["code"] == "undecodable_topics" and budget._size({"error": error}) <= 2048
    elif name == "bag_summary":
        assert sorted(t["topic"] for t in pages(name, {"bag": bag}, "topics", ctx)) == topics
    elif name == "run_qc":
        assert [b["bag_path"] for b in pages(name, {"path": bag}, "bags", ctx)] == [str(bag)]
    elif name == "health_check":
        assert ok(name, {"bag": bag}, ctx)["topic_scores_total"] == len(topics)
    else:
        assert ok(name, {"bag": bag, "start": 0, "end": 0}, ctx)["active_topics_total"] == len(topics)


@pytest.mark.parametrize("values,expected", [
    ([2**53 - 1, 2**53 - 1], 2**53 - 1),
    ([-(2**63), 2**63 - 1], -0.5),
    ([2**60 + 1, 2**60 + 3], 2**60 + 2),
])
def test_integral_means_avoid_cancellation_and_rounding_outside_range(tmp_path, ctx, monkeypatch, values, expected):
    schema = ("std_msgs/msg/Int64", "int64 data\n")
    bag = write_typed_bag(tmp_path / "encoder.mcap", {"/ticks": schema},
                          [(i * MS, "/ticks", {"data": v}) for i, v in enumerate(values)])
    for size in (1, 2):
        monkeypatch.setattr(tools, "CHUNK_SIZE", size)
        stats = ok("topic_stats", {"bag": bag, "topic": "/ticks"}, ctx)["fields"]["data"]
        assert stats["mean"] == expected


def test_summary_topic_names_can_be_used_as_arguments(tmp_path, ctx):
    names = ["/robot/" + "x" * 210 + "/" + side for side in ["left", "right"]]
    bag = write_typed_bag(tmp_path / "wide.mcap", dict.fromkeys(names, FLOAT),
                          [(MS, t, {"data": float(i)}) for i, t in enumerate(names)])
    topics = [t["topic"] for t in ok("bag_summary", {"bag": bag}, ctx)["topics"]]
    assert sorted(topics) == names
    for topic in topics:
        args = {"bag": bag, "topic": topic, "fields": ["data"]}
        assert ok("read_series", args, ctx)["columns"]["data"] == [names.index(topic)]


def test_unusually_large_results_count_escaped_bytes_and_keep_an_actionable_answer(tmp_path, ctx, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", "2048")
    names = ["/robot/" + "測" * 145 + f"/motor_{i}" for i in range(20)]
    bag = write_typed_bag(tmp_path / "arm.mcap", dict.fromkeys(names, FLOAT),
                          [(MS, t, {"data": float(i)}) for i, t in enumerate(names)])
    window = ok("explain_window", {"bag": bag, "start": 0, "end": 0}, ctx)
    assert window["active_topics_total"] == len(names) and window["health_issues_total"] == 1
    error = err("topic_stats", {"bag": bag, "topic": "測" * 5000}, ctx)
    assert error["code"] == "not_found" and budget._size({"error": error}) <= 2048
    # Even with one interval, the condition alone is larger than the budget.
    error = err("find_events", {"bag": bag, "topic": names[0], "where": "data" + " " * 3000 + "== 0"}, ctx)
    assert budget.MAX_BYTES_ENV in error["hint"] and budget._size({"error": error}) <= 2048


def test_change_hints_advance_or_offer_a_lossless_export(tmp_path, ctx, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", "2048")
    for step in (MS, 0):
        bag = write_typed_bag(tmp_path / f"edges_{step}.mcap", {"/switch": BOOL},
                              [(i * step, "/switch", {"data": i % 2 == 0}) for i in range(100)])
        args = {"bag": bag, "topic": "/switch", "fields": ["data"], "max_points": 5}
        result = ok("read_series", args, ctx)
        if step:
            start = float(re.search(r"start=([\d.]+)", result["changes_hint"]).group(1))
            assert start == len(result["changes"]) / 1000
            assert ok("read_series", {**args, "start": start}, ctx)["changes"][0]["t_sec"] == start
        else:
            assert "export" in result["changes_hint"] and "start=0" not in result["changes_hint"]


def test_written_sync_keeps_its_path_when_one_identifier_exceeds_the_budget(tmp_path, ctx, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", "2048")
    topics = ["/" + "測" * 350, "/speed"]
    bag = write_typed_bag(tmp_path / "large.mcap", dict.fromkeys(topics, FLOAT),
                          [(MS, name, {"data": 1.0}) for name in topics])
    result = ok("sync_topics", {"bag": bag, "topics": topics, "anchor": topics[0]}, ctx)
    assert result["truncated"] and Path(result["path"]).is_file()
    assert json.loads(Path(result["path"]).with_name("result.json").read_text())["topics"] == topics
