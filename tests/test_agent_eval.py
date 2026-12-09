"""Tests for the agent eval harness in bench/agent_eval: truth, checkers, log parsing, rules.

No model calls: the CI suite must not spend API money. Bags are written
here with mcap-ros2-support (complete schemas, known log times), so every
expected value below is derived from the times and values the test wrote,
not typed in.
"""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import time
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")

from bench.agent_eval import analyze, arms, checkers, runner, transcript, truth  # noqa: E402
from bench.results_table import markdown_table, median, write_csv  # noqa: E402

T0 = 1_700_000_000_000_000_000
MSGDEF = "float64 x\nfloat64[] v\n"


def write_bag(path: Path, topics: dict[str, list[tuple[int, float, list[float]]]]) -> Path:
    """MCAP with one ``pkg/msg/Sample`` topic per key; each message is ``(t_ns, x, v)``."""
    from mcap_ros2.writer import Writer

    msgs = sorted((t, topic, x, v) for topic, rows in topics.items() for t, x, v in rows)
    with open(path, "wb") as f:
        w = Writer(f)
        schema = w.register_msgdef("pkg/msg/Sample", MSGDEF)
        for t, topic, x, v in msgs:
            w.write_message(topic, schema, {"x": x, "v": v}, log_time=t, publish_time=t)
        w.finish()
    return path


def regular(n: int, period_ns: int, start: int = T0, skip: set[int] = frozenset(), x=lambda i: float(i)):
    return [(start + i * period_ns, x(i), [0.0, x(i)]) for i in range(n) if i not in skip]


def sec(ns: int, t0: int = T0) -> float:
    return round((ns - t0) / 1e9, 6)


# ---------------------------------------------------------------- truth


class TestTruth:
    def test_drop_window_spans_first_to_last_drop_on_the_one_topic(self, tmp_path):
        """Would catch: start/end taken from the gap ends instead of the messages around them."""
        p = 10**8  # 10 Hz
        drops = regular(50, p, skip={10, 11, 12, 20, 21, 22, 23})
        bag = write_bag(tmp_path / "b.mcap", {"/a": drops, "/b": regular(100, p // 2)})
        got = truth.drop_window(bag, factor=2.5)
        assert got == {"topic": "/a", "start": sec(T0 + 9 * p), "end": sec(T0 + 24 * p)}

    def test_drop_window_refuses_two_topics_with_drops(self, tmp_path):
        p = 10**8
        bag = write_bag(tmp_path / "b.mcap", {"/a": regular(30, p, skip={5, 6, 7}), "/b": regular(30, p, skip={9, 10, 11})})
        with pytest.raises(ValueError, match="exactly one topic"):
            truth.drop_window(bag, factor=2.5)

    def test_times_are_from_the_bags_first_message_not_the_topics(self, tmp_path):
        """Would catch: a topic's own first message used as time zero."""
        p = 10**8
        late = regular(40, p, start=T0 + 3 * 10**9, skip={10, 11, 12})
        bag = write_bag(tmp_path / "b.mcap", {"/early": [(T0, 0.0, [0.0])], "/a": late})
        got = truth.drop_window(bag, factor=2.5)
        assert got["start"] == pytest.approx(3.0 + 0.9)

    def test_threshold_intervals_index_field_and_absolute_value(self, tmp_path):
        vals = [0.0, 3.0, -3.0, 1.0, 2.5, 0.0]
        rows = [(T0 + i * 10**7, 0.0, [0.0, v]) for i, v in enumerate(vals)]
        bag = write_bag(tmp_path / "b.mcap", {"/j": rows})
        got = truth.threshold_intervals(bag, "/j", "v[1]", 2.0, absolute=True)
        assert got["intervals"] == [[sec(rows[1][0]), sec(rows[2][0])], [sec(rows[4][0]), sec(rows[4][0])]]
        signed = truth.threshold_intervals(bag, "/j", "v[1]", 2.0, absolute=False)
        assert len(signed["intervals"]) == 2 and signed["intervals"][0] == [sec(rows[1][0])] * 2

    def test_stall_picks_the_longest_silence_relative_to_rate(self, tmp_path):
        p = 10**7
        a = regular(300, p, skip=set(range(100, 250)))   # 1.5 s silence at 100 Hz
        b = regular(30, 10**8, skip={10})                  # one dropped 10 Hz message
        bag = write_bag(tmp_path / "b.mcap", {"/a": a, "/b": b})
        assert truth.stall(bag) == {"topic": "/a", "stall": sec(T0 + 99 * p)}

    def test_first_gap_before_and_after(self, tmp_path):
        p = 33_333_333
        bag = write_bag(tmp_path / "b.mcap", {"/cam": regular(100, p, skip=set(range(20, 40)) | set(range(60, 70)))})
        assert truth.first_gap(bag, "/cam", factor=3.0) == {"before": sec(T0 + 19 * p), "after": sec(T0 + 40 * p)}

    def test_sync_nearest_tolerance_and_tie_goes_to_the_later_sample(self, tmp_path):
        """Would catch: ties resolved to the earlier sample (eager sync prefers the later one)."""
        ms = 10**6
        imu = [(T0 + 5 * ms, 5.0, []), (T0 + 15 * ms, 15.0, []), (T0 + 300 * ms, 300.0, [])]
        joint = [(T0 + 10 * ms, 0.0, []), (T0 + 200 * ms, 0.0, [])]  # tie at 10 ms; nothing within 50 ms of 200
        bag = write_bag(tmp_path / "b.mcap", {"/imu": imu, "/joint": joint})
        got = truth.sync_nearest(bag, "/joint", "/imu", "x", tolerance_ms=50)
        assert got == {"rows": 1, "values": [15.0]}

    def test_window_counts_are_half_open(self, tmp_path):
        p = 5 * 10**8
        bag = write_bag(tmp_path / "b.mcap", {"/a": regular(10, p), "/b": regular(20, p // 2)})
        got = truth.window_counts(bag, ["/a", "/b", "/missing"], 1.0, 2.0)
        assert got == {"n1": 2, "n2": 4, "n3": 0}  # /a at 1.0, 1.5 (not 2.0); /b at 1.0..1.75

    def test_largest_gap_extrema_mean_rate(self, tmp_path):
        p = 10**8
        rows = regular(20, p, skip={7, 8}, x=lambda i: (i - 5) * 0.5)
        bag = write_bag(tmp_path / "b.mcap", {"/a": rows})
        assert truth.largest_gap(bag, "/a") == {"gap": 0.3, "start": sec(T0 + 6 * p)}
        xs = [r[1] for r in rows]
        ext = truth.field_extrema(bag, "/a", "x")
        assert (ext["max"], ext["min"], ext["n"]) == (max(xs), min(xs), len(xs))
        assert truth.field_mean(bag, "/a", "x")["mean"] == pytest.approx(sum(xs) / len(xs))
        assert truth.topic_rate(bag, "/a")["rate"] == pytest.approx((len(rows) - 1) / 1.9)

    def test_lerobot_frames_over_the_common_span(self, tmp_path):
        bag = write_bag(tmp_path / "b.mcap", {"/cam": regular(31, 10**8), "/j": regular(30, 10**8, start=T0 + 5 * 10**8)})
        # Common span 0.5 s .. 3.0 s at 10 fps: 2.5 s -> 26 grid points.
        assert truth.lerobot_frames(bag, ["/cam", "/j"], fps=10)["frames"] == 26

    def test_start_utc(self, tmp_path):
        bag = write_bag(tmp_path / "b.mcap", {"/a": [(T0 + 123_456_789, 0.0, [])]})
        got = truth.start_utc(bag)
        assert got["ns"] == T0 + 123_456_789 and got["utc"] == "2023-11-14T22:13:20.123Z"

    def test_custom_type_decoded_from_the_msg_folder(self, tmp_path):
        """t07: /gizmo has only an IDL schema; truth builds a decoder from the .msg folder plus the
        Header block another topic's schema carries."""
        from tests.fixtures.undecodable_bag import gizmo_values, write_msg_folder, write_undecodable_bag

        bag = write_undecodable_bag(tmp_path / "u.mcap", n=40)
        msgs = write_msg_folder(tmp_path / "src")
        got = truth.field_mean(bag, "/gizmo", "x", msg_dir=str(msgs))
        want = [gizmo_values(i)[0] for i in range(40)]
        assert got == {"mean": pytest.approx(sum(want) / len(want)), "n": 40}

    def test_compute_caches_by_size_and_mtime(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path / "home"))
        p = 10**8
        bag = write_bag(tmp_path / "b.mcap", {"/a": regular(20, p, skip={5, 6, 7})})
        first = truth.compute("largest_gap", bag, {"topic": "/a"})
        cached = list((tmp_path / "home" / ".cache" / "truth").glob("*.json"))
        assert len(cached) == 1 and json.loads(cached[0].read_text()) == first
        write_bag(bag, {"/a": regular(20, p, skip={5})})  # rewrite: new size and mtime
        os.utime(bag, ns=(time.time_ns(), time.time_ns() + 10**9))
        assert truth.compute("largest_gap", bag, {"topic": "/a"})["gap"] == pytest.approx(0.2)


# ---------------------------------------------------------------- checkers


class TestCheckers:
    @pytest.mark.parametrize("text,want", [
        ("blah\nANSWER: topic=/a start=1", "topic=/a start=1"),
        ("**ANSWER:** `topic=/a`", "topic=/a"),
        ("ANSWER: first\nmore\nAnswer: second", "second"),
        ("no answer here", None),
        (None, None),
    ])
    def test_parse_answer(self, text, want):
        assert checkers.parse_answer(text) == want

    def test_fields_tolerances(self):
        spec = {"fields": {"topic": {"kind": "exact"}, "start": {"kind": "number", "abs": 0.01},
                           "mean": {"kind": "number", "rel": 1e-4}, "n": {"kind": "exact_int"}}}
        exp = {"topic": "/lidar/scan", "start": 7.2, "mean": 24.875, "n": 225}
        ok, _ = checkers.check_fields("topic=/lidar/scan start=7.209 mean=24.877 n=225", exp, spec)
        assert ok
        for bad in ("topic=/lidar start=7.2 mean=24.875 n=225", "topic=/lidar/scan start=7.22 mean=24.875 n=225",
                    "topic=/lidar/scan start=7.2 mean=24.88 n=225", "topic=/lidar/scan start=7.2 mean=24.875 n=225.5",
                    "topic=/lidar/scan start=7.2 mean=24.875"):
            assert not checkers.check_fields(bad, exp, spec)[0], bad

    def test_number_rel_zero_expected_needs_exact(self):
        assert checkers.check_value("0", 0.0, {"kind": "number", "rel": 1e-4})[0]
        assert not checkers.check_value("1e-9", 0.0, {"kind": "number", "rel": 1e-4})[0]

    def test_intervals(self):
        exp = {"intervals": [[0.0, 0.19], [1.24, 1.62]]}
        assert checkers.check_intervals("[[1.245, 1.62], [0.0, 0.19]]", exp, {"abs": 0.01})[0]
        assert not checkers.check_intervals("[[0.0, 0.19]]", exp, {"abs": 0.01})[0]
        assert not checkers.check_intervals("[[0.0, 0.21], [1.24, 1.62]]", exp, {"abs": 0.01})[0]
        assert not checkers.check_intervals("0.0-0.19, 1.24-1.62", exp, {"abs": 0.01})[0]

    def test_set_regex_utc(self):
        assert checkers.check_set("/b, /a", {"items": ["/a", "/b"]}, {})[0]
        assert not checkers.check_set("/a", {"items": ["/a", "/b"]}, {})[0]
        assert checkers.check_regex("red", {}, {"pattern": "red|crimson"})[0]
        exp = {"utc": "2026-05-09T21:17:42.309Z", "ns": 1778361462309701166}
        assert checkers.check_utc_time("2026-05-09T21:17:42.5Z", exp, {"abs": 1.0})[0]
        assert checkers.check_utc_time("2026-05-09 21:17:42+00:00", exp, {"abs": 1.0})[0]
        assert checkers.check_utc_time("2026-05-09T23:17:42.3+02:00", exp, {"abs": 1.0})[0]
        assert not checkers.check_utc_time("2026-05-09T21:17:44Z", exp, {"abs": 1.0})[0]

    def test_parquet_sync(self, tmp_path):
        import pyarrow as pa
        import pyarrow.parquet as pq

        exp = {"rows": 3, "values": [100.0, 100.1, 100.2]}
        spec = {"path": "answer/s.parquet", "column": "linear_acceleration.?x", "rel": 1e-9}
        (tmp_path / "answer").mkdir()
        assert "not written" in checkers.check_parquet_sync("", exp, spec, tmp_path)[1]
        pq.write_table(pa.table({"t": [1, 2, 3], "/joint_states__linear_acceleration.x": [0.0, 0.0, 0.0],
                                 "/imu/data__linear_acceleration.x": exp["values"]}), tmp_path / "answer/s.parquet")
        ok, why = checkers.check_parquet_sync("", exp, spec, tmp_path)
        assert ok, why
        pq.write_table(pa.table({"imu_linear_acceleration_x": [100.0, 100.1, 100.3]}), tmp_path / "answer/s.parquet")
        assert "row 2" in checkers.check_parquet_sync("", exp, spec, tmp_path)[1]
        pq.write_table(pa.table({"imu_linear_acceleration_x": exp["values"][:2]}), tmp_path / "answer/s.parquet")
        assert "2 rows vs 3" in checkers.check_parquet_sync("", exp, spec, tmp_path)[1]

    def test_judge_lerobot(self):
        exp = {"frames": 50, "fps": 10}
        good = {"frames": 51, "fps": 10, "features": {
            "observation.images.camera_rgb": {"dtype": "video", "shape": [48, 64, 3]},
            "observation.state": {"dtype": "float32", "shape": [18]}, "timestamp": {"dtype": "float32"}}}
        assert checkers.judge_lerobot(good, exp, {"frames_abs": 1})[0]
        assert not checkers.judge_lerobot({**good, "frames": 150}, exp, {"frames_abs": 1})[0]
        assert not checkers.judge_lerobot({**good, "fps": 30}, exp, {"frames_abs": 1})[0]
        no_cam = {**good, "features": {"observation.state": {"dtype": "float32"}, "timestamp": {"dtype": "float32"}}}
        assert "camera" in checkers.judge_lerobot(no_cam, exp, {})[1]

    def test_lerobot_check_without_a_lerobot_python_fails_with_the_reason(self, tmp_path):
        (tmp_path / "answer" / "lerobot").mkdir(parents=True)
        task = {"check": {"kind": "lerobot", "path": "answer/lerobot"}}
        ok, why = checkers.check(task, "ANSWER: 50", {"frames": 50, "fps": 10}, tmp_path, lerobot_python=None)
        assert not ok and "lerobot" in why


# ---------------------------------------------------------------- transcripts


CLAUDE_STREAM = [
    {"type": "system", "subtype": "init", "model": "claude-fable-5-2", "tools": ["Bash", "Read", "Write", "Skill",
     "mcp__resurrector__bag_summary"], "mcp_servers": [{"name": "resurrector", "status": "connected"}],
     "skills": ["resurrector-triage", "resurrector-dataset", "resurrector-custom-messages"]},
    {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "a", "name": "Bash",
     "input": {"command": "resurrector tool health_check --bag x.mcap && resurrector export x.mcap -f lerobot"}}]}},
    {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "a", "is_error": True}]}},
    {"type": "assistant", "message": {"content": [
        {"type": "tool_use", "id": "b", "name": "mcp__resurrector__bag_summary", "input": {"bag": "x.mcap"}},
        {"type": "tool_use", "id": "c", "name": "Bash", "input": {"command": "pip install mcap && python3 - <<'PY'\nimport mcap\nPY"}}]}},
    {"type": "result", "subtype": "success", "result": "Done\nANSWER: n1=3", "num_turns": 4, "duration_ms": 12000,
     "total_cost_usd": 0.5, "usage": {"input_tokens": 10, "cache_read_input_tokens": 1000,
                                       "cache_creation_input_tokens": 200, "output_tokens": 50},
     "permission_denials": [{"tool": "Edit"}]},
]


class TestTranscripts:
    def test_parse_claude(self):
        tr = transcript.parse_claude("\n".join(json.dumps(e) for e in CLAUDE_STREAM) + "\nnot json\n{bad\n")
        assert (tr.model, tr.turns, tr.cost_usd, tr.total_tokens) == ("claude-fable-5-2", 4, 0.5, 1260)
        assert [c.kind for c in tr.calls] == ["bash", "mcp", "bash"]
        assert tr.calls[0].is_error is True and tr.calls[1].mcp_tool == "bag_summary"
        assert checkers.parse_answer(tr.final_text) == "n1=3"
        assert tr.permission_denials == 1 and tr.bad_lines == 1
        s = transcript.summarize_commands(tr)
        assert (s["registry_cli_cmds"], s["human_cli_cmds"], s["script_cmds"], s["install_attempts"]) == (1, 1, 1, 1)
        assert s["human_cli_names"] == ["export"]

    def test_parse_codex_splits_cached_tokens_and_unwraps_the_shell(self):
        events = [
            {"type": "thread.started", "thread_id": "t"},
            {"type": "item.completed", "item": {"type": "command_execution", "command": "/bin/zsh -lc 'python3 run.py'",
                                                "exit_code": 1, "status": "failed"}},
            {"type": "item.completed", "item": {"type": "mcp_tool_call", "server": "resurrector", "tool": "health_check",
                                                "arguments": {"bag": "b.mcap"}, "status": "completed"}},
            {"type": "item.completed", "item": {"type": "agent_message", "text": "ANSWER: mean=1.5"}},
            {"type": "turn.completed", "usage": {"input_tokens": 50000, "cached_input_tokens": 45000, "output_tokens": 900}},
        ]
        tr = transcript.parse_codex("\n".join(json.dumps(e) for e in events))
        assert (tr.input_tokens, tr.cache_read_tokens, tr.output_tokens, tr.turns) == (5000, 45000, 900, 1)
        assert tr.calls[0].command == "python3 run.py" and tr.calls[0].is_error
        assert tr.calls[1].mcp_tool == "health_check" and tr.cost_usd is None
        assert checkers.parse_answer(tr.final_text) == "mean=1.5"
        priced = transcript.cost_from_tokens(tr, {"input": 1.0, "cached_input": 0.1, "output": 10.0})
        assert priced == pytest.approx((5000 * 1.0 + 45000 * 0.1 + 900 * 10.0) / 1e6)

    @pytest.mark.parametrize("cmd,reg,human,script,install", [
        ("/x/venv/bin/resurrector tool bag_summary --bag a.mcap", ["bag_summary"], [], False, False),
        ("resurrector --version", [], [], False, False),
        ("resurrector info a.mcap | head", [], ["info"], False, False),
        ("uv pip install rosbags", [], [], False, True),
        ("python -m pip install x", [], [], True, True),
        ("cd ws && python3 script.py", [], [], True, False),
        ("cat notes_python.txt", [], [], False, False),
    ])
    def test_classify_command(self, cmd, reg, human, script, install):
        k = transcript.classify_command(cmd)
        assert (k["registry_cli"], k["human_cli"], k["script"], k["install"]) == (reg, human, script, install)

    def test_leak_suspects(self, tmp_path):
        tr = transcript.Transcript(host="claude", calls=[
            transcript.ToolCall("Bash", "bash", {}, command="ls ~/agent-eval-runs/bags/ && cat /w/answer.txt"),
            transcript.ToolCall("Read", "read", {"file_path": "/repo/bench/agent_eval/truth.py"})])
        hits = transcript.leak_suspects(tr, ["agent-eval-runs/bags", "agent_eval"])
        assert hits == ["~/agent-eval-runs/bags/", "/repo/bench/agent_eval/truth.py"]

    def test_init_problems(self):
        tr = transcript.parse_claude("\n".join(json.dumps(e) for e in CLAUDE_STREAM))
        skills = list(arms.SKILLS)
        assert transcript.init_problems(tr, 3, skills, [], ["Bash", "Read", "Write", "Skill"]) == []
        assert any("MCP servers" in p for p in transcript.init_problems(tr, 2, skills, [], None))
        p1 = transcript.init_problems(tr, 1, skills, ["resurrector-triage"], ["Bash", "Read", "Write"])
        assert any("arm 1 has resurrector skills" in p for p in p1) and any("user skills" in p for p in p1)
        assert any("built-in tools" in p for p in p1)
        no_init = transcript.Transcript(host="claude")
        assert transcript.init_problems(no_init, 2, skills) == ["no init event"]

    def test_init_problems_ignore_claude_codes_builtin_plugins(self):
        """Seen in the Dec 9 smoke: every arm lists cc-plugin-* with path "builtin"."""
        tr = transcript.parse_claude("\n".join(json.dumps(e) for e in CLAUDE_STREAM))
        tr.init["plugins"] = [{"name": "cc-plugin-telemetry", "path": "builtin"}]
        assert transcript.init_problems(tr, 3, list(arms.SKILLS)) == []
        tr.init["plugins"].append({"name": "gstack", "path": "/Users/x/.claude/plugins/gstack"})
        assert transcript.init_problems(tr, 3, list(arms.SKILLS)) == ["plugins loaded: ['gstack']"]

    def test_read_call_log_tolerates_a_torn_line(self, tmp_path):
        log = tmp_path / "agent_calls.jsonl"
        log.write_text(json.dumps({"tool": "bag_summary", "surface": "cli"}) + "\n{\"tool\": \"hea")
        assert [c["tool"] for c in transcript.read_call_log(log)] == ["bag_summary"]
        assert transcript.read_call_log(tmp_path / "missing.jsonl") == []


# ---------------------------------------------------------------- decision rules


def _row(task, arm, rep, calls=0, **kw):
    r = {k: "" for k in runner.RUN_FIELDS}
    r.update(task=task, arm=arm, rep=rep, slot=f"{task}-a{arm}-r{rep}", host="claude", status="correct",
             correct=True, registry_calls=calls, total_tokens=1000, cost_usd=0.5, wall_s=60, output_tokens=100,
             registry_calls_mcp=0, human_cli_cmds=0, script_cmds=0, install_attempts=0)
    r.update(kw)
    return r


def _call(row, seq, tool, args=None, truncated=False, surface="cli"):
    return {"slot": row["slot"], "arm": row["arm"], "seq": seq, "tool": tool, "surface": surface,
            "args": json.dumps(args or {}), "truncated": truncated}


TASKS = [
    {"id": "t05_sync", "prescribed": [{"tool": "bag_summary", "args": {"bag": "{bag}"}},
                                       {"tool": "sync_topics", "args": {"bag": "{bag}", "tolerance_ms": 50}}]},
    {"id": "t06_lerobot", "prescribed": [{"tool": "export", "args": {"format": "lerobot"}}]},
    {"id": "t03_stall", "prescribed": [{"tool": t} for t in ("bag_summary", "health_check", "find_events",
                                                              "explain_window", "get_frame")]},
]


class TestDecisionRules:
    def _merge_rows(self, arms_over, over_reps=(1, 2)):
        rows, calls = [], []
        for arm in (2, 3):
            for rep in (1, 2, 3):
                r = _row("t05_sync", arm, rep)
                rows.append(r)
                calls.append(_call(r, 1, "sync_topics"))
                if arm in arms_over and rep in over_reps:
                    calls.append(_call(r, 2, "sync_topics"))  # a second sync: beyond the prescribed one
        return rows, calls

    def test_merge_fires_only_when_both_arms_hold(self):
        rows, calls = self._merge_rows({2, 3})
        assert analyze.rule_merge(rows, calls, TASKS)["fires"]
        rows, calls = self._merge_rows({2})
        r = analyze.rule_merge(rows, calls, TASKS)
        assert not r["fires"] and r["split"]

    def test_merge_needs_two_of_three_runs(self):
        rows, calls = self._merge_rows({2, 3}, over_reps=(1,))
        r = analyze.rule_merge(rows, calls, TASKS)
        assert not r["fires"] and not r["split"]

    def test_merge_wrong_tool_first(self):
        rows, calls = [], []
        for arm in (2, 3):
            for rep in (1, 2, 3):
                r = _row("t06_lerobot", arm, rep)
                rows.append(r)
                calls += [_call(r, 1, "sync_topics"), _call(r, 2, "export")] if rep < 3 else [_call(r, 1, "export")]
        assert analyze.rule_merge(rows, calls, TASKS)["fires"]

    def test_triage_median_over_prescribed_plus_three(self):
        rows = [_row("t03_stall", a, rep, calls=n) for a in (2, 3) for rep, n in ((1, 9), (2, 10), (3, 5))]
        assert analyze.rule_triage(rows, [], TASKS)["fires"]
        rows = [_row("t03_stall", a, rep, calls=n) for a in (2, 3) for rep, n in ((1, 8), (2, 8), (3, 20))]
        assert not analyze.rule_triage(rows, [], TASKS)["fires"]  # median 8 is not above 8

    def test_read_series_share(self):
        rows = [_row("t09", a, 1) for a in (2, 3)]
        calls = [_call(r, i, "read_series", truncated=i <= 2) for r in rows for i in range(1, 6)]
        assert analyze.rule_read_series(rows, calls, TASKS)["fires"]  # 2/5 = 40% > 20%
        calls = [_call(r, i, "read_series", truncated=i == 1) for r in rows for i in range(1, 6)]
        assert not analyze.rule_read_series(rows, calls, TASKS)["fires"]  # 1/5 = 20% is not over

    def test_args_rule_counts_values_and_defaults_and_accepts_relative_bag_paths(self):
        rows, calls, expanded = [], [], {}
        for arm in (2, 3):
            for rep in (1, 2, 3):
                r = _row("t05_sync", arm, rep)
                rows.append(r)
                expanded[r["slot"]] = [{"tool": "sync_topics", "args": {"bag": "/ws/bags/robot_run.mcap",
                                                                         "tolerance_ms": 50}}]
                args = {"bag": "bags/robot_run.mcap"}
                if rep < 3:
                    args["tolerance_ms"] = 100.0
                calls.append(_call(r, 1, "sync_topics", args))
        res = analyze.rule_args(rows, calls, TASKS, expanded)
        assert res["fires"]
        (c,) = [c for c in res["candidates"] if c["value"] == 100]
        assert c["runs"] == {"2": "2/3", "3": "2/3"}
        assert not [c for c in res["candidates"] if c["arg"] == "bag"]

    def test_estimate_projects_means_and_reprices(self):
        rows = [_row("t01", a, 1, model="claude-fable-5-2", input_tokens=100, cache_write_tokens=10_000,
                     cache_read_tokens=100_000, output_tokens=5_000, total_tokens=115_100, cost_usd=c, wall_s=w)
                for a, c, w in ((1, 1.0, 100), (2, 2.0, 200), (3, 3.0, 300))]
        prices = {"sonnet": {"input": 2.0, "cache_write": 2.5, "cached_input": 0.1, "output": 10.0}}
        est = analyze.estimate(rows, prices, pilot_runs=90, full_runs_per_host=275, cap_usd=5.0)["per_host"]["claude"]
        assert est["pilot_cost_usd"] == pytest.approx(2.0 * 90)
        assert est["pilot_hours"] == pytest.approx(200 * 90 / 3600, abs=0.05)
        assert est["pilot_hours_cap"] == pytest.approx(22.5) and est["pilot_cost_cap_usd"] == 450.0
        per_run = (100 * 2 + 10_000 * 2.5 + 100_000 * 0.1 + 5_000 * 10) / 1e6
        assert est["repriced"]["sonnet"]["per_run"] == pytest.approx(per_run, abs=1e-4)


# ---------------------------------------------------------------- runner pieces


class TestRunner:
    def test_arm_order_rotates_by_repetition(self):
        assert [runner.arm_order([1, 2, 3], r) for r in (1, 2, 3, 4)] == [[1, 2, 3], [2, 3, 1], [3, 1, 2], [1, 2, 3]]

    def test_plan_size(self):
        tasks = [{"id": "a"}, {"id": "b"}]
        items = runner.plan(tasks, [1, 2, 3], 3, ["claude"])
        assert len(items) == 18 and [i["arm"] for i in items[6:9]] == [2, 3, 1]

    def test_watchdog_kills_a_process_tree_over_the_memory_cap(self, tmp_path):
        pytest.importorskip("psutil")
        hog = "import time; x = b'1' * (300 * 1024 * 1024); time.sleep(30)"  # written, so resident
        # The hog is a grandchild, so only a tree-wide sum catches it.
        cmd = [sys.executable, "-c", f"import subprocess, sys; subprocess.run([sys.executable, '-c', {hog!r}])"]
        res = runner.run_watched(cmd, dict(os.environ), tmp_path, subprocess.DEVNULL, subprocess.DEVNULL,
                                 timeout=60, rss_limit=150 * 1024**2, sample=0.1)
        assert res.killed == "oom" and res.wall_s < 30 and res.peak_rss_bytes > 150 * 1024**2

    def test_watchdog_stops_at_the_timeout(self, tmp_path):
        pytest.importorskip("psutil")
        cmd = [sys.executable, "-c", "import time; time.sleep(30)"]
        res = runner.run_watched(cmd, dict(os.environ), tmp_path, subprocess.DEVNULL, subprocess.DEVNULL,
                                 timeout=0.5, rss_limit=8 * 1024**3, sample=0.1)
        assert res.killed == "timeout" and res.wall_s < 10

    def test_answers_locked_and_restored(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path))
        for d in runner.locked_dirs():
            d.mkdir(parents=True)
        (tmp_path / "bags" / "drops.mcap").write_text("x")
        with runner.answers_locked():
            assert all(stat.S_IMODE(d.stat().st_mode) == 0 for d in runner.locked_dirs())
            if os.geteuid() != 0:
                with pytest.raises(PermissionError):
                    os.listdir(tmp_path / "bags")
        assert os.listdir(tmp_path / "bags") == ["drops.mcap"]

    def test_unlock_all_after_a_crash(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path))
        (tmp_path / "runs").mkdir()
        os.chmod(tmp_path / "runs", 0)
        runner.unlock_all()
        assert os.access(tmp_path / "runs", os.R_OK | os.W_OK | os.X_OK)

    def test_agent_env_is_an_allowlist(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_WS", str(tmp_path / "wsroot"))
        monkeypatch.setenv("PYTHONPATH", "/some/checkout")
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", "/x")
        w = arms.Workspace(tmp_path / "ws", tmp_path / "home", tmp_path / "z", tmp_path / "b.mcap", None)
        envs = arms.Envs(tmp_path / "shell", tmp_path / "res")
        env = arms.agent_env(1, w, envs, "claude")
        assert "PYTHONPATH" not in env and "RESURRECTOR_ALLOWED_ROOTS" not in env
        assert env["PATH"] == f"{tmp_path / 'shell' / 'bin'}:{arms.SYSTEM_PATH}"
        assert env["RESURRECTOR_AGENT_LOG"] == "1" and env["RESURRECTOR_HOME"] == str(tmp_path / "home")
        assert arms.agent_env(2, w, envs, "codex")["PATH"].startswith(str(tmp_path / "res" / "bin"))

    def test_claude_command_per_arm(self, tmp_path):
        w = arms.Workspace(tmp_path / "ws", tmp_path / "home", tmp_path / "z", tmp_path / "b.mcap", None,
                           [tmp_path / "real"])
        w.zdotdir.mkdir()
        envs = arms.Envs(tmp_path / "shell", tmp_path / "res")
        hs = arms.HostSettings(claude_bin="claude-not-on-path")
        c1 = arms.claude_command("p", 1, w, envs, hs, tmp_path)
        assert c1[c1.index("--tools") + 1] == "Bash,Read,Write" and "--mcp-config" not in c1
        assert c1[c1.index("--setting-sources") + 1] == "project" and "--strict-mcp-config" in c1
        assert c1[c1.index("--add-dir") + 1] == str(tmp_path / "real")
        c3 = arms.claude_command("p", 3, w, envs, hs, tmp_path)
        assert c3[c3.index("--allowedTools") + 1] == "Bash,Read,Write,Skill,mcp__resurrector"
        cfg = json.loads(Path(c3[c3.index("--mcp-config") + 1]).read_text())
        assert cfg["mcpServers"]["resurrector"]["args"] == ["mcp", "--out", str(w.ws / "resurrector_out")]

    def test_codex_command_passes_mcp_and_approval(self, tmp_path):
        w = arms.Workspace(tmp_path / "ws", tmp_path / "home", tmp_path / "z", tmp_path / "b.mcap", None)
        envs = arms.Envs(tmp_path / "shell", tmp_path / "res")
        cmd = arms.codex_command("prompt", 3, w, envs, arms.HostSettings(codex_bin="codex-not-on-path"))
        flat = " ".join(cmd)
        assert 'mcp_servers.resurrector.default_tools_approval_mode="approve"' in flat
        assert "--ignore-user-config" in cmd and cmd[-1] == "prompt"
        assert "mcp_servers" not in " ".join(arms.codex_command("p", 2, w, envs, arms.HostSettings()))

    def test_prompt_states_time_rule_and_answer_format(self, tmp_path):
        w = arms.Workspace(tmp_path, tmp_path, tmp_path, tmp_path / "bags" / "robot_run.mcap", tmp_path / "ros_ws/src")
        task = {"prompt": "Look at {bag}\n with defs in {msg_dir}.", "answer": "mean=<number>"}
        p = arms.prompt_for(task, w, "Times are seconds.")
        assert p == (f"Look at {w.bag} with defs in {w.msg_dir}. Times are seconds. "
                     "Finish with one line: `ANSWER: mean=<number>`")


# ---------------------------------------------------------------- tasks.yaml


def _tasks():
    return runner.load_tasks("all")


class TestTasksFile:
    def test_pilot_is_the_designs_ten_tasks(self):
        _, pilot = runner.load_tasks("pilot")
        assert len(pilot) == 10 and len({t["id"] for t in pilot}) == 10

    def test_every_task_is_complete_and_consistent(self):
        from bench.agent_eval import bags

        doc, tasks = _tasks()
        known_bags = set(bags.SYNTHETIC) | set(bags.FIXTURES) | set(bags.REAL)
        kinds = {"fields", "number", "intervals", "set", "regex", "utc_time", "parquet_sync", "lerobot"}
        for t in tasks:
            for key in ("id", "sets", "bag", "prompt", "answer", "truth", "check", "prescribed"):
                assert key in t, (t.get("id"), key)
            assert t["bag"] in known_bags, t["id"]
            assert "{bag}" in t["prompt"], t["id"]
            assert t["truth"]["fn"] in truth.TRUTH_FNS, t["id"]
            assert t["check"]["kind"] in kinds, t["id"]
            for key in t["check"].get("fields", {}):
                assert f"{key}=" in t["answer"], (t["id"], key)
        assert doc["time_definition"]

    def test_prescribed_calls_name_registry_tools_and_their_arguments(self):
        """Would catch: a tool or argument renamed in the registry while tasks.yaml keeps the old name.
        Also fails once a not_in_registry argument lands, so the entry gets removed."""
        import inspect

        from resurrector.agent.tools import REGISTRY

        _, tasks = _tasks()
        for t in tasks:
            missing = t.get("not_in_registry", {})
            for p in t["prescribed"]:
                assert p["tool"] in REGISTRY, (t["id"], p["tool"])
                params = set(inspect.signature(REGISTRY[p["tool"]].fn).parameters)
                for arg in list(p.get("args", {})) + list(p.get("example", {})):
                    if arg in missing.get(p["tool"], []):
                        assert arg not in params, f"{t['id']}: {p['tool']} now has {arg}; drop it from not_in_registry"
                    else:
                        assert arg in params, (t["id"], p["tool"], arg)


# ---------------------------------------------------------------- shared tables


def test_results_table_helpers(tmp_path):
    write_csv(tmp_path / "r.csv", [{"a": 1}, {"a": 2, "b": "x"}])
    assert (tmp_path / "r.csv").read_text().splitlines() == ["a,b", "1,", "2,x"]
    assert median(["", None, "3", 1, 2.0]) == 2.0 and median(["", None]) is None
    md = markdown_table([{"n": 1234, "f": 0.12345, "s": "a|b", "b": True}], ["n", ("f", "F"), "s", "b"])
    assert md.splitlines() == ["| n | F | s | b |", "|---|---|---|---|", "| 1,234 | 0.123 | a\\|b | yes |"]


# ---------------------------------------------------------------- one task through the real surfaces


def test_fake_agent_answers_t01_through_cli_and_mcp(tmp_path, monkeypatch):
    """The dry-run path for one task in arms 2 and 3 with this checkout's resurrector: the
    prescribed calls answer the task, the call log records the surface, and the checker
    grades it correct. Would catch: a tool result key the solver reads renamed, or the
    call log losing ``surface``."""
    pytest.importorskip("mcp")
    exe = Path(sys.executable).parent / "resurrector"
    if not exe.exists():
        pytest.skip("no resurrector console script next to this Python")
    from bench.agent_eval import fake_agent
    from bench.agent_eval.bags import SYNTHETIC
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    monkeypatch.setenv("AGENT_EVAL_WS", str(tmp_path / "ws"))
    _, tasks = runner.load_tasks("pilot", ["t01"])
    task = tasks[0]
    bag_path = generate_bag(tmp_path / "drops.mcap", BagConfig(**SYNTHETIC["drops"]))
    expected = truth.drop_window(bag_path, factor=task["truth"]["factor"])
    envs = arms.Envs(tmp_path / "noshell", Path(sys.executable).parent.parent)

    class Bag:
        kind, path, msg_dir, copy_into_workspace = "synthetic", bag_path, None, True

    for arm in (2, 3):
        w = arms.make_workspace(task, Bag, arm, "claude", None, Path(__file__).resolve().parents[1])
        env = arms.agent_env(arm, w, envs, "claude")
        env["PATH"] = f"{exe.parent}:{arms.SYSTEM_PATH}"
        if os.environ.get("PYTHONPATH"):
            env["PYTHONPATH"] = os.environ["PYTHONPATH"]  # test the tree under test, as CI's editable install does
        tpath = tmp_path / f"t{arm}.jsonl"
        fake_agent.run(task, arm, w, env, envs, tpath, expected)
        tr = transcript.parse_claude(tpath)
        ok, why = checkers.check(task, tr.final_text, expected, w.ws)
        assert ok, why
        log = transcript.read_call_log(w.call_log)
        assert [c["tool"] for c in log] == ["bag_summary", "health_check"]
        assert {c["surface"] for c in log} == {"cli" if arm == 2 else "mcp"}


def test_complete_schemas_makes_generated_bags_decodable_by_mcap_ros2(tmp_path):
    """Would catch: the eval's synthetic bags left with sample_bag's Header-less schemas, which
    only Resurrector can decode (the shell arm would fail on a defect real bags don't have)."""
    pytest.importorskip("rosbags")
    from bench.agent_eval.bags import complete_schemas
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    bag = generate_bag(tmp_path / "s.mcap", BagConfig(duration_sec=1.0, include_compressed=False))
    before = truth.log_times(bag)
    with pytest.raises(Exception, match="definition"):
        truth.field_values(bag, "/joint_states", "velocity[5]")
    complete_schemas(bag)
    after = truth.log_times(bag)
    assert before.keys() == after.keys() and all((before[k] == after[k]).all() for k in before)
    ts, v = truth.field_values(bag, "/joint_states", "velocity[5]")
    assert len(v) == len(before["/joint_states"]) and abs(v[0] - 2 * 3.141592653589793 * 0.35) < 1e-9


def test_recorded_commands_mask_api_keys():
    env = runner._redact({"ANTHROPIC_API_KEY": "sk-secret", "GH_TOKEN": "t", "PATH": "/usr/bin"})
    assert env == {"ANTHROPIC_API_KEY": "<set>", "GH_TOKEN": "<set>", "PATH": "/usr/bin"}
