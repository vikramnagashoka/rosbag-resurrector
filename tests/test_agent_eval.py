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
SKILLS = ["resurrector-custom-messages", "resurrector-dataset", "resurrector-triage"]


@pytest.fixture(autouse=True)
def _eval_folders_in_tmp(tmp_path, monkeypatch):
    """No test may write to the real ~/agent-eval-ws or ~/agent-eval-runs: a workspace left there
    is what the next real run's `ls ..` would see."""
    monkeypatch.setenv("AGENT_EVAL_WS", str(tmp_path / "_ws"))
    monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path / "_runs"))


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
        # json.loads accepts NaN, and NaN compares False with everything: it must not pass as a match.
        assert not checkers.check_intervals("[[NaN, NaN], [NaN, NaN]]", exp, {"abs": 0.01})[0]
        assert not checkers.check_intervals("[[0.0, Infinity], [1.24, 1.62]]", exp, {"abs": 0.01})[0]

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
        tr = transcript.parse_codex("\n".join(json.dumps(e) for e in events + [
            {"type": "error", "message": "Reconnecting... 1/5"}]))
        assert tr.error == "" and tr.notes == ["Reconnecting... 1/5"]  # a retry it recovered from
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
        assert hits == ["~/agent-eval-runs/bags/ (command)", "/repo/bench/agent_eval/truth.py (input)"]

    def test_leak_scan_reads_tool_output_and_paths_with_spaces(self):
        """DA-PR2-05/11: `grep -r lidar ~` names nothing forbidden in the command, but its output
        prints a path into the repo, which lives under a folder with a space in its name."""
        repo = "/Users/x/Dropbox/AI projects/rosbag-analyzer"
        out = f"{repo}/bench/results/agent_eval/r1/runs.csv:t01,\"/lidar/scan\"\n"
        tr = transcript.Transcript(host="claude", calls=[
            transcript.ToolCall("Bash", "bash", {}, command="grep -r lidar ~", output=out),
            transcript.ToolCall("Bash", "bash", {}, command=f'cat "{repo}/README.md"')])
        hits = transcript.leak_suspects(tr, [repo])
        assert hits == [f"{repo}/bench/results/agent_eval/r1/runs.csv:t01, (output)", f"{repo}/README.md (command)"]
        assert runner.forbidden_fragments(Path("/w")).count(str(runner.REPO)) == 1

    def test_init_problems(self):
        tr = transcript.parse_claude("\n".join(json.dumps(e) for e in CLAUDE_STREAM))
        skills = SKILLS
        assert transcript.init_problems(tr, 3, skills, [], ["Bash", "Read", "Write", "Skill"]) == []
        assert any("MCP servers" in p for p in transcript.init_problems(tr, 2, skills, [], None))
        p1 = transcript.init_problems(tr, 1, skills, ["resurrector-triage"], ["Bash", "Read", "Write"])
        assert any("arm 1 resurrector skills" in p and "unexpected" in p for p in p1)
        assert any("user skills" in p for p in p1) and any("built-in tools" in p for p in p1)
        no_init = transcript.Transcript(host="claude")
        assert transcript.init_problems(no_init, 2, skills) == ["no init event"]

    def test_init_problems_exact_skill_set_and_same_other_skills_in_every_arm(self):
        """DA-PR2-07: arms may differ only by the resurrector-* skills. An extra resurrector skill
        (a user's install) or a bundled skill one run has and another hasn't is a problem."""
        tr = transcript.parse_claude("\n".join(json.dumps(e) for e in CLAUDE_STREAM))
        tr.init["skills"] = SKILLS + ["resurrector-extra", "design"]
        p = transcript.init_problems(tr, 3, SKILLS, [], None, baseline_skills=["design"])
        assert p == ["arm 3 resurrector skills: missing [], unexpected ['resurrector-extra']"]
        tr.init["skills"] = SKILLS + ["design", "deep-research"]
        p = transcript.init_problems(tr, 2, SKILLS, [], None, baseline_skills=["design"])
        assert any("differ from the session's first run: ['deep-research']" in x for x in p)
        tr.init["skills"] = ["design"]
        assert transcript.init_problems(tr, 1, SKILLS, [], None, baseline_skills=["design"]) == [
            "MCP servers ['resurrector'] != []"]

    def test_init_problems_ignore_claude_codes_builtin_plugins(self):
        """Seen in the Dec 9 smoke: every arm lists cc-plugin-* with path "builtin"."""
        tr = transcript.parse_claude("\n".join(json.dumps(e) for e in CLAUDE_STREAM))
        tr.init["plugins"] = [{"name": "cc-plugin-telemetry", "path": "builtin"}]
        assert transcript.init_problems(tr, 3, SKILLS) == []
        tr.init["plugins"].append({"name": "gstack", "path": "/Users/x/.claude/plugins/gstack"})
        assert transcript.init_problems(tr, 3, SKILLS) == ["plugins loaded: ['gstack']"]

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
        with pytest.raises(ValueError, match="CODEX_HOME"):  # never fall back to the user's ~/.codex
            arms.agent_env(2, w, envs, "codex")
        w.codex_home = tmp_path / "cx"
        assert arms.agent_env(2, w, envs, "codex")["PATH"].startswith(str(tmp_path / "res" / "bin"))

    def test_claude_command_per_arm(self, tmp_path):
        w = arms.Workspace(tmp_path / "ws", tmp_path / "home", tmp_path / "z", tmp_path / "b.mcap", None,
                           [tmp_path / "real"])
        w.zdotdir.mkdir()
        envs = arms.Envs(tmp_path / "shell", tmp_path / "res")
        hs = arms.HostSettings(claude_bin="claude-not-on-path")
        c1 = arms.claude_command("p", 1, w, envs, hs, tmp_path)
        # Every arm gets the Skill tool (DA-PR2-07): arm 1 just has no resurrector skills to call.
        assert c1[c1.index("--tools") + 1] == "Bash,Read,Write,Skill" and "--mcp-config" not in c1
        assert c1[c1.index("--setting-sources") + 1] == "project" and "--strict-mcp-config" in c1
        assert c1[c1.index("--add-dir") + 1] == str(tmp_path / "real")
        c3 = arms.claude_command("p", 3, w, envs, hs, tmp_path)
        assert c3[c3.index("--allowedTools") + 1] == "Bash,Read,Write,Skill,mcp__resurrector"
        cfg = json.loads(Path(c3[c3.index("--mcp-config") + 1]).read_text())
        assert cfg["mcpServers"]["resurrector"]["args"] == ["mcp", "--out", str(w.ws / "resurrector_out")]
        assert cfg["mcpServers"]["resurrector"]["env"]["RESURRECTOR_TOOL_TIMEOUT"] == "900"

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


def test_complete_schemas_makes_generated_bags_decodable_by_mcap_ros2(tmp_path, monkeypatch):
    """Would catch: the eval's synthetic bags left with Header-less schemas, which only
    Resurrector can decode (the shell arm would fail on a defect real bags don't have)."""
    pytest.importorskip("rosbags")
    from bench.agent_eval.bags import complete_schemas
    from resurrector.demo import sample_bag
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    # Schemas cut to their own fields, as sample_bag wrote them before 0.10.0.
    monkeypatch.setattr(sample_bag, "SCHEMAS", {
        name: {**s, "data": s["data"].split("=" * 80)[0]} for name, s in sample_bag.SCHEMAS.items()})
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


# ---------------------------------------------------------------- devil's advocate round 1


def _ok_call(row, seq, tool, args=None, ok=True):
    return {**_call(row, seq, tool, args), "ok": ok}


T05 = {"id": "t05_sync", "prescribed": [
    {"tool": "bag_summary", "args": {"bag": "/ws/b.mcap"}},
    {"tool": "sync_topics", "args": {"bag": "/ws/b.mcap", "topics": ["/joint_states", "/imu/data"],
                                     "method": "nearest", "tolerance_ms": 50, "anchor": "/joint_states"}}]}
T06 = {"id": "t06_lerobot", "not_in_registry": {"export": ["fps"]}, "prescribed": [
    {"tool": "bag_summary", "args": {"bag": "/ws/b.mcap"}},
    {"tool": "export", "args": {"bag": "/ws/b.mcap", "format": "lerobot", "fps": 10}}]}
T10 = {"id": "t10_real_counts", "prescribed": [
    {"tool": "topic_stats", "args": {"bag": "/ws/b.mcap", "topic": "/joint_states", "start": 5.0, "end": 12.5}},
    {"tool": "topic_stats", "args": {"bag": "/ws/b.mcap", "topic": "/camera", "start": 5.0, "end": 12.5}}]}
DEFAULTS = {"sync_topics": {"method": "nearest", "tolerance_ms": 50.0, "anchor": None},
            "topic_stats": {"start": None, "end": None}, "export": {"format": "parquet"}, "bag_summary": {}}


def _runs(task, make_calls):
    rows, calls = [], []
    for arm in (2, 3):
        for rep in (1, 2, 3):
            r = _row(task["id"], arm, rep)
            rows.append(r)
            calls += make_calls(r, rep)
    return rows, calls


class TestArgsRuleRound1:
    """DA-PR2-01 (blocker): the rename/re-default rule fired on calls that matched the prescription."""

    def test_left_out_argument_at_the_tools_default_matches(self):
        rows, calls = _runs(T05, lambda r, rep: [_ok_call(r, 1, "sync_topics", {
            "bag": "/ws/b.mcap", "topics": ["/imu/data", "/joint_states"], "anchor": "/joint_states"})])
        res = analyze.rule_args(rows, calls, [T05], None, DEFAULTS)
        assert not res["fires"] and res["candidates"] == []

    def test_left_out_argument_counts_as_the_default_when_that_differs(self):
        defaults = {**DEFAULTS, "sync_topics": {**DEFAULTS["sync_topics"], "tolerance_ms": 100.0}}
        rows, calls = _runs(T05, lambda r, rep: [_ok_call(r, 1, "sync_topics", {
            "bag": "/ws/b.mcap", "topics": ["/imu/data", "/joint_states"], "anchor": "/joint_states",
            "method": "nearest"})])
        res = analyze.rule_args(rows, calls, [T05], None, defaults)
        (c,) = res["candidates"]
        assert res["fires"] and (c["arg"], c["value"], c["left_out"]) == ("tolerance_ms", 100, 6)

    def test_repeated_calls_pair_by_content_not_order(self):
        def calls_for(r, rep):
            cam = _ok_call(r, 1, "topic_stats", {"bag": "/ws/b.mcap", "topic": "/camera", "start": 5, "end": 12.5})
            js = _ok_call(r, 2, "topic_stats", {"bag": "/ws/b.mcap", "topic": "/joint_states", "start": 5.0,
                                                "end": 12.5})
            return [cam, js]
        rows, calls = _runs(T10, calls_for)
        assert analyze.rule_args(rows, calls, [T10], None, DEFAULTS)["candidates"] == []

    def test_not_in_registry_args_are_reported_apart_from_the_rule(self):
        rows, calls = _runs(T06, lambda r, rep: [
            _ok_call(r, 1, "export", {"bag": "/ws/b.mcap", "format": "lerobot"}),
            _ok_call(r, 2, "export", {"bag": "/ws/b.mcap", "format": "lerobot", "fps": 10}, ok=rep == 1)])
        res = analyze.rule_args(rows, calls, [T06], None, DEFAULTS)
        assert not res["fires"] and res["candidates"] == []
        assert res["missing_args"] == [{"task": "t06_lerobot", "tool": "export", "arg": "fps", "value": 10,
                                         "tried": {"2": "3/3", "3": "3/3"}}]
        assert "the tool doesn't have" in analyze._rule_line(res)


class TestMergeRuleRound1:
    """DA-PR2-02: export retries caused by the missing fps fired 'merge sync_topics into export'."""

    def test_t06_retries_from_the_fps_gap_dont_fire(self):
        rows, calls = _runs(T06, lambda r, rep: [
            _ok_call(r, 1, "bag_summary"), _ok_call(r, 2, "export"), _ok_call(r, 3, "export", ok=False),
            _ok_call(r, 4, "export")])
        res = analyze.rule_merge(rows, calls, [T05, T06])
        assert not res["fires"] and res["arms"]["2"]["tasks"]["t06_lerobot"]["extra_calls_off"]

    def test_failed_calls_dont_count_as_extra(self):
        rows, calls = _runs(T05, lambda r, rep: [_ok_call(r, 1, "sync_topics", ok=False),
                                                 _ok_call(r, 2, "sync_topics")])
        assert not analyze.rule_merge(rows, calls, [T05, T06])["fires"]
        rows, calls = _runs(T05, lambda r, rep: [_ok_call(r, 1, "sync_topics"), _ok_call(r, 2, "sync_topics")])
        assert analyze.rule_merge(rows, calls, [T05, T06])["fires"]

    def test_wrong_tool_first_still_fires_on_t06(self):
        rows, calls = _runs(T06, lambda r, rep: [_ok_call(r, 1, "sync_topics", ok=False), _ok_call(r, 2, "export")])
        assert analyze.rule_merge(rows, calls, [T05, T06])["fires"]


HARNESS = r"""
import os, subprocess, sys
sys.path.insert(0, sys.argv[1])
from bench.agent_eval import runner
pidfile = sys.argv[2]
cmd = ["/bin/sh", "-c", f"sleep 60 & echo $! > {pidfile}; wait"]
with runner.interrupts_raise():
    runner.run_watched(cmd, dict(os.environ), os.getcwd(), subprocess.DEVNULL, subprocess.DEVNULL,
                       timeout=120, sample=0.1)
"""


class TestInterrupts:
    """DA-PR2-03: Ctrl-C or SIGTERM to the harness left the agent running with no watchdog."""

    @pytest.mark.parametrize("sig", ["SIGINT", "SIGTERM", "SIGHUP"])
    def test_signal_to_the_harness_kills_the_agents_tree(self, tmp_path, sig):
        psutil = pytest.importorskip("psutil")
        import signal as _signal

        pidfile = tmp_path / "grandchild.pid"
        h = subprocess.Popen([sys.executable, "-c", HARNESS, str(runner.REPO), str(pidfile)], cwd=tmp_path,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        deadline = time.monotonic() + 20
        while not (pidfile.is_file() and pidfile.read_text().strip()) and time.monotonic() < deadline:
            time.sleep(0.05)
        grandchild = int(pidfile.read_text())
        assert psutil.pid_exists(grandchild)
        h.send_signal(getattr(_signal, sig))
        h.wait(timeout=20)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                if psutil.Process(grandchild).status() == psutil.STATUS_ZOMBIE:
                    break
            except psutil.NoSuchProcess:
                break
            time.sleep(0.05)
        else:
            os.kill(grandchild, 9)
            pytest.fail(f"the agent's child outlived the harness after {sig}")

    def test_signal_while_popen_runs_still_kills_the_tree(self, tmp_path, monkeypatch):
        """The SIGTERM flake in CI (PR6's run on e70cda3): the signal landed while the harness
        was still inside Popen, so KeyboardInterrupt came before run_watched's try and its
        finally never killed the agent's tree. Here it lands right after the agent started."""
        psutil = pytest.importorskip("psutil")
        import signal as _signal

        pidfile = tmp_path / "pid"
        real = subprocess.Popen
        started = []

        def popen(*a, **kw):
            p = real(*a, **kw)
            started.append(p.pid)
            deadline = time.monotonic() + 10
            while not (pidfile.is_file() and pidfile.read_text().strip()) and time.monotonic() < deadline:
                time.sleep(0.02)
            os.kill(os.getpid(), _signal.SIGTERM)  # arrives before Popen returns to run_watched
            time.sleep(0.05)
            return p

        monkeypatch.setattr(runner.subprocess, "Popen", popen)
        cmd = ["/bin/sh", "-c", f"sleep 60 & echo $! > {pidfile}; wait"]
        with pytest.raises(KeyboardInterrupt), runner.interrupts_raise():
            runner.run_watched(cmd, dict(os.environ), tmp_path, subprocess.DEVNULL, subprocess.DEVNULL,
                               timeout=60, sample=0.1)
        for pid in (started[0], int(pidfile.read_text())):
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                try:
                    if psutil.Process(pid).status() == psutil.STATUS_ZOMBIE:
                        break
                except psutil.NoSuchProcess:
                    break
                time.sleep(0.05)
            else:
                os.kill(pid, 9)
                pytest.fail(f"{pid} outlived a SIGTERM that arrived during Popen")

    def test_leftover_process_outside_the_group_is_killed_after_a_normal_exit(self, tmp_path):
        """An MCP server the agent started in its own session isn't in the agent's process group."""
        psutil = pytest.importorskip("psutil")
        pidfile = tmp_path / "pid"
        script = (f"import subprocess, time; p = subprocess.Popen(['sleep', '60'], start_new_session=True); "
                  f"open({str(pidfile)!r}, 'w').write(str(p.pid)); time.sleep(0.6)")
        runner.run_watched([sys.executable, "-c", script], dict(os.environ), tmp_path, subprocess.DEVNULL,
                           subprocess.DEVNULL, timeout=30, sample=0.1)
        pid = int(pidfile.read_text())
        time.sleep(0.2)
        alive = psutil.pid_exists(pid) and psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
        if alive:
            os.kill(pid, 9)
        assert not alive


def _session(tmp_path, dry_run=True, **kw):
    s = runner.Session("rid", tmp_path / "out", tmp_path / "rec", {}, {}, None, runner.REPO,
                       arms.HostSettings(), dry_run, skills=SKILLS, **kw)
    s.out_dir.mkdir(parents=True, exist_ok=True)
    return s


class FakeBag:
    kind, size, copy_into_workspace = "synthetic", 1000, True

    def __init__(self, path):
        self.path, self.msg_dir = path, None


N_TASK = {"id": "tq_n", "check": {"kind": "fields", "fields": {"n": {"kind": "exact_int"}}}, "prescribed": []}


def _claude_transcript(path: Path, answer: str | None, subtype="success", calls=(), is_error=False) -> Path:
    events = [{"type": "system", "subtype": "init", "tools": ["Bash"], "mcp_servers": [], "skills": []}]
    for i, cmd in enumerate(calls):
        events.append({"type": "assistant", "message": {"content": [
            {"type": "tool_use", "id": f"c{i}", "name": "Bash", "input": {"command": cmd}}]}})
    events.append({"type": "result", "subtype": subtype, "result": answer, "num_turns": 1, "is_error": is_error,
                   "total_cost_usd": 0.25, "usage": {"input_tokens": 1, "output_tokens": 1}})
    path.write_text("".join(json.dumps(e) + "\n" for e in events))
    return path


def _score(tmp_path, arm=2, answer="ANSWER: n=3", pr=None, subtype="success", calls=(), log=(), error="",
           is_error=False):
    s = _session(tmp_path)
    w = arms.Workspace(tmp_path / "ws", tmp_path / "home", tmp_path / "z", tmp_path / "b.mcap", None)
    w.ws.mkdir(exist_ok=True)
    w.home.mkdir(exist_ok=True)
    if log:
        w.call_log.write_text("".join(json.dumps(c) + "\n" for c in log))
    tpath = _claude_transcript(tmp_path / "t.jsonl", answer, subtype, calls, is_error)
    item = {"task": N_TASK, "arm": arm, "host": "claude", "rep": 1, "order": 1}
    return runner.score(s, item, "slot", w, tpath, pr or runner.ProcResult(0, 1.0, 0), {"n": 3}, "m", "",
                        "warm", FakeBag(w.bag), error)[0]


class TestScoreAndIsolation:
    """DA-PR2-09/11: each status and isolation flag, and arm 1 reaching Resurrector by path."""

    def test_statuses(self, tmp_path):
        assert _score(tmp_path)["status"] == "correct"
        assert _score(tmp_path, answer="ANSWER: n=4")["status"] == "wrong"
        assert _score(tmp_path, pr=runner.ProcResult(None, 9, 9, "oom"))["status"] == "oom"
        assert _score(tmp_path, pr=runner.ProcResult(None, 9, 9, "timeout"))["status"] == "timeout"
        assert _score(tmp_path, answer=None, subtype="error_max_budget_usd")["status"] == "budget"
        assert _score(tmp_path, answer=None, subtype="error_during_execution")["status"] == "host_error"
        assert _score(tmp_path, error="fake agent: boom")["status"] == "host_error"
        # Seen when a mutant reached `claude -p` without a login: the result event says is_error, with
        # text but no answer. An auth failure or a usage limit is the host's, not a wrong answer.
        assert _score(tmp_path, answer="Not logged in · Please run /login", is_error=True)["status"] == "host_error"
        assert _score(tmp_path, answer="ANSWER: n=3", is_error=True)["status"] == "correct"

    def test_host_reported_cost_wins_over_the_price_table(self, tmp_path):
        assert _score(tmp_path)["cost_usd"] == 0.25

    def test_arm_1_isolation(self, tmp_path):
        assert _score(tmp_path, arm=1)["isolation_problems"] == ""
        r = _score(tmp_path, arm=1, log=[{"tool": "bag_summary", "surface": "cli"}])
        assert "arm 1 made 1 Resurrector registry call" in r["isolation_problems"]
        for cmd in ("~/agent-eval-runs/envs/resurrector/bin/resurrector info b.mcap",
                    "python3 -c 'import resurrector'", "/srv/envs/resurrector/bin/python x.py"):
            assert "arm 1 named resurrector" in _score(tmp_path, arm=1, calls=[cmd])["isolation_problems"], cmd
        assert _score(tmp_path, arm=2, calls=["resurrector tool bag_summary"])["isolation_problems"] == ""

    def test_arm_2_mcp_calls_are_flagged(self, tmp_path):
        r = _score(tmp_path, arm=2, log=[{"tool": "bag_summary", "surface": "mcp"}])
        assert r["isolation_problems"] == "arm 2 made MCP calls"

    def test_arm_1_run_locks_the_resurrector_venv_and_unlock_all_restores_it(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path))
        venv = arms.envs_dir() / "resurrector"
        venv.mkdir(parents=True)
        os.chmod(venv, 0o750)
        with runner.answers_locked(extra=[venv]):
            assert stat.S_IMODE(venv.stat().st_mode) == 0
        assert stat.S_IMODE(venv.stat().st_mode) == 0o750
        os.chmod(venv, 0)
        runner.unlock_all()
        assert os.access(venv, os.R_OK | os.X_OK)

    def test_page_cache_primed_for_bags_that_fit(self, monkeypatch, tmp_path):
        import bench.run as br

        primed = []
        monkeypatch.setattr(br, "machine_info", lambda: {"ram_bytes": 10_000})
        monkeypatch.setattr(br, "prime_cache", lambda p: primed.append(p))
        bag = FakeBag(tmp_path / "b.mcap")
        assert runner._page_cache(bag) == "warm" and primed == [bag.path]
        bag.size = 9_000
        assert runner._page_cache(bag) == "equalized" and len(primed) == 1


class TestHarnessErrors:
    """DA-PR2-04: one bad file or NaN ended the whole overnight session."""

    def test_a_broken_run_is_recorded_and_the_session_goes_on(self, tmp_path, monkeypatch):
        s = _session(tmp_path)
        items = [{"task": {"id": f"t{i}"}, "arm": 1, "host": "claude", "rep": 1, "order": 1} for i in (1, 2)]

        def fake_run_one(s, item):
            if item["task"]["id"] == "t1":
                raise ValueError("could not convert string to float: 'abc'")
            return {**runner.error_row(s, item, RuntimeError("x")), "status": "correct", "error": ""}, []

        monkeypatch.setattr(runner, "run_one", fake_run_one)
        rows, _ = runner.run_items(s, items, lambda m: None)
        assert [r["status"] for r in rows] == ["harness_error", "correct"]
        assert rows[0]["wall_s"] == "" and rows[0]["total_tokens"] == ""  # blank, so medians skip it
        est = analyze.estimate([{**rows[0], "model": "m"}, _row("t1", 1, 1, model="m", wall_s=60, input_tokens=1,
                                                             cache_write_tokens=1, cache_read_tokens=1)], {})
        assert est["per_host"]["claude"]["runs"] == 1
        assert "ValueError" in (s.record_root / "t1-a1-claude-r1" / "harness_error.txt").read_text()
        assert (s.record_root / "runs.csv").read_text().count("\n") == 3

    def test_interrupt_keeps_the_rows_so_far(self, tmp_path, monkeypatch):
        s = _session(tmp_path)
        items = [{"task": {"id": f"t{i}"}, "arm": 1, "host": "claude", "rep": 1, "order": 1} for i in (1, 2)]
        seen = []

        def fake_run_one(s, item):
            seen.append(item["task"]["id"])
            if len(seen) == 2:
                raise KeyboardInterrupt
            return {**runner.error_row(s, item, RuntimeError("x")), "status": "correct"}, []

        monkeypatch.setattr(runner, "run_one", fake_run_one)
        rows, _ = runner.run_items(s, items, lambda m: None)
        assert [r["slot"] for r in rows] == ["t1-a1-claude-r1"]

    def test_workspace_is_archived_when_scoring_raises(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_WS", str(tmp_path / "wsroot"))
        s = _session(tmp_path)
        s.bags = {"b": FakeBag(write_bag(tmp_path / "b.mcap", {"/a": regular(5, 10**8)}))}
        s.expected_cache["tq"] = {}
        monkeypatch.setattr(runner, "_play_and_score", lambda *a: (_ for _ in ()).throw(OSError("disk full")))
        item = {"task": {"id": "tq", "bag": "b"}, "arm": 1, "host": "claude", "rep": 1, "order": 1}
        with pytest.raises(OSError):
            runner.run_one(s, item)
        assert os.listdir(tmp_path / "wsroot") == []
        assert (s.record_root / "tq-a1-claude-r1" / "ws" / "bags" / "robot_run.mcap").is_file()

    def test_checkers_grade_unreadable_agent_output_wrong(self, tmp_path):
        import pyarrow as pa
        import pyarrow.parquet as pq

        exp = {"rows": 2, "values": [0.1, 0.2]}
        spec = {"path": "s.parquet", "column": "linear_acceleration.?x"}
        pq.write_table(pa.table({"imu_linear_acceleration_x": ["0.1", "abc"]}), tmp_path / "s.parquet")
        assert checkers.check_parquet_sync("", exp, spec, tmp_path) == (False, "row 1: imu_linear_acceleration_x='abc' isn't a number")
        pq.write_table(pa.table({"imu_linear_acceleration_x": [[0.1], [0.2]]}), tmp_path / "s.parquet")
        assert not checkers.check_parquet_sync("", exp, spec, tmp_path)[0]
        info = {"frames": None, "fps": "ten", "features": {"cam": {"dtype": None}, "x": "not a dict"}}
        ok, why = checkers.judge_lerobot(info, {"frames": 50, "fps": 10}, {})
        assert not ok and "frames" in why and "fps" in why

    def test_markdown_cells_print_nan_and_inf(self):
        md = markdown_table([{"a": float("nan"), "b": float("inf"), "c": float("-inf")}], ["a", "b", "c"])
        assert md.splitlines()[-1] == "| nan | inf | -inf |"


class TestPublicResults:
    """DA-PR2-05: expected answers sat in the repo, readable while agents ran."""

    def test_publish_keeps_answers_in_the_local_record_only(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path / "home"))
        out, rec = tmp_path / "bench" / "rid", tmp_path / "home" / "runs" / "rid"
        out.mkdir(parents=True)
        (out / "run.json").write_text(json.dumps({"tasks": ["tq_n"]}))
        row = {**_row("tq_n", 2, 1), "status": "wrong", "correct": False, "answer": "n=4",
               "expected": '{"n": 3}', "check_detail": "n: 4 vs 3"}
        call = {**_call(row, 1, "topic_stats", {"topic": "/secret", "time_sec": 11.2}), "ok": True}
        runner.publish(out, rec, [row], [call], [N_TASK], {}, {})
        public = (out / "runs.csv").read_text() + (out / "calls.csv").read_text() + (out / "table.md").read_text()
        for secret in ("n=4", '"n": 3', "4 vs 3", "/secret", "11.2"):
            assert secret not in public, secret
        local = (rec / "runs.csv").read_text() + (rec / "calls.csv").read_text() + (rec / "table.md").read_text()
        assert "n=4" in local and "/secret" in local and "4 vs 3" in local
        rows, calls = analyze.load_results(out)
        assert rows[0]["answer"] == "n=4" and "/secret" in calls[0]["args"]

    def test_committed_results_carry_no_answer_columns(self):
        import csv

        for f in sorted((runner.RESULTS_DIR).glob("*/runs.csv")):
            header = next(csv.reader(f.open()))
            assert not set(header) & set(runner.SECRET_FIELDS), f
        for f in sorted((runner.RESULTS_DIR).glob("*/calls.csv")):
            assert "args" not in next(csv.reader(f.open())), f


class TestSessionLock:
    """DA-PR2-10: nothing stopped two sessions from running at once."""

    def test_second_session_exits_while_the_first_holds_the_lock(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path))
        with runner.session_lock("run"):
            with pytest.raises(SystemExit, match="must not overlap"):
                with runner.session_lock("rescore"):
                    pass
        assert not (tmp_path / runner.LOCK_FILE).exists()

    def test_a_dead_sessions_lock_is_taken_over(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path))
        p = subprocess.run([sys.executable, "-c", "import os; print(os.getpid())"], capture_output=True, text=True)
        (tmp_path / runner.LOCK_FILE).write_text(json.dumps({"pid": int(p.stdout), "what": "run"}))
        with runner.session_lock("run"):
            assert json.loads((tmp_path / runner.LOCK_FILE).read_text())["pid"] == os.getpid()


class TestEnvironmentRound1:
    """DA-PR2-06/07/11/15/17: what reaches the agent, and what must not."""

    def test_agent_env_pins_path_in_zdotdir_and_blocks_installs(self, tmp_path):
        w = arms.make_workspace({}, FakeBag(write_bag(tmp_path / "b.mcap", {"/a": regular(3, 10**8)})), 1, "claude",
                                arms.Envs(tmp_path / "shell", tmp_path / "res"), runner.REPO)
        env = arms.agent_env(1, w, arms.Envs(tmp_path / "shell", tmp_path / "res"), "claude")
        assert env["ZDOTDIR"] == str(w.zdotdir)
        assert (env["PIP_NO_INDEX"], env["UV_OFFLINE"], env["HF_HUB_OFFLINE"]) == ("1", "1", "1")
        line = f'export PATH="{tmp_path / "shell" / "bin"}:{arms.SYSTEM_PATH}"\n'
        for f in (".zshenv", ".zprofile", ".zshrc"):
            assert (w.zdotdir / f).read_text() == line, f

    @pytest.mark.skipif(not Path("/bin/zsh").exists(), reason="no zsh")
    def test_login_zsh_finds_the_arms_python_first(self, tmp_path, monkeypatch):
        """D6: macOS path_helper in /etc/zprofile reorders PATH; ZDOTDIR's .zprofile puts the venv back."""
        monkeypatch.setenv("AGENT_EVAL_WS", str(tmp_path / "wsroot"))
        venv = tmp_path / "shell"
        (venv / "bin").mkdir(parents=True)
        py = venv / "bin" / "python3"
        py.write_text("#!/bin/sh\n")
        py.chmod(0o755)
        envs = arms.Envs(venv, tmp_path / "res")
        w = arms.make_workspace({}, FakeBag(write_bag(tmp_path / "b.mcap", {"/a": regular(3, 10**8)})), 1,
                                "claude", envs, runner.REPO)
        env = arms.agent_env(1, w, envs, "claude")
        for flags in (["-c"], ["-l", "-c"]):
            p = subprocess.run(["/bin/zsh", *flags, "command -v python3"], env=env, capture_output=True, text=True,
                               cwd=w.ws)
            assert p.stdout.strip() == str(py), (flags, p.stdout, p.stderr)

    def test_claude_env_same_skills_and_per_call_limits(self, tmp_path):
        w = arms.Workspace(tmp_path / "ws", tmp_path / "home", tmp_path / "z", tmp_path / "b.mcap", None)
        env = arms.agent_env(3, w, None, "claude", timeout_sec=900)
        assert env["CLAUDE_CODE_DISABLE_BUNDLED_SKILLS"] == "1" and env["CLAUDE_CODE_DISABLE_CLAUDE_MDS"] == "1"
        assert env["BASH_DEFAULT_TIMEOUT_MS"] == env["BASH_MAX_TIMEOUT_MS"] == env["MCP_TOOL_TIMEOUT"] == "900000"
        assert arms.CLAUDE_TOOLS[1] == arms.CLAUDE_TOOLS[2] == arms.CLAUDE_TOOLS[3]
        limits = arms.per_call_limits(900, arms.HostSettings())
        assert limits["claude"]["bash_max_s"] == limits["claude"]["mcp_tool_s"] == limits["codex"]["mcp_tool_s"] == 900

    def test_skills_go_to_arms_2_and_3_only(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_WS", str(tmp_path / "wsroot"))
        bag = FakeBag(write_bag(tmp_path / "b.mcap", {"/a": regular(3, 10**8)}))
        names = arms.skill_names(runner.REPO)
        assert {"resurrector-triage", "resurrector-dataset", "resurrector-custom-messages"} <= set(names)
        w1 = arms.make_workspace({}, bag, 1, "claude", None, runner.REPO)
        assert not (w1.ws / ".claude").exists() and not (w1.ws / ".agents").exists()
        w2 = arms.make_workspace({}, bag, 2, "claude", None, runner.REPO)
        assert sorted(os.listdir(w2.ws / ".claude" / "skills")) == names
        w3 = arms.make_workspace({}, bag, 3, "codex", None, runner.REPO)
        assert sorted(os.listdir(w3.ws / ".agents" / "skills")) == names

    def test_archive_leaves_nothing_in_the_workspace_root(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_WS", str(tmp_path / "wsroot"))
        codex = tmp_path / "codex"
        codex.mkdir()
        (codex / "auth.json").write_text("{}")
        monkeypatch.setenv("CODEX_HOME", str(codex))
        bag = FakeBag(write_bag(tmp_path / "b.mcap", {"/a": regular(3, 10**8)}))
        w = arms.make_workspace({}, bag, 3, "codex", None, runner.REPO)
        assert (w.codex_home / "auth.json").is_symlink()
        assert arms.agent_env(3, w, None, "codex")["CODEX_HOME"] == str(w.codex_home)
        (w.ws / "answer" / "x.txt").write_text("x")
        arms.archive_workspace(w, tmp_path / "rec")
        assert os.listdir(tmp_path / "wsroot") == []
        assert (tmp_path / "rec" / "ws" / "answer" / "x.txt").is_file() and (tmp_path / "rec" / "home").is_dir()
        assert (codex / "auth.json").read_text() == "{}"  # the user's auth survives the cleanup

    def test_codex_command_switches_off_apps_plugins_browser_and_search(self, tmp_path):
        w = arms.Workspace(tmp_path / "ws", tmp_path / "home", tmp_path / "z", tmp_path / "b.mcap", None)
        envs = arms.Envs(tmp_path / "shell", tmp_path / "res")
        cmd = arms.codex_command("p", 3, w, envs, arms.HostSettings(codex_bin="codex-not-on-path"))
        off = {cmd[i + 1] for i, x in enumerate(cmd) if x == "--disable"}
        assert off == set(arms.CODEX_OFF) >= {"apps", "plugins", "remote_plugin", "browser_use", "computer_use",
                                               "image_generation"}
        assert 'web_search="disabled"' in cmd and "skills.bundled.enabled=false" in cmd
        assert "mcp_servers.resurrector.tool_timeout_sec=900" in cmd
        assert 'mcp_servers.resurrector.env={RESURRECTOR_HOME = "%s", RESURRECTOR_AGENT_LOG = "1", ' \
               'RESURRECTOR_TOOL_TIMEOUT = "900"}' % w.home in cmd

    def test_codex_features_and_prompt_input_parsing(self):
        text = "apps                stable  false\nplugins   stable   true\nweird line\nhooks  stable  true\n"
        assert arms.parse_codex_features(text) == {"apps": False, "plugins": True, "hooks": True}
        items = [{"type": "additional_tools", "tools": [{"type": "namespace", "name": "functions",
                                                         "tools": [{"name": "exec"}]}]},
                 {"role": "developer", "content": [{"text": "## Skills\n### Available skills\n"
                  "- resurrector-triage: Investigate a bag. (file: r0/resurrector-triage/SKILL.md)\n"
                  "- Pipes: not a skill\n<tools>\nDeferred tool namespaces:\n- mcp__resurrector: Reads bags.\n"}]}]
        info = arms.summarize_prompt_input(items)
        assert (info["tools"], info["skills"], info["namespaces"]) == (
            ["functions", "exec"], ["resurrector-triage"], ["mcp__resurrector"])
        assert transcript.codex_init_problems(info, 3, ["resurrector-triage"]) == []
        assert transcript.codex_init_problems(info, 2, ["resurrector-triage"]) == [
            "MCP servers ['mcp__resurrector'] != []"]
        apps = {**info, "skills": info["skills"] + ["imagegen"], "namespaces": ["mcp__codex_apps__github"]}
        p = transcript.codex_init_problems(apps, 3, ["resurrector-triage"])
        assert any("switches off are on" in x for x in p) and any("unexpected ['imagegen']" in x for x in p)
        assert transcript.codex_init_problems(None, 1, []) == ["no starting-state record (codex debug prompt-input)"]

    def test_instruction_files_above_the_workspace_stop_a_real_run(self, tmp_path, monkeypatch):
        """DA-PR2-17 / R3-15: a CLAUDE.md or AGENTS.md that would apply to every run."""
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path / "runs"))
        monkeypatch.setenv("AGENT_EVAL_WS", str(tmp_path / "a" / "ws"))
        assert arms.instruction_files() == []
        (tmp_path / "home" / ".claude").mkdir(parents=True)
        (tmp_path / "home" / ".claude" / "CLAUDE.md").write_text("x")
        (tmp_path / "a").mkdir(exist_ok=True)
        (tmp_path / "a" / "AGENTS.md").write_text("x")
        assert arms.instruction_files() == [tmp_path / "home" / ".claude" / "CLAUDE.md", tmp_path / "a" / "AGENTS.md"]

        def past_the_check():  # a broken check must fail here, not go on to start a real host
            pytest.fail("run_session went past the instruction-file check")

        monkeypatch.setattr(runner, "all_bags", past_the_check)
        with pytest.raises(SystemExit, match="AGENTS.md"):
            runner.run_session(set_name="pilot", task_ids=["t01"], arm_list=[1], reps=1, hosts=["claude"],
                               dry_run=False, hs=arms.HostSettings(), src=runner.REPO, out_root=tmp_path / "out")


class TestSourceStamp:
    """DA-PR2-13: --no-build-envs could grade one tree's install under another tree's commit."""

    def test_mismatch_is_reported(self, tmp_path):
        here = arms.source_info(runner.REPO)
        envs = arms.Envs(tmp_path / "s", tmp_path / "r", source=dict(here))
        assert arms.source_mismatch(envs, runner.REPO) == ""
        envs.source = {**here, "commit": "0" * 40}
        assert "was built from 000000000" in arms.source_mismatch(envs, runner.REPO)
        envs.source = {}
        assert "wasn't built by this harness" in arms.source_mismatch(envs, runner.REPO)

    def test_existing_envs_reads_the_stamp(self, tmp_path, monkeypatch):
        monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path))
        res, shell = arms.envs_dir() / "resurrector", arms.envs_dir() / "shell"
        for d in (res / "bin", shell / "bin"):
            d.mkdir(parents=True)
        (res / "bin" / "resurrector").write_text("#!/bin/sh\necho resurrector 9.9.9\n")
        (res / "bin" / "resurrector").chmod(0o755)
        (shell / "bin" / "python").write_text("")
        (res / arms.SOURCE_STAMP).write_text(json.dumps({"commit": "abc", "diff_sha": ""}))
        envs = arms.existing_envs()
        assert envs.resurrector_version == "resurrector 9.9.9" and envs.source["commit"] == "abc"


class TestCheckersRound1:
    """DA-PR2-08: tolerances passed wrong answers, a hedge passed, a thousands separator failed."""

    SPEC = {"fields": {"topic": {"kind": "exact"}, "n1": {"kind": "exact_int"}, "x": {"kind": "number", "abs": 0.01}}}
    EXP = {"topic": "/lidar/scan", "n1": 3734, "x": 7.2}

    def test_a_key_given_twice_with_different_values_fails(self):
        ok, why = checkers.check_fields("topic=/camera/rgb topic=/lidar/scan n1=3734 x=7.2", self.EXP, self.SPEC)
        assert not ok and "topic given twice" in why
        assert checkers.check_fields("topic=/lidar/scan topic=/lidar/scan n1=3734 x=7.2", self.EXP, self.SPEC)[0]

    def test_thousands_separators(self):
        assert checkers.check_fields("topic=/lidar/scan n1=3,734 x=7.2", self.EXP, self.SPEC)[0]
        assert checkers.parse_fields("n1=3,734,n2=225 a=1,2") == {"n1": "3,734", "n2": "225", "a": "1"}
        assert checkers._num("1,234,567.5") == 1234567.5 and checkers._num("0.5, 0.7") == 0.5

    def test_exact_strips_quotes(self):
        assert checkers.check_value('"/lidar/scan"', "/lidar/scan", {"kind": "exact"})[0]
        assert checkers.check_value("`/lidar/scan`", "/lidar/scan", {"kind": "exact"})[0]

    def test_fast_topic_times_fail_one_sample_off(self):
        """t02 (/joint_states at 100 Hz) and t08 (/livox/imu at 200 Hz)."""
        _, tasks = runner.load_tasks("pilot", ["t02", "t08"])
        t02, t08 = tasks
        exp02 = {"intervals": [[0.0, 0.19], [1.24, 1.62]]}
        late = json.dumps([[a, b + 0.01] for a, b in exp02["intervals"]])
        assert not checkers.check(t02, f"ANSWER: {late}", exp02, Path("."))[0]
        assert checkers.check(t02, "ANSWER: [[0.000001, 0.19], [1.24, 1.619999]]", exp02, Path("."))[0]
        exp08 = {"gap": 0.012497, "start": 336.632975}
        assert not checkers.check(t08, "ANSWER: gap=0.005 start=336.633", exp08, Path("."))[0]
        assert not checkers.check(t08, "ANSWER: gap=0.012497 start=336.627975", exp08, Path("."))[0]
        assert checkers.check(t08, "ANSWER: gap=0.0125 start=336.633", exp08, Path("."))[0]

    def test_gaps_are_strictly_longer_than_the_factor(self):
        import numpy as np

        ts = np.array([0, 10, 20, 30, 50], dtype=np.int64)  # median interval 10, one interval of exactly 2x
        assert list(truth._gaps(ts, 2.0)) == []
        assert list(truth._gaps(ts, 1.9)) == [3]


class TestCrosscheckRound1:
    """DA-PR2-12: the rosbags cross-check window didn't hold the real-bag answers."""

    def test_windows_sit_on_the_answer(self):
        assert truth.crosscheck_windows({"truth": {"fn": "largest_gap"}}, {"gap": 0.0125, "start": 336.63}) == [
            (335.63, 337.6425)]
        assert truth.crosscheck_windows({"truth": {"fn": "field_extrema"}}, {"t_max": 50.0, "t_min": 3.0}) == [
            (49.0, 51.0), (2.0, 4.0)]
        assert truth.crosscheck_windows({"truth": {"fn": "window_counts", "start": 5.0, "end": 12.5}}, {}) == [
            (5.0, 12.5)]

    def test_crosscheck_reads_the_answers_window_with_rosbags(self, tmp_path, monkeypatch):
        pytest.importorskip("rosbags")
        monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path / "home"))
        p = 10**8
        rows = regular(80, p, skip={60, 61}, x=lambda i: 9.0 if i == 70 else -4.0 if i == 30 else float(i % 5))
        path = write_bag(tmp_path / "b.mcap", {"/a": rows, "/b": regular(80, p)})

        class B:
            kind, msg_dir, problem = "real", None, ""

        B.path = path
        bags = {"b": B}
        gap = {"id": "tg", "bag": "b", "truth": {"fn": "largest_gap", "topic": "/a"}}
        out = truth.crosscheck(gap, bags)
        assert out["ok"] and out["rosbags_answer"] == {"gap": 0.3, "start": 5.9}
        assert out["windows_sec"] == [(4.9, 7.2)]
        ext = {"id": "te", "bag": "b", "truth": {"fn": "field_extrema", "topic": "/a", "field": "x"}}
        out = truth.crosscheck(ext, bags)
        assert out["ok"] and out["rosbags_answer"] == {"max": 9.0, "min": -4.0}
        cnt = {"id": "tc", "bag": "b", "truth": {"fn": "window_counts", "topics": ["/a", "/b"], "start": 5.0,
                                                  "end": 6.25}}
        out = truth.crosscheck(cnt, bags)
        assert out["ok"] and out["rosbags_answer"] == {"n1": 11, "n2": 13}


def test_table_header_says_when_the_tree_is_not_a_release(tmp_path):
    # Would catch (DA-E2E-32): pilot numbers from a pre-fix tree quoted as the release's. Tool
    # outputs change between commits (health_check's shape, export's payload note, hints).
    from bench.agent_eval import analyze, arms

    assert analyze.tree_note({"tag": "v0.10.0", "dirty": False}).startswith("Release tree")
    for git in ({"tag": "", "dirty": False}, {"tag": "v0.10.0", "dirty": True}, {}):
        assert analyze.tree_note(git).startswith("**Not a release build**"), git
    repo = tmp_path / "repo"
    repo.mkdir()
    run = lambda *a: subprocess.run(["git", "-C", str(repo), *a], check=True, capture_output=True)  # noqa: E731
    run("init", "-q")
    (repo / "f").write_text("x")
    run("add", "f")
    run("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "c")
    assert arms.source_info(repo)["tag"] == ""
    run("tag", "v9.9.9")
    assert arms.source_info(repo)["tag"] == "v9.9.9"
