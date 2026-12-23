"""Counterexamples for the agent eval's answer checks and decision rules."""

import json
import subprocess
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

pytest.importorskip("yaml")

from bench.agent_eval import analyze, checkers, runner  # noqa: E402


def _task(prefix):
    _, (task,) = runner.load_tasks("all", [prefix])
    return task


@pytest.mark.parametrize("answer", [
    "n1=3,734/4000 n2=225",
    "n1=3,734 n2=225.000000000000001",
    "n1=3,734 n2=225,26",
    "n1=3,734 n2=225-230",
    "n1=3734 n2=225 or 226",
    "n1=3734 n2=225, 226",
    'n1=3734 n2="225"/4000',
])
def test_message_counts_require_one_exact_integer(answer):
    spec = _task("t10")["check"]
    assert not checkers.check_fields(answer, {"n1": 3734, "n2": 225}, spec)[0]


def test_fields_preserve_valid_grouping_sign_exponent_and_quotes():
    spec = {"fields": {"n": {"kind": "exact_int"}, "x": {"kind": "number"}}}
    expected = {"n": 3734, "x": -0.25}
    assert checkers.check_fields('n=3,734,x="-2.5e-1"', expected, spec)[0]
    assert not checkers.check_fields("n=3734 x=~-0.25?", expected, spec)[0]


@pytest.mark.parametrize("answer", [
    "[[2, 3], [0, 1]]",
    "[[false, true], [2, 3]]",
    '[["0", "1"], [2, 3]]',
    "[[0, 1], [2, 1e999]]",
    pytest.param("[[0, 1], [2, " + "9" * 400 + "]]", id="oversized-number"),
])
def test_speed_intervals_must_be_ordered_finite_json_numbers(answer):
    spec = _task("t02")["check"]
    assert not checkers.check_intervals(answer, {"intervals": [[0, 1], [2, 3]]}, spec)[0]


def test_parquet_answer_agrees_with_file(tmp_path):
    task = _task("t05")
    expected = {"rows": 2, "values": [100.0, 100.1]}
    (tmp_path / "answer").mkdir()
    table = pa.table({"imu_data__linear_acceleration.x": expected["values"]})
    pq.write_table(table, tmp_path / task["check"]["path"])
    assert checkers.check(task, "ANSWER: 2", expected, tmp_path)[0]
    for answer in (None, "ANSWER: 999", "ANSWER: 2 or 3"):
        assert not checkers.check(task, answer, expected, tmp_path)[0]


def test_wrist_sync_requires_the_named_numeric_column(tmp_path):
    task = _task("t16")
    expected = {"rows": 2, "values": [1, 0]}
    path = tmp_path / task["check"]["path"]
    path.parent.mkdir()
    for name, values in [
        ("imu_x", ["1", "0"]), ("imu_x", [True, False]), ("imu_x", [[1], [0]]),
        ("IMU_X", [1, 0]), ("other_imu_x", [1, 0]),
    ]:
        pq.write_table(pa.table({name: values}), path)
        assert not checkers.check(task, "ANSWER: 2", expected, tmp_path)[0], (name, values)
    pq.write_table(pa.table({"imu_x": [1.0, 0.0]}), path)
    assert checkers.check(task, "ANSWER: 2", expected, tmp_path)[0]


def test_lerobot_answer_matches_actual_frames_even_when_endpoint_is_optional(tmp_path, monkeypatch):
    task = _task("t06")
    (tmp_path / task["check"]["path"]).mkdir(parents=True)
    expected = {"frames": 50, "fps": 10}
    info = {"frames": 51, "fps": 10, "features": {
        "observation.images.rgb": {"dtype": "video"}, "observation.state": {"dtype": "float32"}}}
    monkeypatch.setattr(checkers, "probe_lerobot", lambda root, python: info)
    assert checkers.check(task, "ANSWER: 51", expected, tmp_path, "python")[0]
    assert not checkers.check(task, "ANSWER: 50", expected, tmp_path, "python")[0]
    del info["fps"]
    assert not checkers.check(task, "ANSWER: 51", expected, tmp_path, "python")[0]


def test_lerobot_requires_fps():
    info = {"frames": 50, "features": {
        "observation.images.rgb": {"dtype": "video"}, "observation.state": {"dtype": "float32"}}}
    ok, reason = checkers.judge_lerobot(info, {"frames": 50, "fps": 10}, {})
    assert not ok and "fps" in reason


def test_lerobot_probe_uses_fresh_offline_cache_outside_dataset(tmp_path, monkeypatch):
    caches = []

    def load(cmd, *, env, **kwargs):
        cache = Path(env["HF_HOME"])
        assert env["HF_HUB_OFFLINE"] == "1"
        assert cache.is_dir() and not cache.is_relative_to(tmp_path)
        (cache / "datasets.lock").touch(exist_ok=False)
        caches.append(cache)
        return subprocess.CompletedProcess(cmd, 0, '{"frames": 50}', "")

    monkeypatch.setattr(checkers.subprocess, "run", load)
    for _ in range(2):
        assert checkers.probe_lerobot(tmp_path, "python") == {"frames": 50}
    assert len(set(caches)) == 2 and not any(path.exists() for path in caches)


def _window_votes(wrong_runs, arg, value):
    task = _task("t10")
    rows, calls = [], []
    for arm in (2, 3):
        for rep in (1, 2, 3):
            slot = f"a{arm}-r{rep}"
            rows.append({"task": task["id"], "arm": arm, "slot": slot})
            for seq, prescription in enumerate(task["prescribed"], 1):
                args = prescription["args"].copy()
                if rep <= wrong_runs and prescription["tool"] == "topic_stats" and (arg != "topic" or seq == 3):
                    args[arg] = value
                calls.append({"slot": slot, "tool": prescription["tool"], "seq": seq, "args": json.dumps(args)})
    return analyze.rule_args(rows, calls, [task])


def test_both_topics_in_one_run_count_once_per_disagreement():
    # Both t10 calls using the same wrong start in one run is 1/3, not 2/3.
    assert not _window_votes(1, "start", 0)["fires"]
    result = _window_votes(2, "start", 0)
    assert result["fires"]
    assert result["candidates"][0]["runs"] == {"2": "2/3", "3": "2/3"}


def test_topic_suffix_does_not_count_as_same_ros_topic():
    # A bag path can be relative, but /compressed is not a relative topic.
    result = _window_votes(2, "topic", "/compressed")
    assert result["fires"] and result["candidates"][0]["arg"] == "topic"


@pytest.mark.parametrize("problem", [
    {"status": "host_error"}, {"status": "harness_error"}, {"isolation_problems": "MCP in arm 2"},
    {"init_problems": "unexpected plugin"}, {"leak_suspects": "truth.py"},
])
def test_flagged_runs_keep_raw_totals_but_cannot_drive_decisions(tmp_path, problem):
    task = _task("t03")
    rows, calls = [], []
    for arm in (2, 3):
        row = dict.fromkeys(runner.RUN_FIELDS, "")
        row.update(host="claude", arm=arm, task=task["id"], slot=f"arm-{arm}", status="correct",
                   correct=True, registry_calls=20)
        row.update(problem)
        rows.append(row)
        calls.append({"slot": row["slot"], "arm": arm, "seq": 1, "tool": "read_series", "truncated": True})
    report = analyze.write_report(tmp_path, rows, calls, [task], {})
    assert [r["runs"] for r in analyze.by_arm(rows)] == [1, 1]
    assert "Excluded 2" in report
    assert not any(rule["fires"] for rule in json.loads((tmp_path / "decisions.json").read_text()))


def test_filtering_invalid_runs_cannot_lower_two_thirds_threshold():
    task = _task("t05")
    rows, calls = [], []
    for arm in (2, 3):
        for rep in range(4):
            slot = f"a{arm}-r{rep}"
            rows.append({"task": task["id"], "arm": arm, "slot": slot, "status": "correct",
                         "init_problems": "bad setup" if rep >= 2 else ""})
            for seq in (1, 2):
                calls.append({"slot": slot, "arm": arm, "seq": seq, "tool": "sync_topics",
                              "args": {"tolerance_ms": 100}})
    # Two valid runs out of four, even though the two flagged runs did the same thing.
    rules = analyze.decision_rules(rows, calls, [task])
    assert not any(rule["fires"] for rule in rules)
    assert rules[0]["arms"]["2"]["tasks"][task["id"]]["hits"] == 2
    assert rules[0]["arms"]["2"]["tasks"][task["id"]]["runs"] == 4
    # A third valid run reaches two thirds and is enough for both rules.
    for row in rows:
        if row["slot"].endswith("r2"):
            row["init_problems"] = ""
    merge, _, _, args = analyze.decision_rules(rows, calls, [task])
    assert merge["fires"] and args["fires"]
