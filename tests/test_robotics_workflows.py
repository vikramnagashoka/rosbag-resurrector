"""Fresh ROS 2 recordings through real CLI and MCP processes. No model, ROS or datasets required."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from bench.agent_eval import REPO, arms, bags, checkers, fake_agent, runner, transcript, truth
from bench.agent_eval.robotics.recordings import write_arm_bag
from resurrector.agent import budget, tools
from tests.fixtures.console_script import write_console_script


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("AGENT_EVAL_HOME", str(tmp_path / "runs"))
    monkeypatch.setenv("AGENT_EVAL_WS", str(tmp_path / "workspaces"))


def _workspace(tmp_path, arm, task, bag):
    envs = arms.Envs(tmp_path / "unused", tmp_path / "venv")
    write_console_script(envs.resurrector / "bin")
    w = arms.make_workspace(task, bag, arm, "claude", envs, REPO)
    env = arms.agent_env(arm, w, envs, "claude")
    env.update(PYTHONPATH=str(REPO), RESURRECTOR_ALLOWED_ROOTS=str(tmp_path))
    return w, env, envs


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    return bags.build_robotics(tmp_path_factory.mktemp("recordings"))


@pytest.mark.parametrize("arm,surface", [(2, "cli"), (3, "mcp")])
@pytest.mark.parametrize("task", runner.load_tasks("robotics")[1], ids=lambda task: task["id"])
def test_robotics_task_end_to_end(tmp_path, generated, task, arm, surface):
    """Catch wrong tool selection, lost call records, fallback to another arm and wrong answers."""
    expected = truth.answer(task, generated, use_cache=False)
    w, env, envs = _workspace(tmp_path, arm, task, generated[task["bag"]])
    trace = tmp_path / "transcript.jsonl"
    fake_agent.run(task, arm, w, env, envs, trace, expected)
    log = transcript.read_call_log(w.call_log)
    assert [c["tool"] for c in log] == [p["tool"] for p in task["prescribed"]]
    assert all(c["surface"] == surface and c["ok"] and not c["truncated"] for c in log), log
    assert all(c["bytes"] <= budget.DEFAULT_MAX_BYTES for c in log)
    answer = transcript.parse_claude(trace).final_text
    ok, why = checkers.check(task, answer, expected, w.ws)
    assert ok, why


def test_wrist_sync_discriminates_ties_and_nanosecond_rounding(tmp_path, generated):
    task, = runner.load_tasks("robotics", ["t16"])[1]
    expected = truth.answer(task, generated, use_cache=False)
    # Derived by hand from the 0, 100, 200, 400, 600 ms joint samples.
    values = [2.75, -1.25, 0.125, -3.75, 1.5]
    assert expected == {"rows": len(values), "values": values}
    dest = tmp_path / task["check"]["path"]
    dest.parent.mkdir()
    for incorrect in (
        [values[0], values[0], *values[2:]],  # earlier sample in the tie
        [*values[:3], values[3], *values[3:]],  # accepted a 50 ms + 1 ns miss
        values[1:],  # excluded equality
        values[::-1],
    ):
        pq.write_table(pa.table({"imu_x": incorrect}), dest)
        assert not checkers.check(task, f"ANSWER: {len(incorrect)}", expected, tmp_path)[0]


@pytest.mark.parametrize("points", [120, 500])
def test_contact_requires_a_paired_sample(tmp_path, generated, points):
    task, = runner.load_tasks("robotics", ["t17"])[1]
    expected = truth.answer(task, generated, use_cache=False)
    path = tmp_path / "run.mcap"
    shutil.copyfile(generated["contact"].path, path)
    result = tools.call("read_series", {"bag": str(path), "topic": "/wrist/force", "max_points": points,
                                        "fields": ["wrench.force.z", "wrench.torque.y"]})
    assert result["kind"] == "minmax_envelope" and not result.get("truncated")
    cols = result["columns"]
    i = cols["wrench.force.z.min"].index(min(cols["wrench.force.z.min"]))
    for bound in ("t_start_sec", "t_end_sec"):
        assert abs(cols[bound][i] - expected["time"]) > task["check"]["fields"]["time"]["abs"]
    for suffix in (".min", ".max"):
        wrong = cols["wrench.torque.y" + suffix][i]
        answer = f"ANSWER: time={expected['time']} force={expected['force']} torque={wrong}"
        assert not checkers.check(task, answer, expected, tmp_path)[0]


@pytest.mark.parametrize("arm", [2, 3], ids=["cli", "mcp"])
def test_discover_compare_and_gate_a_fleet(tmp_path, arm):
    """The only contract failure is beyond the 50-bag preview. No bag has a QC error."""
    fleet = tmp_path / "fleet"
    fleet.mkdir()
    first, last = fleet / "00.mcap", fleet / "50.mcap"
    write_arm_bag(first)
    for i in range(1, 50):
        shutil.copyfile(first, fleet / f"{i:02}.mcap")
    write_arm_bag(last, include_imu=False)
    contract = tmp_path / "contract.json"
    contract.write_text(json.dumps({"version": 1, "topics": {"/imu/data": {"type": "sensor_msgs/msg/Imu"}}}))
    w, env, envs = _workspace(tmp_path, arm, {}, bags.Bag("arm", first, "fixture"))
    agent = fake_agent.FakeAgent({}, arm, w, env, envs)
    try:
        found = agent.call("find_bags", {"path": str(fleet), "query": "topic:/imu/data"})
        assert found["total"] == 50
        qc = agent.call("run_qc", {"path": str(fleet), "contract": str(contract)})
        assert qc["bags_total"] == 51 and qc["bags_truncated"] and qc["contract_results_truncated"]
        assert not qc["passed"] and qc["summary"]["n_errors"] == 0
        assert qc["summary"]["n_contract_checked"] == 51 and qc["summary"]["n_contract_failed"] == 1
        assert qc["contract_results"][0]["violations"][0]["code"] == "missing_topic"
        failed = qc["contract_results"][0]["bag_path"]
        assert Path(failed) == last
        diff = agent.call("compare_bags", {"a": found["bags"][0]["path"], "b": failed})
        assert diff["topics_removed"] == ["/imu/data"]
        assert len(json.dumps(qc)) <= budget.DEFAULT_MAX_BYTES
    finally:
        agent.close()


def test_gate_empty_healthy_and_late_corrupt_bags_with_small_budget(tmp_path, monkeypatch):
    fleet = tmp_path / "fleet"
    fleet.mkdir()
    args = {"path": str(fleet)}
    empty = tools.call("run_qc", args)
    assert not empty["passed"] and "No bags" in empty["hint"]
    first = fleet / "00.mcap"
    write_arm_bag(first)
    assert tools.call("run_qc", args)["passed"]  # warnings alone are allowed
    for i in range(1, 50):
        shutil.copyfile(first, fleet / f"{i:02}.mcap")
    (fleet / "50.mcap").write_bytes(first.read_bytes()[:20])
    monkeypatch.setenv(budget.MAX_BYTES_ENV, "2048")
    qc = tools.call("run_qc", args)
    assert not qc["passed"] and qc["summary"]["n_errors"] == 1
    assert qc["bags"][0]["issues"][0]["code"] == "bag_unreadable"
    assert qc["truncated"] and len(json.dumps(qc)) <= 2048


def test_budget_preserves_the_gate_when_even_one_preview_is_too_big(tmp_path, monkeypatch):
    fleet = tmp_path / ("long_" * 30)
    fleet.mkdir()
    write_arm_bag(fleet / "a.mcap")
    write_arm_bag(fleet / "b.mcap", include_imu=False)
    contract = tmp_path / "contract.json"
    contract.write_text(json.dumps({"version": 1, "topics": {"/imu/data": {"type": "sensor_msgs/msg/Imu"}}}))
    monkeypatch.setenv(budget.MAX_BYTES_ENV, "2048")
    qc = tools.call("run_qc", {"path": str(fleet), "contract": str(contract)})
    assert not qc["passed"] and qc["summary"]["n_contract_failed"] == 1
    assert qc["truncated"] and len(json.dumps(qc)) <= 2048
    assert qc["budget"]["trimmed"]["fleet_issues"]["kept"] == 0
