"""A generic client can discover a tool and safely replay its arguments."""

import json

import pytest
from mcap_ros2.writer import Writer
from typer.testing import CliRunner

from resurrector.agent import tools
from resurrector.cli.main import app


def tool(*argv, code=0):
    r = CliRunner().invoke(app, ["tool", *argv])
    assert r.exit_code == code, r.output[:400]
    return json.loads(r.stdout)


@pytest.fixture
def wheel(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    with Writer("wheel.mcap") as w:
        encoder = w.register_msgdef("std_msgs/msg/Int32", "int32 data\n")
        for i in range(100):
            t = 1_780_000_000_000_000_123 + i * 100_000_000
            w.write_message("/wheel", encoder, {"data": i}, log_time=t, publish_time=t)
    return "wheel.mcap"


def test_describe_is_a_machine_readable_call_signature():
    for entry in tool("--list")["tools"]:
        name = entry["name"]
        desc = tool(name, "--describe")
        schema = desc["inputSchema"]
        assert schema["additionalProperties"] is False and schema["type"] == "object"
        assert set(schema["properties"]) == {p["name"] for p in desc["arguments"]}
        assert set(schema.get("required", [])) == {p["name"] for p in desc["arguments"] if p["required"]}
        assert desc["read_only"] == entry["read_only"] and desc["long_running"] == entry["long_running"]
    topics = tool("sync_topics", "--describe")["inputSchema"]["properties"]["topics"]
    assert topics["type"] == "array" and topics["items"]["type"] == "string"


@pytest.mark.parametrize("args,code", [
    (["typo", "--describe"], "not_found"), (["--describe"], "invalid_arguments"),
    (["find_bags", "--args", ""], "invalid_arguments"),
    (["export", "--sync", "[" * 2000 + "]" * 2000], "invalid_arguments"),
    (["export", "--sync", '{"method":"nearest","method":"interpolate"}'], "invalid_arguments"),
    (["find_bags", "--args", '{"query":"trial"}', "--args", "{}"], "invalid_arguments"),
    (["find_bags", "--args", '{"limit":1,"limit":200}'], "invalid_arguments"),
    (["find_bags", "--args", '{"query":"trial"}', "--query", "production"], "invalid_arguments"),
    (["export", "--args", '{"bag":"a","sync":{"method":"nearest","method":"interpolate"}}'], "invalid_arguments"),
])
def test_bad_invocations_are_json_and_cannot_silently_replace_settings(args, code, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    error = tool(*args, code=1)["error"]
    assert error["code"] == code and error["hint"]
    assert not (tmp_path / "resurrector_out").exists()


def test_bad_tool_flags_do_not_exceed_the_result_budget(monkeypatch):
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", "2048")
    r = CliRunner().invoke(app, ["tool", "bag_summary", "x" * 27000])
    assert r.exit_code == 1 and len(r.stdout.rstrip().encode()) <= 2048
    assert json.loads(r.stdout)["error"]["code"] == "invalid_arguments"


def test_contract_path_named_null_does_not_turn_off_the_gate(wheel, tmp_path):
    (tmp_path / "null").write_text('{"version":1,"topics":{"/brake":{"type":"std_msgs/msg/Int32"}}}')
    args = {"path": wheel, "contract": "null"}
    assert tool("run_qc", "--path", wheel)["passed"]
    assert not tool("run_qc", "--path", wheel, "--contract", "null")["passed"]
    assert not tool("run_qc", "--args", json.dumps(args))["passed"]
    assert not tools.call("run_qc", args)["passed"]
    assert tool("run_qc", "--args", '{"contract":null}', "--path", wheel)["passed"]


def test_combine_distinct_flags_with_json_and_keep_a_one_item_list(wheel):
    data = tool("read_series", "--args", json.dumps({"bag": wheel}), "--topic", "/wheel",
                "--fields", "data", "--max-points", "100")
    assert data["columns"]["data"] == list(range(100))
