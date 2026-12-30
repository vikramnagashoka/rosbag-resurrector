"""A repeated rule must not silently weaken a gate."""

from __future__ import annotations

import json

import pytest
from mcap_ros2.writer import Writer
from typer.testing import CliRunner

from resurrector import load_contract
from resurrector.agent import tools
from resurrector.cli.main import app
from resurrector.core.exceptions import ContractError


@pytest.mark.parametrize("ext", ["json", "yaml"])
@pytest.mark.parametrize("key, text", [
    ("topics", '{"topics": {"/brake": {}}, "topics": {"/speed": {}}}'),
    ("/speed", '{"topics": {"/speed": {"type": "bad"}, "/speed": {}}}'),
    ("rate_hz", '{"topics": {"/speed": {"rate_hz": {"min": 25}, "rate_hz": {}}}}'),
    ("min", r'{"topics": {"/speed": {"rate_hz": {"min": 25, "\u006din": 1}}}}'),
    ("min", '{"topics": {"/speed": {"rate_hz": {"min": 1, "min": 25}}}}'),
    ("version", '{"version": 1, "version": 1, "topics": {"/speed": {}}}'),
])
def test_repeated_contract_key_is_invalid_at_any_level(tmp_path, ext, key, text):
    path = tmp_path / f"gate.{ext}"
    path.write_text(text)
    with pytest.raises(ContractError) as error:
        load_contract(path)
    assert error.value.path == str(path)
    assert f"duplicate key {key!r}" in error.value.problem
    assert "\n" not in str(error.value)


def test_yaml_merge_defaults_and_aliases_can_be_reused(tmp_path):
    path = tmp_path / "gate.yml"
    path.write_text("_base: &base {min: 10, max: 50}\n"
                    "_fast: &fast {<<: *base, min: 25}\n"
                    "topics:\n"
                    "  /slow: {rate_hz: *base}\n"
                    "  /fast: {rate_hz: *fast}\n"
                    "  /faster: {rate_hz: {<<: *fast, min: 40}}\n")
    topics = load_contract(path).topics
    assert {name: rule.rate_limits() for name, rule in topics.items()} == {
        "/slow": (10, 50), "/fast": (25, 50), "/faster": (40, 50),
    }


@pytest.mark.parametrize("text, key", [
    ("_rate: &rate {min: 25, min: 1}\ntopics: {/speed: {rate_hz: {<<: *rate}}}", "min"),
    ("topics: {/speed: {rate_hz: {<<: {min: 25}, <<: {min: 1}}}}", "<<"),
    ("topics: {/speed: {rate_hz: {min: 25, !!value min: 1}}}", "min"),
    ("topics:\n  /speed: {type: bad}\n  '/speed': {}\n", "/speed"),
    ("_topic: &speed /speed\ntopics: {*speed : {type: bad}, /speed: {}}\n", "/speed"),
])
def test_yaml_repeated_keys_before_merge(tmp_path, text, key):
    path = tmp_path / "gate.yml"
    path.write_text(text)
    with pytest.raises(ContractError, match=f"duplicate key {key!r}"):
        load_contract(path)


@pytest.fixture
def recording(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    with Writer("run.mcap") as writer:
        schema = writer.register_msgdef("std_msgs/msg/Int32", "int32 data\n")
        for i in range(120):
            t = 1_780_000_000_000_000_001 + i * 100_000_000
            writer.write_message("/speed", schema, {"data": i}, log_time=t, publish_time=t)
    return "run.mcap"


@pytest.mark.parametrize("ext, text", [
    ("json", '{"topics": {"/speed": {"rate_hz": {"min": 25, "min": 1}}}}'),
    ("yaml", "topics:\n  /speed:\n    rate_hz:\n      min: 25\n      min: 1\n"),
])
def test_duplicate_limit_cannot_pass_a_slow_recording(recording, tmp_path, ext, text):
    path = tmp_path / f"gate.{ext}"
    path.write_text(text)
    args = {"path": recording, "contract": path.name}
    runner = CliRunner()
    check = runner.invoke(app, ["contract", "check", recording, "-c", path.name, "--fail-on-violation", "--json", "-"])
    assert check.exit_code == 2 and not check.stdout and "duplicate key 'min'" in check.stderr
    tool = runner.invoke(app, ["tool", "run_qc", "--args", json.dumps(args)])
    assert tool.exit_code == 1
    for result in [json.loads(tool.stdout), tools.call("run_qc", args)]:
        assert "passed" not in result
        assert result["error"]["code"] == "invalid_arguments"
        assert "duplicate key 'min'" in result["error"]["message"]


async def test_mcp_rejects_a_repeated_topic_map(recording, tmp_path):
    from mcp import Client

    from resurrector.agent.server import build_server

    path = tmp_path / "gate.json"
    path.write_text('{"topics": {"/brake": {}}, "topics": {"/speed": {}}}')
    async with Client(build_server(str(tmp_path / "out"))) as client:
        result = await client.call_tool("run_qc", {"path": str(tmp_path), "contract": path.name})
    assert result.is_error and result.structured_content["error"]["code"] == "invalid_arguments"
    assert "duplicate key 'topics'" in result.structured_content["error"]["message"]
