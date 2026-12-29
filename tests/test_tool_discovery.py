"""A generic client can discover a tool and safely replay its arguments."""

import asyncio
import json

import pytest
from mcap_ros2.writer import Writer
from mcp import Client
from typer.testing import CliRunner

from resurrector.agent import tools
from resurrector.agent.server import build_server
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
            w.write_message("/arm", encoder, {"data": i}, log_time=t, publish_time=t)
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


def over_mcp(name, args):
    async def go():
        async with Client(build_server("out")) as client:
            return (await client.call_tool(name, args)).structured_content
    return asyncio.run(go())


#: One valid call per tool, to change one argument of.
CALLS = {
    "bag_summary": {}, "compare_bags": {}, "find_bags": {}, "health_check": {}, "load_definitions": {},
    "run_qc": {"path": "wheel.mcap"}, "explain_window": {"start": 0, "end": 1}, "export": {"topics": ["/wheel"]},
    "find_events": {"topic": "/wheel", "where": "data > 3"}, "get_frame": {"topic": "/wheel", "time_sec": 1},
    "read_series": {"topic": "/wheel", "fields": ["data"]}, "topic_stats": {"topic": "/wheel"},
    "sync_topics": {"topics": ["/wheel", "/arm"]},
}
ARGUMENTS = [(name, arg) for name, spec in sorted(tools.REGISTRY.items()) for arg in tools.param_types(spec.fn)]


def by_every_route(name, arg, text):
    """The call with ``arg`` set to ``text``, as a flag, in --args, over MCP and from Python."""
    given = {"a": "wheel.mcap", "b": "wheel.mcap"} if name == "compare_bags" else {"bag": "wheel.mcap"}
    args = {**{k: v for k, v in given.items() if k in tools.param_types(tools.REGISTRY[name].fn)}, **CALLS[name]}
    args.pop(arg, None)
    runner = CliRunner()
    argv = ["tool", name, "--args"]
    yield "flag", json.loads(runner.invoke(app, [*argv, json.dumps(args), f"--{arg.replace('_', '-')}", text]).stdout)
    args[arg] = text
    yield "--args", json.loads(runner.invoke(app, [*argv, json.dumps(args)]).stdout)
    yield "mcp", over_mcp(name, args)
    yield "python", tools.call(name, args)


@pytest.mark.parametrize("name,arg", ARGUMENTS)
def test_text_that_reads_as_nothing_is_not_an_argument_left_out(name, arg, wheel):
    """`--topics null` exported every topic, `--anchor null` synced to another one, and
    `find_bags --path null` listed the default folder. `jq -r` prints null for a missing key."""
    for route, result in by_every_route(name, arg, "null"):
        if (name, arg) == ("find_bags", "query"):
            assert result["bags_total"] == 0, route  # a search for "null" (the temp folder is named after this test)
        else:
            assert result["error"]["code"] in ("not_found", "invalid_arguments", "bad_expression"), (route, result)
            if str not in (takes := tools.param_types(tools.REGISTRY[name].fn)[arg]) and list[str] not in takes:
                assert result["error"]["message"] == f"{arg} can't be null.", route
                assert "Give it a value" in result["error"]["hint"], route


@pytest.mark.parametrize("name,arg", [(n, a) for n, a in ARGUMENTS if a in ("topics", "fields")])
def test_a_list_sent_as_text_is_that_list(name, arg, wheel):
    """Some MCP hosts send lists as JSON text. sync_topics and read_series, where the list is required, refused it."""
    text = json.dumps(["data"] if arg == "fields" else ["/wheel", "/arm"])
    for route, result in by_every_route(name, arg, text):
        assert "error" not in result, (route, result)


@pytest.mark.parametrize("name,arg", [("health_check", "topics"), ("explain_window", "topics"), ("export", "topics"),
                                      ("topic_stats", "fields"), ("read_series", "fields"), ("sync_topics", "topics")])
def test_an_empty_list_is_not_everything(name, arg, wheel):
    for route, result in by_every_route(name, arg, "[]"):
        assert result["error"]["code"] == "invalid_arguments", (route, result)


def test_flags_make_one_list_and_keep_quotes(wheel):
    call = ["sync_topics", "--bag", wheel, "--topics", "/wheel", "--topics"]
    assert tool(*call, '["/arm"]')["topics"] == ["/wheel", "/arm"]
    assert """'"/arm"'""" in tool(*call, '"/arm"', code=1)["error"]["message"]
    assert tool("read_series", "--bag", wheel, "--topic", "/wheel", "--fields", "data", "--max-points",
                code=1)["error"]["message"] == "max_points can't be true."


@pytest.mark.parametrize("text,value", [
    ("2026", "2026"), ("true", "true"), ("[1]", "[1]"), ('"a"', '"a"')])
def test_text_is_kept_where_the_argument_takes_text(text, value):
    assert tools.from_text((str, type(None)), text) == value


@pytest.mark.parametrize("accepts,text,value", [
    ((float, str, type(None)), "7.5", 7.5), ((float, str, type(None)), "no limit", "no limit"),
    ((float, str, type(None)), "true", "true"), ((int,), "5", 5), ((int,), "5.5", 5.5), ((bool,), "false", False),
    ((bool,), "1", True), ((bool,), "maybe", "maybe"), ((list[str],), '["/a"]', ["/a"]), ((list[str], type(None)), '{"a": 1}', '{"a": 1}'),
    ((dict[str, object], type(None)), '{"a": null}', {"a": None}),
    pytest.param((dict[str, object],), "[" * 100_000, "[" * 100_000, id="nested too deep")])
def test_text_is_read_as_the_type_the_argument_takes(accepts, text, value):
    read = tools.from_text(accepts, text)
    assert read == value and type(read) is type(value)


def test_a_setting_repeated_inside_sync_is_refused_by_every_route(wheel):
    for route, result in by_every_route("export", "sync", '{"method":"nearest","method":"interpolate"}'):
        assert "sync: Repeated argument 'method'" in result["error"]["message"], (route, result)


def test_combine_distinct_flags_with_json_and_keep_a_one_item_list(wheel):
    data = tool("read_series", "--args", json.dumps({"bag": wheel}), "--topic", "/wheel",
                "--fields", "data", "--max-points", "100")
    assert data["columns"]["data"] == list(range(100))
