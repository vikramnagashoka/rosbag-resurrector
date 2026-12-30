"""Validate agent selections before they can ask a question, expand or write."""

import json

import pytest
from mcp import Client
from mcp_types import ElicitResult

from resurrector.agent import budget, tools
from resurrector.agent.server import ELICIT_ENV, build_server
from resurrector.ingest import custom_decoders
from resurrector.ingest.parser import unregister_decoder
from tests.fixtures.undecodable_bag import GIZMO_TYPE, write_msg_folder, write_undecodable_bag


@pytest.fixture
def bag(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "out"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    for var in (ELICIT_ENV, custom_decoders.ENV_VAR, tools.TOOL_TIMEOUT_ENV, tools.AGENT_LOG_ENV, budget.MAX_BYTES_ENV):
        monkeypatch.delenv(var, raising=False)
    custom_decoders._reset_for_tests()
    yield str(write_undecodable_bag(tmp_path / "run.mcap"))
    custom_decoders._reset_for_tests()
    unregister_decoder(GIZMO_TYPE)


@pytest.mark.parametrize("mode", ["legacy", "auto"])
@pytest.mark.parametrize("empty", [[], "[]", [""], '["x", ""]'])
async def test_empty_fields_do_not_prompt_or_store_definitions(bag, tmp_path, mode, empty):
    src = write_msg_folder(tmp_path / "src")
    asked = []

    async def answer(ctx, params):
        asked.append(params)
        return ElicitResult(action="accept", content={"choice": "load_definitions", "path": str(src)})

    args = {"bag": bag, "topic": "/gizmo"}
    recorded = tmp_path / "home" / "decoders.json"
    async with Client(build_server(), mode=mode, elicitation_callback=answer) as client:
        result = await client.call_tool("read_series", {**args, "fields": empty})
        assert result.is_error and result.structured_content["error"]["code"] == "invalid_arguments"
        assert not asked and not recorded.exists()
        # A valid list sent as text still loads the type and reads the samples.
        result = await client.call_tool("read_series", {**args, "fields": '["x"]'})
        assert len(asked) == 1 and recorded.is_file()
        assert result.structured_content["columns"]["x"][:3] == [0, 0.25, 0.5]


@pytest.mark.parametrize("make", [tuple, set, iter])
@pytest.mark.parametrize("name,argument,args", [
    ("health_check", "topics", {}), ("explain_window", "topics", {"start": 0, "end": 1}),
    ("topic_stats", "fields", {"topic": "/widget"}), ("export", "topics", {}),
    ("read_series", "fields", {"topic": "/gizmo"}), ("sync_topics", "topics", {}),
])
def test_python_empty_selection_stays_empty_after_coercion(bag, tmp_path, make, name, argument, args):
    result = tools.call(name, {"bag": bag, argument: make([]), **args})
    assert result.get("error", {}).get("code") == "invalid_arguments"
    assert argument in result["error"]["message"]
    assert not (tmp_path / "out").exists()


def test_python_iterator_is_consumed_once(bag):
    result = tools.call("read_series", {"bag": bag, "topic": "/widget", "fields": iter(["y"])})
    assert result["columns"]["y"][:3] == [0, -0.25, -0.5]


def test_replay_uses_decoded_topic_names(bag):
    args = {"bag": bag.encode(), "topics": [b"/widget", b"/gizmo"], "format": b"parquet",
            "skip_undecodable": b"false", "sync": {b"anchor": "/widget"}}
    follow = tools.call("export", args)["error"]["follow_up"]["health_only"]
    assert json.loads(json.dumps(follow)) == {
        "tool": "export",
        "args": {"bag": bag, "topics": ["/widget", "/gizmo"], "format": "parquet",
                 "skip_undecodable": True, "sync": {"anchor": "/widget"}},
    }


def test_logging_a_rejected_input_does_not_break_the_response(bag, tmp_path, monkeypatch):
    monkeypatch.setenv(tools.AGENT_LOG_ENV, "1")
    recursive = []
    recursive.append(recursive)
    for invalid in (recursive, {b"key": True}):
        got = tools.call("health_check", {"bag": bag, "topics": invalid})
        assert got["error"]["code"] == "invalid_arguments"
        logs = (tmp_path / "home" / "agent_calls.jsonl").read_text().splitlines()
        assert json.loads(logs[-1])["code"] == "invalid_arguments"


@pytest.mark.parametrize("contract", [b"", bytearray()])
def test_empty_contract_bytes_cannot_disable_the_check(bag, contract):
    result = tools.call("run_qc", {"path": bag, "contract": contract})
    assert result.get("error", {}).get("code") == "invalid_arguments"
    assert "contract" in result["error"]["message"]


@pytest.mark.parametrize("sync", [{"tolerence_ms": None}, '{"tolerence_ms": null}'])
def test_unknown_sync_setting_cannot_hide_behind_null(bag, tmp_path, sync):
    args = {"bag": bag, "topics": ["/widget"]}
    result = tools.call("export", {**args, "sync": sync})
    assert result.get("error", {}).get("code") == "invalid_arguments"
    assert "tolerence_ms" in result["error"]["message"]
    assert not (tmp_path / "out").exists()
    valid = {"tolerance_ms": None}
    result = tools.call("export", {**args, "sync": json.dumps(valid) if isinstance(sync, str) else valid})
    assert "error" not in result, result
