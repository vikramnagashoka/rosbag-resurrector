"""Agent retries and pagination keep the numbers given by the caller."""

import json
import os
import struct
import sys
from pathlib import Path

import polars as pl
import pytest
from mcap.writer import Writer
from mcp import Client
from mcp.client.stdio import StdioServerParameters, stdio_client
from typer.testing import CliRunner

from resurrector.agent import tools
from resurrector.cli.main import app


@pytest.fixture
def drive(tmp_path, monkeypatch):
    """Feedback is 100 ms late. A 50 ms default applied by mistake loses every measurement."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PYTHONPATH", str(Path(tools.__file__).resolve().parents[2]), prepend=os.pathsep)
    for key in ("RESURRECTOR_DECODERS", "RESURRECTOR_TOOL_TIMEOUT", "RESURRECTOR_AGENT_MAX_BYTES", "RESURRECTOR_ELICIT"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_AGENT_LOG", "1")
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "out"))
    path = tmp_path / "drive.mcap"
    with path.open("wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        known = w.register_schema("std_msgs/msg/Int32", "ros2msg", b"int32 data\n")
        unknown = w.register_schema("pump/msg/Amps", "ros2idl",
                                    b"module pump { module msg { struct Amps { long current; }; }; };")
        channels = [w.register_channel(name, "cdr", schema) for name, schema in
                    [("/command", known), ("/measured", known), ("/current", unknown)]]
        for i in range(20):
            for channel, lag, value in zip(channels, [0, 100_000_000, 110_000_000], [i, i + 100, i + 200]):
                t = 1_802_000_000_001_234_567 + i * 500_000_000 + lag
                w.add_message(channel, t, struct.pack("<4si", b"\x00\x01\x00\x00", value), t)
        w.finish()
    return str(path)


def strict_json(text):
    def invalid(value):
        pytest.fail(f"Non-JSON number in tool result or log: {value}")

    return json.loads(text, parse_constant=invalid)


def log_entries():
    return [strict_json(s) for s in Path("state/agent_calls.jsonl").read_text().splitlines()]


@pytest.mark.parametrize("value,expected", [
    ("0.99999999999999999", None), ("1e-400", None), ("9007199254740993.0", 2**53 + 1), ("1e1", 10),
])
def test_integer_text_never_rounds_to_a_different_page(drive, value, expected):
    args = {"bag": drive, "offset": value}
    raw_number = '{"bag":' + json.dumps(drive) + ',"offset":' + value + '}'
    for flags in (["--bag", drive, "--offset", value], ["--args", json.dumps(args)], ["--args", raw_number]):
        p = CliRunner().invoke(app, ["tool", "bag_summary", *flags])
        data = strict_json(p.stdout)
        if expected is None:
            assert p.exit_code == 1 and data["error"]["code"] == "invalid_arguments"
        else:
            assert p.exit_code == 0 and data["offset"] == expected
        assert tools.call("bag_summary", args) == data


def test_numeric_json_stays_numeric_outside_integer_fields(drive):
    # Re-reading an offset must not turn numbers elsewhere into path strings.
    p = CliRunner().invoke(app, ["tool", "bag_summary", "--args", '{"bag":1.5,"offset":1.0}'])
    assert strict_json(p.stdout)["error"]["code"] == "invalid_arguments"


@pytest.mark.parametrize("kind", ["flag", "args", "python"])
def test_tolerance_can_be_replayed_from_strict_json(drive, kind):
    args = {"bag": drive, "topics": ["/command", "/measured", "/current"], "anchor": "/command"}
    for tolerance in ("Infinity", "1e999"):
        payload = {**args, "tolerance_ms": tolerance}
        if kind == "python":
            data = tools.call("sync_topics", payload)
            json.dumps(data, allow_nan=False)
        else:
            flags = (["--args", json.dumps(args), "--tolerance-ms", tolerance] if kind == "flag" else
                     ["--args", json.dumps(payload)])
            p = CliRunner().invoke(app, ["tool", "sync_topics", *flags])
            assert p.exit_code == 1
            data = strict_json(p.stdout)
        follow = data["error"]["follow_up"]["health_only"]
        assert follow["args"]["tolerance_ms"] == "no limit"
        assert log_entries()[-1]["args"]["tolerance_ms"] == "no limit"


@pytest.mark.parametrize("sync", ['{"tolerance_ms":1e999}', {"tolerance_ms": float("inf")}])
def test_nested_export_settings_are_json_safe(drive, sync):
    args = dict(bag=drive, topics=["/command", "/measured", "/current"], sync=sync)
    retry = tools.call("export", args)["error"]["follow_up"]["health_only"]
    assert retry["args"]["sync"]["tolerance_ms"] == "no limit"
    assert log_entries()[-1]["args"]["sync"] == retry["args"]["sync"]
    if isinstance(sync, dict):
        assert sync["tolerance_ms"] == float("inf")  # don't mutate the caller's object


@pytest.mark.parametrize("value", [float("nan"), "-Infinity", "-1e999"])
def test_rejected_tolerance_still_leaves_a_readable_log(drive, value):
    args = dict(bag=drive, topics=["/command", "/measured"])
    for tool, setting in [("sync_topics", {"tolerance_ms": value}), ("export", {"sync": {"tolerance_ms": value}})]:
        data = tools.call(tool, {**args, **setting})
        assert data["error"]["code"] == "invalid_arguments"
        assert log_entries()[-1]["code"] == "invalid_arguments"


async def test_stdio_decoder_follow_up_preserves_alignment(drive):
    params = StdioServerParameters(command=sys.executable, args=["-m", "resurrector", "mcp"], env=dict(os.environ))
    async with Client(stdio_client(params)) as client:
        for value, matches in [("no limit", 20), (100, 20), (99.999, 0), ("Infinity", 20), ("1e999", 20)]:
            args = dict(bag=drive, topics=["/command", "/measured", "/current"], anchor="/command",
                        tolerance_ms=value)
            response = await client.call_tool("sync_topics", args)
            retry = response.structured_content["error"]["follow_up"]["health_only"]
            saved = (await client.call_tool(retry["tool"], retry["args"])).structured_content
            table = pl.read_parquet(saved["path"])
            assert table.height == 20
            values = table["measured__data"].drop_nulls().drop_nans()
            assert values.to_list() == list(range(100, 100 + matches)), value
            assert strict_json(response.content[0].text) == response.structured_content
        for value in ("9007199254740993.0", "0.99999999999999999"):
            response = await client.call_tool("bag_summary", {"bag": drive, "offset": value})
            if value.startswith("9"):
                assert response.structured_content["offset"] == 2**53 + 1
            else:
                assert response.structured_content["error"]["code"] == "invalid_arguments"
    assert log_entries()
