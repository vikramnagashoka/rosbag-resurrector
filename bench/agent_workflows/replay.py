"""Black-box checks for a host using shell JSON or an MCP subprocess.

Run with pytest. Only the generator knows the expected recordings. The
client uses the target interpreter and never imports the application.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import subprocess
import sys
from contextlib import asynccontextmanager
from pathlib import Path

import polars as pl
import pytest
from mcp import Client
from mcp.client.stdio import StdioServerParameters, stdio_client
from PIL import Image
from polars.testing import assert_frame_equal
from recordings import T0, make

NAMES = {"find_bags", "bag_summary", "health_check", "topic_stats", "read_series",
         "find_events", "explain_window", "get_frame", "sync_topics", "export",
         "compare_bags", "run_qc", "load_definitions"}
WRITES = {"get_frame", "sync_topics", "export", "load_definitions"}
CLI = [sys.executable, "-m", "resurrector"]


@pytest.fixture
def line(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    make(root)
    monkeypatch.chdir(root)
    for key, path in {"HOME": root, "RESURRECTOR_HOME": root / "cache", "RESURRECTOR_OUT": root / "out",
                      "RESURRECTOR_ALLOWED_ROOTS": root}.items():
        monkeypatch.setenv(key, str(path))
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", "24576")
    return root


def shell(*args):
    process = subprocess.run([*CLI, "tool", *args], text=True, capture_output=True, timeout=60)
    assert process.stdout, process.stderr[-500:]
    result = json.loads(process.stdout)
    assert process.returncode == (1 if "error" in result else 0), result
    return result


@asynccontextmanager
async def session():
    params = StdioServerParameters(command=CLI[0], args=[*CLI[1:], "mcp"], env=dict(os.environ))
    async with Client(stdio_client(params)) as client:
        yield client


def test_discovery(line):
    async def discover():
        async with session() as client:
            return {t.name: t for t in (await client.list_tools()).tools}

    mcp = asyncio.run(discover())
    registry = {entry["name"]: entry for entry in shell("--list")["tools"]}
    assert set(mcp) == set(registry) == NAMES
    for name in sorted(NAMES):
        info = shell(name, "--describe")
        assert registry[name]["read_only"] == mcp[name].annotations.read_only_hint == (name not in WRITES)
        schema = dict(mcp[name].input_schema)
        schema.pop("title", None)
        assert info["inputSchema"] == schema, name


async def mission(root, client):
    async def call(name, *, error=None, **args):
        if client is None:
            result = shell(name, "--args", json.dumps(args))
        else:
            reply = await client.call_tool(name, args)
            result = reply.structured_content
            assert result == json.loads(reply.content[0].text)
            assert reply.is_error == ("error" in result)
            if name == "get_frame" and not reply.is_error:
                assert base64.b64decode(reply.content[1].data) == Path(result["path"]).read_bytes()
        assert len(json.dumps(result).encode()) <= 24576, name
        assert result.get("error", {}).get("code") == error, result
        if "path" in result and name in WRITES - {"load_definitions"}:
            assert Path(result["path"]).resolve().is_relative_to(root / "out")
        return result

    # Gate a folder. A successful tool call may still report failed quality.
    runs = str(root / "line A")
    files = await call("find_bags", path=runs, query="topic:/drive/speed")
    qc = await call("run_qc", path=runs, contract=str(root / "gate.json"))
    assert not qc["passed"] and len(qc["bags"]) == 2
    assert {b["path"] for b in files["bags"]} == {b["bag_path"] for b in qc["bags"]}
    [good] = [b["bag_path"] for b in qc["bags"] if b["passed"]]
    [bad] = [b["bag_path"] for b in qc["bags"] if not b["passed"]]
    assert Path(good).name == "run 14.mcap" and Path(bad).name == "run 15.mcap"
    summary = await call("bag_summary", bag=good)
    assert summary["start_ns"] == T0 and summary["message_count"] == 520
    health = await call("health_check", bag=bad)
    assert any(i["topic"] == "/drive/speed" and i["severity"] == "error" for i in health["issues"])
    diff = await call("compare_bags", a=good, b=bad)
    assert diff["message_count_a"] - diff["message_count_b"] == 41

    # A healthy recording can contain a physical anomaly. Use the discovered
    # event to select a frame and query a half-open interval around the event.
    event_query = dict(bag=good, topic="/drive/speed", where="data > 0 and data < 0.25")
    [event] = (await call("find_events", **event_query))["events"]
    assert (event["start_sec"], event["end_sec"], event["messages"]) == (2.158, 2.558, 9)
    window = dict(bag=good, start=event["start_sec"], end=event["end_sec"] + .001)
    active = await call("explain_window", **window)
    assert "/drive/speed" in {t["topic"] for t in active["active_topics"]}
    values = await call("read_series", **window, topic="/drive/speed", fields=["data"])
    assert values["kind"] == "samples" and values["t0_ns"] == T0
    assert values["columns"]["data"] == [0.125] * 9
    stats = await call("topic_stats", bag=good, topic="/encoder")
    assert stats["fields"]["data"]["max"] == 2**60 + 159
    frame = await call("get_frame", bag=good, topic="/cam/front", time_sec=event["start_sec"])
    assert frame["frame_ns"] == T0 + 2_200_000_000 and frame["offset_ms"] == 42
    with Image.open(frame["path"]) as image:
        r, g, b = image.getpixel((0, 0))
        assert r > 200 and max(g, b) < 35

    # Do not infer alignment from a five-row preview. Check the training
    # artifact itself and repeat with a threshold just under the delivery lag.
    selection = dict(bag=good, topics=["/drive/target", "/drive/speed"])
    sync = dict(method="nearest", anchor="/drive/target", tolerance_ms=8)
    aligned = await call("sync_topics", **selection, **sync)
    assert aligned["match_rate"]["drive_speed"] == 1
    reject = await call("sync_topics", **selection, **{**sync, "tolerance_ms": 7.99})
    assert reject["match_rate"]["drive_speed"] == 0
    export = await call("export", **selection, format="parquet", sync=sync)
    [table] = Path(export["path"]).rglob("*.parquet")
    saved = pl.read_parquet(table)
    assert_frame_equal(saved, pl.read_parquet(aligned["path"]))
    assert saved.height == 160
    incident = saved.filter((pl.col("drive_speed__data") > 0) & (pl.col("drive_speed__data") < .25)
                            & (pl.col("drive_target__data") >= 1))
    assert incident["timestamp_ns"].to_list() == [
        T0 + round(t * 1e9) - 8_000_000 for t in values["columns"]["t_sec"]
    ]

    # An agent needs an actionable way out of a bad field or a missing type.
    wrong = await call("topic_stats", bag=good, topic="/unwired", error="not_found")
    assert wrong["error"]["hint"]
    calibration = dict(bag=str(root / "calibration.mcap"), topic="/torque")
    problem = await call("topic_stats", **calibration, error="undecodable_topics")
    retry = problem["error"]["follow_up"]["load_definitions"]
    assert retry["tool"] == "load_definitions"
    await call(retry["tool"], path=str(root / "src"))
    torque = await call("topic_stats", **calibration)
    assert torque["fields"]["milli_nm"]["max"] == 475


@pytest.mark.parametrize("surface", ["shell", "stdio"])
def test_line_inspection(line, surface):
    async def run():
        if surface == "shell":
            await mission(line, None)
        else:
            async with session() as client:
                await mission(line, client)

    asyncio.run(run())
