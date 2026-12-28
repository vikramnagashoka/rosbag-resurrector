"""Every place that says a topic can't be decoded says what can help with that topic.

Three kinds of topic: ``idl``, whose definitions the user can load; ``json``, which no
definition can decode; and ``lost``, whose definition was in a part of the bag that is
damaged. A health check reads that part too, so it can't cover the last one.
"""

from __future__ import annotations

import asyncio
import re
import struct
import subprocess
import sys
from pathlib import Path

import pytest
from mcap.writer import CompressionType, Writer
from typer.testing import CliRunner

from resurrector.agent import tools
from resurrector.cli import undecodable
from resurrector.cli.main import app
from resurrector.core.bag_frame import BagFrame
from resurrector.core.dataset import BagRef, DatasetManager, SyncConfig
from resurrector.core.exceptions import UndecodableTopicError
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path

T0 = 1_700_000_000_000_000_000
KINDS = {"idl": ("ros2idl", "cdr"), "json": ("jsonschema", "json"), "lost": ("ros2msg", "cdr")}


def write(path, kind):
    """10 s at 10 Hz: ``/x`` of that kind to 5 s, ``/ok`` and ``/fine`` from there on."""
    language, encoding = KINDS[kind]
    with open(path, "wb") as f:
        w = Writer(f, chunk_size=1000, compression=CompressionType.NONE, repeat_schemas=kind != "lost")
        w.start(profile="ros2")
        x = w.register_channel("/x", encoding, w.register_schema("acme_msgs/msg/Own", language, b"int32[3] a\nfloat32 b"))
        for i in range(100):
            if i == 50:
                number = w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data")
                good = [w.register_channel(t, "cdr", number) for t in ("/ok", "/fine")]
            for channel in [x] if i < 50 else good:
                w.add_message(channel, T0 + i * 10**8, b"\0\1\0\0" + struct.pack("<2d", i, i), T0)
        w.finish()
    if kind == "lost":
        path.write_bytes(path.read_bytes().replace(b"int32[3] a", b"int32[2] a", 1))
    return path


async def _question(bag, tool, topics):
    """What a user is asked before an agent's call, or the call's error when there is nothing to ask."""
    mcp = pytest.importorskip("mcp")
    from mcp_types import ElicitResult

    from resurrector.agent.server import build_server

    asked = []

    async def ask(ctx, params):
        asked.append(params.message)
        return ElicitResult(action="cancel")

    async with mcp.Client(build_server(), mode="legacy", elicitation_callback=ask) as client:
        answer = await client.call_tool(tool, {"bag": str(bag), **topics})
    return "\n".join([*asked, answer.content[0].text])


def _said(call):
    with pytest.raises(UndecodableTopicError) as e:
        call()
    return str(e.value)


def _in_a_terminal(bag, monkeypatch):
    monkeypatch.setattr(undecodable, "_interactive", lambda: True)
    monkeypatch.setattr(undecodable.Prompt, "ask", lambda *a, choices, **kw: choices[-1])  # Stop
    return _cli("export", bag, "-t", "/x", "-t", "/ok", "-o", bag.parent / "asked")


def _cli(*args):
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "2000"}).output


def _page(bag, monkeypatch):
    from fastapi.testclient import TestClient

    from resurrector.dashboard.api import app as page

    index = BagIndex()
    n = index_bag(index, scan_path(bag)[0])[0]
    index.close()
    answer = TestClient(page, base_url="http://localhost").get(f"/api/bags/{n}/sync", params={"topics": "/x,/ok"})
    assert answer.status_code == 422
    return answer.json()["detail"]["message"]


def _new_version(bag, monkeypatch, caplog):
    sets = DatasetManager(bag.parent / "sets.db")
    sets.create("d")
    sets.create_version("d", "1", [BagRef(path=bag, topics=["/x", "/ok"])], sync_config=SyncConfig(), export_format="parquet")
    sets.close()
    return "\n".join(r.getMessage() for r in caplog.records if "will stop" in r.getMessage())


def _script(bag, *_):
    script = Path(tools.__file__).parent / "skills" / "resurrector-python" / "scripts" / "chunked_template.py"
    return subprocess.run([sys.executable, str(script), str(bag), "/x"], capture_output=True, text=True).stderr


SITES = {
    "to_polars": lambda bag, *_: _said(lambda: BagFrame(bag)["/x"].to_polars()),
    "sync": lambda bag, *_: _said(lambda: BagFrame(bag).sync(["/x", "/ok"])),
    "sync, its anchor": lambda bag, *_: _said(lambda: BagFrame(bag).sync(["/x", "/ok"], anchor="/x")),
    "export": lambda bag, *_: _said(lambda: BagFrame(bag).export(["/x", "/ok"], output=str(bag.parent / "e"))),
    "resurrector export": lambda bag, *_: _cli("export", bag, "-t", "/x", "-t", "/ok", "-o", bag.parent / "piped"),
    "resurrector export, asking": lambda bag, m, _: _in_a_terminal(bag, m),
    "resurrector info": lambda bag, *_: _cli("info", bag),
    "the dashboard's sync": lambda bag, m, _: _page(bag, m),
    "a dataset's new version": _new_version,
    "topic_stats": lambda bag, *_: str(tools.call("topic_stats", {"bag": str(bag), "topic": "/x"})),
    "sync_topics": lambda bag, *_: str(tools.call("sync_topics", {"bag": str(bag), "topics": ["/x", "/ok"]})),
    "tool export": lambda bag, *_: str(tools.call("export", {"bag": str(bag), "topics": ["/x", "/ok"]})),
    "an agent's question": lambda bag, *_: asyncio.run(_question(bag, "topic_stats", {"topic": "/x"})),
    "an agent's question, exporting": lambda bag, *_: asyncio.run(_question(bag, "export", {"topics": ["/x", "/ok"]})),
    "the script of a skill": _script,
}
LOADING = re.compile(r"load_decoders|load_definitions|Load .*definitions|--decoders|\.msg\b")
CHECKED = re.compile(r"still covers?\b|health_check|health check")


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("site", SITES)
def test_what_can_help(tmp_path, monkeypatch, caplog, site, kind):
    """Would catch: advice to load the definitions of a topic that none can decode,
    or to read the health check of one that has none."""
    bag = tmp_path / "bags" / "run.mcap"
    bag.parent.mkdir()
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "out"))
    said = SITES[site](write(bag, kind), monkeypatch, caplog)
    assert "acme_msgs/msg/Own" in said or kind == "lost"
    assert bool(LOADING.search(said)) == (kind == "idl"), said
    assert ("Copy the bag again" in said) == (kind == "lost"), said
    if kind == "lost":
        assert not CHECKED.search(said), said
