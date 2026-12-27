"""Bags recorded with the noRepeatedSchemas storage option: the index leaves out the message
definitions, which are only among the messages."""

from __future__ import annotations

import struct

import pytest
from mcap.reader import make_reader
from mcap.writer import CompressionType, IndexType, Writer

from resurrector.agent import tools
from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import UndecodableTopicError, UnreadableBagError
from resurrector.core.trim import trim_to_mcap
from resurrector.ingest import fast_mcap
from resurrector.ingest import parser as parser_mod
from tests.test_damaged_bags import _isolated, cli, damage, flip, summary, write_bag  # noqa: F401

S = 10**9
KINDS = {
    "chunks": {}, "uncompressed": {"compression": CompressionType.NONE}, "lz4": {"compression": CompressionType.LZ4},
    "no chunks": {"use_chunking": False}, "no index": {"index_types": IndexType.NONE},
    "no message index": {"index_types": IndexType.CHUNK}, "no statistics": {"use_statistics": False},
}


@pytest.fixture(params=["fast_mcap", "the mcap reader"])  # which does the reading on Windows
def reader(request, monkeypatch):
    if request.param == "the mcap reader":
        monkeypatch.setattr(fast_mcap, "can_read", lambda summary: False)


@pytest.mark.parametrize("kind", KINDS)
def test_the_definitions_are_read_from_the_messages(tmp_path, kind, reader):
    """Would catch: "unknown: the bag has no definition of it", and a trimmed copy that lost them."""
    want = BagFrame(write_bag(tmp_path / "whole.mcap", **KINDS[kind]))
    path = write_bag(tmp_path / "run.mcap", repeat_schemas=False, **KINDS[kind])
    assert not summary(path).schemas
    bf = BagFrame(path)
    assert [(t.name, t.message_type) for t in bf.metadata.topics] == [
        (t, "geometry_msgs/msg/Point") for t in ("/a", "/b")]
    assert bf.undecodable_topics() == [] and bf.health_report().score == 100
    for t in ("/a", "/b"):
        assert bf[t].to_polars().equals(want[t].to_polars())
    assert "error" not in tools.call("topic_stats", {"bag": str(path), "topic": "/a"})
    copy = BagFrame(trim_to_mcap(path, tmp_path / "copy.mcap", 1.0, 2.0))
    assert copy["/a"].to_polars().equals(want.time_slice(1.0, 2.0)["/a"].to_polars())


def late(path, n=400, late_from=300, **writer):
    """/a from the start, /late with a type of its own from ``late_from`` on, and /never without a message."""
    with open(path, "wb") as f:
        w = Writer(f, chunk_size=500, repeat_schemas=False, **writer)
        w.start(profile="ros2")
        a = w.register_channel("/a", "cdr", w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data"))
        for i in range(n):
            if i == late_from:
                last = w.register_channel("/late", "cdr", w.register_schema("demo/msg/Late", "ros2msg", b"float64 late"))
            for c in [a] if i < late_from else [a, last]:
                w.add_message(c, log_time=S + i * 10**7, publish_time=0, data=b"\0\1\0\0" + struct.pack("<d", i))
        w.register_channel("/never", "cdr", 77)
        w.finish()
    return path


@pytest.fixture(autouse=True)
def _agent_output(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))


@pytest.fixture
def opened(monkeypatch):
    """How many chunks were taken apart to look for definitions."""
    took = []
    breakup = parser_mod.breakup_chunk
    monkeypatch.setattr(parser_mod, "breakup_chunk", lambda chunk: took.append(chunk) or breakup(chunk))
    return took


def test_a_definition_in_the_middle_is_found_without_reading_the_rest(tmp_path, opened):
    """Would catch: a bag that takes as long to open as to read, and a topic without
    messages, whose definition is nowhere, looked for in all of it."""
    path = late(tmp_path / "run.mcap")
    bf = BagFrame(path)
    assert {t.name: t.message_type for t in bf.metadata.topics} == {
        "/a": "std_msgs/msg/Float64", "/late": "demo/msg/Late", "/never": "unknown"}
    assert bf["/late"].to_polars()["late"].to_list() == [float(i) for i in range(300, 400)]
    assert len(opened) == 2 < len(summary(path).chunk_indexes)


def test_a_bag_that_has_its_definitions_is_not_searched(tmp_path, opened):
    assert BagFrame(write_bag(tmp_path / "run.mcap")).metadata.topics and not opened


def test_a_damaged_part_is_passed_over(tmp_path, reader):
    """Would catch: a bag that doesn't open at all, and the advice to load definitions for a topic
    whose type isn't known, which can't help."""
    path = late(tmp_path / "run.mcap")
    damage(path, chunk=0)
    s = summary(path)
    end = ((s.chunk_indexes[0].message_end_time - s.statistics.message_start_time) // 10**6 + 1) / 1e3
    bf = BagFrame(path)
    assert {t.name: t.message_type for t in bf.metadata.topics} == {
        "/a": "unknown", "/late": "demo/msg/Late", "/never": "unknown"}
    assert bf.time_slice(2.9, 9)["/late"].to_polars().height == 100
    with pytest.raises(UndecodableTopicError) as e:
        bf["/a"].to_polars()
    assert str(e.value).splitlines()[1:] == [
        f"  /a  unknown: {LOST}from 0.000 s to {end:.3f} s: its checksum doesn't match",
        "Copy the bag again from where it was recorded if you can.",
        "Or leave it out."]
    # /never has no message, so nothing says its definition was there.
    assert [(t.topic, t.damaged) for t in bf.undecodable_topics()] == [("/a", True), ("/never", False)]
    with pytest.raises(UnreadableBagError, match="is damaged"):
        bf.health_report()


LOST = "its definition was in a damaged part of the bag, "


def triples(path, **writer):
    """/s, whose type only the bag knows, and /t, which changes to nothing if /s's definition does."""
    with open(path, "wb") as f:
        w = Writer(f, chunk_size=2000, repeat_schemas=False, **writer)
        w.start(profile="ros2")
        own = w.register_schema("demo/msg/Own", "ros2msg", b"int32[3] a\nint32 speed\nint32 volt\n")
        for topic in ("/s", "/t"):
            w.register_channel(topic, "cdr", own)
        for i in range(400):
            for c in (1, 2):
                w.add_message(c, S + i * 10**8, b"\0\1\0\0" + struct.pack("<5i", 1, 2, 3, 100 + i, -i), S + i * 10**8)
        w.finish()
    return path


def dashboard_trim(path, out):
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app

    cli("scan", path)  # the second time, damaged, it may be refused; it stays in the index
    with TestClient(app, base_url="http://localhost") as client:
        bag = client.get("/api/bags").json()[0]["id"]
        r = client.post(f"/api/bags/{bag}/trim", json={
            "start_sec": 20, "end_sec": 30, "topics": ["/s"], "format": "mcap", "output_path": str(out / "t.mcap")})
    return r.json()


def everything_that_reads(path, out):
    """What each way to read ``path`` from 20 s on says or gives, as text."""
    rest = lambda: BagFrame(path).time_slice(20.0, 30.0)  # noqa: E731
    says = {
        "table": lambda: rest()["/s"].to_polars().row(0), "chunks": lambda: next(rest()["/s"].iter_chunks()).row(0),
        "sync": lambda: rest().sync(["/s", "/t"]).row(0),
        "export": lambda: sorted(rest().export(["/s"], format="csv", output=str(out / "e")).glob("*.csv")),
        "trim": lambda: BagFrame(trim_to_mcap(path, out / "c.mcap", 20, 30))["/s"].to_polars().row(0),
        "trim to csv": lambda: cli("export", path, "-t", "/s", "-f", "csv", "--start", 20, "-o", out / "x").output,
        "topic_stats": lambda: tools.call("topic_stats", {"bag": str(path), "topic": "/s", "start": 20}),
        "read_series": lambda: tools.call("read_series", {"bag": str(path), "topic": "/s", "fields": ["volt"], "start": 20}),
        "sync_topics": lambda: tools.call("sync_topics", {"bag": str(path), "topics": ["/s", "/t"], "start": 20}),
        "tool export": lambda: tools.call("export", {"bag": str(path), "topics": ["/s"]}),
        "dashboard trim": lambda: dashboard_trim(path, out),
    }
    for name, say in says.items():
        try:
            yield name, str(say())
        except UndecodableTopicError as e:
            yield name, str(e)


@pytest.mark.parametrize("writer", [
    {"compression": CompressionType.NONE}, {"compression": CompressionType.LZ4},
    {"compression": CompressionType.NONE, "index_types": IndexType.NONE}], ids=["uncompressed", "lz4", "no index"])
def test_a_changed_definition_decodes_nothing(tmp_path, reader, writer):
    """Would catch: one bit of the only definition flipped (``int32[3]`` to ``int32[2]``), and every message
    AFTER the damaged part read one field to the left of where it is, by every reader, in silence."""
    path = triples(tmp_path / "run.mcap", **writer)
    whole = dict(everything_that_reads(path, tmp_path / "whole"))
    assert not [name for name, said in whole.items() if "error" in said.lower() or "damaged" in said], whole
    assert whole["table"] == whole["trim"] == str((S + 20 * S, 1, 2, 3, 300, -200))
    flip(path, b"int32[3] a", 6, ord("2"))
    said = dict(everything_that_reads(path, tmp_path / "flipped"))
    assert [name for name, text in said.items() if LOST not in " ".join(text.split())] == []
    assert not (tmp_path / "flipped" / "t.mcap").exists() and not (tmp_path / "flipped" / "c.mcap").exists()


def test_what_goes_on_without_a_topic_says_its_definition_is_damaged(tmp_path, caplog):
    """Would catch: --skip-undecodable that says only that the type can't be decoded, and advice to load definitions."""
    path = late(tmp_path / "run.mcap")
    damage(path, chunk=0)
    said = cli("export", path, "-t", "/a", "-t", "/late", "--start", 2.9, "-o", tmp_path / "x", "--skip-undecodable")
    assert said.exit_code == 0 and LOST in said.output and "health checks" not in said.output
    BagFrame(path).time_slice(2.9, 9).export(["/a", "/late"], output=str(tmp_path / "y"), skip_undecodable=True)
    assert LOST in caplog.text
    refused = cli("export", path, "-t", "/a", "--start", 2.9, "-o", tmp_path / "z")
    assert refused.exit_code == 1 and "Copy the bag again" in refused.output and "--decoders" not in refused.output
    error = tools.call("export", {"bag": str(path), "topics": ["/a"]})["error"]
    assert error["choices"] == ["health_only", "stop"] and "load_definitions" not in str(error)


def test_the_helper_leaves_them_out(tmp_path):
    with open(late(tmp_path / "run.mcap"), "rb") as f:
        assert not make_reader(f).get_summary().schemas
