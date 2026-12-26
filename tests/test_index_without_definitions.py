"""Bags recorded with the noRepeatedSchemas storage option: the index leaves out the message
definitions, which are only among the messages."""

from __future__ import annotations

import struct

import pytest
from mcap.reader import make_reader
from mcap.writer import CompressionType, IndexType, Writer

from resurrector.agent import tools
from resurrector.core.bag_frame import BagFrame
from resurrector.core.trim import trim_to_mcap
from resurrector.core.exceptions import UndecodableTopicError, UnreadableBagError
from resurrector.ingest import fast_mcap
from resurrector.ingest import parser as parser_mod
from tests.test_damaged_bags import damage, summary, write_bag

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
    bf = BagFrame(path)
    assert {t.name: t.message_type for t in bf.metadata.topics} == {
        "/a": "unknown", "/late": "demo/msg/Late", "/never": "unknown"}
    assert bf.time_slice(2.9, 9)["/late"].to_polars().height == 100
    with pytest.raises(UndecodableTopicError, match="doesn't say what type it is\nNo definitions can help"):
        bf["/a"].to_polars()
    with pytest.raises(UnreadableBagError, match="is damaged"):
        bf.health_report()


def test_the_helper_leaves_them_out(tmp_path):
    with open(late(tmp_path / "run.mcap"), "rb") as f:
        assert not make_reader(f).get_summary().schemas
