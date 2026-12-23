"""PlotJuggler's bridge protocol, checked against how PlotJuggler reads it.

The bytes and replies here are what a real PlotJuggler 3.17.2 accepted: it
listed the topics, decoded the messages and plotted them. ``_read_frame``
follows its client (DataStreamPlotJugglerBridge).
"""

from __future__ import annotations

import struct

import pytest
import zstandard
from fastapi.testclient import TestClient

from resurrector.bridge import plotjuggler
from resurrector.bridge.server import create_bridge_app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.parser import TopicInfo, parse_bag


@pytest.fixture
def bag(tmp_path):
    return generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=1.0))


def _read_frame(frame: bytes) -> list[tuple[str, int, bytes]]:
    magic, count, size, _flags = struct.unpack_from("<IIII", frame)
    assert magic == 0x42524A50
    body = zstandard.ZstdDecompressor().decompress(frame[16:])
    assert len(body) == size
    messages, at = [], 0
    while at < len(body):
        (length,) = struct.unpack_from("<H", body, at)
        name = body[at + 2:at + 2 + length].decode()
        at += 2 + length
        stamp, cdr_size = struct.unpack_from("<QI", body, at)
        messages.append((name, stamp, body[at + 12:at + 12 + cdr_size]))
        at += 12 + cdr_size
    assert len(messages) == count
    return messages


def _next(ws, kind: str) -> str | bytes:
    """The next text or binary message, past the other kind."""
    while True:
        message = ws.receive()
        if message.get(kind) is not None:
            return message[kind]


def _command(ws, **command) -> dict:
    import json
    ws.send_text(json.dumps({"protocol_version": 1, "id": "7", **command}))
    while True:
        reply = json.loads(_next(ws, "text"))
        if "command" in command and reply.get("id") == "7":
            return reply


@pytest.mark.parametrize("path", ["/", "/ws"])
def test_playback_reaches_plotjuggler(bag, path):
    # Would catch: a bridge that ignores get_topics, so PlotJuggler said
    # "Connected" and listed nothing (BRG-02); and a server without "/",
    # which PlotJuggler's own default URL uses.
    source = {(m.topic, m.timestamp_ns): m.raw_data for m in parse_bag(bag).read_messages(topics=["/imu/data"])}
    with TestClient(create_bridge_app(bag_path=bag, speed=20)) as client:
        with client.websocket_connect(path) as ws:
            reply = _command(ws, command="get_topics")
            assert (reply["protocol_version"], reply["status"]) == (1, "success")
            assert {"name": "/imu/data", "type": "sensor_msgs/msg/Imu"} in reply["topics"]

            reply = _command(ws, command="subscribe", topics=["/imu/data"])
            schema = reply["schemas"]["/imu/data"]
            # "ros2msg" picks PlotJuggler's parser; "cdr" got "No parser
            # available for encoding [cdr]" from 3.17.2.
            assert (schema["name"], schema["encoding"]) == ("sensor_msgs/msg/Imu", "ros2msg")
            assert "angular_velocity" in schema["definition"]

            client.post("/api/playback/play")
            got = []
            while len(got) < len(source):
                got += _read_frame(_next(ws, "bytes"))
    assert {(topic, stamp): cdr for topic, stamp, cdr in got} == source


def test_pause_resume_unsubscribe_and_unknown_commands(bag):
    with TestClient(create_bridge_app(bag_path=bag)) as client:
        with client.websocket_connect("/ws") as ws:
            for command in ("heartbeat", "pause", "resume", "unsubscribe"):
                assert _command(ws, command=command)["status"] == "success"
            assert _command(ws, command="dance")["status"] == "error"
            reply = _command(ws, command="subscribe", topics=["/nope"])
            assert reply["status"] == "error" and "/nope" in reply["message"]
            reply = _command(ws, command="subscribe", topics=["/nope", {"name": "/tf"}])
            assert reply["status"] == "success" and list(reply["schemas"]) == ["/tf"]
            assert reply["failures"][0]["topic"] == "/nope"


def test_topics_plotjuggler_cannot_read_are_not_offered():
    # Would catch: a wstring field, which ended PlotJuggler 3.17.2 with
    # "terminate called ... Missing ROSType in library".
    def topic(definition: str, **kw) -> TopicInfo:
        return TopicInfo(name="/t", message_type="p/msg/T", message_count=1,
                         schema_encoding=kw.pop("schema", "ros2msg"), schema_data=definition, **kw)

    assert plotjuggler.problem(topic("string s\n# not a wstring\n")) is None
    assert "wstring" in plotjuggler.problem(topic("float64 v\nwstring s\n"))
    assert "wstring" in plotjuggler.problem(topic("p/Q q\n====\nMSG: p/Q\nwstring<=8[] s\n"))
    assert plotjuggler.problem(topic("", schema="jsonschema", message_encoding="json")) is not None
    assert plotjuggler.problem(topic("")) is not None


def test_time_runs_on_when_the_bag_starts_again():
    # Would catch: PlotJuggler's plot standing still after the first loop,
    # because it drops points older than its buffer.
    clock = plotjuggler.ForwardClock()
    assert [clock(t) for t in (100, 200, 300)] == [100, 200, 300]
    assert [clock(t) for t in (100, 200, 300)] == [300, 400, 500]
    assert [clock(t) for t in (100, 150)] == [500, 550]


def test_a_looping_bag_reaches_plotjuggler_with_time_running_on(bag):
    with TestClient(create_bridge_app(bag_path=bag, speed=20, loop_playback=True)) as client:
        with client.websocket_connect("/ws") as ws:
            _command(ws, command="subscribe", topics=["/imu/data"])
            client.post("/api/playback/play")
            times = []
            while len(times) < 450:  # 200 messages per pass
                times += [stamp for _, stamp, _ in _read_frame(_next(ws, "bytes"))]
    assert times == sorted(times)
    assert times[-1] - times[0] > 2_000_000_000, "two passes of a 1 s bag after each other"


def test_frames_are_bounded():
    big = b"x" * (3 * 1024 * 1024)
    frames = list(plotjuggler.data_frames(("/camera", i, big) for i in range(10)))
    assert len(frames) == 5
    assert [m[1] for frame in frames for m in _read_frame(frame)] == list(range(10))
    assert list(plotjuggler.data_frames([])) == []
