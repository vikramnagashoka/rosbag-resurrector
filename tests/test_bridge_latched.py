"""Latched topics over the bridge (``/tf_static``, ``/map``), and what of a
bag a recording holds after a seek or a loop.

A bag has a latched message once. A client that comes later, playback from
the middle and a recording made of that all have to get it, or the 3D view
has no frames and the map is missing.
"""

from __future__ import annotations

import struct
import time

import pytest
from fastapi.testclient import TestClient
from mcap.writer import Writer

from resurrector import BagFrame
from resurrector.bridge.server import create_bridge_app
from resurrector.core.trim import trim_to_mcap
from tests.test_bridge_live import Durability, QoS, _wait, recorded, ros  # noqa: F401  (fixtures)
from tests.test_bridge_plotjuggler import _command, _next, _read_frame
from tests.test_trim import T0, TF_ROS1, _robot_bag, _trimmed


def _ros1_robot_bag(path):
    """:func:`_robot_bag` as ``mcap convert`` writes a ROS 1 recording of it."""
    def text(s):
        return struct.pack("<I", len(s)) + s.encode()

    def tf(child):
        return struct.pack("<4I", 1, 0, 1_700_000_000, 0) + text("odom") + text(child) + struct.pack(
            "<7d", 0, 0, 0, 0, 0, 0, 1)

    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros1", library="test")
        number = w.register_schema("std_msgs/Int32", "ros1msg", b"int32 data")
        channels = {
            "/tf_static": w.register_channel(
                "/tf_static", "ros1", w.register_schema("tf2_msgs/TFMessage", "ros1msg", TF_ROS1), {"latching": "1"}),
            "/map": w.register_channel("/map", "ros1", number, {"latching": "1"}),
            "/count": w.register_channel("/count", "ros1", number, {"latching": "0"}),
        }
        messages = [("/tf_static", 0.0, tf("lidar_old")), ("/tf_static", 0.1, tf("lidar")),
                    ("/tf_static", 0.2, tf("camera")), ("/tf_static", 0.3, tf("lidar"))]
        messages += [("/map", s, struct.pack("<i", int(s * 10))) for s in (0.0, 1.0, 3.0)]
        messages += [("/count", i / 10, struct.pack("<i", i)) for i in range(60)]
        for topic, sec, data in sorted(messages, key=lambda m: m[1]):
            t = T0 + round(sec * 1e9)
            w.add_message(channels[topic], log_time=t, publish_time=t - 1000, data=data)
        w.finish()
    return path


def _until_stopped(client):
    end = time.monotonic() + 60
    while client.get("/api/status").json()["state"] != "stopped":
        assert time.monotonic() < end
        time.sleep(0.02)


def _got_so_far(ws) -> list[dict]:
    """The data messages sent to this client up to now."""
    got = []
    for _ in range(3):  # by the third answer the server has sent what waited, however busy the machine is
        time.sleep(0.04)
        ws.send_json({"type": "playback_control", "action": "speed", "value": "stop"})
        while (message := ws.receive_json()).get("type") != "error":
            got += [message] if "type" not in message else []
        assert message["kind"] == "playback_control", message
    return got


def _latched(messages) -> list:
    """Which map, and which child frames, with the time in the bag each came with."""
    return [(round(m["timestamp"] - T0 / 1e9, 3), m["/map/data"] if "/map/data" in m else "tf")
            for m in messages if not any(k.startswith("/count") for k in m)]


@pytest.mark.parametrize("make", [_robot_bag, _ros1_robot_bag])
def test_a_recording_of_playback_from_the_middle_is_what_a_trim_gives(make, tmp_path):
    """Would catch: no map and no static transforms in the recording; publish
    times replaced; ROS 1 topics written as data nothing can decode."""
    bag, rec = make(tmp_path / "robot.mcap"), tmp_path / "rec.mcap"
    with TestClient(create_bridge_app(bag_path=bag, speed=20, record_path=rec)) as client:
        client.post("/api/playback/seek?t=2")
        client.post("/api/playback/play")
        _until_stopped(client)
    expected = BagFrame(trim_to_mcap(bag, tmp_path / "trim.mcap", 2.0, 99.0))
    got = BagFrame(rec)
    assert got.undecodable_topics() == [] and got.topic_names == ["/count", "/map", "/tf_static"]
    assert [m.data["data"] for m in got["/map"].iter_messages()] == [10, 30]
    for topic in got.topic_names:
        messages = [[(m.timestamp_ns, m.publish_time_ns, m.data) for m in b[topic].iter_messages()]
                    for b in (got, expected)]
        assert messages[0] == messages[1] and messages[0], topic
    # `ros2 bag play` publishes them latched again.
    assert "durability: 1" in {t.name: t for t in got.topics}["/map"].channel_metadata["offered_qos_profiles"]


@pytest.mark.parametrize("how", ["loop", "seek back", "play again"])
def test_a_recording_has_each_message_once(how, tmp_path):
    """Would catch: every pass over the bag recorded again at the same times."""
    bag, rec = _robot_bag(tmp_path / "robot.mcap"), tmp_path / "rec.mcap"
    with TestClient(create_bridge_app(bag_path=bag, speed=20, record_path=rec, loop_playback=how == "loop")) as client:
        client.post("/api/playback/play")
        if how == "loop":
            time.sleep(1.0)  # the bag takes 0.3
        else:
            if how == "seek back":
                time.sleep(0.15)
                for t in (1, 1, 0.5):
                    assert client.post(f"/api/playback/seek?t={t}").status_code == 200
                    time.sleep(0.02)
            _until_stopped(client)
            client.post("/api/playback/play")
            _until_stopped(client)
    assert sorted(_trimmed(rec)) == sorted(_trimmed(bag))


def test_a_gap_between_two_passes_is_recorded_too(tmp_path):
    """Would catch: only what is later than all before it recorded."""
    bag, rec = _robot_bag(tmp_path / "robot.mcap"), tmp_path / "rec.mcap"
    with TestClient(create_bridge_app(bag_path=bag, speed=20, record_path=rec, topics=["/count"])) as client:
        for t in (4, 2):
            client.post(f"/api/playback/seek?t={t}")
            client.post("/api/playback/play")
            _until_stopped(client)
    assert [round(sec * 10) for _, sec, _, _ in _trimmed(rec)] == list(range(20, 60))



class TestLateClient:
    """Would catch: a viewer opened, or a topic chosen, after the start that
    never gets the map and the static transforms."""

    @pytest.fixture
    def client(self, tmp_path):
        """A bridge that played to 3.0 s of the bag and paused, just before its next map."""
        app = create_bridge_app(bag_path=_robot_bag(tmp_path / "robot.mcap"), topics=["/map", "/tf_static", "/count"])
        with TestClient(app) as client:
            client.post("/api/playback/speed?v=20")
            client.post("/api/playback/play")
            while client.get("/api/status").json()["position_sec"] < 1.5:
                time.sleep(0.005)
            client.post("/api/playback/pause")
            yield client

    def test_gets_the_latest_of_each_once(self, client):
        now = round(client.get("/api/status").json()["position_sec"], 3)
        with client.websocket_connect("/ws") as ws:
            got = _latched(_got_so_far(ws))
            assert sorted(got, key=str) == sorted([(now, 10), *[(now, "tf")] * 3], key=str)
            ws.send_json({"type": "subscribe", "topics": ["/map", "/count"]})
            assert _latched(_got_so_far(ws)) == []  # it has it

    def test_gets_them_when_it_subscribes(self, client):
        with client.websocket_connect("/ws") as ws:
            ws.send_json({"type": "unsubscribe"})
            _got_so_far(ws)
            ws.send_json({"type": "subscribe", "topics": ["/map"]})
            assert [m for _, m in _latched(_got_so_far(ws))] == [10]
        with client.websocket_connect("/ws") as ws:
            ws.send_json({"type": "unsubscribe"})
            _got_so_far(ws)
            ws.send_json({"type": "subscribe", "filters": {"/map": "pl.col('data') > 10"}})
            assert [m for _, m in _latched(_got_so_far(ws))] == ["tf"] * 3

    def test_a_subscribe_without_the_filter_ends_it(self, client):
        """Would catch: a filter that a new subscribe doesn't have still holding messages back, with no word of it."""
        with client.websocket_connect("/ws") as ws:
            _got_so_far(ws)
            ws.send_json({"type": "subscribe", "topics": ["/map"], "filters": {"/map": "pl.col('data') > 10"}})
            assert _latched(_got_so_far(ws)) == []
            ws.send_json({"type": "subscribe", "topics": ["/map"]})
            assert [m for _, m in _latched(_got_so_far(ws))] == [10]
            ws.send_json({"type": "subscribe", "topics": ["/map"], "filters": {"/map": "pl.col('data') > 1"}})
            assert _latched(_got_so_far(ws)) == []  # it has it

    def test_gets_them_in_plotjuggler_and_after_its_pause(self, client):
        with client.websocket_connect("/ws") as ws:
            _command(ws, command="get_topics")
            _command(ws, command="subscribe", topics=["/map"])
            assert [m[0] for m in _read_frame(_next(ws, "bytes"))] == ["/map"]
            _command(ws, command="pause")
            _command(ws, command="resume")
            assert [m[0] for m in _read_frame(_next(ws, "bytes"))] == ["/map"]

    def test_gets_none_from_another_part_of_the_bag(self, client):
        client.post("/api/playback/seek?t=0")
        with client.websocket_connect("/ws") as ws:
            assert _latched(_got_so_far(ws)) == []


def test_a_client_gets_them_after_a_seek_whatever_the_rate_limit(tmp_path):
    """Would catch: nothing after a seek; --max-rate 1 passing one of three static transforms."""
    bag = _robot_bag(tmp_path / "robot.mcap")
    with TestClient(create_bridge_app(bag_path=bag, speed=20, max_rate_hz=1)) as client:
        with client.websocket_connect("/ws") as ws:
            client.post("/api/playback/seek?t=2.5")
            client.post("/api/playback/play")
            _until_stopped(client)
            got = _got_so_far(ws)
    assert _latched(got) == [(2.5, "tf"), (2.5, "tf"), (2.5, "tf"), (2.5, 10), (3.0, 30)]
    assert len([m for m in got if "/count/data" in m]) < 35


def test_a_client_of_a_live_bridge_gets_what_was_latched_before_it(ros, recorded):  # noqa: F811
    """Would catch: no client ever getting /tf_static live, as the bridge's
    own subscription starts before any of them connects."""
    ros.advertise("/static", "sensor_msgs/msg/Imu", QoS(durability=Durability.TRANSIENT_LOCAL))
    ros.publish("/static", recorded["/imu/data"][0], latched=True)
    ros.advertise("/sensor", "sensor_msgs/msg/Imu")
    with TestClient(create_bridge_app(mode="live")) as client:
        _wait(lambda: not ros.pending)
        time.sleep(0.05)
        for _ in range(2):
            with client.websocket_connect("/ws") as ws:
                ros.publish("/sensor", recorded["/imu/data"][1])
                first = next(m for m in iter(ws.receive_json, None) if "timestamp" in m)
                assert "/static/orientation/w" in first and abs(first["timestamp"] - time.time()) < 5


def test_each_latched_message_that_fails_live_counts(ros, recorded):  # noqa: F811
    """They have no publish time and no number to tell one from another."""
    ros.advertise("/static", "sensor_msgs/msg/Imu", QoS(durability=Durability.TRANSIENT_LOCAL))
    ros.publish("/static", recorded["/imu/data"][0][:40], latched=True)
    with TestClient(create_bridge_app(mode="live")) as client:
        for n in (40, 41):
            _wait(lambda: not ros.pending)
            ros.publish("/static", recorded["/imu/data"][0][:n])
        _wait(lambda: not ros.pending)
        time.sleep(0.05)
        assert client.get("/api/status").json()["failed_to_decode"]["/static"]["messages"] == 3


def test_damage_before_the_position_does_not_stop_playback(tmp_path, caplog):
    """Would catch: a seek past a damaged part of the bag that can't play on."""
    from mcap.reader import make_reader

    bag = _robot_bag(tmp_path / "robot.mcap")
    with open(bag, "rb") as f:
        chunk = make_reader(f).get_summary().chunk_indexes[0]
    data = bytearray(bag.read_bytes())
    data[chunk.chunk_start_offset + chunk.chunk_length - 20] ^= 0xFF
    bag.write_bytes(bytes(data))
    with TestClient(create_bridge_app(bag_path=bag, speed=20)) as client:
        client.post("/api/playback/seek?t=2")
        client.post("/api/playback/play")
        _until_stopped(client)
        status = client.get("/api/status").json()
    assert status["progress"] == 1 and "error" not in status
    assert "may be missing or old" in caplog.text
