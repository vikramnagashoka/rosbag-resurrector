"""Tests for the bridge WebSocket server."""

import asyncio
import json
import socket
import tempfile
import threading
import time
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from httpx import AsyncClient, ASGITransport

from tests.fixtures.generate_test_bags import generate_bag, BagConfig
from resurrector.bridge.buffer import Outgoing
from resurrector.bridge.server import BridgeServer, create_bridge_app


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def test_bag(tmp_dir):
    return generate_bag(tmp_dir / "test.mcap", BagConfig(duration_sec=2.0))


@pytest.fixture
def bridge_app(test_bag):
    return create_bridge_app(mode="playback", bag_path=test_bag, speed=10.0)


@pytest.fixture
def client(bridge_app):
    transport = ASGITransport(app=bridge_app)
    return AsyncClient(transport=transport, base_url="http://test")


def _sent_so_far(ws):
    """Drain a quiet playback connection, including notices after the last batch.

    A command reply can overtake queued data. Send a test marker through the
    same FIFO as the data, then another after the sender has finished that
    batch (it sends filter errors and topic notes after the data).
    """
    command = BridgeServer._client_command

    async def marked(server, client, cmd):
        if cmd == {"type": "test_marker"}:
            client.queue.put(Outgoing("/test_marker", 0, '{"type":"test_marker"}'))
            return None
        return await command(server, client, cmd)

    got = []
    with patch.object(BridgeServer, "_client_command", marked):
        for _ in range(2):
            ws.send_json({"type": "test_marker"})
            while (message := ws.receive_json()).get("type") != "test_marker":
                got.append(message)
    return got


def _play_through(client, topics):
    """The JSON messages a client subscribed to ``topics`` gets of the whole bag."""
    messages, notes = [], []
    with client.websocket_connect("/ws") as ws:
        ws.send_json({"type": "subscribe", "topics": topics})
        ws.send_json({"type": "playback_control", "action": "play"})
        # Not "playing, then stopped": a short bag can be over before the first look.
        give_up = time.monotonic() + 60
        while (status := client.get("/api/status").json())["state"] != "stopped" or status["progress"] < 1:
            assert time.monotonic() < give_up, status
            time.sleep(0.02)
        for message in _sent_so_far(ws):
            assert message.get("type") != "error", message
            (notes if "type" in message else messages).append(message)
    return messages, notes


class TestWhatAClientGets:
    def test_every_message_of_its_topic_on_a_busy_bag(self, tmp_dir):
        # Would catch: at most 50 messages of all topics per tick, filtered
        # afterwards, which gave a client a third of its topic (BRG-04).
        bag = generate_bag(tmp_dir / "busy.mcap", BagConfig(duration_sec=2.0, imu_hz=4000, joint_hz=100))
        with TestClient(create_bridge_app(bag_path=bag, speed=2)) as client:
            messages, _ = _play_through(client, ["/joint_states"])
        assert len(messages) == 200
        assert all("/joint_states/position/0" in m for m in messages)

    def test_max_rate_caps_each_topic_over_the_whole_bag(self, test_bag):
        # Would catch: --max-rate 10 sending all 200 Hz, and --max-rate 1
        # sending only the start of the bag (BRG-05, CLI-13).
        with TestClient(create_bridge_app(bag_path=test_bag, speed=1, max_rate_hz=10)) as client:
            messages, _ = _play_through(client, ["/imu/data", "/joint_states"])
        for topic in ("/imu/data/", "/joint_states/"):
            times = [m["timestamp"] for m in messages if any(k.startswith(topic) for k in m)]
            assert 17 <= len(times) <= 22, topic
            assert times[-1] - times[0] > 1.7, "spread over the 2 s bag"

    @pytest.mark.parametrize("speed, cap", [(1, 201), (5, 1500), (5, 1001), (20, 5000)])
    def test_a_cap_above_the_rate_leaves_nothing_out(self, test_bag, speed, cap):
        # Would catch: spacing by arrival time, though playback sends in bursts:
        # 584 of 1000 at 5x under --max-rate 1500, and "dropped": 0.
        with TestClient(create_bridge_app(bag_path=test_bag, speed=speed, max_rate_hz=cap)) as client:
            messages, _ = _play_through(client, ["/imu/data"])
        assert len(messages) == 400

    def test_what_a_cap_leaves_out_is_counted(self, test_bag):
        with TestClient(create_bridge_app(bag_path=test_bag, speed=5, max_rate_hz=100)) as client:
            with client.websocket_connect("/ws") as ws:
                ws.send_json({"type": "subscribe", "topics": ["/imu/data"]})
                time.sleep(0.2)
                client.post("/api/playback/play")
                while (status := client.get("/api/status").json())["progress"] < 1:
                    time.sleep(0.05)
        assert 355 <= status["skipped_by_max_rate"] <= 362 and status["dropped"] == 0

    def test_29_joints_arrive_and_what_is_left_out_is_said(self, tmp_dir):
        # Would catch: lists over 20 values dropped without a word, so a
        # humanoid's joints were only a timestamp (BRG-06).
        bag = generate_bag(tmp_dir / "j.mcap", BagConfig(duration_sec=0.5, num_joints=29))
        with TestClient(create_bridge_app(bag_path=bag, speed=20)) as client:
            messages, notes = _play_through(client, ["/joint_states", "/lidar/scan"])
            topics = {t["name"]: t.get("note") for t in client.get("/api/topics").json()["available"]}
        joints = [m for m in messages if "/joint_states/position/28" in m]
        assert len(joints) == 50 and all(len(m) == 1 + 3 * 29 for m in joints)
        assert "ranges" in topics["/lidar/scan"]
        assert any(t.get("note") == topics["/lidar/scan"] for t in notes[-1]["available"]), "pushed too"

    def test_unknown_topic_is_answered(self, test_bag):
        with TestClient(create_bridge_app(bag_path=test_bag)) as client:
            with client.websocket_connect("/ws") as ws:
                ws.send_json({"type": "subscribe", "topics": ["/nope"]})
                while (message := ws.receive_json()).get("type") != "error":
                    pass
        assert message["kind"] == "unknown_topic" and message["details"][0]["topic"] == "/nope"

    @pytest.mark.parametrize("odd, says", [
        ('{"command": "subscribe", "topics": 5}', "topics is a list"),
        ('{"command": "unsubscribe", "topics": 5}', "topics is a list"),
        ('{"command": "subscribe", "topics": [{"name": ["x"]}]}', "doesn't have it"),
        (b"\x00\xff", "a command is a JSON object"),
        ("not JSON", "a command is a JSON object"),
        ("[" * 100_000, "a command is a JSON object"),
        ('{"type": "playback_control", "action": "seek", "timestamp": ' + "9" * 400 + "}", "too large"),
        ('{"type": "playback_control", "action": "seek"}', 'seek needs a \\"timestamp\\"'),
        ('{"type": "playback_control", "action": "seek", "t": 1}', "There's no 't' in this playback_control command"),
        ('{"type": "playback_control", "action": "speed"}', 'speed needs a \\"value\\"'),
        ('{"type": "playback_control", "action": "speed", "value": 50}', "50x is outside 0.1x to 20x"),
        ('{"type": "playback_control", "action": "rewind"}', "there is no action 'rewind'"),
        ('{"type": "playback_control", "action": ["seek"]}', "there is no action ['seek']"),
        ('{"type": "playback_control"}', "there is no action None"),
        ('{"type": "play"}', "no command of type 'play'"),
        ("{}", "no command of type None"),
        ('{"type": "subscribe", "topics": [{"name": "/imu/data"}]}', "topics is a list of names"),
        ('{"type": "subscribe", "filters": {"/imu": "pl.col(\'x\') > 1"}}', "this bridge doesn't stream it"),
    ])
    def test_an_odd_command_is_answered_and_the_next_one_works(self, test_bag, odd, says):
        # Would catch: the connection closed with 1011 and no reason given; a
        # seek without its time that went to 0 s, a misspelled command or a
        # speed that wasn't applied without a word.
        with TestClient(create_bridge_app(bag_path=test_bag)) as client:
            with client.websocket_connect("/ws") as ws:
                (ws.send_bytes if isinstance(odd, bytes) else ws.send_text)(odd)
                while says not in (answer := ws.receive_text()):
                    assert '"topics"' in answer, answer
                ws.send_text('{"command": "heartbeat", "id": "after"}')
                while '"after"' not in ws.receive_text():
                    pass

    def test_a_seek_without_a_time_stays_where_it_is(self, test_bag):
        """Would catch: position 1.5 s -> 0 s."""
        with TestClient(create_bridge_app(bag_path=test_bag)) as client:
            client.post("/api/playback/seek?t=1.5")
            with client.websocket_connect("/ws") as ws:
                ws.send_json({"type": "playback_control", "action": "seek", "t": 1.0})
                ws.send_json({"type": "playback_control", "action": "speed", "value": "stop"})
                while ws.receive_json().get("type") != "error":
                    pass
            assert client.get("/api/status").json()["position_sec"] == 1.5

    def test_the_bag_being_played_is_never_recorded_over(self, test_bag, tmp_dir):
        """Would catch: create_bridge_app(bag_path=x, record_path=x), without
        the command line's own check, truncating the bag at the first message."""
        before = test_bag.read_bytes()
        (tmp_dir / "link.mcap").symlink_to(test_bag)
        for record, says in ((test_bag, "the recording being read"), (tmp_dir / "link.mcap", "the recording being read"),
                             (tmp_dir, "is a folder"), (tmp_dir / "run", "run.mcap")):
            with pytest.raises(ValueError, match=says):
                create_bridge_app(bag_path=test_bag, record_path=record, autoplay=True)
        assert test_bag.read_bytes() == before

    def test_a_command_in_a_binary_frame_is_a_command(self, test_bag):
        # Would catch: json.dumps(...).encode(), or orjson, cut off with 1011.
        with TestClient(create_bridge_app(bag_path=test_bag)) as client:
            with client.websocket_connect("/ws") as ws:
                ws.send_bytes(b'{"type": "subscribe", "topics": ["/nope"]}')
                while (message := ws.receive_json()).get("type") != "error":
                    pass
        assert message["kind"] == "unknown_topic"

    def test_a_filter_that_does_not_fit_the_messages_is_named_once(self, test_bag):
        # Would catch: a misspelled field accepted, then silence.
        topic, bad = "/imu/data", "pl.col('linear_acceleration.w') > 1"
        with TestClient(create_bridge_app(bag_path=test_bag, speed=20)) as client:
            messages, notes, errors = [], [], []
            with client.websocket_connect("/ws") as ws:
                ws.send_json({"type": "subscribe", "topics": [topic], "filters": {topic: bad}})
                ws.send_json({"type": "playback_control", "action": "play"})
                while client.get("/api/status").json()["progress"] < 1:
                    time.sleep(0.02)
                for message in _sent_so_far(ws):
                    (errors if message.get("type") == "error" else notes if "type" in message else messages).append(message)
        assert messages == []
        [error] = errors
        assert error["kind"] == "filter_failed" and error["details"][0]["topic"] == topic
        assert "no column 'linear_acceleration.w' here. Did you mean linear_acceleration." in error["details"][0]["reason"]

    def test_autoplay(self, test_bag):
        with TestClient(create_bridge_app(bag_path=test_bag, autoplay=True)) as client:
            assert client.get("/api/status").json()["state"] == "playing"
        with TestClient(create_bridge_app(bag_path=test_bag)) as client:
            assert client.get("/api/status").json()["state"] == "stopped"


@pytest.fixture
def real_server(tmp_dir):
    """A bridge in a real uvicorn, for what only a real socket shows."""
    import uvicorn
    from resurrector.bridge.server import websocket_options

    bag = generate_bag(tmp_dir / "busy.mcap", BagConfig(duration_sec=20.0, imu_hz=1000, joint_hz=500))
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    app = create_bridge_app(bag_path=bag, speed=20, buffer_size=500)
    server = uvicorn.Server(uvicorn.Config(app, port=port, log_level="warning", **websocket_options()))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started:
        time.sleep(0.02)
    yield port
    server.should_exit = True
    thread.join(timeout=10)


class TestSlowClient:
    async def test_is_thinned_evenly_told_and_kept_connected(self, real_server):
        # Would catch: a client that can't keep up losing one long stretch of
        # its topic without a word (BRG-04), or being thrown out with error
        # 1011 when its ping arrives while a send waits for it.
        import websockets

        url = f"127.0.0.1:{real_server}"
        sock = socket.socket()
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)  # so the backlog stays at the server
        sock.connect(("127.0.0.1", real_server))
        async with websockets.connect(f"ws://{url}/ws", sock=sock, max_queue=1, ping_interval=None) as ws:
            await ws.send(json.dumps({"type": "subscribe", "topics": ["/imu/data", "/lidar/scan"]}))
            await ws.send(json.dumps({"type": "playback_control", "action": "play"}))
            times = {"/imu/data": [], "/lidar/scan": []}
            noted = 0
            async with AsyncClient(base_url=f"http://{url}") as http:
                for i in range(200):  # reads nothing while the bag plays, only pings
                    await ws.ping()
                    await asyncio.sleep(0.02)
                    if (await http.get("/api/status")).json()["state"] == "stopped" and i > 20:
                        break
                dropped = (await http.get("/api/status")).json()["dropped"]
            while True:
                try:
                    # The total comes at most once a second, so it can be the last message by that long.
                    message = json.loads(await asyncio.wait_for(ws.recv(), 1.0 if noted == dropped else 10.0))
                except asyncio.TimeoutError:
                    break
                if message.get("type") == "dropped":
                    noted = message["total"]
                for topic, seen in times.items():
                    if any(k.startswith(topic) for k in message):
                        seen.append(message["timestamp"])
        imu = times["/imu/data"]
        assert dropped > 0 and noted == dropped
        assert len(imu) + dropped == 20_000
        assert imu[-1] - imu[0] > 19.5
        assert max(b - a for a, b in zip(imu, imu[1:])) < 0.3
        assert len(times["/lidar/scan"]) == 200, "a slow topic stays whole"


@pytest.mark.asyncio
class TestBridgeREST:
    async def test_get_topics(self, client):
        async with client as c:
            resp = await c.get("/api/topics")
            assert resp.status_code == 200
            data = resp.json()
            assert "available" in data
            assert len(data["available"]) >= 4
            names = [t["name"] for t in data["available"]]
            assert "/imu/data" in names

    async def test_get_metadata(self, client):
        async with client as c:
            resp = await c.get("/api/metadata")
            assert resp.status_code == 200
            data = resp.json()
            assert data["mode"] == "playback"
            assert data["duration_sec"] > 0
            assert data["topic_count"] >= 4

    async def test_get_status(self, client):
        async with client as c:
            resp = await c.get("/api/status")
            assert resp.status_code == 200
            data = resp.json()
            assert data["type"] == "status"
            assert data["mode"] == "playback"
            assert data["state"] == "stopped"

    async def test_playback_play_pause(self, client):
        async with client as c:
            # This test checks the play/pause state machine over HTTP, not
            # timing. At the fixture's 10x the 2 s bag ends ~0.2 s after
            # play, leaving ~0.1 s of slack; 1x gives ~1.9 s. The CI flake
            # ('stopped' on 3.13) was really event-loop starvation in
            # PlaybackEngine, fixed there and pinned by
            # test_behind_schedule_playback_does_not_starve_event_loop.
            resp = await c.post("/api/playback/speed", params={"v": 1.0})
            assert resp.status_code == 200

            resp = await c.post("/api/playback/play")
            assert resp.status_code == 200
            assert resp.json()["status"] == "playing"

            await asyncio.sleep(0.1)
            resp = await c.get("/api/status")
            assert resp.json()["state"] == "playing"

            resp = await c.post("/api/playback/pause")
            assert resp.status_code == 200
            resp = await c.get("/api/status")
            assert resp.json()["state"] == "paused"

    async def test_playback_speed(self, client):
        async with client as c:
            resp = await c.post("/api/playback/speed", params={"v": 4.0})
            assert resp.status_code == 200
            assert resp.json()["speed"] == 4.0

    @pytest.mark.parametrize("asked, applied", [(100, 20), (0.01, 0.1)])
    async def test_speed_out_of_range_says_what_is_applied(self, client, asked, applied):
        # Would catch: the reply echoing 100.0 while playing at 20x (BRG-10,
        # CLI-14, DM-30).
        async with client as c:
            reply = (await c.post("/api/playback/speed", params={"v": asked})).json()
            assert reply["speed"] == applied and f"{applied:g}x" in reply["note"]
            assert (await c.get("/api/status")).json()["speed"] == applied

    @pytest.mark.parametrize("asked", ["nan", "inf", "0", "-1"])
    async def test_what_is_not_a_speed_is_refused(self, client, asked):
        # Would catch: speed=nan answering 500, and -1 answered as if applied.
        async with client as c:
            resp = await c.post("/api/playback/speed", params={"v": asked})
            assert resp.status_code == 400 and "0.1 to 20" in resp.json()["error"]
            assert (await c.get("/api/status")).json()["speed"] == 10.0

    async def test_seek_takes_seconds_from_the_start(self, client):
        # Would catch: the README's seek?t=5.0 going to the start of the bag
        # and answering "timestamp": 5.0 (BRG-09, CLI-14, DM-12).
        async with client as c:
            start = (await c.get("/api/metadata")).json()["start_time_sec"]
            for t in (1.5, start + 1.5):
                reply = (await c.post("/api/playback/seek", params={"t": t})).json()
                assert reply["position_sec"] == pytest.approx(1.5, abs=1e-6)
                assert reply["timestamp"] == pytest.approx(start + 1.5)
                assert (await c.get("/api/status")).json()["position_sec"] == reply["position_sec"]

    @pytest.mark.parametrize("t", ["-1", "9999", "nan"])
    async def test_seek_outside_the_bag_is_an_error(self, client, t):
        async with client as c:
            await c.post("/api/playback/seek", params={"t": 1.0})
            resp = await c.post("/api/playback/seek", params={"t": t})
            assert resp.status_code == 400 and "outside the bag" in resp.json()["error"]
            assert (await c.get("/api/status")).json()["position_sec"] == 1.0

    async def test_seek_while_paused_stays_paused(self, client):
        # Would catch: a seek turning "paused" into "stopped".
        async with client as c:
            await c.post("/api/playback/speed", params={"v": 1.0})
            await c.post("/api/playback/play")
            await c.post("/api/playback/pause")
            assert (await c.post("/api/playback/seek", params={"t": 0.5})).json()["state"] == "paused"
            await asyncio.sleep(0.15)
            assert (await c.get("/api/status")).json()["position_sec"] == 0.5
            await c.post("/api/playback/play")
            await asyncio.sleep(0.15)
            assert 0.5 < (await c.get("/api/status")).json()["position_sec"] < 1.5

    async def test_play_at_the_end_starts_again(self, client):
        # Would catch: Play answering "playing" at the end of the bag while
        # nothing moved (DM-29).
        async with client as c:
            await c.post("/api/playback/seek", params={"t": 2.0 - 0.02})
            await c.post("/api/playback/play")
            for _ in range(100):
                await asyncio.sleep(0.02)
                status = (await c.get("/api/status")).json()
                if status["state"] == "stopped":
                    break
            assert (status["state"], status["progress"]) == ("stopped", 1.0)
            await c.post("/api/playback/speed", params={"v": 1.0})
            assert (await c.post("/api/playback/play")).json()["status"] == "playing"
            status = (await c.get("/api/status")).json()
            assert status["state"] == "playing" and status["position_sec"] < 0.5

    async def test_viewer_loads_nothing_from_outside(self, client):
        # Would catch: Plotly from a CDN, which left the plots blank on a
        # robot or lab network (BRG-08, DM-40, RAINY-16).
        async with client as c:
            page = (await c.get("/")).text
            script = (await c.get("/viewer.js")).text
        assert "/viewer.js" in page
        assert "http://" not in page + script and "https://" not in page + script

    @pytest.mark.parametrize("path", ["/docs", "/redoc"])
    async def test_api_docs_say_something_without_internet(self, client, path):
        # Would catch: FastAPI's own docs pages, blank when their CDN can't
        # be reached (DM-40).
        async with client as c:
            page = (await c.get(path)).text
        assert "/openapi.json" in page and "needs the internet" in page


def _ws_scope() -> dict:
    return {
        "type": "websocket",
        "asgi": {"version": "3.0"},
        "scheme": "ws",
        "path": "/ws",
        "raw_path": b"/ws",
        "root_path": "",
        "query_string": b"",
        "headers": [],
        "server": ("testserver", 80),
        "client": ("testclient", 50000),
        "subprotocols": [],
    }


class TestWebSocketHandlerLifecycle:
    async def test_handler_returns_after_client_disconnects(self, test_bag):
        # Regression: the handler ran asyncio.gather(send_loop, receive_loop,
        # event_loop). Only receive_loop notices a disconnect; the other two
        # loop forever, so the handler never returned, its cleanup never ran,
        # and uvicorn's graceful shutdown waited on it indefinitely.
        # Driven at the raw ASGI level so the test owns both ends and can
        # bound the wait instead of hanging.
        from resurrector.bridge.server import BridgeServer

        bridge = BridgeServer(mode="playback", bag_path=test_bag, speed=10.0)
        app = bridge.create_app()
        to_app: asyncio.Queue = asyncio.Queue()
        from_app: asyncio.Queue = asyncio.Queue()
        await to_app.put({"type": "websocket.connect"})
        handler = asyncio.create_task(app(_ws_scope(), to_app.get, from_app.put))
        try:
            accept = await asyncio.wait_for(from_app.get(), timeout=30)
            assert accept["type"] == "websocket.accept"
            assert len(bridge._event_subscribers) == 1

            await to_app.put({"type": "websocket.disconnect", "code": 1001})
            await asyncio.wait_for(handler, timeout=30)
        finally:
            if not handler.done():
                handler.cancel()

        assert bridge._event_subscribers == []
