"""Messages that don't decode, on a topic whose others do: every page that
shows the topic says how many, and still shows what there is."""

from __future__ import annotations

import json
import time

import pytest

from tests.fixtures.typed_bag import FLOAT, TEXT, write_typed_bag

STATUS = ("acme_msgs/msg/Status", "string mode\nfloat64 temp\n")
HALF = "500 messages of type acme_msgs/msg/Status failed to decode, so they have no values here. The first error: "


def cut_short(src, dst, topic, which):
    """A copy of ``src`` in which the messages ``which`` of ``topic`` are 6 bytes long."""
    from mcap.reader import make_reader
    from mcap.writer import Writer

    with open(src, "rb") as f, open(dst, "wb") as g:
        w = Writer(g)
        w.start(profile="ros2", library="test")
        schemas, channels, seen = {}, {}, {}
        for schema, channel, m in make_reader(f).iter_messages():
            if channel.id not in channels:
                schemas.setdefault(schema.id, w.register_schema(schema.name, schema.encoding, schema.data))
                channels[channel.id] = w.register_channel(channel.topic, channel.message_encoding, schemas[schema.id])
            i = seen[channel.topic] = seen.get(channel.topic, -1) + 1
            data = m.data[:6] if channel.topic == topic and i in which else m.data
            w.add_message(channels[channel.id], m.log_time, data, m.publish_time)
        w.finish()
    return dst


@pytest.fixture(scope="module")
def bags(tmp_path_factory):
    d = tmp_path_factory.mktemp("bags")
    whole = d / "whole"
    write_typed_bag(whole, {"/status": STATUS, "/ramp": FLOAT}, [
        (i * 10_000_000, topic, {"mode": "AUTO", "temp": 20 + i * .01} if topic == "/status" else {"data": float(i)})
        for i in range(1000) for topic in ("/status", "/ramp")])
    text = d / "text"
    write_typed_bag(text, {"/log": TEXT}, [(i * 10_000_000, "/log", {"data": f"line {i}"}) for i in range(3000)])
    cut_short(whole, d / "half.mcap", "/status", range(500, 1000))
    cut_short(whole, d / "one.mcap", "/status", {3})
    cut_short(whole, d / "first.mcap", "/status", {0, 1})
    cut_short(text, d / "log_first.mcap", "/log", {0})
    cut_short(text, d / "log_middle.mcap", "/log", range(1000, 2000))
    whole.rename(d / "whole.mcap")
    text.unlink()
    return d


@pytest.fixture
def api(bags, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from resurrector.dashboard import api

    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(bags))
    client = TestClient(api.app, base_url="http://localhost")
    assert client.post("/api/scan", params={"path": str(bags)}).status_code == 200
    client.id = {b["label"]: b["id"] for b in client.get("/api/bags").json()}
    return client


def _transform(**what):
    return lambda c, i: c.post("/api/transforms/preview", json={"bag_id": i, "topic": "/status", **what})


def _compare(**what):
    return lambda c, i: c.post("/api/compare/topics", json={
        "bag_ids": [c.id["whole.mcap"], i], "topic": "/status", **what})


ROUTES = {
    "plot": lambda c, i: c.get(f"/api/bags/{i}/topics/status", params={"layout": "series"}),
    "plot of few points": lambda c, i: c.get(f"/api/bags/{i}/topics/status", params={"layout": "series", "max_points": 50}),
    "table for a plot": lambda c, i: c.get(f"/api/bags/{i}/topics/status", params={"max_points": 50}),
    "page": lambda c, i: c.get(f"/api/bags/{i}/topics/status", params={"offset": 0, "limit": 1000}),
    "statistics": lambda c, i: c.get(f"/api/bags/{i}/stats", params={"topic": "/status"}),
    "transform": _transform(op="derivative", column="temp"),
    "query": _transform(expression="pl.col('temp') * 2"),
    "one value": _transform(expression="pl.col('temp').mean()"),
    "overlay": _compare(layout="series"),
    "overlay with a difference": _compare(layout="series", diff="temp"),
    "overlay table": _compare(),
}


@pytest.mark.parametrize("route", ROUTES)
def test_each_route_says_how_many_and_only_once(api, route):
    r = ROUTES[route](api, api.id["half.mcap"])
    assert r.status_code == 200, r.text
    [note] = r.json()["notes"]
    assert note.removeprefix("half.mcap: ").startswith(HALF)
    assert note.startswith("half.mcap: ") == route.startswith("overlay")  # which of the two bags
    [note] = ROUTES[route](api, api.id["one.mcap"]).json()["notes"]
    assert "1 message of type acme_msgs/msg/Status failed to decode, so it has no values here." in note


@pytest.mark.parametrize("route", ROUTES)
def test_no_note_where_everything_decodes_and_the_same_answer_twice(api, route):
    assert ROUTES[route](api, api.id["whole.mcap"]).json()["notes"] == []
    first, again = (ROUTES[route](api, api.id["half.mcap"]).json() for _ in range(2))  # the second from the cache
    assert json.dumps(first) == json.dumps(again)


@pytest.mark.parametrize("name", ["log_first.mcap", "log_middle.mcap"])
def test_a_text_topic_is_one_whichever_message_is_damaged(api, name):
    r = api.get(f"/api/bags/{api.id[name]}/topics/log", params={"layout": "series"}).json()
    assert r["text"] == ["data"]  # [] is "nothing to show here" on the pages


@pytest.mark.parametrize("name, offset", [("log_first.mcap", 0), ("log_middle.mcap", 0), ("log_middle.mcap", 1000)])
def test_every_page_of_messages_has_the_topics_columns(api, name, offset):
    r = api.get(f"/api/bags/{api.id[name]}/topics/log", params={"offset": offset, "limit": 50}).json()
    assert r["columns"] == ["timestamp_ns", "data"] and len(r["data"]) == 50
    assert (r["data"][0]["data"] is None) == (name == "log_first.mcap" or offset == 1000)


def test_an_overlay_says_how_many_messages_it_is_of(api):
    ids = [api.id["whole.mcap"], api.id["half.mcap"]]
    ask = lambda **more: api.post("/api/compare/topics", json={  # noqa: E731
        "bag_ids": ids, "topic": "/ramp", "layout": "series", **more}).json()
    assert (ask()["totals"], ask()["downsampled"]) == ([1000, 1000], [False, False])
    assert ask(max_points_per_bag=100)["downsampled"] == [True, True]


@pytest.mark.parametrize("name, n", [("half.mcap", 500), ("first.mcap", 2), ("whole.mcap", 0)])
def test_the_bridge_counts_them_and_notes_the_topic_by_one_that_decodes(bags, name, n):
    from fastapi.testclient import TestClient

    from resurrector.bridge.server import create_bridge_app

    app = create_bridge_app(mode="playback", bag_path=bags / name, speed=20, topics=["/status"])
    with TestClient(app, base_url="http://localhost") as client, client.websocket_connect("/ws") as ws:
        ws.send_json({"type": "playback_control", "action": "play"})
        give_up = time.monotonic() + 30
        while (status := client.get("/api/status").json())["state"] != "stopped" or status["progress"] < 1:
            assert time.monotonic() < give_up, status
            time.sleep(.02)
        failed = status["failed_to_decode"]
        assert {topic: f["messages"] for topic, f in failed.items()} == ({"/status": n} if n else {})
        assert all(f["first_error"] for f in failed.values())
        [topic] = client.get("/api/topics").json()["available"]
        assert "note" not in topic  # its other messages plot whole


def _payloads() -> dict[str, tuple[str, bytes]]:
    import numpy as np

    from tests.test_scene import _build_pointcloud2, _build_tf_message
    from tests.test_scene_markers import build_marker, build_marker_array

    marker = {"points": [(1.0, 2.0, 3.0)] * 5, "text": "path"}
    edge = 0, (1.0, 2.0, 3.0), (0.0, 0.0, 0.0, 1.0)
    return {
        "float": ("std_msgs/msg/Float64", bytes.fromhex("000100000000000000000440")),
        "tf": ("tf2_msgs/msg/TFMessage", _build_tf_message([("map", "base", *edge), ("base", "arm", *edge)])),
        "marker": ("visualization_msgs/msg/Marker", build_marker(**marker)),
        "markers": ("visualization_msgs/msg/MarkerArray", build_marker_array([marker, marker])),
        "cloud": ("sensor_msgs/msg/PointCloud2", _build_pointcloud2(np.ones((50, 3), np.float32))),
    }


@pytest.mark.parametrize("cut", ["no bytes", "2 bytes", "6 bytes", "half", "one short"])
@pytest.mark.parametrize("kind, defined", [("float", True), *(
    (kind, defined) for kind in ("tf", "marker", "markers", "cloud") for defined in (True, False))])
def test_a_message_that_ends_early_is_counted_whatever_its_type(tmp_path, kind, defined, cut):
    """Would catch: a cut /tf, Marker or PointCloud2 message read as one without
    transforms or points, and one under 4 bytes as a message without fields."""
    from mcap.writer import Writer

    from resurrector import BagFrame
    from resurrector.ingest.parser import _LAYOUTS, DECODE_FAILURES

    name, whole = _payloads()[kind]
    size = {"no bytes": 0, "2 bytes": 2, "6 bytes": 6, "half": len(whole) // 2, "one short": len(whole) - 1}[cut]
    layout = _LAYOUTS.get(name.replace("/msg/", "/"), "float64 data")
    text = layout if defined else ""
    path = tmp_path / "b.mcap"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="test")
        channel = w.register_channel("/x", "cdr", w.register_schema(name, "ros2msg" if defined else "", text.encode()))
        for i in range(20):
            w.add_message(channel, i * 10**8, whole[:size] if i == 7 else whole, i * 10**8)
        w.finish()

    def failures(read) -> list:
        seen: dict[str, list] = {}
        token = DECODE_FAILURES.set(seen)
        try:
            read()
        finally:
            DECODE_FAILURES.reset(token)
        return list(seen.values())

    view = BagFrame(path)["/x"]
    points_cut = kind == "cloud" and cut in ("half", "one short")  # its header, which is what a table has, is whole
    for read in (lambda: list(view.iter_chunks()), lambda: list(view.iter_messages())):
        found = failures(read)
        assert [n for n, _ in found] == ([] if points_cut else [1])
        assert all(error for _, error in found)
    assert view.to_polars().height == 20
