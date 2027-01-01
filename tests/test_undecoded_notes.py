"""Messages that don't decode, on a topic whose others do: every page that
shows the topic says how many, and still shows what there is."""

from __future__ import annotations

import json
import os
import struct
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
            w.add_message(channels[channel.id], m.log_time, data, m.publish_time, m.sequence)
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


@pytest.mark.parametrize("route", ROUTES)
def test_the_fields_a_table_leaves_out_are_no_note(api, bags, route):
    """Would catch: "1 field is not in the table: names. Read it with iter_messages()"
    as a warning over a chart, two lines above the page's own line for it."""
    path = bags / f"names_{route.replace(' ', '_')}.mcap"  # the core says it once for each bag and topic
    kind, fields = STATUS
    write_typed_bag(path, {"/status": (kind, fields + "string[] names\n")}, [
        (i * 10_000_000, "/status", {"mode": "AUTO", "temp": i * .1, "names": ["a", "b"]}) for i in range(50)])
    assert api.post("/api/scan", params={"path": str(path)}).status_code == 200
    [bag] = [b["id"] for b in api.get("/api/bags").json() if b["path"] == str(path)]
    r = ROUTES[route](api, bag)
    assert r.status_code == 200 and r.json()["notes"] == [], r.text[:500]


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


@pytest.mark.parametrize("name, n", [("half.mcap", 500), ("first.mcap", 2)])
def test_the_bridge_counts_a_message_once_however_often_it_plays(bags, name, n):
    """Would catch: one damaged message counted 17 times with --loop."""
    from fastapi.testclient import TestClient

    from resurrector.bridge.server import create_bridge_app

    app = create_bridge_app(mode="playback", bag_path=bags / name, speed=100, topics=["/status"], loop_playback=True)
    with TestClient(app, base_url="http://localhost") as client:
        client.post("/api/playback/play")
        time.sleep(1)  # the bag takes 0.1
        assert client.get("/api/status").json()["failed_to_decode"]["/status"]["messages"] == n


def test_the_bridge_counts_a_latched_message_once_however_often_it_seeks(tmp_path):
    """A latched message is sent again after each seek past it."""
    from fastapi.testclient import TestClient

    from resurrector.bridge.server import create_bridge_app
    from tests.test_trim import _robot_bag

    path = cut_short(_robot_bag(tmp_path / "robot.mcap"), tmp_path / "cut.mcap", "/tf_static", {1, 2})
    with TestClient(create_bridge_app(bag_path=path, speed=20), base_url="http://localhost") as client:
        for t in (4, 5, 0, 4, 2):
            client.post(f"/api/playback/seek?t={t}")
            client.post("/api/playback/play")
            time.sleep(.4)
        assert client.get("/api/status").json()["failed_to_decode"]["/tf_static"]["messages"] == 2


def test_an_overlay_with_a_bag_where_nothing_decodes_draws_the_other(api, bags):
    """Would catch: "No message on /status could be decoded", without which bag, and no overlay."""
    path = cut_short(bags / "whole.mcap", bags / "none.mcap", "/status", range(1000))
    assert api.post("/api/scan", params={"path": str(path)}).status_code == 200
    ids = {b["label"]: b["id"] for b in api.get("/api/bags").json()}
    for layout in ("series", "rows"):
        ask = lambda *names: api.post("/api/compare/topics", json={  # noqa: E731
            "bag_ids": [ids[n] for n in names], "topic": "/status", "layout": layout})
        r = ask("none.mcap", "whole.mcap")
        assert r.status_code == 200, r.text
        [note] = r.json()["notes"]
        assert note.startswith("none.mcap: No message on /status in none.mcap could be decoded")
        if layout == "series":
            assert (r.json()["series"][0], r.json()["totals"]) == ({}, [1000, 1000])
            assert len(r.json()["series"][1]["temp"]["v"]) == 1000
        else:
            assert {row["bag_label"] for row in r.json()["data"]} == {"whole.mcap"}
        r = ask("none.mcap")
        assert r.status_code == 400 and "in none.mcap could be decoded" in r.text


def _payloads() -> dict[str, tuple[str, bytes]]:
    import numpy as np

    from resurrector.demo import sample_bag as demo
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
        "imu": ("sensor_msgs/msg/Imu", demo._encode_imu_message(1, 2, *(float(i) for i in range(10)))),
        "joints": ("sensor_msgs/msg/JointState", demo._encode_joint_state(1, 2, ["a", "b"], *[[.1, .2]] * 3)),
        "laser": ("sensor_msgs/msg/LaserScan", demo._encode_laser_scan(1, 2, [1.0] * 8, [2.0] * 8)),
        "image": ("sensor_msgs/msg/Image", demo._encode_image(1, 2, 4, 3, bytes(36))),
        "jpeg": ("sensor_msgs/msg/CompressedImage", demo._encode_compressed_image(1, 2, bytes(40))),
    }


BUILT_IN = ("tf", "marker", "markers", "cloud", "imu", "joints", "laser", "image", "jpeg")


def _one_cut(path, kind, defined, size):
    """20 messages of a kind on /x at 10 Hz, the eighth cut to ``size`` bytes."""
    from mcap.writer import Writer

    from resurrector.ingest.parser import _LAYOUTS

    name, whole = _payloads()[kind]
    text = _LAYOUTS.get(name.replace("/msg/", "/"), "float64 data") if defined else ""
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="test")
        channel = w.register_channel("/x", "cdr", w.register_schema(name, "ros2msg" if defined else "", text.encode()))
        for i in range(20):
            w.add_message(channel, i * 10**8, whole[:size] if i == 7 else whole, i * 10**8)
        w.finish()
    return path


@pytest.mark.parametrize("cut", ["no bytes", "2 bytes", "6 bytes", "half", "one short"])
@pytest.mark.parametrize("kind, defined", [("float", True), *(
    (kind, defined) for kind in BUILT_IN for defined in (True, False))])
def test_a_message_that_ends_early_is_counted_whatever_its_type(tmp_path, kind, defined, cut):
    """Would catch: a cut /tf, Marker or PointCloud2 message read as one without
    transforms or points, and one under 4 bytes as a message without fields."""
    from resurrector import BagFrame
    from resurrector.ingest.parser import DECODE_FAILURES

    whole = _payloads()[kind][1]
    size = {"no bytes": 0, "2 bytes": 2, "6 bytes": 6, "half": len(whole) // 2, "one short": len(whole) - 1}[cut]
    path = _one_cut(tmp_path / "b.mcap", kind, defined, size)

    def failures(read) -> list:
        seen: dict[str, list] = {}
        token = DECODE_FAILURES.set(seen)
        try:
            read()
        finally:
            DECODE_FAILURES.reset(token)
        return list(seen.values())

    view = BagFrame(path)["/x"]
    # Its header, which is what a table has, is whole.
    data_cut = kind == "cloud" and cut == "half" or kind in ("cloud", "image", "jpeg") and cut == "one short"
    for read in (lambda: list(view.iter_chunks()), lambda: list(view.iter_messages())):
        found = failures(read)
        assert [n for n, _ in found] == ([] if data_cut else [1])
        assert all(error for _, error in found)
    assert view.to_polars().height == 20


@pytest.fixture(scope="module")
def cut_by_type(tmp_path_factory):
    d = tmp_path_factory.mktemp("cut")
    return {(kind, size): _one_cut(d / f"{kind}_{size}.mcap", kind, True, size) for kind in BUILT_IN for size in (2, 40)}


def _rows(path):
    import polars as pl

    return pl.read_csv(path / "x.csv").height


READERS = {
    "to_polars": lambda bag, out: bag["/x"].to_polars().height,
    "sync eager": lambda bag, out: bag.sync(["/x"], engine="eager").height,
    "sync streaming": lambda bag, out: bag.sync(["/x"], engine="streaming").height,
    "csv": lambda bag, out: _rows(bag.export(["/x"], format="csv", output=out / "o")),
    **{fmt: lambda bag, out, fmt=fmt: bag.export(["/x"], format=fmt, output=out / "o") and 20
       for fmt in ("parquet", "hdf5", "numpy")},
}


@pytest.mark.parametrize("size", [2, 40])
@pytest.mark.parametrize("kind", BUILT_IN)
def test_the_others_are_read_whatever_reads_them(cut_by_type, tmp_path, kind, size):
    """Would catch: "KeyError: 'header'" from every table, export, tool and chart
    of a topic, for one IMU message of 2 bytes among good ones."""
    from resurrector import BagFrame

    bag = BagFrame(cut_by_type[kind, size])
    assert {name: read(bag, tmp_path / name) for name, read in READERS.items()} == dict.fromkeys(READERS, 20)


@pytest.mark.parametrize("size", [2, 40])
@pytest.mark.parametrize("kind", BUILT_IN)
def test_the_others_are_shown_on_each_page_and_by_each_tool(cut_by_type, tmp_path, monkeypatch, kind, size):
    from fastapi.testclient import TestClient

    from resurrector.agent import tools
    from resurrector.dashboard import api

    bag = cut_by_type[kind, size]
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", os.pathsep.join([str(bag.parent), str(tmp_path)]))
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "out"))
    client = TestClient(api.app, base_url="http://localhost")
    assert client.post("/api/scan", params={"path": str(bag)}).json()["indexed"] == 1
    url = "/api/bags/1/topics/x"
    for r in (client.get(url, params={"layout": "series"}), client.get(url, params={"offset": 0, "limit": 50}),
              client.get("/api/bags/1/stats", params={"topic": "/x"}),
              client.post("/api/compare/topics", json={"bag_ids": [1, 1], "topic": "/x", "layout": "series"})):
        assert r.status_code == 200, r.text
        assert "1 message of type" in str(r.json()["notes"]), r.json()["notes"]
    for tool, args in (("topic_stats", {"topic": "/x"}), ("export", {"topics": ["/x"], "format": "csv"})):
        answer = tools.call(tool, {"bag": str(bag), **args})
        assert "error" not in answer and answer["decode_failures"], answer


def test_a_decoder_that_returns_other_fields_for_some_messages(tmp_path):
    """As many of them: the row maker's shortcut for one shape took it for that one."""
    from resurrector import BagFrame, register_decoder, unregister_decoder

    path = write_typed_bag(tmp_path / "b.mcap", {"/x": ("acme/msg/Two", "float64 data\n")}, [
        (i * 10**8, "/x", {"data": float(i)}) for i in range(6)])
    odd = lambda data: struct.unpack_from("<d", data, 4)[0] % 2  # noqa: E731
    register_decoder("acme/msg/Two", lambda data: {"a": 1.0} if odd(data) else {"b": 2.0})
    try:
        df = BagFrame(path)["/x"].to_polars()
    finally:
        unregister_decoder("acme/msg/Two")
    assert df["a"].drop_nulls().len() == df["b"].drop_nulls().len() == 3


def test_another_look_at_the_messages_says_nothing(bags, caplog):
    """Would catch: "500 messages failed to decode" a second time, from a read that only looks up an action or a type."""
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.streaming import quietly

    chunks = BagFrame(bags / "half.mcap")["/status"].iter_chunks
    assert sum(c.height for c in quietly(chunks(300))) == 1000 and caplog.messages == []
    assert sum(c.height for c in chunks(300)) == 1000
    assert len(caplog.messages) == 2 and caplog.messages[1].startswith("500 messages of type 'acme_msgs/msg/Status' failed"), caplog.messages


def test_a_look_ahead_in_a_read_is_no_part_of_it(bags, caplog):
    """Would catch: the messages that a second read looks at first counted as its own, and its own as new ones."""
    from resurrector.core.bag_frame import BagFrame
    from resurrector.ingest.parser import DECODE_FAILURES, FailuresSaid, peeking

    chunks = BagFrame(bags / "half.mcap")["/status"].iter_chunks

    def after_a_look():
        with peeking():
            list(chunks(300))
        yield from chunks(300)

    said, counts = FailuresSaid(), {}
    token = DECODE_FAILURES.set(counts)
    try:
        for read in chunks(300), after_a_look():
            list(said.read(read))
        said.close()
    finally:
        DECODE_FAILURES.reset(token)
    assert [n for n, _ in counts.values()] == [500] and len(caplog.messages) == 2, (counts, caplog.messages)
