"""Whatever a request holds, the answer names what's wrong with it.

Before: a time of 1e300 s, a null character in a path, a bag ID of "abc" or a
page 10**20 bags in were each a 500, "Something went wrong in the dashboard",
and one frame request with a big width filled the computer's memory.
"""

from __future__ import annotations

import asyncio
import io
import json
import struct

import pytest
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from mcap.writer import Writer
from PIL import Image

from resurrector.dashboard.api import app
from resurrector.ingest import indexer
from tests.fixtures.ros2_definitions import DEFINITIONS
from tests.fixtures.typed_bag import FLOAT, write_typed_bag
from tests.test_images import raw_msg

START = 1_700_000_000 * 10**9
HUGE = 10**30


@pytest.fixture(scope="module")
def folder(tmp_path_factory):
    folder = tmp_path_factory.mktemp("odd")
    image = "sensor_msgs/msg/Image"
    with open(folder / "run.mcap", "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="test")
        number = w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data\n")
        whole = w.register_schema("std_msgs/msg/Int64", "ros2msg", b"int64 data\n")
        ramp, _, big = (w.register_channel(t, "cdr", s) for t, s in (
            ("/ramp", number), ("/none", number), ("/big", whole)))
        cam = w.register_channel("/cam", "cdr", w.register_schema(image, "ros2msg", DEFINITIONS[image].encode()))
        for i in range(100):
            t = START + i * 10**8
            w.add_message(ramp, t, b"\0\1\0\0" + struct.pack("<d", i), t)
            w.add_message(big, t, b"\0\1\0\0" + struct.pack("<q", 2**62 + i), t)
        w.add_message(cam, START, raw_msg("rgb8", bytes(3 * 2 * 1000), 6, h=1000, w=2), START)
        w.finish()
    return folder


@pytest.fixture
def client(folder, tmp_path, monkeypatch):
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", f"{folder}:{tmp_path}")
    client = TestClient(app, raise_server_exceptions=False)
    assert client.post("/api/scan", params={"path": str(folder)}).json()["indexed"] == 1
    return client


def send(client, method, url, body=None):
    # As text: json= refuses the NaN and infinity a script can send.
    kw = {} if body is None else {"content": json.dumps(body), "headers": {"content-type": "application/json"}}
    r = client.request(method, url, **kw)
    return r.status_code, r.text


@pytest.mark.parametrize("url, status", [
    ("/api/bags?limit=99999999999999999999", 422),
    ("/api/bags?offset=99999999999999999999", 422),
    (f"/api/bags/{HUGE**2}", 404),
    ("/api/bags/1/topics/ramp?limit=-5", 422),
    ("/api/bags/1/topics/ramp?start_sec=nan", 400),
    ("/api/bags/1/topics/ramp?start_sec=-1&end_sec=-1e300", 400),
    ("/api/bags/1/sync?topics=/ramp,/big&tolerance_ms=nan", 400),
    ("/api/bags/1/density?topic=/nope", 404),
    ("/api/bags/1/scene/pointcloud?topic=/ramp", 400),
    ("/api/bags/1/topics/cam/frame/0?width=0", 422),
    ("/api/bags/1/topics/cam/frame/0?width=-5", 422),
    ("/api/bags/1/topics/cam/frame/0?width=1000000", 422),
    ("/api/scene/urdf?path=a%00b", 400),
])
def test_a_value_that_makes_no_sense_is_refused(client, url, status):
    got, text = send(client, "GET", url)
    assert (got, "Something went wrong" in text) == (status, False), text


@pytest.mark.parametrize("url, rows", [
    ("/api/bags/1/topics/ramp?end_sec=1e300", 100),
    ("/api/bags/1/topics/ramp?start_sec=-1e300", 100),
    ("/api/bags/1/topics/ramp?start_sec=1e300", 0),
    ("/api/bags/1/sync?topics=/ramp,/big&tolerance_ms=1e300", 100),
    ("/api/bags/1/sync?topics=/ramp,/big&tolerance_ms=inf", 100),
])
def test_a_time_far_past_the_bag_is_its_end(client, url, rows):
    r = client.get(url)
    assert (r.status_code, r.json()["total"], len(r.json()["data"])) == (200, rows, rows)


@pytest.mark.parametrize("url, good, odd", [
    ("/api/transforms/preview", {"bag_id": 1, "topic": "/ramp", "column": "data", "op": "derivative"}, [
        {"bag_id": "abc"}, {"bag_id": [1]}, {"bag_id": True}, {"max_points": "abc"}, {"max_points": 2},
        {"max_points": 1.5}, {"params": [1]}, {"op": "moving_average", "params": {"window": "abc"}},
        {"op": "moving_average", "params": {"window": 0}}, {"op": "shift", "params": {"periods": "x"}},
        {"op": "scale", "params": {"factor": [1]}}, {"topic": "/none"}]),
    ("/api/compare/topics", {"bag_ids": [1, 1], "topic": "/ramp"}, [
        {"bag_ids": ["abc", 1]}, {"bag_ids": [[1], 1]}, {"offsets_sec": 5}, {"offsets_sec": [1]},
        {"offsets_sec": [None, 1]}, {"offsets_sec": [1e300, 1]}, {"labels": 5}, {"labels": ["a"]},
        {"labels": [1, 2]}, {"max_points_per_bag": "abc"}, {"max_points_per_bag": 0}]),
    ("/api/bags/1/annotations", {"text": "x", "t_sec": 1}, [
        {"t_sec": 1e30}, {"t_sec": -1e10}, {"t_sec": "abc"}, {"timestamp_ns": 2**63}, {"timestamp_ns": -1}]),
    ("/api/system/generate-demo-bag", {"name": "d", "duration_sec": 0.5}, [
        {"duration_sec": "abc"}, {"duration_sec": float("nan")}, {"duration_sec": [1]},
        {"name": "x" * 3000}, {"name": "a\0b"}]),
    ("/api/bags/1/trim", {"start_sec": 0, "end_sec": 1, "topics": ["/ramp"], "format": "csv"}, [
        {"output_path": "a\0b"}]),
    ("/api/jobs/scan", {}, [{"path": "a\0b"}]),
    ("/api/decoders", {}, [{"path": "a\0b"}]),
])
def test_an_odd_field_in_a_body_is_a_400(client, url, good, odd):
    for change in odd:
        status, text = send(client, "POST", url, {**good, **change})
        assert (status, "Something went wrong" in text) == (400, False), (change, status, text)


def test_what_is_wrong_is_named(client):
    def detail(url, body):
        return client.post(url, json=body).json()["detail"]

    preview = {"bag_id": 1, "topic": "/ramp", "column": "data", "op": "moving_average"}
    assert detail("/api/transforms/preview", {**preview, "max_points": 1}) == (
        "'max_points' must be a whole number from 3 to 1,000,000.")
    assert detail("/api/transforms/preview", {**preview, "params": {"window": "abc"}}) == (
        "window must be a whole number, got 'abc'.")
    assert detail("/api/transforms/preview", {**preview, "topic": "/none"}) == "/none has no messages in this bag."
    assert detail("/api/compare/topics", {"bag_ids": [1], "topic": "/ramp", "offsets_sec": [1, 2]}) == (
        "'offsets_sec' must be a list with a number of seconds for each bag")


@pytest.mark.parametrize("params", [
    {"op": "moving_average", "params": {"window": HUGE}}, {"op": "shift", "params": {"periods": HUGE}},
    {"op": "shift", "params": {"periods": -HUGE}},
])
def test_a_transform_over_more_than_the_topic_has_no_values(client, params):
    r = client.post("/api/transforms/preview", json={"bag_id": 1, "topic": "/ramp", "column": "data", **params})
    assert r.status_code == 200 and not any(v for row in r.json()["head"] for k, v in row.items() if k != "t_sec")


@pytest.mark.parametrize("name", ["a\0.mcap", "x" * 400 + ".mcap"])
def test_an_upload_needs_a_name_a_file_can_have(client, tmp_path, name):
    r = client.post("/api/bags/upload", params={"filename": name}, content=b"junk")
    assert r.status_code == 400 and "The file's name" in r.json()["detail"]
    assert not (tmp_path / "home" / "uploads").exists()


def test_a_small_plot_keeps_extremes_before_endpoints(tmp_path, monkeypatch):
    """A single bucket can hold four different samples. The limit includes the ends."""
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    client = TestClient(app)
    for scale in (0, 1):
        bag = write_typed_bag(tmp_path / f"{scale}.mcap", {"/x": FLOAT}, [
            (i * 10**6, "/x", {"data": float(scale * v)}) for i, v in enumerate([0, 9, -7, 1])])
        assert client.post("/api/scan", params={"path": str(bag)}).json()["indexed"] == 1

    for limit in (1, 2, 3, 4):
        r = client.post("/api/compare/topics", json={
            "bag_ids": [1, 2], "topic": "/x", "layout": "series", "diff": "data", "max_points_per_bag": limit})
        answer = r.json()
        assert answer["downsampled"] == [limit < 4] * 2
        assert len(answer["series"][0]["data"]["v"]) <= limit
        for line in (answer["series"][1]["data"], answer["diff"]):
            assert len(line["v"]) == len(line["t"]) == limit
            if limit >= 2:
                assert {9, -7} <= set(line["v"])

    url = "/api/bags/2/topics/x?max_points=3"
    rows = client.get(url).json()["data"]
    line = client.get(url + "&layout=series").json()["series"]["data"]
    preview = client.post("/api/transforms/preview", json={
        "bag_id": 2, "topic": "/x", "max_points": 3, "expression": 'pl.col("data")'}).json()
    assert [row["data"] for row in rows] == line["v"] == [0, 9, -7]
    assert preview["t_sec"] == line["t"] == [0, .001, .002]


def test_an_export_faster_than_the_recording_keeps_every_message(client, tmp_path):
    for hz in ("1e9", "1e300"):
        r = client.post("/api/bags/1/export", params={
            "topics": "/ramp", "format": "csv", "output_dir": str(tmp_path / hz), "downsample_hz": hz})
        assert r.status_code == 200, r.text
        assert len(next((tmp_path / hz).glob("*.csv")).read_text().splitlines()) == 101


def test_a_frame_never_grows_past_the_largest_side(client):
    # 2 x 1000 pixels at a width of 4096 would be 2 million rows: 25 GB.
    r = client.get("/api/bags/1/topics/cam/frame/0?width=4096")
    assert r.status_code == 200 and Image.open(io.BytesIO(r.content)).size == (8, 4096)


def test_a_synced_table_says_what_it_rounds_and_leaves_out(client):
    """Would have caught: no "notes" where an export of the same table has them."""
    rounded = client.get("/api/bags/1/sync", params={"topics": "/ramp,/big"}).json()  # /ramp is the anchor
    assert any(n.startswith("/big has integers") and "rounds them" in n for n in rounded["notes"]), rounded["notes"]
    left_out = client.get("/api/bags/1/sync", params={"topics": "/ramp,/none"}).json()
    assert left_out["total"] == 100 and any(n.startswith("/none has no messages") for n in left_out["notes"])
    nothing = client.get("/api/bags/1/sync", params={"topics": "/none"}).json()
    assert (nothing["total"], nothing["data"], nothing["columns"]) == (0, [], ["timestamp_ns"])
    assert nothing["notes"] == ["None of the topics (/none) has a message in this range, so the synced table is empty."]


def test_an_id_no_index_can_hold_is_not_there(client, tmp_path):
    index = indexer.BagIndex(tmp_path / "home" / "index.db")
    try:
        assert index.get_bag(HUGE) is None and index.get_bag(1) is not None
    finally:
        index.close()


def test_statistics_give_huge_integers_as_recorded(client):
    """Would catch: 4611686018427388000 as the lowest of a field that starts at ...387904."""
    [big] = client.get("/api/bags/1/stats?topic=/big").json()["fields"]
    assert big["exact"] == {"min": str(2**62), "max": str(2**62 + 99)}
    [ramp] = client.get("/api/bags/1/stats?topic=/ramp").json()["fields"]
    assert (ramp["exact"], ramp["min"], ramp["max"]) == ({}, 0, 99)


@pytest.mark.parametrize("ask,first", [
    (lambda c: c.get("/api/bags/1/topics/big?limit=3"), 0),
    (lambda c: c.get("/api/bags/1/topics/big?limit=3&offset=1"), 1),
    (lambda c: c.get("/api/bags/1/topics/big?max_points=1000"), 0),
    (lambda c: c.get("/api/bags/1/sync?topics=/big&limit=3"), 0),
    (lambda c: c.post("/api/transforms/preview", json={
        "bag_id": 1, "topic": "/big", "expression": 'pl.col("data")'}), 0),
    (lambda c: c.post("/api/transforms/preview", json={
        "bag_id": 1, "topic": "/big", "expression": 'pl.col("data")', "start_sec": 0.2}), 2),
    (lambda c: c.post("/api/transforms/preview", json={
        "bag_id": 1, "topic": "/big", "expression": 'pl.col("data").min()'}), 0),
], ids=["messages", "messages-next-page", "messages-max-points", "sync", "query", "query-window", "query-one-value"])
def test_tables_have_huge_integers_as_recorded(client, ask, first):
    """Would catch: 4611686018427387904 on every row of a counter, as a JavaScript number reads it."""
    exact = {name: v for name, v in ask(client).json()["exact"].items() if name != "timestamp_ns"}
    [values] = exact.values()
    assert values[:3] == [str(2**62 + first + i) for i in range(3)][:len(values)]


def test_tables_have_other_numbers_as_numbers(client):
    """Would catch: text for every integer, or an answer without the key."""
    rows = client.get("/api/bags/1/topics/ramp?limit=3").json()
    assert list(rows["exact"]) == ["timestamp_ns"]
    query = {"bag_id": 1, "topic": "/ramp", "expression": 'pl.col("data").len()'}
    assert client.post("/api/transforms/preview", json=query).json()["exact"] == {}


@pytest.mark.parametrize("op", ["integral", "low_pass", "derivative"])
def test_the_way_round_the_size_limit_gives_the_same_numbers(client, monkeypatch, op):
    """Would catch: "apply_transform per chunk", which starts an integral anew at each chunk."""
    from resurrector import BagFrame
    from resurrector.core import bag_frame
    from resurrector.core.transforms import apply_transform

    ask = {"bag_id": 1, "topic": "/ramp", "column": "data", "op": op}
    path = client.get("/api/bags/1").json()["path"]
    whole = client.post("/api/transforms/preview", json=ask).json()
    monkeypatch.setattr(bag_frame, "LARGE_TOPIC_THRESHOLD", 50)
    r = client.post("/api/transforms/preview", json=ask)
    told = r.json()["detail"]
    assert r.status_code == 413 and "per chunk" not in told
    call = "apply_transform(bf['/ramp'].to_polars(force=True), ...)"
    assert call in told, told
    bf = BagFrame(path)
    assert apply_transform(bf["/ramp"].to_polars(force=True), "data", op)[-1] == pytest.approx(
        whole["data"][-1][whole["label"]])


NAMES = ["imu", "/imu", "/a b", "/pct%20x", "/q?x=1#h", "no/slash", "/x/frame/0", "/é", "/a,b", "/a"]


def test_repeated_scalar_parameters_do_not_discard_earlier_values(client, tmp_path):
    topics = ["/ramp", "/big"]
    dest = tmp_path / "out"
    for answer in (client.get("/api/bags/1/sync", params={"topics": topics}),
                   client.get("/api/bags/1/sync", params={"topic": topics, "anchor": topics}),
                   client.get("/api/bags/1/stats", params={"topic": topics}),
                   client.post("/api/bags/1/export", params={"topics": topics, "output_dir": str(dest)})):
        assert answer.status_code == 400 and "only once" in answer.text, answer.text
    assert not dest.exists()


def test_ambiguous_topic_lists_need_exact_names(tmp_path, monkeypatch):
    """A non-ROS MCAP topic /x,/y must not replace the user's two selected topics."""
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    names = ["/x", "/y", "/x,/y"]
    path = write_typed_bag(tmp_path / "topics.mcap", dict.fromkeys(names, FLOAT), [
        (0, name, {"data": float(i)}) for i, name in enumerate(names)])
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(path)}).json()["indexed"] == 1
    sync, export = "/api/bags/1/sync", "/api/bags/1/export"
    dest = tmp_path / "out"
    options = {"output_dir": str(dest), "format": "csv"}
    for r in [client.get(sync, params={"topics": "/x,/y"}),
              client.post(export, params={**options, "topics": "/x,/y"})]:
        assert r.status_code == 400 and "Ambiguous" in r.text
    assert client.post(export, params={**options, "topic": ""}).status_code == 400
    assert client.get(sync, params={"topics": "/x", "topic": "/y"}).status_code == 400
    for topics in [names[:2], names[1:]]:
        r = client.get(sync, params={"topic": topics, "anchor": topics[1]})
        assert r.status_code == 200 and len(r.json()["columns"]) == 3, r.text
    r = client.post(export, params={**options, "topic": names[:2]})
    assert r.status_code == 200, r.text
    assert {f.name for f in dest.glob("*.csv")} == {"x.csv", "y.csv"}
    single = tmp_path / "single"
    r = client.post(export, params={**options, "output_dir": str(single), "topic": names[2]})
    assert r.status_code == 200, r.text
    [csv] = single.glob("*.csv")
    assert float(csv.read_text().splitlines()[1].split(",")[-1]) == 2.0


def test_a_topic_is_found_by_its_exact_name(tmp_path, monkeypatch):
    """Would catch: a bag that wasn't recorded by ROS, whose topic `imu` is "/imu not found"."""
    from urllib.parse import quote

    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    image = ("sensor_msgs/msg/CompressedImage", DEFINITIONS["sensor_msgs/msg/CompressedImage"])
    picture = io.BytesIO()
    Image.new("RGB", (32, 24), "red").save(picture, "JPEG")
    frame = {"header": {"stamp": {"sec": 0, "nanosec": 0}, "frame_id": ""}, "format": "jpeg",
             "data": picture.getvalue()}
    write_typed_bag(tmp_path / "named.mcap", {**dict.fromkeys(NAMES, FLOAT), "cam": image, "/cam%2F": image}, [
        *((START + i, name, {"data": float(i)}) for i, name in enumerate(NAMES)),
        (START, "cam", frame), (START, "/cam%2F", frame)])
    assert TestClient(app).post("/api/scan", params={"path": str(tmp_path)}).json()["indexed"] == 1

    async def check():  # TestClient unquotes an address twice; a server does it once
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://localhost") as client:
            for i, name in enumerate(NAMES):
                answer = await client.get(f"/api/bags/1/topics/{quote(name)}")
                assert answer.status_code == 200, answer.text
                assert answer.json()["data"][0]["data"] == i, name
                stats = await client.get("/api/bags/1/stats", params={"topic": name})
                assert stats.json()["topic"] == name
            for asked in ("/a,b,/a", "/a, /a,b", "/imu,/a,b,/a"):
                answer = await client.get("/api/bags/1/sync", params={"topics": asked})
                assert answer.status_code == 200, answer.text
                assert len(answer.json()["columns"]) == asked.count("/") + 1, answer.text
                answer = await client.post("/api/bags/1/export", params={
                    "topics": asked, "format": "csv", "output_dir": str(tmp_path / "o"), "overwrite": True})
                assert len(list((tmp_path / "o").glob("*.csv"))) == asked.count("/"), answer.text
                answer = await client.post("/api/bags/1/export", params={
                    "topics": " , ", "output_dir": str(tmp_path / "o")})
                assert answer.status_code == 400 and "at least one topic" in answer.text
            answer = await client.get("/api/bags/1/topics/a%20b")  # the / can be left out
            assert answer.json()["data"][0]["data"] == 2
            for name in ("cam", "/cam%2F"):
                for route in ("frame/0", "thumbnail"):
                    answer = await client.get(f"/api/bags/1/topics/{quote(name)}/{route}")
                    assert answer.headers["content-type"] == "image/jpeg", answer.text

    asyncio.run(check())
