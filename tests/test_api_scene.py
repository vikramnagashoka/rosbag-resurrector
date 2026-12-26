"""Tests for the dashboard's 3D scene endpoints (Sub-feature 3.1 + 3.2).

- GET /api/bags/{id}/scene/topics categorizes topics by 3D-relevance
- GET /api/bags/{id}/scene/tf-tree resolves the TF tree at a timestamp
- GET /api/bags/{id}/scene/pointcloud decodes a PointCloud2 message
- 404 on unknown bag IDs / topic names
- max_points caps the response payload size
"""

from __future__ import annotations

import os
import struct
import tempfile
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from resurrector.core.bag_frame import BagFrame
from resurrector.ingest.indexer import BagIndex
from resurrector.ingest.parser import parse_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures import odd_bags
from tests.fixtures.ros2_definitions import DEFINITIONS
from tests.fixtures.scene_bag import generate_scene_bag
from tests.fixtures.typed_bag import write_typed_bag
from tests.test_cdr_reference import _header, _write_bag


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def indexed_scene_bag(tmp_dir):
    bag_path = generate_scene_bag(tmp_dir / "scene.mcap")
    db_path = tmp_dir / "scene.db"
    index = BagIndex(db_path)
    scanned = scan_path(bag_path)[0]
    parser = parse_bag(bag_path)
    metadata = parser.get_metadata()
    bag_id = index.upsert_bag(scanned, metadata)
    bf = BagFrame(bag_path)
    index.update_health_score(bag_id, bf.health_report().score)
    index.close()
    return bag_path, db_path, bag_id


@pytest.fixture
def app_client(indexed_scene_bag, monkeypatch):
    _, db_path, _ = indexed_scene_bag
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db_path))
    monkeypatch.setenv(
        "RESURRECTOR_ALLOWED_ROOTS",
        os.pathsep.join([tempfile.gettempdir(), str(Path.home())]),
    )
    import importlib
    from resurrector.dashboard import api as api_module
    importlib.reload(api_module)
    transport = ASGITransport(app=api_module.app)
    return AsyncClient(transport=transport, base_url="http://test")


@pytest.mark.asyncio
class TestSceneTopicsEndpoint:
    async def test_categorizes_known_topics(self, app_client, indexed_scene_bag):
        async with app_client as client:
            r = await client.get(f"/api/bags/{indexed_scene_bag[2]}/scene/topics")
        assert r.status_code == 200
        body = r.json()
        assert body["tf"] == ["/tf"]
        assert body["tf_static"] == ["/tf_static"]
        assert body["pointclouds"] == ["/lidar/points"]
        assert body["images"] == []
        assert body["markers"] == []

    async def test_names_the_topics_without_a_message(self, app_client, tmp_dir):
        """Would catch: a 3D view that opens on a cloud nobody sent, next to one that has messages."""
        cloud = ("sensor_msgs/msg/PointCloud2", DEFINITIONS["sensor_msgs/msg/PointCloud2"])
        bag = write_typed_bag(tmp_dir / "clouds.mcap",
                              {"/lidar/a": cloud, "/lidar/b": cloud, "/quiet": ("std_msgs/msg/String", "string data")},
                              [(0, "/lidar/b", {"header": _header("m")})])
        async with app_client as client:
            assert (await client.post("/api/scan", params={"path": str(bag)})).status_code == 200
            topics = (await client.get("/api/bags/2/scene/topics")).json()
        assert topics["pointclouds"] == ["/lidar/a", "/lidar/b"] and topics["silent"] == ["/lidar/a"]

    async def test_unknown_bag_returns_404(self, app_client):
        async with app_client as client:
            r = await client.get("/api/bags/9999/scene/topics")
        assert r.status_code == 404


@pytest.mark.asyncio
class TestSceneTFTreeEndpoint:
    async def test_default_time_returns_initial_state(self, app_client, indexed_scene_bag):
        async with app_client as client:
            r = await client.get(f"/api/bags/{indexed_scene_bag[2]}/scene/tf-tree")
        assert r.status_code == 200
        body = r.json()
        assert "frames" in body
        # All four frames should appear
        assert set(body["frames"]) >= {"world", "base_link", "camera_link"}
        assert "world" in body["roots"]
        # The frames there are, not the 5 samples of the one that moves.
        assert (body["static_count"], body["dynamic_count"]) == (1, 1)

    async def test_specific_time_resolves_correct_dynamic(
        self, app_client, indexed_scene_bag,
    ):
        # The dynamic TFs are 100 ms apart starting at base_ns.
        # Asking at t=base_ns+250ms should resolve to the 3rd sample (index 2).
        bag_path, _, bag_id = indexed_scene_bag
        bf = BagFrame(bag_path)
        target = bf.metadata.start_time_ns + 250_000_000
        async with app_client as client:
            r = await client.get(
                f"/api/bags/{bag_id}/scene/tf-tree?time_ns={target}",
            )
        assert r.status_code == 200
        body = r.json()
        # Find the world→base_link edge
        edges = [
            e for e in body["edges"]
            if e["parent_frame"] == "world" and e["child_frame"] == "base_link"
        ]
        assert len(edges) == 1
        # i=2 → translation x = 0.2; i=3 → x = 0.3. nearest at 250 ms is i=2 (200ms) or i=3 (300ms);
        # tie-break of bisect_left picks the earlier when equidistant
        assert edges[0]["translation"][0] in (0.2, 0.3)

    async def test_unknown_bag_returns_404(self, app_client):
        async with app_client as client:
            r = await client.get("/api/bags/9999/scene/tf-tree")
        assert r.status_code == 404


ODD_START = 1_780_000_000_123_456_890  # a double rounds it to 90 ns earlier


@pytest.mark.parametrize("t_sec", [0, 0.5, 1.9, 1e6])
@pytest.mark.parametrize("part, params, holds", [
    ("tf-tree", {}, "edges"), ("pointcloud", {"topic": "/lidar/points"}, "points"),
])
def test_a_scene_by_seconds_is_the_one_at_that_time(tmp_path, monkeypatch, part, params, holds, t_sec):
    """Would catch: no transforms at 0 s for a bag whose start a browser rounds down."""
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app
    from tests.fixtures.make_scene_demo_bag import make_bag

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    bag = make_bag(tmp_path / "odd.mcap", 2.0, ODD_START)
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(bag)}).status_code == 200
    [row] = client.get("/api/bags").json()

    def at(**time):
        r = client.get(f"/api/bags/{row['id']}/scene/{part}", params={**params, **time})
        assert r.status_code == 200, r.text
        return r.json()

    exact = at(time_ns=ODD_START + round(t_sec * 1e9))
    assert at(t_sec=t_sec) == exact
    assert exact[holds]
    if part == "tf-tree":
        assert exact["dynamic_count"] and len(exact["frames"]) == 6


@pytest.mark.parametrize("stamp", [
    lambda t: ODD_START + t, lambda t: ODD_START + t + 5 * 10**9, lambda t: ODD_START + t - 5 * 10**9,
    lambda t: ODD_START + 10**17 + t, lambda t: t % (4 * 10**9), lambda t: 0,
], ids=["same clock", "5 s ahead", "5 s behind", "another year", "simulation started again", "no stamp"])
def test_a_transform_is_found_by_when_it_was_recorded(tmp_path, monkeypatch, stamp):
    """Would catch: a robot that stands still in the 3D scene, or is 5 s behind
    its point cloud, because the computer that sent /tf has another clock."""
    from fastapi.testclient import TestClient
    from mcap.writer import Writer
    from resurrector.dashboard.api import app
    from tests.fixtures.scene_bag import encode_tf_message

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    with open(tmp_path / "clock.mcap", "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="clock-test")
        tf = w.register_channel("/tf", "cdr", w.register_schema("tf2_msgs/msg/TFMessage", "ros2msg", b""))
        for i in range(101):
            t = i * 10**8
            data = encode_tf_message([{
                "parent": "map", "child": "base", "ts_sec": stamp(t) // 10**9, "ts_nsec": stamp(t) % 10**9,
                "translation": (i / 10, 0.0, 0.0), "rotation": (0.0, 0.0, 0.0, 1.0)}])
            w.add_message(tf, ODD_START + t, data, ODD_START + t)
        w.finish()
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(tmp_path)}).json()["indexed"] == 1

    def x(**time):
        [edge] = client.get("/api/bags/1/scene/tf-tree", params=time).json()["edges"]
        return edge["translation"][0]

    assert [x(t_sec=0), x(t_sec=3), x(t_sec=6.5), x(t_sec=99), x()] == [0, 3, 6.5, 10, 10]


@pytest.fixture
def slow_scene(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    odd_bags.write_odd_bags(tmp_path)
    (tmp_path / "slow_scene.fixture").rename(tmp_path / "slow.mcap")
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(tmp_path)}).json()["indexed"] == 1

    def get(part, **params):
        r = client.get(f"/api/bags/1/scene/{part}", params=params)
        assert r.status_code == 200, r.text
        return r.json()
    return get


def _x(tree):
    return {e["child_frame"]: e["translation"][0] for e in tree["edges"]}


@pytest.mark.parametrize("t_sec, odom, base, ignored", [
    (0.5, 0, 0.25, {"arm": 6}), (4.5, 0, 2.25, {"arm": 46, "odom": 36}), (99, 0, 5, {"arm": 101, "odom": 91})])
def test_a_transform_that_is_no_number_leaves_the_one_before(slow_scene, t_sec, odom, base, ignored):
    """Would catch: null for a frame's place, which took the whole page away."""
    tree = slow_scene("tf-tree", t_sec=t_sec)
    assert _x(tree) == {"odom": odom, "base": base, "lidar": 0, "rock": 0}
    assert tree["ignored"] == ignored
    assert (tree["static_count"], tree["dynamic_count"]) == (2, 2)


@pytest.mark.parametrize("part, topic", [("pointcloud", "/points"), ("markers", "/markers")])
@pytest.mark.parametrize("t_sec, recorded, base", [(4.5, 0, 0), (5.5, 10, 5)])
def test_a_cloud_and_markers_come_with_the_transforms_of_their_own_time(slow_scene, part, topic, t_sec, recorded, base):
    """Would catch: the wall that a robot saw 4.5 s ago drawn 2.25 m behind where it is."""
    answer = slow_scene(part, topic=topic, t_sec=t_sec)
    assert answer["t_sec"] == recorded
    assert _x(answer["transforms"])["base"] == base
    assert answer["transforms"] == slow_scene("tf-tree", t_sec=recorded)


def test_a_cloud_is_shown_without_transforms_that_cant_be_read(tmp_path, monkeypatch):
    """Would catch: the cloud missing because /tf's own definition lacks a field."""
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    kind = "tf2_msgs/msg/TFMessage"
    monkeypatch.setitem(DEFINITIONS, kind, "\n".join(
        line for line in DEFINITIONS[kind].splitlines() if not line.startswith("float64 w 1")))
    cloud = {"header": _header("lidar"), "height": 1, "width": 1, "point_step": 12, "row_step": 12, "is_dense": True,
             "fields": [{"name": n, "offset": 4 * i, "datatype": 7, "count": 1} for i, n in enumerate("xyz")],
             "data": struct.pack("<3f", 1, 2, 3)}
    _write_bag(tmp_path / "own.mcap", [
        ("/tf", kind, {"transforms": [{"header": _header("map"), "child_frame_id": "base"}]}),
        ("/t", "sensor_msgs/msg/PointCloud2", cloud)])
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(tmp_path)}).json()["indexed"] == 1
    answer = client.get("/api/bags/1/scene/pointcloud?topic=/t").json()
    assert (answer["points"], answer["transforms"]) == ([[1, 2, 3]], None)


@pytest.mark.parametrize("topics, left_out", [
    (["/tf", "/tf_static"], []), (["/robot1/tf", "/tf"], ["/robot1/tf"]),
    (["/robot2/tf_static", "/robot1/tf"], ["/robot1/tf", "/robot2/tf_static"])])
def test_transforms_in_a_namespace_are_named(tmp_path, monkeypatch, topics, left_out):
    """Would catch: a scene of a bag with /robot1/tf that says "0 frames" and nothing else."""
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    _write_bag(tmp_path / "own.mcap", [
        (topic, "tf2_msgs/msg/TFMessage", {"transforms": [{"header": _header("map"), "child_frame_id": topic}]})
        for topic in topics])
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(tmp_path)}).json()["indexed"] == 1
    tree = client.get("/api/bags/1/scene/tf-tree").json()
    assert sorted(tree["left_out"]) == left_out
    assert {e["child_frame"] for e in tree["edges"]} == set(topics) - set(left_out)


def test_what_is_there_of_a_cut_transform_message_is_used_and_said(tmp_path, monkeypatch):
    """Would catch: a tree without map -> base, and not a word, for a /tf whose
    messages end 5 bytes early: their first transform is whole."""
    from fastapi.testclient import TestClient
    from mcap.writer import Writer

    from resurrector.dashboard import api
    from tests.test_scene import _build_tf_message

    edge = 0, (1.0, 2.0, 3.0), (0.0, 0.0, 0.0, 1.0)
    whole = _build_tf_message([("map", "base", *edge), ("base", "arm", *edge)])
    path = tmp_path / "b.mcap"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="test")
        channel = w.register_channel("/tf", "cdr", w.register_schema("tf2_msgs/msg/TFMessage", "", b""))
        for i in range(10):
            w.add_message(channel, i * 10**8, whole[:-5] if i < 3 else whole[:8] if i == 3 else whole, i * 10**8)
        w.finish()
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "i.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    client = TestClient(api.app, base_url="http://localhost")
    assert client.post("/api/scan", params={"path": str(path)}).json()["indexed"] == 1

    def at(t_sec):
        r = client.get("/api/bags/1/scene/tf-tree", params={"t_sec": t_sec}).json()
        return sorted(e["child_frame"] for e in r["edges"]), r["failed"]

    assert (at(.1), at(.35), at(.9)) == ((["base"], 2), (["base"], 4), (["arm", "base"], 4))


def _without(definition: str, *names: str) -> str:
    return "\n".join(line for line in definition.split("\n") if line.split()[-1:] not in [[n] for n in names])


IRON = DEFINITIONS["visualization_msgs/msg/MarkerArray"]
HUMBLE = _without(IRON, "texture_resource", "texture", "uv_coordinates", "mesh_file")
MARKERS = [{"header": _header("base"), "ns": "n" * i, "id": i, "type": kind, "pose": {"position": {"x": i / 2}},
            "text": f"text {i}", **more}
           for i, (kind, more) in enumerate([
               (2, {}), (5, {"points": [{"x": 1.0}] * 4, "colors": [{"r": 1.0}] * 4}), (8, {"points": [{"x": 2.0}] * 3})])]
SHOWN = [("SPHERE", 0, 0, "text 0"), ("LINE_LIST", 1, 0.5, "text 1"), ("POINTS", 2, 1, "text 2")]


def _markers(answer):
    return [(m["type_name"], m["id"], m["position"][0], m["text"]) for m in answer["markers"]]


@pytest.mark.parametrize("kind, definition, message, part, read, shown", [
    ("visualization_msgs/msg/MarkerArray", HUMBLE, {"markers": MARKERS}, "markers?topic=/t", _markers, SHOWN),
    ("visualization_msgs/msg/MarkerArray", IRON, {"markers": MARKERS}, "markers?topic=/t", _markers, SHOWN),
    *(("visualization_msgs/msg/Marker", ros.split("MSG: visualization_msgs/Marker\n")[1], MARKERS[1],
       "markers?topic=/t", _markers, SHOWN[1:2]) for ros in (HUMBLE, IRON)),
    ("tf2_msgs/msg/TFMessage", DEFINITIONS["tf2_msgs/msg/TFMessage"].replace(
        "\nstring child_frame_id\n", "\nstring child_frame_id\nfloat64 confidence\n"),
     {"transforms": [{"header": _header("map"), "child_frame_id": "base", "confidence": 0.5,
                      "transform": {"translation": {"x": 7.0}}}]}, "tf-tree?",
     lambda answer: [(e["child_frame"], e["translation"]) for e in answer["edges"]], [("base", [7, 0, 0])]),
    ("sensor_msgs/msg/PointCloud2", odd_bags._CLOUD.replace("uint32 height", "float64 exposure\nuint32 height"),
     {"header": _header("lidar"), "height": 1, "width": 1, "point_step": 12, "row_step": 12, "is_dense": True,
      "fields": [{"name": n, "offset": 4 * i, "datatype": 7, "count": 1} for i, n in enumerate("xyz")],
      "data": struct.pack("<3f", 1, 2, 3)}, "pointcloud?topic=/t", lambda answer: answer["points"], [[1, 2, 3]]),
    *(("std_msgs/msg/String", text, {"version": 3, "data": "<robot/>"}, "urdf-from-bag?topic=/t",
       lambda answer: answer["urdf"], "<robot/>") for text in ("string data", "uint32 version\nstring data")),
], ids=["markers, Humble", "markers, Iron", "marker, Humble", "marker, Iron", "transforms", "cloud", "robot model", "with a version"])
def test_the_scene_follows_the_bags_own_definitions(
    tmp_path, monkeypatch, kind, definition, message, part, read, shown,
):
    """Would catch: 2 of 3 markers from a ROS after Humble, the second at (2e-314, 0, 2e-313)."""
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setitem(DEFINITIONS, kind, definition)
    _write_bag(tmp_path / "own.mcap", [("/tf" if "TFMessage" in kind else "/t", kind, message)])
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(tmp_path)}).json()["indexed"] == 1
    r = client.get(f"/api/bags/1/scene/{part}")
    assert r.status_code == 200, r.text
    assert read(r.json()) == shown


@pytest.mark.parametrize("kind, field, message, part, said", [
    ("tf2_msgs/msg/TFMessage", "float64 w 1", {"transforms": [{"header": _header("map"), "child_frame_id": "base"}]},
     "tf-tree?", "The transforms on '/tf' can't be placed"),
    ("visualization_msgs/msg/MarkerArray", "builtin_interfaces/Duration lifetime", {"markers": MARKERS},
     "markers?topic=/t", "The markers on '/t' can't be drawn"),
])
def test_a_definition_without_a_field_the_scene_needs(tmp_path, monkeypatch, kind, field, message, part, said):
    """Would catch: 500 for a robot whose own transforms or markers leave something out."""
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    lines = DEFINITIONS[kind].splitlines()
    monkeypatch.setitem(DEFINITIONS, kind, "\n".join(line for line in lines if not line.startswith(field)))
    assert len(DEFINITIONS[kind].splitlines()) < len(lines)
    _write_bag(tmp_path / "own.mcap", [("/tf" if "TFMessage" in kind else "/t", kind, message)])
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(tmp_path)}).json()["indexed"] == 1
    r = client.get(f"/api/bags/1/scene/{part}")
    assert r.status_code == 422 and r.json()["detail"].startswith(said), r.text


def test_only_the_cloud_shown_is_decoded(tmp_path, monkeypatch):
    """Would catch: 7.7 s for the cloud at 29 s, with the 290 before it decoded on the way."""
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app
    from resurrector.ingest.parser import MCAPParser
    from tests.fixtures.make_scene_demo_bag import make_bag

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(make_bag(tmp_path / "s.mcap", 2.0, ODD_START))}).is_success
    [row] = client.get("/api/bags").json()
    decoded, read = [], MCAPParser.read_messages

    def counted(self, *args, **kwargs):
        for message in read(self, *args, **kwargs):
            if message.topic == "/lidar/points":  # and not the transforms it is placed with
                decoded.append(message.timestamp_ns)
            yield message

    monkeypatch.setattr(MCAPParser, "read_messages", counted)
    r = client.get(f"/api/bags/{row['id']}/scene/pointcloud", params={"topic": "/lidar/points", "t_sec": 1.9})
    assert r.status_code == 200, r.text
    assert decoded == [r.json()["time_ns"]]


@pytest.mark.parametrize("query, status", [
    ("t_sec=0&time_ns=5", 422), ("t_sec=nan", 422), ("t_sec=1e300", 422), ("t_sec=-3", 200)])
@pytest.mark.parametrize("part", ["tf-tree?", "pointcloud?topic=/lidar/points&"])
def test_scene_times_that_are_no_time(app_client, indexed_scene_bag, part, query, status):
    import asyncio

    async def get():
        async with app_client as client:
            return await client.get(f"/api/bags/{indexed_scene_bag[2]}/scene/{part}{query}")
    assert asyncio.run(get()).status_code == status


@pytest.mark.asyncio
class TestScenePointCloudEndpoint:
    async def test_decodes_first_message(self, app_client, indexed_scene_bag):
        async with app_client as client:
            r = await client.get(
                f"/api/bags/{indexed_scene_bag[2]}/scene/pointcloud"
                "?topic=/lidar/points",
            )
        assert r.status_code == 200
        body = r.json()
        assert body["frame_id"] == "lidar_link"
        assert body["n_points"] == 100  # we wrote 100 per frame
        assert len(body["points"]) == 100
        # Each point is [x, y, z]
        assert all(len(p) == 3 for p in body["points"])

    async def test_max_points_caps_payload(self, app_client, indexed_scene_bag):
        async with app_client as client:
            r = await client.get(
                f"/api/bags/{indexed_scene_bag[2]}/scene/pointcloud"
                "?topic=/lidar/points&max_points=20",
            )
        assert r.status_code == 200
        body = r.json()
        assert body["n_points"] == 20

    async def test_specific_time_picks_nearest(self, app_client, indexed_scene_bag):
        bag_path, _, bag_id = indexed_scene_bag
        bf = BagFrame(bag_path)
        # Second pointcloud is at start_ns + 100 ms
        target = bf.metadata.start_time_ns + 100_000_000
        async with app_client as client:
            r = await client.get(
                f"/api/bags/{bag_id}/scene/pointcloud"
                f"?topic=/lidar/points&time_ns={target}",
            )
        assert r.status_code == 200
        body = r.json()
        # The chosen message timestamp should match (or be very close to) target
        assert abs(body["time_ns"] - target) < 100_000_000

    async def test_unknown_topic_returns_404(self, app_client, indexed_scene_bag):
        async with app_client as client:
            r = await client.get(
                f"/api/bags/{indexed_scene_bag[2]}/scene/pointcloud"
                "?topic=/nonexistent",
            )
        assert r.status_code == 404

    async def test_unknown_bag_returns_404(self, app_client):
        async with app_client as client:
            r = await client.get(
                "/api/bags/9999/scene/pointcloud?topic=/lidar/points",
            )
        assert r.status_code == 404
