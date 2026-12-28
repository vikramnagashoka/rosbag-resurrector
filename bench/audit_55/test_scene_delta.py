"""Dashboard delta checks. Run from either checkout with PYTHONPATH=$PWD."""

import inspect
import struct

import pytest
from fastapi.testclient import TestClient

from resurrector.dashboard import api
from resurrector.demo.scene_bag import _PC2_SCHEMA, _TF_SCHEMA
from tests.fixtures.ros2_definitions import DEFINITIONS
from tests.fixtures.typed_bag import FLOAT, T0, write_typed_bag

TF = ("tf2_msgs/msg/TFMessage", _TF_SCHEMA)
CLOUD = ("sensor_msgs/msg/PointCloud2", _PC2_SCHEMA)
SEC = 10**9


@pytest.fixture
def recording(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    client = TestClient(api.app)

    def record(topics, rows):
        path = write_typed_bag(tmp_path / "scene.mcap", topics, rows)
        resp = client.post("/api/scan", params={"path": str(path)})
        assert resp.json()["indexed"] == 1, resp.text
        [bag] = client.get("/api/bags").json()
        return client, f"/api/bags/{bag['id']}"

    return record


def edge(x, stamp=0):
    return {
        "transforms": [
            {
                "header": {"frame_id": "base_link", "stamp": {"sec": stamp}},
                "child_frame_id": "lidar",
                "transform": {"translation": {"x": x}, "rotation": {"w": 1.0}},
            }
        ]
    }


def cloud(xs):
    return {
        "header": {"frame_id": "lidar"},
        "height": 1,
        "width": len(xs),
        "fields": [{"name": a, "offset": 4 * i, "datatype": 7, "count": 1} for i, a in enumerate("xyz")],
        "point_step": 12,
        "row_step": 12 * len(xs),
        "is_dense": False,
        "data": b"".join(struct.pack("<3f", x, 0.0, 0.0) for x in xs),
    }


def test_tf_on_a_different_clock(recording):
    client, url = recording(
        {"/tf": TF}, [(i * SEC, "/tf", edge(i, stamp=1_700_000_100 + i)) for i in range(4)]
    )
    r = client.get(url + "/scene/tf-tree", params={"time_ns": T0 + 2 * SEC})
    assert r.status_code == 200, r.text
    assert r.json()["edges"][0]["translation"][0] == 2


def test_a_later_recalibration_does_not_move_the_first_cloud(recording):
    client, url = recording(
        {"/tf_static": TF, "/points": CLOUD},
        [(0, "/tf_static", edge(1)), (SEC, "/points", cloud([0.0])), (2 * SEC, "/tf_static", edge(5))],
    )
    r = client.get(url + "/scene/pointcloud", params={"topic": "/points", "time_ns": T0 + SEC})
    assert r.status_code == 200, r.text
    if "transforms" not in r.json():
        pytest.skip("The old API did not position clouds")
    assert r.json()["transforms"]["edges"][0]["translation"][0] == 1


def test_invalid_points_still_count_as_recorded(recording):
    client, url = recording(
        {"/points": CLOUD}, [(0, "/points", cloud([0.0, float("nan"), 2.0, float("inf")]))]
    )
    r = client.get(url + "/scene/pointcloud", params={"topic": "/points"})
    assert r.status_code == 200, r.text
    body = r.json()
    if "n_recorded" not in body:
        pytest.skip("The old API did not count recorded points")
    assert (body["n_points"], body["n_recorded"]) == (2, 4)


def test_marker_budget_is_for_the_whole_message(recording):
    if "max_points" not in inspect.signature(api.get_scene_markers).parameters:
        pytest.skip("The old API did not have a marker budget")
    kind = "visualization_msgs/msg/MarkerArray"
    lines = [
        {
            "id": i,
            "type": 4,
            "header": {"frame_id": "map"},
            "pose": {"orientation": {"w": 1.0}},
            "scale": {"x": 0.01},
            "color": {"a": 1.0},
            "points": [{"x": i}, {"x": i + 0.5}],
        }
        for i in range(100)
    ]
    client, url = recording({"/paths": (kind, DEFINITIONS[kind])}, [(0, "/paths", {"markers": lines})])
    r = client.get(url + "/scene/markers", params={"topic": "/paths", "max_points": 10})
    assert r.status_code == 200, r.text
    points = [m["points"] for m in r.json()["markers"]]
    assert 0 < sum(map(len, points)) <= 10


def test_an_unselected_non_ros_topic_does_not_replace_both_exported_signals(recording, tmp_path):
    # Non-ROS MCAP topic /x,/y is also how the dashboard sends the two selected names.
    topics = {"/x": FLOAT, "/y": FLOAT, "/x,/y": FLOAT}
    client, url = recording(topics, [(0, name, {"data": i}) for i, name in enumerate(topics, 1)])
    dest = tmp_path / "export"
    r = client.post(url + "/export", params={"format": "csv", "topics": "/x,/y", "output_dir": str(dest)})
    if r.status_code in (400, 422):
        assert "ambig" in r.text.lower()
        return
    assert r.status_code == 200, r.text
    assert {f.name for f in dest.rglob("*.csv")} == {"x.csv", "y.csv"}
