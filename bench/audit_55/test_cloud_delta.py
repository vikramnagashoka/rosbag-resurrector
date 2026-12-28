"""Organized ROS 2 point clouds with a partially recorded last row."""

import numpy as np
import pytest
from fastapi.testclient import TestClient
from mcap.writer import Writer
from mcap_ros2.writer import Writer as ROSWriter

from resurrector.dashboard.api import app
from resurrector.demo.scene_bag import _PC2_SCHEMA
from resurrector.ingest.parser import parse_bag


@pytest.mark.parametrize("whole_points", [1, 3])
def test_a_cut_organized_cloud_keeps_complete_points_in_partial_rows(tmp_path, monkeypatch, whole_points):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    kind = "sensor_msgs/msg/PointCloud2"
    points = np.arange(12, dtype="<f4").reshape(4, 3)
    with ROSWriter(str(tmp_path / "whole.mcap")) as w:
        schema = w.register_msgdef(kind, _PC2_SCHEMA)
        w.write_message(
            "/points",
            schema,
            {
                "header": {"frame_id": "lidar"},
                "width": 2,
                "height": 2,
                "point_step": 12,
                "row_step": 24,
                "is_dense": True,
                "fields": [
                    {"name": a, "offset": i * 4, "datatype": 7, "count": 1} for i, a in enumerate("xyz")
                ],
                "data": points.tobytes(),
            },
            log_time=10**9,
            publish_time=10**9,
        )
    raw = next(parse_bag(tmp_path / "whole.mcap").read_messages()).raw_data
    offset = raw.index(points.tobytes())
    path = tmp_path / "cut.mcap"
    with path.open("wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        ch = w.register_channel("/points", "cdr", w.register_schema(kind, "ros2msg", _PC2_SCHEMA.encode()))
        w.add_message(ch, 10**9, raw[: offset + 12 * whole_points], 10**9)
        w.finish()
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(path)}).json()["indexed"] == 1
    [bag] = client.get("/api/bags").json()
    r = client.get(f"/api/bags/{bag['id']}/scene/pointcloud", params={"topic": "/points"})
    assert r.status_code == 200, r.text
    assert r.json()["points"] == points[:whole_points].tolist(), r.text
