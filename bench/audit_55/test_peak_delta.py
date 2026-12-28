"""Downsampled API rows. Run from either checkout with PYTHONPATH=$PWD."""

from fastapi.testclient import TestClient
from mcap_ros2.writer import Writer

from resurrector.dashboard.api import app
from tests.fixtures.ros2_definitions import DEFINITIONS
from tests.fixtures.typed_bag import FLOAT, T0


def test_bulk_rows_keep_peak_after_second_joint_appears(tmp_path, monkeypatch):
    """At 1 kHz the second joint first appears just after the 50,000-row read boundary."""
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    kind = "sensor_msgs/msg/JointState"
    path = tmp_path / "motion.mcap"
    with Writer(str(path)) as w:
        schema = w.register_msgdef(kind, DEFINITIONS[kind])
        for k in range(60_001):
            x = 1.0 if k == 21_000 else 0.9 if k == 35_000 else 0.0
            fields = (
                {"name": ["left"], "position": [x]}
                if k < 50_000
                else {"name": ["left", "right"], "position": [x, 0.0]}
            )
            stamp = T0 + k * 1_000_000
            w.write_message("/joint_states", schema, fields, log_time=stamp, publish_time=stamp)
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(path)}).json()["indexed"] == 1
    [bag] = client.get("/api/bags").json()
    r = client.get(f"/api/bags/{bag['id']}/topics/joint_states", params={"max_points": 20, "layout": "rows"})
    assert r.status_code == 200, r.text
    assert [row["position.0"] for row in r.json()["data"] if row["position.0"]] == [1.0, 0.9]


def test_rows_keep_one_force_spike_at_the_smallest_supported_budget(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    path = tmp_path / "force.mcap"
    with Writer(str(path)) as w:
        schema = w.register_msgdef(*FLOAT)
        for i, x in enumerate([0.0, 0.0, 500.0, 0.0, 0.0]):
            stamp = T0 + i * 100_000_000
            w.write_message("/force", schema, {"data": x}, log_time=stamp, publish_time=stamp)
    client = TestClient(app)
    assert client.post("/api/scan", params={"path": str(path)}).json()["indexed"] == 1
    [bag] = client.get("/api/bags").json()
    r = client.get(f"/api/bags/{bag['id']}/topics/force", params={"max_points": 3, "layout": "rows"})
    assert r.status_code == 200, r.text
    assert 500.0 in [row["data"] for row in r.json()["data"]]
