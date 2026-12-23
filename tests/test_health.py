"""Tests for the health check engine."""

import json
import tempfile
from pathlib import Path

import pytest
from typer.testing import CliRunner

from tests.fixtures.generate_test_bags import generate_bag, BagConfig
from resurrector.core.bag_frame import BagFrame
from resurrector.ingest.health_check import Severity


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


class TestHealthCheck:
    def test_healthy_bag_high_score(self, tmp_dir):
        bag = generate_bag(tmp_dir / "healthy.mcap", BagConfig(duration_sec=3.0))
        bf = BagFrame(bag)
        report = bf.health_report()
        assert report.score == 100

    def test_dropped_messages_detected(self, tmp_dir):
        bag = generate_bag(tmp_dir / "dropped.mcap", BagConfig(
            duration_sec=5.0,
            drop_messages=True,
            drop_topic="/lidar/scan",
            drop_start_sec=1.5,
            drop_duration_sec=2.0,
            drop_rate=0.8,
        ))
        bf = BagFrame(bag)
        report = bf.health_report()
        # Should have issues for the lidar topic
        lidar_health = report.topic_scores.get("/lidar/scan")
        assert lidar_health is not None
        assert lidar_health.score < 100

    def test_time_gap_detected(self, tmp_dir):
        bag = generate_bag(tmp_dir / "gap.mcap", BagConfig(
            duration_sec=5.0,
            time_gap=True,
            gap_topic="/imu/data",
            gap_start_sec=2.0,
            gap_duration_sec=1.0,
        ))
        bf = BagFrame(bag)
        report = bf.health_report()
        imu_health = report.topic_scores.get("/imu/data")
        assert imu_health is not None
        # Should detect the gap
        gap_issues = [i for i in imu_health.issues if i.check_name == "time_gaps"]
        assert len(gap_issues) > 0

    def test_partial_topic_detected(self, tmp_dir):
        bag = generate_bag(tmp_dir / "partial.mcap", BagConfig(
            duration_sec=5.0,
            partial_topic=True,
            partial_topic_name="/lidar/scan",
            partial_start_delay_sec=1.0,
            partial_end_early_sec=1.5,
        ))
        bf = BagFrame(bag)
        report = bf.health_report()
        lidar_health = report.topic_scores.get("/lidar/scan")
        assert lidar_health is not None
        completeness_issues = [i for i in lidar_health.issues if i.check_name == "topic_completeness"]
        assert len(completeness_issues) > 0

    def test_recommendations_generated(self, tmp_dir):
        bag = generate_bag(tmp_dir / "gap.mcap", BagConfig(
            duration_sec=5.0,
            time_gap=True,
            gap_topic="/imu/data",
            gap_start_sec=2.0,
            gap_duration_sec=1.0,
        ))
        bf = BagFrame(bag)
        report = bf.health_report()
        assert len(report.recommendations) > 0

    def test_per_topic_scores(self, tmp_dir):
        bag = generate_bag(tmp_dir / "healthy.mcap", BagConfig(duration_sec=3.0))
        bf = BagFrame(bag)
        report = bf.health_report()
        assert len(report.topic_scores) > 0
        for topic, th in report.topic_scores.items():
            assert 0 <= th.score <= 100

    def test_health_report_cached(self, tmp_dir):
        bag = generate_bag(tmp_dir / "healthy.mcap", BagConfig(duration_sec=2.0))
        bf = BagFrame(bag)
        r1 = bf.health_report()
        r2 = bf.health_report()
        assert r1 is r2  # Same object — cached


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("b") / "gap.mcap", BagConfig(
        duration_sec=5.0, time_gap=True, gap_topic="/imu/data", gap_start_sec=2.0, gap_duration_sec=1.0))


class TestEmptyTopicAndTimesOnEverySurface:
    """The demo generator registers /tf and writes nothing to it. Would catch: a
    topic with 0 messages shown as OK, 100/100 or a green tick, and issue times
    printed as 1700000004.10s."""

    @staticmethod
    def cli(*args) -> str:
        from resurrector.cli.main import app

        r = CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "200"})
        assert r.exit_code == 0, r.output
        return r.output

    @staticmethod
    def line(text: str, topic: str) -> str:
        (row,) = [row for row in text.splitlines() if topic in row.split()]
        return row

    def test_bag_frame(self, bag, capsys):
        bf = BagFrame(bag)
        bf.info()
        out = capsys.readouterr().out
        assert "EMPTY" in self.line(out, "/tf") and "OK" in self.line(out, "/joint_states")
        row = next(r for r in bf._repr_html_().replace("<wbr>", "").split("<tr") if ">/tf<" in r)
        assert "empty" in row and "\u2705" not in row

    @pytest.mark.parametrize("command", ["info", "quicklook"])
    def test_info_and_quicklook(self, bag, command):
        assert "EMPTY" in self.line(self.cli(command, bag), "/tf")

    def test_health(self, bag):
        out = self.cli("health", bag)
        assert "Recorded no messages (1 of 6 topics): /tf" in out
        row = next(r for r in out.splitlines() if "Gap of 1005.0ms detected (~200 missing messages)" in r)
        assert row.rstrip("\u2502 ").endswith(" 2.00s")  # 1.995 s from the bag's start
        assert "100/100" not in next(r for r in out.splitlines() if "/tf " in r)

    def test_qc(self, bag):
        assert "INFO [topic_completeness] [/tf] Recorded no messages" in self.cli("qc", bag)

    def test_scan_stores_no_score_for_it(self, bag, tmp_dir):
        from resurrector.ingest.indexer import BagIndex

        self.cli("scan", bag.parent, "--db", tmp_dir / "i.db")
        index = BagIndex(tmp_dir / "i.db")
        try:
            (indexed,) = index.list_bags()
            scores = {t["name"]: t["health_score"] for t in index.get_bag(indexed["id"])["topics"]}
        finally:
            index.close()
        assert scores["/tf"] is None and scores["/joint_states"] == 100

    def test_agent_tool(self, bag, tmp_dir):
        out = json.loads(self.cli("tool", "health_check", "--bag", bag))
        assert out["topic_scores"]["/tf"] is None and out["topic_scores"]["/joint_states"] == 100
        assert out["issues"][-1] | {"topic": "/tf", "severity": "info"} == out["issues"][-1]

    def test_api(self, tmp_dir, monkeypatch):
        """Also would catch: errors listed after the notes, where the health cell,
        which shows the first eight, leaves them out."""
        from fastapi.testclient import TestClient
        from mcap.writer import Writer
        from resurrector.dashboard.api import app

        with open(tmp_dir / "b.mcap", "wb") as f:
            w = Writer(f)
            w.start()
            schema = w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data\n")
            w.register_channel("/a_dead", "cdr", schema)
            imu = w.register_channel("/imu", "cdr", schema)
            for i in [*range(100), *range(200, 300)]:
                w.add_message(imu, 10**18 + i * 10**7, b"\x00\x01\x00\x00" + bytes(8), 0)
            w.finish()
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_dir / "i.db"))
        self.cli("scan", tmp_dir / "b.mcap", "--db", tmp_dir / "i.db")
        client = TestClient(app)
        (listed,) = client.get("/api/bags").json()
        health = client.get(f"/api/bags/{listed['id']}/health").json()
        assert health["topic_scores"]["/a_dead"]["empty"] is True
        assert health["topic_scores"]["/imu"]["empty"] is False
        assert [(i["severity"], i["topic"]) for i in health["issues"]] == [("error", "/imu"), ("info", "/a_dead")]

    def test_a_window_is_not_told_about_topics_without_messages(self, bag):
        """Would catch: explain_window listing every topic of the bag that never
        published among the issues of a 1 s window."""
        from resurrector.core.copilot import gather_evidence

        assert [i["topic"] for i in gather_evidence(bag, 1.5, 3.5)["health_issues"]] == ["/imu/data"]
        assert gather_evidence(bag, 0.0, 1.0)["health_issues"] == []
