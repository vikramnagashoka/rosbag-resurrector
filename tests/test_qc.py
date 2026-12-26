"""Tests for the v0.6.0 bag-side QC tool — Sub-feature B.3.

Covers:
- Single-bag QC: health score, duration, message_count
- Cross-bag fleet checks: schema drift, topic-set divergence,
  rate anomaly, coverage gap, coverage overlap
- Rainy day: missing bag, unreadable bag, empty bag, very-short bag,
  single-bag input (no fleet issues), directory recursion
- CLI: text output, JSON output, --fail-on-error exit code
"""

from __future__ import annotations

import json
import re
import struct
import subprocess
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from resurrector.core.qc import (
    BagQCResult, QCIssue, QCReport, _check_coverage_gaps, qc_single_bag, run_qc,
)
from resurrector.demo.sample_bag import generate_bag, BagConfig


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def healthy_bag(tmp_dir):
    p = tmp_dir / "healthy.mcap"
    generate_bag(p, BagConfig(duration_sec=2.0))
    return p


@pytest.fixture
def fleet_three_healthy(tmp_dir):
    """3 healthy bags with distinct (sequential) start times."""
    paths = []
    for i in range(3):
        p = tmp_dir / f"bag{i}.mcap"
        generate_bag(p, BagConfig(duration_sec=0.5, imu_hz=100.0))
        paths.append(p)
    return paths


# ---------------------------------------------------------------------------
# Single-bag QC
# ---------------------------------------------------------------------------


class TestSingleBagQC:
    def test_healthy_bag(self, healthy_bag):
        result = qc_single_bag(healthy_bag)
        assert isinstance(result, BagQCResult)
        assert result.health_score > 70
        assert result.duration_sec > 1.5
        assert result.message_count > 0
        assert result.n_topics > 0

    def test_missing_bag_returns_error_issue(self, tmp_dir):
        result = qc_single_bag(tmp_dir / "does_not_exist.mcap")
        assert result.health_score == 0
        assert any(i.code == "bag_missing" for i in result.issues)
        assert all(i.severity == "error" for i in result.issues if i.code == "bag_missing")

    def test_unreadable_bag(self, tmp_dir):
        # Write a file that's not a valid MCAP
        bad = tmp_dir / "garbage.mcap"
        bad.write_bytes(b"\x00\x01\x02\x03not an mcap file")
        result = qc_single_bag(bad)
        assert result.health_score == 0
        assert any(i.code == "bag_unreadable" for i in result.issues)

    def test_very_short_bag_warning(self, tmp_dir):
        p = tmp_dir / "short.mcap"
        generate_bag(p, BagConfig(duration_sec=0.3))
        result = qc_single_bag(p)
        assert any(i.code == "very_short_bag" for i in result.issues)


# ---------------------------------------------------------------------------
# Cross-bag fleet QC
# ---------------------------------------------------------------------------


class TestFleetQC:
    def test_three_healthy_bags(self, fleet_three_healthy):
        report = run_qc(fleet_three_healthy)
        assert report.n_bags == 3
        # Healthy fleet shouldn't have errors
        assert report.n_errors == 0

    def test_topic_set_divergence_detected(self, tmp_dir):
        # One bag with TF, one without
        with_tf = tmp_dir / "with_tf.mcap"
        without_tf = tmp_dir / "without_tf.mcap"
        generate_bag(with_tf, BagConfig(duration_sec=0.5, include_tf=True))
        generate_bag(without_tf, BagConfig(duration_sec=0.5, include_tf=False))
        report = run_qc([with_tf, without_tf])
        codes = [i.code for i in report.fleet_issues]
        assert "topic_set_divergence" in codes
        # The divergent topic should be /tf
        tf_issues = [
            i for i in report.fleet_issues
            if i.code == "topic_set_divergence" and i.topic == "/tf"
        ]
        assert len(tf_issues) == 1

    def test_topic_missing_from_many_bags_says_how_many(self, tmp_dir):
        """Would catch: "Missing from: a, b, c..." for a topic five bags don't have."""
        bags = [generate_bag(tmp_dir / f"r{i}.mcap", BagConfig(duration_sec=0.5, include_tf=i == 0)) for i in range(6)]
        issue = next(i for i in run_qc(bags).fleet_issues if i.topic == "/tf")
        assert "Topic present in 1/6 bags" in issue.message and issue.message.endswith("and 2 more")

    def test_rate_anomaly_detected(self, tmp_dir):
        # Three bags with very different IMU rates
        slow = tmp_dir / "slow.mcap"
        normal1 = tmp_dir / "normal1.mcap"
        normal2 = tmp_dir / "normal2.mcap"
        generate_bag(slow, BagConfig(duration_sec=0.5, imu_hz=10.0))
        generate_bag(normal1, BagConfig(duration_sec=0.5, imu_hz=200.0))
        generate_bag(normal2, BagConfig(duration_sec=0.5, imu_hz=200.0))
        report = run_qc([slow, normal1, normal2])
        rate_issues = [i for i in report.fleet_issues if i.code == "rate_anomaly"]
        # The slow bag should be flagged (10 Hz vs median 200 Hz = 95% deviation)
        assert any(
            i.topic == "/imu/data" and "slow.mcap" in (i.bag or "")
            for i in rate_issues
        )

    def test_no_fleet_issues_for_single_bag(self, healthy_bag):
        report = run_qc([healthy_bag])
        # Cross-bag checks need >= 2 bags
        assert report.fleet_issues == []

    def test_directory_recursion(self, tmp_dir, fleet_three_healthy):
        # Pass the directory, not individual files
        report = run_qc([tmp_dir])
        assert report.n_bags == 3

    def test_mixed_bag_paths_and_directories(self, tmp_dir):
        # One bag in subdir, one direct
        sub = tmp_dir / "sub"
        sub.mkdir()
        a = sub / "a.mcap"
        b = tmp_dir / "b.mcap"
        generate_bag(a, BagConfig(duration_sec=0.3))
        generate_bag(b, BagConfig(duration_sec=0.3))
        report = run_qc([sub, b])
        assert report.n_bags == 2

    def test_partial_fleet_with_missing_bag(self, tmp_dir, healthy_bag):
        # One real bag + one missing — partial fleet should still report
        report = run_qc([healthy_bag, tmp_dir / "missing.mcap"])
        assert report.n_bags == 2
        # Missing bag's issue is captured
        assert any(
            "bag_missing" in [i.code for i in b.issues]
            for b in report.bags
        )


# ---------------------------------------------------------------------------
# QCReport serialization
# ---------------------------------------------------------------------------


class TestQCReportSerialization:
    def test_to_dict_shape(self, healthy_bag):
        report = run_qc([healthy_bag])
        d = report.to_dict()
        assert "bags" in d
        assert "fleet_issues" in d
        assert "summary" in d
        assert d["summary"]["n_bags"] == 1
        assert "n_errors" in d["summary"]
        assert "n_warnings" in d["summary"]

    def test_to_json_round_trip(self, healthy_bag):
        report = run_qc([healthy_bag])
        s = report.to_json()
        # Parses back as JSON
        parsed = json.loads(s)
        assert parsed["summary"]["n_bags"] == 1

    def test_n_errors_warnings_counts(self, tmp_dir):
        # Force an error: missing bag
        report = run_qc([tmp_dir / "ghost.mcap"])
        assert report.n_errors >= 1
        d = report.to_dict()
        assert d["summary"]["n_errors"] == report.n_errors


# ---------------------------------------------------------------------------
# CLI integration
# ---------------------------------------------------------------------------


def _bag_with_an_error(path: Path) -> Path:
    """5 s of /imu/data at 100 Hz with 2 s missing: one error-severity gap."""
    from tests.fixtures.sync_fixtures import write_sync_fixture

    t0 = 1_700_000_000_000_000_000
    return write_sync_fixture(path, [t0 + i * 10_000_000 for i in range(500) if not 200 <= i < 400], [])


def _run_cli(*args: str) -> tuple[int, str, str]:
    """Run `resurrector qc` from the interpreter running the tests."""
    p = subprocess.run(
        [sys.executable, "-m", "resurrector.cli.main", "qc", *args],
        capture_output=True, text=True, timeout=60,
    )
    return p.returncode, p.stdout, p.stderr


class TestQCCLI:
    def test_text_output_on_healthy_fleet(self, fleet_three_healthy):
        rc, out, _ = _run_cli(*[str(p) for p in fleet_three_healthy])
        assert rc == 0
        assert "QC" in out or "Bag-side" in out
        assert "bag(s)" in out

    def test_json_output(self, fleet_three_healthy, tmp_dir):
        json_path = tmp_dir / "qc.json"
        rc, _, _ = _run_cli(
            *[str(p) for p in fleet_three_healthy],
            "--json", str(json_path),
        )
        assert rc == 0
        assert json_path.exists()
        data = json.loads(json_path.read_text())
        assert data["summary"]["n_bags"] == 3

    def test_fail_on_error_exits_nonzero(self, tmp_dir):
        # Missing bag forces an error → --fail-on-error → exit 1
        rc, _, _ = _run_cli(
            str(tmp_dir / "ghost.mcap"), "--fail-on-error",
        )
        assert rc == 1

    def test_no_fail_on_error_exits_zero_even_with_errors(self, tmp_dir):
        # Without the flag, errors still exit 0 (informational mode)
        bag = _bag_with_an_error(tmp_dir / "gappy.mcap")
        rc, out, _ = _run_cli(str(bag))
        assert rc == 0 and "1 error(s)" in out
        assert _run_cli(str(bag), "--fail-on-error")[0] == 1

    def test_a_bag_that_cant_be_read_fails_without_the_flag_too(self, tmp_dir):
        # Would catch: exit 0 for `qc typo.mcap` and for a folder with a broken
        # bag, which a CI step then takes for a clean fleet.
        generate_bag(tmp_dir / "good.mcap", BagConfig(duration_sec=0.5))
        (tmp_dir / "broken.mcap").write_text("junk")
        rc, _, err = _run_cli(str(tmp_dir / "ghost.mcap"))
        assert rc == 1 and "Checked 0 of 1 bags. 1 couldn't be read." in err
        rc, _, err = _run_cli(str(tmp_dir))
        assert rc == 1 and "Checked 1 of 2 bags. 1 couldn't be read." in err

    def test_fail_on_error_with_no_bags_fails(self, tmp_dir):
        # Would catch: a CI folder gate passing when the artifact step fetched
        # nothing (empty folder: n_bags 0, n_errors 0, exit 0 in 0.9.0).
        empty = tmp_dir / "recordings"
        empty.mkdir()
        rc, out, err = _run_cli(str(empty), "--fail-on-error", "--json", "-")
        assert rc == 1
        assert json.loads(out)["summary"]["n_bags"] == 0  # the report still prints
        assert "No bags found" in err and "nothing was checked" in err
        # The --json path once skipped the text branch's local import, so the
        # message line raised UnboundLocalError; its traceback quotes the line,
        # which is why the substring check above passed on the crash.
        assert "Traceback" not in err and "Error" not in err
        # Nothing checked isn't a pass without the gate flag either.
        assert _run_cli(str(empty))[0] == 1

    def test_failing_gate_with_a_json_file_says_why_on_stderr(self, tmp_dir):
        # Would catch: "QC report saved to qc.json" as all a CI log said
        # before exit 1. Nothing about which bag failed or why.
        from resurrector.cli.main import GATE_REASONS

        for i in range(GATE_REASONS + 2):
            _bag_with_an_error(tmp_dir / f"run_{i:02}.mcap")
        rc, out, err = _run_cli(str(tmp_dir), "--fail-on-error", "--json", str(tmp_dir / "qc.json"))
        lines = [line for line in err.splitlines() if not line.startswith("Bag ")]
        assert rc == 1 and out.count("\n") == 1 and "saved to" in out
        assert lines[0].startswith("FAIL run_00.mcap: time_gaps: /imu/data: 1 gap of 2.0s")
        assert len(lines) == GATE_REASONS + 1 and lines[-1] == "and 2 more"
        # Without the gate flag the exit code is 0 and nothing failed.
        rc, _, err = _run_cli(str(tmp_dir), "--json", str(tmp_dir / "qc.json"))
        assert rc == 0 and "FAIL" not in err

    def test_bags_with_the_same_file_name_are_told_apart(self, tmp_dir):
        # Would catch: "Overlap between run_0.mcap and run_0.mcap": rosbag2
        # calls the file in every recording folder the same.
        for day in ("monday", "tuesday"):
            (tmp_dir / day).mkdir()
            generate_bag(tmp_dir / day / "run_0.mcap", BagConfig(duration_sec=0.5))
        rc, out, _ = _run_cli(str(tmp_dir))
        assert rc == 0
        assert "monday/run_0.mcap" in out and "tuesday/run_0.mcap" in out

    def test_anomalies_say_whether_they_ran(self, fleet_three_healthy, tmp_dir):
        # Would catch: `--anomalies` on two bags printing nothing about it, so
        # "not enough bags" and "no outliers" looked the same.
        paths = [str(p) for p in fleet_three_healthy]
        assert "No anomalies across 3 bags." in _run_cli(*paths, "--anomalies")[1]
        assert "needs 3 readable bags or more and found 2" in _run_cli(*paths[:2], "--anomalies")[2]


def _recording(path: Path, start_sec: float, duration_sec: float, imu_hz: float = 50.0, extra: dict = {}) -> Path:
    """/imu/data at ``imu_hz`` plus ``extra``: ``{topic: (offsets in seconds, channel metadata)}``."""
    from mcap.writer import Writer

    t0 = int((1_700_000_000 + start_sec) * 1e9)
    channels = {"/imu/data": ([i / imu_hz for i in range(int(duration_sec * imu_hz))], {}), **extra}
    with open(path, "wb") as f:
        w = Writer(f)
        w.start()
        schema = w.register_schema(name="std_msgs/msg/Float64", encoding="ros2msg", data=b"float64 data\n")
        ids = {t: w.register_channel(topic=t, message_encoding="cdr", schema_id=schema, metadata=meta)
               for t, (_, meta) in channels.items()}
        for t, topic in sorted((t0 + int(o * 1e9), topic) for topic, (offsets, _) in channels.items() for o in offsets):
            w.add_message(channel_id=ids[topic], log_time=t, publish_time=t, data=b"\x00\x01\x00\x00" + bytes(8))
        w.finish()
    return path


class TestRatesThatMeanNothing:
    def test_latched_topics_arent_compared_across_bags(self, tmp_dir):
        # Would catch: /tf_static "rates" (4 messages over the whole bag) of
        # 0.4 Hz and 0.1 Hz reported as a rate anomaly between two healthy
        # bags of different length.
        static = {"/tf_static": ([0, 1, 2, 9.5], {})}
        short = _recording(tmp_dir / "short.mcap", 0, 10, extra=static)
        long = _recording(tmp_dir / "long.mcap", 10, 60, extra={"/tf_static": ([0, 1, 2, 59.5], {})})
        report = run_qc([short, long, long], detect_anomalies=True)
        assert [i for i in report.fleet_issues if i.topic == "/tf_static" and "rate" in i.code] == []

    def test_a_sensor_that_nearly_died_in_one_bag_is_still_compared(self, tmp_dir):
        # Control: under 10 messages in one bag only is a fault, not a
        # latched topic. Also that the two rates in the message differ.
        bags = [_recording(tmp_dir / f"{i}.mcap", 60 * i, 60, imu_hz=0.09 if i == 2 else 0.2) for i in range(3)]
        found = [i for i in run_qc(bags).fleet_issues if i.code == "rate_anomaly"]
        assert [Path(i.bag).name for i in found] == ["2.mcap"]
        assert "Frequency 0.09 Hz" in found[0].message and "median 0.2 Hz" in found[0].message

    def test_a_bag_without_messages_covers_no_time(self, tmp_dir):
        # Would catch: "Gap of 1700000000.0s": an empty bag's start is 0, 1970.
        empty = _recording(tmp_dir / "empty.mcap", 0, 0)
        report = run_qc([empty, _recording(tmp_dir / "a.mcap", 0, 5)])
        assert [i.code for i in report.fleet_issues if "coverage" in i.code] == []


class TestCoverage:
    """Would catch: "Overlap of 90.0s" with a bag of 10 s, and a gap between two
    bags that a longer one covers, from comparing each bag only with the one before."""

    @staticmethod
    def told(tmp_dir, **spans) -> list[str]:
        bags = [_recording(tmp_dir / f"{name}.mcap", start, end - start + 0.02) for name, (start, end) in spans.items()]
        return [i.message.split(" — ")[0] for i in run_qc(bags).fleet_issues if "coverage" in i.code]

    def test_bags_inside_a_longer_one(self, tmp_dir):
        assert self.told(tmp_dir, long=(0, 100), m10_20=(10, 20), n30_40=(30, 40), z150_160=(150, 160)) == [
            "Overlap of 10.0s between long.mcap and m10_20.mcap",
            "Overlap of 10.0s between long.mcap and n30_40.mcap",
            "Gap of 50.0s between long.mcap and z150_160.mcap",
        ]

    def test_two_that_start_together(self, tmp_dir):
        assert self.told(tmp_dir, a=(0, 10), b=(0, 5)) == ["Overlap of 5.0s between b.mcap and a.mcap"]

    def test_every_second_is_accounted_for(self):
        """Against the seconds each bag covers, counted one by one."""
        rng = np.random.default_rng(0)
        for _ in range(200):
            spans = [(int(a), int(a + n)) for a, n in zip(rng.integers(0, 60, 6), rng.integers(1, 15, 6))]
            metas = [(f"/{i}.mcap", SimpleNamespace(start_time_ns=a * 10**9, end_time_ns=b * 10**9, message_count=1))
                     for i, (a, b) in enumerate(spans)]
            seconds = [set(range(a, b)) for a, b in spans]
            issues = [(i.code, float(re.search(r"of ([\d.]+)s", i.message)[1]),
                       [int(n) for n in re.findall(r"(\d)\.mcap", i.message.split(" — ")[0])])
                      for i in _check_coverage_gaps(metas)]
            covered = set().union(*seconds)
            assert sum(sec for code, sec, _ in issues if code == "coverage_gap") == (
                max(covered) + 1 - min(covered) - len(covered))
            overlaps = [(sec, pair) for code, sec, pair in issues if code == "coverage_overlap"]
            for sec, (x, y) in overlaps:
                assert sec == len(seconds[x] & seconds[y]) > 0
            order = sorted(range(6), key=lambda i: (*spans[i], f"/{i}.mcap"))
            assert len(overlaps) == sum(
                any(seconds[i] & seconds[j] for j in order[:k]) for k, i in enumerate(order))

    def test_a_simulated_clock_does_not_flood_the_report(self):
        """100 bags that all start at 0 are 4,950 pairs."""
        metas = [(f"/{i}.mcap", SimpleNamespace(start_time_ns=0, end_time_ns=10**10, message_count=1))
                 for i in range(100)]
        issues = _check_coverage_gaps(metas)
        assert len(issues) == 99 and "overlaps 99 earlier bags" in issues[-1].message
