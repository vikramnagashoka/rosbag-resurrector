"""Tests for cross-bag anomaly surfacing — v0.7 Feature C.

Covers:
- Modified z-score math (the Iglewicz-Hoaglin robust estimator)
- detect_fleet_anomalies happy path (one bag with an off rate is flagged)
- Per-bag ranking ("most suspicious first")
- Rainy day: <3 bags is a no-op, all-identical fleet yields nothing,
  robustness (one big outlier doesn't mask a second)
- Integration through run_qc(detect_anomalies=True)
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from resurrector.core.anomaly import (
    MODIFIED_Z_CUTOFF,
    AnomalyReport,
    _median,
    _modified_zscores,
    _outliers,
    detect_fleet_anomalies,
)
from resurrector.core.qc import run_qc
from resurrector.demo.sample_bag import generate_bag, BagConfig
from resurrector.ingest.parser import BagMetadata, TopicInfo, parse_bag


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


# ---------------------------------------------------------------------------
# z-score math
# ---------------------------------------------------------------------------


class TestModifiedZScores:
    def test_returns_zeros_for_under_three_samples(self):
        assert _modified_zscores([1.0]) == [0.0]
        assert _modified_zscores([1.0, 2.0]) == [0.0, 0.0]

    def test_identical_values_score_zero(self):
        assert _modified_zscores([5.0, 5.0, 5.0, 5.0]) == [0.0, 0.0, 0.0, 0.0]

    def test_obvious_outlier_exceeds_cutoff(self):
        # Tight cluster around 10 with one value at 100.
        vals = [10.0, 10.1, 9.9, 10.2, 9.8, 100.0]
        zs = _modified_zscores(vals)
        assert abs(zs[-1]) > MODIFIED_Z_CUTOFF
        # The in-cluster points stay well under the cutoff.
        assert all(abs(z) < MODIFIED_Z_CUTOFF for z in zs[:-1])

    def test_mad_zero_fallback_surfaces_lone_differ(self):
        # Majority identical -> MAD is 0; the meanAD fallback should still
        # give the lone differing value a non-zero score.
        vals = [10.0, 10.0, 10.0, 10.0, 18.0]
        zs = _modified_zscores(vals)
        assert zs[-1] != 0.0
        assert abs(zs[-1]) > abs(zs[0])

    def test_robust_to_a_second_outlier(self):
        # Two outliers in a cluster with natural spread (so MAD > 0 and the
        # true robust path runs, not the meanAD fallback). Robust stats mean
        # neither outlier masks the other — the mean/std approach would let
        # the pair inflate the scale and hide themselves.
        vals = [10.0, 11.0, 9.0, 10.5, 9.5, 50.0, 55.0]
        zs = _modified_zscores(vals)
        assert abs(zs[-1]) > MODIFIED_Z_CUTOFF
        assert abs(zs[-2]) > MODIFIED_Z_CUTOFF

    def test_median_even_and_odd(self):
        assert _median([1.0, 2.0, 3.0]) == 2.0
        assert _median([1.0, 2.0, 3.0, 4.0]) == 2.5


# ---------------------------------------------------------------------------
# detect_fleet_anomalies via real bags
# ---------------------------------------------------------------------------


def _meta(path):
    return (str(path), parse_bag(path).get_metadata())


class TestDetectFleetAnomalies:
    def test_under_three_bags_is_noop(self, tmp_dir):
        paths = []
        for i in range(2):
            p = tmp_dir / f"b{i}.mcap"
            generate_bag(p, BagConfig(duration_sec=0.5))
            paths.append(p)
        report = detect_fleet_anomalies([_meta(p) for p in paths])
        assert isinstance(report, AnomalyReport)
        assert report.issues == []
        assert report.ranking == []

    def test_consistent_fleet_has_no_anomalies(self, tmp_dir):
        metas = []
        for i in range(5):
            p = tmp_dir / f"b{i}.mcap"
            generate_bag(p, BagConfig(duration_sec=0.5, imu_hz=100.0))
            metas.append(_meta(p))
        report = detect_fleet_anomalies(metas)
        # A perfectly consistent fleet should rank nobody as suspicious.
        flagged = [r for r in report.ranking if r.score > 0]
        assert flagged == []

    def test_one_off_rate_bag_is_flagged_and_ranked_first(self, tmp_dir):
        metas = []
        # Four bags at 100 Hz IMU, one at 400 Hz (clear outlier).
        for i in range(4):
            p = tmp_dir / f"normal{i}.mcap"
            generate_bag(p, BagConfig(duration_sec=0.5, imu_hz=100.0))
            metas.append(_meta(p))
        odd = tmp_dir / "odd.mcap"
        generate_bag(odd, BagConfig(duration_sec=0.5, imu_hz=400.0))
        metas.append(_meta(odd))

        report = detect_fleet_anomalies(metas)
        # There should be at least one anomaly_rate issue on the odd bag.
        rate_issues = [i for i in report.issues if i.code == "anomaly_rate"]
        assert any("odd.mcap" in (i.bag or "") for i in rate_issues)
        # The odd bag should rank first (highest anomaly score).
        assert report.ranking
        assert "odd.mcap" in report.ranking[0].bag_path
        assert report.ranking[0].score >= 1

    def test_short_duration_bag_flagged_as_scalar_outlier(self, tmp_dir):
        metas = []
        for i in range(4):
            p = tmp_dir / f"full{i}.mcap"
            generate_bag(p, BagConfig(duration_sec=2.0, imu_hz=100.0))
            metas.append(_meta(p))
        short = tmp_dir / "short.mcap"
        generate_bag(short, BagConfig(duration_sec=0.2, imu_hz=100.0))
        metas.append(_meta(short))

        report = detect_fleet_anomalies(metas)
        dur_issues = [i for i in report.issues if i.code == "anomaly_duration"]
        assert any("short.mcap" in (i.bag or "") for i in dur_issues)

    @pytest.mark.parametrize("hz,sec,extra_topics,said", [
        (40, 30, 0, ["40.0 Hz is a 40.1σ outlier (slower) vs fleet median 99.5 Hz across 6 bags",
                     "1,200 messages is a 40.1σ outlier (fewer) vs fleet median 2,985",
                     "total messages 1,200 is a 40.1σ outlier (low) vs fleet median 2,985"]),
        (160, 30, 0, ["160.0 Hz is a 40.5σ outlier (faster) vs fleet median 100.0 Hz across 6 bags",
                      "4,800 messages is a 40.5σ outlier (more) vs fleet median 3,000",
                      "total messages 4,800 is a 40.5σ outlier (high) vs fleet median 3,000"]),
        (100, 3, 0, ["300 messages is a 60.4σ outlier (fewer) vs fleet median 2,985",
                     "duration 3.0s is an outlier (low) vs fleet median 30.0s",
                     "total messages 300 is a 60.4σ outlier (low) vs fleet median 2,985"]),
        (100, 30, 4, ["topic count 5 topics is an outlier (high) vs fleet median 1 topics"]),
    ])
    def test_says_which_way_a_bag_is_off(self, hz, sec, extra_topics, said):
        """Would catch: a slow topic called faster, or a measure that is never compared."""
        def meta(hz, sec=30, extra=0):
            topics = [TopicInfo("/imu", "sensor_msgs/msg/Imu", hz * sec, hz)]
            topics += [TopicInfo(f"/t{i}", "std_msgs/msg/String", 1) for i in range(extra)]
            return BagMetadata(Path("x"), "mcap", sec, 0, sec * 10**9, hz * sec + extra, topics)

        fleet = [(f"{x}.mcap", meta(x)) for x in (98, 99, 100, 101)] + [("again.mcap", meta(100))]
        report = detect_fleet_anomalies([*fleet, ("odd.mcap", meta(hz, sec, extra_topics))])
        assert [(i.bag, i.message) for i in report.issues] == [("odd.mcap", text) for text in said]
        [ranked] = report.ranking
        assert (ranked.bag_path, ranked.score, len(ranked.reasons)) == ("odd.mcap", len(said), len(said))


# ---------------------------------------------------------------------------
# Integration through run_qc
# ---------------------------------------------------------------------------


class TestRunQCIntegration:
    def test_anomalies_off_by_default(self, tmp_dir):
        for i in range(3):
            generate_bag(tmp_dir / f"b{i}.mcap", BagConfig(duration_sec=0.5))
        report = run_qc([tmp_dir])
        assert report.anomaly_ranking == []

    def test_anomalies_on_populates_ranking(self, tmp_dir):
        for i in range(4):
            generate_bag(tmp_dir / f"normal{i}.mcap", BagConfig(duration_sec=0.5, imu_hz=100.0))
        generate_bag(tmp_dir / "odd.mcap", BagConfig(duration_sec=0.5, imu_hz=400.0))
        report = run_qc([tmp_dir], detect_anomalies=True)
        assert report.anomaly_ranking  # non-empty
        # Serializes cleanly for JSON / API consumption.
        d = report.to_dict()
        assert "anomaly_ranking" in d
        assert any(r["score"] > 0 for r in d["anomaly_ranking"])

    def test_anomaly_ranking_round_trips_json(self, tmp_dir):
        for i in range(4):
            generate_bag(tmp_dir / f"normal{i}.mcap", BagConfig(duration_sec=0.5, imu_hz=100.0))
        generate_bag(tmp_dir / "odd.mcap", BagConfig(duration_sec=0.5, imu_hz=400.0))
        report = run_qc([tmp_dir], detect_anomalies=True)
        import json
        parsed = json.loads(report.to_json())
        assert isinstance(parsed["anomaly_ranking"], list)


class TestWhatCountsAsAnOutlier:
    """The fleet's own spread decides, but never for a difference under 5%."""

    def test_one_short_bag_among_identical_ones(self):
        # Would catch: three bags of 10 s and one of 2 s giving "no
        # anomalies": when most are identical there is no spread to divide
        # by, and the fallback's cutoff can't be reached with four bags.
        assert list(_outliers([10.0, 10.0, 10.0, 2.0])) == [3]

    def test_a_difference_nobody_can_see_is_not_one(self):
        # Would catch: "10.0 Hz is a 7.1σ outlier vs fleet median 10.0 Hz":
        # recorders with a stable clock differ in the fourth decimal.
        assert _outliers([10.0, 10.0001, 9.9999, 10.0, 10.002]) == {}
        assert _outliers([10.0, 10.0, 10.0, 10.001]) == {}

    def test_an_outlier_from_zero(self):
        # Control: a relative difference from a median of 0 doesn't divide by it.
        assert _outliers([0.0, 0.0, 0.0, 4.0]) == {3: ("an outlier", "others 0")}

    @pytest.mark.parametrize("counts, said", [
        ([1000, 1000, 1000, 1000, 0], "0 messages is an outlier (fewer) vs fleet median 1,000"),
        ([1000, 1010, 990, 1005, 0], "outlier (fewer) vs fleet median 1,000"),
        ([0, 0, 0, 0, 40], "40 messages is an outlier (more) vs fleet median 0"),
        ([0, 0, 0, 0, 0], None),
    ])
    def test_a_topic_without_messages_is_one(self, counts, said):
        """Would catch: the one run of five whose IMU recorded nothing left out
        of the comparison, and called like the others."""
        def meta(n):
            topics = [TopicInfo("/imu", "sensor_msgs/msg/Imu", n, n / 10 or None),
                      TopicInfo("/log", "std_msgs/msg/String", 5000, 500.0)]
            return BagMetadata(Path("b"), "mcap", 10.0, 0, 10**10, 5000 + n, topics)

        report = detect_fleet_anomalies([(f"/{i}.mcap", meta(n)) for i, n in enumerate(counts)])
        found = [(i.bag, i.message) for i in report.issues if i.topic == "/imu"]
        assert [bag for bag, _ in found] == (["/4.mcap"] if said else [])
        assert not said or said in found[0][1] and report.ranking[0].bag_path == "/4.mcap"
