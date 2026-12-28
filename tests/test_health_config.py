"""Tests for configurable health check thresholds."""

import tempfile
from pathlib import Path

import pytest

from tests.fixtures.generate_test_bags import generate_bag, BagConfig
from resurrector.core.bag_frame import BagFrame
from resurrector.ingest.health_check import HealthChecker, HealthConfig


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


class TestHealthConfig:
    def test_default_config(self):
        config = HealthConfig()
        assert config.rate_drop_threshold == 0.25
        assert config.gap_multiplier == 2.0
        assert config.completeness_threshold == 0.05

    def test_custom_config(self):
        config = HealthConfig(
            rate_drop_threshold=0.5,
            gap_multiplier=3.0,
            completeness_threshold=0.1,
        )
        checker = HealthChecker(config)
        assert checker.config.rate_drop_threshold == 0.5
        assert checker.config.gap_multiplier == 3.0

    def test_zero_messages_no_crash(self):
        """Health checker should not crash on topics with 0 or 1 messages."""
        checker = HealthChecker()
        report = checker.run_all_checks(
            topic_timestamps={"/empty": [], "/single": [1000000000]},
            bag_start_ns=0,
            bag_end_ns=5000000000,
        )
        # Should succeed, not crash
        assert report.score >= 0
        assert "/empty" in report.topic_scores
        assert "/single" in report.topic_scores

    def test_custom_weights(self):
        """Custom scoring weights should be respected."""
        config = HealthConfig(
            weights={
                "message_rate_stability": 100,
                "time_gaps": 0,
                "timestamp_ordering": 0,
                "topic_completeness": 0,
                "message_size_anomalies": 0,
            }
        )
        checker = HealthChecker(config)
        assert checker.WEIGHTS["message_rate_stability"] == 100
        assert checker.WEIGHTS["time_gaps"] == 0


class TestConfigOnABag:
    """``bf.health_report(config=...)``: the one way to score a bag with your own thresholds."""

    @pytest.fixture
    def bf(self, tmp_dir):
        # One camera frame in ten is missing for 5 s, most of them one at a time.
        return BagFrame(generate_bag(tmp_dir / "b.mcap", BagConfig(
            duration_sec=10.0, drop_messages=True, drop_topic="/camera/rgb",
            drop_start_sec=2.0, drop_duration_sec=5.0, drop_rate=0.1)))

    @staticmethod
    def gaps(report):
        return [i for i in report.issues if i.check_name == "time_gaps" and "Gap of" in i.message]

    def test_thresholds_are_used(self, bf):
        """Would catch: health_report(config=...) raising a TypeError, and a config
        given by position taken for ``progress`` and ignored."""
        strict = HealthConfig(gap_multiplier=1.5)
        listed = len(self.gaps(bf.health_report()))
        assert len(self.gaps(bf.health_report(config=strict))) > listed
        assert bf.health_report(strict) is bf.health_report(config=strict)
        assert len(self.gaps(bf.health_report(HealthConfig(gap_multiplier=50)))) == 0

    def test_never_served_from_another_configs_cache(self, bf):
        """Would catch: one cached report for the bag, whatever the thresholds, and a
        config changed in place getting the report of its old values."""
        default = bf.health_report()
        config = HealthConfig(gap_multiplier=1.5)
        strict = bf.health_report(config=config)
        assert strict is not default and bf.health_report() is default
        config.weights["time_gaps"] = 0
        unweighted = bf.health_report(config=config)
        assert unweighted is not strict
        assert unweighted.topic_scores["/camera/rgb"].score > strict.topic_scores["/camera/rgb"].score
        assert bf.health_report(config=HealthConfig(gap_multiplier=1.5)) is strict  # equal values, one pass
        assert bf.health_report(config=HealthConfig()) is default

    def test_a_sweep_does_not_pile_up_reports(self, bf):
        for k in range(12):
            bf.health_report(config=HealthConfig(gap_multiplier=2 + k))
        assert len(bf._health_reports) == 8

    def test_progress_still_works_by_position(self, bf):
        """Would catch: 0.9 code that passes a callback first breaking on the new argument."""
        ticks = []
        assert bf.health_report(ticks.append).score == bf.health_report(progress=ticks.append).score
        with pytest.raises(TypeError, match="config must be a HealthConfig, not dict"):
            bf.health_report({"gap_multiplier": 3})

    def test_run_all_checks_given_a_bag_says_what_to_call(self, bf):
        """Would catch: "'BagFrame' object has no attribute 'items'" for the call the
        README suggested."""
        with pytest.raises(TypeError, match=r"call bf\.health_report\(config=checker\.config\)"):
            HealthChecker(HealthConfig(gap_multiplier=3.0)).run_all_checks(bf)

    def test_each_threshold_moves_its_check(self):
        """Would catch: a HealthConfig field nothing reads."""
        sec = 1_000_000_000
        ref = list(range(0, 60 * sec, sec // 10))
        late = [t for t in ref if t >= 2 * sec]                                       # starts 3% in
        slow = [t for i, t in enumerate(ref) if not (100 <= i < 160 and i % 2)]       # 6 s at half rate
        sizes = [100 if i != 300 else 140 for i in range(len(ref))]                   # one is 40% bigger

        def issues(config, topic, times, sizes=None):
            r = HealthChecker(config).run_all_checks(
                {"/ref": ref, topic: times}, {topic: sizes} if sizes else None, 0, ref[-1])
            return [i.check_name for i in r.topic_scores[topic].issues]

        assert issues(None, "/late", late) == []
        assert issues(HealthConfig(completeness_threshold=0.01), "/late", late) == ["topic_completeness"]
        assert issues(None, "/slow", slow) == ["message_rate_stability"]
        # The messages it lacks are counted all the same; gap_multiplier only says which are listed one by one.
        assert issues(HealthConfig(rate_drop_window_ms=10_000, gap_multiplier=3), "/slow", slow) == ["time_gaps"]
        assert issues(HealthConfig(rate_drop_threshold=0.6, gap_multiplier=3), "/slow", slow) == ["time_gaps"]
        assert issues(None, "/size", ref, sizes) == []
        assert issues(HealthConfig(size_deviation_threshold=0.3), "/size", ref, sizes) == ["message_size_anomalies"]
        assert issues(HealthConfig(min_messages_for_rate_check=1000), "/slow", slow) == []
