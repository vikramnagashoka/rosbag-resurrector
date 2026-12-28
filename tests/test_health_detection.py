"""What the health check finds, and what it must leave alone.

Most tests feed planted timestamps to ``HealthChecker.run_all_checks``, which
runs the same code as ``bf.health_report()`` (tests/test_health_streaming.py
holds the two together). The ones about file order, ``header.stamp`` and
empty topics write a bag.
"""

from __future__ import annotations

import json
import re
import struct

import numpy as np
import pytest
from mcap.writer import CompressionType, IndexType, Writer

from resurrector.core.bag_frame import BagFrame
from resurrector.core.qc import run_qc
from resurrector.demo.sample_bag import BagConfig, generate_bag, generate_test_suite
from resurrector.ingest.health_check import (
    MAX_INLINE_ISSUES, HealthChecker, HealthConfig, Severity,
)
from resurrector.ingest.parser import parse_bag

T0 = 1_700_000_000_000_000_000
SEC = 1_000_000_000


def every(hz: float, sec: float, start: float = 0.0) -> np.ndarray:
    """Log times of a topic at ``hz`` for ``sec`` seconds from ``start``."""
    return T0 + ((start + np.arange(round(hz * sec)) / hz) * SEC).round().astype(np.int64)


def silent(times: np.ndarray, start: float, end: float) -> np.ndarray:
    """``times`` without the messages in ``[start, end)``."""
    t = (times - T0) / SEC
    return times[(t < start) | (t >= end)]


def holed(sec: int, missing: int, seed: int = 0) -> np.ndarray:
    """Log times of a topic at 100 Hz that lost ``missing`` messages in a row in every second,
    each time from somewhere else on: at the same place, that's how a node with pauses sends."""
    starts = 100 * np.arange(sec) + np.random.default_rng(seed).integers(1, 100 - missing, sec)
    return np.delete(every(100, sec), (starts[:, None] + np.arange(missing)).ravel())


def report(topics: dict, config: HealthConfig | None = None, sizes: dict | None = None, sec: float | None = None):
    """The report of a bag holding these topics, ``sec`` long (else as long as they are)."""
    full = [t for t in topics.values() if len(t)]
    end = T0 + int(sec * SEC) if sec else int(max(t[-1] for t in full))
    return HealthChecker(config).run_all_checks(topics, sizes, T0, end)


def found(th, check: str) -> list:
    return [i for i in th.issues if i.check_name == check]


REF = {"/ref": every(10, 30)}


class TestMissingMessages:
    def test_single_drops_are_counted_and_cost_their_share(self):
        """Would catch: 5% of a 100 Hz topic lost one message at a time, of which
        11 of 137 places were found, for a score of 99."""
        rng = np.random.default_rng(0)
        t = every(100, 30)
        keep = rng.random(len(t)) > 0.05
        keep[[0, -1]] = True
        lost = int((~keep).sum())
        th = report({"/a": t[keep]}).topic_scores["/a"]
        summary = th.issues[-1]
        assert summary.details["missing"] == lost == 160
        assert "About 160 of 3000 messages missing (5.3%)" in summary.message
        assert summary.severity is Severity.WARNING
        assert th.score == 94

    def test_jitter_is_not_loss(self):
        """Would catch: an interval over 1.5x the usual called a missing message
        when the next one is short by as much."""
        rng = np.random.default_rng(1)
        t = every(100, 30) + (rng.uniform(-0.45, 0.45, 3000) * 0.01 * SEC).astype(np.int64)
        th = report({"/a": np.sort(t)}).topic_scores["/a"]
        (note,) = th.issues  # by its messages' times it could as well be several nodes
        assert th.score == 100 and note.severity is Severity.INFO and "so it is judged by how many come, ~100" in note.message

    @pytest.mark.parametrize("held", [5, 40])
    def test_messages_that_came_late_are_not_missing(self, held):
        """Would catch: a queue that was held up and then flushed (seen on every
        real robot bag) reported as a hole full of missing messages."""
        t = every(100, 30)
        t[1000:1000 + held] = t[1000 + held] - np.arange(held, 0, -1) * 10_000
        th = report({"/a": t}).topic_scores["/a"]
        assert (th.score, th.issues) == (100, [])

    def test_a_hold_up_over_the_window_is_told_apart_from_a_gap(self):
        t = every(100, 30)
        t[1000:1080] = t[1080] - np.arange(80, 0, -1) * 10_000
        th = report({"/a": t}).topic_scores["/a"]
        (issue,) = th.issues
        assert "none missing" in issue.message and issue.severity is Severity.WARNING
        assert th.score == 99  # nothing is lost, but 100 would say that there's nothing to see

    def test_early_messages_make_up_for_a_long_interval_after_them(self):
        """Would catch: 18 drops on a tactile sensor that lost nothing: its timer
        fires 10 ms early now and then, and 30 ms after that."""
        d = np.full(1500, 20)
        d[10::50], d[12::50] = 10, 30
        t = T0 + np.concatenate([[0], np.cumsum(d)]) * 1_000_000
        assert report({"/a": t}).topic_scores["/a"].issues == []

    def test_same_damage_same_score_at_any_length(self):
        """Would catch: 60 s with a hole every second scoring 76 and 600 s of the
        same scoring 96, because only the first 100 gaps counted."""
        short, long = (report({"/a": holed(sec, 30)}).topic_scores["/a"] for sec in (60, 600))
        assert short.score == long.score == 70
        assert len([i for i in found(short, "time_gaps") if i.message.startswith("Gap of")]) == 60
        *listed, summary = found(long, "time_gaps")
        assert len(listed) == MAX_INLINE_ISSUES
        assert summary.details["gaps"] == 600
        assert "in 600 gaps, of which the 100 longest are listed" in summary.message
        assert report({"/a": holed(600, 30)}).recommendations[0].startswith("Topic /a has time gaps.")

    def test_the_longest_gaps_are_the_ones_listed(self):
        """Would catch: a 20 s outage left out because 100 small gaps came first."""
        t = silent(holed(600, 10), 550, 570)
        worst = max(found(report({"/a": t}).topic_scores["/a"], "time_gaps")[:-1],
                    key=lambda i: i.details["gap_duration_ms"])
        assert worst.details["gap_duration_ms"] == pytest.approx(20_050, abs=60)
        assert worst.severity is Severity.ERROR

    def test_a_hole_in_a_topic_that_started_late_is_found(self):
        """Would catch: /late, 10 Hz from the middle of the bag, hiding a 0.6 s
        hole because its rate was averaged over the whole recording."""
        th = report({**REF, "/late": silent(every(10, 6, start=24), 26, 26.6)}).topic_scores["/late"]
        (gap,) = found(th, "time_gaps")
        assert gap.details["estimated_missing"] == 6
        assert gap.start_time_sec == pytest.approx(T0 / SEC + 25.9, abs=0.01)

    def test_a_gap_counts_every_message_it_swallowed(self):
        """Would catch: '~20 missing messages' where 30 were cut out."""
        th = report({"/a": silent(every(100, 30), 10, 10.3)}).topic_scores["/a"]
        (gap,) = th.issues
        assert gap.message == "Gap of 310.0ms detected (~30 missing messages)"


class TestWhatFailsAGate:
    """``qc --fail-on-error`` fails on an ERROR, so it takes damage that matters."""

    @staticmethod
    def errors(times, **config) -> list[str]:
        return [i.message for i in report({"/a": times}, HealthConfig(**config)).errors]

    def test_a_few_milliseconds_are_no_error(self):
        """Would catch: an ERROR for each 6 ms hole in a 1 kHz IMU: good robot
        recordings scoring 93 to 98 with hundreds of errors."""
        t = np.delete(every(1000, 20), [k + i for k in (3000, 7000, 11000, 15000) for i in range(5)])
        r = report({f"/imu{i}": t for i in range(4)})
        assert r.score == 99 and r.errors == []
        assert [i.message for i in r.warnings] == ["Gap of 6.0ms detected (~5 missing messages)"] * 16

    @pytest.mark.parametrize("hz", [10, 100, 1000])
    def test_a_second_of_silence_is_an_error(self, hz):
        assert len(self.errors(silent(every(hz, 30), 10, 11))) == 1
        assert self.errors(silent(every(hz, 30), 10, 10.8)) == []

    def test_a_slow_topic_gets_five_of_its_intervals(self):
        """Would catch: every pair of missed messages of a 1 Hz status an ERROR."""
        assert self.errors(silent(every(1, 60), 10, 13)) == []
        assert len(self.errors(silent(every(1, 60), 10, 15))) == 1

    @pytest.mark.parametrize("one_in, severity", [(4, Severity.ERROR), (7, Severity.WARNING)])
    def test_losing_a_fifth_is_an_error_even_one_message_at_a_time(self, one_in, severity):
        rng = np.random.default_rng(1)
        keep = np.ones(6000, dtype=bool)
        for k in range(one_in, 6000 - one_in, one_in):  # apart, so that none make a gap or a slow stretch
            keep[k + rng.integers(0, one_in - 1)] = False
        (summary,) = report({"/a": every(100, 60)[keep]}).topic_scores["/a"].issues
        assert summary.severity is severity and "messages missing" in summary.message

    def test_losing_a_fifth_in_short_gaps_is_an_error(self):
        """Would catch: a topic gone for half of every second, only warned about."""
        (message,) = self.errors(holed(60, 50))
        assert message.startswith("About 3000 of 6000 messages missing (50.0%), in 60 gaps")

    def test_a_topic_that_stops_for_good(self):
        """Would catch: a camera that died after 2 of 60 s passing ``qc --fail-on-error`` with a warning."""
        a, long_ref = every(30, 60), {"/ref": every(100, 60)}
        for sec, severity in ((2, Severity.ERROR), (47, Severity.ERROR), (49, Severity.ERROR), (56, Severity.WARNING)):
            (end,) = report({**long_ref, "/a": a[:30 * sec]}).topic_scores["/a"].issues
            assert end.severity is severity and end.message.startswith("Topic ends"), sec
        # Of an hour the last half minute counts, too: 5% of it would be three.
        hour = {"/ref": every(10, 3600)}
        (end,) = report({**hour, "/a": every(10, 3570)}).topic_scores["/a"].issues
        assert end.message.startswith("Topic ends 30.0s before") and end.severity is Severity.ERROR
        assert report({**hour, "/a": every(10, 3595)}).issues == []

    def test_one_gap_over_a_fifth_of_a_short_topic(self):
        assert self.errors(silent(every(10, 3), 1, 1.7)) == ["Gap of 800.0ms detected (~7 missing messages)"]

    def test_the_first_messages_before_a_node_gets_going(self):
        """Would catch: /diagnostics, which sends one message a second until it's
        up and then 50 a second, failing three good recordings."""
        t = np.concatenate([every(1, 2), every(50, 28, start=2)])
        issues = report({**REF, "/diag": t}).topic_scores["/diag"].issues
        assert {i.severity for i in issues} == {Severity.WARNING}
        assert issues[0].message == ("Gap of 1000.0ms detected (~49 missing messages, "
                                     "before the topic reached its usual rate)")
        assert self.errors(t[:300]) == []  # nor for the 98 of 398 it "lost" that way
        assert len(self.errors(silent(every(50, 30), 0.1, 2))) == 1  # it was running: an outage

    def test_a_topic_that_never_reaches_the_rate_you_name(self):
        """Would catch: a TypeError, as no interval was ever about the expected one, or a
        warning only, which `qc --fail-on-error` passes."""
        r = HealthChecker().run_all_checks({"/a": every(0.5, 40)}, None, T0, T0 + 40 * SEC, {"/a": 100.0})
        assert [i.message for i in r.errors] == [
            "Message rate dropped to 0.5Hz (expected ~100.0Hz) for 38000ms",
            "About 3781 of 3801 messages missing (99.5%), in 1 slower stretch. Typical interval: 10.0ms"]
        assert r.score == 0

    def test_thresholds(self):
        ms = np.delete(every(1000, 20), slice(5000, 5005))
        assert len(self.errors(ms, gap_error_min_sec=0)) == 1
        two_sec = silent(every(100, 60), 10, 12)
        assert len(self.errors(two_sec)) == 1 and self.errors(two_sec, gap_error_min_sec=3) == []
        half = holed(60, 50)
        assert len(self.errors(half)) == 1 and self.errors(half, loss_error_threshold=0.6) == []


class TestRateDrops:
    def test_a_slow_stretch_is_one_issue(self):
        """Would catch: 5 s at half rate reported as 100 gaps and rate drops."""
        t = every(100, 30)
        i = np.arange(len(t))
        t = t[(i < 1000) | (i >= 1500) | (i % 2 == 0)]
        r = report({"/a": t})
        (issue,) = r.topic_scores["/a"].issues
        assert issue.check_name == "message_rate_stability"
        assert issue.message == "Message rate dropped to 50.0Hz (expected ~100.0Hz) for 5000ms"
        assert "the rate dropped" in r.recommendations[0]
        assert r.topic_scores["/a"].score == 91

    def test_a_gap_is_not_also_a_rate_drop(self):
        """Would catch: one 2 s outage listed twice, as a gap and as a rate of 0.5 Hz."""
        th = report({"/a": silent(every(100, 30), 10, 12)}).topic_scores["/a"]
        assert [i.check_name for i in th.issues] == ["time_gaps"]


class TestNoFalseAlarms:
    def test_events_get_one_note_and_no_gaps(self):
        """Would catch: a topic of events scoring 48 with 'increase buffer size'."""
        starts = 2 * np.arange(15) + np.random.default_rng(1).uniform(0, 1.4, 15)
        bursts = np.concatenate([every(20, 0.5, start=at) for at in starts])
        r = report({**REF, "/events": bursts})
        th = r.topic_scores["/events"]
        (note,) = th.issues
        assert note.severity is Severity.INFO and "15 bursts of about 10" in note.message
        assert th.score == r.score == 100 and r.recommendations == []

    @pytest.mark.parametrize("topic, text", [("/rosout", "Its messages are events"), ("/parameter_events", "Its messages are events"),
                                             ("/robot1/rosout", "Its messages are events"), ("/clicks", "steady rate")])
    def test_an_irregular_topic_gets_one_note_and_no_gaps(self, topic, text):
        """Would catch: /rosout scoring 49 because log lines don't come at a rate."""
        t = T0 + (np.sort(np.random.default_rng(3).uniform(0, 30, 80)) * SEC).astype(np.int64)
        r = report({**REF, topic: t})
        (note,) = r.topic_scores[topic].issues
        assert note.severity is Severity.INFO and text in note.message
        assert "All messages" not in note.message
        assert r.topic_scores[topic].score == 100 and r.recommendations == []

    @pytest.mark.parametrize("n", [10, 12, 15, 20, 30, 100])
    def test_a_few_log_lines_are_never_judged(self, n):
        """Would catch: "Gap of 41 s, ~3 missing" of 15 log lines in five minutes: with few, the intervals
        look even often enough (75 of 100 such recordings)."""
        rng = np.random.default_rng(n)
        for _ in range(20):
            t = T0 + (np.sort(rng.uniform(0, 300, n)) * SEC).astype(np.int64)
            th = report({"/ref": every(10, 300), "/rosout": t}).topic_scores["/rosout"]
            assert th.score == 100 and {i.severity for i in th.issues} == {Severity.INFO}, th.issues

    def test_an_irregular_topic_says_when_its_messages_are(self):
        """Would catch: times counted from 1970 instead of the bag's start."""
        t = T0 + (np.sort(np.random.default_rng(3).uniform(10, 20, 80)) * SEC).astype(np.int64)
        (note,) = report({**REF, "/rosout": t}).topic_scores["/rosout"].issues
        first, last = ((x - T0) / SEC for x in (t[0], t[-1]))
        assert note.message.endswith(f" All messages are between {first:.1f}s and {last:.1f}s.")

    @pytest.mark.parametrize("n,noted", [(4, False), (6, True)])
    def test_a_few_messages_at_the_start_are_no_warning(self, n, noted):
        """Would catch: four messages of a node with little to say reported as a topic that ended early."""
        th = report({**REF, "/seldom": every(1, n)}).topic_scores["/seldom"]
        assert (th.score, [i.severity for i in th.issues]) == (100, [Severity.INFO] * noted)

    @pytest.mark.parametrize("topic", ["/tf_static", "/map", "/robot_description", "/robot1/tf_static"])
    @pytest.mark.parametrize("n", [1, 3, 12])
    def test_latched_topics(self, topic, n):
        """Would catch: three /tf_static messages at the start scoring 85 for not
        spanning the recording."""
        th = report({**REF, topic: every(20, n / 20)}).topic_scores[topic]
        assert (th.score, th.issues) == (100, [])

    @pytest.mark.parametrize("hz,n", [(1, 3), (1, 10), (0.2, 6)])
    def test_the_last_message_of_a_slow_topic_comes_before_the_end(self, hz, n):
        """Would catch: a 1 Hz topic of a 10 s bag that 'ends 1.0s before bag end',
        and a 3-message one with 'rate dropped' and a score of 75."""
        slow = every(hz, n / hz)
        th = report({"/ref": every(100, n / hz), "/slow": slow}).topic_scores["/slow"]
        assert (th.score, th.issues) == (100, [])

    def test_the_demo_bag_is_clean(self, tmp_path):
        """Would catch: `resurrector demo` scoring 99 with no issue to say why."""
        r = BagFrame(generate_bag(tmp_path / "demo.mcap", BagConfig(duration_sec=5.0))).health_report()
        assert r.score == 100 and r.recommendations == []
        assert [(i.topic, i.message, i.severity) for i in r.issues] == [
            ("/tf", "Recorded no messages", Severity.INFO)]


class TestPartialTopics:
    def test_ends_early_and_starts_late_get_their_own_advice(self):
        """Would catch: a sensor that died told to 'start all nodes' first."""
        r = report({**REF, "/died": every(100, 3), "/late": every(100, 15, start=15)})
        died, late = r.topic_scores["/died"], r.topic_scores["/late"]
        assert "ends 27.0s before bag end" in died.issues[0].message
        assert "starts 15.0s after bag start" in late.issues[0].message
        assert died.score < late.score < 100
        (about_late, about_died) = r.recommendations
        assert "/late started late" in about_late and "Start all nodes" in about_late
        assert "/died stopped" in about_died and "Start all nodes" not in about_died

    def test_a_topic_without_messages_is_noted_and_left_out_of_the_average(self):
        """Would catch: a sensor dead for the whole recording scoring 100, unmentioned,
        and raising the bag's average."""
        r = report({"/dead": np.array([], dtype=np.int64), "/a": silent(every(100, 30), 10, 20)})
        dead = r.topic_scores["/dead"]
        assert dead.empty and [(i.message, i.severity) for i in dead.issues] == [
            ("Recorded no messages", Severity.INFO)]
        assert r.score == r.topic_scores["/a"].score == 66

    def test_a_bag_without_messages_scores_zero(self):
        r = HealthChecker().run_all_checks({"/a": []}, None, 0, 0)
        assert r.score == 0 and r.errors[0].message == "The bag has no messages"


class TestSizes:
    @pytest.mark.parametrize("off, count", [(slice(150, 151), "1 message"), (slice(100, 220), "120 messages"),
                                            (slice(200, None), "100 messages")])
    def test_smaller_ones_are_a_warning_however_many(self, off, count):
        """Would catch: qc failing for a list that is empty for a while, or a camera in a tunnel."""
        sizes = np.full(300, 1000)
        sizes[off] = 9
        th = report({"/a": every(10, 30)}, sizes={"/a": sizes}).topic_scores["/a"]
        (issue,) = th.issues
        assert th.score == 99 and issue.severity is Severity.WARNING
        assert issue.message == (f"{count} smaller than usual (down to 9 bytes, usually 1000): a shorter list or text, a compressed "
                                 "picture with less in it, a setting that changed, or messages cut short")

    def test_a_type_with_lists_changes_size_all_the_time(self):
        """Would catch: diagnostics and markers called corrupt for having more to say."""
        sizes = np.where(np.arange(300) % 7 == 0, 1600, 800)
        th = report({"/diagnostics": every(10, 30)}, sizes={"/diagnostics": sizes}).topic_scores["/diagnostics"]
        assert th.score == 100 and [i.severity for i in th.issues] == [Severity.INFO]

    def test_jpegs_grow_with_the_scene(self):
        """Would catch: a good camera recording failing qc for "166 messages with
        abnormal size", its JPEGs up to 1.7 times the median as the view filled up."""
        t = every(30, 40)
        sizes = np.interp(np.arange(1200), [0, 900, 1200], [150_000, 150_000, 256_000]).astype(int)
        th = report({"/camera": t}, sizes={"/camera": sizes}).topic_scores["/camera"]
        assert th.score == 100 and [i.severity for i in th.issues] == [Severity.INFO]
        assert "drifts" in th.issues[0].message
        for at in (900, 1024):  # a changed setting, in the middle of a block of messages or between two
            cut = np.where(np.arange(1200) < at, 150_000, 256_000)
            th = report({"/camera": t}, sizes={"/camera": cut}).topic_scores["/camera"]
            assert th.score == 99 and th.issues[0].severity is Severity.WARNING
            assert "larger than usual (up to 256000 bytes, usually 150000)" in th.issues[0].message
            cut = np.where(np.arange(1200) < at, 150_000, 60_000)
            th = report({"/camera": t}, sizes={"/camera": cut}).topic_scores["/camera"]
            assert th.score == 99 and th.issues[0].severity is Severity.WARNING
            assert "smaller than usual (down to 60000 bytes, usually 150000)" in th.issues[0].message

    def test_smaller_and_larger_ones_are_one_warning(self):
        sizes = np.full(1000, 500)
        sizes[300:420], sizes[700:780] = 2000, 10
        th = report({"/a": every(10, 100)}, sizes={"/a": sizes}).topic_scores["/a"]
        (issue,) = th.issues
        assert th.score == 99 and issue.severity is Severity.WARNING
        assert issue.message.startswith("200 messages of another size than usual (80 smaller, 120 larger; 10 to 2000 bytes, usually 500): "
                                        "a shorter or longer list or text")

    @pytest.mark.parametrize("small, large, said, cut_short", [
        (92, 8, "100 messages of another size than usual (92 smaller, 8 larger; ", True),
        (8, 92, "100 messages of another size than usual (8 smaller, 92 larger; ", True),
        (100, 0, "100 messages smaller than usual (down to 100 bytes", True),
        (0, 100, "100 messages larger than usual (up to 2000 bytes", False),
    ])
    def test_a_few_of_the_other_kind_are_told(self, small, large, said, cut_short):
        """Would catch: 100 smaller messages, of which 8 were larger; and larger ones that may have been cut short."""
        sizes = np.full(1000, 500)
        sizes[300:300 + small], sizes[300 + small:300 + small + large] = 100, 2000
        r = report({"/a": every(10, 100)}, sizes={"/a": sizes})
        (issue,) = r.topic_scores["/a"].issues
        assert issue.message.startswith(said) and r.topic_scores["/a"].score == 99
        (advice,) = [text for text in r.recommendations if "message size" in text]
        assert ("cut short" in advice) == ("cut short" in issue.message) == cut_short

    @pytest.mark.parametrize("share, times", [(0.15, 1), (0.3, 3), (0.45, 5)])
    def test_a_list_that_grows_now_and_then_isnt_an_error(self, share, times):
        """Would catch: qc failing for "656 messages with abnormal size" of detections that were empty until something came."""
        sizes = np.full(3000, 64)
        for at in np.linspace(100, 2000, times).astype(int):
            sizes[at:at + int(3000 * share / times)] = 604
        th = report({"/detections": every(10, 300)}, sizes={"/detections": sizes}).topic_scores["/detections"]
        assert th.score == 99 and [i.severity for i in th.issues] == [Severity.WARNING]


def test_a_silence_shared_by_every_topic_is_the_recorder():
    """Would catch: a paused recorder told as N sensor faults, or one sensor's gap
    called a pause of the recorder."""
    a, b = every(100, 60), every(10, 60)
    shared = report({"/a": silent(a, 20, 30), "/b": silent(b, 20, 30)})
    (jump,) = [i for i in shared.issues if i.topic is None]
    assert jump.message == ("No topic has a message for 10.0s, from 19.99s on: the recording was paused or stalled, "
                            "or the recorder's clock was set forward") and jump.severity is Severity.ERROR
    # Told once, and no fault of a topic: it costs the bag its share of the 60 s.
    assert {t: (s.score, s.issues) for t, s in shared.topic_scores.items()} == {"/a": (100, []), "/b": (100, [])}
    assert shared.score == 83 and "Look at the recorder first" in shared.recommendations[0]
    alone = report({"/a": silent(a, 20, 30), "/b": b})
    assert [i for i in alone.issues if i.topic is None] == []


def test_one_topics_dropout_is_no_clock_fault():
    """Would catch: a 200 Hz IMU silent for 1.5 s also reported as "Clock jump of
    1.50s detected", which sends the user looking at time sync."""
    imu = silent(every(200, 30), 10, 11.5)
    slow = {"/status": every(0.5, 30)}  # too slow to tell whether it was silent then
    for topics in ({"/imu": imu}, {**REF, "/imu": imu}, {"/cam": every(30, 30), **REF, "/imu": imu},
                   {**slow, "/imu": imu}):
        r = report(topics)
        assert [i.check_name for i in r.issues] == ["time_gaps"]
        (order,) = [x for x in r.topic_scores["/imu"].results if x.check_name == "timestamp_ordering"]
        assert order.passed and order.score == 100


DAMAGE = {
    "clean": every(100, 30),
    "one drop": np.delete(every(100, 30), 1500),
    "many drops": np.delete(every(100, 30), slice(5, 2900, 40)),
    "gap": silent(every(100, 30), 10, 12),
    "slow": np.delete(every(100, 30), slice(1001, 1500, 2)),
    "late": every(100, 20, start=10),
    "early": every(100, 20),
    "backwards": np.concatenate([every(100, 15), every(100, 15, start=14.9)]),
    "few": every(1, 8),
}


@pytest.mark.parametrize("name", DAMAGE)
def test_under_100_there_is_always_an_issue(name):
    """Would catch: 99/100 with nothing to explain it."""
    r = report({**REF, "/a": DAMAGE[name]}, sec=30)
    th = r.topic_scores["/a"]
    assert (th.score < 100) == (name not in ("clean", "few"))
    assert any(i.severity is not Severity.INFO for i in th.issues) == (th.score < 100) or name == "one drop"
    assert th.issues or th.score == 100
    for result in th.results:
        assert result.passed == (result.score == 100)


# ---------------------------------------------------------------- bags


HEADER_DEF = b"""std_msgs/Header header
float64 x
================================================================================
MSG: std_msgs/Header
builtin_interfaces/Time stamp
string frame_id
"""


def write_bag(path, messages, *, stamped=(), channels=None, **writer):
    """``messages``: ``(topic, log_time, stamp or None)`` in the order to write
    them. ``channels`` maps a topic to a list picking each message's channel."""
    with open(path, "wb") as f:
        w = Writer(f, **writer)
        w.start(profile="ros2", library="test")
        plain = w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data\n")
        header = w.register_schema("test_msgs/msg/Stamped", "ros2msg", HEADER_DEF)
        ids: dict = {}
        for k, (topic, t, stamp) in enumerate(messages):
            key = (topic, channels[topic][k] if channels and topic in channels else 0)
            if key not in ids:
                ids[key] = w.register_channel(topic, "cdr", header if topic in stamped else plain)
            data = b"\x00\x01\x00\x00"
            if topic in stamped:
                data += struct.pack("<iII", stamp // SEC, stamp % SEC, 1) + b"\x00" * 4
            w.add_message(ids[key], int(t), data + struct.pack("<d", 0.0), int(t))
        w.finish()
    return path


FILES = {
    "chunked": {"chunk_size": 4096},
    "uncompressed": {"chunk_size": 4096, "compression": CompressionType.NONE},
    "no chunks": {"use_chunking": False},
    "no index": {"index_types": IndexType.NONE},
}


class TestOrder:
    @pytest.mark.parametrize("kind", FILES)
    def test_log_times_that_step_back_in_the_file(self, tmp_path, kind):
        """Would catch: the check reading messages sorted by log time, where none
        can step back: 10 swapped pairs scored 100 with no issue."""
        t = every(100, 30).tolist()
        for i in range(500, 1500, 100):
            t[i], t[i + 1] = t[i + 1], t[i]
        bag = write_bag(tmp_path / "ooo.mcap", [("/a", x, None) for x in t], **FILES[kind])
        r = BagFrame(bag).health_report()
        issues = r.topic_scores["/a"].issues
        assert [i.message for i in issues] == ["Out-of-order timestamp: jumped backwards by 10.0ms"] * 10
        assert issues[0].start_time_sec == pytest.approx(T0 / SEC + 5.01)
        assert r.score < 100 and "out of order" in r.recommendations[0]

    def test_only_a_clock_that_moved_is_an_error(self):
        """Would catch: 21 of 71 teleop recordings failing qc because the recorder's
        threads wrote /tf messages 1 to 9 ms out of order."""
        t = every(100, 30)
        swapped = np.concatenate([t[:1000], t[1001:1002], t[1000:1001], t[1002:]])
        r = report({"/a": swapped})
        assert r.errors == [] and len(r.warnings) == 1 and "Nothing to do" in r.recommendations[0]
        set_back = report({"/a": np.concatenate([every(100, 15), every(100, 15, start=14.8)])})
        assert len(set_back.errors) == 1 and "clock was set back" in set_back.recommendations[0]
        strict = report({"/a": swapped}, HealthConfig(out_of_order_error_min_ms=5))
        assert len(strict.errors) == 1

    @pytest.mark.parametrize("kind", FILES)
    def test_header_stamps_that_step_back(self, tmp_path, kind):
        """Would catch: header.stamp never read: a clock set back 0.5 s, 30 times,
        scored 100 with no issue."""
        t = every(100, 30).tolist()
        bag = write_bag(tmp_path / "stamp.mcap", [
            ("/imu", x, x - (SEC // 2 if i % 100 == 50 else 0)) for i, x in enumerate(t)],
            stamped={"/imu"}, **FILES[kind])
        r = BagFrame(bag).health_report()
        (issue,) = r.topic_scores["/imu"].issues
        assert issue.message == "header.stamp went backwards 30 times, by up to 490.0ms"
        assert issue.check_name == "timestamp_ordering" and issue.severity is Severity.WARNING
        assert r.score < 100 and "header.stamp" in r.recommendations[0]

    def test_microseconds_and_unset_stamps_are_not_faults(self, tmp_path):
        """Would catch: a multi-threaded recorder's 0.1 ms swaps (248 on /tf of one
        real bag) called a clock fault, or stamps left at 0 called one that went back."""
        t = every(100, 30).tolist()
        t[1000] = t[1001] + 100_000
        bag = write_bag(tmp_path / "b.mcap", [("/a", x, 0 if i % 2 else x) for i, x in enumerate(t)],
                        stamped={"/a"})
        (unset,) = (th := BagFrame(bag).health_report().topic_scores["/a"]).issues
        assert "header.stamp is not set (0) on 1,500 of 3,000 messages" in unset.message
        assert th.score == 99

    def test_each_publisher_of_a_topic_has_its_own_clock(self, tmp_path):
        """Would catch: two nodes on one topic, one with a stale clock, called a
        stamp going back 1,500 times."""
        t = every(100, 30).tolist()
        messages = [("/tf", x, x - (SEC // 10 if i % 2 else 0)) for i, x in enumerate(t)]
        two = write_bag(tmp_path / "two.mcap", messages, stamped={"/tf"},
                        channels={"/tf": [i % 2 for i in range(len(t))]})
        assert BagFrame(two).health_report().score == 100
        # On one channel nothing says they are two: a note, without a cost.
        one = write_bag(tmp_path / "one.mcap", messages, stamped={"/tf"})
        r = BagFrame(one).health_report()
        assert r.score == 100 and [i.severity for i in r.issues] == [Severity.INFO]
        assert "several nodes" in r.issues[0].message

    def test_iter_timing_is_file_order_with_stamps(self, tmp_path):
        t = every(100, 1).tolist()
        t[50], t[51] = t[51], t[50]
        wrote = [(topic, x, x - 5 if topic == "/imu" else None) for x in t for topic in ("/imu", "/x")]
        for kind, options in FILES.items():
            bag = write_bag(tmp_path / f"{kind}.mcap", wrote, stamped={"/imu"}, **options)
            got = [(topic, x, stamp) for topic, x, _, stamp in parse_bag(bag).iter_timing()]
            assert got == wrote, kind


class TestTypicalTiming:
    @pytest.mark.parametrize("times", [silent(every(200, 60), 20, 35), silent(every(200, 600), 20, 590)],
                             ids=["silent for a quarter", "silent for nearly all of it"])
    def test_is_the_same_however_the_file_is_cut(self, tmp_path, times):
        """Would catch: a topic judged by the first chunk, so that a copy with other chunks, or
        without an index, has another score."""
        got = {}
        for name, options in {**FILES, "small chunks": {"chunk_size": 2_000}, "big chunks": {"chunk_size": 200_000}}.items():
            bag = write_bag(tmp_path / f"{name}.mcap", [("/a", x, None) for x in times.tolist()], **options)
            ((topic, (runs, sizes)),) = parse_bag(bag).sampled_timing().items()
            assert topic == "/a" and set(sizes) == {12} and 10 <= len(runs) <= 16
            assert np.median(np.concatenate(runs)) == 5_000_000 and 1000 < sum(map(len, runs)) < 3000
            got[name] = [d.tolist() for d in runs]
        assert all(runs == got["chunked"] for runs in got.values())

    def test_messages_recorded_out_of_order_across_chunks(self, tmp_path):
        """Would catch: intervals of less than nothing in the sample of a topic that is in one chunk of
        four, where a chunk's message is later than the one in the next."""
        t = every(100, 60)
        a = t + 1000
        a[::2], a[1::2] = a[1::2].copy(), a[::2].copy()
        messages = [m for x, late in zip(t.tolist(), a.tolist())
                    for m in [("/b", x, None), ("/a", late, None), *[("/b", x + i * 10**6, None) for i in range(1, 7)]]]
        bag = write_bag(tmp_path / "b.mcap", messages, chunk_size=60)
        d = np.concatenate(parse_bag(bag).sampled_timing()["/a"][0])
        assert len(d) > 900 and set(d.tolist()) == {10_000_000}

    def test_a_topic_that_starts_slow_is_judged_by_its_usual_rate(self, tmp_path):
        """Would catch: the first 1,024 intervals taken for the whole topic: a
        minute at 40 Hz, then 100 Hz, where 20 ms intervals went unseen."""
        slow, fast = every(40, 60), every(100, 60, start=60)
        fast = np.delete(fast, slice(50, None, 100))
        bag = write_bag(tmp_path / "b.mcap", [("/a", x, None) for x in [*slow, *fast]], chunk_size=4096)
        th = BagFrame(bag).health_report().topic_scores["/a"]
        assert th.issues[0].details["expected_hz"] == pytest.approx(100)
        assert th.issues[-1].details["missing"] == 60


@pytest.fixture(scope="module", params=["uncompressed", "no index"])
def sliceable(request, tmp_path_factory):
    topics = {
        "/ref": every(100, 60),
        "/quiet": silent(every(100, 60), 18, 32),   # silent over 20 s and 30 s
        "/late": every(100, 35, start=25),
        "/died": every(100, 25),
        "/faster": np.concatenate([every(100, 30), every(200, 30, start=30)]),
        "/once": every(1, 2),
    }
    messages = sorted((int(t), topic) for topic, times in topics.items() for t in times)
    return BagFrame(write_bag(tmp_path_factory.mktemp("slice") / "b.mcap",
                              [(topic, t, None) for t, topic in messages], **FILES[request.param]))


class TestTimeSlices:
    """``bf.time_slice(a, b).health_report()`` judges what lies in the slice."""

    def test_an_edge_is_not_a_late_start_or_an_early_end(self, sliceable):
        """Would catch: a slice whose edge falls in a topic's silence told that the
        topic started late, with 'Start all nodes before recording begins'."""
        for a, b in [(0, 20), (30, 60), (5, 15)]:
            r = sliceable.time_slice(a, b).health_report()
            quiet = [i.message for i in r.topic_scores["/quiet"].issues]
            assert quiet == {0: ["Gap of 2010.0ms detected (~201 missing messages)"], 30: ["Gap of 2000.0ms detected (~200 missing messages)"],
                             5: []}[a]  # it is silent there, and goes on beyond the edge
            assert r.topic_scores["/ref"].issues == [] and not any("started" in x or "stopped" in x for x in r.recommendations)

    def test_a_slice_within_a_silence_is_all_silence(self, sliceable):
        """Would catch: "No messages in this time slice", a note, in the middle of a 100 Hz topic's outage."""
        r = sliceable.time_slice(20, 30).health_report()
        (issue,) = r.topic_scores["/quiet"].issues
        assert issue.severity is Severity.ERROR and issue.details["estimated_missing"] == 1000, issue
        assert issue.message == "No messages in this time slice, though the topic sends one every 10.0ms elsewhere in the recording"
        assert r.topic_scores["/quiet"].score == 0

    def test_a_topic_that_began_or_ended_inside_is_told(self, sliceable):
        r = sliceable.time_slice(20, 40).health_report()
        messages = {t: [i.message for i in r.topic_scores[t].issues] for t in ("/late", "/died")}
        if sliceable.metadata.topics[0].first_time_ns is None:  # no index to tell when a topic began
            assert messages == {"/late": [], "/died": []}
        else:
            assert messages == {"/late": ["Topic starts 5.0s after time slice start"],
                                "/died": ["Topic ends 15.0s before time slice end"]}

    @pytest.mark.parametrize("kind", FILES)
    def test_times_count_from_the_bags_start(self, tmp_path, kind):
        """As in ``time_slice``, the plots and the exports. Would catch: a silence at 60 s told as one at
        10 s, and advice to export up to 50 s where that is 100 s of the file."""
        events = T0 + (np.random.default_rng(0).uniform(0, 100, 400) * SEC).astype(np.int64)
        topics = {"/a": every(50, 100), "/b": every(100, 100), "/rosout": events}
        messages = sorted((int(x), topic) for topic, t in topics.items() for x in silent(t, 60, 65))
        messages += [(T0 + 10**9 * SEC + k, "/a") for k in range(3)]  # the clock was wrong
        bf = BagFrame(write_bag(tmp_path / "b.mcap", [(topic, t, None) for t, topic in messages], **FILES[kind]))
        for r in (bf.health_report(), bf.time_slice(50, None).health_report()):
            (shared,) = [i for i in r.issues if i.message.startswith("No topic has a message")]
            assert "from 59.99s on" in shared.message
            (events,) = r.topic_scores["/rosout"].issues
            assert "Longest silence: 5.6s, from 59.4s." in events.message
            (advice,) = [x for x in r.recommendations if "--end" in x]
            assert "--end 99.99" in advice, advice

    def test_the_slice_has_its_own_usual_interval(self, sliceable):
        """Would catch: a slice judged by the rate of the whole bag: the first half
        of a topic that later doubles its rate read as 30 s of rate drop."""
        slower, faster = (sliceable.time_slice(a, b).health_report().topic_scores["/faster"] for a, b in [(0, 29), (31, 60)])
        assert slower.score == faster.score == 100 and not faster.issues
        assert ["on average over all of it" in i.message for i in slower.issues] == [True]

    def test_events_that_came_less_often_in_a_slice_by_chance_have_no_note(self, tmp_path):
        """Would catch: "~0.35Hz in this part of the recording, and ~0.5Hz on average" of button presses."""
        for seed in range(6):
            events = np.sort(np.random.default_rng(seed).uniform(0, 300, 150))
            rows = [("/a", T0 + int(x * SEC), None) for x in events] + [("/b", int(x), None) for x in every(5, 300)]
            bf = BagFrame(write_bag(tmp_path / f"{seed}.mcap", rows))
            for a in range(0, 240, 25):
                for length in (30, 60):
                    th = bf.time_slice(a, a + length).health_report().topic_scores["/a"]
                    assert not any("in this part" in i.message for i in th.issues), (seed, a, length)

    def test_a_topic_with_messages_elsewhere_did_record_some(self, sliceable):
        r = sliceable.time_slice(10, 15).health_report()
        assert [i.message for i in r.topic_scores["/once"].issues] == ["No messages in this time slice"]
        assert r.topic_scores["/once"].empty and r.topic_scores["/once"].score == 100

    @pytest.mark.parametrize("a, b, topic, severity, says", [
        (30, 50, "/died", Severity.ERROR, "the topic stopped before it"),
        (5, 20, "/late", Severity.WARNING, "the topic starts after it"),
    ])
    def test_a_topic_that_stopped_before_or_starts_after_it(self, sliceable, a, b, topic, severity, says):
        """Would catch: score 100 and a note for a lidar that died a few seconds before the window
        one looks at, though the whole recording calls it an error."""
        r = sliceable.time_slice(a, b).health_report()
        (issue,) = r.topic_scores[topic].issues
        assert (issue.severity, issue.message) == (severity, f"No messages in this time slice: {says}")
        assert r.topic_scores[topic].score == (0 if severity is Severity.ERROR else 85) and r.score < 100

    def test_a_silence_after_the_slices_first_message_is_an_outage(self, sliceable):
        """Would catch: a topic that runs into the slice taken for one still starting."""
        r = sliceable.time_slice(17.985, 40).health_report()
        assert [i.severity for i in r.topic_scores["/quiet"].issues] == [Severity.ERROR]

    def test_reads_only_the_slice(self, sliceable):
        lo, hi = T0 + 20 * SEC, T0 + 31 * SEC
        parser = sliceable._parser
        got = list(parser.iter_timing(lo, hi))
        assert got == [m for m in parser.iter_timing() if lo <= m[1] < hi] and got
        if sampled := parser.sampled_timing(lo, hi, None, sliceable.time_slice(20, 31).metadata.topics):
            assert sampled.keys() >= {"/ref", "/faster"}
            assert {float(np.median(np.concatenate(runs))) for runs, _ in sampled.values()} == {10_000_000.0}


@pytest.fixture(scope="module")
def suite(tmp_path_factory):
    bags = generate_test_suite(tmp_path_factory.mktemp("suite"))
    return {name: BagFrame(path).health_report() for name, path in bags.items()}


class TestPlantedFaults:
    """Each fault resurrector.demo.sample_bag plants is found, and only there."""

    @staticmethod
    def topics_with_faults(r) -> set[str]:
        return {i.topic for i in r.issues if i.severity is not Severity.INFO}

    def test_dropped_lidar(self, suite):
        th = suite["dropped"].topic_scores["/lidar/scan"]
        assert self.topics_with_faults(suite["dropped"]) == {"/lidar/scan"}
        # 21 of 100 dropped at random between 3 and 6 s: 15 in gaps and drops, the rest in a slow stretch.
        assert {i.check_name for i in th.issues} == {"message_rate_stability", "time_gaps"}
        assert th.score == 79

    def test_imu_gap(self, suite):
        (gap,) = suite["gap"].topic_scores["/imu/data"].issues
        assert self.topics_with_faults(suite["gap"]) == {"/imu/data"}
        assert gap.details["estimated_missing"] == 300 and gap.severity is Severity.ERROR

    def test_out_of_order(self, suite):
        """Would catch: the bag made to show the ordering check scoring 100."""
        r = suite["ooo"]
        assert self.topics_with_faults(r) == {t for t in r.topic_scores if t != "/tf"}
        assert {i.check_name for i in r.issues if i.topic != "/tf"} == {"timestamp_ordering"}
        assert r.score < 100

    def test_partial_lidar(self, suite):
        th = suite["partial"].topic_scores["/lidar/scan"]
        assert self.topics_with_faults(suite["partial"]) == {"/lidar/scan"}
        assert [i.message.split()[1] for i in th.issues] == ["starts", "ends"]

    def test_healthy_ones(self, suite):
        assert suite["healthy"].score == suite["short"].score == 100


# ---------------------------------------------------------------- what people see


class TestOneLinePerTopicAndCheck:
    """Would catch: 2,657 lines from ``resurrector health`` and 1,060 from ``qc``
    on a robot bag with 75 topics, one per gap."""

    @staticmethod
    def lines(topics, sec=None, sizes=None) -> list[tuple]:
        r = report(topics, sec=sec, sizes=sizes)
        return [(i.severity.value, i.topic, i.check_name, i.message) for i in r.issues_by_check()]

    def test_gaps(self):
        t = every(100, 60)
        t = silent(silent(np.delete(t, [100, 200]), 20, 22), 10, 10.1)
        assert self.lines({"/a": t}) == [("error", "/a", "time_gaps", (
            "2 gaps, the longest 2.0s at 19.99s, and 2 short drops: about 212 of 6000 messages missing (3.5%)"))]
        assert self.lines({"/a": silent(every(100, 60), 20, 20.5)}) == [("warning", "/a", "time_gaps", (
            "1 gap of 510ms at 19.99s: about 50 of 6000 messages missing (0.8%)"))]
        assert self.lines({"/a": np.delete(every(100, 60), 100)}) == [("info", "/a", "time_gaps", (
            "1 short drop: about 1 of 6000 messages missing (0.017%)"))]

    def test_the_worst_first_and_the_bags_own_at_its_place(self):
        """Would catch: a silence of the whole recording left out, or errors under the warnings."""
        a, b = silent(every(100, 60), 20, 30), silent(every(10, 60), 20, 30)
        shown = self.lines({"/late": every(100, 48, start=12), "/a": a, "/b": b})
        assert [(sev, topic) for sev, topic, *_ in shown] == [
            ("error", "/a"), ("error", "/b"), ("warning", "/late")]
        shown = self.lines({"/small": silent(silent(every(100, 60), 20, 30), 40, 40.1), "/b": b})
        assert [(sev, topic, check) for sev, topic, check, _ in shown] == [
            ("error", None, "timestamp_ordering"), ("warning", "/small", "time_gaps")]

    def test_counts_past_the_100_listed(self):
        ((*_, message),) = self.lines({"/a": holed(600, 30)})
        assert message.startswith("600 gaps, the longest 310ms at ") and "about 18000 of 60000" in message

    def test_messages_that_came_late(self):
        t = every(100, 30)
        t[1000:1060] = t[1060] - np.arange(60, 0, -1) * 1000
        ((*_, message),) = self.lines({"/a": t})
        assert message == "1 gap of 610ms at 9.99s: none missing, the messages came late"

    def test_rate_drops(self):
        t, i = every(100, 60), np.arange(6000)
        once = t[(i < 1000) | (i >= 1300) | (i % 2 == 0)]
        assert self.lines({"/a": once}) == [("warning", "/a", "message_rate_stability", (
            "The rate dropped to 50.0Hz (expected ~100.0Hz) for 3.0s at 10.00s"))]
        twice = t[~(((i >= 1000) & (i < 1300)) | ((i >= 3000) & (i < 3200))) | (i % 2 == 0)]
        assert self.lines({"/a": twice}) == [("warning", "/a", "message_rate_stability", (
            "The rate dropped 2 times, for 5.0s in all, the longest time to 50.0Hz (expected ~100.0Hz) "
            "for 3.0s at 10.00s"))]

    def test_order_ends_and_sizes(self):
        t = every(100, 40)
        back = np.insert(t, [1500, 2800], t[[1471, 2790]])  # two messages stored late: the clock wasn't set
        assert self.lines({"/a": back}) == [("error", "/a", "timestamp_ordering", (
            "Log time jumped backwards 2 times, by up to 280.0ms at 14.99s"))]
        assert self.lines({**REF, "/a": every(100, 15, start=5)}) == [("error", "/a", "topic_completeness", (
            "Topic starts 5.0s after bag start; Topic ends 9.9s before bag end"))]
        ((*_, size),) = self.lines({"/a": every(10, 30)}, sizes={"/a": [100] * 150 + [900] + [100] * 149})
        assert "usually 100)" in size and size.endswith(", first at 15.00s")

    def test_everything_stays_in_issues(self):
        r = report({"/a": holed(600, 30)})
        assert len(r.issues) == MAX_INLINE_ISSUES + 1 and len(r.issues_by_check()) == 1

    @pytest.fixture(scope="class")
    def bag(self, tmp_path_factory):
        """Two topics with 80 gaps of 60 ms each, one of them after a [name] Rich would read as markup."""
        t = holed(80, 5)
        return write_bag(tmp_path_factory.mktemp("gaps") / "b.mcap",
                         [(topic, x, None) for x in t.tolist() for topic in ("/a", "/b[red]")])

    @staticmethod
    def cli(*args, columns=200):
        from typer.testing import CliRunner
        from resurrector.cli.main import app

        return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": str(columns)})

    @pytest.mark.parametrize("command", ["health", "qc"])
    def test_terminal(self, bag, command):
        out = self.cli(command, bag).output
        told = [line for line in out.splitlines() if "80 gaps, the longest 60ms at" in line]
        assert len(told) == 2 and "/b[red]" in told[1] and "about 400 of" in told[1]
        assert "Gap of" not in out and "--json lists every issue" in out
        assert len(self.cli(command, bag, columns=80).output.splitlines()) < 50

    def test_json_lists_every_gap(self, bag):
        import json

        (health,) = json.loads(self.cli("health", bag, "--json", "-").output).values()
        assert sum(i["message"].startswith("Gap of") for i in health["issues"]) == 160
        (qc,) = json.loads(self.cli("qc", bag, "--json", "-").output)["bags"]
        assert len(qc["issues"]) == 160 and "lines" not in qc

    def test_the_gate(self, bag, tmp_path):
        """Would catch: qc --fail-on-error failing a bag for gaps of 60 ms."""
        assert self.cli("qc", bag, "--fail-on-error").exit_code == 0
        dead = write_bag(tmp_path / "dead.mcap", [("/a", x, None) for x in silent(every(100, 30), 10, 12)])
        assert self.cli("qc", dead, "--fail-on-error").exit_code == 1


class TestShowingAReport:
    """Would catch: a notebook cell that ends in ``bf.health_report()`` filled with
    764,471 characters of nested dataclasses."""

    @pytest.fixture(scope="class")
    def big(self):
        t, broken = every(100, 300), holed(300, 30)
        return report({"/ok": t} | {f"/robot/<b>{i:02d}/" + "x" * 3000: broken for i in range(75)})

    def test_repr(self, big):
        small = report({"/ok": every(100, 30), "/a": silent(every(100, 30), 10, 12)})
        assert repr(small) == "BagHealthReport(score=96, topics=2, errors=1, warnings=0, notes=0, worst: /a 93)"
        assert repr(small.topic_scores["/a"]) == "TopicHealth('/a', score=93, errors=1, warnings=0, notes=0)"
        assert repr(report({"/ok": every(100, 30)})).endswith("notes=0)")
        assert len(big.issues) > 7000 and len(repr(big)) < 600 and len(repr(big.topic_scores)) < 300_000
        assert max(len(repr(x)) for th in big.topic_scores.values() for x in (th, *th.results)) < 200

    def test_html(self, big):
        shown = big._repr_html_()
        assert len(shown) < 20_000 and shown.count("<tr>") == 21 and "and 55 more" in shown
        assert "Health: 70/100" in shown and "/robot/&lt;b&gt;00/" in shown and "<b>00" not in shown
        clean = report({"/ok": every(100, 30)})._repr_html_()
        assert "Health: 100/100" in clean and "Nothing wrong found" in clean and "<table" not in clean


class TestTimesThatCantBeRight:
    """Would catch: five stamps of 0 (use_sim_time before the first /clock) told as
    "about 169999999995 of 170000000995 messages missing" and a sensor fault, a
    warning, so ``qc --fail-on-error`` passed it; and a bag with one time for every
    message at 100/100."""

    HOLED = silent(every(100, 30), 10, 12)  # an outage of its own: 200 messages

    @staticmethod
    def of(topics):
        times = np.concatenate([t for t in topics.values() if len(t)])
        return HealthChecker().run_all_checks(topics, None, int(times.min()), int(times.max()))

    @pytest.mark.parametrize("before, after, told, option", [
        (np.zeros(5, np.int64), [], "5 messages have log time 0: the recorder had no clock yet",
         "--start 1700000000.000, or read a time_slice"),
        (np.zeros(1, np.int64), [], "1 message has log time 0: the recorder had no clock yet",
         "--start 1700000000.000, or read a time_slice"),
        # More of them than fit in the first block that is judged.
        (np.zeros(2000, np.int64), [], "2000 messages have log time 0: the recorder had no clock yet",
         "--start 1700000000.000, or read a time_slice"),
        # A Raspberry Pi has no clock battery: 1970 until the network gives it the time.
        (5 * SEC + np.arange(700) * SEC // 100, [], "700 messages are dated 1970-01-01, "
         "19,675 days before the rest of the bag", "--start 1699999995.000, or read a time_slice"),
        ([], T0 + 4000 * 86_400 * SEC + np.arange(3) * SEC // 100, "3 messages are dated 2034-10-27, "
         "3,999 days after the rest of the bag", "--end 29.991, or read a time_slice"),
    ], ids=["zeros", "one zero", "many zeros", "1970", "future"])
    def test_are_an_error_and_no_gap(self, before, after, told, option):
        r = self.of({"/a": np.concatenate([np.array(x, np.int64) for x in (before, self.HOLED, after)])})
        wrong, *rest = sorted(r.issues, key=lambda i: i.check_name != "timestamp_ordering")
        assert (wrong.message, wrong.severity) == (told, Severity.ERROR)
        assert option in r.recommendations[0]
        # Everything else is as if they weren't there.
        (gap,) = rest
        assert gap.start_time_ns == T0 + 999 * SEC // 100 and gap.end_time_ns == T0 + 12 * SEC
        assert gap.details["estimated_missing"] == 200
        assert r.topic_scores["/a"].score <= report({"/a": self.HOLED}).topic_scores["/a"].score

    def test_the_other_topics_are_judged_by_the_real_time(self):
        """Would catch: a topic that ends early going unseen because the bag "lasts" 53
        years, and one that has only such messages, or a latched one, left out."""
        r = self.of({"/zero": np.concatenate([np.zeros(5, np.int64), every(100, 30)]), "/early": every(100, 15),
                     "/tf_static": np.zeros(1, np.int64), "/only": np.zeros(20, np.int64), "/ok": every(10, 30)})
        assert {(i.topic, i.message.split(":")[0]) for i in r.issues} == {
            ("/zero", "5 messages have log time 0"), ("/tf_static", "1 message has log time 0"),
            ("/only", "20 messages have log time 0"), ("/early", "Topic ends 15.0s before bag end")}
        assert r.topic_scores["/ok"].score == 100

    def test_a_simulation_that_starts_at_zero_is_fine(self):
        """A message at 0 and the next one after an interval, or a few log lines
        while it's paused; several at 0 and then 35 s in is a recorder that
        joined a running simulation."""
        t = np.arange(3000) * SEC // 100
        paused = np.concatenate([np.zeros(12, np.int64), t[500:1500:100]])
        r = self.of({"/a": t, "/b": t[::10], "/rosout": paused})
        assert r.errors == [] and not any("log time 0" in i.message for i in r.issues)
        late = self.of({"/a": np.concatenate([t, t[-1:] + 400 * 86_400 * SEC])})
        assert "with --end 29.991, or" in late.recommendations[0]  # its one message at 0 is fine
        r = self.of({"/a": np.concatenate([np.zeros(5, np.int64), 35 * SEC + t])})
        assert [i.message for i in r.issues] == ["5 messages have log time 0: the recorder had no clock yet"]
        assert "--start 35.000" in r.recommendations[0]

    def test_one_time_for_every_message(self):
        r = self.of({"/a": np.full(1000, T0), "/few": np.full(3, T0)})
        issue, few = r.issues
        assert issue.severity is Severity.ERROR and issue.topic == "/a" and r.score < 100
        assert few.topic is None and few.message.endswith("too few to check the rate, gaps and start: /few (3)")
        assert issue.message == "All 1000 messages have the same log time, so their rate and gaps can't be checked"
        assert "clock stood still" in r.recommendations[0]
        both = self.of({"/a": np.concatenate([np.zeros(5, np.int64), np.full(1000, T0)])})
        assert [i.message.split(":")[0] for i in both.issues] == [
            "5 messages have log time 0", "All 1000 messages have the same log time, so their rate and gaps can't be checked"]

    @pytest.mark.parametrize("kind", FILES)
    def test_in_a_bag(self, tmp_path, kind):
        """The rate of a big topic comes from the message index; the range the advice names has a clean bag in it."""
        t = [0] * 1500 + every(100, 14).tolist()
        path = write_bag(tmp_path / "b.mcap", [("/a", x, None) for x in t], **FILES[kind])
        r = BagFrame(path).health_report()
        assert [i.message for i in r.issues if i.check_name != "checksums"] == [
            "1500 messages have log time 0: the recorder had no clock yet"]
        start = float(re.search(r"--start ([\d.]+)", r.recommendations[0])[1])
        rest = BagFrame(path).time_slice(start, None)
        assert rest["/a"].message_count == 1400 and rest.health_report().score == 100

    def test_the_gate_and_the_terminal(self, tmp_path):
        t = [0] * 5 + every(100, 5).tolist()
        path = write_bag(tmp_path / "b.mcap", [("/a", x, None) for x in t])
        assert TestOneLinePerTopicAndCheck.cli("qc", path, "--fail-on-error").exit_code == 1
        out = TestOneLinePerTopicAndCheck.cli("health", path).output
        assert "5 messages have log time 0" in out and "missing" not in out


def test_a_burst_has_no_rate():
    """Would catch: ten /rosout lines within 50 us told as "1 gap of 0ms: about 3 of 13
    messages missing (23.1%)", an error."""
    t = T0 + np.array([0, 3, 6, 9, 12, 27, 30, 33, 36, 39]) * 1000
    r = report({**REF, "/rosout": t})
    assert r.errors == [] and [i.severity for i in r.topic_scores["/rosout"].issues] == [Severity.INFO]


def test_the_advice_fits_the_finding():
    """Would catch: "jumped backwards 999 times" with the advice "slightly out of order.
    Nothing to do"."""
    (advice,) = report({"/a": every(100, 10)[::-1]}).recommendations
    assert "step back all the time" in advice and "Nothing to do" not in advice


class TestIgnoredTopics:
    """Would catch: a clean recording failing the gate for a contact topic that
    publishes in two bursts, with no way to leave it out."""

    CONTACT = np.concatenate([every(10, 2, start=1), every(10, 2, start=20)])

    def test_no_score_no_issue_no_advice(self):
        topics = {**REF, "/contact": self.CONTACT}
        r = report(topics)
        assert {i.topic for i in r.errors} == {"/contact"} and "--ignore-topic" in r.recommendations[0]
        r = report(topics, HealthConfig(ignore_topics=["/contact", "/typo"]))
        assert (r.score, r.issues, r.recommendations) == (100, [], [])
        assert list(r.topic_scores) == ["/ref"] and r.ignored_topics == ["/contact"]

    def test_ignoring_everything_is_no_pass(self):
        r = report(REF, HealthConfig(ignore_topics=["/ref"]))
        assert r.score == 0 and r.errors[0].message == "The bag has no messages on the topics that aren't ignored"

    def test_one_string_is_refused(self):
        with pytest.raises(TypeError, match=r"list of topic names.*\['/contact'\]"):
            HealthConfig(ignore_topics="/contact")
        with pytest.raises(TypeError, match="list of topic names"):
            run_qc([], ignore_topics="/contact")

    def test_commands(self, tmp_path):
        cli = TestOneLinePerTopicAndCheck.cli
        both = [("/ref", x, None) for x in every(10, 30)] + [("/contact", x, None) for x in self.CONTACT]
        bag = write_bag(tmp_path / "a.mcap", sorted(both, key=lambda m: m[1]))
        write_bag(tmp_path / "b.mcap", [("/ref", x + 40 * SEC, None) for x in every(10, 30)])
        assert cli("qc", bag, "--fail-on-error").exit_code == 1
        ok = cli("qc", bag, "--fail-on-error", "--ignore-topic", "/contact", "--ignore-topic", "/typo")
        assert ok.exit_code == 0 and "Ignored: /contact" in ok.stdout
        assert "No bag has the topic /typo" in ok.stderr and "/contact" not in ok.stderr
        # Not told as a topic the other bag lacks, either.
        fleet = json.loads(cli("qc", tmp_path, "--ignore-topic", "/contact", "--json", "-").stdout)
        assert fleet["ignored_topics"] == ["/contact"]
        assert [i["code"] for i in fleet["fleet_issues"]] == ["coverage_gap"]
        (health,) = json.loads(cli("health", bag, "--ignore-topic", "/contact", "--json", "-").stdout).values()
        assert health["ignored_topics"] == ["/contact"] and health["issues"] == [] and health["score"] == 100
        (plain,) = json.loads(cli("health", bag, "--json", "-").stdout).values()
        assert "ignored_topics" not in plain


def test_errors_come_before_warnings(tmp_path):
    """Would catch: `health --json`, `qc --json` and `report.issues` in the
    order of the topics, with an error after 40 warnings."""
    from typer.testing import CliRunner

    from resurrector.cli.main import app
    from tests.fixtures.typed_bag import FLOAT, write_typed_bag

    ms = 1_000_000
    times = {"/a_short_gap": [t for t in range(0, 30_000 * ms, 10 * ms) if not 5_000 * ms < t < 5_100 * ms],
             "/b_silent": [t for t in range(0, 30_000 * ms, 10 * ms) if not 10_000 * ms < t < 22_000 * ms],
             "/c_short_gap": [t for t in range(0, 30_000 * ms, 10 * ms) if not 7_000 * ms < t < 7_100 * ms]}
    path = write_typed_bag(tmp_path / "b.mcap", {t: FLOAT for t in times},
                           [(at, topic, {"data": 1.0}) for topic, ats in times.items() for at in ats])
    report = BagFrame(path).health_report()
    said = [(i.severity.value, i.topic) for i in report.issues]
    assert said == sorted(said) and {s for s, _ in said} == {"error", "warning"}  # topics in order, too
    for args in (["health", path, "--json", "-"], ["qc", path, "--json", "-"]):
        out = json.loads(CliRunner().invoke(app, [str(a) for a in args]).stdout)
        (one,) = out["bags"] if "bags" in out else out.values()
        assert [(i["severity"], i["topic"]) for i in one["issues"]] == said
