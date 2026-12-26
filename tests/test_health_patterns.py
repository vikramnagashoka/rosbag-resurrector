"""Which pattern a topic's times have: several nodes on it, a rate that changed,
a silence that all topics share. Each was once taken for another one, and then
real faults passed or healthy topics failed.
"""

from __future__ import annotations

import re
import tracemalloc
import warnings

import numpy as np
import pytest

from resurrector.agent import tools
from resurrector.core.bag_frame import BagFrame
from resurrector.core.contract import infer_contract
from resurrector.ingest import parser
from resurrector.ingest.health_check import (
    _MOST_SILENCES, HealthChecker, Severity, _with_silences, sent_every, typical_interval,
)
from resurrector.ingest.pace import RUN_MESSAGES, RUNS
from resurrector.ingest.parser import parse_bag
from tests.test_health_detection import SEC, T0, every, found, report, silent, write_bag
from tests.test_health_loss import in_blocks, in_one_go, jitter, lossy

SEEDS = range(8)


def nodes(hz: float, n: int, seed: int, sec: float = 60, stops: tuple[float, float] | None = None) -> np.ndarray:
    """``n`` nodes on one topic, each at ``hz`` and starting when it likes; the first silent in ``stops``."""
    rng = np.random.default_rng(seed)
    each = [jitter(every(hz, sec, rng.random() / hz), 20 / hz, 10 * seed + i) for i in range(n)]
    if stops:
        each[0] = silent(each[0], *stops)
    return np.sort(np.concatenate(each))


def one(times: np.ndarray, sec: float = 60):
    """The health of a topic in a recording of ``sec`` seconds."""
    return report({"/a": times}, sec=sec).topic_scores["/a"]


def severities(th) -> set[Severity]:
    return {i.severity for i in th.issues}


class TestSeveralNodes:
    @pytest.mark.parametrize("n", [3, 4, 5, 6])
    def test_that_all_work_get_a_note(self, n):
        for seed in SEEDS:
            th = one(nodes(20, n, seed))
            assert th.score == 100 and severities(th) <= {Severity.INFO}, (seed, th.issues)

    @pytest.mark.parametrize("n", [2, 3, 4, 6])
    def test_a_silence_of_all_of_them_is_an_outage(self, n):
        """Would catch: 10 s without a message on a /tf of six nodes, score 100, as its gaps weren't checked."""
        for seed in SEEDS:
            th = one(silent(nodes(20, n, seed), 20, 30))
            assert Severity.ERROR in severities(th) and th.score < 90, (seed, th.issues)

    @pytest.mark.parametrize("n, stops", [(2, (20, 30)), (3, (20, 30)), (2, (30, 99)), (3, (20, 99)), (3, (30, 99)), (3, (40, 99))])
    def test_one_that_stops_changes_the_rate(self, n, stops):
        """Would catch: one node of three dead for half of the recording or more, and only a note."""
        for seed in SEEDS:
            th = one(nodes(20, n, seed, stops=stops))
            assert severities(th) - {Severity.INFO} and th.score < 100, (seed, th.issues)

    def test_the_note_says_what_may_not_show(self):
        for n in (3, 5):
            (note,) = one(nodes(20, n, 1)).issues
            assert note.severity is Severity.INFO and f"it is judged by how many come, ~{20 * n}.0 a second" in note.message
            assert "a node with less than 8% of them that stops" in note.message

    @pytest.mark.parametrize("hz", [30, 100, 200])
    @pytest.mark.parametrize("share", [0.25, 0.3, 0.35])
    def test_one_with_uneven_intervals_is_judged_by_how_many_come(self, hz, share):
        """Would catch: "Messages come 7 at a time" of one node whose intervals vary by 30%, and 10 s of
        silence or its death halfway with a score of 100, as nothing else was checked then."""
        for seed in SEEDS:
            t = jitter(every(hz, 60), 1000 * share / hz, seed)
            assert one(t).score == 100 and severities(one(t)) <= {Severity.INFO}, (seed, one(t).issues)
            assert Severity.ERROR in severities(one(silent(t, 20, 30)))
            assert any("ends" in i.message for i in one(silent(t, 30, 99)).issues)

    @pytest.mark.parametrize("ms", [0.3, 1])
    def test_a_rate_that_changed_is_one_node(self, ms):
        """Would catch: a topic at 100 Hz and then 50 Hz taken for two nodes, and its lost messages not counted."""
        t = jitter(np.concatenate([every(100, 30), every(50, 30, 30)]), ms)
        th = one(np.delete(t, slice(200, 2900, 20)))
        assert not any("several nodes" in i.message for i in th.issues), th.issues
        # 135 one by one, and the 1,500 that the slower half has less.
        assert th.results[1].details["drops"] == pytest.approx(135, abs=2)
        assert th.results[1].details["missing"] == pytest.approx(1635, abs=30)

    @pytest.mark.parametrize("change, says", [(0.5, "dropped to 50.0Hz (expected ~100.0Hz)"), (2, "rose to 200.0Hz (usually ~100.0Hz)")])
    def test_a_rate_is_that_of_all_of_them(self, change, says):
        """Would catch: "expected ~50Hz" of two nodes at 50 Hz each, or the messages of one of them only."""
        each = [np.concatenate([every(50, 40, x), every(50 * change, 10, 40 + x), every(50, 40, 50 + x)]) for x in (0, 0.004)]
        (issue,) = [i for i in one(np.sort(np.concatenate(each)), 90).issues if i.severity is Severity.WARNING]
        assert says in issue.message

    def test_a_long_pattern_that_half_fits_is_one_node(self):
        """A controller whose rate wanders. Would catch: "30 messages come every 110.2ms, as when several nodes
        publish on the topic" and no word of its rate, where the pattern's length varies by a quarter."""
        several = 0
        for seed in range(40):
            rng = np.random.default_rng(seed)
            pattern = rng.uniform(4, 16, 30)
            ms = np.concatenate([pattern * rng.normal(1, 0.25) for _ in range(66)]) + rng.normal(0, 0.5, 1980)
            several += "several nodes" in str(one(T0 + (np.cumsum(ms.clip(0.1)) * 1e6).astype(np.int64), 20).issues)
        assert several <= 10

    def test_every_place_that_asks_whether_messages_are_lost_knows_them(self, tmp_path):
        """Their times are multiples of a short interval now and then. Would catch: "sent at ~149Hz and lost 46%" from
        topic_stats, and "lost many of its messages" from `contract init`, for 18 in 400 topics of three healthy nodes."""
        for seed in (4, 16, 81, 183):
            rng = np.random.default_rng(seed)
            hz = rng.choice([5, 10, 20, 30], 3)
            t = np.sort(np.concatenate([(np.arange(20 * h) + rng.random() + rng.normal(0, 0.02, 20 * h)) / h for h in hz]))
            rows = [("/a", T0 + int(x * SEC), None) for x in t]
            bag = write_bag(tmp_path / f"{seed}.mcap", rows)
            assert "rate_note" not in tools.call("topic_stats", {"bag": str(bag), "topic": "/a"}), seed
            assert infer_contract([bag]).notes == [], seed


class TestInTurn:
    """The same messages of every few are missing: a queue one too short, or a mistake in a throttle."""

    @pytest.mark.parametrize("ms", [0.3, 2])
    @pytest.mark.parametrize("n, which", [(3, "3rd"), (4, "4th")])
    def test_every_third_or_fourth_may_be_two_nodes(self, n, which, ms):
        """The times are the same: a warning says that it is one of the two, for one point."""
        for seed in SEEDS:
            t = np.delete(jitter(every(100, 60), ms, seed), slice(n - 1, None, n))
            th = one(t)
            (issue,) = th.issues
            assert (th.score, issue.severity) == (99, Severity.WARNING), seed
            assert f"as if every {which} message is missing; two nodes with different rates can look like that" in issue.message
        assert any("count the nodes that publish on the topic" in a for a in report({"/a": t}).recommendations)

    @pytest.mark.parametrize("n, ms", [(5, 0.3), (10, 0.3), (5, 2), (10, 2)])
    def test_every_nth_is_counted(self, n, ms):
        """Would catch: every 5th or 10th message of a sender with uneven intervals gone, score 100."""
        for seed in SEEDS:
            th = one(np.delete(jitter(every(100, 60), ms, seed), slice(n - 1, None, n)))
            total = found(th, "time_gaps")[-1]
            assert total.severity is Severity.WARNING and f"every {n}th message is missing" in total.message, seed
            if ms < 1:
                assert 100 - th.score == pytest.approx(100 / n, abs=1), (seed, th.issues)
            else:  # an uneven sender hides some of them, and the report says so
                assert 20 / n < 100 - th.score <= 100 / n, (seed, th.issues)
                assert "more may be missing than were counted" in th.issues[0].message, seed

    def test_two_of_five(self):
        t = jitter(every(100, 60))
        th = one(t[~np.isin(np.arange(len(t)) % 5, (0, 1))])
        assert severities(th) & {Severity.WARNING, Severity.ERROR} and "2 of every 5" in " ".join(i.message for i in th.issues)


class TestSlowStretches:
    @pytest.mark.parametrize("hz, slow_hz, severity", [
        (100, 50, Severity.WARNING), (100, 1.25, Severity.WARNING), (100, 0.9, Severity.ERROR), (100, 0.5, Severity.ERROR),
        (10, 2.5, Severity.WARNING), (2, 0.5, Severity.WARNING), (2, 0.3, Severity.ERROR),
    ])
    def test_a_second_between_messages_is_an_error(self, hz, slow_hz, severity):
        """As a gap is, and from five of the topic's intervals on. Would catch: 100 Hz that falls to
        one message every two seconds, for 40 s, as a warning."""
        sec = 40 if slow_hz < 1.3 else 20
        t = np.concatenate([every(hz, 60), every(slow_hz, sec, 60), every(hz, 60, 60 + sec)])
        th = one(t, 120 + sec)
        (drop, *_) = found(th, "message_rate_stability")
        assert drop.severity is severity and drop.details["actual_hz"] == pytest.approx(slow_hz, rel=0.05), th.issues

    @pytest.mark.parametrize("hz, slow_sec, fast_sec", [(1, 300, 60), (10, 500, 60), (5, 200, 30), (2, 120, 60)])
    def test_an_idle_rate_most_of_the_time_is_a_warning(self, hz, slow_sec, fast_sec):
        """A status topic that comes ten times as often while the robot moves. Would catch: "bursts of about 2"
        for it, with nothing else checked; and ERROR or WARNING by how its intervals happen to vary."""
        for seed in SEEDS:
            t = np.concatenate([jitter(every(hz, slow_sec), 50 / hz, seed), jitter(every(10 * hz, fast_sec, slow_sec), 5 / hz, seed)])
            th = one(t, slow_sec + fast_sec)
            assert severities(th) == {Severity.WARNING}, (seed, th.issues)
            # 30 s of silence is an outage all the same, though it comes before the usual rate.
            th = one(silent(t, 20, 50), slow_sec + fast_sec)
            assert [i.severity for i in found(th, "time_gaps")][:1] == [Severity.ERROR], (seed, th.issues)

    def test_six_messages_a_second_apart_are_silences(self):
        """A sensor that comes back for one message at a time; from ten on it's a pace."""
        for n, says in ((6, ["Gap of 1000.0ms detected (~9 missing messages)"] * 6), (14, [
                "Message rate dropped to 1.0Hz (expected ~10.0Hz) for 14000ms",
                "About 126 of 540 messages missing (23.3%), in 1 slower stretch. Typical interval: 100.0ms"])):
            t = np.concatenate([every(10, 20), every(1, n, 20), every(10, 20, 20 + n)])
            assert [i.message for i in one(t, 40 + n).issues if i.severity is Severity.ERROR] == says

    def test_an_idle_pace_goes_on_in_the_next_block(self):
        """Would catch: the last few of 130 messages told as silences, because they came in a block of their own."""
        for n in range(100, 124):
            t = np.concatenate([every(10, 40), every(0.8, n / 0.8, 40), every(10, 40, 40 + n / 0.8)])
            assert in_blocks(t) == in_one_go(t), n
            assert found(in_one_go(t).topic_scores["/a"], "time_gaps") == [], n

    def test_three_rates_are_a_steady_topic(self):
        """None of them has half of the messages. Would catch: "don't come at a steady rate", with nothing checked."""
        t = np.concatenate([every(100, 10), every(50, 18, 10), every(25, 36, 28)])
        for r in (in_blocks(t), in_one_go(t)):
            assert "dropped to 33.3Hz" in " ".join(i.message for i in r.topic_scores["/a"].issues)

    def test_a_few_messages_before_a_node_gets_going_are_no_pace(self):
        """Would catch: ERROR for a camera that sent six pictures while it started, and began 30 s later."""
        t = np.concatenate([every(8, 0.75), every(30, 60, 31)])
        (gap,) = found(one(t, 91), "time_gaps")
        assert gap.severity is Severity.WARNING and "before the topic reached its usual rate" in gap.message

    def test_two_rises_are_two(self):
        """Would catch: one rise of 6.2 s, with the second at the usual rate between them in it."""
        t = np.concatenate([every(100, 30), every(150, 3, 30), every(100, 0.5, 33), every(150, 3, 33.5), every(100, 20, 36.5)])
        (rise,) = one(t, 56.5).issues
        assert "rose to 150.0Hz" in rise.message and "It rose 2 times" in rise.message

    def test_it_is_an_error_when_you_named_the_rate(self):
        """expected_frequencies says that it isn't meant to idle."""
        t = np.concatenate([every(0.5, 300), every(10, 60, 300)])
        assert severities(one(t, 360)) == {Severity.WARNING}
        named = HealthChecker().run_all_checks({"/a": t}, None, T0, T0 + 360 * SEC, expected_frequencies={"/a": 10})
        assert Severity.ERROR in severities(named.topic_scores["/a"])

    @pytest.mark.parametrize("slow_hz, slow_sec", [(30, 170), (40, 150), (50, 120), (60, 100)])
    @pytest.mark.parametrize("first", ["slow", "fast"])
    def test_a_long_one_is_told_wherever_it_is(self, slow_hz, slow_sec, first):
        """Would catch: "All checks passed" for 170 s at 30 Hz and then 60 s at 100 Hz, as a topic with
        4,096 intervals of which most weren't the usual one was no longer judged."""
        slow, fast = (slow_hz, slow_sec), (100, 70)
        (hz, sec), (then_hz, then_sec) = (slow, fast) if first == "slow" else (fast, slow)
        t = jitter(np.concatenate([every(hz, sec), every(then_hz, then_sec, sec)]))
        assert in_blocks(t) == in_one_go(t)
        (drop,) = one(t, 70 + slow_sec).issues
        assert drop.message.startswith(f"Message rate dropped to {slow_hz}.0Hz (expected ~")
        assert drop.details["expected_hz"] == pytest.approx(100, rel=0.005)

    @pytest.mark.parametrize("share", [0.5, 0.65, 0.8])
    @pytest.mark.parametrize("first", [True, False])
    def test_loss_is_counted_wherever_it_is(self, share, first):
        """Would catch: 43% missing told as 23% when the 300 s of loss come first."""
        t = jitter(every(100, 300))
        k = 20_000
        t = np.concatenate([lossy(t[:k], share), t[k:]]) if first else np.concatenate([t[:30_000 - k], lossy(t[30_000 - k:], share)])
        th = in_blocks(t).topic_scores["/a"]
        d = th.results[1].details
        # Three long intervals in a row are a slower rate, not missing messages.
        assert 0.75 * share * 2 / 3 < d["missing"] / (d["missing"] + d["messages"]) <= share * 2 / 3 + 0.01


class TestSharedSilences:
    TOPICS = {"/imu": every(100, 60), "/lidar": every(10, 60), "/cam": every(30, 60)}

    def of(self, change, **more):
        return report({**{t: change(times) for t, times in self.TOPICS.items()}, **more})

    @staticmethod
    def told(r) -> list[str]:
        return [i.message.partition(":")[0] for i in r.issues if i.topic is None and i.check_name == "timestamp_ordering"]

    @pytest.mark.parametrize("early", [3600, 3 * 86_400], ids=["an hour", "three days"])
    def test_a_clock_that_was_set_costs_no_topic_a_message(self, early):
        """Would catch: "360028 of 366028 messages missing (98.4%)" on every topic and "Check the sensor's
        connection", for a robot that set its clock three seconds into the recording."""
        r = HealthChecker().run_all_checks(
            {t: np.where(times < T0 + 3 * SEC, times - early * SEC, times) for t, times in self.TOPICS.items()},
            None, T0 - early * SEC, T0 + 60 * SEC)
        assert {th.score for th in r.topic_scores.values()} == {100} and r.score == 80
        assert self.told(r) == [f"No topic has a message for {early}.0s, from 2.99s on"]
        assert "the computer's clock was set" in " ".join(r.recommendations) and "sensor's connection" not in " ".join(r.recommendations)

    def test_each_pause_is_told_and_all_cost_20_at_most(self):
        two = self.of(lambda t: silent(silent(t, 20, 30), 40, 45))
        assert len(self.told(two)) == 2 and two.score == 80 and {th.score for th in two.topic_scores.values()} == {100}

    def test_a_topic_that_is_silent_for_longer_answers_for_the_rest(self):
        """Would catch: a lidar that took ten more seconds to come back than the recorder did, without a word."""
        r = report({**{t: silent(x, 20, 30) for t, x in self.TOPICS.items()}, "/lidar": silent(self.TOPICS["/lidar"], 20, 40)})
        (gap,) = r.topic_scores["/lidar"].issues
        assert gap.severity is Severity.ERROR and gap.details["estimated_missing"] == pytest.approx(100, abs=2)
        assert r.topic_scores["/imu"].issues == [] and len(self.told(r)) == 1

    def test_a_topic_that_starts_late_does_so_in_the_time_that_was_recorded(self):
        """Would catch: a lidar 20 s late in a minute of recording, not told as that is 0.5% of the hour the clock jumped."""
        times = {**self.TOPICS, "/lidar": self.TOPICS["/lidar"][200:]}
        jumped = {t: np.where(x > T0 + 40 * SEC, x + 3600 * SEC, x) for t, x in times.items()}
        r = HealthChecker().run_all_checks(jumped, None, T0, T0 + 3660 * SEC)
        (late,) = r.topic_scores["/lidar"].issues
        assert late.message == "Topic starts 20.0s after bag start"

    def test_six_pauses_leave_a_topic_its_rate(self):
        """Would catch: "Messages come in 7 bursts of about 20" of a 10 Hz lidar whose recording was paused six times."""
        def paused(t):
            return np.concatenate([t[(t >= T0 + 12 * k * SEC) & (t < T0 + (12 * k + 2) * SEC)] for k in range(7)])
        r = report({t: paused(every(hz, 90)) for t, hz in (("/imu", 100), ("/lidar", 10))})
        assert len(self.told(r)) == 6 and r.score == 80 and {th.score for th in r.topic_scores.values()} == {100}
        assert [i for i in r.issues if i.topic] == []

    def test_detections_that_come_together_are_no_recorder_that_stops(self):
        """Two topics of one detector, and nothing else in the bag."""
        seen = [every(30, 0.5, x) for x in (3, 9, 14, 22, 31, 40, 48, 55)]
        r = report({"/boxes": np.concatenate(seen), "/markers": np.concatenate(seen) + 2_000_000}, sec=60)
        assert self.told(r) == [] and "or it only publishes now and then" in r.issues[0].message and r.score == 99

    def test_what_a_topic_lost_is_a_share_of_the_time_recorded(self):
        """Would catch: "lost 82.0% of its messages" where 70% are gone, as a pause of 40 s counts as lost."""
        r = report({"/imu": silent(every(100, 100), 30, 70), "/cam": silent(every(30, 100), 30, 70),
                    "/a": silent(lossy(every(100, 100), 0.7), 30, 70)})
        (either,) = r.topic_scores["/a"].issues
        assert float(re.search(r"lost ([\d.]+)%", either.message)[1]) == pytest.approx(70, abs=2)

    def test_how_long_a_pause_is_goes_by_the_messages_of_all_nodes(self):
        """A hundred intervals of the fastest topic: /tf of four nodes at 25 Hz has 100 messages a second."""
        tf = np.sort(np.concatenate([every(25, 60, x) for x in (0, 0.007, 0.018, 0.031)]))
        r = report({"/tf": silent(tf, 20, 22.5), "/lidar": silent(every(10, 60), 20, 22.5)})
        assert len(self.told(r)) == 1

    def test_a_topic_that_talks_shows_that_the_recorder_ran(self):
        r = self.of(lambda t: silent(t, 20, 30), **{"/rosout": T0 + np.array([1, 5, 24, 25, 41, 55]) * SEC})
        assert self.told(r) == [] and all(found(r.topic_scores[t], "time_gaps") for t in self.TOPICS)

    def test_the_agent_hears_of_it_when_it_asks_about_one_topic(self, tmp_path):
        """Would catch: score 100 and no issue for /imu, in a recording that has ten seconds of nothing."""
        rows = sorted([(t, int(x), None) for t, times in self.TOPICS.items() for x in silent(times, 20, 30)], key=lambda r: r[1])
        bag = str(write_bag(tmp_path / "b.mcap", rows))
        health = tools.call("health_check", {"bag": bag, "topics": ["/imu"]})
        window = tools.call("explain_window", {"bag": bag, "start": 18, "end": 22, "topics": ["/imu"]})
        for issues in (health["issues"], window["health_issues"]):
            (issue,) = issues
            assert issue["severity"] == "error" and issue["message"].startswith("No topic has a message for 10.0s")

    def test_messages_that_came_late_are_a_warning(self):
        """The disk stalled for 5 s and the queue was written after it: nothing is missing."""
        def held(t):
            late = (t > T0 + 20 * SEC) & (t < T0 + 25 * SEC)
            return np.sort(np.where(late, T0 + 25 * SEC + np.cumsum(late) * 50_000, t))
        r = self.of(held)
        (issue,) = r.issues
        assert (r.score, issue.severity) == (99, Severity.WARNING) and "the messages came late" in issue.message

    def test_sensors_that_all_die_are_no_pause(self):
        r = self.of(lambda t: silent(t, 30, 99), **{"/rosout": T0 + np.array([1, 60]) * SEC})
        assert self.told(r) == [] and all("ends" in r.topic_scores[t].issues[0].message for t in self.TOPICS)


class TestLateMessages:
    @pytest.mark.parametrize("hz, held_sec, speed", [(30, 2, 1.8), (100, 1, 1.8), (100, 5, 2), (100, 5, 2.5), (400, 5, 2), (400, 2, 4)])
    def test_a_queue_that_empties_slowly_lost_nothing(self, hz, held_sec, speed):
        """Would catch: ERROR and "~61 missing messages" where every message is there, only up to 5 s late."""
        for seed in SEEDS:
            t = jitter(every(hz, 60), 20 / hz, seed)
            from_, until = T0 + 20 * SEC, T0 + (20 + held_sec) * SEC
            behind = until + ((t - from_) / speed).astype(np.int64)  # the queue's messages, at ``speed`` times the rate
            late = np.where((t > from_) & (behind > t), behind, t)
            th = one(np.sort(late), 65)
            assert Severity.ERROR not in severities(th) and th.score >= 98, (seed, th.issues)
            assert th.results[1].details["missing"] == 0, (seed, th.issues)


class TestTheUsualRate:
    @pytest.mark.parametrize("other_hz, other_sec, usual_hz", [(70, 72, 100), (150, 48, 100), (70, 60, 100), (50, 80, 100)])
    def test_is_one_the_topic_had(self, other_hz, other_sec, usual_hz):
        """Would catch: "expected ~81.2Hz" of a topic that ran at 100 Hz and at 70 Hz, and no word of the change."""
        for seed in SEEDS:
            t = jitter(np.concatenate([every(usual_hz, 120 - other_sec), every(other_hz, other_sec, 120 - other_sec)]), 0.5, seed)
            hz = SEC / typical_interval(np.diff(t))
            assert min(abs(hz / usual_hz - 1), abs(hz / other_hz - 1)) < 0.03, (seed, hz)
            assert found(one(t, 120), "message_rate_stability"), seed

    def test_lies_between_two_lengths_when_no_interval_does(self):
        """Would catch: a typical interval of NaN, against which nothing is ever wrong, and a NumPy warning on stderr."""
        assert typical_interval(np.array([5e6, 28e6] * 60)) == 16.5e6

    def test_of_messages_at_the_same_time_needs_no_division_by_zero(self):
        """Two of every four in one tick. Would catch: a NumPy warning on stderr in the middle of a report."""
        t = T0 + np.cumsum(np.tile([10, 10, 30, 0], 100)) * 1_000_000
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            assert Severity.ERROR not in severities(one(t, 5))

    @pytest.mark.parametrize("share, percent", [(0.6, 60), (0.65, 65)])
    def test_shows_through_loss_and_uneven_intervals(self, share, percent):
        """Intervals that vary by 15% don't fit their multiples one by one, only on the whole.
        Would catch: "Messages don't come at a steady rate" and no rate or share lost."""
        for seed in SEEDS:
            (either,) = one(lossy(jitter(every(100, 60), 1.5, seed), share, seed)).issues
            hz, lost = re.search(r"sent at ~([\d.]+)Hz and lost ([\d.]+)%", either.message).groups()
            assert float(hz) == pytest.approx(100, rel=0.03) and float(lost) == pytest.approx(percent, abs=3), seed

    def test_uneven_intervals_hide_few_lost_messages(self):
        """A message that is early looks like one that makes up for a late one. Would catch: twice as many missed."""
        for seed in SEEDS:
            t = lossy(jitter(every(100, 60), 1, seed), 0.2, seed)
            told = one(t).results[1].details["missing"]
            assert 0.92 < told / (6000 - len(t)) <= 1.005, seed

    @pytest.mark.parametrize("n, share, most", [(12, 0.1, 0), (15, 0.15, 1), (20, 0.2, 14), (40, 0.2, 8), (100, 0.2, 0)])
    def test_of_few_messages_isnt_too_short(self, n, share, most):
        """Would catch: "About 5 of 20 messages missing (25.0%)" where none is, for a tenth of such topics.
        ``most``: of 200 healthy ones, how many are warned of all the same."""
        warned = sum(bool(severities(one(jitter(every(10, n / 10), 100 * share, seed), n / 10)) - {Severity.INFO}) for seed in range(200))
        assert warned <= most

    def test_of_a_topic_with_few_messages_beside_big_ones(self, tmp_path):
        """Would catch: "rose to 10.0Hz (usually ~5.0Hz)" of a lidar that ran at 10 Hz for most of the
        recording: with a camera frame in every chunk it was judged by its first minutes."""
        lidar = np.concatenate([every(5, 220), every(10, 180, 220)])
        rows = sorted([("/cam", int(t), None) for t in every(30, 400)] + [("/lidar", int(t), None) for t in lidar], key=lambda r: r[1])
        bf = BagFrame(write_bag(tmp_path / "b.mcap", rows, chunk_size=64))
        (issue,) = bf.health_report().topic_scores["/lidar"].issues
        assert re.match(r"Message rate dropped to 5\.0Hz \(expected ~10\.0Hz\) for 220", issue.message), issue.message


def test_a_burst_and_long_silences_take_little_memory():
    """Would catch: gigabytes for a topic that sends a few messages a microsecond apart, once an hour."""
    t = T0 + np.sort(np.concatenate([np.arange(40) * 3600 * SEC + k * 1000 for k in range(12)]))
    tracemalloc.start()
    try:
        sent_every(np.diff(t))
        th = one(t, 40 * 3600)
        assert (th.score, th.issues) == (100, [])  # twelve at a time, each hour: that's its rate
        assert tracemalloc.get_traced_memory()[1] < 10e6
    finally:
        tracemalloc.stop()


def test_the_longest_silences_of_a_slow_topic_are_kept():
    """Would catch: a list that grows with the recording, or a pause that is dropped from it for 100 earlier silences."""
    spans = np.zeros((0, 2), np.int64)
    t = silent(every(0.5, 10_000), 5000, 5030)
    for i in range(0, len(t), 128):
        spans = _with_silences(spans, t[max(0, i - 1):i + 128], SEC)
    assert len(spans) == _MOST_SILENCES and (np.diff(spans[:, 0]) > 0).all()
    assert max((spans[:, 1] - spans[:, 0]).tolist()) >= 30 * SEC


def sampled(path, monkeypatch, *, indexed: bool) -> list[np.ndarray]:
    """The runs of /a that its rate is judged by, read by the index or, without one, by reading the file."""
    with monkeypatch.context() as m:
        if not indexed:
            m.setattr(parser.fast_mcap, "can_read", lambda summary: False)
        return parse_bag(path).sampled_timing()["/a"][0]


@pytest.mark.parametrize("indexed", [True, False])
def test_a_sample_comes_from_the_whole_length_and_joins_nothing(tmp_path, monkeypatch, indexed):
    """16 pieces of 128 messages, spread evenly over the topic."""
    t = every(100, 300)
    bag = write_bag(tmp_path / "b.mcap", [("/a", int(x), None) for x in t], chunk_size=4096)
    runs = sampled(bag, monkeypatch, indexed=indexed)
    assert len(runs) == RUNS and all(0 <= RUN_MESSAGES - len(r) <= 2 for r in runs)
    assert {int(x) for r in runs for x in r} == {SEC // 100}


@pytest.mark.parametrize("seed", range(60))
def test_blocks_change_nothing(seed):
    """Would catch: a stretch told or not by where it falls in the blocks of 128 messages a bag is judged in."""
    rng = np.random.default_rng(seed)
    hz, sec = float(rng.choice([10, 30, 100])), 0.0
    parts = []
    while sec < 60:
        length = float(rng.uniform(1, 25))
        t = every(hz * rng.choice([1, 1, 1, 0.1, 0.5, 0.7, 1.4, 2]), length, sec)
        parts.append(lossy(t, rng.choice([0, 0, 0.3, 0.7]), seed) if len(t) > 2 else t)
        sec += length + rng.choice([0, 0, 0.3, 3])
    t = jitter(np.concatenate(parts), 1000 / hz * rng.choice([0.01, 0.1, 0.3]), seed)
    if seed % 4 == 0:
        t = np.sort(np.concatenate([t, nodes(20, 2, seed)]))
    assert in_blocks(t) == in_one_go(t)
