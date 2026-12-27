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
    _MOST_SILENCES, HealthChecker, HealthConfig, Severity, _with_silences, sent_every, typical_interval,
)
from resurrector.ingest.pace import RUN_MESSAGES, RUNS, _steps, as_runs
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


def warned(th) -> list:
    return [i for i in th.issues if i.severity is not Severity.INFO]


def mixed(rates, seed: int, ms: float = 1, sec: float = 60) -> np.ndarray:
    """A node at each of these rates, and each starts when it likes."""
    rng = np.random.default_rng(seed)
    return np.sort(np.concatenate(
        [jitter(every(hz, sec, rng.random() / hz), min(ms, 100 / hz), 10 * seed + i) for i, hz in enumerate(rates)]))


def held_up(t: np.ndarray, start: float, end: float, queue_sec: float) -> np.ndarray:
    """The messages from ``start`` to ``end`` come after it, ``queue_sec`` apart: the disk stalled."""
    late = (t > T0 + start * SEC) & (t < T0 + end * SEC)
    return np.sort(np.where(late, T0 + int(end * SEC) + np.cumsum(late) * int(queue_sec * SEC), t))


def sends(hz: float, sizes: str, seed: int, sec: float = 60) -> tuple[np.ndarray, float]:
    """A topic that sends several messages at a time, and how many on average."""
    rng = np.random.default_rng(seed)
    at = jitter(every(hz, sec), 30 / hz, seed)
    n = {"1-3": rng.integers(1, 4, len(at)), "1 or 6": np.where(rng.random(len(at)) < 0.3, 6, 1)}.get(sizes)
    n = np.full(len(at), int(sizes)) if n is None else n
    return np.concatenate([a + np.arange(k) * 200_000 for a, k in zip(at, n)]), float(n.mean())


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

    def test_the_drop_you_set_is_the_one_that_counts(self):
        """Would catch: a warning for 11% fewer messages with a threshold of 40%, as only 8% was asked for."""
        t = np.sort(np.concatenate([nodes(40, 2, 3), nodes(10, 1, 3, stops=(30, 99))]))
        for threshold, warns in ((None, True), (0.05, True), (0.4, False)):
            config = HealthConfig() if threshold is None else HealthConfig(rate_drop_threshold=threshold)
            issues = report({"/a": t}, config, sec=60).topic_scores["/a"].issues
            assert any("dropped to" in i.message for i in issues) == warns, (threshold, issues)

    @pytest.mark.parametrize("rates", [(10, 5), (30, 10), (20, 20), (10, 10, 10), (50, 20, 10)])
    @pytest.mark.parametrize("ms", [0.3, 3])
    def test_that_start_at_any_time_lost_nothing(self, rates, ms):
        """Would catch: "every 3rd message is missing", an error, for 8 in 40 pairs of healthy nodes at 10 and 5 Hz
        that happen to be nearly in step. The times alone can look like that: then it is a warning that says so."""
        for seed in range(40):
            rng = np.random.default_rng(seed)
            each = [jitter(every(hz, 60, rng.random() / hz), min(ms, 100 / hz), 10 * seed + i) for i, hz in enumerate(rates)]
            th = one(np.sort(np.concatenate(each)))
            assert Severity.ERROR not in severities(th), (seed, th.issues)
            assert all("two nodes with different rates, or" in i.message and "can look like that, too" in i.message
                       for i in th.issues if i.severity is Severity.WARNING), (seed, th.issues)

    @pytest.mark.parametrize("dead_hz, others_hz", [(30, (30, 30)), (10, (50, 30)), (20, (100, 50))])
    def test_a_dead_one_is_told_with_what_is_left(self, dead_hz, others_hz):
        """Whose share is anything from 8% of the messages up."""
        for seed in SEEDS:
            rng = np.random.default_rng(seed)
            each = [jitter(every(hz, 60, rng.random() / hz), 10 / hz, seed + i) for i, hz in enumerate((dead_hz, *others_hz))]
            each[0] = each[0][each[0] < T0 + 30 * SEC]
            th = one(np.sort(np.concatenate(each)))
            (drop,) = [i for i in th.issues if i.severity is not Severity.INFO]
            assert "as when one of several nodes stops" in drop.message and th.score < 100, seed
            assert drop.details["actual_hz"] == pytest.approx(sum(others_hz), rel=0.02)
            assert drop.details["expected_hz"] == pytest.approx(dead_hz + sum(others_hz), rel=0.02)
            assert drop.end_time_sec - drop.start_time_sec == pytest.approx(30, abs=1)

    @pytest.mark.parametrize("dead_hz", [50, 100])
    @pytest.mark.parametrize("at", [26, 35])
    def test_the_fast_one_of_two_dies(self, dead_hz, at):
        """Beside one at 10 Hz. An ERROR, too, unless the topic was slower most of the time: it may
        have been idle. Would catch: judged as one sender, and "expected ~50Hz"."""
        for seed in SEEDS:
            each = [mixed((dead_hz,), seed, 1), mixed((10,), seed + 50, 1)]
            th = one(np.sort(np.concatenate([silent(each[0], at, 99), each[1]])))
            drop, *total = warned(th)
            assert [i.severity for i in total] == [Severity.ERROR] * (at > 30), seed
            assert th.results[1].details["missing"] == pytest.approx((60 - at) * dead_hz * (at > 30), rel=0.02), seed
            assert drop.details["expected_hz"] == pytest.approx(dead_hz + 10, rel=0.01), seed
            assert drop.details["actual_hz"] == pytest.approx(10, abs=0.8), seed

    @pytest.mark.parametrize("ms", [1, 6, 20])
    def test_one_of_eight_that_dies_halfway(self, ms):
        """Would catch: "rose to 120.0Hz (usually ~104.1Hz)" for the half in which all worked, or score 100."""
        for seed in SEEDS:
            each = [mixed((15,), 10 * seed + i, ms) for i in range(8)]
            (drop,) = warned(one(np.sort(np.concatenate([silent(each[0], 30, 99), *each[1:]]))))
            assert "dropped to" in drop.message and "as when one of several nodes stops" in drop.message, seed
            assert drop.details["actual_hz"] == pytest.approx(105, rel=0.01), seed
            assert drop.details["expected_hz"] == pytest.approx(120, rel=0.01), seed

    @pytest.mark.parametrize("ms", [0.3, 1])
    def test_a_slow_one_beside_a_fast_one(self, ms):
        """Would catch: a node at 20 Hz that dies beside one at 100 Hz, and score 100: five in six intervals
        are those of one steady sender."""
        for seed in SEEDS:
            t = np.sort(np.concatenate([mixed((100,), seed, ms), silent(mixed((20,), seed + 50, ms), 30, 99)]))
            (drop,) = warned(one(t))
            assert "dropped to 100" in drop.message, seed

    def test_two_in_step_that_are_not_always_both_there(self):
        """Two messages at a time, of which one node's are missing for 12 s. Would catch: taken for nodes that
        take turns, as there are many single ones in a row."""
        a, b = jitter(every(20, 60), 0.2, 1), jitter(every(20, 60, 0.002), 0.2, 2)
        th = one(np.sort(np.concatenate([a, silent(b, 20, 32)])))
        assert th.results[1].details["missing"] == pytest.approx(240, abs=3), th.issues

    @pytest.mark.parametrize("rates, start, sec", [((10, 5), 0.101, (60.1, 59.9)), ((30, 10), 1 / 60, (60, 60))])
    def test_in_step_with_different_rates_lost_nothing(self, rates, start, sec):
        """Would catch: every second send "lacks a message", 25% missing, an error, of two healthy nodes."""
        th = one(np.sort(np.concatenate([every(rates[0], sec[0]), every(rates[1], sec[1], start)])))
        assert Severity.ERROR not in severities(th) and th.score >= 99, th.issues

    def test_in_step_and_held_up_lost_nothing(self):
        """At 30 and 10 Hz, so that the times repeat after 4 messages. Would catch: "~52 missing messages"."""
        t = np.sort(np.concatenate([every(30, 60), every(10, 60, 1 / 60)]))
        for queue in (5e-5, 0.007):
            th = one(held_up(t, 20, 25, queue))
            assert Severity.ERROR not in severities(th) and th.results[1].details["missing"] == 0, th.issues

    def test_no_more_than_half_are_ever_missing_in_turn(self):
        """Would catch: "the same 521 of every 526 messages are missing" of three healthy nodes nearly in step."""
        for rates in ((20, 20, 20), (10, 10, 5), (30, 20, 10)):
            for seed in range(60):
                for i in warned(one(mixed(rates, seed, 0.2))):
                    missing, of = map(int, re.search(r"same (\d+) of every (\d+)", i.message).groups()) if "same" in i.message else (1, 3)
                    assert "It looks as if" in i.message and 2 * missing <= of, (rates, seed, i.message)

    @pytest.mark.parametrize("ms", [0.3, 1])
    def test_a_rate_that_changed_is_one_node(self, ms):
        """Would catch: a topic at 100 Hz and then 50 Hz taken for two nodes, and its lost messages not counted."""
        t = jitter(np.concatenate([every(100, 30), every(50, 30, 30)]), ms)
        th = one(np.delete(t, slice(200, 2900, 20)))
        assert not any("several nodes" in i.message for i in th.issues), th.issues
        # 135 one by one, and the 1,500 that the slower half has less.
        assert th.results[1].details["drops"] == pytest.approx(135, abs=2)
        assert th.results[1].details["missing"] == pytest.approx(1635, abs=30)

    @pytest.mark.parametrize("change, says", [(0.5, "dropped to"), (2, "rose to")])
    def test_a_rate_is_that_of_all_of_them(self, change, says):
        """Would catch: "expected ~50Hz" of two nodes at 50 Hz each, or the messages of one of them only."""
        each = [np.concatenate([every(50, 40, x), every(50 * change, 10, 40 + x), every(50, 40, 50 + x)]) for x in (0, 0.004)]
        (issue,) = [i for i in one(np.sort(np.concatenate(each)), 90).issues if i.severity is Severity.WARNING]
        rate, usual = map(float, re.search(r"to ([\d.]+)Hz \(\w+ ~([\d.]+)Hz\)", issue.message).groups())
        assert says in issue.message and (rate, usual) == pytest.approx((100 * change, 100), rel=0.02)

    def test_a_long_pattern_that_half_fits_is_no_loss(self):
        """A controller whose rate wanders. Would catch: "30 messages come every 110.2ms", where the pattern's length
        varies by a quarter, and "About 60 of 1980 messages missing" of one that lost none."""
        clean = 0
        for seed in range(40):
            rng = np.random.default_rng(seed)
            pattern = rng.uniform(4, 16, 30)
            ms = np.concatenate([pattern * rng.normal(1, 0.25) for _ in range(66)]) + rng.normal(0, 0.5, 1980)
            at = np.cumsum(ms.clip(0.1))
            th = one(T0 + (at * 1e6).astype(np.int64), at[-1] / 1000)
            assert found(th, "time_gaps") == [] and "come every" not in str(th.issues), (seed, th.issues)
            clean += th.score == 100
        assert clean >= 36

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
            assert f"as if every {which} message is missing; two nodes with different rates, or a sensor read by a " \
                   "slightly faster loop, can look like that, too" in issue.message
        assert any("count the nodes that publish on the topic" in a for a in report({"/a": t}).recommendations)

    @pytest.mark.parametrize("n, ms", [(5, 0.3), (10, 0.3), (5, 2), (10, 2)])
    def test_every_nth_is_told(self, n, ms):
        """Would catch: every 5th or 10th message of a sender with uneven intervals gone, and not a word; or 20 points
        off a 100 Hz sensor that a 111 Hz loop reads, which leaves the same times."""
        for seed in SEEDS:
            th = one(np.delete(jitter(every(100, 60), ms, seed), slice(n - 1, None, n)))
            (issue,) = th.issues
            assert (th.score, issue.severity) == (99, Severity.WARNING), (seed, th.issues)
            assert f"as if every {n}th message is missing; a sensor read by a slightly faster loop can" in issue.message, seed

    def test_two_in_step_lose_what_comes_in_a_silence(self):
        """At 30 and 10 Hz. Would catch: "~602 missing messages" for 400, and 1600 of 3599 in all, as if one sender
        at 60 Hz lost the same 2 of every 6."""
        for seed in SEEDS:
            t = np.sort(np.concatenate([jitter(every(30, 60), 0.3, seed), jitter(every(10, 60, 1 / 60), 0.3, seed + 9)]))
            assert one(t).score == 99 and "the same 2 of every 6 messages are missing; two nodes with different" in \
                one(t).issues[0].message
            th = one(silent(t, 20, 30))
            assert th.results[1].details["missing"] == pytest.approx(400, abs=3), (seed, th.issues)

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

    @pytest.mark.parametrize("hz", [200, 60])
    def test_a_rate_is_that_of_the_time_it_sent(self, hz):
        """Would catch: "rose to 2.6Hz (usually ~201.8Hz)" beside a silence that was counted as part of the stretch."""
        for seed in range(6):
            t = silent(jitter(every(hz, 60), 200 / hz, seed), 20, 30)  # a loop that polls every few milliseconds
            for text in re.findall(r"(rose|dropped) to ([\d.]+)Hz \((?:usually|expected) ~([\d.]+)Hz", str(one(t).issues)):
                assert (float(text[1]) > float(text[2])) == (text[0] == "rose"), (seed, one(t).issues)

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
            th = one(np.sort(late), (late.max() - T0) / SEC)
            assert Severity.ERROR not in severities(th) and th.score >= 98, (seed, th.issues)
            assert th.results[1].details["missing"] == 0, (seed, th.issues)

    @pytest.mark.parametrize("queue", [0.002, 0.3])
    @pytest.mark.parametrize("rates", [(20, 20), (30, 10), (20, 20, 20), (100, 50, 20)])
    def test_of_several_nodes_are_not_lost(self, rates, queue):
        """All were held up for 5 s. Would catch: "About 1199 of 3597 messages missing" (score 33), "rose to 68.6Hz
        (usually ~42Hz)", and a note only, without a word of the 5 s, as one stall decided how the topic was judged."""
        for seed in range(6):
            for ms in (1, 5):
                t = mixed(rates, seed, ms)
                th = one(held_up(t, 20, 25, queue / sum(rates)))
                (gap,) = warned(th)
                assert (th.score, gap.severity) == (99, Severity.WARNING), (seed, ms, th.issues)
                assert "Gap of 5" in gap.message and "the messages came late" in gap.message, (seed, ms)

    @pytest.mark.parametrize("hz, sizes, queue", [
        *[(hz, sizes, queue) for hz in (10, 50) for sizes in ("2", "5") for queue in (0.002, 0.3)],
        (10, "1-3", 0.002), (50, "1-3", 0.3), (10, "1 or 6", 0.002), (50, "1 or 6", 0.002)])
    def test_of_a_topic_that_sends_several_at_a_time_are_not_lost(self, hz, sizes, queue):
        """Would catch: "~245 missing messages", as all that a queue held came as one send."""
        for seed in range(5):
            t, each = sends(hz, sizes, seed)
            th = one(held_up(t, 20, 25, queue / hz / each))
            (gap,) = warned(th)
            assert gap.severity is Severity.WARNING and th.score == 99, (seed, th.issues)
            assert "Gap of 5" in gap.message and "the messages came late" in gap.message, seed

    @pytest.mark.parametrize("sizes, each", [("2", 2), ("5", 5)])
    def test_what_a_stall_lost_of_such_a_topic_is_counted(self, sizes, each):
        """Half of the 5 s came late, the other half never."""
        for seed in range(5):
            t = silent(sends(10, sizes, seed)[0], 20, 22.5)
            gap = found(one(held_up(t, 19.95, 25, 5e-5)), "time_gaps")[0]
            assert gap.severity is Severity.ERROR, seed
            assert gap.details["estimated_missing"] == pytest.approx(25 * each, abs=each), seed

    def test_a_queue_longer_than_a_block_is_as_many_sends(self):
        """10,000 messages in pairs, judged 128 at a time."""
        t = held_up(sends(500, "2", 1)[0], 19.999, 29.999, 2e-5)
        assert in_blocks(t) == in_one_go(t)
        assert one(t).results[1].details["missing"] == 0

    @pytest.mark.parametrize("ms", [0.2, 1])
    def test_a_stall_hides_no_loss(self, ms):
        """A quarter is lost all the time, and one stall. Would catch: score 99 and "as when several nodes publish"."""
        for seed in SEEDS:
            t = lossy(jitter(every(100, 60), ms, seed), 0.25, seed)
            th = one(held_up(t, 20, 25, 5e-5))
            assert found(th, "time_gaps")[-1].severity is Severity.ERROR and 70 <= th.score <= 80, (seed, th.issues)
            assert th.results[1].details["missing"] == pytest.approx(6000 - len(t), rel=0.08), seed


class TestSendsOfAnyNumber:
    """1 to 3 messages at a time, as detections are sent."""

    @pytest.mark.parametrize("hz", [10, 50])
    def test_that_come_steadily_are_fine_and_missed_when_they_stop(self, hz):
        """Would catch: "sent at ~10000.0Hz and lost 99.8% of its messages", a warning, and no other for 5 s of silence."""
        for seed in SEEDS:
            t, each = sends(hz, "1-3", seed)
            assert not warned(one(t)) and sent_every(np.diff(t)) is None, (seed, one(t).issues)
            (gap,) = warned(one(silent(t, 19.95, 24.95)))
            assert gap.severity is Severity.ERROR, seed
            assert gap.details["estimated_missing"] == pytest.approx(5 * hz * each, rel=0.1), seed

    def test_the_note_has_their_rate(self):
        """Would catch: "~18.0 a second" of a topic with 19.7, as the rate that fits the most seconds was taken."""
        for seed in range(20):
            t, each = sends(10, "1-3", seed)
            note = one(t).issues[0]
            assert note.severity is Severity.INFO and note.details["hz"] == pytest.approx(10 * each, rel=0.06), seed
            says = re.search(r"varies, ([\d.]+) on average and up to 3,", note.message)
            assert float(says[1]) == pytest.approx(each, rel=0.05), (seed, note.message)

    def test_a_length_that_hardly_any_interval_has_is_no_rate(self):
        """Nearly all are 0.2 ms or a random time: 0.1 ms fits, and not because messages were lost."""
        rng = np.random.default_rng(0)
        d = np.where(rng.random(3000) < 0.7, 2e5, rng.uniform(5e7, 1.5e8, 3000))
        d[::200] = 1e5
        assert _steps(d, typical_interval(d)) is None

    def test_one_that_lacks_two_messages_is_told_so(self):
        """Would catch: sends that lack one message near the end taken for two nodes that take turns."""
        t, _ = sends(10, "3", 1)
        th = one(np.delete(t, [len(t) - 30, len(t) - 15]))
        assert th.results[1].details["missing"] == 2, th.issues

    @pytest.mark.parametrize("hz", [10, 50])
    def test_one_or_six_that_were_held_up_have_no_rate_of_10000_hz(self, hz):
        """Would catch: "sent at ~9999.2Hz and lost 99.8%": twice the time between two messages of
        one send came more often than once."""
        for seed in range(24):
            t, each = sends(hz, "1 or 6", seed)
            th = one(held_up(t, 20, 25, 0.3 / (hz * each)))
            assert not any("multiples of" in i.message for i in th.issues), (seed, th.issues)

    def test_eight_and_then_a_silence_lack_nothing(self):
        """Would catch: "It looks as if the same 9 of every 17 messages are missing"."""
        t = np.sort(np.concatenate([every(1 / 0.17, 60, i * 0.01) for i in range(8)]))
        for seed in SEEDS:
            th = one(jitter(t, 0.3, seed))
            (note,) = th.issues
            assert th.score == 100 and note.severity is Severity.INFO, (seed, th.issues)
            assert "Messages come about 8 at a time, every 170" in note.message and "~47.1 a second" in note.message, note

    @pytest.mark.parametrize("hz", [100, 30])
    def test_a_rate_that_rose_after_a_silence_is_no_queue(self, hz):
        """Far more messages come after it than it held up."""
        d = np.diff(np.concatenate([every(10, 60), every(hz, 300 / hz, 65)]))
        assert sum(map(len, as_runs(d))) == len(d) == 899

    def test_a_queue_is_left_out_of_what_a_topic_is_judged_by(self):
        d = np.diff(held_up(every(10, 60), 20, 25, 1e-3))
        assert {round(x / 1e6) for r in as_runs(d) for x in r} == {100}


class TestOneSender:
    def test_that_is_often_late_loses_what_it_loses(self):
        """One message in 25 comes 0.7 of an interval late. Would catch: judged as several nodes, and
        5% that are lost one at a time not counted."""
        for seed in SEEDS:
            rng = np.random.default_rng(seed)
            t = every(100, 60) + (rng.random(6000) < 0.04) * 7_000_000
            left = lossy(t, 0.05, seed)
            assert one(left).results[1].details["missing"] == pytest.approx(6000 - len(left), rel=0.15), seed

    @pytest.mark.parametrize("hz", [10, 100])
    def test_that_is_late_and_loses_a_quarter(self, hz):
        """Would catch: no word of the loss, and score 100, as 4% of the intervals are short ones, as of several nodes."""
        for seed in SEEDS:
            rng = np.random.default_rng(seed)
            t = every(hz, 60) + (rng.random(60 * hz) < 0.05) * int(0.9 * SEC / hz)
            left = lossy(t, 0.25, seed + 50)
            th = one(left)
            assert th.results[1].details["missing"] == pytest.approx(len(t) - len(left), rel=0.03), seed
            assert found(th, "time_gaps")[-1].severity is Severity.ERROR, seed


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


@pytest.mark.parametrize("n, most", [(10, 0.1), (15, 0.1), (20, 0.02)])
def test_a_few_messages_at_random_have_no_rate(n, most):
    """/detections of what came by. Would catch: one in five of them "dropped to" a rate, or an error, for 10 to 30 messages."""
    judged = 0
    for seed in range(100):
        t = T0 + (np.sort(np.random.default_rng(seed).uniform(0, 60, n)) * SEC).astype(np.int64)
        judged += bool(severities(one(t)) - {Severity.INFO})
    assert judged <= most * 100


@pytest.mark.parametrize("indexed", [True, False])
def test_the_sample_of_a_topic_with_2000_messages_is_all_of_them(tmp_path, monkeypatch, indexed):
    """Would catch: the first 1,024 only, so that a camera that slowed down after them had the first rate as its usual one."""
    bag = write_bag(tmp_path / "b.mcap", [("/a", int(x), None) for x in every(100, 20)], chunk_size=4096)
    assert sum(map(len, sampled(bag, monkeypatch, indexed=indexed))) == 1999


def test_one_line_says_that_a_node_may_have_stopped():
    """The terminal's one line for a topic says what the full list does."""
    r = report({"/tf": nodes(30, 3, 1, stops=(30, 99))}, sec=60)
    (line,) = [i for i in r.issues_by_check() if "dropped" in i.message]
    assert "as when one of several nodes stops" in line.message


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
            m.setattr(parser.fast_mcap, "has_message_index", lambda summary: False)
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


class TestCounting:
    """Topics that are judged by how many messages come in a piece of time."""

    def test_a_long_recording_loses_no_message_of_the_count(self):
        """Its pieces get longer as it goes on: 4,096 of 8 messages each are 33,000."""
        t = mixed((20, 20, 20), 3, 5, sec=1500)
        assert len(t) == 90_000 and not warned(one(t, 1500))
        (drop,) = warned(one(np.sort(np.concatenate([silent(mixed((20,), 1, 5, 1500), 700, 800), mixed((20, 20), 2, 5, 1500)])), 1500))
        assert drop.details["actual_hz"] == pytest.approx(40, rel=0.02)
        assert drop.details["expected_hz"] == pytest.approx(60, rel=0.02)
        assert drop.end_time_sec - drop.start_time_sec == pytest.approx(100, rel=0.02)

    @pytest.mark.parametrize("hz", [60, 200])
    @pytest.mark.parametrize("share", [0.2, 0.3, 0.4])
    def test_loss_that_goes_on_all_the_time_is_no_change_of_rate(self, hz, share):
        """Would catch: "dropped to 32Hz" and "rose to 51Hz" in most of them, as chance alone moves the rate.
        In one of 20 it does so for long enough."""
        told = [i.message for seed in range(20) for i in one(
            lossy(jitter(every(hz, 60), 1000 * share / hz, seed), 0.3, seed)).issues if re.search("dropped to|rose to", i.message)]
        assert len(told) <= 2, told

    def test_a_silence_is_told_once(self):
        """Would catch: "dropped to 1.1Hz" beside the gap, for the same 10 s."""
        for seed in SEEDS:
            told = [i.message for i in warned(one(silent(mixed((30, 10), seed, 5), 20, 30))) if "It looks as if" not in i.message]
            assert len(told) == 1 and "Gap of 10" in told[0], (seed, told)

    def test_messages_that_came_late_cost_nothing(self):
        """A stall of 5 s is worth its one point, and none for "missing" messages that are there."""
        for seed in SEEDS:
            th = one(held_up(mixed((30, 10), seed, 5), 20, 25, 5e-5))
            assert th.score == 99 and th.results[1].details["missing"] == 0, (seed, th.issues)

    def test_how_long_a_drop_was_is_without_its_silences(self):
        """One of two nodes is gone for 20 s, and in the middle of them both are for 8. Would catch: only the
        8 s told, as so long a drop was taken for the noise of this topic."""
        for seed in SEEDS:
            a, b = mixed((20,), seed, 5), mixed((20,), seed + 90, 5)
            th = one(silent(np.sort(np.concatenate([silent(a, 20, 40), b])), 26, 34))
            (drop,) = [i for i in warned(th) if "dropped to" in i.message]
            assert drop.details["actual_hz"] == pytest.approx(20, rel=0.1), (seed, drop)
            sec = float(re.search(r"for ([\d.]+)ms", drop.message)[1]) / 1000
            assert sec == pytest.approx(12, abs=0.3), (seed, drop.message)
            assert th.results[1].details["missing"] == pytest.approx(320 + 240, abs=5), seed

    def test_block_after_block_counts_the_same(self):
        t = mixed((20, 20, 20), 3, 5, sec=1500)
        assert in_blocks(t) == in_one_go(t)
        assert not warned(in_blocks(t).topic_scores["/a"])
