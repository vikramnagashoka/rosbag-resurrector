"""What health tells of recordings whose faults are known, to the message.

Log times are never exact, a recorder stalls now and then, and a recording has more than one fault. Each
test here has topics with that in them, and compares what is told with what was done to them.
"""

from __future__ import annotations

import numpy as np
import pytest

from resurrector.ingest.health_check import Severity
from tests.test_health_count import batches, missing
from tests.test_health_detection import SEC, T0, every, report, silent
from tests.test_health_loss import jitter, lossy
from tests.test_health_patterns import mixed, nodes, one, severities, warned


def stalled(t: np.ndarray, stalls: list[tuple[float, float]], lost: bool = False) -> np.ndarray:
    """``t`` as a recorder writes it that stalls from, for so many seconds: what comes then is written
    right after it, or ``lost``."""
    x = (t - T0) / SEC
    for start, length in stalls:
        held = (x >= start) & (x < start + length)
        x = x[~held] if lost else np.where(held, start + length + np.cumsum(held) * 2e-5, x)
    return T0 + (np.maximum.accumulate(x) * SEC).astype(np.int64)


def some_stalls(seed: int, a_second: float, about: float, sec: float) -> list[tuple[float, float]]:
    rng = np.random.default_rng(seed)
    at = np.sort(rng.uniform(1, sec - 1, rng.poisson(a_second * sec)))
    return list(zip(at, np.minimum(8, rng.lognormal(np.log(about), 0.5, len(at)))))


class TestLostMessages:
    @pytest.mark.parametrize("off", [0, 0.002, 0.05])
    @pytest.mark.parametrize("hz, sec, share", [(100, 1200, 0.03), (100, 600, 0.1), (400, 300, 0.05)])
    def test_are_all_counted_however_many_they_are(self, hz, sec, share, off):
        """Would catch: 3% to 12% of a topic lost, and a score of 99, once more than 2,200 messages were gone and
        their times weren't exact: "~1 messages are missing every 213.5ms; a node that sends 20 in a row and
        then pauses can look like that, too"."""
        t = every(hz, sec)
        t = lossy(jitter(t, 1000 * off / hz, 1) if off else t, share)
        th = one(t, sec)
        lost = hz * sec - len(t)
        assert lost > 3000 and missing(th) == pytest.approx(lost, rel=0.01)
        assert th.score == pytest.approx(100 - 100 * share, abs=2), th.issues

    def test_of_a_fast_topic_with_uneven_times_are_counted(self):
        """Would catch: a tenth of a 400 Hz topic lost, and one point for it: "between its messages is time for more"."""
        for seed in range(3):
            t = jitter(every(400, 120), 0.375, seed)
            left = lossy(t, 0.1)
            assert missing(one(left, 120)) >= 0.6 * (len(t) - len(left)), seed

    def test_times_that_are_not_exact_change_no_verdict(self):
        """Would catch: tests of topics on an exact grid that pass where no recorded topic does."""
        exact = every(100, 300)
        made = {
            "whole": lambda t: t, "5% lost": lambda t: lossy(t, 0.05), "60% lost": lambda t: lossy(t, 0.6),
            "silent": lambda t: silent(t, 100, 103), "stops": lambda t: t[:20_000], "starts late": lambda t: t[6000:],
            "every 4th lost": lambda t: np.delete(t, slice(3, None, 4)),
            "20 of 100 lost": lambda t: t[np.arange(len(t)) % 100 < 80],
            "half as fast for 60 s": lambda t: np.concatenate([t[:10_000], t[10_000:16_000:2], t[16_000:]]),
            "stalls, all late": lambda t: stalled(t, some_stalls(1, 0.1, 0.4, 300)),
        }
        for what, make in made.items():
            verdicts = []
            for ms in (0, 0.02, 0.2):
                th = one(make(jitter(exact, ms, 1) if ms else exact), 300)
                verdicts.append((severities(th) - {Severity.INFO}, th.score))
            assert len({frozenset(s) for s, _ in verdicts}) == 1, (what, verdicts)
            assert max(s for _, s in verdicts) - min(s for _, s in verdicts) <= 1, (what, verdicts)

    @pytest.mark.parametrize("hz, k, apart, share", [(0.5, 50, 5e-4, 0.01), (0.5, 36, 2e-3, 0.05), (0.5, 64, 1e-3, 0.15),
                                                     (0.5, 50, 5e-3, 0.0), (1, 100, 1e-3, 0.05), (2, 50, 1e-3, 0.01)])
    def test_of_many_at_a_time_are_no_thousands(self, hz, k, apart, share):
        """Would catch: "about 284189 of 299050 messages missing (95.0%)" of a scan that comes in 50 parts every
        2 s, of which 139 of 15,000 parts were lost."""
        t = batches(hz, k, 1, apart, 120)
        th = one(lossy(t, share) if share else t, 120)
        assert th.score >= 99 - 110 * share and missing(th) <= 1.2 * share * len(t), th.issues
        # And one that stops is told.
        assert Severity.ERROR in severities(one(lossy(silent(t, 40, 70), 0.01), 120))

    @pytest.mark.parametrize("share", [0.002, 0.01, 0.05])
    def test_between_pauses_are_counted_too(self, share):
        """Would catch: "About 12018 of 24000 messages missing" where 115 were: the pauses of a node that sends
        100 in a row were called loss as soon as one of its messages was lost."""
        t = lossy(batches(1, 100, 1, 5e-3, 120), share)
        lost = 12_000 - len(t)
        th = one(t, 120)
        assert missing(th) == pytest.approx(lost, rel=0.1, abs=6) and th.score >= 93, th.issues
        assert "a node that sends 100 in a row and then pauses can look like that, too" in " ".join(
            i.message for i in th.issues).replace("sends 101", "sends 100").replace("sends 99", "sends 100")


class TestLateMessages:
    """All there, only late: the recorder's disk or the network stalled."""

    def test_are_not_lost(self):
        """Would catch: 811 of 10,800 /tf messages "missing", and 6,760 of 54,000, where every one is there."""
        told, topics = 0, 0
        for a_second, about, sec in ((0.05, 0.4, 120), (0.05, 2.0, 120), (0.2, 0.4, 120), (1, 0.05, 120), (1, 0.15, 120)):
            for seed in range(3):
                stalls = some_stalls(seed, a_second, about, sec)
                for t in (jitter(every(200, sec), 0.25, seed), jitter(every(30, sec), 1, seed), jitter(every(500, sec), 0.2, seed),
                          mixed((50, 30, 10), seed, sec=sec)):
                    th = one(stalled(t, stalls), sec)
                    topics += 1
                    told += missing(th) > max(3, 0.01 * len(t)) or Severity.ERROR in severities(th)
        assert told <= 0.05 * topics, (told, topics)

    @pytest.mark.parametrize("cycle, length", [(0.1, 0.02), (0.2, 0.04), (0.5, 0.1)])
    def test_after_pauses_as_regular_as_a_clock_are_not_lost(self, cycle, length):
        """Would catch: "It looks as if ~2 messages are missing every 100ms" of a topic that has them all."""
        for seed in range(4):
            t = stalled(jitter(every(100, 60), 0.2, seed), [(k * cycle + 0.0031, length) for k in range(1, int(59 / cycle))])
            assert not any("missing every" in i.message for i in one(t).issues), seed
            assert missing(one(t)) <= 6

    def test_after_pauses_of_a_fast_topic_are_no_slower_rate(self):
        """Would catch: 1,000 of 24,000 "missing", as the part of a second that a pause left had few messages in it."""
        for seed in range(3):
            t = stalled(jitter(every(400, 60), 0.625, seed), [(k * 0.5 + 0.0031, 0.1) for k in range(1, 118)])
            assert one(t).score >= 99 and missing(one(t)) <= 60, (seed, one(t).issues)

    def test_do_not_hide_those_that_are_lost(self):
        for seed in range(5):
            for t in (jitter(every(100, 60), 0.3, seed), mixed((50, 30, 10), seed)):
                late = [(10, 2.0), (20, 1.0)]
                gone = stalled(stalled(t, late), [(40, 3.0)], lost=True)
                th = one(gone)
                lost = len(t) - len(gone)
                assert missing(th) == pytest.approx(lost, rel=0.12) and Severity.ERROR in severities(th), (seed, th.issues)

    def test_of_a_topic_that_sends_a_varying_number(self):
        """Would catch: 3,353 of 36,009 "missing", as each of its sends that came late with the next was one."""
        for seed in range(3):
            rng = np.random.default_rng(seed)
            t = np.concatenate([a + np.arange(rng.integers(1, 6)) * 100_000 for a in jitter(every(20, 120), 2, seed)])
            th = one(stalled(np.sort(t), some_stalls(seed, 1, 0.15, 120)), 120)
            assert missing(th) <= 0.06 * len(t), (seed, missing(th), len(t))


class TestSlowNodes:
    def test_a_silence_of_all_nodes_shows_in_a_short_recording(self):
        """Would catch: 8 s without a message from several 1 Hz nodes, and a note only."""
        for n in (2, 3, 5, 8):
            for seed in range(4):
                th = one(silent(nodes(1, n, seed), 30, 38))
                assert any(i.details.get("gap_duration_ms", 0) > 6400 for i in warned(th)), (n, seed, th.issues)

    @pytest.mark.parametrize("hz, sec", [(1, 60), (1, 300), (2, 60), (5, 60), (10, 60)])
    def test_the_note_says_which_node_would_not_be_missed(self, hz, sec):
        """Would catch: "nor does a node with less than 8% of them that stops", under a recording in which one
        with a third of them had stopped halfway."""
        wrong = 0
        for n in (2, 3, 5):
            for seed in range(6):
                rng = np.random.default_rng(seed)
                each = [jitter(every(hz, sec, rng.random() / hz), 3, 10 * seed + i) for i in range(n)]
                th = one(np.sort(np.concatenate([each[0][:len(each[0]) // 2], *each[1:]])), sec)
                if not warned(th) and th.issues and "they are too few" not in th.issues[0].message:
                    said = th.issues[0].message.partition("a node with less than ")[2].partition("%")[0]
                    wrong += bool(said) and 100 / n > float(said)
        assert wrong <= 1


class TestSeveralAtATimeBesideAnotherNode:
    """/tf: one node sends all of its transforms, one after the other, and another node one now and then."""

    @pytest.mark.parametrize("apart", [5e-5, 5e-4, 2e-3])
    def test_nothing_is_lost(self, apart):
        """Would catch: "about 115998 of 122178 messages missing (94.9%)" of two nodes that sent all of theirs: each
        pause in which the other node sent a message was two shorter ones, that looked like lost messages."""
        for hz, k, other in ((10, 10, 3), (10, 20, 3), (20, 10, 7), (20, 5, 7), (50, 5, 15)):
            for seed in range(2):
                t = np.concatenate([batches(hz, k, seed, apart), jitter(every(other, 60, 0.012), 3, seed + 3)])
                th = one(np.sort(t))
                assert th.score >= 99 and Severity.ERROR not in severities(th), (hz, k, other, seed, th.issues)
                assert apart > 1e-3 or not warned(th), (hz, k, other, seed, th.issues)

    def test_a_silence_of_both_is_told_and_nothing_else(self):
        """Would catch: 5 to 16 s without a message, and a note that the rate is uneven, if one node takes a third
        of the time or more for its messages; "4445 of 10864 missing" of one that has them all."""
        for hz, k, share, other in ((0.5, 40, 0.3, 7), (1, 20, 0.5, 3), (1, 100, 0.5, 7), (2, 50, 0.3, 50), (2, 50, 0.5, 50)):
            for seed in range(3):
                t = np.sort(np.concatenate([batches(hz, k, seed, share / hz / k),
                                            jitter(every(other, 60, 0.012), min(3, 100 / other), seed + 3)]))
                assert Severity.ERROR not in severities(one(t)) and one(t).score >= 99, (hz, k, other, seed, one(t).issues)
                th = one(silent(t, 20, 20 + max(5, 8 / hz)))
                assert any(i.details.get("gap_duration_ms", 0) > 4500 for i in warned(th)), (hz, k, other, seed, th.issues)


class TestClockTicks:
    """In a simulation the log times are ticks of its clock."""

    def test_slower_than_the_ticks_is_not_a_quarter_lost(self):
        """Would catch: 75 Hz with a clock that ticks every 10 ms: "7500 of 30000 messages missing (25.0%)" with one
        seed, and both readings with others. 250 Hz: "14999 of 89999 missing"."""
        for hz in (75, 90, 250):
            for sec in (60, 300):
                for seed in range(4):
                    rng = np.random.default_rng(int(hz + 1000 + seed * 9))
                    at = (np.arange(hz * sec) + rng.random()) / hz + rng.normal(0, 0.01 / hz, hz * sec)
                    th = one(T0 + (np.ceil(np.sort(at) * 100) * SEC / 100).astype(np.int64), sec)
                    assert th.score >= 99 and Severity.ERROR not in severities(th), (hz, sec, seed, th.issues)

    def test_messages_at_the_same_time(self):
        """Would catch: a division by zero for a topic all of whose sends have one time."""
        t = np.repeat(every(2, 60), 40)
        assert Severity.ERROR not in severities(one(t))
        assert Severity.ERROR in severities(one(silent(t, 20, 40)))


class TestSizes:
    def sized(self, *parts: tuple[np.ndarray, np.ndarray]):
        t, size = (np.concatenate(x) for x in zip(*parts))
        order = np.argsort(t, kind="stable")
        th = report({"/a": t[order]}, sizes={"/a": size[order]}, sec=300).topic_scores["/a"]
        return [i.severity for i in th.issues if i.check_name.startswith("message_size")]

    def test_that_come_again_and_again_are_how_it_is(self):
        """Would catch: "300 messages with abnormal size" of /tf with one slow node, and of video's key frames."""
        fast, slow, video = every(100, 300), every(1, 300, 0.004), every(30, 300)
        assert self.sized((fast, np.full(len(fast), 2000)), (slow, np.full(len(slow), 110))) == [Severity.INFO]
        rng = np.random.default_rng(1)
        for apart in (30, 250, 600):
            size = rng.lognormal(np.log(9000), 0.15, len(video)).astype(int)
            size[::apart] = 90_000
            assert set(self.sized((video, size))) <= {Severity.INFO}, apart

    def test_that_do_not_are_told(self):
        """A cloud cut short, a tunnel, and a setting that changed."""
        lidar, k = every(10, 300), np.arange(3000)
        for off in (k == 1000, (k > 1000) & (k < 1150), k > 2100):
            (severity,) = self.sized((lidar, np.where(off, 40_000, 1_200_000)))
            assert severity in (Severity.WARNING, Severity.ERROR)
