"""Messages that come late now and then, among a fault or without one, and nodes that send when they are done
with something: a late message isn't a lost one, and doesn't make one fault many."""

from __future__ import annotations

import numpy as np
import pytest

from resurrector.core.bag_frame import BagFrame
from resurrector.core.contract import infer_contract
from resurrector.ingest.health_check import HealthConfig, Severity, TopicHealthState, update_state
from resurrector.ingest.pace import pace_of
from tests.test_health_count import batches
from tests.test_health_detection import SEC, T0, every, found, report, silent, write_bag
from tests.test_health_loss import in_blocks, in_one_go, jitter
from tests.test_health_patterns import mixed, one, severities, warned

MS = 1_000_000


def late(times: np.ndarray, share: float, ms: float, seed: int) -> np.ndarray:
    """``times`` with this share of the messages late, by ``ms`` on average, and none overtaken. The last few are in time."""
    rng = np.random.default_rng(seed)
    by = np.where(rng.random(len(times)) < share, rng.exponential(ms, len(times)), 0)
    by[times > times[-1] - 500 * MS] = 0
    return np.maximum.accumulate(times + (by * MS).astype(np.int64))


def details(th, check: str) -> dict:
    return {k: v for r in th.results if r.check_name == check for k, v in r.details.items()}


def told_times(th) -> int:
    """How many times the report says that the rate changed."""
    n = 0
    for i in found(th, "message_rate_stability"):
        if "and back" in i.message:
            n = max(n, i.details["count"])
    kinds = details(th, "message_rate_stability")
    return max(n, kinds["significant_drops"], kinds["rises"])


class TestOneLastingChange:
    @pytest.mark.parametrize("hz, of, at", [(200, 3, 0.3), (200, 3, 0.7), (100, 2, 0.8), (50, 5, 0.3)])
    @pytest.mark.parametrize("share, ms", [(0.0005, 20), (0.005, 50), (0.02, 20)])
    def test_a_fall_is_told_once(self, hz, of, at, share, ms):
        """Would catch: "went from ~200Hz to ~67Hz and back 28 times", at 98, of a camera that fell once and stayed
        there: each late message ended the stretch."""
        for seed in range(2):
            t = late(jitter(every(hz, 600), 0.1, seed), share, ms, seed)
            fell = (t >= T0 + at * 600 * SEC) & (np.arange(len(t)) % of != 0)
            th = one(t[~fell], 600)
            assert 1 <= told_times(th) <= 10 and th.score < 90, (seed, told_times(th), th.score, th.issues[:3])

    @pytest.mark.parametrize("hz, of", [(200, 3), (100, 2)])
    def test_a_rise_is_told_once(self, hz, of):
        for seed in range(2):
            t = late(jitter(every(hz, 600), 0.1, seed), 0.005, 50, seed)
            slow = (t < T0 + 400 * SEC) & (np.arange(len(t)) % of != 0)
            assert 1 <= told_times(one(t[~slow], 600)) <= 10, seed

    @pytest.mark.parametrize("seed", range(4))
    def test_what_is_late_while_it_is_slower_isnt_missing(self, seed):
        """Would catch: "Gap of 26.7ms detected" 100 times over, as if the slower rate were a loss to make up for."""
        t = late(jitter(every(200, 600), 0.1), 0.001, 20, seed)
        slow = ((t - T0) / SEC % 3 < 2) & (np.arange(len(t)) % 3 != 0)
        assert one(t[~slow], 600).score >= 98

    def test_two_with_a_silence_between_are_two(self):
        """Would catch: "dropped to 27.7Hz for 18000ms", with the 8 s in which nothing came."""
        t = every(100, 60)
        at = (t - T0) / SEC
        slow = ((at > 20) & (at < 25) | (at > 33) & (at < 38)) & (np.arange(len(t)) % 2 == 1)
        drops = found(one(t[~slow & ~((at >= 25) & (at <= 33))]), "message_rate_stability")
        assert ["dropped to 50.0Hz" in i.message for i in drops] == [True, True]

    @pytest.mark.parametrize("hz, of, down, up", [(200, 3, 2, 1), (50, 5, 2, 2), (20, 4, 10, 5), (30, 3, 20, 10)])
    def test_swings_are_counted(self, hz, of, down, up):
        """And those that are there still are, each once. Would catch: 222 for 200."""
        t = late(jitter(every(hz, 600), 0.1), 0.001, 20, 1)
        slow = ((t - T0) / SEC % (down + up) < down) & (np.arange(len(t)) % of != 0)
        assert told_times(one(t[~slow], 600)) == pytest.approx(600 / (down + up), rel=0.02)


class TestSentWhenDone:
    """A detector, SLAM, a planner: what the next message waits for is a computation, not a clock."""

    @staticmethod
    def computing(ms: float, varies: float, sec: float, seed: int, scenes: float = 0.0) -> np.ndarray:
        """Each takes ``ms`` on average, some longer, and more of them in a harder scene."""
        rng = np.random.default_rng(seed)
        n = int(3000 * sec / ms) + 9
        scene = np.cumsum(rng.normal(0, scenes, n))
        took = ms * np.exp(np.clip(scene - scene.mean(), -0.5, 0.5) + rng.normal(0, varies, n))
        t = T0 + (np.cumsum(took) * MS).astype(np.int64)
        return t[t < T0 + sec * SEC]

    @pytest.mark.parametrize("varies", [0.2, 0.3, 0.4])
    @pytest.mark.parametrize("sec", [60, 300])
    def test_nothing_is_missing(self, varies, sec):
        """Would catch: up to 5.6% "missing" from a node at ±30% that sent every message, and a warning in 30 of 30."""
        for seed in range(6):
            th = one(self.computing(80, varies, sec, seed), sec)
            assert details(th, "time_gaps")["missing"] <= 1 and th.score >= 99, (seed, th.issues)

    def test_a_very_uneven_one_has_no_warning(self):
        """Would catch: "Between its messages is time for ~12% more: either they were lost, or ...", in 11 of 30."""
        assert sum(bool(warned(one(self.computing(80, 0.4, 60, seed)))) for seed in range(20)) <= 1

    @pytest.mark.parametrize("ms, sec", [(80, 6), (200, 10), (200, 15)])
    @pytest.mark.parametrize("varies", [0.2, 0.3])
    def test_nor_in_a_short_recording(self, ms, sec, varies):
        """Would catch: "About 1 of 74 messages missing" or a slower rate in 24 of 40, for which 50 to 75 messages were too few."""
        told = [seed for seed in range(40) if warned(one(self.computing(ms, varies, sec, seed), sec))]
        assert len(told) <= 3, told

    def test_nor_in_a_slice(self, tmp_path):
        """Would catch: the same warnings in 50 of 81 slices of a recording that has none."""
        rows = [("/det", int(t), None) for t in self.computing(80, 0.3, 120, 1)]
        bf = BagFrame(write_bag(tmp_path / "a.mcap", rows))
        assert bf.health_report().score >= 99
        told = [a for a in range(5, 110, 3) if warned(bf.time_slice(a, a + 6).health_report().topic_scores["/det"])]
        assert len(told) <= 2, told

    def test_nor_where_a_slice_begins_or_ends(self, tmp_path):
        """Would catch: "Gap of 246.5ms detected (~3 missing messages)" for a slice that begins within a long one."""
        for seed in range(5):
            t = self.computing(80, 0.35, 300, seed)
            bf = BagFrame(write_bag(tmp_path / f"{seed}.mcap", sorted(
                [("/det", int(x), None) for x in t] + [("/imu", int(x), None) for x in every(100, 300)], key=lambda r: r[1])))
            i = 1000 + int(np.diff(t)[1000:2000].argmax())
            begin, end = (t[i:i + 2] - T0) / SEC
            for part in (bf.time_slice(begin + 0.002, begin + 20), bf.time_slice(end - 20, end - 0.002)):
                assert warned(part.health_report().topic_scores["/det"]) == [], seed

    def test_harder_scenes_are_slower_and_not_missing(self):
        """Would catch: ERROR and up to 29% "missing" when a detector needs longer for a while."""
        slower = 0
        for seed in range(6):
            th = one(self.computing(80, 0.15, 600, seed, scenes=0.02), 600)
            assert Severity.ERROR not in severities(th) and th.score >= 74, (seed, th.issues)
            assert details(th, "time_gaps")["missing"] <= 5, (seed, th.issues)  # of 7,500
            slower += any("dropped" in i.message or "rose" in i.message or "and back" in i.message for i in warned(th))
        assert slower >= 5  # it is told

    @pytest.mark.parametrize("hz, ms, lost", [(30, 4, 0.1), (100, 1, 0.3), (10, 5, 0.5), (30, 6, 0)])
    def test_a_timer_isnt_one(self, hz, ms, lost):
        """Its long intervals are made up for, however uneven they are and whatever is lost."""
        taken = 0
        for seed in range(20):
            t = jitter(every(hz, 60), ms, seed)
            taken += pace_of(np.diff(t[np.random.default_rng(seed).random(len(t)) >= lost])).when_done
        assert taken <= 1


class TestTwoInARow:
    def timer(self, at: int, *moved: float) -> np.ndarray:
        """A 50 Hz topic whose messages from ``at`` on come this many ms late."""
        t = every(50, 600)
        t[at:at + len(moved)] += (np.array(moved) * MS).astype(np.int64)
        return t

    def test_that_are_late_arent_missing(self):
        """Would catch: "Gap of 65ms detected (~2 missing messages)" when one came 45 ms late and
        the next four 71 ms, 51 ms, 31 ms and 11 ms, right after each other."""
        t = self.timer(1000, 45, 71, 51, 31, 11)
        th = one(t, 600)
        assert (th.score, th.issues) == (100, [])

    @pytest.mark.parametrize("at", range(65_530, 65_540))
    def test_wherever_a_block_ends(self, at):
        """The report waits for the messages after them."""
        t = np.concatenate([every(50, 1400), every(50, 5, 1400)])
        t[at:at + 5] += np.array([45, 71, 51, 31, 11]) * MS
        assert in_blocks(t) == in_one_go(t) and not in_one_go(t).issues

    def test_that_are_lost_are_missing(self):
        t = np.delete(every(50, 600), [1000, 1001, 1003])
        assert details(one(t, 600), "time_gaps")["missing"] == 3

    @pytest.mark.parametrize("rates", [(1000, 100, 30), (500, 50, 30), (400, 100, 50), (100, 50), (50, 50)])
    def test_late_ones_of_one_of_several_nodes_arent_missing(self, rates):
        """The others go on while it is held up. Would catch: 6 to 73 of 135,600 messages of a healthy /tf told missing."""
        for seed in range(6):
            t = np.sort(np.concatenate([late(mixed([hz], 10 * seed + i, 0.3, 120), 0.002, 20, 10 * seed + i)
                                        for i, hz in enumerate(rates)]))
            th = one(t, 120)
            assert details(th, "time_gaps")["missing"] == 0 and th.score >= 99, (seed, th.issues)


class TestTwoStallsOfATopicOfSeveralNodes:
    """Right after each other, some lost and some late: each message that came late is counted once."""

    @staticmethod
    def stalled(t: np.ndarray, silences, queues, later: int = 0, over_ms: float = 1) -> np.ndarray:
        """``t`` with these silences, (start, end) in ms from 30 s on, and so many messages at once after each. ``later``
        more come among the others, in ``over_ms`` from the end of the last."""
        at = T0 + 30 * SEC
        for (a, b), n in zip(silences, queues):
            t = t[(t <= at + a * MS) | (t >= at + b * MS)]
            t = np.concatenate([t, at + b * MS + np.arange(n) * 50_000])
        end = at + silences[-1][1] * MS
        return np.sort(np.concatenate([t, end + (np.arange(later) + 0.5) * over_ms * MS / max(1, later)]).astype(np.int64))

    def test_a_long_queue_and_more_later(self):
        """Would catch: 85 that came in the second after the queue told as missing, too."""
        for seed in range(6):
            t = mixed([1000, 250, 140], seed, 0.3, 120)
            hit = self.stalled(t, [(0, 335), (336, 670)], [0, 282], 85, 600)
            told = details(one(hit, 120), "time_gaps")["missing"]
            assert told == pytest.approx(len(t) - len(hit), abs=45), (seed, told, len(t) - len(hit))
            first, last = (i.details["estimated_missing"] for i in found(one(hit, 120), "time_gaps") if "Gap of" in i.message)
            assert last < first < 0.9 * 335 * 1.39, seed  # not all of them came after the last

    def test_a_queue_after_the_first(self):
        """Would catch: 86 told as missing instead of 47, where 37 came right after a silence of 341 ms, of a
        topic whose rate varies by 10% every 3 s."""
        for seed in range(6):
            x = (mixed([200, 50], seed, 0.3, 60) - T0) / SEC
            t = T0 + ((x + 0.1 / 2.1 * np.sin(2.1 * x + seed)) * SEC).astype(np.int64)
            hit = self.stalled(np.sort(t), [(0, 341), (343, 373)], [37, 10])
            told = details(one(hit), "time_gaps")["missing"]
            assert told == pytest.approx(len(t) - len(hit), abs=14), (seed, told, len(t) - len(hit))


class TestTheRestOfASendThatComesLate:
    """Of a node that sends ten messages at a time, six come after the next send, or a few sends later."""

    @staticmethod
    def sends(late_ms: float, places: int, first: int = 50) -> np.ndarray:
        t = batches(10, 10, 1, sec=120).reshape(-1, 10).copy()
        t[np.linspace(first, len(t) - 60, places).astype(int), 4:] += int(late_ms * MS)
        return np.sort(t.ravel())

    @pytest.mark.parametrize("late_ms", [15, 40, 130, 350, 650])
    @pytest.mark.parametrize("places", [1, 3])
    def test_isnt_missing(self, late_ms, places):
        """Would catch: 6 to 10 told as missing for each send whose rest came late."""
        assert warned(one(self.sends(late_ms, places), 120)) == []
        assert details(one(self.sends(late_ms, places), 120), "time_gaps")["missing"] == 0

    @pytest.mark.parametrize("first", range(50, 64))
    def test_wherever_a_block_ends(self, first):
        t = self.sends(650, 6, first)
        assert in_blocks(t) == in_one_go(t) and details(in_blocks(t).topic_scores["/a"], "time_gaps")["missing"] == 0

    def test_that_never_comes_is(self):
        t = batches(10, 10, 1, sec=120)
        t = np.delete(t, [i for send in (100, 500, 900) for i in range(10 * send + 4, 10 * send + 10)])
        assert details(one(t, 120), "time_gaps")["missing"] == 18


class TestLoggedAtAWrongTime:
    """One message whose log time is off leaves a hole where it belongs, and isn't missing there."""

    @pytest.mark.parametrize("off", [-140 * MS, 130 * MS, 90 * 86_400 * SEC, -90 * 86_400 * SEC])
    def test_it_isnt_missing(self, off):
        t = every(100, 60)
        t[3000] += off
        th = one(t)
        assert details(th, "time_gaps")["missing"] == 0 and found(th, "timestamp_ordering"), th.issues

    def test_the_lost_ones_still_are(self):
        t = np.delete(every(100, 60), [1000, 4000, 4001, 4002])
        t[3000] -= 140 * MS
        assert details(one(t), "time_gaps")["missing"] == 4

    def test_many_of_them_take_no_memory(self):
        t = every(100, 300)
        t[50::100] -= 140 * MS
        state = TopicHealthState()
        for x in t.tolist():
            update_state(state, "/a", x, None, HealthConfig())
            assert len(state.misplaced) <= 8


def test_events_in_which_no_other_topic_sends_are_no_crash():
    """Would catch: ZeroDivisionError for bursts of log lines with long silences: no report, `qc` calls the bag unreadable."""
    for seed in range(400):
        rng = np.random.default_rng(seed)
        starts = np.sort(rng.uniform(0, 30, rng.integers(3, 20)))
        t = np.sort(np.concatenate([a + np.cumsum(rng.gamma(1, 1 / 2000, max(1, rng.poisson(2000 * rng.exponential(0.01))))) for a in starts]))
        t = T0 + (t * SEC).astype(np.int64)
        in_one_go(t)


def test_the_count_beside_a_pause_of_the_bag_says_what_it_leaves_out():
    """Would catch: "about 4 of 5501 messages missing" of a topic that lost 504, with the pause told for the whole bag."""
    topics = {"/imu": silent(np.delete(every(100, 60), slice(1000, 1004)), 30, 35), "/odom": silent(every(50, 60), 30, 35)}
    rep = report(topics, sec=60)
    (line,) = [i.message for i in rep.issues_by_check() if i.topic == "/imu"]
    assert "about 4 of 5500 messages missing (0.073%), besides those of the 5.0s in which no topic has a message" in line
    assert any(i.topic is None and "No topic has a message for 5.0s" in i.message for i in rep.issues)
    topics["/imu"] = topics["/imu"][topics["/imu"] != T0 + 20 * SEC]  # the full message is for more than one place
    (full,) = [i.message for i in report(topics, sec=60).issues if i.message.startswith("About")]
    assert "in 1 short drop and 1 gap, besides those of the 5.0s in which no topic has a message." in full


@pytest.mark.parametrize("hz, of, lost", [(30, 100, 20), (100, 100, 50), (100, 20, 5)])
def test_how_many_come_in_a_row_is_right(hz, of, lost):
    """Would catch: "a node that sends 81 in a row" for 80, from a recording that ends within one."""
    t = jitter(every(hz, 60), 0.1)
    (issue,) = warned(one(t[np.arange(len(t)) % of >= lost]))
    assert f"~{lost} messages are missing every" in issue.message and f"a node that sends {of - lost} in a row" in issue.message


class TestContractOfARunWithAFaultOfTheWholeBag:
    """`contract init` says so when health has something against the good run, also if that is of no topic."""

    @staticmethod
    def notes(path, topics: dict[str, np.ndarray], order=None) -> list[str]:
        rows = [(k, int(t), None) for k, times in topics.items() for t in times]
        return infer_contract([write_bag(path, sorted(rows, key=order or (lambda r: r[1])))]).notes

    def test_a_pause(self, tmp_path):
        topics = {"/imu": silent(every(100, 60), 20, 28), "/odom": silent(every(50, 60), 20, 28)}
        (note,) = self.notes(tmp_path / "a.mcap", topics)
        assert "No topic has a message for 8.0s" in note

    def test_a_clock_that_was_set_back(self, tmp_path):
        t = {"/imu": every(100, 60), "/odom": every(50, 60)}
        order = {(k, int(x)): i for i, (x, k) in enumerate(sorted((int(x), k) for k, v in t.items() for x in v))}
        rows = sorted(((k, int(x)) for k, v in t.items() for x in v), key=order.get)
        rows = [(k, x - 5 * SEC * (x >= T0 + 30 * SEC), None) for k, x in rows]
        (note,) = infer_contract([write_bag(tmp_path / "a.mcap", rows)]).notes
        assert "step back by 5.0s" in note

    def test_log_times_of_one_topic_that_step_back(self, tmp_path):
        rows = [("/imu", int(x), None) for x in every(100, 60)]
        rows[3000] = ("/imu", rows[3000][1] - 200 * MS, None)
        bag = write_bag(tmp_path / "a.mcap", rows)
        assert BagFrame(bag).health_report().errors
        (note,) = infer_contract([bag]).notes
        assert "/imu" in note and "jumped backwards once" in note

    def test_a_sound_run_has_no_notes(self, tmp_path):
        assert self.notes(tmp_path / "a.mcap", {"/imu": every(100, 60), "/odom": every(50, 60)}) == []
