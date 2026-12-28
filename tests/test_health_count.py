"""Topics judged by how many messages came: batches, several nodes, regular pauses, one message
for each object that is tracked. Their intervals say little, and what a short sample of them
looks like was once taken for the whole recording: real outages passed, healthy topics failed.
"""

from __future__ import annotations

import json
import re

import numpy as np
import pytest
from typer.testing import CliRunner

from resurrector.agent import tools
from resurrector.cli.main import app
from resurrector.core.bag_frame import BagFrame
from resurrector.core.contract import infer_contract
from resurrector.ingest.fast_mcap import Timing
from resurrector.ingest.health_check import HealthChecker, HealthConfig, Severity, TopicHealthState, update_state
from resurrector.ingest.pace import Counts, Tally
from tests.test_health_detection import FILES, SEC, T0, every, found, report, silent, write_bag
from tests.test_health_loss import in_blocks, in_one_go, jitter, lossy
from tests.test_health_patterns import mixed, nodes, one, severities, warned

SEEDS = range(6)


def batches(hz: float, k: int, seed: int, apart: float = 1e-4, sec: float = 60) -> np.ndarray:
    """``k`` messages ``hz`` times a second, ``apart`` seconds from one to the next."""
    start = np.random.default_rng(seed).random() / hz
    at = jitter(every(hz, sec, start), 20 / hz, seed)
    t = (at[:, None] + (np.arange(k) * apart * SEC).astype(np.int64)).ravel()
    return np.sort(t[t < T0 + sec * SEC])


def tracked(hz: float, low: int, high: int, seed: int, dwell: float = 3) -> np.ndarray:
    """One message for each object in view; one comes or goes every ``dwell`` seconds or so."""
    rng = np.random.default_rng(seed)
    at = jitter(every(hz, 60), 20 / hz, seed)
    steps = np.where(rng.random(len(at)) < 1 / (dwell * hz), rng.choice([-1, 1], len(at)), 0)
    n, now = [], int(rng.integers(low, high + 1))
    for step in steps:
        now = int(np.clip(now + step, low, high))
        n.append(now)
    return np.sort(np.concatenate([a + np.arange(k) * 100_000 for a, k in zip(at, n)]))


def recorded(topics: dict[str, np.ndarray], stalls, speed: float, seed: int = 0) -> dict[str, np.ndarray]:
    """The log times that a recorder gives the messages when its disk stalls: they wait, and it then
    writes ``speed`` times as many a second as come. None is lost."""
    names = list(topics)
    t = np.concatenate([topics[n] for n in names])
    of = np.repeat(np.arange(len(names)), [len(topics[n]) for n in names])
    order = np.argsort(t, kind="stable")
    t, of = t[order], of[order]
    cost = 60 * SEC / len(t) / speed * np.random.default_rng(seed).normal(1, 0.2, len(t)).clip(0.3, 3)
    out, free = np.empty(len(t)), 0.0
    for i, x in enumerate(t.tolist()):
        at = max(x, free)
        for a, b in stalls:
            if T0 + a * SEC <= at < T0 + b * SEC:
                at = T0 + b * SEC
        out[i], free = at, at + cost[i]
    return {n: out[(of == i) & (out < T0 + 60 * SEC)].astype(np.int64) for i, n in enumerate(names)}


def missing(th) -> int:
    return th.results[1].details.get("missing", 0)


def paused(t: np.ndarray, length: float, cycle: float) -> np.ndarray:
    """``t`` with nothing in the last ``length`` seconds of every ``cycle``."""
    return t[((t - T0) / SEC) % cycle < cycle - length]


class TestBatches:
    @pytest.mark.parametrize("hz, k", [(1, 40), (2, 200), (5, 64), (10, 36), (10, 100), (30, 34), (50, 50)])
    def test_of_any_size_are_fine_and_missed_when_they_stop(self, hz, k):
        """Would catch: score 4 and "Gap of 97.2ms detected (~971 missing messages)" for a sensor read 40 messages
        at a time, ten times a second; or nothing at all when it is silent for 10 s."""
        for seed in SEEDS:
            t = batches(hz, k, seed)
            assert not warned(one(t)), (seed, one(t).issues)
            th = one(silent(t, 20, 30))
            assert Severity.ERROR in severities(th), (seed, th.issues)
            assert missing(th) == pytest.approx(10 * hz * k, rel=0.15), (seed, th.issues)

    @pytest.mark.parametrize("busy, k", [(0.3, 24), (0.6, 8), (0.6, 16), (0.7, 12), (0.45, 40)])
    @pytest.mark.parametrize("hz", [10, 100])
    def test_that_take_half_of_the_time_lack_nothing(self, hz, busy, k):
        """Would catch: an ERROR and a score of 50 to 76, as the pause after 12 messages looks like 8 lost ones."""
        for seed in SEEDS:
            t = batches(hz, k, seed, busy / hz / (k - 1))
            th = one(jitter(t, 50 * busy / hz / (k - 1), seed))
            assert th.score >= 99 and Severity.ERROR not in severities(th), (seed, th.issues)

    @pytest.mark.parametrize("hz, n", [(30, 6), (50, 8), (100, 10), (20, 12)])
    def test_that_one_message_is_gone_from_can_still_have_an_outage(self, hz, n):
        """One of n publishers stops, then all are silent. Would catch: "Messages come in 2000 bursts of about 8,
        so the checks don't apply", score 100."""
        for seed in SEEDS:
            t = batches(hz, n, seed)
            nth = np.arange(len(t)) % n
            t = t[(nth != n - 1) | (t < T0 + 15 * SEC)]
            for th in (one(silent(t, 40, 50)), one(t[t < T0 + 40 * SEC])):
                assert Severity.ERROR in severities(th), (seed, th.issues)

    @pytest.mark.parametrize("hz, n", [(10, 5), (100, 10), (50, 8), (20, 12)])
    @pytest.mark.parametrize("share", [0.1, 0.2, 0.3, 0.5])
    def test_that_lose_some_at_random_are_told(self, hz, n, share):
        """Would catch: 30% of 60,000 messages lost, score 100 without a word; or "About 3 of 2068 missing"."""
        for seed in SEEDS:
            t = batches(hz, n, seed)
            th = one(lossy(t, share, seed))
            if missing(th) < 0.8 * share * len(t):  # not counted: then it says how many it would be
                of, lost = map(int, re.search(r"Up to (\d+) messages come at a time, .* either (\d+)% of them were lost",
                                              warned(th)[0].message).groups())
                assert abs(of - n) <= 1 and lost / 100 == pytest.approx(share, abs=0.08), (seed, th.issues)


def among(parts, seed: int) -> np.ndarray:
    """Nodes on one topic, each of which sends ``k`` messages ``hz`` times a second, ``apart`` seconds from one to the next."""
    return np.sort(np.concatenate([batches(hz, k, 100 * seed + i, apart) for i, (hz, k, apart) in enumerate(parts)]))


class TestBatchesAmongOtherNodes:
    """A node that sends many messages at a time, on a topic that others send on, too."""

    MIXES = {
        "slow batch, fast node": [(1, 64, 5e-6), (50, 1, 0)],
        "fast batch, slow node": [(20, 30, 1e-5), (1, 1, 0)],
        "two batches": [(5, 100, 1e-6), (30, 10, 1e-4)],
        "batch and three nodes": [(2, 100, 9e-6), (10, 1, 0), (20, 1, 0), (5, 1, 0)],
        "batches of two rates": [(10, 64, 2e-5), (1, 100, 3e-4)],
    }

    @pytest.mark.parametrize("mix", MIXES)
    def test_are_fine_until_all_stop(self, mix):
        """Would catch: "99.8% of the messages are missing" of a healthy topic, as if the time between two messages of
        a batch were the topic's interval; or score 100 for 3 s of silence, or a topic that is dead after 36 s."""
        for seed in SEEDS:
            t = among(self.MIXES[mix], seed)
            assert not warned(one(t)), (seed, one(t).issues)
            for harmed in (silent(t, 20, 25), t[t < T0 + 36 * SEC]):
                assert warned(one(harmed)), (seed, one(harmed).issues)

    @pytest.mark.parametrize("parts, share", [([(1, 100, 5e-3), (5, 1, 0)], 48), ([(5, 30, 4e-3), (20, 1, 0)], 33)])
    def test_that_take_most_of_the_time_can_be_loss(self, parts, share):
        """Would catch: "Gap of 201.9ms detected (~39 missing messages)" a hundred times over, ERROR, score 51,
        of a topic that lacks nothing."""
        for seed in SEEDS:
            t = among(parts, seed)
            th = one(t)
            assert th.score == 99 and [i.severity for i in warned(th)] == [Severity.WARNING], (seed, th.issues)
            more = int(re.search(r"time for ~(\d+)% more: either they were lost, or several nodes", warned(th)[0].message)[1])
            assert 100 * more / (100 + more) == pytest.approx(share, abs=4), (seed, th.issues)
            assert Severity.ERROR in severities(one(silent(t, 20, 25))), seed
            one_node = TopicHealthState(nodes=1)  # then it can't be that
            for x in t.tolist():
                update_state(one_node, "/a", x, 100, HealthConfig())
            th = HealthChecker().run_streaming({"/a": one_node}, T0, T0 + 60 * SEC).topic_scores["/a"]
            assert Severity.ERROR in severities(th), (seed, th.issues)

    @pytest.mark.parametrize("hz, k, apart", [(10, 30, 1e-5), (50, 10, 1e-5), (1, 64, 1e-3), (100, 5, 1e-6)])
    def test_that_come_exactly_on_time_are_fine_too(self, hz, k, apart):
        """As in a simulation. Would catch: ERROR, as pauses that are all as long as each other are some
        multiple of any interval."""
        t = np.sort(np.concatenate([(every(hz, 60)[:, None] + (np.arange(k) * apart * SEC).astype(np.int64)).ravel(),
                                    every(7, 60, 0.0123)]))
        assert not warned(one(t)), one(t).issues
        assert Severity.ERROR in severities(one(silent(t, 20, 30))), one(silent(t, 20, 30)).issues

    @pytest.mark.parametrize("k, apart, hz, share, seed", [(75, 3e-6, 12.9, 0.5, 11), (75, 1e-5, 12.9, 0.5, 11),
                                                           (40, 1e-5, 13, 0.4, 8)])
    def test_with_none_missing_from_the_longest_silences(self, k, apart, hz, share, seed):
        """Would catch: a TypeError, when messages that came late made up for every silence that is
        listed, and there are more that aren't."""
        batch = (every(3, 20)[:, None] + (np.arange(k) * apart * SEC).astype(np.int64)).ravel()
        t = lossy(np.sort(np.concatenate([batch, jitter(every(hz, 20), 10 / hz, seed)])), share, seed)
        assert Severity.ERROR not in severities(in_blocks(t).topic_scores["/a"])


class TestTracker:
    @pytest.mark.parametrize("hz, low, high", [(30, 1, 4), (30, 4, 8), (30, 6, 12), (10, 8, 20), (30, 6, 7)])
    def test_whose_objects_come_and_go_is_fine_until_it_stops(self, hz, low, high):
        """Would catch: "bursts of about 5, so the checks don't apply" through 10 s of silence, in 24 of 30."""
        healthy = 0
        for seed in SEEDS:
            t = tracked(hz, low, high, seed)
            healthy += not warned(one(t))
            for th in (one(silent(t, 30, 40)), one(t[t < T0 + 30 * SEC])):
                assert Severity.ERROR in severities(th), (seed, th.issues)
        assert healthy >= len(SEEDS) - 1


class TestManyNodes:
    def test_that_send_a_thousand_a_second_have_no_outage_unseen(self):
        """As a robot's /tf, whose counts over 12 to 46 ms are uneven and over a second steady. Would catch:
        score 100 for 3 s of silence in 7 of 27 real recordings."""
        for seed in SEEDS:
            rng = np.random.default_rng(seed)
            t = np.sort(np.concatenate([batches(hz, k, 10 * seed + i, 4e-5) for i, (hz, k) in enumerate(
                [(50, 12), (30, 9), (20, 14), (int(rng.integers(8, 14)), 11), (100, 1)])]))
            assert not warned(one(t)), (seed, one(t).issues)
            th = one(silent(t, 30, 33))
            assert Severity.ERROR in severities(th) and missing(th) == pytest.approx(3 * len(t) / 60, rel=0.1), (seed, th.issues)
            assert Severity.ERROR in severities(one(t[t < T0 + 36 * SEC])), seed

    def test_of_different_rates_have_no_outage_unseen(self):
        """Would catch: "either the topic was sent at ~694.9Hz and lost 38.1% of its messages, or only publishes
        now and then", and 10 s without a message not told as an error."""
        rates = (100, 80, 60, 50, 40, 30, 25, 20, 15, 10, 8, 5)
        for seed in range(12):
            t = mixed(rates, seed, 0.1)
            assert not warned(one(t)), (seed, one(t).issues)
            assert Severity.ERROR in severities(one(silent(t, 20, 30))), seed

    @pytest.mark.parametrize("dies, other", [(20, 100), (10, 50), (15, 100), (30, 100), (5, 30), (50, 200)])
    @pytest.mark.parametrize("at", [6, 12, 24])
    def test_of_which_one_dies_early_are_told(self, dies, other, at):
        """Would catch: a 20 Hz node beside one at 100 Hz that is gone from the twelfth second of 60 on, score 100."""
        for seed in SEEDS:
            slow, fast = mixed((dies,), seed), mixed((other,), seed + 50)
            th = one(np.sort(np.concatenate([slow[slow < T0 + at * SEC], fast])))
            assert warned(th), (seed, th.issues)

    @pytest.mark.parametrize("rates", [(10, 5), (20, 10), (30, 15), (50, 25)])
    def test_two_that_lose_some_are_not_told_many_times_as_much(self, rates):
        """Would catch: 219 told for 69 lost, as the two were taken for one that loses every fourth message."""
        wrong = 0
        for seed in range(30):
            t = mixed(rates, seed, 1, 30)
            left = lossy(t, 0.15, seed)
            wrong += missing(one(left, 30)) > 1.25 * (len(t) - len(left)) + 8
        assert wrong <= 2


class TestLate:
    """Every message is there, some only late."""

    @pytest.mark.parametrize("stalls", [[(20, 22), (22.5, 24.5)], [(20, 22), (23, 25)], [(20, 25)]], ids=str)
    @pytest.mark.parametrize("speed", [2, 5])
    def test_after_stalls_that_follow_each_other(self, stalls, speed):
        """Would catch: ERROR, ~175 messages missing, of a disk that stalls again before the queue is written."""
        for seed in range(3):
            r = report(recorded({"/imu": jitter(every(200, 60), 0.3, seed), "/cam": jitter(every(30, 60), 1, seed),
                                 "/tf": mixed((50, 30, 20, 10), seed)}, stalls, speed, seed), sec=60)
            assert {t: missing(th) for t, th in r.topic_scores.items()} == {"/imu": 0, "/cam": 0, "/tf": 0}, (seed, r.issues)
            assert not [i for i in r.issues if i.severity is Severity.ERROR], (seed, r.issues)

    @pytest.mark.parametrize("lost", [5, 8])
    def test_but_not_all(self, lost):
        """Would catch: 2 missing where 5 are, as the queue after a stall was taken for the topic's own rate."""
        for seed in range(5):
            rng = np.random.default_rng(seed)
            t = jitter(every(50, 18), 0.3, seed) + rng.choice([-10, 10], 900) * (rng.random(900) < 0.2) * SEC // 1000
            for start in (70, 230, 540):  # of 17 that a stall holds up, some come at its end
                t[start:start + 17] = T0 + (start + 17) * SEC // 50 + np.arange(17) * 50_000
                t[start + 17 - lost:start + 17] = 0
            told = [i.details["estimated_missing"] for i in one(np.sort(t[t > 0]), sec=18).issues
                    if "estimated_missing" in i.details]
            assert len(told) == 3 and all(abs(n - lost) <= 1 for n in told), (seed, told)

    @pytest.mark.parametrize("lost", [0.3, 0.6])
    def test_but_not_all_when_they_come_slowly(self, lost):
        """Real /tf recordings do it. Would catch: all 200 missing where 60 are, as the rest came one by one
        over the next second and not at once."""
        for seed in range(6):
            t = mixed((200, 150, 100, 50), seed)
            start, end = T0 + 20 * SEC, T0 + int(20.4 * SEC)
            held = np.flatnonzero((t >= start) & (t < end))
            gone, late = held[:round(lost * len(held))], held[round(lost * len(held)):]
            t[late] = end + np.linspace(0, SEC, len(late)).astype(np.int64)
            told = missing(one(np.sort(np.delete(t, gone))))
            assert abs(told - len(gone)) <= 0.15 * len(held), (seed, len(held), len(gone), told)

    @pytest.mark.parametrize("hz, share, at_most", [(100, 0.003, 100), (200, 0.01, 30)])
    def test_after_a_loop_hangs_now_and_then(self, hz, share, at_most):
        """Would catch: up to 266 of 12,000 "missing" of a driver that catches up at once."""
        told = []
        for seed in range(10):
            rng = np.random.default_rng(seed)
            due, t, busy = np.arange(60 * hz) / hz, [], 0.0
            hang = np.where(rng.random(len(due)) < share, rng.random(len(due)) * at_most / hz, 0)
            for x, h in zip(due, hang):
                t.append(max(x, busy))
                busy = t[-1] + 0.05 / hz + h
            told.append(missing(one(T0 + (np.array(t) * SEC).astype(np.int64))))
        assert np.median(told) == 0 and max(told) <= 0.01 * 60 * hz, told


class TestRegularPauses:
    @pytest.mark.parametrize("k", [24, 40, 64])
    def test_of_a_tenth_of_the_time_after_many_messages(self, k):
        """Would catch: 94 for a node that sends 2400 messages a second, 24 at a time, as if every 25th to 27th were lost."""
        for seed in SEEDS:
            th = one(batches(100, k, seed, 0.9 / 100 / k))
            assert th.score >= 99, (seed, th.issues)

    def test_of_one_topic_can_be_how_it_sends(self):
        """The same 20 of every 100 messages gone: one point and both readings. Would catch: an ERROR at 80."""
        for seed in SEEDS:
            (issue,) = one(paused(jitter(every(100, 60), 0.3, seed), 0.2, 1)).issues
            assert issue.severity is Severity.WARNING and "~20 messages are missing every" in issue.message
            assert "a node that sends 80 in a row and then pauses can look like that, too" in issue.message

    def test_leave_an_outage_and_a_death_an_error(self):
        t = paused(jitter(every(100, 60)), 0.2, 1)
        for left in (silent(t, 20, 25), t[t < T0 + 40 * SEC]):
            assert Severity.ERROR in severities(one(left)), one(left).issues

    @pytest.mark.parametrize("length, cycle", [(0.5, 2), (0.3, 2), (0.5, 5), (0.15, 1)])
    def test_of_all_topics_at_once_are_the_recorder(self, length, cycle):
        """Would catch: one point off for a recorder that stalls every 2 s and loses a quarter of everything,
        as "a node that sends 150 in a row and then pauses can look like that"."""
        topics = {"/imu": jitter(every(100, 60)), "/cam": jitter(every(50, 60), 0.3, 1), "/lidar": jitter(every(10, 60), 1, 2),
                  "/tf": mixed((50, 30, 10), 3)}
        r = report({t: paused(x, length, cycle) for t, x in topics.items()}, sec=60)
        for t, th in r.topic_scores.items():
            lost = len(topics[t]) - len(paused(topics[t], length, cycle))
            assert missing(th) == pytest.approx(lost, rel=0.3), (t, th.issues)
            assert th.score <= 100 - 60 * length / cycle and "in a row and then pauses" not in str(th.issues), (t, th.issues)

    def test_of_two_topics_while_others_go_on_are_their_nodes(self):
        imu, cam, other = jitter(every(100, 60)), jitter(every(50, 60), 0.3, 1), jitter(every(20, 60), 1, 2)
        for others in ({"/other": other}, {}):  # alone, only if both have the same rate
            second = paused(cam, 0.5, 2) if others else paused(imu, 0.5, 2) + 2_000_000
            r = report({"/imu": paused(imu, 0.5, 2), "/cam": second, **others}, sec=60)
            assert Severity.ERROR not in {i.severity for i in r.issues}, r.issues
            assert "in a row and then pauses can look like that" in r.topic_scores["/imu"].issues[0].message


def test_what_is_listed_doesnt_change_what_is_counted():
    """README's example. Would catch: 113 of 606 lost messages counted with ``gap_multiplier=3``."""
    t = jitter(every(100, 60))
    keep = np.random.default_rng(2).random(len(t)) > 0.1
    keep[[0, -1]] = True
    first, second = (report({"/a": t[keep]}, HealthConfig(gap_multiplier=m)).topic_scores["/a"] for m in (1.5, 3.0))
    assert missing(first) == missing(second) == (~keep).sum() and first.score == second.score
    assert len(found(second, "time_gaps")) < len(found(first, "time_gaps"))


TOPICS = {
    "/batch": batches(10, 64, 1),
    "/batch_silent": silent(batches(10, 40, 2), 20, 25),
    "/one_dies": np.sort(np.concatenate([mixed((100,), 1), every(20, 12)])),
    "/holes": paused(jitter(every(100, 60)), 0.2, 1),
    "/objects": tracked(30, 4, 8, 1),
    "/nodes": nodes(20, 4, 1),
}
WORST = {"/batch": None, "/batch_silent": "error", "/one_dies": "warning", "/holes": "warning", "/objects": None, "/nodes": None}


def worst(issues) -> str | None:
    found = {i["severity"] if isinstance(i, dict) else i.severity.value for i in issues}
    return next((s for s in ("critical", "error", "warning") if s in found), None)


class TestEverywhere:
    """Each place that says how healthy a topic is says the same."""

    def test_message_by_message(self):
        for topic, t in TOPICS.items():
            assert in_blocks(t) == in_one_go(t), topic
            assert worst(in_one_go(t).topic_scores["/a"].issues) == WORST[topic], topic

    @pytest.mark.parametrize("kind", FILES)
    def test_from_a_file(self, tmp_path, kind):
        rows = sorted(((topic, x, None) for topic, t in TOPICS.items() for x in t.tolist()), key=lambda r: r[1])
        bag = write_bag(tmp_path / "b.mcap", rows, **FILES[kind])
        health = BagFrame(bag).health_report()
        expected = report(TOPICS, sec=(rows[-1][1] - T0) / SEC)
        assert {t: worst(th.issues) for t, th in health.topic_scores.items()} == WORST
        assert {t: (th.score, missing(th)) for t, th in health.topic_scores.items()} == {
            t: (th.score, missing(th)) for t, th in expected.topic_scores.items()}
        # Part of it: the middle 40 s.
        part = BagFrame(bag).time_slice(10, 50).health_report().topic_scores
        assert {t: worst(part[t].issues) for t in ("/batch", "/batch_silent", "/holes", "/objects")} == {
            t: WORST[t] for t in ("/batch", "/batch_silent", "/holes", "/objects")}

        said = json.loads(CliRunner().invoke(app, ["health", str(bag), "--json", "-"]).stdout)[str(bag)]
        agent = tools.call("health_check", {"bag": str(bag)})
        assert said["score"] == agent["score"] == health.score
        for topic, gaps in {"/batch": 0, "/batch_silent": 1, "/holes": 59, "/objects": 0, "/nodes": 0}.items():
            stats = tools.call("topic_stats", {"bag": str(bag), "topic": topic})
            assert stats["gaps"]["count"] == gaps and "rate_note" not in stats, (topic, stats)
        # Would catch: "/batch has silences in b.mcap: 641.0 Hz over the bag, 1093.9 Hz without them".
        note, others = infer_contract([bag]).notes
        assert note.startswith("/holes has silences") and "100.0 Hz without them" in note
        assert "/batch_silent: 1 gap of" in others and "/holes" not in others and "/batch:" not in others


class TestCounting:
    """The counts themselves, for which it can't matter how the messages come in."""

    def test_messages_that_come_a_little_late_in_the_file(self):
        """A recorder with several threads. Would catch: a silence of 90 ms on a 100 Hz topic that has none, wherever
        eight messages were written before the eight that came before them."""
        t = every(100, 60)
        mixed_up = t.copy()
        for at in range(1016, 5900, 1024):
            mixed_up[at:at + 16] = np.concatenate([t[at + 8:at + 16], t[at:at + 8]])
        tally = Tally()
        for at in range(0, len(t), 128):
            tally.add(np.sort(mixed_up[at:at + 128]), at + 128 >= len(t))
        assert tally.lengths.sum() == len(t) - 1 and len(tally.silences(11e6)) == 0

    def test_in_any_blocks(self):
        """Would catch: a silence at the edge of a block that is counted twice, or by its first half."""
        for seed in range(20):
            rng = np.random.default_rng(seed)
            t = T0 + np.cumsum(10 ** rng.uniform(2, 9, 6000)).astype(np.int64)
            tallies = []
            for sizes in (np.full(6000, 128), rng.integers(1, 700, 6000), [6000]):
                tallies.append(tally := Tally())
                for part in np.split(t, np.cumsum(sizes)[np.cumsum(sizes) < 6000]):
                    tally.add(part)
                tally.add(t[:0], final=True)
            for other in tallies[1:]:
                assert np.array_equal(tallies[0].silences(0), other.silences(0)), seed
                assert np.array_equal(tallies[0].lengths, other.lengths) and np.array_equal(tallies[0].after_short, other.after_short)
                assert np.array_equal(tallies[0].eras[0].n, other.eras[0].n)
                assert tallies[0].time == pytest.approx(other.time)

    @pytest.mark.parametrize("many", [1, 255, 256, 65_535, 65_536, 200_000])
    def test_any_number_in_one_piece(self, many):
        """Would catch: 256 messages in a piece of time that are none, as in a counter of one byte."""
        counts = Counts(T0)
        for part in np.array_split(np.full(many, T0 + 5 * SEC), 7):
            if len(part):
                counts.add(part)
        assert int(counts.n.sum()) == int(counts.n.max()) == many
        counts.add(np.array([T0 + 86_400 * SEC]))  # pieces are joined
        assert int(counts.n.sum()) == many + 1
        for part in np.array_split(np.full(many, T0 + 86_400 * SEC), 7):
            if len(part):
                counts.add(part)
        assert int(counts.n.sum()) == 2 * many + 1

    def test_samples_of_more_messages_than_there_was_room_for(self):
        rng, kept, expected = np.random.default_rng(0), Timing(100), []
        for n in (0, 3, 90, 40, 1000, 1, 0):
            expected.append(rng.integers(0, 2**62, (2, n)))
            kept.add(*expected[-1])
        times, sizes = kept.arrays()
        assert np.array_equal(np.stack([times, sizes]), np.concatenate(expected, axis=1))
