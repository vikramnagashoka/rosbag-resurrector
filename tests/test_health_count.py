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
from resurrector.ingest.health_check import HealthConfig, Severity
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
        [note] = infer_contract([bag]).notes
        assert note.startswith("/holes has silences") and "100.0 Hz without them" in note
