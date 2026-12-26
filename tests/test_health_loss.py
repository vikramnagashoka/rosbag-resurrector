"""Faults that leave no hole to see: messages lost at random, a rate that rose,
header stamps that stand still or were never set, topics too short to judge.

A topic is judged against its typical interval. Once half of its messages are
lost that interval is two or more messages long, and such a topic used to score
89 with half of it gone and 100 with seven in ten gone.
"""

from __future__ import annotations

import numpy as np
import pytest

from resurrector.agent import tools
from resurrector.core.bag_frame import BagFrame
from resurrector.core.contract import infer_contract
from resurrector.ingest.health_check import (
    HealthChecker, HealthConfig, Severity, TopicHealthState, sent_every, update_state,
)
from tests.test_health_detection import FILES, REF, SEC, T0, every, found, report, write_bag


def jitter(times: np.ndarray, ms: float = 0.3, seed: int = 0) -> np.ndarray:
    off = np.random.default_rng(seed).normal(0, ms, len(times)).clip(-3 * ms, 3 * ms)
    return np.sort(times + (off * 1e6).astype(np.int64))


def lossy(times: np.ndarray, share: float, seed: int = 1) -> np.ndarray:
    keep = np.random.default_rng(seed).random(len(times)) >= share
    keep[[0, -1]] = True
    return times[keep]


class TestLostAtRandom:
    @pytest.mark.parametrize("share", [0.3, 0.45, 0.5, 0.55, 0.6, 0.7, 0.8, 0.9])
    @pytest.mark.parametrize("hz, ms", [(100, 0.3), (100, 1), (30, 2), (10, 5), (400, 0.1)])
    def test_costs_the_share_that_is_lost(self, hz, ms, share):
        """Would catch: 60% lost scoring 100."""
        t = lossy(jitter(every(hz, 120), ms), share)
        real = 100 * (1 - len(t) / (120 * hz))
        th = report({"/a": t}).topic_scores["/a"]
        assert th.score == pytest.approx(100 - real, abs=5)
        total = found(th, "time_gaps")[-1]
        assert total.severity is Severity.ERROR
        # Three in ten lost: several long intervals in a row are taken for a slower rate.
        assert total.details["missing"] == pytest.approx(120 * hz - len(t), rel=0.15 if share == 0.3 else 0.05)

    @pytest.mark.parametrize("kind", FILES)
    @pytest.mark.parametrize("sec", [20, 120], ids=["under 1,024 messages", "over"])
    def test_in_every_kind_of_file(self, tmp_path, kind, sec):
        """The bag's own health, a time slice of it, and the rate the agent tools expect."""
        t = lossy(jitter(every(100, sec)), 0.7).tolist()
        path = write_bag(tmp_path / "b.mcap", [("/a", x, None) for x in t], **FILES[kind])
        bf = BagFrame(path)
        for r in (bf.health_report(), bf.time_slice(sec * 0.1, sec * 0.9).health_report()):
            assert 25 <= r.topic_scores["/a"].score <= 35, kind
        got = tools.call("topic_stats", {"bag": str(path), "topic": "/a"})
        assert got["expected_rate_hz"] == pytest.approx(100, rel=0.02)

    def test_message_by_message_is_the_same(self):
        t = lossy(jitter(every(100, 60)), 0.6)
        first, last = int(t[0]), int(t[-1])
        state, config = TopicHealthState(), HealthConfig()
        state.judge_by(np.diff(t).astype(float), np.full(len(t), 12))
        for x in t.tolist():
            update_state(state, "/a", x, 12, config)
        bulk = HealthChecker().run_all_checks({"/a": t}, {"/a": np.full(len(t), 12)}, first, last)
        assert HealthChecker().run_streaming({"/a": state}, first, last) == bulk

    def test_says_why_and_what_to_do(self):
        r = report({"/a": lossy(jitter(every(100, 60)), 0.7)})
        said = [i.message for i in r.issues_by_check()]
        assert len(said) == 1 and "about 4179 of 6000 messages missing (69.7%)" in said[0]
        assert "so the topic was sent at ~100.0Hz" in said[0]
        assert [x for x in r.recommendations if "lost messages one at a time" in x] == r.recommendations

    def test_a_contract_says_its_good_bag_was_not(self, tmp_path):
        """Would catch: a contract that asks for 30 Hz of a 100 Hz topic, without a word."""
        t = lossy(jitter(every(100, 60)), 0.7).tolist()
        bag = write_bag(tmp_path / "good.mcap", [("/a", x, None) for x in t] + [("/b", x, None) for x in every(10, 60).tolist()])
        (note,) = infer_contract([bag]).notes
        assert note.startswith("/a lost much of its messages in good.mcap")


def two_nodes(hz: float, other: float, phase_ms: float) -> np.ndarray:
    return np.sort(np.concatenate([every(hz, 60), every(other, 60, phase_ms / 1000)]))


class TestNotLost:
    """Uneven intervals with another reason: no missing messages, no lower score."""

    @pytest.mark.parametrize("name, times", {
        "events": T0 + np.cumsum(np.random.default_rng(1).exponential(0.02 * SEC, 3000)).astype(np.int64),
        "events, stored to the ms": T0 + np.cumsum(
            np.random.default_rng(1).exponential(20, 3000)).round().astype(np.int64) * 1_000_000,
        "two nodes at one rate": two_nodes(100, 100, 3),
        "two nodes, two rates": two_nodes(100, 70, 1),
        "each message twice": two_nodes(100, 100, 0.02),
        "a 30 Hz camera read at 100 Hz": np.unique((every(30, 60) - T0 + 9_999_999) // 10_000_000) * 10_000_000 + T0,
        "every second message left out on purpose": every(100, 60)[::2],
    }.items(), ids=lambda x: x if isinstance(x, str) else "")
    def test_scores_100(self, name, times):
        th = report({"/a": times}).topic_scores["/a"]
        assert th.score == 100 and found(th, "time_gaps") == [], [i.message for i in th.issues]
        assert (sent_every(np.diff(times)) or (0, False))[1] is False

    def test_whole_steps_are_named_as_one_or_the_other(self):
        """Exact multiples are lost messages or a simulated clock: say both, take neither."""
        either = "sent at ~{}Hz and lost {}% of its messages, or it comes on events and the recorder's clock moves"
        r = report({"/a": T0 + np.cumsum(np.random.default_rng(1).exponential(20, 3000)).round().astype(np.int64) * 10**6})
        (issue,) = r.issues
        assert issue.severity is Severity.WARNING and r.topic_scores["/a"].score == 100
        assert either.format("1000.0", "94.9") in issue.message and "compare with the rate" in r.recommendations[0]
        th = report({"/a": lossy(every(100, 60), 0.7)}).topic_scores["/a"]
        assert either.format("100.0", "69.7") in th.issues[-1].message and th.score < 65

    def test_exact_times_with_less_loss_are_judged_as_before(self):
        th = report({"/a": lossy(every(100, 60), 0.4)}).topic_scores["/a"]
        assert 55 <= th.score <= 65


class TestRateThatRose:
    def test_is_told_with_its_time(self):
        """Would catch: ten seconds at 100 Hz of a 30 Hz topic, and a report without a word."""
        r = report({"/a": np.concatenate([every(100, 10), every(30, 60, start=10)])})
        (issue,) = r.issues
        assert issue.severity is Severity.WARNING and issue.message.startswith("Message rate rose to 100")
        assert (issue.start_time_ns, issue.end_time_ns) == pytest.approx((T0, T0 + 10 * SEC), abs=SEC // 5)
        assert 85 <= r.topic_scores["/a"].score < 100
        assert "the rate rose for a while" in r.recommendations[0]

    @pytest.mark.parametrize("held", [5, 40, 80])
    def test_a_flushed_queue_is_not_a_rise(self, held):
        t = every(100, 30)
        t[1000:1000 + held] = t[1000 + held] - np.arange(held, 0, -1) * 10_000
        assert not any("rose" in i.message for i in report({"/a": t}).issues)


def stamped(times: np.ndarray, stamps: np.ndarray, tmp_path):
    rows = [("/a", int(t), int(s)) for t, s in zip(times, stamps)] + [("/ref", int(t), None) for t in REF["/ref"]]
    return BagFrame(write_bag(tmp_path / "b.mcap", sorted(rows, key=lambda r: r[1]), stamped={"/a"})).health_report()


class TestHeaderStamps:
    T = every(100, 30)

    def test_that_stand_still(self, tmp_path):
        """Would catch: a driver that sends its last reading again for 5 s, at a perfect 100 Hz."""
        stamps = self.T.copy()
        stamps[1000:1500] = stamps[1000]
        r = stamped(self.T, stamps, tmp_path)
        (issue,) = r.issues
        assert issue.severity is Severity.WARNING and issue.message == "header.stamp stood still for 5.0s while 500 messages came"
        assert issue.start_time_ns == T0 + 10 * SEC
        assert "sent its last reading again and again" in r.recommendations[0]

    @pytest.mark.parametrize("stamps, told", [
        (np.zeros(3000, np.int64), "header.stamp is never set (0): /a"),
        (T - 90 * SEC, "header.stamp is a second or more off the log time, so its clock is another one: /a (90.0s behind)"),
        (T + 4 * SEC, "header.stamp is a second or more off the log time, so its clock is another one: /a (4.0s ahead)"),
    ], ids=["unset", "behind", "ahead"])
    def test_that_dont_give_the_time(self, tmp_path, stamps, told):
        """A note, not a fault: nothing is lost, but a sync by header.stamp isn't possible."""
        r = stamped(self.T, stamps, tmp_path)
        assert [(i.message, i.severity, i.topic) for i in r.issues] == [(told, Severity.INFO, None)] and r.score == 100

    def test_good_ones_and_one_sent_before_the_recording(self, tmp_path):
        assert stamped(self.T, self.T - 5_000_000, tmp_path).issues == []
        r = stamped(self.T[:1], self.T[:1] - 900 * SEC, tmp_path)
        assert not any("header.stamp" in i.message for i in r.issues)


def test_topics_too_short_to_judge_are_named():
    """Would catch: a score of 100 for a camera that sent 9 frames in 30 s."""
    r = report({**REF, "/cam": every(100, 0.09), **{f"/n{i}": every(1, 2) for i in range(12)}, "/tf_static": T0 + np.arange(1)})
    (note,) = [i for i in r.issues if i.topic is None]
    assert note.severity is Severity.INFO and note.details["topics"]["/cam"] == 9 and len(note.details["topics"]) == 13
    assert "/cam (9)" in note.message and note.message.endswith("and 3 more") and "/tf_static" not in note.message
