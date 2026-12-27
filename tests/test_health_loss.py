"""Faults that leave no hole to see: messages lost at random, a rate that rose,
header stamps that stand still or were never set, topics too short to judge.

A topic is judged against its typical interval. Once half of its messages are
lost that interval is two or more messages long, and such a topic used to score
89 with half of it gone and 100 with seven in ten gone.
"""

from __future__ import annotations

import itertools
import re

import numpy as np
import pytest

from resurrector.agent import tools
from resurrector.core.bag_frame import BagFrame
from resurrector.core.contract import check_contract, infer_contract
from resurrector.ingest.health_check import (
    HealthChecker, HealthConfig, Severity, TopicHealthState, sent_every, typical_interval, update_state,
)
from tests.test_health_detection import FILES, REF, SEC, T0, every, found, report, write_bag


def jitter(times: np.ndarray, ms: float = 0.3, seed: int = 0) -> np.ndarray:
    off = np.random.default_rng(seed).normal(0, ms, len(times)).clip(-3 * ms, 3 * ms)
    return np.sort(times + (off * 1e6).astype(np.int64))


def merged(topics: dict[str, np.ndarray]) -> list[tuple]:
    return sorted(((topic, t, None) for topic, times in topics.items() for t in times.tolist()), key=lambda m: m[1])


def lossy(times: np.ndarray, share: float, seed: int = 1) -> np.ndarray:
    keep = np.random.default_rng(seed).random(len(times)) >= share
    keep[[0, -1]] = True
    return times[keep]


def either(hz: str, percent: str) -> str:
    return f"either the topic was sent at ~{hz}Hz and lost {percent}% of its messages, or it only publishes now and then"


def told(times: np.ndarray, sent: int, hz: float) -> str:
    """What the report says of ``sent`` messages of which these are left: "missing"
    or "either", with the right numbers."""
    th = report({"/a": times}).topic_scores["/a"]
    lost = 100 * (1 - len(times) / sent)
    if total := found(th, "time_gaps"):
        # Several long intervals in a row are also a slower rate, which costs a little more.
        assert th.score == pytest.approx(100 - lost, abs=6) and total[-1].severity is Severity.ERROR
        return "missing"
    # Where the loss began, the rate changed, too.
    (issue,) = [i for i in th.issues if not re.match("Message rate (dropped|rose)", i.message)]
    assert issue.severity is Severity.WARNING and (th.score == 99 or len(th.issues) > 1), issue.message
    says = re.search(r"sent at ~([\d.]+)Hz and lost ([\d.]+)% of its messages, or it only publishes", issue.message)
    assert float(says[1]) == pytest.approx(hz, rel=0.03) and float(says[2]) == pytest.approx(lost, abs=3)
    return "either"


def in_one_go(t: np.ndarray):
    return HealthChecker().run_all_checks({"/a": t}, None, int(t[0]), int(t[-1]))


def in_blocks(t: np.ndarray, stamps: np.ndarray | None = None):
    """The same report as a bag gives it: judged 128 messages at a time."""
    state, config = TopicHealthState(), HealthConfig()
    state.judge_by(np.diff(t).astype(float), np.zeros(1))
    for x, s in zip(t.tolist(), itertools.repeat(None) if stamps is None else stamps.tolist()):
        update_state(state, "/a", x, None, config, stamp_ns=s)
    return HealthChecker().run_streaming({"/a": state}, int(t[0]), int(t[-1]))


class TestLostAtRandom:
    """Lost messages and a topic that publishes now and then leave the same times.
    While most intervals are the usual one, the others are missing messages; with
    fewer the report says that it is one of the two, and which rate it would be."""

    @pytest.mark.parametrize("share", [0.25, 0.3, 0.45, 0.5, 0.55, 0.6, 0.7, 0.8, 0.9])
    @pytest.mark.parametrize("hz, ms", [(100, 0.3), (100, 1), (30, 2), (10, 5), (400, 0.1)])
    def test_is_never_passed_over(self, hz, ms, share):
        """Would catch: 60% lost scoring 100 without a word."""
        as_what = told(lossy(jitter(every(hz, 120), ms), share), 120 * hz, hz)
        assert as_what == ("missing" if share <= 0.3 else "either" if share >= 0.55 else as_what)

    @pytest.mark.parametrize("clean", [0.05, 0.1, 0.2, 0.3])
    @pytest.mark.parametrize("share", [0.5, 0.7, 0.9])
    def test_that_starts_after_a_clean_stretch(self, clean, share):
        """Would catch: 100 for a topic that loses 90% from the sixth second on."""
        t = jitter(every(100, 60))
        k = int(clean * len(t))
        told(np.concatenate([t[:k], lossy(t[k:], share)]), len(t), 100)

    @pytest.mark.parametrize("starts, ends", [(0.2, 0.2), (0.3, 0.2), (0.2, 0.1), (0.5, 0.2), (0.5, 0.1)])
    def test_that_comes_and_goes(self, starts, ends):
        rng, lost, keep = np.random.default_rng(3), False, []
        for _ in range(12_000):
            lost = rng.random() >= ends if lost else rng.random() < starts
            keep.append(not lost)
        told(jitter(every(100, 120))[np.array(keep)], 12_000, 100)

    @pytest.mark.parametrize("left", [20, 30, 60])
    def test_of_a_short_topic(self, left):
        """Would catch: a check that needs 30 intervals and says nothing under that."""
        for share, seed in itertools.product((0.6, 0.7, 0.8), range(10)):
            t = lossy(jitter(every(10, left / (1 - share) / 10), 3, seed), share, seed)
            assert report({"/a": t}).topic_scores["/a"].issues, (share, seed)

    def test_of_nine_in_ten_messages_with_noise(self):
        """Would catch: a plain note, as the usual interval is then ten messages long and the noise blurs the shortest."""
        named = sum("lost" in report({"/a": lossy(jitter(every(100, 60), 0.8, s), 0.93, s)}).topic_scores["/a"].issues[0].message
                    for s in range(40))
        assert named >= 38

    @pytest.mark.parametrize("kind", FILES)
    @pytest.mark.parametrize("sec", [20, 120], ids=["under 1,024 messages", "over"])
    def test_in_every_kind_of_file(self, tmp_path, kind, sec):
        """The bag's own health, a time slice of it, and what the agent's topic_stats says."""
        t = lossy(jitter(every(100, sec)), 0.7).tolist()
        path = write_bag(tmp_path / "b.mcap", [("/a", x, None) for x in t], **FILES[kind])
        bf = BagFrame(path)
        for r in (bf.health_report(), bf.time_slice(sec * 0.1, sec * 0.9).health_report()):
            assert "either the topic was sent at ~100" in r.topic_scores["/a"].issues[0].message, kind
        got = tools.call("topic_stats", {"bag": str(path), "topic": "/a"})
        assert "either the topic was sent at ~100" in got["rate_note"] and got["expected_rate_hz"] < 100

    @pytest.mark.parametrize("kind", FILES)
    def test_is_judged_by_the_whole_file(self, tmp_path, kind):
        """Would catch: a file without an index judged by its first 1,024 messages."""
        t = jitter(every(100, 120))
        t = np.concatenate([lossy(t[:4000], 0.7), t[4000:]]).tolist()
        bf = BagFrame(write_bag(tmp_path / "b.mcap", [("/a", x, None) for x in t], **FILES[kind]))
        assert bf.health_report().topic_scores["/a"].score == pytest.approx(100 * len(t) / 12_000, abs=2)
        assert typical_interval(bf._parser.intervals_ns("/a")) == pytest.approx(SEC / 100, rel=0.02)

    @pytest.mark.parametrize("share", [0.3, 0.6])
    def test_message_by_message_is_the_same(self, share):
        t = lossy(jitter(every(100, 60)), share)
        assert in_blocks(t) == in_one_go(t)

    def test_says_what_to_do(self):
        r = report({"/a": lossy(jitter(every(100, 60)), 0.7)})
        (line,), (advice,) = r.issues_by_check(), r.recommendations
        assert either("100.0", "69.7") in line.message
        assert "contract check --fail-on-violation" in advice and "--ignore-topic" in advice

    def test_a_contract_says_its_good_bag_may_not_be(self, tmp_path):
        """Would catch: a contract that asks for 30 Hz of a 100 Hz topic, without a word."""
        t = lossy(jitter(every(100, 60)), 0.7).tolist()
        bag = write_bag(tmp_path / "good.mcap", [("/a", x, None) for x in t] + [("/b", x, None) for x in every(10, 60).tolist()])
        (note,) = infer_contract([bag]).notes
        assert note.startswith("/a lost many of its messages in good.mcap, or only publishes now and then")


    @pytest.mark.parametrize("n", [3, 4, 9])
    def test_a_contract_says_when_its_good_bag_lost_some(self, tmp_path, n):
        """Would catch: 75 Hz asked of a 100 Hz topic without a word, and a complete bag that then fails with
        "above contract max". From a tenth lost on, or what the tolerance leaves room for."""
        t = np.delete(every(100, 60), slice(n - 1, None, n) if n > 3 else np.random.default_rng(1).permutation(6000)[:2000])
        bag = write_bag(tmp_path / "good.mcap", [("/a", x, None) for x in t.tolist()])
        notes = [x for x in infer_contract([bag]).notes if "/a" in x]
        assert len(notes) == 1, notes
        # Every 4th or 9th can be how it is, a third of them lost at random can't.
        instead = ", or it is a sensor read by a slightly faster loop" if n > 3 else ""
        assert re.match(rf"/a lost about \d+% of its messages in good\.mcap{instead} \(see the bag's health\)", notes[0]), notes

    def test_a_contract_names_what_else_its_good_bags_lack(self, tmp_path):
        """Would catch: a contract without a word, from a run that lost 5% of its IMU, 4 s of lidar and the camera."""
        imu, cam, lidar = (every(hz, 60) for hz in (100, 30, 10))
        good = write_bag(tmp_path / "good.mcap", merged({"/imu": imu, "/cam": cam, "/lidar": lidar}))
        assert infer_contract([good]).notes == []
        poor = write_bag(tmp_path / "poor.mcap", merged({
            "/imu": lossy(imu, 0.05), "/cam": cam[:1200], "/lidar": np.delete(lidar, slice(300, 340))}))
        contract = infer_contract([good, poor])
        (note,) = contract.notes
        assert note.startswith("The health report of poor.mcap has warnings or errors")
        assert "/cam: Topic ends 20.0s before bag end" in note and "/lidar: 1 gap of 4.1s at 29.90s: about 40 of 600" in note and "about 298 of 6000" in note
        assert check_contract(good, contract).passed and check_contract(poor, contract).passed
        # That of the good bag alone knows better.
        (v,) = check_contract(poor, infer_contract([good])).violations
        assert v.code == "rate_low" and v.message == (
            "/cam: stopped 20.0s before the bag's end, so 20.0 Hz on average up to there, below contract min 24.0 Hz")
        # A node that starts late or stops with the others is no violation, nor one with less than a second to go.
        late = write_bag(tmp_path / "late.mcap", merged({"/imu": imu[:5950], "/cam": cam[600:], "/lidar": lidar}))
        assert check_contract(late, infer_contract([good], rate_tolerance=0.05)).passed

    def test_a_clean_window_has_no_note(self, tmp_path):
        """Would catch: "lost 0% of its messages, or it only publishes now and then" of ten complete seconds."""
        t = jitter(every(100, 60))
        t = np.concatenate([lossy(t[:4000], 0.8), t[4000:]])
        bag = str(write_bag(tmp_path / "b.mcap", [("/a", x, None) for x in t.tolist()]))
        clean, lost = (tools.call("topic_stats", {"bag": bag, "topic": "/a", "start": a, "end": a + 10}) for a in (45, 5))
        assert clean["count"] == pytest.approx(1000, abs=1) and "rate_note" not in clean
        assert "lost" in lost["rate_note"]


def two_nodes(hz: float, other: float, phase_ms: float) -> np.ndarray:
    return np.sort(np.concatenate([every(hz, 60), every(other, 60, phase_ms / 1000)]))


class TestNotLost:
    """Uneven intervals with another reason: no missing messages, no lower score."""

    @pytest.mark.parametrize("name, times", {
        "events": T0 + np.cumsum(np.random.default_rng(1).exponential(0.02 * SEC, 3000)).astype(np.int64),
        "two nodes at one rate": two_nodes(100, 100, 3),
        "two nodes, two rates": two_nodes(100, 70, 1),
        "each message twice": two_nodes(100, 100, 0.02),
        "a 30 Hz camera read at 100 Hz": np.unique((every(30, 60) - T0 + 9_999_999) // 10_000_000) * 10_000_000 + T0,
        "every second message left out on purpose": every(100, 60)[::2],
        **{f"{n} nodes at one rate": np.sort(np.concatenate(
            [jitter(every(10, 30, p), 0.2, n) for p in np.random.default_rng(n).uniform(0, 0.1, n)])) for n in (3, 4, 5)},
        "3 nodes, two close together": np.sort(np.concatenate([jitter(every(10, 60, p), 0.2) for p in (0, 0.0172, 0.0344)])),
        "a 50 Hz sensor off by 2 ms, stamped by a 100 Hz loop": T0 + np.unique(np.ceil(
            (jitter(every(50, 60), 2, 3) - T0) / 1e7)).astype(np.int64) * 10**7,
        "100 Hz, five at a time": (every(100, 60).reshape(-1, 5)[:, -1:] + np.arange(5) * 50_000).ravel(),
    }.items(), ids=lambda x: x if isinstance(x, str) else "")
    def test_scores_100(self, name, times):
        th = report({"/a": times}).topic_scores["/a"]
        assert th.score == 100 and found(th, "time_gaps") == [], [i.message for i in th.issues]
        assert all(i.severity is Severity.INFO for i in th.issues), th.issues

    @pytest.mark.parametrize("hz, chance", [(10, 0.05), (30, 0.1), (30, 0.3)])
    @pytest.mark.parametrize("topic, score, text", [
        ("/detections", 99, "or it only publishes now and then"), ("/rosout", 100, "Its messages are events, so the rate")])
    def test_now_and_then_from_a_loop(self, hz, chance, topic, score, text):
        """Would catch: an ERROR and a score of 4 for a node that logs in one of 20 rounds of a 10 Hz loop."""
        t = every(hz, 600)
        th = report({topic: jitter(t[np.random.default_rng(2).random(len(t)) < chance])}).topic_scores[topic]
        (issue,) = th.issues
        assert th.score == score and issue.severity is (Severity.WARNING if score < 100 else Severity.INFO) and text in issue.message

    def test_whole_milliseconds_are_steps_too(self):
        times = T0 + np.cumsum(np.random.default_rng(1).exponential(20, 3000)).round().astype(np.int64) * 10**6
        th = report({"/a": times}).topic_scores["/a"]
        assert th.score == 99 and either("1000.0", "94.9") in th.issues[0].message

    def test_less_loss_is_counted_not_guessed(self):
        """Would catch: "it may only publish now and then" of a topic that is there four times in five."""
        for share in (0, 0.05, 0.2, 0.3):
            assert sent_every(np.diff(lossy(jitter(every(100, 60)), share))) is None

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

    @pytest.mark.parametrize("ms", [0, 1, 3])
    def test_is_told_in_full_whatever_the_jitter(self, ms):
        """Would catch: a 30 Hz topic at 45 Hz for 20 s, told as 0.7 s of it or not at all."""
        t = np.concatenate([every(30, 30), every(45, 20, 30), every(30, 30, 50)])
        r = report({"/a": jitter(t, ms) if ms else t})
        (issue,) = r.issues
        assert in_blocks(jitter(t, ms) if ms else t).issues == r.issues
        assert re.search(r"rose to 4[45][.\d]*Hz \(usually ~3[0-3][.\d]*Hz\) for (19\.\d|20\.\d)s at (29\.\d|30\.\d)", issue.message), issue.message
        # One stretch, though it goes on over eight blocks of messages.
        assert issue.details["count"] == 1 and r.topic_scores["/a"].results[0].details["rises"] == 1

    @pytest.mark.parametrize("ms", [0.3, 1])
    def test_a_slower_stretch_is_told_whatever_the_jitter(self, ms):
        """Would catch: 100 Hz at 70 Hz for 10 s without a word, as one interval in four isn't long by itself."""
        th = report({"/a": jitter(np.concatenate([every(100, 20), every(70, 10, 20), every(100, 20, 30)]), ms)}).topic_scores["/a"]
        slow = found(th, "message_rate_stability")
        assert in_blocks(jitter(np.concatenate([every(100, 20), every(70, 10, 20), every(100, 20, 30)]), ms)).topic_scores["/a"] == th
        assert sum(i.end_time_ns - i.start_time_ns for i in slow) > 9 * SEC and th.score < 95
        assert all(i.details["actual_hz"] == pytest.approx(70, abs=4) for i in slow if "actual_hz" in i.details)

    def test_a_drop_is_only_told_from_the_limit_on(self):
        """HealthConfig.rate_drop_threshold: 25%. Would catch: "dropped to 22.2Hz (expected ~29.5Hz)", which is 24.7%."""
        told = [i for seed in range(20) for i in report({"/a": jitter(
            np.concatenate([every(10, 100), every(7.4, 100, 100), every(10, 100, 200)]), 5, seed)}).issues if "actual_hz" in i.details]
        assert told and all(i.details["actual_hz"] <= 0.751 * i.details["expected_hz"] for i in told)

    @pytest.mark.parametrize("ms", [0.3, 1, 1.5])
    def test_jitter_alone_is_neither(self, ms):
        for seed in range(5):
            th = report({"/a": jitter(every(100, 120), ms, seed)}).topic_scores["/a"]
            assert th.score == 100 and (ms > 1 or not th.issues), th.issues
            assert all("a single missing one may not show" in i.message for i in th.issues)

    @pytest.mark.parametrize("held, every_ns", [(5, 10_000), (80, 10_000), (150, 5_000_000), (300, 2_000_000)],
                             ids=["5 at once", "80 at once", "150 at twice the rate", "300 at five times"])
    def test_messages_that_came_late_are_neither_missing_nor_a_rise(self, held, every_ns):
        """Would catch: a queue that empties over 0.6 s called a faster rate, or 75 messages missing."""
        t = every(100, 30)
        t[1000:1000 + held] = t[1000 + held] - np.arange(held, 0, -1) * every_ns
        th = report({"/a": np.sort(t)}).topic_scores["/a"]
        assert not any("rose" in i.message for i in th.issues) and th.score == (100 if held == 5 else 99)
        assert th.results[1].details["missing"] == 0
        assert held == 5 or "none missing: the messages came late" in th.issues[0].message

    def test_a_queue_is_no_rise_wherever_a_block_ends(self):
        """Would catch: the silence before a queue empties forgotten when it is the last interval of a block."""
        for at in range(1000, 1128):
            t = every(100, 20)
            t[at:at + 80] = t[at + 80] - np.arange(80, 0, -1) * 7_000_000
            assert not any("rose" in i.message for i in in_blocks(t).issues), at

    def test_is_the_same_wherever_a_block_ends(self):
        """Would catch: the messages of a stretch that ends with a block counted up to the block before."""
        for n in range(500, 628):
            t = np.concatenate([every(30, 20), every(60, n / 60, 20), every(30, 20, 20 + n / 60)])
            assert in_blocks(t) == in_one_go(t), n

    @pytest.mark.parametrize("n, rises", [(80, False), (120, True)])
    def test_a_short_burst_is_not_one(self, n, rises):
        """Half a second is the least, as for a drop: HealthConfig.rate_drop_window_ms."""
        t = np.concatenate([every(100, 20), every(200, n / 200, 20), every(100, 20, 20 + n / 200)])
        assert any("rose" in i.message for i in report({"/a": t}).issues) is rises

    @pytest.mark.parametrize("n, rises", [(8, False), (16, True)])
    def test_a_few_messages_are_not_one(self, n, rises):
        t = np.concatenate([every(1, 60), every(n, 1, 60), every(1, 60, 61)])
        assert any("rose" in i.message for i in report({"/a": t}).issues) is rises

    @pytest.mark.parametrize("extra, hz", [(1, 200), (3, 133)], ids=["each", "one in three"])
    def test_a_second_message_close_to_the_first(self, extra, hz):
        """Would catch: 1,000 or 333 messages too many in 10 s, without a word."""
        t = every(100, 60)
        r = report({"/a": np.sort(np.concatenate([t, t[2000:3000:extra] + 800_000]))})
        (rose,) = r.warnings
        rate, usual, sec, at = map(float, re.fullmatch(
            r"Message rate rose to ([\d.]+)Hz \(usually ~([\d.]+)Hz\) for ([\d.]+)s at ([\d.]+)s", rose.message).groups())
        assert (rate, usual, sec, at) == pytest.approx((hz, 100, 10, 20), rel=0.02) and not r.errors

    def test_the_one_line_has_both_the_drop_and_the_rise(self):
        t = np.concatenate([every(50, 30), every(20, 5, 30), every(50, 20, 35), every(100, 5, 55), every(50, 20, 60)])
        (line,) = report({"/a": t}).issues_by_check()
        assert line.message.startswith("The rate dropped to 20") and "; Message rate rose to 100" in line.message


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
        assert issue.severity is Severity.WARNING and issue.message == (
            "header.stamp stood still for 5.0s at 10.00s while 500 messages came")
        assert issue.start_time_ns == T0 + 10 * SEC
        assert "sent its last reading again and again" in r.recommendations[0]

    @pytest.mark.parametrize("n, sec, hz, stands", [
        (2000, 10, 100, True),   # from 20 s to the end of the bag
        (2890, 1.09, 100, True), (2905, 0.94, 100, False),   # a second
        (289, 1.0, 10, True), (291, 0.8, 10, False),         # 11 messages, and 9 of them
        (89, 9.0, 1, True), (90, 8.0, 1, False),
    ])
    def test_to_the_end_and_the_shortest_that_counts(self, tmp_path, n, sec, hz, stands):
        """Would catch: a driver that hangs for good, which no later stamp ends; or nine messages called a fault."""
        t = every(hz, {100: 30, 10: 30, 1: 99}[hz])
        stamps = t.copy()
        stamps[n:] = stamps[n]
        found_ = [i.message for i in stamped(t, stamps, tmp_path).issues if "stood still" in i.message]
        assert len(found_) == stands, found_
        assert not stands or f"for {sec:.1f}s" in found_[0]

    def test_that_stand_still_wherever_a_block_ends(self):
        """Would catch: two readings of 0.8 s each, on both sides of a block's end, taken for one."""
        for end in range(1000, 1128):
            stamps = self.T.copy()
            stamps[end - 80:end], stamps[end:end + 80] = stamps[end - 80], stamps[end]
            assert in_blocks(self.T, stamps).issues == [], end
            stamps[end - 80:end + 80] = stamps[end]
            (issue,) = in_blocks(self.T, stamps).issues
            assert issue.details["messages"] == 160, end

    @pytest.mark.parametrize("unset, severity", [(1500, Severity.WARNING), (30, Severity.WARNING), (29, Severity.INFO), (1, Severity.INFO)])
    def test_that_are_missing_on_some_messages(self, tmp_path, unset, severity):
        """Would catch: half of a camera's stamps at 0, and a report without a word."""
        stamps = self.T.copy()
        stamps[np.linspace(5, 2990, unset).astype(int)] = 0
        r = stamped(self.T, stamps, tmp_path)
        (issue,) = r.issues
        assert (issue.severity, r.topic_scores["/a"].score) == (severity, 100 if severity is Severity.INFO else 99)
        assert issue.message == f"header.stamp is not set (0) on {unset:,} of 3,000 messages"

    def test_one_that_stands_still_is_no_other_clock(self, tmp_path):
        """Would catch: two readings of one fault, the second wrong: "its clock is another one"."""
        r = stamped(self.T, np.full(3000, T0), tmp_path)
        assert [i.message for i in r.issues] == ["header.stamp stood still for 30.0s at 0.00s while 3,000 messages came"]

    def test_the_one_line_has_all_three_faults(self, tmp_path):
        """Would catch: a log time that steps back hiding the stamp that stood still, or named with its numbers."""
        t, stamps = self.T.copy(), self.T.copy()
        stamps[1000:1500], stamps[2000:2100] = stamps[1000], 0
        t[500] -= SEC // 5
        rows = [("/a", int(a), int(b)) for a, b in zip(t, stamps)]
        r = BagFrame(write_bag(tmp_path / "b.mcap", rows, stamped={"/a"})).health_report()
        (line,) = [i for i in r.issues_by_check() if i.check_name == "timestamp_ordering"]
        assert line.message.startswith("Log time jumped backwards once, by 190.0ms at 4.99s")
        assert "; header.stamp stood still for 5.0s" in line.message and "; header.stamp is not set (0) on 100 of" in line.message

    @pytest.mark.parametrize("stamps, told", [
        (np.zeros(3000, np.int64), "header.stamp is never set (0): /a"),
        (T - 90 * SEC, "header.stamp is a second or more off the log time: another computer's clock, or a node "
                       "that gives its output the time of its input: /a (90.0s behind)"),
        (T + 4 * SEC, "header.stamp is a second or more off the log time: another computer's clock, or a node "
                      "that gives its output the time of its input: /a (4.0s ahead)"),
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


def test_the_agent_names_the_topic_it_was_asked_about(tmp_path):
    """Would catch: "/n0 (2) ... and 3 more" as the answer to a question about /n12."""
    bag = write_bag(tmp_path / "b.mcap", sorted(
        [("/a", x, None) for x in every(10, 30).tolist()]
        + [(f"/n{i:02}", x, None) for i in range(13) for x in every(1, 2, i / 100).tolist()], key=lambda r: r[1]))
    for _ in ("worked out", "from the cache"):
        got = tools.call("health_check", {"bag": str(bag), "topics": ["/n12"]})
        assert [i["message"].partition(": ")[2] for i in got["issues"]] == ["/n12 (2)"]
        assert "/n00 (2)" in tools.call("health_check", {"bag": str(bag)})["issues"][0]["message"]
        assert tools.call("health_check", {"bag": str(bag), "topics": ["/a"]})["issues"] == []
