"""The one-pass health check against the bulk one, and its memory.

``bf.health_report()`` feeds messages to ``TopicHealthState`` one at a time
and judges them a block at a time; ``HealthChecker.run_all_checks`` judges a
topic's whole timestamp list at once. Same code, different cuts, so the
reports must be equal: same scores, same issues, same numbers. (``header.stamp``
is only checked on a bag, so the bulk report of a stamped bag lacks that.)
"""

from __future__ import annotations

import numpy as np
import pytest

from resurrector.core.bag_frame import BagFrame
from resurrector.demo.sample_bag import generate_test_suite
from resurrector.ingest.health_check import (
    BLOCK_MESSAGES, EXACT_MESSAGES, MAX_INLINE_ISSUES, HealthChecker, HealthConfig,
    TopicHealthState, update_state,
)
from resurrector.ingest.parser import parse_bag

T0 = 1_700_000_000_000_000_000


def bulk_report(bag_path):
    parser = parse_bag(bag_path)
    metadata = parser.get_metadata()
    times: dict[str, list[int]] = {t.name: [] for t in metadata.topics}
    sizes: dict[str, list[int]] = {t.name: [] for t in metadata.topics}
    for topic, t, size, _ in parser.iter_timing():
        times[topic].append(t)
        sizes[topic].append(size)
    return HealthChecker().run_all_checks(times, sizes, metadata.start_time_ns, metadata.end_time_ns)


@pytest.fixture(scope="module")
def suite(tmp_path_factory):
    return generate_test_suite(tmp_path_factory.mktemp("suite"))


@pytest.mark.parametrize("name", ["healthy", "dropped", "gap", "ooo", "partial", "short"])
def test_bag_and_bulk_reports_are_equal(suite, name):
    """Would catch: the two paths scoring the same bag 97 and 88 (/imu/data has
    2,000 messages, so it spans several blocks)."""
    streamed, bulk = BagFrame(suite[name]).health_report(), bulk_report(suite[name])
    issues = [i for i in streamed.issues if "header.stamp" not in i.message]
    assert issues == bulk.issues
    assert streamed.score == bulk.score
    assert {t: h.score for t, h in streamed.topic_scores.items()} == {
        t: h.score for t, h in bulk.topic_scores.items()}
    assert [r for r in streamed.recommendations] == bulk.recommendations


def damaged(rng: np.random.Generator) -> np.ndarray:
    """A topic's times with drops, holes, slow stretches and flushed queues."""
    period, n = rng.choice([1e6, 5e6, 1e7, 1e8]), int(rng.integers(1500, 5000))
    t = np.arange(n) * period + rng.normal(0, period * rng.choice([0, 0.02, 0.1, 0.2]), n)
    keep = rng.random(n) > rng.choice([0, 0.001, 0.02, 0.1])
    for at in rng.integers(0, n, int(rng.integers(0, 5))):
        keep[at:at + int(rng.integers(2, 300))] = False
    for at in rng.integers(0, n, int(rng.integers(0, 4))):
        slow = np.arange(at, min(at + int(rng.integers(5, 900)), n))
        keep[slow] &= slow % int(rng.integers(2, 5)) == 0
    t = t[keep]
    for at in rng.integers(0, len(t) - 70, int(rng.integers(0, 5))):
        held = int(rng.integers(2, 60))
        t[at:at + held] = t[at + held] - np.arange(held, 0, -1) * 1e4
    return np.sort(t).astype(np.int64) + T0


def test_a_size_step_between_two_blocks():
    """Would catch: a changed camera setting taken for JPEGs drifting with the
    scene, because no two messages of one block differ."""
    config, state = HealthConfig(), TopicHealthState()
    edge = EXACT_MESSAGES + BLOCK_MESSAGES
    for i in range(edge + 200):
        update_state(state, "/camera", T0 + i * 33_000_000, 150_000 if i < edge else 256_000, config)
    r = HealthChecker(config).run_streaming({"/camera": state}, T0, T0 + (edge + 199) * 33_000_000)
    assert [i.message[:33] for i in r.issues] == ["200 messages with abnormal size ("] and r.score < 100


@pytest.mark.parametrize("seed", range(60))
def test_block_edges_change_nothing(seed):
    """Would catch: a gap, a slow stretch or a flushed queue cut in two, lost or
    counted twice where one block of messages ends and the next begins."""
    rng = np.random.default_rng(seed)
    t = damaged(rng)
    sizes = np.where(rng.random(len(t)) < 0.01, 1000, 100)
    config = HealthConfig(
        gap_multiplier=float(rng.choice([1.5, 2, 3, 6])),
        rate_drop_window_ms=float(rng.choice([50, 500])),
        rate_drop_threshold=float(rng.choice([0.1, 0.25, 0.5])),
    )
    first, last = int(t[0]), int(t[-1])
    bulk = HealthChecker(config).run_all_checks({"/a": t}, {"/a": sizes}, first, last)
    state = TopicHealthState(interval_ns=float(np.median(np.diff(t))), typical_size=100.0)
    for time, size in zip(t.tolist(), sizes.tolist()):
        update_state(state, "/a", time, size, config)
    assert HealthChecker(config).run_streaming({"/a": state}, first, last) == bulk


def test_state_stays_small_however_broken_the_topic():
    """Would catch: a per-message or per-issue list. 200,000 messages with a gap
    every 20, a swap every 50 and a stamp going back every 70."""
    config = HealthConfig()
    state = TopicHealthState()
    biggest = 0
    for i in range(200_000):
        t = T0 + (i + i // 20 * 5) * 1_000_000 * 5
        t -= 30_000_000 if i % 50 == 49 else 0
        update_state(state, "/a", t, 1000 if i % 90 == 0 else 100, config, None,
                     t - (10**9 if i % 70 == 0 else 0))
        if i % 97 == 0:
            biggest = max(biggest, len(state.times), len(state.sizes), len(state.stamps),
                          0 if state.pending is None else len(state.pending))
    assert biggest <= EXACT_MESSAGES
    assert len(state.times) <= BLOCK_MESSAGES and len(state.pending) <= 2 * BLOCK_MESSAGES
    for events in (state.gaps, state.drops, state.slow, state.log_back, state.stamp_back):
        assert len(events) <= MAX_INLINE_ISSUES
    th = HealthChecker(config).run_streaming({"/a": state}, T0, state.last_ts).topic_scores["/a"]
    assert state.gaps.count > 9_000 and state.log_back.count == 4_000  # counted all the same
    assert len(th.issues) <= 3 * (MAX_INLINE_ISSUES + 1)


def test_a_wide_rate_window_does_not_hold_the_topic_in_memory():
    """Would catch: rate_drop_window_ms set to an hour (to turn the check off)
    keeping every message of a slow stretch waiting for its end."""
    config = HealthConfig(rate_drop_window_ms=3_600_000)
    state = TopicHealthState(interval_ns=1e6, typical_size=100.0)
    biggest = 0
    for i in range(50_000):
        update_state(state, "/a", T0 + i * 1_400_000, 100, config)
        biggest = max(biggest, 0 if state.pending is None else len(state.pending))
    assert biggest <= 8192 + 2 * BLOCK_MESSAGES


def test_a_slow_stretch_of_a_fast_topic_is_found():
    """Would catch: that limit set below the window's worth of a 5 kHz topic."""
    t = np.arange(50_000) * 200_000 + T0
    t = np.delete(t, slice(20_001, 30_000, 2))
    state = TopicHealthState(interval_ns=2e5, typical_size=100.0)
    for time in t.tolist():
        update_state(state, "/a", time, 100, HealthConfig())
    r = HealthChecker().run_streaming({"/a": state}, int(t[0]), int(t[-1]))
    assert [i.message for i in r.issues] == [
        "Message rate dropped to 2500.0Hz (expected ~5000.0Hz) for 2000ms"]
