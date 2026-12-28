"""Topics with few messages, as in a short recording or a slice: several slow nodes, batches, a node that dies, a
faster rate. Under 40 intervals say little about how several nodes send, and were judged as those of one."""

from __future__ import annotations

import numpy as np
import pytest

from resurrector.core.bag_frame import BagFrame
from resurrector.core.qc import run_qc
from resurrector.ingest.health_check import Severity
from tests.test_health_detection import SEC, T0, every, found, report, write_bag
from tests.test_health_loss import jitter
from tests.test_health_patterns import one, severities, warned


def slow_nodes(k: int, sec: float, seed: int) -> list[np.ndarray]:
    """``k`` nodes that send once a second, each from when it started."""
    rng = np.random.default_rng(seed)
    return [jitter(every(1, sec, 0.01 + 0.98 * rng.random()), 3, 10 * seed + i) for i in range(k)]


def recorded(path, nodes: list[np.ndarray], sec: float):
    """A bag of ``/diagnostics`` by these nodes, and an IMU."""
    rows = sorted([(int(t), "/diagnostics", i) for i, times in enumerate(nodes) for t in times]
                  + [(int(t), "/imu", 0) for t in every(100, sec)])
    return write_bag(path, [(topic, t, None) for t, topic, _ in rows], channels={"/diagnostics": [i for _, _, i in rows]})


class TestSlowNodes:
    @pytest.mark.parametrize("k", [2, 3, 4])
    @pytest.mark.parametrize("sec", [5, 10, 15])
    def test_a_short_recording_of_them_is_healthy(self, tmp_path, k, sec):
        """Would catch: "missing" messages, an ERROR and exit code 1 of `qc --fail-on-error` for 37 of 180 healthy bags."""
        for seed in range(6):
            bag = recorded(tmp_path / f"{seed}.mcap", slow_nodes(k, sec, seed), sec)
            th = BagFrame(bag).health_report().topic_scores["/diagnostics"]
            assert not warned(th) and th.score == 100, (seed, th.issues)
        assert not run_qc([tmp_path]).n_errors

    @pytest.mark.parametrize("k", [2, 3, 5])
    @pytest.mark.parametrize("sec", [5, 10, 15, 30])
    def test_a_recording_that_doesnt_say_how_many_there_are_has_no_errors(self, k, sec):
        for seed in range(20):
            th = one(np.sort(np.concatenate(slow_nodes(k, sec, seed))), sec)
            assert Severity.ERROR not in severities(th) and th.score >= 99, (seed, th.issues)

    @pytest.mark.parametrize("hz, k", [(1, 2), (1, 3), (1, 5), (0.5, 2), (2, 2), (5, 2)])
    def test_that_send_several_at_a_time_have_no_errors(self, hz, k):
        """Would catch: ERROR for 17 of 20 healthy topics of one node with several diagnostic tasks."""
        for sec in (s for s in (5, 10, 15, 20, 30) if 10 <= hz * s * k <= 80):
            for seed in range(10):
                rng = np.random.default_rng(seed)
                at = jitter(every(hz, sec, 0.01 + 0.95 * rng.random() / hz), 2, seed)
                th = one((at[:, None] + np.arange(k) * rng.integers(500_000, 4_000_000, (len(at), 1))).ravel(), sec)
                assert Severity.ERROR not in severities(th) and th.score >= 99, (sec, seed, th.issues)


@pytest.mark.parametrize("fast, slow", [(20, 1), (10, 2), (25, 5), (30, 10), (50, 10)])
@pytest.mark.parametrize("sec", [10, 20, 30])
def test_the_main_node_of_a_topic_that_dies_is_told(fast, slow, sec):
    """Would catch: 100 and a note about events, for /tf whose 10 Hz node died halfway."""
    for seed in range(8):
        rng = np.random.default_rng(seed)
        a, b = (jitter(every(hz, sec, 0.9 * rng.random() / hz), 1, 10 * seed + i) for i, hz in enumerate((fast, slow)))
        ref = every(10, sec)
        healthy = report({"/tf": np.sort(np.concatenate([a, b])), "/ref": ref}, sec=sec).topic_scores["/tf"]
        dead = report({"/tf": np.sort(np.concatenate([a[a < T0 + sec * SEC // 2], b])), "/ref": ref}, sec=sec).topic_scores["/tf"]
        assert healthy.score >= 99 and Severity.ERROR not in severities(healthy), (seed, healthy.issues)
        assert warned(dead) and dead.score <= 80, (seed, dead.score, dead.issues)


@pytest.mark.parametrize("hz, sec", [(5, 60), (10, 30)])
@pytest.mark.parametrize("times", [1.4, 1.5, 1.7])
def test_a_rate_that_rises_for_a_third_of_the_time_is_told(hz, sec, times):
    """Would catch: "Messages don't come at a steady rate" for a topic that has two."""
    for seed in range(6):
        third = sec / 3
        t = jitter(np.concatenate([every(hz, third), every(hz * times, third, third), every(hz, third, 2 * third)]), 4, seed)
        rose = [i for i in found(one(t, sec), "message_rate_stability") if "rose to" in i.message]
        assert rose, (seed, one(t, sec).issues)


def test_the_rate_of_two_nodes_is_that_from_before_one_died():
    """Would catch: "rose to 11.0Hz (usually ~1.0Hz)" of a topic whose 10 Hz node died halfway."""
    for seed in range(6):
        a, b = jitter(every(10, 30), 2, seed), jitter(every(1, 60, 0.05), 2, seed + 9)
        said = [i.message for i in found(one(np.sort(np.concatenate([a, b]))), "message_rate_stability")]
        assert any("dropped to 1." in m and "(expected ~11." in m for m in said), said


def test_a_silence_of_two_slow_nodes_is_told():
    """Would catch: "Messages don't come at a steady rate" and 100 for 17 of 40 topics silent for 5 s of 15."""
    told = 0
    for seed in range(40):
        t = np.sort(np.concatenate(slow_nodes(2, 15, seed)))
        told += bool(warned(one(t[(t < T0 + 5 * SEC) | (t > T0 + 10 * SEC)], 15)))
    assert told >= 32


@pytest.mark.parametrize("on, off, times", [(2, 8, 3), (0.6, 20, 2), (1.5, 6, 4)])
def test_a_sensor_that_cuts_out_isnt_events(on, off, times):
    """Would catch: "Messages come in 3 bursts of about 20" and 100 for a 10 Hz sensor silent 80% of the time."""
    t = np.concatenate([every(10, on, k * (on + off)) for k in range(times)])
    th = one(t, times * (on + off))
    assert Severity.ERROR in severities(th) and th.score < 50, th.issues


@pytest.mark.parametrize("starts", [(3.7, 7.7, 16, 19.5, 23.7), (2, 9, 20)])
def test_a_few_contacts_are_events(starts):
    """Would catch: ERROR and a score of 1 for 5 contacts of 5 messages each."""
    th = one(np.concatenate([every(10, 0.5, at) for at in starts]), 25)
    assert th.score == 100 and f"Messages come in {len(starts)} bursts of about 5" in th.issues[0].message
