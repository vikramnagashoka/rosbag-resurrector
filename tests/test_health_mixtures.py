"""Topics that several nodes publish on, each at its own rate and some with many messages at a time,
as on ``/tf``: health finds nothing in them, and the silence when one is cut into them.
"""

from __future__ import annotations

import numpy as np
import pytest

from resurrector.ingest.health_check import Severity
from resurrector.ingest.pace import Tally
from tests.test_health_count import batches, tracked
from tests.test_health_detection import SEC, T0, every, report, silent
from tests.test_health_loss import jitter
from tests.test_health_patterns import mixed, one, severities, warned
from tests.test_health_truth import some_stalls, stalled

SEEDS = range(4)
# Of each node: how many times a second it sends, how many messages, and how many ms from one to the next.
NODES = [
    ((30, 1, 0), (2, 100, 0.007)),
    ((20, 1, 0), (1, 30, 0.012)),
    ((30, 1, 0), (1, 100, 0.46)),
    ((15, 1, 0), (1, 100, 3)),
    ((15, 1, 0), (1, 100, 5)),
    ((7, 1, 0), (1, 100, 7)),
    ((3, 1, 0), (1, 20, 30)),
    ((7, 1, 0), (0.5, 40, 15)),
    ((3, 1, 0), (5, 20, 2)),
    ((7, 1, 0), (10, 20, 2)),
    ((2, 1, 0), (20, 10, 0.02)),
    ((5, 30, 0.27), (2, 10, 0.006)),
    ((2, 1, 0), (2, 1, 0), (20, 3, 0.01), (10, 30, 0.09)),
    ((10, 1, 0), (2, 1, 0), (1, 30, 0.006), (5, 30, 0.22)),
    ((1, 1, 0), (100, 1, 0), (20, 30, 0.8), (1, 10, 0.04)),
    ((10, 1, 0), (1, 30, 0.24), (2, 64, 3.1)),
    ((1, 1, 0), (10, 100, 0.001), (50, 10, 0.002)),
]


def topic(nodes, seed: int, sec: float = 60) -> np.ndarray:
    rng = np.random.default_rng(seed)
    return np.sort(np.concatenate([
        batches(hz, k, 100 * seed + i, ms / 1e3, sec) if k > 1 else
        jitter(every(hz, sec, rng.random() / hz), min(3, 20 / hz), 100 * seed + i) for i, (hz, k, ms) in enumerate(nodes)]))


@pytest.mark.parametrize("nodes", NODES, ids=str)
def test_of_nodes_that_all_work_nothing_is_missing(nodes):
    """Would catch: "Message rate dropped for 57579ms" in a minute of a 20 Hz node and one that sends 30
    messages every second, score 86; and ERROR, half of the messages missing, for other such pairs."""
    for seed in SEEDS:
        th = one(topic(nodes, seed))
        assert th.score == 100 and not warned(th), (seed, th.issues)


@pytest.mark.parametrize("nodes", NODES, ids=str)
def test_a_silence_of_them_all_is_an_error(nodes):
    for seed in SEEDS:
        th = one(silent(topic(nodes, seed), 20, 28))
        assert Severity.ERROR in severities(th) and th.score < 95, (seed, th.score, th.issues)


def test_a_rate_that_goes_up_and_down_is_one_warning():
    """Would catch: 59 rate drops in a minute, a line for each, score 75: 100 messages take most of a second."""
    for seed in range(8):
        th = one(topic([(1, 100, 0.92), (10, 1, 0), (50, 1, 0)], seed))
        about = [i.message for i in warned(th) if "rate" in i.message]
        assert th.score == 99 and len(about) == 1 and "back 5" in about[0], (seed, th.score, th.issues)


@pytest.mark.parametrize("seed", range(6))
def test_what_stalls_took_from_slow_nodes_is_counted(seed):
    """Would catch: 33 of 77 lost messages counted, and a slower rate made up for the others."""
    t = mixed((10, 5), seed, 1, 60)
    left = stalled(t, some_stalls(seed, 0.2, 0.4, 60), lost=True)
    lost, th = len(t) - len(left), one(left)
    [gaps] = [c.details for c in th.results if c.check_name == "time_gaps"]
    assert abs(gaps["missing"] - lost) <= 4 + 0.3 * lost, (gaps["missing"], lost, th.issues)


def bursts(rate: float, low: int, high: int, ms: float, seed: int, sec: float = 300) -> np.ndarray:
    """``low`` to ``high`` messages, ``ms`` apart, at random times, ``rate`` times a second on average."""
    rng = np.random.default_rng(seed)
    at = np.cumsum(rng.exponential(1 / rate, int(2 * rate * sec)))
    t = np.sort(np.concatenate([a + np.arange(k) * ms / 1e3 for a, k in zip(at, rng.integers(low, high + 1, len(at)))]))
    return T0 + (t[t < sec] * SEC).astype(np.int64)


@pytest.mark.parametrize("rate", [1, 3])
@pytest.mark.parametrize("ms", [0.2, 1, 5])
def test_bursts_at_random_times_are_no_error(rate, ms):
    """Would catch: "Gap of 4210ms detected", ERROR, for a topic that sends when something happens."""
    for seed in SEEDS:
        t = bursts(rate, 2, 10, ms, seed)
        th = report({"/a": t, "/imu": every(100, 300)}, sec=300).topic_scores["/a"]
        assert Severity.ERROR not in severities(th) and th.score >= 90, (seed, th.score, th.issues)


def switched(hz: float, on: float, off: float, seed: int, start: float = 0.0) -> np.ndarray:
    """A sensor that sends for ``on`` seconds, and then not for ``off``."""
    t = jitter(every(hz, 60), 0.3, seed)
    return t[((t - T0) / SEC - start) % (on + off) < on]


@pytest.mark.parametrize("on, off", [(1.5, 0.5), (1.7, 0.3), (4.5, 0.5), (0.85, 0.15)])
@pytest.mark.parametrize("other", [{"start": 0.5}, {"longer": 1.07}], ids=str)
def test_two_topics_that_pause_out_of_step(on, off, other):
    """Would catch: a quarter of both topics missing, score 75, as if the recorder had stalled for both."""
    k = other.get("longer", 1)
    r = report({"/a": switched(100, on, off, 1), "/b": switched(50, on * k, off * k, 3, other.get("start", 0) * (on + off))})
    for th in r.topic_scores.values():
        assert Severity.ERROR not in severities(th) and th.score == 99, (th.score, th.issues)


@pytest.mark.parametrize("n", [100, 600, 1500])
def test_silences_are_counted_however_many_they_are(n):
    """Would catch: 30,502 messages missing of 48,229 lost, as only the 512 longest silences are kept."""
    sec = 4 * n + 10
    t = topic([(50, 1, 0), (30, 1, 0)], 1, sec)
    at = (t - T0) / SEC
    left = t[~((at % 4 > 2) & (at % 4 < 2.4 + 0.1 * np.sin(np.floor(at / 4) * 7)))]
    th = report({"/a": left, "/imu": every(100, sec)}, sec=sec).topic_scores["/a"]
    [gaps] = [c.details for c in th.results if c.check_name == "time_gaps"]
    lost = len(t) - len(left)
    assert abs(gaps["missing"] - lost) <= 0.05 * lost and abs(gaps["gaps"] - n) <= 0.02 * n, (gaps, lost)


@pytest.mark.parametrize("hz, low, high, dwell", [(30, 1, 4, 3), (30, 4, 8, 3), (10, 4, 8, 5), (10, 8, 20, 1), (30, 5, 9, 0.2)])
def test_a_message_for_each_object_in_view_is_no_loss(hz, low, high, dwell):
    """Would catch: "either 26% of the messages were lost" of a tracker, whose objects come and go."""
    for seed in range(12):
        th = one(tracked(hz, low, high, seed, dwell))
        assert not [i for i in th.issues if "either" in i.message], (seed, th.issues)
        assert dwell >= 1 or th.score == 100, (seed, th.issues)


@pytest.mark.parametrize("hz", [30, 50])
@pytest.mark.parametrize("ms", [0.05, 0.5])
def test_one_that_stops_halfway_is_an_error(hz, ms):
    """Would catch: score 97 with 47% of the messages missing: the 66 ms from one message of the other node to
    the next were no silence, and no time either."""
    for stop in (T0 + 31 * SEC, T0 + 35 * SEC):
        t, other = topic([(hz, 10, ms), (15, 1, 0)], 0), topic([(15, 1, 0)], 0)
        left = np.sort(np.concatenate([t[t < stop], other[other >= stop]]))
        th = one(left)
        assert Severity.ERROR in severities(th) and abs(th.score - 100 * len(left) / len(t)) <= 2, (th.score, th.issues)


@pytest.mark.parametrize("seed", SEEDS)
def test_a_stall_that_lost_its_messages_before_one_that_did_not(seed):
    """Would catch: the late messages of the second one taken for those of the first, none missing."""
    t = topic([(50, 1, 0), (30, 1, 0)], seed)
    left = stalled(stalled(t, [(20, 2)], lost=True), [(24, 2)])
    [gaps] = [c.details for c in one(left).results if c.check_name == "time_gaps"]
    assert abs(gaps["missing"] - 160) <= 10, gaps


@pytest.mark.parametrize("seed", SEEDS)
def test_one_of_two_nodes_that_stops_took_its_share(seed):
    """Would catch: a score that depends on how the loss is told, such as 80 for a third of the messages."""
    both, other = topic([(3, 1, 0), (1, 100, 5)], seed), topic([(3, 1, 0)], seed)
    stop = T0 + 40 * SEC
    t = np.sort(np.concatenate([both[both < stop], other[other >= stop]]))
    lost = 100 * (1 - len(t) / len(both))
    th = one(t)
    assert Severity.ERROR in severities(th) and abs(th.score - (100 - lost)) <= 4, (th.score, lost, th.issues)


def test_a_queue_that_comes_in_two_blocks_is_one():
    """Would catch: 50 of 100 late messages missing, if the reader's block ended in the middle of the queue."""
    t = jitter(every(100, 30), 0.3, 1)
    at = np.searchsorted(t, T0 + 18 * SEC)  # after enough of them to be looked at
    t[at:at + 100] = T0 + 19 * SEC - 12_000_000 + np.arange(100) * 100_000
    whole = Tally()
    whole.add(t, final=True)
    for cut in range(at - 3, at + 110, 7):
        parts = Tally()
        parts.add(t[:cut])
        parts.add(t[cut:], final=True)
        assert np.allclose(np.sort(parts.longest, axis=0), np.sort(whole.longest, axis=0)), cut


def test_short_stalls_all_the_way_through():
    """Would catch: IndexError, "index 0 is out of bounds", as none of a topic's silences was as long as its usual one."""
    for seed in range(3):
        t = jitter(every(100, 600), 2.5, seed)
        assert Severity.ERROR not in severities(one(stalled(t, some_stalls(seed, 1, 0.1, 600)), 600))
