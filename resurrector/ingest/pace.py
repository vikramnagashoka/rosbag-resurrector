"""How a topic sends: what its messages are judged by.

:func:`pace_of` looks at runs of consecutive messages, taken from the whole
length of the recording, and says which of these a topic is:

- One steady sender. An interval of twice the usual one lost a message.
- One that sends several messages at a time. The same goes for its sends.
- Several nodes on one topic (``/tf``), or a sender with very uneven
  intervals. No interval says that a message is missing, but the count of
  messages in a second is as steady as ever: :class:`Counts` is judged.
- None of them: events, or a sender that lost most of its messages.

Runs are never joined: the interval between two of them isn't one, and a
pattern cut in the middle is no pattern.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from copy import copy
from dataclasses import dataclass, replace
from typing import NamedTuple

import numpy as np

# Log times further apart than this don't belong to one recording: the
# recorder's clock was wrong for part of it. 30 days.
FAR_NS = 30 * 86_400 * 10**9

# How many consecutive messages a run has, and how many runs a sample of a
# topic has, spread over its length. A topic with no more messages than both
# together is looked at whole.
RUN_MESSAGES = 128
RUNS = 16

# From this share of messages missing on, a topic whose intervals are whole
# multiples of a shorter one may have lost them, or publish now and then
# (see sent_every). With fewer missing, the typical interval is the shorter one.
_MOSTLY_LOST = 0.4
# Such intervals may be this far off, for this share of them: a sender whose
# times vary by up to a tenth of its interval. With 0.8 for the second, topics
# without such an interval pass too.
_OFF_BY, _FITTING = 0.25, 0.85

# With fewer intervals nothing shows but a steady sender.
FEW_INTERVALS = 40
# After how many messages a pattern of intervals may repeat.
_LONGEST_PATTERN = 32
# One steady sender has this many intervals near the usual one, or hardly any (_FEW)
# under half of it; and no more messages (_FEW again) than such intervals leave room for.
_MOST, _FEW = 0.8, 0.03
# How uneven the time that many messages take may be, for their count to be judged:
# 0 for a clock, 0.3 for one that loses 30% at random, 1 for events at random.
_STEADY = 0.35
# Up to this, messages come evenly in each of the parts that _unevenness_in_parts() finds: under 0.06 when the
# main one of two nodes stops, 0.2 and more in 99 of 100 for events at random. Where there is one part, twice that.
_EVEN = 0.1
# From this spread of its intervals on, a node may be one that sends when it is done with something.
_BUSY = 0.1
# Lost messages leave the count at least so uneven, as a share of what chance does on average.
_BY_CHANCE = 0.4


@dataclass(frozen=True)
class Pace:
    """What one topic's messages are judged by (see :func:`pace_of`)."""

    # The time between most messages, or sends. ``counted``: the longest the topic usually is silent.
    interval_ns: float = 0.0
    # Messages per interval: how many come at a time, or ``counted``, in the longest usual silence.
    each: float = 1.0
    # Messages closer than this were sent together.
    together_ns: float = 0.0
    # Every send has ``each`` messages: one with fewer lost some.
    whole: bool = False
    # The most messages that a send usually has, and how much their number varies: its spread as a share of ``each``.
    most: int = 0
    vary: float = 0.0
    # Judged by how many messages come, not by the interval between two.
    counted: bool = False
    # It looks as if the same messages of every so many are missing: (missing, of how many).
    in_turn: tuple[int, int] | None = None
    # The number that come at a time varies as if so many were sent and each was lost by chance: (sent, share lost).
    lost_of: tuple[int, float] | None = None
    # How much the intervals of one sender vary: their spread as a share of the usual one.
    uneven: float = 0.0
    # A long interval isn't made up for by the next, as it is with a timer: the node sends when it is done
    # with something, and that takes longer at times.
    when_done: bool = False
    # Neither the intervals of this sample are steady nor the count: that of the whole recording may be.
    unsure: bool = False
    # What sent_every() found: most messages are missing, or the topic publishes now and then.
    steps_ns: float | None = None


def as_runs(intervals: np.ndarray | Sequence[np.ndarray]) -> list[np.ndarray]:
    """Runs of intervals (ns) without those of a clock that was set. Of one long
    array, RUNS pieces of it, spread evenly. No run is much longer than RUN_MESSAGES,
    and none has messages that were held up: they came at the pace of a queue."""
    if isinstance(intervals, np.ndarray):
        d = intervals
        if len(d) <= RUNS * RUN_MESSAGES:
            intervals = [d]
        else:
            starts = np.linspace(0, len(d) - RUN_MESSAGES, RUNS).astype(np.int64)
            intervals = [d[i:i + RUN_MESSAGES] for i in starts]
    runs = []
    for run in intervals:
        d = np.asarray(run, dtype=np.float64)
        ok = (d >= 0) & (d <= FAR_NS)
        runs += [d] if ok.all() else [p[1:] if i else p for i, p in enumerate(np.split(d, np.flatnonzero(~ok)))]
    runs = [r for r in _not_held_up([r for r in runs if len(r)]) if len(r)]
    return [piece for r in runs for piece in np.array_split(r, max(1, len(r) // RUN_MESSAGES))]


def _not_held_up(runs: list[np.ndarray]) -> list[np.ndarray]:
    """The parts of these runs without each silence that was made up for: after it, about
    as many messages as didn't come came at more than twice the usual pace."""
    usual = _pace_of_eight(runs, 0.5)
    if not usual or sum(map(len, runs)) < 16:
        return runs
    # A run may begin in the middle of such a queue, without the silence before it.
    begins = [_queue(d, 0.7 * usual) if len(runs) >= 4 else 0 for d in runs]
    begins = [n if n >= RUN_MESSAGES // 4 else 0 for n in begins]
    if np.count_nonzero(begins) > len(runs) // 4:
        begins = [0] * len(runs)
    parts = []
    for k, (d, start) in enumerate(zip(runs, begins)):
        for i in np.flatnonzero(d >= 10 * usual).tolist():
            if i < start:
                continue
            n = _queue(d[i + 1:], usual)
            cut_off = i + 1 + n == len(d) and n >= RUN_MESSAGES // 4
            if not n or n * usual < 0.5 * d[i] and not cut_off or n * usual > 2 * d[i]:
                continue
            # Messages that always come in bursts, with silences between them, are no queue.
            others = [*runs[:k], d[:i], d[i + 1 + n:], *runs[k + 1:]]
            if d[i + 1:i + 1 + n].mean() < 0.6 * _pace_of_eight(others, 0.2):
                parts.append(d[start:i])
                start = i + 1 + n
        parts.append(d[start:])
    return parts


def _pace_of_eight(runs: list[np.ndarray], share: float) -> float:
    """The average interval of 8 messages in a row, of which ``share`` came faster."""
    found = [np.convolve(d, np.ones(8), "valid") for d in runs if len(d) >= 8]
    return float(np.quantile(np.concatenate(found), share)) / 8 if found else 0.0


def _queue(d: np.ndarray, usual: float) -> int:
    """How many messages at the start of ``d`` came at more than twice the usual pace."""
    n, took = np.arange(1, len(d) + 1), np.cumsum(d)
    fast = np.flatnonzero(took < 0.5 * usual * n)
    if not len(fast):
        return 0
    end = int(fast[-1]) + 1
    return int((usual * n[:end] - took[:end]).argmax()) + 1


def pace_of(intervals: np.ndarray | Sequence[np.ndarray], nodes: int = 0) -> Pace:
    """How the topic with these intervals between messages sends: one array of
    them in the order they came, or runs of them. ``nodes``: how many nodes
    published on the topic, by the recording; 0 if it doesn't say."""
    runs = as_runs(intervals)
    if not runs:
        return Pace()
    return _sent_together(runs) or _one_by_one(runs, nodes)


def _one_by_one(runs: list[np.ndarray], nodes: int = 0) -> Pace:
    """The pace of messages that come one at a time."""
    d = np.concatenate(runs)
    typical = typical_interval(d)
    few = len(d) < FEW_INTERVALS or typical <= 0
    pieces = _pieces(runs)
    middles = [float(np.median(p)) for p in pieces]
    own = np.concatenate([p / (m or np.inf) for p, m in zip(pieces, middles)])  # 1: like those around it
    near = (np.abs(own - 1) <= 0.25).mean()
    # How many messages came for each that such intervals leave room for.
    rooms = [len(p) * m / max(p.sum(), 1.0) for p, m in zip(pieces, middles)]
    room = float(np.median(rooms))
    repeats = 0 if few or near >= 0.9 else _repeats_after(runs)
    in_turn = _in_turn_of(runs, repeats, typical) if repeats else None if few else _empty_places(runs, typical)
    steps = None if repeats and not in_turn else _steps(d, typical)
    mean = float(np.median([r.mean() for r in runs if len(r) >= 16] or [d.mean()])) or float(d.mean())
    if steps and (steps > 1.1 * mean or not _lost_by_chance(runs, steps)):
        steps = None  # more came than were sent, or as evenly as those of several nodes
    if steps and steps >= 0.75 * typical:
        typical = steps  # with half of the messages lost, the usual interval lies a bit above the shortest
    uneven = min(_unevenness(d / typical), _unevenness(own)) if typical > 0 else 0.0
    # What takes time takes much longer now and then than it takes shorter: the longest quarter says how much.
    longer = float(np.log(max(1.0, np.quantile(own, 0.75)))) / 0.674
    if when_done := min(uneven, longer) >= _BUSY and not steps and _as_long_as_it_takes(_pieces(runs, 32)):
        uneven = max(uneven, longer)
    one = Pace(typical, uneven=uneven, when_done=when_done, steps_ns=steps)
    if few and typical > 0 and nodes != 1:
        # The intervals of one node are alike, or some times as long where messages are missing. But so can
        # those of two be, which then repeat.
        near = min(near, (np.abs(d / typical - 1) <= 0.25).mean())
        alone = near >= _MOST and room < 1 + _FEW or (
            not nodes and _whole_lengths(d, typical) and not _repeats_after(runs))
        return one if alone else replace(one, unsure=True, steps_ns=None if nodes else steps)
    if few or (steps and not in_turn):
        return one
    joined = _joined_by_another(runs, typical, uneven)
    if not in_turn and not joined:
        if near >= (0.9 if nodes > 1 or repeats else _MOST) and room < 1 + _FEW:
            return one  # now and then a message is late
        if not repeats and (_whole_lengths(d, typical) or (d < 0.5 * typical).mean() < _FEW
                            and _lost_by_chance(runs, typical)):
            if not (in_turn := _taken_evenly(runs, typical)):
                return one
    if _spread_of_counts(runs) > _STEADY:
        return replace(one, unsure=True)
    longest = float(min(np.quantile(d, 0.995), 1.5 * np.quantile(d, 0.97)))  # of few, the one an outage has isn't usual
    return Pace(longest, each=longest / mean, counted=True, in_turn=None if nodes > 1 else in_turn)


def _joined_by_another(runs: list[np.ndarray], typical: float, uneven: float) -> bool:
    """Whether another node was there for a part of the recording: more messages come in some of the runs
    than intervals of the usual length leave room for, and more than their own do: it isn't a faster rate."""
    of_usual, of_own = [], []
    for d in runs:
        if len(d) >= 64:
            # In every part of the run. Those of a queue come in one.
            room = float(np.median([len(q) / max(q.sum(), 1.0) for q in np.array_split(d, 4)]))
            of_usual.append(room * typical)
            of_own.append(room * float(np.median(d)))
    more = [own for usual, own in zip(of_usual, of_own) if usual > 1.05 + 0.2 * uneven]
    return len(more) >= max(2, 0.05 * len(of_own)) and np.mean(more) > 1.03 + 0.3 * uneven / len(more) ** 0.5


def _empty_places(runs: list[np.ndarray], typical: float) -> tuple[int, int] | None:
    """``(1, 4)`` when of every four places for a message the same one is always empty, whatever
    others are missing: two nodes at 10 and 5 Hz that lose some."""
    if not typical or not _whole_lengths(np.concatenate(runs), typical):
        return None
    found = []
    for d in runs:
        at = np.cumsum(np.maximum(1, np.round(d / typical))).astype(np.int64)
        if len(d) < 32:
            continue
        for of in range(3, 13):
            taken = np.bincount(at % of, minlength=of) * of / (at[-1] + 1)
            empty = taken < 0.1
            if empty.any():
                if empty.mean() <= 0.5 and at[-1] >= 8 * of:
                    found.append((int(empty.sum()), of))
                    break
        else:
            found.append(None)
    most = max(set(found), key=found.count, default=None)
    return most if found.count(most) >= 0.6 * len(found) else None


def _taken_evenly(runs: list[np.ndarray], typical: float) -> tuple[int, int] | None:
    """``(1, 4)`` when a quarter of the places for a message are empty, and far more evenly than chance leaves
    them, if not always the same one: 75 Hz on a clock that ticks every 10 ms, with times close to a tick."""
    evenly, shares = [], []
    for d in runs:
        places = np.maximum(1, np.round(d / typical))
        if len(d) < 64:
            continue
        shares.append(1 - 1 / float(places.mean()))
        # Of a slower clock, any number of messages takes the same number of ticks, or one more.
        evenly.append(np.convolve(places, np.ones(16), "valid").var())
    share = float(np.median(shares)) if len(shares) >= max(2, len(runs) // 2) else 0.0
    if share < 0.05 or np.median(evenly) > 0.27:
        return None
    return min(((max(1, round(share * of)), of) for of in range(2, 21)), key=lambda f: (round(abs(f[0] / f[1] - share), 2), f[1]))


def _pieces(runs: list[np.ndarray], at_least: int = 8) -> list[np.ndarray]:
    """Up to 32 intervals in a row, each piece with a rate of its own: a sender may change it."""
    k = min(32, max(at_least, sum(map(len, runs)) // 16))
    return [piece for d in runs for piece in np.split(d, range(k, len(d) - k // 2 + 1, k))]


def _whole_lengths(d: np.ndarray, typical: float) -> bool:
    """Whether the intervals are ``typical`` or multiples of it: those of one sender with loss."""
    fits = np.maximum(1, np.round(d / typical))
    return bool((np.abs(d - fits * typical) <= _OFF_BY * typical).mean() >= 0.95)


def _unevenness(d: np.ndarray) -> float:
    """The spread of intervals, given as shares of the usual one, from those shorter than that: loss
    only makes some longer."""
    shorter = 1 - d[(d < 1) & (d > 0)]
    return min(1.0, 1.48 * float(np.median(shorter))) if len(shorter) >= 0.1 * len(d) else 0.0


def _as_long_as_it_takes(pieces: list[np.ndarray]) -> bool:
    """Whether each interval is as long as it is, whatever the one before was. After a longer one, a timer's is
    shorter: whatever holds up its messages, the correlation of the two is -0.5, and nearer to 0 where one delay is like
    the next. But eight of them together are about as long as any other eight, and those of a computation vary more."""
    follows, grows, pairs = [], [], 0
    for d in pieces:
        own = d / (np.median(d) or np.inf)
        usual = (own > 0.5) & (own < 1.6)  # no message is missing, or is another node's in between
        both = usual[1:] & usual[:-1]
        if not both.any():
            continue
        pairs += int(both.sum())
        x = own - own[usual].mean()
        if squares := float((x[1:] ** 2 + x[:-1] ** 2)[both].sum()) / 2:
            follows.append(float((x[1:] * x[:-1])[both].sum()) / squares)
        off = own - np.round(own)  # so that one is none where a message is missing, or another node's in between
        if len(d) >= 17 and (one := np.abs(off - np.median(off)).mean()):
            of_eight = np.convolve(off, np.ones(8), "valid")
            grows.append(np.abs(of_eight - np.median(of_eight)).mean() / one)
    # With many messages missing, the usual intervals are too few to tell.
    if not follows or pairs < max(32, 0.6 * sum(len(d) - 1 for d in pieces)):
        return False
    # Of the middle piece: where the rate changes, the intervals before and after are like the ones next to them.
    like_one = np.median(follows) / 0.25 + 1
    if len(grows) >= 8:
        like_one += (np.median(grows) - 1.65) / 0.6
    return bool(like_one > 0)


def _spread_of_counts(runs: list[np.ndarray]) -> float:
    """How uneven the time is that 16 messages take, or 64 where the runs are
    long enough: 0 for a clock, 1 for events at random, more for bursts. The most
    uneven quarter of the runs is left out: a silence and the queue after it are in one."""
    found = []
    for k in (16, 64):
        spreads = []
        for d in runs:
            if len(d) < 1.5 * k:
                continue
            took = np.convolve(np.minimum(d, 8 * d.mean()), np.ones(k), "valid")
            spreads.append(took.var() / max(k * d.mean() ** 2, 1e-9))
        if spreads:
            # From overlapping stretches of one run it is too low: a run has room for few apart.
            room = np.mean([len(d) / k for d in runs if len(d) >= 1.5 * k])
            spreads = np.sort(spreads)[:max(1, (3 * len(spreads) + 3) // 4)]
            found.append(float(np.mean(spreads)) * room / max(room - 1, 0.5))
    return min(found, default=0.0)


def _lost_by_chance(runs: list[np.ndarray], sent_ns: float) -> bool:
    """Whether the number of messages is as uneven as chance leaves it when it takes some of those sent
    every ``sent_ns``: the time of 16 then varies by 16 times the share it takes. That of several nodes is even."""
    found = []
    for d in runs:
        m = len(d) // 16
        share = 1 - sent_ns / max(d.mean(), sent_ns)
        if m >= 3 and share >= 0.1:  # one that lost next to nothing says nothing
            spread = d[:16 * m].reshape(m, 16).sum(axis=1).var(ddof=1) / (16 * d.mean() ** 2)
            found.append((spread / share, spread * (m - 1), share * (m - 1), m - 1))
    if sum(f[3] for f in found) < 16:
        return True  # too few to tell
    # The most uneven quarter has the silences.
    kept = sorted(found)[:(3 * len(found) + 3) // 4]
    return sum(f[1] for f in kept) >= _BY_CHANCE * sum(f[2] for f in kept)


def _repeats_after(runs: list[np.ndarray]) -> int:
    """After how many messages the intervals repeat; 0 when they don't.

    Those of several nodes do, and those of a node that loses every fifth
    message. Those of one with uneven intervals don't.
    """
    alike, weight, n = np.zeros(_LONGEST_PATTERN + 1), np.zeros(_LONGEST_PATTERN + 1), 0
    for d in runs:
        lags = min(_LONGEST_PATTERN, len(d) // 4) + 1
        # A silence is no pattern, nor is a rate that changed: so not the intervals, but how
        # much each differs from the one before.
        x = np.diff(np.minimum(d, 3 * np.median(d)))
        size = 1 << int(len(x) + lags).bit_length()
        r = np.fft.irfft(np.abs(np.fft.rfft(x, size)) ** 2, size)[:lags]
        if r[0] <= 0:
            continue
        alike[:lags] += r / (len(x) - np.arange(lags)) * len(x) / r[0] * len(x)
        weight[:lags] += len(x)
        n += len(x)
    alike = (alike / np.maximum(weight, 1))[2:]
    if not n or alike.max() < 0.25 + min(0.55, 3.5 * n ** -0.5):
        return 0
    return int((alike >= 0.9 * alike.max()).argmax()) + 2


def _in_turn_of(runs: list[np.ndarray], n: int, typical: float) -> tuple[int, int] | None:
    """``(1, 4)`` when every fourth message is missing in most of the runs."""
    found = [_in_turn(d, n, typical) for d in runs if len(d) >= 4 * n]
    if not found:
        return None
    most = max(set(found), key=found.count)
    if most is None or found.count(most) < 0.5 * len(found):
        return None
    # Nodes that are nearly in step are a little off, and by as much in every round. What a sender's
    # uneven times add is gone from the average of all rounds.
    off, noise, rounds = [], [], []
    for d in runs:
        turns = d[:len(d) // n * n].reshape(-1, n)
        if len(turns) < 4:
            continue
        places = np.median(turns, axis=0)
        if not places.any():
            continue
        fits = np.maximum(1, np.round(places / (places.sum() / most[1])))
        if fits.sum() != most[1]:
            continue
        unit = places.sum() / most[1]
        first = max(range(n), key=lambda i: tuple(np.roll(fits, -i)))  # the runs begin anywhere in a round
        off.append(np.roll(places / unit - fits, -first))
        noise.append(float(np.median(np.abs(turns - places))) / unit)
        rounds.append(len(turns))
    if not off:
        return None
    apart = np.abs(np.average(off, axis=0, weights=rounds)).max()
    return most if apart <= 0.02 + 5 * np.average(noise, weights=rounds) * sum(rounds) ** -0.5 else None


def _in_turn(d: np.ndarray, n: int, typical: float) -> tuple[int, int] | None:
    """Whether intervals that repeat after ``n`` are each a whole number of the same one
    long, as when every fourth message is missing: how many are, of how many."""
    rounds = min(16, len(d) // n)
    turns = d[:len(d) // (n * rounds) * n * rounds].reshape(-1, rounds, n)
    places, noise = turns.mean(axis=1), turns.std(axis=1).mean(axis=1, keepdims=True)
    one = np.minimum(typical, places.min(axis=1, keepdims=True) * 1.2)
    one[one <= 0] = np.inf  # messages at the same time: no multiples of anything
    fits = np.maximum(1, np.round(places / one))
    unit = places.sum(axis=1, keepdims=True) / fits.sum(axis=1, keepdims=True)
    whole = (np.abs(places - fits * unit) <= 0.05 * unit + 2 * noise * rounds ** -0.5).all(axis=1)
    if whole.mean() < 0.5:
        return None
    of = int(np.median(fits[whole].sum(axis=1)))
    # Any intervals are multiples of one that is short enough.
    most_come = (whole & ((fits == 1).mean(axis=1) >= 0.6)).mean() >= 0.5
    return (of - n, of) if n < of <= 2 * n and (most_come or of <= 1.5 * n) else None


def _sent_together(runs: list[np.ndarray]) -> Pace | None:
    """The pace of the sends of a topic whose messages come several at a time."""
    d = np.concatenate(runs)
    if len(d) < FEW_INTERVALS:
        return None
    apart = float(np.quantile(d, 0.97))  # of the few longest, some are silences
    for _ in range(4):
        long = d > 0.4 * apart
        if not long.any():
            return None
        apart = typical_interval(d[long])
    if apart <= 0:
        return None
    long = d > 0.4 * apart
    short = d[~long]
    if len(short) < 0.2 * len(d) or (short <= 0.2 * apart).mean() < 0.95:
        return None
    between, sizes, too_long = [], [], 0
    for run in runs:
        starts = np.flatnonzero(run > 0.4 * apart)
        ends = np.concatenate([[-1], starts, [len(run)]])
        at = np.concatenate([[0.0], np.cumsum(run)])
        too_long += np.diff(ends)[at[ends[1:]] - at[ends[:-1] + 1] > 0.5 * apart].sum()
        between.append(np.diff(at[starts + 1]))  # from the first message of a send to that of the next
        sizes.append(np.diff(starts))
    if too_long > 0.05 * len(d):
        return None  # another pace, not messages of one send
    if _take_turns(sizes):
        return None  # of two nodes at 10 and 5 Hz that are in step: two messages, one, two, one
    between, in_runs, sizes = [b for b in between if len(b)], sizes, np.concatenate(sizes)
    if len(sizes) < 10:
        return None
    if sizes.std() > 0.8 * sizes.mean() and np.median([len(n) for n in in_runs]) < 9:
        return None  # one message, 64, one, one: of several nodes, and a run has too few sends to show how they repeat
    pace = _one_by_one(between)
    if pace.counted or pace.interval_ns <= 0:
        return None
    sends, usual = np.concatenate(between), int(np.bincount(sizes).argmax())
    if not _whole_lengths(sends, pace.interval_ns):
        # Those of a timer whose intervals vary by 15% are still all of one length. Where the sends aren't all
        # alike, another node's come in between.
        one_length = (np.abs(sends / pace.interval_ns - 1) <= 0.35).mean() >= 0.93
        if not one_length or (sizes == usual).mean() < 0.95:
            return None
    # One message for each object that is tracked: their number changes every now and then.
    alike = [int(n[0]) for n in in_runs if len(n) >= 8 and (n == n[0]).all()]
    changes = np.count_nonzero(np.diff(alike))
    # Nor does one lose messages from every other send: 250 Hz on a clock that ticks every 10 ms comes 3, 2, 3, 2 at a time.
    # Where many sends lack some, they are lost by chance if few messages are: one in five is an object out of sight as often.
    full, lost_of = (sizes == usual).mean(), _lost_of(in_runs)
    whole = (usual > 1 and (full >= 0.75 or full >= 0.5 and lost_of is not None and lost_of[1] <= 0.12)
             and (sizes > usual).mean() <= 0.02 and changes < 3 and _like_the_one_before(in_runs) > -0.3)
    each = float(usual) if whole else float(sizes.mean())
    most = usual if whole else math.ceil(np.quantile(sizes, 0.99))
    return replace(pace, each=each, together_ns=0.4 * apart, whole=whole, most=most,
                   vary=0.0 if whole else float(sizes.std()) / each, lost_of=None if whole else lost_of)


def _lost_of(sizes: list[np.ndarray]) -> tuple[int, float] | None:
    """How many messages were sent at a time, and which share of them was lost, if each was by chance:
    then their number varies by as much as that leaves, and says nothing about the next one."""
    n = np.concatenate(sizes)
    if len(n) < 50 or n.var() == 0:
        return None
    most = int(np.quantile(n, 0.995))
    misfit, of, share = min(_misfit(n, of) for of in range(most, most + 4))
    if misfit > 1.6 or not 0.02 <= share <= 0.7:
        return None
    return (of, share) if abs(_like_the_one_before(sizes)) <= 0.05 + 3 * len(n) ** -0.5 else None


def _like_the_one_before(sizes: list[np.ndarray]) -> float:
    """1 where each send has as many messages as the one before, -1 where those with more and fewer take turns, 0: by chance."""
    n = np.concatenate(sizes)
    off = [s - n.mean() for s in sizes if len(s) >= 2]
    return sum(float((o[1:] * o[:-1]).sum()) for o in off) / (len(n) * n.var()) if n.var() else 0.0


def _misfit(n: np.ndarray, of: int) -> tuple[float, int, float]:
    """How badly these numbers of messages fit ``of`` that were sent, of which chance took a share: up to 1
    in 99 of 100 such samples, and over 1.6 in one of some thousands. And ``of``, and the share."""
    share = 0.0
    for _ in range(50):  # sends that lost all of theirs aren't there to be counted
        share = min(0.99, max(0.0, 1 - float(n.mean()) * (1 - share ** of) / of))
    if not share or of < 2:
        return math.inf, of, share
    k = np.arange(1, of + 1)
    chance = np.exp([math.lgamma(of + 1) - math.lgamma(i + 1) - math.lgamma(of - i + 1) for i in k])
    due = chance * (1 - share) ** k * share ** (of - k) / (1 - share ** of) * len(n)
    came = np.bincount(np.minimum(n, of), minlength=of + 1)[1:]
    # Numbers that hardly any send has are judged together.
    rare = due < 5
    due, came = (np.append(x[~rare], x[rare].sum()) for x in (due, came))
    off, free = float(((came - due) ** 2 / np.maximum(due, 1)).sum()), max(1, len(due) - 2)
    return off / (2 + free + 3.3 * free ** 0.5), of, share


def _take_turns(sizes: list[np.ndarray]) -> bool:
    """Whether sends with fewer messages come after every so many, not by chance."""
    usual = int(np.bincount(np.concatenate(sizes)).argmax()) if any(map(len, sizes)) else 0
    for k in range(2, _LONGEST_PATTERN + 1):
        same = n = others = 0
        for s in sizes:
            if len(s) < 2 * k:
                continue
            other = s[:-k] != usual
            # One that stopped leaves the same number short every time, and that's no turn.
            between = np.convolve(s == usual, np.ones(k), "valid")[:len(other)] > 0.5
            at = np.flatnonzero(other & between)
            same += int((s[at + k] == s[at]).sum())
            n += len(at)
            others += int(other.sum())
        if n >= max(10, 0.9 * others) and same >= 0.9 * n:
            return True
    return False


def _multiples_of(d: np.ndarray, period: float, off_by: float = _OFF_BY) -> tuple[float, np.ndarray]:
    """The period near ``period`` that nearly all of ``d`` are multiples of,
    and which multiple each is; 0 when there is none."""
    for most in (2, 8, np.inf):  # the longer ones once the period is right to a few percent
        fits = np.round(d / period)
        near = (fits >= 1) & (np.abs(d - fits * period) <= off_by * period)
        use = near & (fits <= most * max(1.0, np.median(fits)))
        if not use.any():
            return 0.0, fits
        period = float(d[use].sum() / fits[use].sum())
    long = fits >= 2  # with most of them one period long, those alone would do
    if long.sum() < 5:
        return 0.0, fits
    if near.mean() >= _FITTING and near[long].mean() >= _FITTING:
        return period, fits[near]
    # Of many, a tendency will do: 1 for exact multiples, 0.4 for a sender whose
    # times vary by 15% of its interval, 0 for events at random, give or take 2.4 in sqrt(n).
    on_beat = np.cos(2 * np.pi * d / period)
    if min(on_beat.mean(), on_beat[long].mean()) >= max(0.13, 3 * len(d) ** -0.5):
        return period, np.maximum(1, fits)
    return 0.0, fits


def sent_every(intervals: np.ndarray | Sequence[np.ndarray]) -> float | None:
    """The interval a topic was sent at, if the many messages that would then
    be missing are lost ones; None when no interval stands out like that.

    A sender at 100 Hz of which 7 in 10 messages are lost leaves intervals of
    10, 20, 30 ms and more: multiples of 10 ms, each length less often than the
    one before it by the share that is lost. Loss that comes and goes leaves more
    of the shortest. So does a 100 Hz loop that publishes now and then, as a log
    or detections do: the times alone don't say which it is.

    Other reasons for uneven intervals (events, a loop that polls a slower sensor)
    leave other lengths, or the same ones in other shares. Those of several nodes
    can fit by chance, and are told by how they repeat.
    """
    return pace_of(intervals).steps_ns


def _steps(d: np.ndarray, typical: float) -> float | None:
    d = d[d > 0]
    if len(d) < 12 or typical <= 0:
        return None
    starts = [typical]
    if (np.abs(d - typical) <= 0.25 * typical).mean() <= 0.6:
        # The shortest intervals are one message long, the typical one may be up to 15.
        starts += [np.median(d[d <= 1.5 * np.quantile(d, 0.02)]), *(np.median(d) / np.arange(1, 16))]
    elif 1 - typical / d.mean() < 0.9 * _MOSTLY_LOST:
        return None  # steady
    few = len(d) < 30  # and more likely to fit by chance
    period, fits = max((_multiples_of(d, start, 0.15 if few else _OFF_BY) for start in starts),
                       key=lambda found: found[0])
    if period < SHORTEST_PERIOD_NS:
        return None
    # Of uneven intervals, a period a few percent off fits nearly as well: take the one they fit best.
    near = period * np.linspace(0.9, 1.1, 81)
    short = d[d <= 6 * period]
    if not len(short):
        return None
    period = float(near[np.cos(2 * np.pi * short / near[:, None]).mean(axis=1).argmax()])
    fits = np.maximum(1, np.round(d / period))
    lost = 1 - 1 / float(fits.mean())
    if lost < _MOSTLY_LOST:
        return None
    once, twice = (fits == 1).mean(), (fits == 2).mean()
    # Counted by length and not in an array up to the longest: an hour's silence is 3.6 billion microseconds.
    longer = np.unique(fits[fits > 2], return_counts=True)[1].max(initial=0) / len(fits)
    # Lost by chance, a share of 1 - lost is one message long and each longer one
    # comes less often. Loss that comes and goes leaves more of the shortest. A
    # 50 Hz sensor read at 100 Hz leaves few of them, and a rate that rose
    # threefold leaves 1 and 3. Chance alone moves a share by 1 in sqrt(n).
    noise = len(fits) ** -0.5
    fewer = once >= 0.9 * (1 - lost) - noise and longer <= twice + noise
    return period if fewer else None


def typical_interval(intervals: np.ndarray) -> float:
    """The interval most messages come at, of intervals in the order they came.

    Their median is too long when some are two messages long: 11.3 ms for a 100 Hz
    topic with 1 ms of noise that lost 40%. So it is that of the intervals near the
    median. And it lies between two rates when a topic ran at each about half the
    time. So where intervals in a row are alike, it is the pace that most have."""
    d = np.asarray(intervals, dtype=np.float64)
    middle = float(np.median(d)) if len(d) else 0.0
    if len(d) < 100 or middle <= 0:
        return middle  # of few, some are always closer together by chance
    in_a_row = d[:len(d) // 16 * 16].reshape(-1, 16)
    paces = np.median(in_a_row, axis=1)
    alike = np.abs(in_a_row - paces[:, None]) <= 0.25 * paces[:, None]
    at = np.sort(paces[(alike.mean(axis=1) >= 0.75) & (paces > 0)])
    if len(at):
        n = np.searchsorted(at, 1.15 * at, "right") - np.arange(len(at))
        most = int(n.argmax())
        if n[most] >= 0.3 * len(paces):
            return float(np.median(at[most:most + n[most]]))
    near = d[np.abs(d - middle) <= 0.5 * middle]
    return float(np.median(near)) if len(near) else middle  # none, if it lies between two lengths


class Counts:
    """How many messages came, in up to MOST pieces of time of one width."""

    MOST = 4096

    def __init__(self, first: int) -> None:
        self.first, self.last, self.width = first, first, 1 << 20
        self.n = np.zeros(self.MOST, dtype=np.uint8)  # of a wider type once a piece has more: a bag can have 1000 topics
        self.silent = np.zeros(0)  # how much of each piece was a silence, which is told by itself
        self._fine: tuple[np.ndarray, int] | None = None  # the counts before judge() made the pieces wider
        self._noise = _noise_by_length(np.zeros(0)), self.width  # judge() finds it, for pieces so long

    def add(self, times: np.ndarray) -> None:
        """Count messages with these sorted times."""
        self.last = max(self.last, int(times[-1]))
        while (self.last - self.first) // self.width >= self.MOST:
            self._widen(2)
        at = (times - self.first) // self.width
        at = at[at >= 0]
        if len(at):
            n = self.n[at[0]:at[-1] + 1] + np.bincount(at - at[0])
            self.n = self.n.astype(np.promote_types(self.n.dtype, np.min_scalar_type(n.max())), copy=False)
            self.n[at[0]:at[-1] + 1] = n

    def _widen(self, by: int) -> None:
        """Make one piece of every ``by``."""
        used = -(-len(self.n) // by)
        n = np.zeros(max(used, self.MOST), dtype=np.int64)
        n[:used] = np.add.reduceat(self.n.astype(np.int64), np.arange(0, len(self.n), by))
        self.n, self.width = n.astype(np.min_scalar_type(n.max())), self.width * by

    def _leave_out(self, start: int, end: int) -> None:
        a, b = ((at - self.first) // self.width for at in (start, end))
        if a == b:
            self.silent[a] += end - start
            return
        self.silent[a] += self.first + (a + 1) * self.width - start
        self.silent[a + 1:b] += self.width
        self.silent[b] += end - (self.first + b * self.width)

    def noise(self, ns: float) -> float:
        """How many messages more or fewer than usual come in so much time by chance."""
        by_length, width = self._noise
        return by_length(math.ceil(ns / width))

    def late(self, since: int, rate: float, at_most: int, later: Sequence["Silence"] = (),
             queued: float = 0.0, usual_ns: float = 0.0, several: bool = False) -> int:
        """How many of the ``at_most`` messages that seem to be missing from a silence that began
        at ``since`` came right after it: so many more than usual did, without those that came late
        from the ``later`` silences. ``queued``: so many more did at once, which a topic that is
        never silent for longer than ``usual_ns`` can do by itself for as many as come in that time.
        ``several``: it is several silences right after each other, and those came after the last one."""
        if queued + rate * usual_ns >= at_most:
            return at_most
        end = since + (6 * at_most + 8) / rate
        at, until = max(0, (since - self.first) // self.width), int((end - self.first) // self.width) + 2
        n, silent = self.n[at:until], self.silent[at:until]
        more = np.cumsum(n[:len(silent)] - rate * (self.width - silent))
        for s in later:
            if (after := (s.start - self.first) // self.width - at) < len(more):
                more[after:] -= s.late
        came = float(more.max(initial=0.0))
        if came < 3 * self.noise(len(silent) * self.width):
            came = 0.0  # no more than chance adds
        if came >= at_most:
            return at_most
        # What came in a long time is off by a few, what came at once isn't.
        at_once = round(queued) if queued >= 3 else 0
        return at_once if at_once >= 0.75 * came and not several else max(at_once, round(came))

    def missed_in(self, row: Sequence[tuple[int, int]], rate: float, queues: dict[int, tuple[int, int]],
                  later: Sequence["Silence"], usual_ns: float) -> list["Silence"]:
        """These silences right after each other, the last one first, with how many messages came late from
        each. ``queues``: how many came at once after the one that began then, and in what time."""
        due = [(b - a) * rate for a, b in row]
        most = [max(0, round(x) - 1) for x in due]
        since = row[-1][0]
        n, took = queues[since]
        queued = n - took * rate
        last = self.late(since, rate, most[-1], later, queued, usual_ns)
        if len(row) == 1:
            late = last
        else:
            for i, (a, b) in enumerate(row[:-1], 1):  # the queue of one can go on after the next
                n, took = queues[a]
                silent_in_it = sum(d - c for c, d in row[i:] if c < b + took)
                queued = max(queued, n - (took - silent_in_it) * rate)
            late = self.late(row[0][0], rate, sum(most), later, queued, usual_ns, several=True)
        if sum(most) - late <= max(1, 0.5 * late ** 0.5):  # how many were due is a guess
            late = sum(most)
        # Those of the last one first, then those of the ones before.
        found = []
        for i in range(len(row) - 1, -1, -1):
            own = min(late, most[i] if found else last)
            found.append(Silence(*row[i], due[i], max(own, late - sum(most[:i]))))
            late -= found[-1].late
        return found

    def without(self, silences: Sequence["Silence"], rate: float) -> "Counts":
        """These counts without the messages that came late from ``silences``."""
        rest = copy(self)
        rest.n = self.n.astype(np.int64)
        for s in silences:
            at, left = (s.end - self.first) // self.width, s.late
            while left > 0 and at < len(rest.n):
                more = min(left, max(0, int(rest.n[at]) - round(rate * self.width)))
                rest.n[at] -= more
                left, at = left - more, at + 1
        return rest

    def judge(self, silences: Sequence[tuple[int, int]], least_change: float, usual_ns: float = 0.0) -> "Judged":
        """The usual rate without these silences, and the stretches with fewer or more messages than
        that by ``least_change`` (a share) or more, or as much as this topic's rate always varies.
        ``usual_ns``: the longest silence that is usual."""
        self._fine = self._fine or (self.n, self.width)
        sent = max(1, self.last - self.first - sum(b - a for a, b in silences))
        # Eight messages in a piece, so that where it begins and ends matters little, and one or more of
        # any that come many at a time.
        at_a_time = min(usual_ns, (self.last - self.first) / 64)
        if (by := math.ceil(max(8 * sent / max(1, int(self.n.sum())), at_a_time) / self.width)) > 1:
            self._widen(min(by, self.MOST))
        judged = self._judge(self.n[:self._used].astype(np.float64), self._time_without(silences), least_change,
                             usual_ns=usual_ns)
        if judged.varies is not None and judged.varies <= _STEADY_RATE:
            return judged
        return replace(judged, even=self.even_in_parts(silences))

    @property
    def _used(self) -> int:
        """How many pieces there are from the first message to the last."""
        return int((self.last - self.first) // self.width) + 1

    def _time_without(self, silences: Sequence[tuple[int, int]]) -> np.ndarray:
        """How long each piece is without these silences."""
        self.silent = np.zeros(self._used)
        for a, b in silences:
            self._leave_out(a, b)
        time = np.full(self._used, float(self.width))
        time[-1] = max(1.0, self.last - self.first - (self._used - 1) * self.width)
        return time - self.silent

    def even_in_parts(self, silences: Sequence[tuple[int, int]]) -> bool:
        """Whether the messages come evenly but for one or two silences or changes of their rate: a node that
        stopped, or was gone for a while. That shows in far fewer messages than how much the rate varies does.
        Events have more silences."""
        if len(silences) > 2:
            return False
        fine = copy(self)
        fine.n, fine.width = self._fine
        time = fine._time_without(silences)
        at = np.arange(0, fine._used, max(1, -(-fine._used // 64)))
        uneven = _unevenness_in_parts(np.add.reduceat(fine.n[:fine._used].astype(np.float64), at),
                                      np.add.reduceat(time, at), 3 - len(silences))
        return uneven[0] <= 2 * _EVEN or min(uneven) <= _EVEN

    def judge_sends(self, sends: "Counts", least_change: float) -> "Judged":
        """The same for how many messages came at a time, which is the rate, then: ``sends`` counted when each began."""
        while sends.width < self.width:
            sends._widen(2)
        if (by := math.ceil(8 * (self.last - self.first) / max(1, int(sends.n.sum())) / self.width)) > 1:
            self._widen(min(by, self.MOST))
            sends._widen(min(by, self.MOST))
        used = self._used
        self.silent = np.zeros(used)
        # In a time in which each send lasted as long as a piece does on average.
        each = self.width / max(1.0, float(np.median(sends.n[:used])))
        judged = self._judge(self.n[:used].astype(np.float64), sends.n[:used] * each, least_change)
        return replace(judged, rate=judged.rate * each)

    def _judge(self, n: np.ndarray, time: np.ndarray, least_change: float, usual_ns: float | None = None) -> "Judged":
        """``n`` messages came in each piece of time, which is ``time`` long without its silences.
        ``usual_ns``: the longest silence that is usual. None: how many come at a time doesn't matter."""
        used, width = len(n), self.width
        total, all_time = n.sum(), time.sum()
        if not total or not all_time:
            return Judged(0.0, [], [])
        # The rate of up to 64 groups of pieces, with 32 messages or more in each, or 8 of few.
        by = max(1, used // 64, int(np.ceil(min(32.0, max(8.0, total / 20)) * all_time / total / width)))
        # How many come at once: a piece, or a group of them, has one such batch more or fewer by chance.
        mean = total / all_time
        off = (n - mean * time)[time > 0]
        # From one piece to the next. A rate that changed for good does so once, a batch comes and goes.
        steps = np.sort(np.abs(np.diff(off)))
        batch = max(float(steps[-2 - len(steps) // 100]) if len(steps) > 1 else 0.0, mean * (usual_ns or 0.0))
        whole = used // by * by
        if whole < 4 * by:
            return Judged(total / all_time, [], [])
        in_group, long = n[:whole].reshape(-1, by).sum(axis=1), time[:whole].reshape(-1, by).sum(axis=1)
        full = long > 0.3 * by * width
        if not in_group[full].any():
            return Judged(total / all_time, [], [])
        in_group, long = in_group[full], long[full]
        one_more = 1.2 * batch / in_group.mean()
        varies = _varies(in_group / long)
        groups = len(in_group)
        _, _, have_it = _usual_rate(in_group, long)
        changes = have_it.mean() < 0.6 and np.count_nonzero(np.diff(have_it)) >= 4
        if (by := min(math.ceil(one_more / 0.1), groups // 6)) > 1:  # so few messages that one batch hides one node of five
            at = np.arange(0, groups // by * by, by)
            in_group, long = np.add.reduceat(in_group, at), np.add.reduceat(long, at)
        rate, within, _ = _usual_rate(in_group, long)
        usual = rate * time
        noise = _noise_by_length((n - usual)[time > 0])
        self._noise = noise, width
        change = max(least_change, 4 * min(varies, within))
        fewer, more = (self._stretches(sign * (n - usual), usual, change, noise, n, time, 1.5 * batch)
                       for sign in (-1, 1))
        half = np.count_nonzero(time) // 2
        shows = max(change, 1.25 * max(4.0, 1.5 * batch, 6 * noise(half)) / max(1.0, 0.5 * usual.sum()))
        return Judged(rate, fewer, more, varies if groups >= 16 else None, one_more,
                      changes, min(1.0, float(shows)))

    def _stretches(self, off, usual, change, noise, n, time, at_least) -> list["Stretch"]:
        """Where ``off`` adds up."""
        found = []
        run = None  # [first piece, sum, best sum, last piece of the best]
        gain = off - change / 2 * usual

        def end(first: int, last: int) -> None:
            # A piece in which it began or ended is one of the others, if it is more like them.
            half = 0.5 * off[first:last + 1].sum() / max(1.0, usual[first:last + 1].sum())
            while last > first and off[first] < half * usual[first]:
                first += 1
            while last > first and off[last] < half * usual[last]:
                last -= 1
            total = off[first:last + 1].sum()
            least = max(4.0, at_least, change * usual[first:last + 1].sum(), 6 * noise(last + 1 - first))
            if total >= least:
                found.append(Stretch(
                    self.first + first * self.width, min(self.first + (last + 1) * self.width, self.last),
                    int(n[first:last + 1].sum()), float(total), float(least), int(time[first:last + 1].sum())))

        for i, g in enumerate(gain.tolist()):
            if run is None:
                if g <= 0:
                    continue
                run = [i, 0.0, 0.0, i]
            run[1] += g
            if run[1] > run[2]:
                run[2:] = run[1], i
            elif run[1] <= 0 or run[2] - run[1] > max(4.0, 2 * noise(1)):
                end(run[0], run[3])
                run = None
        if run is not None:
            end(run[0], run[3])
        return found


class Stretch(NamedTuple):
    """A time in which fewer or more messages came than usual."""
    start: int
    end: int
    messages: int
    off: float  # how many fewer, or more
    least: float  # that many would do for a stretch
    sent_ns: int  # how long it is without its silences


@dataclass(frozen=True)
class Judged:
    """What :meth:`Counts.judge` found."""
    rate: float  # messages per ns
    fewer: list[Stretch]
    more: list[Stretch]
    varies: float | None = None  # how much the rate always does, as a share of it; None with too few messages to tell
    one_more: float = 0.0  # what one batch more or fewer adds to that
    changes: bool = False  # it keeps changing, and none is the usual one
    shows: float = 1.0  # the smallest share of the messages that is missed when it is gone for half of the time
    even: bool = False  # the messages come evenly but for one or two changes, however few they are


def _varies(rates: np.ndarray) -> float:
    """How much a rate always varies, as a share of it. What is gone in the average of
    two or four times in a row only comes from where they begin and end."""
    found = []
    for by in (1, 2, 4):
        r = rates[:len(rates) // by * by].reshape(-1, by).mean(axis=1)
        if by == 1 or len(r) >= 16:
            found.append(1.48 * float(np.median(np.abs(np.diff(r)))) / 2 ** 0.5 / rates.mean() if len(r) > 1 else 0.0)
    return min(found)


def _unevenness_in_parts(n: np.ndarray, time: np.ndarray, parts: int) -> list[float]:
    """How far the number of messages so far is from that of one rate, on average, with the best 0, 1, ...
    changes of the rate: 1 for events at random with none, next to nothing for nodes that send regularly
    (Watson's test for a uniform distribution). ``n`` came in ``time``, in up to 64 pieces."""
    y, x = (np.concatenate([[0.0], np.cumsum(v)]) for v in (n, time / max(1.0, time.sum())))
    # Of the points i to j, how far they are from the line through both ends, squared, on average.
    i, j = np.triu_indices(len(y), 4)
    sums = [np.concatenate([[0.0], np.cumsum(v)]) for v in (y, x, y * y, x * x, x * y)]
    of = j - i + 1
    my, mx, myy, mxx, mxy = ((v[j + 1] - v[i]) / of for v in sums)
    rate = (y[j] - y[i]) / np.maximum(x[j] - x[i], 1e-12)
    off = np.full((len(y), len(y)), np.inf)
    off[i, j] = np.maximum(0.0, myy - my * my - 2 * rate * (mxy - mx * my) + rate * rate * (mxx - mx * mx))
    best, found = off[0], []
    for _ in range(parts):
        found.append(12 * float(best[-1]) / float(n.sum()))
        best = (best[:, None] + off).min(axis=0)
    return found


def _usual_rate(n: np.ndarray, time: np.ndarray) -> tuple[float, float, np.ndarray]:
    """The rate that most groups of ``n`` messages in ``time`` have, how much it varies, and which have it."""
    rates = n / time
    within = _varies(rates)
    rate = _most_have(rates, min(0.1, max(0.04, 4 * within)))
    for _ in range(3):  # to the middle of those that have it
        have_it = np.abs(rates - rate) <= max(0.05, 2.5 * within) * rate
        rate = float(n[have_it].sum() / time[have_it].sum())
    return rate, within, have_it


def _most_have(rates: np.ndarray, within: float) -> float:
    """The rate that the most have, give or take half of ``within``. The higher one, if two
    have it about as often: a node that stops halfway was there for half the time."""
    at = np.sort(rates[rates > 0])
    if not len(at):
        return 0.0
    n = np.searchsorted(at, (1 + within) * at, "right") - np.arange(len(at))
    most, best = n.max(), int(n.argmax())
    while len(higher := np.flatnonzero((at > at[best + n[best] - 1]) & (n >= max(min(4, most), 0.8 * most)))):
        best = int(higher[n[higher].argmax()])
    return float(np.median(at[best:best + n[best]]))


def _noise_by_length(off: np.ndarray):
    """A function: how far off the sum of so many pieces in a row usually is."""
    scales = {}
    by = 1
    while len(off) // by >= (16 if by > 1 else 8):  # of fewer sums, a stretch that is off is in too many
        sums = off[:len(off) // by * by].reshape(-1, by).sum(axis=1)
        scales[by] = 1.48 * float(np.median(np.abs(np.diff(sums)))) / 2 ** 0.5
        by *= 2
    # Of chance, the square grows with the length. Few sums give a poor guess of it, so all lengths do together.
    lengths, squares = np.array(list(scales), dtype=float), np.array(list(scales.values())) ** 2 + 0.05
    sure = (1 / lengths) ** 0.5 / squares if scales else lengths
    grows, fixed = np.linalg.lstsq(np.stack([lengths, lengths ** 0], axis=1) * sure[:, None], squares * sure,
                                   rcond=None)[0] if len(scales) > 2 else (0.0, 0.0)

    def noise(length: int) -> float:
        by = max((b for b in scales if b <= length), default=None)
        if not by:
            return 1.0
        return max(0.5, scales[by] * (length / by) ** 0.5, max(0.0, grows * length + min(0.0, fixed)) ** 0.5)

    return noise


# Silences are counted by length, in eighths of an octave.
_PER_OCTAVE = 8
_LENGTHS = _PER_OCTAVE * (FAR_NS.bit_length() + 1)
# A rate that varies by no more than this over the recording is one to judge a topic by. Events have none.
_STEADY_RATE = 0.1
# No timer publishes faster: messages so close together are a batch.
SHORTEST_PERIOD_NS = 400_000
_SLOW_NS = 1_000_000
# With fewer messages between two pauses, it is several nodes, or a pattern that _in_turn finds.
_BATCH = 8


class Pauses(NamedTuple):
    """A silence of one length that comes again and again, like a clock."""
    length: float
    every: float  # from one to the next
    messages: float  # in between
    even: bool  # and those come at one rate, as if the others were missing
    interval: float = 0.0  # which is this one
    lost: int = 0  # how many are missing from those, too, in so many places
    drops: int = 0


def at_the_same_time(xs: np.ndarray, ys: np.ndarray, every: float) -> bool:
    """Whether the silences ``xs``, which come ``every`` so many ns, are times in which there are silences
    ``ys``, too. Of many, only some are listed, and not the same: those half a cycle away say nothing."""
    if not len(xs) or not len(ys):
        return False
    of_x, of_y = xs.mean(axis=1), ys.mean(axis=1)
    after = np.searchsorted(of_y, of_x).clip(1, max(1, len(ys) - 1))
    near = np.where(np.abs(of_y[after - 1] - of_x) <= np.abs(of_y[after % len(ys)] - of_x), after - 1, after % len(ys))
    same = np.abs(of_y[near] - of_x) < 0.5 * every
    x, y = xs[same], ys[near[same]]
    covered = np.minimum(x[:, 1], y[:, 1]) - np.maximum(x[:, 0], y[:, 0]) >= 0.8 * (x[:, 1] - x[:, 0])
    return bool(len(x)) and covered.mean() >= 0.85


def _whole_cycles(apart: np.ndarray, every: float) -> float | None:
    """How long a cycle is, about ``every``, if times ``apart`` between some of many pauses are whole numbers
    of them. Those between a few of many messages lost at random are of any length."""
    near = np.sort(apart)[:max(64, len(apart) // 4)]
    long = every * np.linspace(0.98, 1.02, 321)
    fit = np.cos(2 * np.pi * near / long[:, None]).mean(axis=1)
    return float(long[fit.argmax()]) if fit.max() >= 0.5 else None


class Silence(NamedTuple):
    """A time without a message, longer than this topic usually is silent."""
    start: int
    end: int
    due: float  # how many messages come in as much time
    late: int  # how many of them came right after it


@dataclass(frozen=True)
class WholeCount:
    """What :meth:`Tally.judge` found."""
    usual_ns: float  # the longest silence that is usual
    rate: float  # messages per ns
    steady: bool
    steady_batches: bool  # it is, or would be with as many batches in each group of pieces
    silences: list[Silence]
    more_silences: tuple[int, int]  # those not listed: how many, and how many messages are missing in them
    fewer: list[Stretch]
    more: list[Stretch]
    shows: float  # see Judged


# Messages closer than this may belong to one send.
TOGETHER_NS = 10_000_000


def fast_runs(intervals: np.ndarray, tail: int = 0) -> tuple[int, int]:
    """Longest and unfinished runs of closely spaced messages in ns. A run
    spanning blocks includes the previous block's unfinished time (``tail``)."""
    apart = intervals >= TOGETHER_NS
    if not apart.any():
        total = tail + int(intervals.sum())
        return total, total
    cumulative = tail + np.cumsum(np.where(apart, 0, intervals))
    runs = np.diff(np.r_[0, cumulative[apart], cumulative[-1]])
    return int(runs.max()), int(runs[-1])


class Tally:
    """What a topic sent in all, whatever a sample of it says: how many messages when
    (:class:`Counts`), how often a silence had which length, and the longest of them."""

    KEPT = 512  # of the longest silences
    # After how many messages a queue is looked at: every one of the first, then in steps of a sixteenth.
    _QUEUE = np.unique(np.concatenate([np.arange(1, 65), np.geomspace(64, 512, 49).round()]).astype(np.int64))
    _AT_ONCE = 1024  # messages wait until there are so many: NumPy is no faster with fewer
    _ERAS = 4

    def __init__(self) -> None:
        self.eras: list[Counts] = []  # one for each time that the clock was set to, the last one still counting
        self.lengths = np.zeros(_LENGTHS, dtype=np.int64)
        self.time = np.zeros(_LENGTHS)
        self.after_short = np.zeros(_LENGTHS, dtype=np.int64)  # those that came after a much shorter one
        # [last message before, first after, how many came at more than twice the usual pace then, in how long]
        self.longest = np.zeros((0, 4), dtype=np.int64)
        self._newest = np.zeros(0, dtype=np.int64)  # the last messages: the next ones may be of the same queue
        self._longer_than = 0
        self._waiting: list[np.ndarray] = []
        self._last: int | None = None
        self._before = np.inf  # the silence before that one
        self._longest_run = self._tail = 0  # the histogram loses the order of fast intervals

    def add(self, times: np.ndarray, final: bool = False) -> None:
        """Count messages with these times, sorted. The newest wait for older ones that come late."""
        if len(times):
            self._waiting.append(times)
        if not self._waiting or not final and sum(map(len, self._waiting)) < self._AT_ONCE:
            return
        t = np.sort(np.concatenate(self._waiting))
        ready = len(t) if final else len(t) - 16
        t, self._waiting = t[:ready], [t[ready:].copy()] if ready < len(t) else []
        for part in np.split(t, np.flatnonzero(np.diff(t) > FAR_NS) + 1) if t[-1] - t[0] > FAR_NS else [t]:
            if self._last is None or part[0] - self._last > FAR_NS:
                if len(self.eras) >= self._ERAS:
                    self.eras.remove(min(self.eras, key=lambda c: int(c.n.sum())))
                self.eras.append(Counts(int(part[0])))
                self._last, self._before, self._tail = int(part[0]), np.inf, 0
                part = part[1:]
                self.eras[-1].n[0] += 1
            if len(part):
                self.eras[-1].add(part)
                self._measure(np.concatenate([[self._last], part[part >= self._last]]))
                self._last = max(self._last, int(part[-1]))

    def _measure(self, t: np.ndarray) -> None:
        d = np.diff(t)
        if not len(d):
            return
        longest, self._tail = fast_runs(d, self._tail)
        self._longest_run = max(self._longest_run, longest)
        which = (np.log2(np.maximum(d, 1)) * _PER_OCTAVE).astype(np.int64)
        self.lengths += np.bincount(which, minlength=_LENGTHS)
        self.time += np.bincount(which, weights=d, minlength=_LENGTHS)
        self.after_short += np.bincount(which[1.5 * np.concatenate([[self._before], d[:-1]]) < d], minlength=_LENGTHS)
        self._before = float(d[-1])
        long = np.flatnonzero(d > self._longer_than)
        if len(long):
            none = np.zeros(len(long), dtype=np.int64)
            self.longest = np.concatenate([self.longest, np.stack([t[long], t[long + 1], none, none], axis=1)])
            if len(self.longest) > self.KEPT:
                self._keep_longest()
        times = np.concatenate([self._newest, t[len(self._newest) > 0:]])
        self._find_queues(times)
        self._newest = times[-int(self._QUEUE[-1]):].copy()

    def _find_queues(self, times: np.ndarray) -> None:
        """Note how many messages came at once after those of the longest silences that end in ``times``."""
        rows = np.flatnonzero(self.longest[:, 1] >= times[0])
        if not len(rows):
            return
        pace = float(self.time.sum() / max(1, self.lengths.sum()))
        first = np.searchsorted(times, self.longest[rows, 1])
        at = first[:, None] + self._QUEUE
        took = times[np.minimum(at, len(times) - 1)] - times[first][:, None]
        more = np.where((at < len(times)) & (2 * took <= self._QUEUE * pace),
                        self._QUEUE * pace - took, 0.0)
        best = more.argmax(axis=1)
        some = more[np.arange(len(rows)), best] > 0
        self.longest[rows, 2] = np.where(some, self._QUEUE[best], 0)
        self.longest[rows, 3] = np.where(some, took[np.arange(len(rows)), best], 0)

    def _keep_longest(self) -> None:
        length = self.longest[:, 1] - self.longest[:, 0]
        kept = np.argsort(-length, kind="stable")[:self.KEPT]
        if len(length) > self.KEPT:
            self._longer_than = int(length[kept[-1]])
        self.longest = self.longest[np.sort(kept)]

    def _length_at(self, share: float, below: float = np.inf) -> float:
        """The length that this share of the silences between messages, of those under ``below``, has at most."""
        n = np.cumsum(np.where(self.time / np.maximum(1, self.lengths) < below, self.lengths, 0))
        at = int(np.searchsorted(n, share * n[-1]))
        return float(self.time[at] / max(1, self.lengths[at]))

    def usual_interval(self) -> float:
        return self._length_at(0.5)

    def rate_while_sending(self) -> float:
        """Messages per second outside its silences: what a recording without one has, 0 for none. What a
        silence is, lines on a plot go by, too (:func:`~resurrector.core.streaming.silence_from`)."""
        from resurrector.core.streaming import silence_from
        from resurrector.ingest.parser import usual_interval

        n, time = self.lengths, self.time
        middle = np.divide(time, n, out=np.zeros(_LENGTHS), where=n > 0)
        sent = n * (middle <= silence_from(usual_interval(middle, n, longest_run_ns=self._longest_run)))
        took = float((middle * sent).sum())
        return 1e9 * float(sent.sum()) / took if took else 0.0

    def outage_from(self, least: float) -> float:
        """How long a silence of this topic is an outage: ``least``, or five of its pauses, if
        what it sends in between takes much less, as with a scan in 50 parts every 2 s."""
        length = self.time / np.maximum(1, self.lengths)
        half = float(length[np.searchsorted(np.cumsum(self.time), 0.5 * self.time.sum())])  # half of the time is in longer ones
        pauses = length >= 0.1 * half
        n, sending = int(self.lengths[pauses].sum()), float(self.time[~pauses].sum())
        return max(least, 5 * half) if n >= 10 and sending <= 0.2 * self.time.sum() else least

    def many_at_a_time(self, apart_ns: float, each: float, outage_ns: float, nodes: int = 0) -> float | None:
        """Whether ``apart_ns`` is only how far apart the messages of one batch are (or ``each`` of them),
        so that those that came take less than all of the time, without the outages. None: no. If it can be,
        but the others can be lost as well: the share of them, else 0.

        Of one sender, each silence is as long as some number of intervals. The times of a slower one can
        add up to anything: then only if hardly any silence is of two, three or four intervals, as many
        are where messages are lost, and none follows the other, as at a slower rate. The batches of one of
        several ``nodes`` (0: nobody knows how many) don't show like that, as the others send in between."""
        n, length = self.lengths, self.time / np.maximum(1, self.lengths)
        takes = float(n.sum() / each * apart_ns / max(1.0, self.time[length < outage_ns].sum()))
        silence = length > 1.5 * apart_ns
        slower = self.after_short[silence].sum() <= 0.2 * n[silence].sum()  # one after the other
        a_batch = apart_ns < SHORTEST_PERIOD_NS
        if takes >= (0.7 if slower else 0.95 if a_batch else 0.9):
            return None
        if a_batch:
            return 0.0
        on_beat = self._on_beat(apart_ns)
        if takes < 0.7 and not on_beat:
            if apart_ns < _SLOW_NS:
                return 0.0
            long = length >= 5 * apart_ns
            if (self.after_short[long].sum() > 0.2 * n[long].sum()
                    and self.time[long].sum() > 0.55 * self.time.sum()):
                return 0.0
        return 1 - takes if on_beat is False and not slower and nodes != 1 else None

    def _on_beat(self, period: float) -> bool | None:
        """Whether the longest silences are multiples of ``period``, give or take 3%, as those of one sender
        are. None: that doesn't show. Those that are all as long as each other are of some period or other."""
        silences = self.silences(0)
        length = (silences[:, 1] - silences[:, 0]) / period
        length = length[(length > 1.5) & (length < 500)]
        if len(length) < 5:
            return None
        _, which, many = np.unique(length.round(), return_inverse=True, return_counts=True)
        near = np.linspace(0.97, 1.03, 481)
        off = np.cos(2 * np.pi * length / near[:, None])
        fit, by_length = float(off.mean(axis=1).max()), float((off @ (1 / many[which])).max()) / len(many)
        # Some period near this one fits a few silences of any lengths, the longer they are, the better. How
        # unlikely it is that it fits these as well (Chernoff's bound), for each that is tried.
        k = np.linspace(0, 100, 401)
        unlikely = len(many) * float((k * by_length - np.log(np.i0(k))).max())
        if by_length >= 0.5 and unlikely >= 4 + math.log(max(1.0, 0.06 * float(length.max()))):
            return True
        return False if fit < 0.5 and len(length) >= 20 else None

    def silences(self, at_least: float, at_most: float = np.inf) -> np.ndarray:
        """Those of the longest silences that have such a length, in order."""
        self._keep_longest()  # and no more, however many came in one go
        length = self.longest[:, 1] - self.longest[:, 0]
        found = self.longest[(length >= at_least) & (length <= at_most), :2]
        return found[np.argsort(found[:, 0], kind="stable")]

    def usual_silence(self, below: float = np.inf, batches: bool = False) -> float:
        """The longest silence that is usual. One in 200 is longer: but where outages (``below`` which
        nothing is one) are as many, it isn't one of those. And of messages that come many at a time
        (``batches``, or by more than half of the time), it is as long as the time in between."""
        usual = self._length_at(0.995, below)
        time = np.where(self.time / np.maximum(1, self.lengths) < below, self.time, 0)
        longer = np.cumsum(time[::-1])[::-1]  # the time in silences of this length or more
        half = np.flatnonzero(longer > (0.25 if batches else 0.5) * longer[0])
        if not len(half) or self.time[half[-1]] <= usual * self.lengths[half[-1]]:
            return usual
        most = np.flatnonzero(longer > 0.02 * longer[0])[-1]
        return float(self.time[most] / self.lengths[most])

    def pauses(self) -> Pauses | None:
        """The pause after each batch of messages, or in each cycle, of a topic that has them."""
        n = self.lengths
        total = float(self.time.sum())
        if not total:
            return None
        middle = np.divide(self.time, n, out=np.zeros(_LENGTHS), where=n > 0)
        long = middle > 1.6 * self._length_at(0.5)
        near = np.convolve(np.where(long, self.time, 0), np.ones(_PER_OCTAVE + 1), "same")
        at = int(near.argmax())
        a, b = max(0, at - _PER_OCTAVE // 2), at + _PER_OCTAVE // 2 + 1
        many = int(np.where(long, n, 0)[a:b].sum())
        if many < 10 or near[at] < 0.05 * total or n.sum() < _BATCH * many:
            return None
        shorter = np.append(long[:a], np.zeros(_LENGTHS - a, dtype=bool))  # where a few of a batch were lost
        if n[shorter].sum() > 0.15 * many and self.time[shorter].sum() > 0.15 * near[at]:
            return None
        if self.after_short[a:b].sum() < 0.8 * many:  # one after the other: a slower rate
            return None
        length = near[at] / many
        every = (total - self.time[b:].sum()) / many  # but the recording may begin or end within one
        starts = self.silences(0.8 * middle[a:b][n[a:b] > 0].min(), 1.2 * middle[a:b].max())[:, 0]
        if len(starts) < 10 or starts[-1] - starts[0] < 0.5 * total:
            return None
        apart = np.diff(starts)
        if many > len(starts):
            if not (every := _whole_cycles(apart, every)):
                return None
        elif (np.abs(apart - every) <= 0.2 * every).mean() < 0.85:
            return None
        else:
            every = float(np.median(apart))
        messages = float(n.sum() * every / (total - self.time[b:].sum()))
        short = np.where(long, 0, n)
        usual = int(np.searchsorted(np.cumsum(short), 0.5 * short.sum()))
        around = slice(max(0, usual - 2), usual + 3)
        interval = self.time[around].sum() / short[around].sum()
        if every - messages * interval < max(0.5, 0.01 * messages) * interval:
            return None  # all are there: those that a pause held up came right after it
        if not interval or short[around].sum() < 0.7 * short.sum():
            return Pauses(length, every, messages, False)
        # A send can't lose more than it has. And a pause in which another node sent a message is two
        # shorter ones, of any length, and half of them follow the other one: most of the lost messages are
        # one in a row, after a short interval.
        drops = int(n[shorter].sum())
        if (self.after_short[shorter].sum() < min(1.0, max(0.75, 0.5 + 1.5 * max(1, drops) ** -0.5)) * drops
                or n[shorter & (middle <= 2.5 * interval)].sum() < 0.5 * drops):
            return Pauses(length, every, messages, True, float(interval))
        lost = int((n[shorter] * (middle[shorter] / interval - 1).round()).sum())
        return Pauses(length, every, messages, True, float(interval), lost, drops)

    def judge(self, usual_ns: float | None, pauses: Pauses | None, times: float,
              least_change: float, outage_ns: float, stalls_ns: float = np.inf,
              batches: bool = False) -> WholeCount | None:
        """Judge the topic by how many messages come. A silence longer than ``times`` the longest usual
        one (``usual_ns``, if a sample told it) is none that it has by itself. ``pauses``: those it has.
        ``outage_ns``: one so long is never usual. ``stalls_ns``: one so long is the recorder's.
        ``batches``: messages come many at a time."""
        if not self.eras or not self.lengths.sum():
            return None
        self._keep_longest()
        few = self.lengths.sum() < 1000
        usual = usual_ns if usual_ns and few and stalls_ns == np.inf else self.usual_silence(
            min(outage_ns, stalls_ns), batches)
        if pauses:
            usual = max(usual, pauses.length)
        least = max(1.0, times) * usual
        long = [(a, b) for a, b, *_ in self.longest.tolist() if b - a > least]
        queues = {a: queue for a, _, *queue in self.longest.tolist()}
        # More of them than are listed: how many, and how long they are in all.
        others, others_ns, scale = 0, 0.0, 1.0
        if len(long) == self.KEPT:
            longer = self.time > least * self.lengths
            others = max(0, int(self.lengths[longer].sum()) - len(long))
            others_ns = max(0.0, float(self.time[longer].sum()) - sum(b - a for a, b in long))
        silences, fewer, more, main = [], [], [], None
        for counts in self.eras:
            own = [(a, b) for a, b in long if counts.first <= a <= counts.last]
            judged = counts.judge(own, least_change, usual)
            if not judged.rate:
                continue

            # Among events at random, one can be long by chance. It is a time like any other: many are a slower rate.
            silent = own if pauses else [(a, b) for a, b in own if b - a >= min(8 * usual, stalls_ns)
                                         or (b - a) * judged.rate >= 6 * counts.noise(b - a)]
            # And those with nothing but single messages between them are the pace of a slow node: the others stopped.
            if (len(silent) > 2 and silent[-1][1] - silent[0][0] < 1.2 * sum(b - a for a, b in silent)
                    and counts.even_in_parts(())):
                silent = []
            if len(silent) < len(own):
                own = silent
                judged = counts.judge(own, least_change, usual)
                if not judged.rate:
                    continue
            elif others:
                sending = float(self.time.sum()) - sum(b - a for a, b in long)
                scale = sending / max(1.0, sending - others_ns)  # the rate is that of the time without them
                judged = replace(judged, rate=judged.rate * scale)
            if main is None or counts.n.sum() > main[0].n.sum():
                main = counts, judged
            # One node of several can be held up while the others send now and then: its queue comes after the
            # last of these silences and belongs to all of them.
            rows: list[list[tuple[int, int]]] = []
            for a, b in own:
                if rows and a - rows[-1][-1][1] <= 2 * least:
                    rows[-1].append((a, b))
                else:
                    rows.append([(a, b)])
            for again in (True, False):
                missed: list[Silence] = []
                for row in reversed(rows):
                    missed += counts.missed_in(row, judged.rate, queues, missed, usual)
                if not again or not any(m.late for m in missed):
                    break
                # What came late belongs to the silence, and not to the time after it.
                rate = counts.without(missed, judged.rate).judge(own, least_change, usual).rate
                judged = replace(judged, rate=scale * rate or judged.rate)
            silences += missed[::-1]
            fewer += judged.fewer
            # Not faster, but late: what a silence in it, or just before it, held up.
            more += [s for s in judged.more if s.off - 1.1 * sum(
                m.late for m in missed if m.start < s.end and m.end >= s.start - 2 * counts.width) >= s.least]
        if main is None:
            return None
        rate, varies = main[1].rate, np.inf if main[1].varies is None else main[1].varies
        steady_batches = varies <= _STEADY_RATE + main[1].one_more
        beyond = (others, max(0, round(others_ns * rate) - others)) if scale > 1 else (0, 0)
        return WholeCount(usual, rate, varies <= _STEADY_RATE or main[1].even, steady_batches, silences,
                          beyond, fewer, more, main[1].shows)
