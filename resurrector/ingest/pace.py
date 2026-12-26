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

# After how many messages a pattern of intervals may repeat.
_LONGEST_PATTERN = 32
# One steady sender has this many intervals near the usual one, or hardly any (_FEW)
# under half of it; and no more messages (_FEW again) than such intervals leave room for.
_MOST, _FEW = 0.8, 0.03
# How uneven the time that many messages take may be, for their count to be judged:
# 0 for a clock, 0.3 for one that loses 30% at random, 1 for events at random.
_STEADY = 0.35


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
    # The same messages of every so many are missing: (missing, of how many). ``counted``: or two nodes look like that.
    in_turn: tuple[int, int] | None = None
    # How much the intervals of one sender vary: their spread as a share of the usual one.
    uneven: float = 0.0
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
    pace = _sent_together(runs)
    if pace is not None and (pace.whole or _spread_of_counts(runs) > _STEADY):
        return pace
    one = _one_by_one(runs, nodes)
    return one if pace is None or one.counted else pace


def _one_by_one(runs: list[np.ndarray], nodes: int = 0) -> Pace:
    """The pace of messages that come one at a time."""
    d = np.concatenate(runs)
    typical = typical_interval(d)
    few = len(d) < 40 or typical <= 0
    pieces = _pieces(runs)
    middles = [float(np.median(p)) for p in pieces]
    own = np.concatenate([p / (m or np.inf) for p, m in zip(pieces, middles)])  # 1: like those around it
    near = (np.abs(own - 1) <= 0.25).mean()
    # How many messages came for each that such intervals leave room for.
    room = float(np.median([len(p) * m / max(p.sum(), 1.0) for p, m in zip(pieces, middles)]))
    repeats = 0 if few or near >= 0.9 else _repeats_after(runs)
    in_turn = _in_turn_of(runs, repeats, typical) if repeats else None
    steps = None if repeats and not in_turn else _steps(d, typical)
    if steps and steps >= 0.75 * typical:
        typical = steps  # with half of the messages lost, the usual interval lies a bit above the shortest
    uneven = min(_unevenness(d / typical), _unevenness(own)) if typical > 0 else 0.0
    one = Pace(typical, uneven=uneven, steps_ns=steps)
    if few or (steps and not in_turn):
        return one
    mean = float(np.median([r.mean() for r in runs if len(r) >= 16] or [d.mean()]))
    if in_turn and in_turn[0] == 1 and repeats >= 4:
        return replace(one, in_turn=in_turn)  # that many of several nodes don't fall into step
    if not in_turn and near >= _MOST and room < 1 + _FEW:
        return one  # now and then a message is late
    if not repeats and ((d < 0.5 * typical).mean() < _FEW or _whole_lengths(d, typical)):
        return one
    if _spread_of_counts(runs) > _STEADY:
        return one
    longest = float(np.quantile(d, 0.995))
    return Pace(longest, each=longest / mean, counted=True, in_turn=None if nodes > 1 else in_turn)


def _pieces(runs: list[np.ndarray]) -> list[np.ndarray]:
    """Up to 32 intervals in a row, each piece with a rate of its own: a sender may change it."""
    k = min(32, max(8, sum(map(len, runs)) // 16))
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


def _repeats_after(runs: list[np.ndarray]) -> int:
    """After how many messages the intervals repeat; 0 when they don't.

    Those of several nodes do, and those of a node that loses every fifth
    message. Those of one with uneven intervals don't.
    """
    alike, weight, n = np.zeros(_LONGEST_PATTERN + 1), np.zeros(_LONGEST_PATTERN + 1), 0
    for d in runs:
        lags = min(_LONGEST_PATTERN, len(d) // 4) + 1
        if lags < 4:
            continue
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
    if not n or alike.max() < 0.25 + 3.5 * n ** -0.5:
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
    if len(d) < 40:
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
    between, sizes = [b for b in between if len(b)], np.concatenate(sizes)
    if len(sizes) < 10:
        return None
    pace = _one_by_one(between)
    if pace.counted or not _whole_lengths(np.concatenate(between), pace.interval_ns):
        return None
    usual = int(np.bincount(sizes).argmax())
    whole = usual > 1 and (sizes == usual).mean() >= 0.5 and (sizes > usual).mean() <= 0.02
    each = float(usual) if whole else float(sizes.mean())
    most = usual if whole else math.ceil(np.quantile(sizes, 0.99))
    return replace(pace, each=each, together_ns=0.4 * apart, whole=whole, most=most,
                   vary=0.0 if whole else float(sizes.std()) / each)


def _take_turns(sizes: list[np.ndarray]) -> bool:
    """Whether sends with fewer messages come after every so many, not by chance."""
    usual = int(np.bincount(np.concatenate(sizes)).argmax()) if any(map(len, sizes)) else 0
    for k in range(2, _LONGEST_PATTERN + 1):
        same = n = 0
        for s in sizes:
            if len(s) < 2 * k:
                continue
            at = np.flatnonzero(s[:-k] != usual)
            same += int((s[at + k] == s[at]).sum())
            n += len(at)
        if n >= 10 and same >= 0.9 * n:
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
    if not period:
        return None
    # Of uneven intervals, a period a few percent off fits nearly as well: take the one they fit best.
    near = period * np.linspace(0.9, 1.1, 81)
    short = d[d <= 6 * period]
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
    fewer = once >= 0.9 * (1 - lost) - noise and twice <= once + 2 * noise and longer <= twice + noise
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
    """How many messages came, in pieces of time as long as eight of them take or,
    in a long recording, so long that there are at most MOST: and how much of each
    piece was a silence, which is told by itself."""

    MOST = 4096

    def __init__(self, first: int, mean_interval_ns: float) -> None:
        self.first, self.width = first, max(1, int(8 * mean_interval_ns))
        self.n = np.zeros(self.MOST, dtype=np.int64)
        self.silent = np.zeros(self.MOST, dtype=np.float64)
        self.noise = _noise_by_length(self.n[:0])  # judge() finds it

    def _place(self, times: np.ndarray) -> np.ndarray:
        at = (times - self.first) // self.width
        while at[-1] >= self.MOST:
            for name in ("n", "silent"):
                have = getattr(self, name)
                setattr(self, name, np.concatenate([have.reshape(-1, 2).sum(axis=1), np.zeros_like(have[::2])]))
            self.width *= 2
            at = (times - self.first) // self.width
        return at

    def add(self, times: np.ndarray) -> None:
        """Count messages with these sorted times."""
        at = self._place(times)
        at = at[at >= 0]
        if len(at):
            self.n[at[0]:at[-1] + 1] += np.bincount(at - at[0])

    def leave_out(self, start: int, end: int) -> None:
        """No message came from ``start`` to ``end``."""
        a, b = self._place(np.array([start, end], dtype=np.int64)).tolist()
        a = max(a, 0)
        if a == b:
            self.silent[a] += end - start
            return
        self.silent[a] += self.first + (a + 1) * self.width - start
        self.silent[a + 1:b] += self.width
        self.silent[b] += end - (self.first + b * self.width)

    def late(self, since: int, rate: float, at_most: int) -> int:
        """How many of the ``at_most`` messages that seem to be missing from a silence
        that began at ``since`` came right after it: so many more than usual did."""
        at = max(0, (since - self.first) // self.width)
        until = at + 2 + int((3 * at_most + 8) / rate / self.width)
        n, silent = self.n[at:until], self.silent[at:until]
        more = float(np.cumsum(n - rate * (self.width - silent)).max(initial=0.0))
        noise = self.noise(len(n))
        if more < max(3.0, 0.1 * at_most, 3 * noise):
            return 0  # no more than chance adds
        # The count of so many is a guess, too.
        return at_most if at_most - more <= max(0.02 * at_most, min(0.1 * at_most, 2 * noise)) else round(more)

    def judge(self, last: int, least_change: float) -> "Judged":
        """The usual rate, and the stretches with fewer or more messages than that
        by ``least_change`` (a share) or more, or as much as this topic's rate always varies."""
        used = int((last - self.first) // self.width) + 1
        n = self.n[:used].astype(np.float64)
        time = np.full(used, float(self.width))
        time[-1] = max(1.0, last - self.first - (used - 1) * self.width)
        time -= self.silent[:used]
        # Of a piece that was mostly silent, the rest says little.
        n, time = np.where(time >= 0.3 * self.width, n, 0), np.where(time >= 0.3 * self.width, time, 0)
        total, all_time = n.sum(), time.sum()
        if not total or not all_time:
            return Judged(0.0, [], [])
        # The rate of up to 64 groups of pieces, with 32 messages or more in each.
        by = max(1, used // 64, int(np.ceil(32 * all_time / total / self.width)))
        whole = used // by * by
        if whole < 4 * by:
            return Judged(total / all_time, [], [])
        in_group, long = n[:whole].reshape(-1, by).sum(axis=1), time[:whole].reshape(-1, by).sum(axis=1)
        full = long > 0.3 * by * self.width
        rates = in_group[full] / long[full]
        varies = _varies(rates)
        rate = _most_have(rates, min(0.1, max(0.04, 4 * varies)))
        rate = float(np.median(rates[np.abs(rates - rate) <= max(0.05, 2.5 * varies) * rate]))  # all that have it
        usual = rate * time
        self.noise = noise = _noise_by_length(n - usual)
        change = max(least_change, 4 * varies)
        fewer, more = (self._stretches(sign * (n - usual), usual, change, noise, n, time) for sign in (-1, 1))
        return Judged(rate, fewer, more)

    def _stretches(self, off, usual, change, noise, n, time) -> list["Stretch"]:
        """Where ``off`` adds up."""
        found = []
        run = None  # [first piece, sum, best sum, last piece of the best]
        gain = off - change / 2 * usual

        def end(first: int, last: int) -> None:
            total = off[first:last + 1].sum()
            least = max(4.0, change * usual[first:last + 1].sum(), 6 * noise(last + 1 - first))
            if total >= least:
                a = self.first + first * self.width
                found.append(Stretch(
                    a, int(min(a + (last + 1 - first) * self.width, self.first + len(n) * self.width
                               - self.width + time[-1] + self.silent[len(n) - 1])),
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


def _varies(rates: np.ndarray) -> float:
    """How much a rate always varies, as a share of it. What is gone in the average of
    two or four times in a row only comes from where they begin and end."""
    found = []
    for by in (1, 2, 4):
        r = rates[:len(rates) // by * by].reshape(-1, by).mean(axis=1)
        if by == 1 or len(r) >= 16:
            found.append(1.48 * float(np.median(np.abs(np.diff(r)))) / 2 ** 0.5 / rates.mean() if len(r) > 1 else 0.0)
    return min(found)


def _most_have(rates: np.ndarray, within: float) -> float:
    """The rate that the most have, give or take half of ``within``. The higher one, if two
    have it about as often: a node that stops halfway was there for half the time."""
    at = np.sort(rates[rates > 0])
    if not len(at):
        return 0.0
    n = np.searchsorted(at, (1 + within) * at, "right") - np.arange(len(at))
    most, best = n.max(), int(n.argmax())
    while len(higher := np.flatnonzero((at > at[best + n[best] - 1]) & (n >= max(4, 0.8 * most)))):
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

    def noise(length: int) -> float:
        by = max((b for b in scales if b <= length), default=None)
        return max(0.5, scales[by] * (length / by) ** 0.5) if by else 1.0

    return noise
