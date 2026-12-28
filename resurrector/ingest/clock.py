"""A recorder's clock that was set back during a recording.

From then on every log time is too early. Judged as they are, all topics seem to
overlap themselves: thousands of messages missing on one, a rate that rose on the
next, and what is really lost after that isn't seen. So the health check judges
times without the step back (:meth:`Clock.undo`), tells the step once, and gives
the log times of what it finds (:meth:`Clock.log_time`).

A clock set forward is a silence that every topic shares, and told as one.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass

import numpy as np

from resurrector.ingest.pace import FAR_NS

# So many messages in a row have to be older than those before them: a queue that
# was written late holds one topic's, or a few.
_IN_A_ROW, _AT_THE_END = 20, 5


@dataclass(frozen=True)
class Step:
    """One time that the clock was set back."""
    before: int  # the last log time before it, and the first one after it
    after: int
    from_ns: int  # the same moment in times without the steps
    shift: int  # what is added to the log times from here on

    @property
    def back_ns(self) -> int:
        return self.before - self.after


class Clock:
    """The steps back that were found: ``min_back_ns`` or more, and not so far
    that the clock was simply not set (:data:`FAR_NS`)."""

    def __init__(self, min_back_ns: float = 0) -> None:
        self.min_back_ns = max(1, min_back_ns)
        self.steps: list[Step] = []

    @property
    def shift(self) -> int:
        return self.steps[-1].shift if self.steps else 0

    def log_time(self, ns: int) -> int:
        """The log time of a time without the steps."""
        shift = next((s.shift for s in reversed(self.steps) if ns >= s.from_ns), 0)
        return ns - shift

    def undo(
        self, messages: Iterable[tuple], last_of: Callable[[str], int | None],
    ) -> Iterator[tuple]:
        """``messages``, tuples of (topic, log time, size, header.stamp) in the order they
        were written, with times that go on where the clock was set back. ``last_of`` gives a
        topic's last time so far: where topics are stored one after the other, the times step
        back too, but no topic falls behind its own."""
        least, shift, newest, old = self.min_back_ns, 0, 0, 0  # older than ``old``: a step back
        held: list[tuple] = []
        for m in messages:
            t = m[1] + shift
            if t >= old:
                if held:
                    for late in held:
                        yield _moved(late, shift)
                    held = []
                if t > newest:
                    newest, old = t, t - least
                yield _moved(m, shift) if shift else m
                continue
            if not m[1] or newest - t > FAR_NS:  # no clock at all, which is told elsewhere
                if m[1]:
                    newest, old = t, t - least
                yield _moved(m, shift) if shift and m[1] else m
                continue
            held.append(m)
            if len(held) < _IN_A_ROW:
                continue
            shift, newest = self._decide(held, newest, shift, last_of)
            old = newest - least
            for late in held:
                yield _moved(late, shift)
            held = []
        if len(held) >= _AT_THE_END:
            shift, _ = self._decide(held, newest, shift, last_of)
        for late in held:
            yield _moved(late, shift)

    def _decide(self, held: list[tuple], newest: int, shift: int, last_of) -> tuple[int, int]:
        """The shift for the held messages, and the newest time with them."""
        behind = False
        for topic, t in {m[0]: m[1] for m in reversed(held)}.items():  # the first of each
            last = last_of(topic)
            behind = behind or last is not None and last - (t + shift) >= self.min_back_ns
        times = [m[1] for m in held]
        if behind:
            shift = self.add(newest - shift, times[0], shift)
        return shift, max(times) + shift

    def add(self, before: int, after: int, shift: int) -> int:
        """Note a step from log time ``before`` to ``after``, and return the new shift."""
        new = shift + before - after + 1
        self.steps.append(Step(before, after, after + new, new))
        return new


def _moved(m: tuple, shift: int) -> tuple:
    topic, t, size, stamp = m
    if not shift or not t:
        return m
    if stamp and abs(t - stamp) < abs(t + shift - stamp):
        stamp += shift  # of the same clock, so it was set back with it
    return topic, t + shift, size, stamp


def undo_in(times: dict[str, np.ndarray], min_back_ns: float) -> tuple[dict[str, np.ndarray], Clock]:
    """:meth:`Clock.undo` for whole topics, each one's log times in the order they were
    written. Their order between topics isn't known, so the clock was set back where at
    least half of them, and more than one if there is more than one, step back together."""
    clock = Clock(min_back_ns)
    steps = {topic: found for topic, t in times.items() if (found := _own_steps(t, clock.min_back_ns))}
    if not steps:
        return times, clock
    moved = {topic: t.copy() for topic, t in times.items()}
    leader = max(steps, key=lambda topic: len(times[topic]))
    for _, before, after in steps[leader]:
        together = {}
        for topic, found in steps.items():
            for at, b, a in found:
                if min(b, before) - max(a, after) >= 0.5 * max(b - a, before - after):
                    together[topic] = at, b, a
                    break
        fast = [topic for topic, t in times.items() if len(t) >= _IN_A_ROW]
        if len(together) < max(min(2, len(times)), len([t for t in fast if t in together or _spans(times[t], before, after)]) / 2):
            continue
        before, after = max(b for _, b, _ in together.values()), min(a for _, _, a in together.values())
        start = min(int(times[topic][0]) for topic in together if len(times[topic]))
        old, new = clock.shift, clock.add(before, after, clock.shift)
        for topic, t in times.items():
            if topic in together:
                t, at = moved[topic], together[topic][0]
                t[at:] += np.where(t[at:] > 0, new - old, 0)
            elif len(t) and t.min() >= after and t.max() < start:
                moved[topic] += new - old  # it began after the clock was set
    return moved, clock


def _spans(t: np.ndarray, before: int, after: int) -> bool:
    """Whether a topic has messages on both sides of a step, by its first and last one."""
    return bool(t[0] <= before and t[-1] >= after)


def _own_steps(t: np.ndarray, least: float) -> list[tuple[int, int, int]]:
    """``(index of the first message after it, last time before, first after)`` for every
    place where a topic's times step back and stay behind."""
    if len(t) < 2:
        return []
    found, start = [], 0
    for i in (np.flatnonzero(np.diff(t) <= -least) + 1).tolist():
        if i < start + 1:
            continue
        before = int(t[start:i].max())
        after = t[i:i + _IN_A_ROW]
        if 0 < t[i] and before - t[i] <= FAR_NS and len(after) >= 2 and after.max() <= before - least:
            found.append((i, before, int(t[i])))
            start = i
    return found
