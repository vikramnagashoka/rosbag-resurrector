"""One connected client's outgoing messages, between the producer (the
playback loop, or the ROS thread in live mode) and its WebSocket.

A client reads as fast as its connection and its own code allow. What it
hasn't taken yet waits here, bounded by a message count and by bytes. When
that is full, the topics that take the most room are thinned: they go on with
every 2nd message, then every 4th, and so on until it fits. So a slow client
gets busy topics evenly spaced instead of with holes seconds long, and slow
topics whole. The drops are counted per topic so the server can tell it.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass


@dataclass(frozen=True)
class Outgoing:
    """A message in the form its client receives it."""
    topic: str
    timestamp_ns: int
    payload: str | bytes


class RateCap:
    """Lets at most ``max_hz`` messages a second through, per topic."""

    def __init__(self, max_hz: float | None):
        self._interval = 1.0 / max_hz if max_hz else 0.0
        self._due: dict[str, float] = {}

    def allows(self, topic: str, now: float) -> bool:
        """Whether a message arriving at ``now`` (seconds, any clock) may go."""
        if not self._interval:
            return True
        due = self._due.get(topic, now)
        # A little early is on time, so a topic at exactly the cap isn't cut
        # by timing jitter. Slots follow each other, not the messages, so the
        # average stays at the cap.
        if now < due - self._interval * 0.1:
            return False
        if now - due >= self._interval:
            due = now
        self._due[topic] = due + self._interval
        return True


class ClientQueue:
    """Bounded queue of :class:`Outgoing` messages. Thread-safe.

    Holds at most ``capacity`` messages and ``max_bytes``, and at least one
    message of each topic.
    """

    def __init__(self, capacity: int = 10_000, max_bytes: int = 64 * 1024 * 1024):
        self._capacity = max(1, capacity)
        self._max_bytes = max_bytes
        self._lock = threading.Lock()
        self._items: list[tuple[int, Outgoing]] = []  # (number within its topic, message)
        self._full = 0.0  # 0 = empty, 1 = full
        self._count: dict[str, int] = {}
        self._every: dict[str, int] = {}  # keep every n-th message; absent = all
        self._dropped: dict[str, int] = {}
        self.dropped_total = 0

    def _room(self, item: Outgoing) -> float:
        """The part of the queue ``item`` takes up."""
        return max(1 / self._capacity, len(item.payload) / self._max_bytes)

    def put(self, item: Outgoing) -> None:
        with self._lock:
            n = self._count[item.topic] = self._count.get(item.topic, -1) + 1
            if n % self._every.get(item.topic, 1):
                self._drop(item)
                return
            self._items.append((n, item))
            self._full += self._room(item)
            if self._full > 1.0 + 1e-9:
                self._thin()

    def _drop(self, item: Outgoing) -> None:
        self._dropped[item.topic] = self._dropped.get(item.topic, 0) + 1
        self.dropped_total += 1

    def _thin(self) -> None:
        """Make a quarter of the room free. A topic's first message always
        stays (0 is a multiple of anything): a latched topic has no other."""
        waiting: dict[str, int] = {}
        room: dict[str, float] = {}
        for _, item in self._items:
            waiting[item.topic] = waiting.get(item.topic, 0) + 1
            room[item.topic] = room.get(item.topic, 0.0) + self._room(item)
        while sum(room.values()) > 0.75:
            several = [t for t in room if waiting[t] > 1]
            if not several:
                break
            biggest = max(several, key=room.__getitem__)
            self._every[biggest] = self._every.get(biggest, 1) * 2
            waiting[biggest] //= 2
            room[biggest] /= 2
        kept = []
        for n, item in self._items:
            if n % self._every.get(item.topic, 1):
                self._drop(item)
            else:
                kept.append((n, item))
        self._items = kept
        self._full = sum(self._room(item) for _, item in kept)

    def take(self, limit: int) -> list[Outgoing]:
        """Up to ``limit`` of the messages waiting, oldest first."""
        with self._lock:
            if not self._items and not self._every:
                return []
            taken, before = self._items[:limit], self._full
            self._items = self._items[limit:]
            self._full -= sum(self._room(item) for _, item in taken)
            if not self._items:
                self._full = 0.0
            # Catching up: thin less. One step at a time, so a client that is
            # steadily slow settles at the spacing it can keep up with.
            if not self._items or self._full < 0.25 <= before:
                self._every = {t: n // 2 for t, n in self._every.items() if n > 2}
            return [item for _, item in taken]

    def take_dropped(self) -> dict[str, int]:
        """Messages dropped since the last call, by topic."""
        with self._lock:
            dropped, self._dropped = self._dropped, {}
            return dropped

    def clear(self) -> None:
        """Forget what is waiting, uncounted: a seek made it stale."""
        with self._lock:
            self._items = []
            self._full = 0.0

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)
