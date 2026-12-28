"""Multi-bag synchronized playback for the bridge (Sub-feature 2.1).

Wraps N :class:`PlaybackEngine` instances behind a single play/pause/stop
control surface. Each bag plays through its own engine so the timing
logic is reused; "synchronization" is achieved by staggering the start
times via per-bag offsets.

Topic namespacing
-----------------
Every emitted message has its topic name prefixed with the bag's
``bag_id`` (e.g. ``bag1:/imu/data``) before the user callback fires.
This is intentional: it keeps PlotJuggler happy (each prefixed topic
shows as its own trace) and the cross-bag-overlay UI gets the per-bag
provenance for free, without protocol-versioning the WebSocket
discovery message.

Offsets
-------
``offset_sec`` is in bag time: bag B with ``offset_sec=2.5`` starts once
2.5 s of playback has elapsed, i.e. after ``2.5 / speed`` seconds of wall
time, so when bag A is at content-time T, bag B is at content-time T-2.5
at any speed. ``speed`` is the rate the engines actually play at
(:class:`PlaybackEngine` clamps it to 0.1-20x). ``offset_sec < 0`` is
rejected — the natural inversion is "give bag A a positive offset" instead.
So is NaN or infinity.

Each offset is served once per session. A session begins at a play()
with no bag playing, paused or still waiting out its offset, and ends at
stop(), at seek(), or when every bag has finished. Within it, pause()
freezes the part of an offset not yet waited out, play() resumes waiting
only that part, and set_speed() rescales a wait in progress.
"""

from __future__ import annotations

import asyncio
import logging
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Coroutine

from resurrector.bridge.playback import PlaybackEngine, PlaybackState
from resurrector.core.part import naming
from resurrector.ingest.parser import Message

logger = logging.getLogger("resurrector.bridge.multibag")


@dataclass
class BagPlaybackConfig:
    """One bag's contribution to a multi-bag playback session.

    Attributes:
        bag_path: Path to the MCAP file.
        bag_id: Short identifier used in topic namespacing (e.g. ``"bag1"``).
            Must be non-empty and unique across the configs for one session.
        offset_sec: How far behind the session this bag starts, in bag-time
            seconds: it starts after ``offset_sec / speed`` seconds of wall
            time. ``0.0`` means "play immediately"; ``2.5`` means "start
            2.5 s later" at 1x and 1.25 s later at 2x. Negative values are
            rejected.
        label: Human-friendly display name (e.g. ``"Baseline run"``).
            Defaults to ``bag_id`` when empty.
    """
    bag_path: str | Path
    bag_id: str
    offset_sec: float = 0.0
    label: str = ""


@dataclass
class _PendingStart:
    """A bag still waiting out its start offset in the current session.

    Attributes:
        remaining_sec: Offset left to wait, in bag-time seconds (divided by
            speed to get the wall-clock sleep). Read whenever the delay is
            scheduled; updated whenever a running delay is cancelled.
        task: The running delay, or None while pause() holds the bag.
        deadline: ``loop.time()`` at which ``task`` starts the engine.
            ``task`` sleeps until this time rather than for a fixed delay,
            so it is the one record of when the bag starts.
        speed: Speed ``task`` was scheduled at, so the unserved wall-clock
            wait can be converted back to bag-time.
    """
    remaining_sec: float
    task: asyncio.Task | None = None
    deadline: float = 0.0
    speed: float = 1.0


# Multi-bag callback gets (bag_id, message). Single-bag PlaybackEngine
# callback was just (message,); this signature change is the visible
# difference for downstream consumers (server, viewer, etc.).
MultiBagMessageCallback = Callable[[str, Message], None]


def _validate_configs(configs: list[BagPlaybackConfig]) -> None:
    """Raise ValueError on a duplicate or empty bag_id, or an offset that isn't 0 or a positive number."""
    if not configs:
        raise ValueError("MultiBagPlayback requires at least one bag config")
    seen_ids: set[str] = set()
    for cfg in configs:
        if not cfg.bag_id:
            raise ValueError(f"BagPlaybackConfig.bag_id must be non-empty (got {cfg.bag_id!r})")
        if cfg.bag_id in seen_ids:
            raise ValueError(f"Duplicate bag_id {cfg.bag_id!r} in configs")
        seen_ids.add(cfg.bag_id)
        if not math.isfinite(cfg.offset_sec):
            raise ValueError(
                f"BagPlaybackConfig.offset_sec must be a number of seconds "
                f"(got {cfg.offset_sec} for bag_id={cfg.bag_id!r})."
            )
        if cfg.offset_sec < 0:
            raise ValueError(
                f"BagPlaybackConfig.offset_sec must be >= 0 "
                f"(got {cfg.offset_sec} for bag_id={cfg.bag_id!r}). "
                f"To play bag B before bag A, give bag A a positive offset instead."
            )


class MultiBagPlayback:
    """Synchronized playback of N MCAP bags with per-bag offsets.

    Args:
        configs: List of :class:`BagPlaybackConfig`. Order is preserved
            for the discovery payload but doesn't affect playback timing.
        speed: Playback speed, 0.1 to 20; beyond that the nearest end, as
            :attr:`speed` then says. Applied uniformly to all bags;
            changing the speed mid-session re-applies to every engine and
            rescales any start offset still being waited out.
        topics: Optional topic filter. Applied to ALL bags (each bag's
            engine sees only these topic names). Topics that don't exist
            in a particular bag are silently absent from that bag's stream.
        loop: When True, every bag loops independently. (No global
            cross-bag re-sync happens at loop boundaries — each bag's
            loop boundary is independent.)
        message_callback: Called for every message as ``cb(bag_id, msg)``.
            ``msg.topic`` is rewritten to the namespaced form
            (``"<bag_id>:<original_topic>"``) before the callback fires.

    Example::

        from resurrector.bridge.multibag import (
            BagPlaybackConfig, MultiBagPlayback,
        )

        configs = [
            BagPlaybackConfig(bag_path="run_a.mcap", bag_id="a"),
            BagPlaybackConfig(bag_path="run_b.mcap", bag_id="b", offset_sec=2.5),
        ]
        mp = MultiBagPlayback(
            configs=configs, speed=1.0,
            message_callback=lambda bid, m: print(bid, m.topic, m.timestamp_ns),
        )
        await mp.play()
        # ... later
        await mp.stop()
    """

    def __init__(
        self,
        configs: list[BagPlaybackConfig],
        speed: float = 1.0,
        topics: list[str] | None = None,
        loop: bool = False,
        message_callback: MultiBagMessageCallback | None = None,
    ):
        _validate_configs(configs)
        self._configs = configs
        self._topics = topics
        self._loop = loop
        self._callback = message_callback

        # Per-config engine, with a wrapping callback that tags bag_id +
        # rewrites msg.topic to the namespaced form. We use a closure
        # capture (bid=cfg.bag_id) so each lambda binds to the right id.
        self._engines: list[PlaybackEngine] = []
        for cfg in configs:
            bid = cfg.bag_id
            with naming(bag=bid):
                engine = PlaybackEngine(
                    bag_path=cfg.bag_path,
                    speed=speed,
                    topics=topics,
                    loop=loop,
                    message_callback=self._make_per_bag_callback(bid) if message_callback else None,
                )
            self._engines.append(engine)

        # Bags whose offset hasn't elapsed yet this session, by engine index.
        self._pending: dict[int, _PendingStart] = {}
        self._stopped = False

    # ----- Public API -----

    @property
    def configs(self) -> list[BagPlaybackConfig]:
        """The bag configs as supplied at construction time (order preserved)."""
        return list(self._configs)

    @property
    def speed(self) -> float:
        """The speed the bags play at."""
        return self._engines[0].speed

    @property
    def state(self) -> PlaybackState:
        """Combined state. PLAYING if any engine is playing; else the most-common state."""
        states = [e.state for e in self._engines]
        if any(s == PlaybackState.PLAYING for s in states):
            return PlaybackState.PLAYING
        if all(s == PlaybackState.STOPPED for s in states):
            return PlaybackState.STOPPED
        return PlaybackState.PAUSED

    def get_discovery_info(self) -> dict:
        """Return the WebSocket discovery payload describing the multi-bag session.

        Shape::

            {
                "bags": [
                    {"id": "a", "label": "Run A", "offset_sec": 0.0,
                     "duration_sec": 12.5, "topics": [...]},
                    ...
                ],
                "namespaced_topics": ["a:/imu/data", "a:/joint_states", "b:/imu/data", ...]
            }

        Clients (PlotJuggler, the built-in viewer) use ``namespaced_topics``
        to subscribe; the per-bag entries provide context for grouping/coloring.
        """
        bag_entries = []
        all_namespaced: list[str] = []
        for cfg, engine in zip(self._configs, self._engines):
            topics = engine.get_topics_info()
            namespaced = [f"{cfg.bag_id}:{t['name']}" for t in topics]
            all_namespaced.extend(namespaced)
            bag_entries.append({
                "id": cfg.bag_id,
                "label": cfg.label or cfg.bag_id,
                "offset_sec": cfg.offset_sec,
                "duration_sec": engine.duration_sec,
                "topics": topics,
            })
        return {"bags": bag_entries, "namespaced_topics": all_namespaced}

    async def play(self) -> None:
        """Start (or resume) playback of every bag, respecting per-bag offsets.

        From a stopped session, bags with ``offset_sec > 0`` start after
        ``offset_sec / speed`` wall seconds (a delayed engine.play() in an
        asyncio task) and the rest start now. After pause(), bags that had
        already started resume at once, bags still inside their offset
        wait only for the part pause() interrupted, and bags that reached
        their end stay there. Each offset is served
        once per session; stop() and seek() end the session. Returns
        immediately: playback runs in the background until stop() is
        called or the bags finish.
        """
        self._stopped = False
        fresh = not self._pending and all(
            e.state == PlaybackState.STOPPED for e in self._engines
        )
        if fresh:
            self._pending = {
                i: _PendingStart(remaining_sec=cfg.offset_sec)
                for i, cfg in enumerate(self._configs)
                if cfg.offset_sec > 0
            }

        for i, engine in enumerate(self._engines):
            pending = self._pending.get(i)
            if pending is None:
                # Offset already served (or zero): resumes a paused engine,
                # leaves a playing one alone. One that is stopped in a session
                # that goes on has finished, and play() would start it over.
                if fresh or engine.state != PlaybackState.STOPPED:
                    await self._naming(i, engine.play())
            elif pending.task is None:
                self._schedule_start(i, pending)
        logger.info(
            "MultiBagPlayback %s: %d bags, speed=%.2fx",
            "started" if fresh else "resumed", len(self._engines), self.speed,
        )

    async def pause(self) -> None:
        """Pause every engine, and hold any bag still waiting out its offset."""
        # Hold the delays and pause the engines in one synchronous run
        # (engine.pause() never suspends). A yield in between would let a
        # concurrent play() reschedule a held delay before the engines were
        # paused, ending with bag A paused while bag B goes on to start.
        # Each held bag keeps its unserved offset for the next play().
        cancelled = [t for p in self._pending.values() if (t := self._hold_start(p))]
        for i, engine in enumerate(self._engines):
            await self._naming(i, engine.pause())
        await asyncio.gather(*cancelled, return_exceptions=True)
        logger.info("MultiBagPlayback paused")

    async def stop(self) -> None:
        """Stop every engine and end the session, dropping any pending offsets."""
        self._stopped = True
        pending, self._pending = self._pending, {}
        tasks = [p.task for p in pending.values() if p.task is not None]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*[self._naming(i, e.stop()) for i, e in enumerate(self._engines)], return_exceptions=True)
        logger.info("MultiBagPlayback stopped")

    async def seek(self, t: float) -> None:
        """Move every bag to the same content-time and end the session.

        ``t`` is seconds from each bag's start, or a timestamp (epoch
        seconds) inside at least one of them. A bag that has no such time
        goes to its nearest end. Raises ValueError, and moves nothing, for a
        time in none of the bags.

        Every engine is left STOPPED at the target and offsets still being
        waited out are dropped, as with stop(). The next play() starts a
        fresh session from the new position, applying every bag's full
        offset again. Per-bag offsets are NOT applied to the seek target.
        """
        targets = self._targets(t)
        await self.stop()
        # On a stopped engine, seek_ns() only repositions, within the bag: it
        # doesn't restart playback and doesn't suspend.
        for i, (engine, target_ns) in enumerate(zip(self._engines, targets)):
            await self._naming(i, engine.seek_ns(target_ns))
        logger.info("MultiBagPlayback at %s s", ", ".join(f"{e.position_sec:.2f}" for e in self._engines))

    async def set_speed(self, speed: float) -> None:
        """Update speed on every engine, and rescale any running offset wait.

        A bag still inside its offset keeps the unserved bag-time and waits
        it out at the new speed. A wait held by pause() picks the new speed
        up at the next play().
        """
        # Neither engine.set_speed() nor the rescheduling suspends, so a
        # concurrent pause()/play() sees the speed change all or nothing.
        for i, engine in enumerate(self._engines):
            await self._naming(i, engine.set_speed(speed))
        cancelled = []
        for i, pending in self._pending.items():
            task = self._hold_start(pending)
            if task is not None:
                cancelled.append(task)
                self._schedule_start(i, pending)
        await asyncio.gather(*cancelled, return_exceptions=True)
        logger.info("MultiBagPlayback speed = %.2fx", self.speed)

    # ----- Internals -----

    async def _naming(self, index: int, call: Coroutine) -> None:
        """Run a call of one engine so that what it logs, and what the playback it starts logs, names the bag."""
        with naming(bag=self._configs[index].bag_id):
            await call

    def _targets(self, t: float) -> list[int]:
        """The bag time in nanoseconds that ``t`` is for each engine."""
        longest = max(self._engines, key=lambda e: e.duration_sec)
        if 0 <= t <= longest.duration_sec:
            return [e.metadata.start_time_ns + round(t * 1e9) for e in self._engines]
        within = [e for e in self._engines if e.metadata.start_time_sec <= t <= e.metadata.end_time_sec]
        return [(within or [longest])[0].resolve_time(t)] * len(self._engines)  # raises where no bag has it

    def _make_per_bag_callback(self, bag_id: str) -> Callable[[Message], None]:
        """Build the per-engine callback that tags + namespaces messages."""
        user_cb = self._callback
        if user_cb is None:
            return lambda _msg: None  # type: ignore[return-value]

        def _wrapper(msg: Message) -> None:
            # Rewrite the topic name to the namespaced form before fanout.
            # Mutating the dataclass is OK because the parser yields
            # fresh Message instances per message — we don't share refs.
            msg.topic = f"{bag_id}:{msg.topic}"
            user_cb(bag_id, msg)
        return _wrapper

    def _schedule_start(self, index: int, pending: _PendingStart) -> None:
        """Start waiting out ``pending.remaining_sec`` at the current speed."""
        engine = self._engines[index]
        # The engine's speed, not self._speed: the engine clamps it, and the
        # offset must elapse at the rate the bags actually play.
        pending.speed = engine.speed
        pending.deadline = (
            asyncio.get_running_loop().time() + pending.remaining_sec / pending.speed
        )
        pending.task = asyncio.create_task(self._delayed_play(index, engine, pending))

    @staticmethod
    def _hold_start(pending: _PendingStart) -> asyncio.Task | None:
        """Cancel a running offset wait, keeping its unserved bag-time.

        Returns the cancelled task for the caller to await, or None if the
        wait wasn't running.
        """
        task = pending.task
        if task is None:
            return None
        task.cancel()
        pending.task = None
        now = asyncio.get_running_loop().time()
        pending.remaining_sec = max(0.0, pending.deadline - now) * pending.speed
        return task

    async def _delayed_play(
        self, index: int, engine: PlaybackEngine, pending: _PendingStart,
    ) -> None:
        """Sleep until ``pending.deadline``, then start the bag's engine.

        The sleep is measured to the deadline from when it begins, so a loop
        stall between scheduling and this task's first step doesn't push the
        start back. pause(), set_speed(), stop() and seek() cancel this task.
        pause() keeps ``pending`` so the next play() reschedules what's left
        of the offset; set_speed() reschedules it at once.
        """
        loop = asyncio.get_running_loop()
        await asyncio.sleep(max(0.0, pending.deadline - loop.time()))
        if self._pending.get(index) is pending:
            del self._pending[index]
        if not self._stopped:
            await self._naming(index, engine.play())
