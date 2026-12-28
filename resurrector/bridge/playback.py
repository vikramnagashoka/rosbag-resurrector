"""Bag playback engine — replay MCAP data with timing control.

Reads messages from an MCAP file and replays them respecting the original
timing, scaled by a configurable speed factor. Supports play, pause, seek,
and speed changes.
"""

from __future__ import annotations

import asyncio
import enum
import math
import time
from bisect import bisect_left
from pathlib import Path
from typing import Callable

from resurrector.core.bag_text import sec_text
from resurrector.core.part import part_logger
from resurrector.ingest.latched import is_latched
from resurrector.ingest.parser import MCAPParser, Message, BagMetadata, TopicInfo, parse_bag, resolve_bag_path

logger = part_logger("resurrector.bridge.playback")

# Longest the playback loop may run without yielding to the event loop when
# it's behind schedule. Bounds pause/HTTP/WebSocket latency during catch-up.
_MAX_HOLD_SEC = 0.005
# Longest single sleep while waiting for the next message, so pause and speed
# changes apply at once in a gap between messages too.
_MAX_SLEEP_SEC = 0.05

MIN_SPEED, MAX_SPEED = 0.1, 20.0


def _first_ns(epoch_sec: float) -> int:
    """The first nanosecond whose time in seconds is ``epoch_sec``. That float
    is the time of some 250 of them, and the message meant can be any."""
    near = round(epoch_sec * 1e9) - 512
    return near + bisect_left(range(near, near + 1024), epoch_sec, key=lambda ns: ns / 1e9)


def check_speed(speed: float) -> float:
    """The speed playback will run at when asked for ``speed``: the nearest
    one in 0.1x to 20x. Raises ValueError for what isn't a speed."""
    if not math.isfinite(speed) or speed <= 0:
        raise ValueError(f"Speed must be a number from {MIN_SPEED:g} to {MAX_SPEED:g}, got {speed:g}.")
    return max(MIN_SPEED, min(speed, MAX_SPEED))


class PlaybackState(enum.Enum):
    STOPPED = "stopped"
    PLAYING = "playing"
    PAUSED = "paused"


class PlaybackEngine:
    """Replays a bag's messages with timing control.

    The playback loop is an asyncio coroutine that integrates cleanly
    with FastAPI/uvicorn's event loop.
    """

    def __init__(
        self,
        bag_path: str | Path,
        speed: float = 1.0,
        topics: list[str] | None = None,
        loop: bool = False,
        message_callback: Callable[[Message], None] | None = None,
    ):
        self._bag_path = resolve_bag_path(bag_path)
        self._parser = parse_bag(self._bag_path)  # converts a .bag or .db3, or finds its copy
        self._metadata: BagMetadata = self._parser.get_metadata()
        self._speed = check_speed(speed)
        self._topics = topics
        self._loop = loop
        self._callback = message_callback
        self._state = PlaybackState.STOPPED
        self._pause_event = asyncio.Event()
        self._pause_event.set()  # Not paused initially
        self._current_timestamp_ns: int = self._metadata.start_time_ns
        # The message last given to the callback, as (time, how many came
        # before it at that time), where this pass over the bag began, and
        # what earlier ones covered: (from, up to) in the same terms.
        self._at: tuple[int, int] = (self._current_timestamp_ns, -1)
        self._pass_start = self._at
        self._played: list[tuple[tuple[int, int], tuple[int, int]]] = []
        self._task: asyncio.Task | None = None
        self._stop_requested = False
        self.error: str | None = None  # why the last run ended early
        # Timing reference for the playback loop. Exposed as instance
        # attributes so pause→resume can re-zero them; otherwise the
        # wall clock advances during pause but bag time doesn't, and
        # resume races through every queued message at max speed
        # trying to "catch up."
        self._wall_start: float = 0.0
        self._bag_start_ns: int = self._current_timestamp_ns

    @property
    def metadata(self) -> BagMetadata:
        return self._metadata

    @property
    def state(self) -> PlaybackState:
        return self._state

    @property
    def speed(self) -> float:
        return self._speed

    @property
    def progress(self) -> float:
        """0.0 to 1.0 progress through the bag."""
        duration = self._metadata.end_time_ns - self._metadata.start_time_ns
        if duration <= 0:
            return 0.0
        elapsed = self._current_timestamp_ns - self._metadata.start_time_ns
        return max(0.0, min(1.0, elapsed / duration))

    @property
    def current_timestamp_ns(self) -> int:
        return self._current_timestamp_ns

    @property
    def current_timestamp_sec(self) -> float:
        return self._current_timestamp_ns / 1e9

    @property
    def duration_sec(self) -> float:
        return self._metadata.duration_sec

    @property
    def position_sec(self) -> float:
        """Seconds from the bag's start."""
        return max(0, self._current_timestamp_ns - self._metadata.start_time_ns) / 1e9

    @property
    def topics(self) -> list[TopicInfo]:
        """The topics this engine plays: the bag's, or the ones it was given."""
        return [t for t in self._metadata.topics if self._topics is None or t.name in self._topics]

    def get_topics_info(self) -> list[dict]:
        """Return metadata of the topics being played, for discovery."""
        return [
            {
                "name": t.name,
                "type": t.message_type,
                "count": t.message_count,
                "hz": t.frequency_hz,
            }
            for t in self.topics
        ]

    def resolve_time(self, t: float) -> int:
        """The bag time in nanoseconds a user means by ``t``.

        Seconds from the bag's start, or a timestamp inside the bag. In a bag
        recorded in simulation time, where a number can be both, it is
        seconds from the start. Raises ValueError when it is neither.
        """
        meta = self._metadata
        if 0 <= t <= meta.duration_sec:
            return meta.start_time_ns + round(t * 1e9)
        if meta.start_time_sec <= t <= meta.end_time_sec:
            return _first_ns(t)
        raise ValueError(
            f"{t:.10g} is outside the bag. Give seconds from its start, 0 to {meta.duration_sec:.3f}, "
            f"or a timestamp from {meta.start_time_sec:.3f} to {meta.end_time_sec:.3f}."
        )

    @property
    def replaying(self) -> bool:
        """Whether the message now given to the callback was given to it
        before, by an earlier pass over this part of the bag: a loop, a seek
        back, or Play at the end."""
        return any(start <= self._at < end for start, end in self._played)

    def due(self, msg: Message) -> float:
        """When ``msg`` should go out, on the ``time.monotonic()`` clock. The
        loop sends what is due in small bursts, so the time now says less."""
        return self._wall_start + (msg.timestamp_ns - self._bag_start_ns) / (self._speed * 1e9)

    async def play(self) -> None:
        """Start or resume playback. At the end of the bag it starts again
        from the beginning."""
        if self._state == PlaybackState.PAUSED and self._task is not None:
            # Re-zero the timing reference so the loop's sleep_time
            # calc doesn't count paused wall-time as elapsed. Set BEFORE
            # the event so the loop never observes stale values.
            self._wall_start = time.monotonic()
            self._bag_start_ns = self._current_timestamp_ns
            self._pause_event.set()
            self._state = PlaybackState.PLAYING
            logger.info("Playing at %gx from %.2f s", self._speed, self.position_sec)
            return

        if self._state == PlaybackState.PLAYING:
            return

        if self._current_timestamp_ns >= self._metadata.end_time_ns:
            self._current_timestamp_ns = self._metadata.start_time_ns
        self._start()

    def _start(self) -> None:
        """Play from the current position."""
        self._stop_requested = False
        # A pause that landed on the previous run's final message leaves the
        # event cleared after the run ends STOPPED; re-arm it or the new
        # task waits forever while state reports PLAYING.
        self._pause_event.set()
        self._state = PlaybackState.PLAYING
        self.error = None
        self._task = asyncio.create_task(self._run())
        logger.info("Playing at %gx from %.2f s", self._speed, self.position_sec)

    async def pause(self) -> None:
        """Pause playback."""
        if self._state != PlaybackState.PLAYING:
            return
        self._pause_event.clear()
        self._state = PlaybackState.PAUSED
        logger.info("Paused at %.2f s", self.position_sec)

    async def seek(self, t: float) -> None:
        """Go to ``t``, seconds from the bag's start or a timestamp inside it.
        Raises ValueError for any other time (see :meth:`resolve_time`)."""
        await self.seek_ns(self.resolve_time(t))

    async def seek_ns(self, target_ns: int) -> None:
        """Go to a bag time, clamped to the bag (see :meth:`resolve_time`).
        Playing goes on from there, paused stays paused."""
        state = self._state
        await self.stop()

        target_ns = max(self._metadata.start_time_ns, min(target_ns, self._metadata.end_time_ns))
        self._current_timestamp_ns = target_ns

        if state == PlaybackState.PLAYING:
            self._start()
        else:
            self._state = state
        logger.info("Moved to %.2f s", self.position_sec)

    async def set_speed(self, speed: float) -> None:
        """Change playback speed, as :func:`check_speed` allows it."""
        self._speed = check_speed(speed)
        if self._state == PlaybackState.PLAYING:
            # Re-anchor pacing at the current position, as resume does.
            # Otherwise the loop measures the whole elapsed bag span against
            # the new speed: a speed-up replays it as one burst, a slow-down
            # sleeps for seconds before the next message.
            self._wall_start = time.monotonic()
            self._bag_start_ns = self._current_timestamp_ns
        logger.info("Speed set to %gx", self._speed)

    async def stop(self) -> None:
        """Stop playback entirely."""
        self._stop_requested = True
        self._pause_event.set()  # Unblock if paused
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        self._state = PlaybackState.STOPPED

    async def _run(self) -> None:
        """The playback loop, ending in STOPPED with the reason in ``error``
        when the bag can't be read any further (a damaged chunk, a drive that
        went away). It used to die with the state still saying "playing"."""
        try:
            await self._playback_loop()
        except Exception as e:
            self.error = f"Playback stopped at {sec_text(self.position_sec)} s: {e}"
            self._state = PlaybackState.STOPPED
            logger.error("%s", self.error)

    def _begin_pass(self) -> None:
        """Note what the last pass covered, joined with what overlaps it."""
        start, (at_ns, n) = self._pass_start, self._at
        end = (at_ns, n + 1)
        apart = []
        for a, b in self._played:
            if b < start or end < a:
                apart.append((a, b))
            else:
                start, end = min(a, start), max(b, end)
        self._played = [*apart, (start, end)]
        self._pass_start = self._at = (self._current_timestamp_ns, -1)

    async def _hand_over_latched(self, parser: MCAPParser) -> None:
        """Before playing on from the middle of the bag, give out what latched
        topics published earlier: a node started now would get the static
        transforms and the map."""
        latched = [t.name for t in self.topics if is_latched(t.name, t.channel_metadata)]
        if not latched or not self._callback or self._current_timestamp_ns <= self._metadata.start_time_ns:
            return
        # In a thread: maps are megabytes each, and the bag may hold hundreds.
        for msg in await asyncio.to_thread(parser.latched_at, self._current_timestamp_ns, latched):
            await self._pause_event.wait()
            self._callback(msg)

    async def _playback_loop(self) -> None:
        """Core playback loop: iterate messages with timing control.

        Parsing is synchronous and an already-set ``_pause_event.wait()``
        returns without suspending, so when decode can't keep up with
        ``speed`` nothing in the loop yields on its own. It must yield at
        least every ``_MAX_HOLD_SEC`` or it holds the event loop until the
        bag ends: HTTP pause/stop are ignored, WebSocket sends stall, and
        other engines in a MultiBagPlayback can't start.
        """
        while not self._stop_requested:
            pass_start_ns = self._current_timestamp_ns
            self._begin_pass()

            # Create a fresh parser for each loop iteration (to support seek)
            parser = MCAPParser(self._parser.path)
            await self._hand_over_latched(parser)

            self._wall_start = last_yield = time.monotonic()
            self._bag_start_ns = self._current_timestamp_ns
            emitted = 0

            for msg in parser.read_messages(
                topics=self._topics,
                start_time_ns=self._current_timestamp_ns,
            ):
                if time.monotonic() - last_yield >= _MAX_HOLD_SEC:
                    # Behind schedule: yield periodically (not per message,
                    # which measurably slows a playback that is already
                    # behind) so the rest of the event loop stays live.
                    await asyncio.sleep(0)
                    last_yield = time.monotonic()

                while True:
                    # Wait if paused
                    await self._pause_event.wait()

                    if self._stop_requested:
                        return

                    # Read instance attrs so pause→resume's re-zeroed clock
                    # and a new speed take effect before this message.
                    sleep_time = self.due(msg) - time.monotonic()
                    if sleep_time <= 0.001:  # Only sleep if > 1ms
                        break
                    # The position moves on through a gap between messages.
                    self._current_timestamp_ns = max(
                        self._current_timestamp_ns,
                        msg.timestamp_ns - int(sleep_time * self._speed * 1e9),
                    )
                    await asyncio.sleep(min(sleep_time, _MAX_SLEEP_SEC))
                    last_yield = time.monotonic()

                self._current_timestamp_ns = msg.timestamp_ns
                at_ns, n = self._at
                self._at = (msg.timestamp_ns, n + 1 if msg.timestamp_ns == at_ns else 0)
                emitted += 1

                if self._callback:
                    self._callback(msg)

            if emitted == 0 and pass_start_ns <= self._metadata.start_time_ns:
                # A full pass from the start produced nothing (the topic
                # filter matches no messages). Looping would re-open the bag
                # forever without awaiting: a permanent event-loop freeze.
                self.error = (f"{self._bag_path.name} has no messages"
                              f"{' on ' + ', '.join(self._topics) if self._topics else ''}, so there is nothing to play.")
                logger.warning("%s", self.error)
                self._state = PlaybackState.STOPPED
                return

            # Bag finished
            if self._loop and not self._stop_requested:
                self._current_timestamp_ns = self._metadata.start_time_ns
                logger.info("Reached the end of the bag, starting again")
                await asyncio.sleep(0)
                continue
            else:
                # The end, not the last message's time: with a topic filter
                # that can be earlier, and play() rewinds from the end.
                self._current_timestamp_ns = self._metadata.end_time_ns
                self._state = PlaybackState.STOPPED
                logger.info("Reached the end of the bag. Play starts it again.")
                return
