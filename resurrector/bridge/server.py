"""Resurrector Bridge WebSocket server.

Streams bag data (playback or live) over WebSocket, as flat JSON for the
built-in viewer and scripts and in PlotJuggler's own bridge protocol for
PlotJuggler. Includes REST endpoints for playback control and topic
discovery, and serves the built-in web viewer.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import json
import logging
import math
import socket
import threading
import time
import uuid
from dataclasses import replace
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, Response

from resurrector.bridge import plotjuggler
from resurrector.bridge.buffer import ClientQueue, Outgoing, RateCap
from resurrector.bridge.playback import PlaybackEngine, check_speed
from resurrector.bridge.protocol import (
    encode_dropped_message,
    encode_message,
    encode_status_message,
    encode_topics_message,
    stream_note,
)
from resurrector.bridge.recorder import BridgeRecorder, check_recording
from resurrector.dashboard.docs_page import add_docs
from resurrector.dashboard.known_names import fields, only_known_names, text as text_field, unknown_name
from resurrector.dashboard.origin_check import OriginCheck
from resurrector.ingest.latched import LatchedMessages, is_latched
from resurrector.ingest.parser import Message, TopicInfo

logger = logging.getLogger("resurrector.bridge.server")

# How often each client's waiting messages are sent. 50 Hz is as often as a
# screen usefully shows new data.
_SEND_EVERY_SEC = 0.02
# Sent before looking at the queue again, so a slow client's backlog stays in
# the queue, where it is thinned, and other clients get their turn.
_SEND_CHUNK = 200
_MAX_PORT = 65535
_NOT_PLAYBACK = "This bridge relays live topics, so there is no playback to control."


def port_problem(host: str, port: int, lowest: int = 1) -> str | None:
    """Why a bridge can't listen on ``host:port`` and what to do, or None if it can."""
    if not lowest <= port <= _MAX_PORT:
        return f"{port} isn't a port the bridge can use. Use a port from 1024 to {_MAX_PORT}, e.g. 9090."
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    this_machine = {"0.0.0.0": "127.0.0.1", "::": "::1"}.get(host, host)
    try:
        # Not only a bind: with SO_REUSEADDR macOS lets 127.0.0.1:9090 be bound
        # next to another program's 0.0.0.0:9090.
        with socket.socket(family, socket.SOCK_STREAM) as s:
            s.settimeout(1.0)
            taken = s.connect_ex((this_machine, port)) == 0
        if not taken:
            with socket.socket(family, socket.SOCK_STREAM) as s:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                s.bind((host, port))
            return None
    except socket.gaierror:
        return f"{host} isn't an address. Use 127.0.0.1 for this machine only, or 0.0.0.0 for the whole network."
    except OSError as e:
        if e.errno == errno.EACCES:
            return f"Port {port} needs administrator rights. Use a port from 1024 to {_MAX_PORT}, e.g. 9090."
        if e.errno == errno.EADDRNOTAVAIL:
            return (f"{host} isn't an address of this machine. Use 127.0.0.1 for this machine only, "
                    f"or 0.0.0.0 for the whole network.")
        if e.errno != errno.EADDRINUSE:
            return f"Can't listen on {host}, port {port}: {e.strerror or e}."
    other = port + 1 if port < _MAX_PORT else port - 1
    return f"Port {port} is already in use. Stop the program that uses it, or use another port, e.g. {other}."


def websocket_options() -> dict[str, Any]:
    """The WebSocket settings for ``uvicorn.run`` that a slow client needs."""
    options: dict[str, Any] = {
        # Compressing small messages one by one costs more time than it saves.
        "ws_per_message_deflate": False,
        # An answer to a ping waits behind the data on its way to the client.
        # Late isn't gone, and TCP notices a client that is.
        "ws_ping_timeout": None,
    }
    from uvicorn.protocols.websockets.auto import AutoWebSocketsProtocol

    # A send must wait while the client is behind, so its backlog stays in our
    # queue. uvicorn does that by itself from 0.53 on.
    if hasattr(AutoWebSocketsProtocol, "drain"):
        class LegacyWebSocket(AutoWebSocketsProtocol):
            """uvicorn up to 0.49: one waits, but a second (a ping, a pong, a
            reply) fails an assertion and the connection dies with 1011."""

            async def drain(self) -> None:
                if not hasattr(self, "_drain_turn"):
                    self._drain_turn = asyncio.Lock()
                async with self._drain_turn:
                    await super().drain()

        options["ws"] = LegacyWebSocket
    elif "pause_writing" not in vars(AutoWebSocketsProtocol):
        class UnpacedWebSocket(AutoWebSocketsProtocol):
            """uvicorn 0.50 to 0.52: a send never waits, so the backlog grows
            without a bound."""

            def pause_writing(self) -> None:
                self.writable.clear()

            def resume_writing(self) -> None:
                self.writable.set()

            def connection_lost(self, exc: Exception | None) -> None:
                self.writable.set()  # whoever waits finds the connection closed
                super().connection_lost(exc)

        options["ws"] = UnpacedWebSocket
    return options


class _Client:
    """One WebSocket connection: what it asked for and what waits for it."""

    def __init__(self, capacity: int, rate_cap: RateCap):
        self.id = uuid.uuid4().hex[:8]
        self.queue = ClientQueue(capacity)
        self.topics: set[str] | None = None  # None = all but the excluded
        self.excluded: set[str] = set()
        # Per-topic Polars filter expressions, validated at subscribe time.
        self.filters: dict[str, str] = {}
        # Those that turned out not to fit a topic's messages, and what to
        # tell the client about it, once.
        self.unfit: set[tuple[str, str]] = set()
        self.problems: list[dict[str, str]] = []
        self.plotjuggler = False
        self.plotjuggler_time = plotjuggler.ForwardClock()
        self.paused = False
        self.topics_seen = -1
        self.rate_cap = rate_cap

    def takes(self, topic: str) -> bool:
        """Whether this client is subscribed to ``topic``."""
        return not (self.paused or topic in self.excluded) and (self.topics is None or topic in self.topics)

    def wants(self, msg: Message, now: float | None = None) -> bool:
        """Whether ``msg`` goes to this client. Uses up a rate-cap slot if so,
        except for a latched message (``now`` is None): it isn't sent again."""
        if not self.takes(msg.topic):
            return False
        expr = self.filters.get(msg.topic)
        if expr:
            from resurrector.core.transforms import filter_message

            told = (msg.topic, expr) in self.unfit
            passes, problem = filter_message(msg.data, expr, explain=not told, timestamp_ns=msg.timestamp_ns)
            if problem:
                self.unfit.add((msg.topic, expr))
                self.problems.append({"topic": msg.topic, "reason": f"Messages that the filter {expr!r} can't be "
                                      f"applied to are held back: {problem}"})
            if not passes:
                return False
        return now is None or self.rate_cap.allows(msg.topic, now)


class BridgeServer:
    """Manages WebSocket connections, playback/live engine, and message routing."""

    def __init__(
        self,
        mode: str = "playback",
        bag_path: Path | None = None,
        speed: float = 1.0,
        topics: list[str] | None = None,
        max_rate_hz: float | None = None,
        buffer_size: int = 10_000,
        loop_playback: bool = False,
        record_path: Path | str | None = None,
        autoplay: bool = False,
        record_overwrite: bool = False,
    ):
        self.mode = mode
        self.bag_path = bag_path
        self.max_rate_hz = max_rate_hz
        self._buffer_size = buffer_size
        self._loop_playback = loop_playback
        self._autoplay = autoplay
        self._clients: list[_Client] = []
        # What each topic's JSON leaves out ("" = nothing), known once its
        # first message was seen. The version tells clients to look again.
        self._notes: dict[str, str] = {}
        self._topics_version = 0
        self._failed: dict[str, list] = {}  # topic: [messages that didn't decode, the first one's error]
        self._failed_latched: set[tuple] = set()  # which of them a bag has latched: each seek sends those again
        self._decoded: set[str] = set()  # topics with a message that did
        # What latched topics offer a client that subscribes now. A message
        # is either handed over from here or sent as it comes, not both.
        self._latched_topics: set[str] = set()
        self._latched = LatchedMessages()
        self._sending = threading.Lock()  # live messages come on the ROS thread
        self._last_ns = 0
        self._playback: PlaybackEngine | None = None
        self._live_topics = topics
        self._live_subscriber = None  # started with the server: needs rclpy
        self._recorder: BridgeRecorder | None = None
        self._record_error: str | None = None
        # Per-WS-connection event queue. Time-anchored events
        # (annotations, custom markers) are broadcast through these
        # queues so they're independent of the per-topic message queues.
        # Bounded at 100 events/connection — drop on full so a slow
        # client doesn't block the broadcast for everyone else.
        self._event_subscribers: list[asyncio.Queue] = []

        if mode == "playback" and bag_path:
            self._playback = PlaybackEngine(
                bag_path=bag_path,
                speed=speed,
                topics=topics,
                loop=loop_playback,
                message_callback=self._on_message,
            )

        self._rates = {t.name: t.frequency_hz or 0.0 for t in self.topic_infos()}
        for topic in self.topic_infos():
            self._note_latched(topic)

        # Optional record-while-streaming. In playback mode the source bag
        # gives every topic's schema and QoS up front; in live mode the
        # subscriber registers each topic as it finds it.
        if record_path is not None and (self._playback is not None or mode == "live"):
            check_recording(record_path, *([bag_path, self._playback.metadata.path] if self._playback else []),
                            overwrite=record_overwrite)
            self._recorder = BridgeRecorder(
                output_path=record_path,
                topic_info=self._playback.metadata.topics if self._playback else [],
            )

    def topic_infos(self) -> list[TopicInfo]:
        """The topics this bridge streams."""
        if self._playback:
            return self._playback.topics
        return self._live_subscriber.topics if self._live_subscriber else []

    def available_topics(self) -> list[dict[str, Any]]:
        """The topics this bridge streams, for discovery. ``note`` says what
        of a topic can't be plotted, where that is known."""
        if self._playback:
            topics = self._playback.get_topics_info()
        elif self._live_subscriber:
            topics = self._live_subscriber.get_available_topics()
        else:
            topics = []
        return [{**t, "note": note} if (note := self._notes.get(t["name"])) else t for t in topics]

    def _expected_rate(self, topic: str) -> float:
        """Messages a second playback sends of ``topic``; 0 where that isn't known (live)."""
        return self._playback.speed * self._rates.get(topic, 0.0) if self._playback else 0.0

    def _on_message(self, msg: Message) -> None:
        """Called by PlaybackEngine or LiveSubscriber for each message.

        Fans out to (a) each client that wants it and (b) the optional
        recorder. In live mode this runs on the ROS thread. Encoded only if a
        client takes it, once for all of them.

        Recorder writes happen in this thread, not on a background queue, so
        a slow disk DOES backpressure the message callback — acceptable
        since recording is opt-in.
        """
        latched = msg.topic in self._latched_topics
        again = self._playback is not None and self._playback.replaying
        if failed := msg.data.get("_parse_error", False):
            counted = again
            if latched and self._playback:
                which = (msg.topic, msg.publish_time_ns, msg.sequence)
                counted = which in self._failed_latched
                self._failed_latched.add(which)
            if not counted:
                self._failed.setdefault(msg.topic, [0, msg.data.get("_error", "")])[0] += 1
        # By the first message, or the first that decodes.
        if msg.topic not in self._notes or not failed and msg.topic not in self._decoded:
            before, note = self._notes.get(msg.topic, ""), stream_note(msg.data)
            self._notes[msg.topic] = note
            if not failed:
                self._decoded.add(msg.topic)
            if note != before:
                logger.info("%s: %s", msg.topic, note or "messages decode now.")
                self._topics_version += 1

        now = self._playback.due(msg) if self._playback else time.monotonic()
        with self._sending:
            if self._playback and msg.timestamp_ns < self._last_ns:
                self._latched.clear()  # the bag starts again
            self._last_ns = msg.timestamp_ns
            if latched:
                self._latched.add(msg.topic, msg.topic, msg, lambda: msg.data)
            self._send(msg, [c for c in list(self._clients) if c.wants(msg, None if latched else now)])

        if self._recorder is not None and msg.raw_data and not again:
            try:
                self._recorder.record(
                    msg.topic, msg.timestamp_ns, msg.raw_data, msg.publish_time_ns, msg.sequence)
            except Exception as e:
                # Never let a recorder error kill the streaming path. Said
                # once: a full disk would fail every message after it too.
                self._record_error = f"Recording to {self._recorder.output_path} stopped: {e}"
                logger.error("%s", self._record_error)
                self.close_recorder()

    @staticmethod
    def _send(msg: Message, clients: list[_Client]) -> None:
        text: str | None = None
        for client in clients:
            if client.plotjuggler:
                if (payload := msg.raw_data) is None:
                    continue  # a damaged ROS 1 message, with no CDR form
            else:
                if text is None:
                    text = encode_message(msg.topic, msg.data, msg.timestamp_ns / 1e9)
                payload = text
            client.queue.put(Outgoing(msg.topic, msg.timestamp_ns, payload))

    def _note_latched(self, topic: TopicInfo) -> None:
        if is_latched(topic.name, topic.channel_metadata):
            with self._sending:
                self._latched_topics.add(topic.name)

    @contextlib.contextmanager
    def _subscribing(self, client: _Client):
        """While the block changes what ``client`` takes: then hand it the
        latest messages of the latched topics that it doesn't have yet, as a ROS
        publisher does. Timed now, like any other message that arrives now."""
        with self._sending:
            has = {id(m) for m in self._latched.messages() if client in self._clients and client.wants(m)}
            yield
            now_ns = self._playback.current_timestamp_ns if self._playback else time.time_ns()
            for msg in self._latched.messages():
                if id(msg) not in has and client.wants(msg):
                    self._send(replace(msg, timestamp_ns=now_ns), [client])

    def status(self) -> dict[str, Any]:
        """The ``/api/status`` body."""
        extra: dict[str, Any] = {
            "clients": len(self._clients),
            "dropped": sum(c.queue.dropped_total for c in self._clients),
            "max_rate_hz": self.max_rate_hz,
            "skipped_by_max_rate": sum(sum(c.rate_cap.skipped.values()) for c in self._clients),
            "failed_to_decode": {t: {"messages": n, "first_error": e} for t, (n, e) in self._failed.copy().items()},
        }
        errors = [self._record_error]
        if self._playback is None:
            if self._live_subscriber:
                extra["waiting"] = self._live_subscriber.waiting
            state = {"mode": self.mode, "state": "running"}
        else:
            engine = self._playback
            errors.append(engine.error)
            extra.update(position_sec=engine.position_sec, duration_sec=engine.duration_sec,
                         loop=self._loop_playback)
            state = {"mode": "playback", "state": engine.state.value, "speed": engine.speed,
                     "timestamp_sec": engine.current_timestamp_sec, "progress": engine.progress}
        if any(errors):
            extra["error"] = " ".join(e for e in errors if e)
        return encode_status_message(**state, **extra)

    async def seek(self, t: float) -> dict[str, Any]:
        """Go to ``t`` (see ``PlaybackEngine.resolve_time``) and say where
        playback now is. Raises ValueError when ``t`` is outside the bag."""
        await self._playback.seek(t)
        # From before the jump. Playback hands over what is latched there.
        self._latched.clear()
        for client in list(self._clients):
            client.queue.clear()
        return {"status": "seeked", "timestamp": self._playback.current_timestamp_sec,
                "position_sec": self._playback.position_sec, "state": self._playback.state.value}

    async def set_speed(self, v: float) -> dict[str, Any]:
        """Play at ``v`` and say the speed applied. Raises ValueError for
        what isn't a speed."""
        await self._playback.set_speed(check_speed(v))
        reply = {"status": "speed_changed", "speed": self._playback.speed}
        if not math.isclose(v, reply["speed"]):
            reply["note"] = f"{v:g}x is outside 0.1x to 20x, so it plays at {reply['speed']:g}x."
        return reply

    # ----- Live mode -----

    def start_live(self) -> None:
        """Subscribe to the ROS topics. Raises ImportError without rclpy."""
        from resurrector.bridge.live import LiveSubscriber

        self._live_subscriber = LiveSubscriber(
            topics=self._live_topics,
            message_callback=self._on_message,
            on_topic_discovered=self._on_live_topic,
        )
        self._live_subscriber.start()
        waiting = self._live_subscriber.waiting
        if waiting:
            logger.warning("Nobody publishes %s yet. The bridge relays it as soon as someone does.",
                           ", ".join(waiting))
        elif not self._live_subscriber.topics:
            logger.warning("No ROS topics are being published yet. The bridge relays them as they appear.")

    def _on_live_topic(self, info: TopicInfo) -> None:
        self._topics_version += 1
        self._note_latched(info)
        if self._recorder is not None:
            self._recorder.register_topic_info(info)

    def stop_live(self) -> None:
        if self._live_subscriber is not None:
            self._live_subscriber.stop()
            self._live_subscriber = None

    async def broadcast_event(
        self,
        topic: str,
        timestamp_ns: int,
        text: str,
        kind: str = "annotation",
    ) -> int:
        """Broadcast a time-anchored event to every connected WebSocket client.

        Wire format::

            {"type": "event", "topic": "/imu/data",
             "timestamp_ns": 1234567890, "text": "spike here",
             "kind": "annotation"}

        Clients (PlotJuggler via custom plugin, the built-in viewer.js)
        render these as vertical event lines on time-series plots at
        the matching timestamp.

        Args:
            topic: Topic name to anchor the event to. Use empty string
                ``""`` for bag-global events that should appear on every plot.
            timestamp_ns: Event timestamp.
            text: Free-text caption shown on the marker.
            kind: ``"annotation"`` (default), ``"alert"``, ``"bookmark"``,
                or any custom string. Clients can choose to filter / style
                by kind.

        Returns:
            Number of subscribers the event was broadcast to (best-effort —
            queues that are full silently drop the event).
        """
        msg = {
            "type": "event",
            "topic": topic,
            "timestamp_ns": int(timestamp_ns),
            "text": text,
            "kind": kind,
        }
        delivered = 0
        for q in list(self._event_subscribers):
            try:
                q.put_nowait(msg)
                delivered += 1
            except asyncio.QueueFull:
                # Slow client; drop the event for them rather than blocking
                logger.debug("Event queue full for one subscriber; dropping")
        return delivered

    def close_recorder(self) -> None:
        """Flush + close the recorder if one is attached. Idempotent.

        Called from the FastAPI lifespan shutdown handler so the MCAP
        finishes cleanly with a summary index. If the process is killed
        before this runs, the file is still readable but won't have a
        summary — readers iterate messages, ``get_summary()`` returns None.
        """
        if self._recorder is not None:
            self._recorder.close()
            self._recorder = None

    def create_app(self) -> FastAPI:
        """Build the FastAPI application with all routes."""
        bridge = self  # Closure reference

        @contextlib.asynccontextmanager
        async def lifespan(_app: FastAPI):
            if bridge.mode == "live":
                bridge.start_live()
            elif bridge._autoplay and bridge._playback:
                await bridge._playback.play()
            try:
                yield
            finally:
                # The producer first: a closed recorder takes no messages.
                if bridge._playback:
                    await bridge._playback.stop()
                bridge.stop_live()
                bridge.close_recorder()

        app = FastAPI(
            title="Resurrector Bridge",
            description="WebSocket bridge for rosbag data streaming",
            docs_url=None, redoc_url=None, lifespan=lifespan,
            dependencies=[Depends(only_known_names)],
        )
        add_docs(app)
        app.add_middleware(
            CORSMiddleware,
            allow_origin_regex=".*",  # every origin that OriginCheck lets through
            allow_methods=["*"],
            allow_headers=["*"],
        )
        app.add_middleware(OriginCheck)

        # --- REST endpoints ---

        @app.get("/api/topics")
        async def get_topics() -> dict[str, Any]:
            return encode_topics_message(bridge.available_topics())

        @app.get("/api/metadata")
        async def get_metadata() -> dict[str, Any]:
            if bridge._playback:
                meta = bridge._playback.metadata
                return {
                    "mode": "playback",
                    "bag_path": str(bridge.bag_path),
                    "duration_sec": meta.duration_sec,
                    "start_time_sec": meta.start_time_ns / 1e9,
                    "end_time_sec": meta.end_time_ns / 1e9,
                    "message_count": meta.message_count,
                    "topic_count": len(meta.topics),
                }
            return {"mode": bridge.mode}

        @app.get("/api/status")
        async def get_status() -> dict[str, Any]:
            return bridge.status()

        not_playback = {"error": _NOT_PLAYBACK}

        @app.post("/api/playback/play")
        async def playback_play():
            """Start or resume. At the end of the bag, start again from the beginning."""
            if bridge._playback:
                await bridge._playback.play()
                return {"status": bridge._playback.state.value}
            return JSONResponse(not_playback, 400)

        @app.post("/api/playback/pause")
        async def playback_pause():
            if bridge._playback:
                await bridge._playback.pause()
                return {"status": bridge._playback.state.value}
            return JSONResponse(not_playback, 400)

        @app.post("/api/playback/seek")
        async def playback_seek(t: float = Query(
            description="Seconds from the bag's start, or a timestamp (epoch seconds) inside the bag",
        )):
            """Go to a time in the bag. The answer says where playback now is."""
            if not bridge._playback:
                return JSONResponse(not_playback, 400)
            try:
                return await bridge.seek(t)
            except ValueError as e:
                return JSONResponse({"error": str(e)}, 400)

        @app.post("/api/playback/speed")
        async def playback_speed(v: float = Query(
            description="Speed factor, 0.1 to 20. A value beyond that plays at the nearest end.",
        )):
            """Change the speed. The answer gives the speed applied."""
            if not bridge._playback:
                return JSONResponse(not_playback, 400)
            try:
                return await bridge.set_speed(v)
            except ValueError as e:
                return JSONResponse({"error": str(e)}, 400)

        @app.post("/api/events")
        async def broadcast_event_endpoint(payload: dict[str, Any]):
            """POST a time-anchored event for fan-out to every WS client.

            Body: ``{topic, timestamp_ns, text, kind?}``. ``text`` and
            ``timestamp_ns`` are required; ``topic`` defaults to ``""``
            (bag-global), ``kind`` defaults to ``"annotation"``.

            Returns the number of WS subscribers the event was delivered to.
            Cross-process integrations (the dashboard's annotation creation,
            CLI tooling, custom alert pipelines) all converge through this
            single endpoint.
            """
            payload = fields(payload, "topic", "timestamp_ns", "text", "kind")
            text = text_field(payload, "text").strip()
            if not text:
                return JSONResponse({"error": "'text' is required"}, 400)
            try:
                ts_ns = int(payload["timestamp_ns"])
            except KeyError:
                return JSONResponse({"error": "'timestamp_ns' is required"}, 400)
            except (TypeError, ValueError, OverflowError):
                return JSONResponse({"error": "'timestamp_ns' must be integer"}, 400)
            topic, kind = text_field(payload, "topic"), text_field(payload, "kind", "annotation")
            n = await bridge.broadcast_event(topic, ts_ns, text, kind)
            return {"status": "broadcast", "subscribers": n}

        # --- WebSocket endpoint ---

        # Also at the root: PlotJuggler's dialog suggests ws://127.0.0.1:9090.
        @app.websocket("/")
        @app.websocket("/ws")
        async def websocket_endpoint(ws: WebSocket):
            await ws.accept()
            await bridge._serve_client(ws)

        # --- Serve web viewer ---
        web_dir = Path(__file__).parent / "web"

        @app.get("/")
        async def serve_viewer():
            return HTMLResponse((web_dir / "index.html").read_text(encoding="utf-8"))

        @app.get("/viewer.js")
        async def serve_viewer_js():
            return Response(
                (web_dir / "viewer.js").read_text(encoding="utf-8"),
                media_type="application/javascript",
            )

        return app

    async def _serve_client(self, ws: WebSocket) -> None:
        """Run one accepted WebSocket connection until it closes."""
        client = _Client(self._buffer_size, RateCap(self.max_rate_hz, self._expected_rate))
        with self._subscribing(client):
            self._clients.append(client)
        # Per-connection event queue; bounded so a slow consumer
        # doesn't pile up unbounded memory.
        event_queue: asyncio.Queue = asyncio.Queue(maxsize=100)
        self._event_subscribers.append(event_queue)
        logger.info("Client %s connected", client.id)

        async def send_loop():
            next_note = 0.0
            thinned: set[str] = set()  # topics the log has named
            while True:
                batch = client.queue.take(_SEND_CHUNK)
                if client.plotjuggler:
                    for frame in plotjuggler.data_frames(
                        (m.topic, client.plotjuggler_time(m.timestamp_ns), m.payload) for m in batch
                    ):
                        await ws.send_bytes(frame)
                else:
                    for m in batch:
                        await ws.send_text(m.payload)
                if client.problems:
                    problems, client.problems = client.problems, []
                    await ws.send_text(json.dumps({"type": "error", "kind": "filter_failed", "details": problems}))
                if client.topics_seen != self._topics_version and not client.plotjuggler:
                    client.topics_seen = self._topics_version
                    await ws.send_text(json.dumps(encode_topics_message(self.available_topics())))
                if more := set(client.rate_cap.skipped) - thinned:
                    thinned |= more
                    logger.info("Client %s gets part of %s: more than --max-rate %g messages a second. "
                                "/api/status counts what is left out.",
                                client.id, ", ".join(sorted(more)), self.max_rate_hz)
                now = time.monotonic()
                if now >= next_note and (dropped := client.queue.take_dropped()):
                    next_note = now + 1.0
                    total = client.queue.dropped_total
                    logger.warning(
                        "Client %s can't keep up: %s of its messages dropped so far, spread evenly.",
                        client.id, f"{total:,}",
                    )
                    if not client.plotjuggler:
                        await ws.send_text(json.dumps(encode_dropped_message(dropped, total)))
                # Sending to a fast client doesn't yield, so always sleep.
                await asyncio.sleep(0 if batch else _SEND_EVERY_SEC)

        async def event_loop():
            """Drain the per-connection event queue and forward over WS."""
            while True:
                event = await event_queue.get()
                if not client.plotjuggler:
                    await ws.send_text(json.dumps(event))

        async def receive_loop():
            while True:
                message = await ws.receive()
                if message["type"] == "websocket.disconnect":
                    raise WebSocketDisconnect(message.get("code", 1000), message.get("reason"))
                try:  # as text or as bytes, which some JSON libraries write
                    command = json.loads(message.get("text") or message.get("bytes") or "")
                except (ValueError, RecursionError):
                    command = None
                if not isinstance(command, dict):
                    reply = _invalid_command('a command is a JSON object, such as {"type": "subscribe", "topics": []}')
                elif "command" in command:
                    reply = self._plotjuggler_command(client, command)
                else:
                    reply = await self._client_command(client, command)
                if reply is not None:
                    await ws.send_text(json.dumps(reply))

        # The connection is over as soon as any loop returns or raises.
        # Usually that is receive_loop seeing the disconnect; send_loop and
        # event_loop only notice on a failed send, which never comes while
        # playback is paused or no events arrive. Waiting for all three (gather)
        # left the handler running forever, so uvicorn's graceful
        # shutdown never finished and SIGTERM couldn't stop the bridge.
        tasks = [
            asyncio.create_task(send_loop()),
            asyncio.create_task(receive_loop()),
            asyncio.create_task(event_loop()),
        ]
        try:
            done, _ = await asyncio.wait(
                tasks, return_when=asyncio.FIRST_COMPLETED,
            )
            for t in done:
                error = None if t.cancelled() else t.exception()
                # RuntimeError is starlette's for sending on a closed socket.
                if error is not None and not isinstance(error, (WebSocketDisconnect, RuntimeError)):
                    logger.warning("Client %s disconnected: %r", client.id, error)
                    await ws.close(code=1011)
        finally:
            self._clients.remove(client)
            self._event_subscribers.remove(event_queue)
            logger.info("Client %s disconnected", client.id)
            for t in tasks:
                t.cancel()
            for t in (await asyncio.wait(tasks))[0]:
                t.cancelled() or t.exception()  # looked at, so asyncio doesn't log it

    async def _client_command(self, client: _Client, cmd: dict[str, Any]) -> dict[str, Any] | None:
        """Handle a command in the bridge's own protocol. Returns a message
        for the client when something about it is wrong.

        ``subscribe`` says all of what the client wants, topics and filters:
        the ones before are gone. Without ``topics`` that is every topic."""
        kind, topics, filters = cmd.get("type"), cmd.get("topics") or [], cmd.get("filters") or {}
        known = _FIELDS.get(kind) if isinstance(kind, str) else None
        if known and (problem := unknown_name(cmd, ("type", *known), f"{kind} command")):
            return _invalid_command(problem)
        if not isinstance(topics, list) or not isinstance(filters, dict) or not all(isinstance(t, str) for t in topics):
            return _invalid_command('topics is a list of names and filters an object of {"/topic": "expression"}')
        if kind == "subscribe":
            # Optional per-topic filter expressions. Validate each at
            # subscribe time; reject the whole subscribe with an error
            # message rather than silently ignoring bad expressions.
            invalid = _invalid_filters(filters)
            if invalid:
                return {"type": "error", "kind": "subscribe_invalid_filter",
                        "details": [{"topic": t, "reason": r} for t, r in invalid]}
            with self._subscribing(client):
                client.topics = set(topics) or None
                client.excluded.clear()
                client.filters = dict(filters)  # like the topics: a subscribe says all of what it wants
                client.unfit.clear()  # asked again, told again
            logger.info("Client %s subscribed to %s (filters: %d)",
                        client.id, topics or "all", len(client.filters))
            if self._playback:  # in live mode a topic can still appear
                unknown = {*topics, *filters} - {t.name for t in self.topic_infos()}
                if unknown:
                    return {"type": "error", "kind": "unknown_topic", "details": [
                        {"topic": t, "reason": "this bridge doesn't stream it"} for t in sorted(unknown)
                    ]}
        elif kind == "unsubscribe":
            for t in topics:
                client.filters.pop(t, None)
            if not topics:  # everything
                client.topics = set()
            elif client.topics is None:
                client.excluded.update(topics)
            else:
                client.topics -= set(topics)
        elif kind == "playback_control":
            action = cmd.get("action")
            try:
                reason = await self._control(action, cmd)
            except (TypeError, ValueError, OverflowError) as e:
                reason = str(e)
            if reason:
                return {"type": "error", "kind": "playback_control",
                        "details": [{"action": action, "reason": reason}]}
        else:
            return _invalid_command(f"the bridge has no command of type {kind!r}: it takes subscribe, unsubscribe "
                                    "and playback_control")
        return None

    async def _control(self, action: Any, cmd: dict[str, Any]) -> str | None:
        """Do what a ``playback_control`` command says. Returns what the
        client has to know about it, where it isn't what it asked for."""
        if not self._playback:
            return _NOT_PLAYBACK
        argument = {"seek": "timestamp", "speed": "value"}.get(action) if isinstance(action, str) else None
        if argument and cmd.get(argument) is None:
            return f'{action} needs a "{argument}"'
        if action == "play":
            await self._playback.play()
        elif action == "pause":
            await self._playback.pause()
        elif action == "seek":
            await self.seek(float(cmd["timestamp"]))
        elif action == "speed":
            return (await self.set_speed(float(cmd["value"]))).get("note")
        else:
            return f"there is no action {action!r}, only play, pause, seek and speed"
        return None

    def _plotjuggler_command(self, client: _Client, cmd: dict[str, Any]) -> dict[str, Any]:
        """Answer a command in PlotJuggler's protocol (see
        :mod:`resurrector.bridge.plotjuggler`). The first one switches this
        connection from JSON text to binary frames."""
        if not client.plotjuggler:
            client.plotjuggler = True
            client.topics = set()  # nothing until it subscribes
            client.queue.clear()   # JSON text queued before
            logger.info("Client %s is PlotJuggler", client.id)
            for topic in self.topic_infos():
                if why := plotjuggler.problem(topic):
                    logger.warning("%s isn't offered to PlotJuggler: %s.", topic.name, why)
        name = cmd.get("command")
        if not isinstance(cmd.get("topics") or [], list):
            return plotjuggler.reply(cmd, "error", message="topics is a list of names.")
        if name == "get_topics":
            return plotjuggler.topics_reply(cmd, self.topic_infos())
        if name == "subscribe":
            reply, accepted = plotjuggler.subscribe_reply(cmd, self.topic_infos())
            with self._subscribing(client):
                client.topics.update(accepted)
            logger.info("Client %s subscribed to %s", client.id, accepted)
            return reply
        if name == "unsubscribe":
            client.topics -= {t for t in cmd.get("topics") or [] if isinstance(t, str)}
        elif name in ("pause", "resume"):
            with self._subscribing(client):
                client.paused = name == "pause"
        elif name != "heartbeat":
            return plotjuggler.reply(cmd, "error", message=f"This bridge has no command {name!r}.")
        return plotjuggler.reply(cmd)


_FIELDS = {"subscribe": ("topics", "filters"), "unsubscribe": ("topics",),
           "playback_control": ("action", "timestamp", "value")}


def _invalid_command(reason: str) -> dict[str, Any]:
    return {"type": "error", "kind": "invalid_command", "details": [{"reason": reason}]}


def _invalid_filters(filters: dict[str, Any]) -> list[tuple[str, str]]:
    """``(topic, reason)`` for each filter expression that can't be used."""
    from resurrector.core.transforms import evaluate_message_filter

    invalid: list[tuple[str, str]] = []
    for topic, expr in filters.items():
        if not isinstance(expr, str):
            invalid.append((topic, "filter must be a string"))
        else:
            try:
                evaluate_message_filter({}, expr)  # as playback will, up to its first message
            except ValueError as e:
                invalid.append((topic, str(e)))
    return invalid


def create_bridge_app(
    mode: str = "playback",
    bag_path: Path | None = None,
    speed: float = 1.0,
    topics: list[str] | None = None,
    max_rate_hz: float | None = None,
    buffer_size: int = 10_000,
    loop_playback: bool = False,
    record_path: Path | str | None = None,
    autoplay: bool = False,
    record_overwrite: bool = False,
) -> FastAPI:
    """Factory function to create a configured bridge app.

    Args:
        max_rate_hz: At most this many messages a second of each topic, to
            each client. None sends every message.
        buffer_size: Messages that may wait for a slow client before every
            other one is dropped.
        record_path: Optional MCAP destination. Every message relayed by the
            bridge is also written there, once, whatever clients ask for.
            ValueError if it is the bag being played.
        autoplay: Start playing with the server instead of waiting for
            ``POST /api/playback/play``.
        record_overwrite: Replace a file at ``record_path``. Otherwise one
            that is there raises FileExistsError.
    """
    bridge = BridgeServer(
        mode=mode,
        bag_path=bag_path,
        speed=speed,
        topics=topics,
        max_rate_hz=max_rate_hz,
        buffer_size=buffer_size,
        loop_playback=loop_playback,
        record_path=record_path,
        autoplay=autoplay,
        record_overwrite=record_overwrite,
    )
    return bridge.create_app()
