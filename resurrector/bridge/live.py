"""Live ROS 2 topic relay via rclpy.

Subscribes to topics of a running ROS 2 system and hands each message to a
callback in the form a bag would give it: the CDR bytes as they arrived, and
the fields decoded by the same decoders playback uses. rclpy only has to
provide the type support; its own Python message objects are never built.

rclpy comes with ROS 2, not from PyPI, and is importable only where ROS 2's
``setup.bash`` was sourced. :func:`rclpy_problem` says what is missing.
"""

from __future__ import annotations

import importlib
import logging
import os
import re
import sys
import threading
import time
from typing import Any, Callable

from mcap.records import Schema

from resurrector.core.capabilities import (
    FROZEN_ROS2_FIX, ROS2_INSTALL_DOCS, import_problem, ros2_setup_script, sourced_ros_distro,
)
from resurrector.core.invocation import command_line, frozen_name, install_kind
from resurrector.ingest.parser import Message, TopicInfo, _choose_decoder, _decode_with, _FailureLog

logger = logging.getLogger("resurrector.bridge.live")

_DISCOVER_EVERY_SEC = 0.5
# ROS 2's own bookkeeping, relayed only when asked for by name.
_INTERNAL_TOPICS = {"/rosout", "/parameter_events"}
_MAX_LATCHED = 100  # per topic: every static broadcaster's last message fits


def is_rclpy_available() -> bool:
    """Check if rclpy is importable."""
    return import_problem("rclpy") is None


def rclpy_problem() -> str | None:
    """Why live mode can't run in this Python and how to fix it, or None if it can."""
    try:
        import rclpy  # noqa: F401
        return None
    except Exception as e:  # one built for another Python can fail in any way
        why = str(e).splitlines()[0]
    return f"Live mode requires rclpy, the ROS 2 Python client. {_ros2_fix(why)}"


def _ros2_fix(why: str) -> str:
    if install_kind() == "frozen":
        return FROZEN_ROS2_FIX.format(name=frozen_name())
    distro = sourced_ros_distro()
    if distro:
        here = f"{sys.version_info.major}.{sys.version_info.minor}"
        built_for = re.search(r"python(3\.\d+)", os.environ.get("PYTHONPATH", ""))
        if built_for and built_for[1] != here:
            return (
                f"ROS 2 {distro} is sourced, but its packages are for Python {built_for[1]} and this is "
                f"Python {here}. Install Resurrector in a venv made with python{built_for[1]} and run it there."
            )
        return f"ROS 2 {distro} is sourced, but this Python can't import it: {why}."
    setup = ros2_setup_script()
    if setup:
        return f"ROS 2 isn't sourced in this shell. Run `source {setup}`, then the same command again."
    return (
        f"pip can't install it: it comes with ROS 2 ({ROS2_INSTALL_DOCS}). Install that, run "
        f"`source /opt/ros/<distro>/setup.bash`, and start this from the same shell. "
        f"To replay a recording without ROS: {command_line('bridge', 'playback', 'BAG')}"
    )


class LiveSubscriber:
    """Subscribe to live ROS 2 topics and relay their messages.

    Runs rclpy in a background thread; callbacks are called on it. New topics
    are looked for every half second, so a topic that starts publishing later
    is picked up, and each subscription takes the QoS its publishers offer:
    a latched topic (``/tf_static``, ``/map``) delivers its last message even
    though it was sent before the bridge started.
    """

    def __init__(
        self,
        topics: list[str] | None = None,
        message_callback: Callable[[Message], None] | None = None,
        on_topic_discovered: Callable[[TopicInfo], None] | None = None,
    ):
        """Construct a live subscriber.

        Args:
            topics: Topics to subscribe to; None or empty means every topic
                being published, except hidden ones, ``/rosout`` and
                ``/parameter_events``.
            message_callback: Called with each message, ``raw_data`` included.
                Its time is when it arrived, as in a recorded bag: header
                stamps are missing on some types and can be on another clock.
            on_topic_discovered: Called once per topic, before its first
                message, with its definition and QoS (what
                ``BridgeRecorder.register_topic_info`` takes).
        """
        problem = rclpy_problem()
        if problem:
            raise ImportError(problem)

        import rclpy

        self._callback = message_callback
        self._on_topic_discovered = on_topic_discovered
        self._requested = [t if t.startswith("/") else f"/{t}" for t in topics or []]
        self._subscriptions: dict[str, tuple[tuple[bool, bool], Any]] = {}
        self._topics: dict[str, TopicInfo] = {}
        self._problems: dict[str, tuple[str, str]] = {}  # topic: (type, why it can't be relayed)
        self._failures = _FailureLog()
        self._spin_thread: threading.Thread | None = None
        self._running = False

        self._owns_context = not rclpy.ok()
        if self._owns_context:
            _init_rclpy()
        self._node = rclpy.create_node("resurrector_bridge")
        logger.info("Created ROS 2 node: resurrector_bridge")

    # ----- What is being relayed -----

    @property
    def topics(self) -> list[TopicInfo]:
        """The topics subscribed to so far."""
        return sorted(self._topics.values(), key=lambda t: t.name)

    @property
    def waiting(self) -> list[str]:
        """Requested topics nobody publishes yet."""
        return [t for t in self._requested if t not in self._topics and t not in self._problems]

    def get_available_topics(self) -> list[dict[str, Any]]:
        """``{"name", "type"}`` of every topic this bridge relays, plus the
        ones it can't, with a ``note`` that says why."""
        found = [{"name": t.name, "type": t.message_type} for t in self.topics]
        found += [{"name": t, "type": kind, "note": why} for t, (kind, why) in sorted(self._problems.items())]
        found += [{"name": t, "type": "", "note": "Waiting for a publisher."} for t in self.waiting]
        return found

    # ----- Lifecycle -----

    def start(self) -> None:
        """Subscribe to what is being published and start the rclpy thread."""
        if self._running:
            return
        self._discover()
        self._running = True
        self._spin_thread = threading.Thread(target=self._spin_loop, daemon=True)
        self._spin_thread.start()
        logger.info("Live subscriber started")

    def stop(self) -> None:
        """Shutdown rclpy node and spin thread."""
        import rclpy

        self._running = False
        if self._spin_thread:
            self._spin_thread.join(timeout=5.0)
        self._node.destroy_node()
        if self._owns_context and rclpy.ok():
            rclpy.shutdown()
        self._failures.close()
        logger.info("Live subscriber stopped")

    def _spin_loop(self) -> None:
        """Background thread: deliver messages, look for new topics."""
        import rclpy
        from rclpy.executors import SingleThreadedExecutor

        executor = SingleThreadedExecutor()
        executor.add_node(self._node)
        next_look = time.monotonic() + _DISCOVER_EVERY_SEC
        while self._running and rclpy.ok():
            try:
                executor.spin_once(timeout_sec=0.1)
                if time.monotonic() >= next_look:
                    self._discover()
                    next_look = time.monotonic() + _DISCOVER_EVERY_SEC
            except Exception as e:  # one bad message or topic mustn't end the relay
                if self._running and rclpy.ok():
                    logger.error("Live relay error: %s", e)
        executor.shutdown()

    # ----- Subscriptions -----

    def _discover(self) -> None:
        """Subscribe to the wanted topics that have a publisher, and again to
        one whose publishers' QoS no longer fits its subscription."""
        for name, types in self._node.get_topic_names_and_types():
            if self._requested:
                if name not in self._requested:
                    continue
            elif name in _INTERNAL_TOPICS or any(part.startswith("_") for part in name.split("/")):
                continue
            if name in self._problems or not types:
                continue
            try:
                self.subscribe(name, types[0])
            except Exception as e:  # the other topics still get relayed
                self._problems[name] = (types[0], f"Can't be relayed: {e}")
                logger.warning("%s: %s", name, self._problems[name][1])

    def subscribe(self, topic: str, msg_type: str | None = None) -> None:
        """Subscribe to a topic someone publishes. Does nothing when nobody
        does (its type and QoS aren't known then) or it is subscribed already."""
        publishers = self._node.get_publishers_info_by_topic(topic)
        if not publishers:
            return
        qos_key = _offered(publishers)
        current = self._subscriptions.get(topic)
        if current is not None:
            if current[0] == qos_key:
                return
            self._node.destroy_subscription(self._subscriptions.pop(topic)[1])

        msg_type = msg_type or publishers[0].topic_type
        msg_class = _import_msg_class(msg_type)
        if msg_class is None:
            self._problems[topic] = (msg_type, (
                f"Can't be relayed: {msg_type} isn't available in this shell. Source the workspace "
                f"that builds it (source <workspace>/install/setup.bash) and start the bridge again."
            ))
            logger.warning("%s: %s", topic, self._problems[topic][1])
            return

        info = self._topics.get(topic)
        if info is None:
            info = TopicInfo(
                name=topic, message_type=msg_type,
                message_count=0,  # unknown for live
                schema_encoding="ros2msg", schema_data=message_definition(msg_type, msg_class),
                channel_metadata={"offered_qos_profiles": _qos_profiles(publishers)},
            )
            self._topics[topic] = info
            if self._on_topic_discovered:
                self._on_topic_discovered(info)

        schema = Schema(id=1, name=msg_type, encoding="ros2msg", data=info.schema_data.encode())
        decoder, _, _ = _choose_decoder(msg_type, schema)

        def on_message(raw: bytes) -> None:
            if self._callback:
                self._callback(Message(
                    topic=topic, timestamp_ns=time.time_ns(), raw_data=raw,
                    data=_decode_with(decoder, msg_type, raw, self._failures),
                ))

        self._subscriptions[topic] = (qos_key, self._node.create_subscription(
            msg_class, topic, on_message, _qos_profile(*qos_key), raw=True,
        ))
        logger.info("Subscribed to %s (%s)", topic, msg_type)

    def unsubscribe(self, topic: str) -> None:
        """Unsubscribe from a topic."""
        if topic in self._subscriptions:
            self._node.destroy_subscription(self._subscriptions.pop(topic)[1])
            self._topics.pop(topic, None)
            logger.info("Unsubscribed from %s", topic)


def _init_rclpy() -> None:
    import rclpy

    try:
        from rclpy.signals import SignalHandlerOptions
    except ImportError:  # before Humble
        rclpy.init()
    else:
        # Ctrl+C belongs to the web server, which then stops this too.
        rclpy.init(signal_handler_options=SignalHandlerOptions.NO)


def _offered(publishers: list[Any]) -> tuple[bool, bool]:
    """``(reliable, latched)``: the strictest QoS every publisher satisfies.
    Asking for more than one offers would get nothing from it."""
    from rclpy.qos import DurabilityPolicy, ReliabilityPolicy

    profiles = [p.qos_profile for p in publishers]
    return (
        all(q.reliability == ReliabilityPolicy.RELIABLE for q in profiles),
        all(q.durability == DurabilityPolicy.TRANSIENT_LOCAL for q in profiles),
    )


def _qos_profile(reliable: bool, latched: bool) -> Any:
    from rclpy.qos import DurabilityPolicy, HistoryPolicy, QoSProfile, ReliabilityPolicy

    return QoSProfile(
        reliability=ReliabilityPolicy.RELIABLE if reliable else ReliabilityPolicy.BEST_EFFORT,
        durability=DurabilityPolicy.TRANSIENT_LOCAL if latched else DurabilityPolicy.VOLATILE,
        history=HistoryPolicy.KEEP_LAST,
        depth=_MAX_LATCHED,
    )


def _qos_profiles(publishers: list[Any]) -> str:
    """The publishers' QoS as rosbag2 stores it in a channel's
    ``offered_qos_profiles``, so ``ros2 bag play`` publishes with it."""
    def duration(name: str, value: Any) -> str:
        sec, nsec = divmod(value.nanoseconds, 1_000_000_000)
        return f"  {name}:\n    sec: {sec}\n    nsec: {nsec}\n"

    entries: list[str] = []
    for q in (p.qos_profile for p in publishers):
        entry = (
            f"- history: {q.history.value}\n  depth: {q.depth}\n"
            f"  reliability: {q.reliability.value}\n  durability: {q.durability.value}\n"
            + duration("deadline", q.deadline) + duration("lifespan", q.lifespan)
            + f"  liveliness: {q.liveliness.value}\n"
            + duration("liveliness_lease_duration", q.liveliness_lease_duration)
            + f"  avoid_ros_namespace_conventions: {str(bool(q.avoid_ros_namespace_conventions)).lower()}\n"
        )
        if entry not in entries:
            entries.append(entry)
    return "".join(entries)


# rosidl's names for the types .msg files spell differently.
_MSG_NAMES = {"double": "float64", "float": "float32", "boolean": "bool", "octet": "byte"}


def _msg_field_type(kind: str) -> str:
    """A field type as rclpy reports it, in .msg syntax:
    ``sequence<double, 3>`` is ``float64[<=3]``."""
    suffix = ""
    if m := re.fullmatch(r"sequence<(.+?)(?:, (\d+))?>", kind):
        kind, suffix = m[1], f"[<={m[2]}]" if m[2] else "[]"
    elif m := re.fullmatch(r"(.+)\[(\d+)\]", kind):
        kind, suffix = m[1], f"[{m[2]}]"
    kind = re.sub(r"<(\d+)>$", r"<=\1", kind)  # string<16>
    return _MSG_NAMES.get(kind, kind) + suffix


def message_definition(msg_type: str, msg_class: Any) -> str:
    """The full .msg definition of a type, in the form rosbag2 embeds in a
    bag: its fields, then every type it uses after a ``MSG: pkg/Type`` line.

    Built from rclpy's own field lists, which every type has, including the
    ones a package defines in .idl and installs no .msg file for. Constants
    and default values aren't in them; no reader needs those to decode.
    """
    blocks: list[str] = []
    done: set[str] = set()

    def add(name: str, cls: Any) -> None:
        if name in done:
            return
        done.add(name)
        fields = {n: _msg_field_type(t) for n, t in cls.get_fields_and_field_types().items()}
        text = "".join(f"{t} {n}\n" for n, t in fields.items()) or f"# {name} has no fields\n"
        blocks.append(text if not blocks else f"MSG: {name}\n{text}")
        for kind in fields.values():
            nested = kind.partition("[")[0]
            if "/" in nested:
                nested_class = _import_msg_class(nested)
                if nested_class is not None:
                    add(nested, nested_class)

    package, _, name = msg_type.partition("/")
    add(f"{package}/{name.rpartition('/')[2]}", msg_class)
    return ("=" * 80 + "\n").join(blocks)


def _import_msg_class(msg_type: str) -> Any:
    """The Python class of ``sensor_msgs/msg/Imu`` or ``sensor_msgs/Imu``,
    or None when its package isn't in this environment."""
    package, *kind, name = msg_type.split("/")
    for module in kind or ("msg", "srv", "action"):
        try:
            return getattr(importlib.import_module(f"{package}.{module}"), name)
        except (ImportError, AttributeError):
            continue
    return None
