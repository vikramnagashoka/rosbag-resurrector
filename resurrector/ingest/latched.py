"""Latched topics (``/tf_static``, ``/map``, ``/robot_description``): the
publisher hands its latest message to whoever subscribes later.

A bag holds such a message once, where it was published. What starts later
than that, a trimmed bag, playback after a seek, a client that connects
halfway, has to be handed it, or there are no static transforms and no map.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Hashable

# rosbag2 writes the publishers' QoS as YAML: durability 1 up to Humble, by name since.
_TRANSIENT_LOCAL = re.compile(r"durability:\s*(?:1|transient_local)\b")

_FOREVER = "\n    sec: 2147483647\n    nsec: 4294967295\n"
# The QoS that does in ROS 2 what latching did in ROS 1, as rosbag2 stores it.
LATCHED_QOS = (
    "- history: 3\n  depth: 0\n  reliability: 1\n  durability: 1\n"
    f"  deadline:{_FOREVER}  lifespan:{_FOREVER}"
    f"  liveliness: 1\n  liveliness_lease_duration:{_FOREVER}"
    "  avoid_ros_namespace_conventions: false\n"
)


def is_latched(topic: str, metadata: dict[str, str]) -> bool:
    """Whether a late subscriber gets this topic's latest message, by its
    channel's metadata: ROS 2's transient local durability, ROS 1's latching.
    The log topics have it too, but an old log line isn't state."""
    if topic in ("/rosout", "/rosout_agg"):
        return False
    return (
        topic.endswith("/tf_static")
        or metadata.get("latching") == "1"
        or _TRANSIENT_LOCAL.search(metadata.get("offered_qos_profiles", "")) is not None
    )


class LatchedMessages:
    """What latched topics hand to a subscriber that comes now: each
    publisher's latest message. On ``/tf_static``, where every node with a
    static transform publishes, the latest for each child frame."""

    def __init__(self) -> None:
        self._latest: dict[Hashable, tuple[int, Any]] = {}  # and its place in the order
        self._added = 0

    def add(self, topic: str, publisher: Hashable, message: Any, cdr: Callable[[], bytes]) -> None:
        """``message`` came on ``topic``. ``cdr`` gives its bytes, asked for on ``/tf_static`` only."""
        keys: list[Hashable] = []
        if topic.endswith("/tf_static"):
            from resurrector.core.scene import parse_tf_message

            keys = [(topic, tf.child_frame) for tf in parse_tf_message(cdr(), is_static=True)]
        self._added += 1
        self._latest.update(dict.fromkeys(keys or [publisher], (self._added, message)))

    def messages(self) -> list[Any]:
        """The messages, oldest first."""
        return [message for _, message in sorted(dict(self._latest.values()).items())]

    def clear(self) -> None:
        self._latest.clear()
