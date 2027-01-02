"""Smart topic grouping — auto-detect and label topic groups.

Categorizes ROS topics into semantic groups based on naming patterns:
Perception, State, Navigation, Control, Diagnostics, etc.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from functools import lru_cache

# Default topic group patterns, matched as whole words (see _pattern_regex).
DEFAULT_GROUP_PATTERNS: dict[str, list[str]] = {
    "Perception": [
        "/camera", "/image", "/rgb", "/rgbd", "/depth", "/stereo",
        "/lidar", "/scan", "/velodyne", "/points", "/pointcloud",
        "/radar", "/sonar", "/ultrasonic",
    ],
    "State": [
        "/imu", "/joint_states", "/joint_state",
        "/odom", "/odometry", "/pose", "/twist",
        "/battery", "/temperature", "/pressure",
    ],
    "Navigation": [
        "/cmd_vel", "/nav", "/navigation", "/navigator", "/navsat", "/navsatfix",
        "/path", "/plan", "/planner", "/planning",
        "/goal", "/costmap", "/map", "/mapping", "/amcl",
        "/move_base", "/waypoint",
    ],
    "Control": [
        "/joint_command", "/joint_trajectory", "/effort",
        "/controller", "/pid", "/servo", "/actuator",
        "/gripper", "/hand",
    ],
    "Transforms": [
        "/tf", "/tf_static",
    ],
    "Diagnostics": [
        "/diagnostics", "/rosout", "/parameter_events",
        "/clock", "/statistics",
    ],
}


@dataclass
class TopicGroup:
    """A named group of related topics."""
    name: str
    topics: list[str]


@lru_cache(maxsize=1024)
def _pattern_regex(pattern: str) -> re.Pattern:
    """``pattern`` as whole words of a topic name, in any case: "/hand" is in
    /hand, /left/hand_state, /hand2 and /hands, not in /handheld_cam or
    /HANDHELD_CAM. An uppercase letter starts a new word after a lowercase one
    (/cameraFront, /cameraRGB), or with a lowercase one behind it (/IMUData).
    Letters and digits are words apart: "/uav1" is in /uav1_imu, not in /uav10."""
    before = after = ""
    if pattern[:1].isalpha():
        before = "(?:(?<![A-Za-z])|(?<=[a-z])(?=[A-Z])|(?=[A-Z][a-z]))"
    elif pattern[:1].isdigit():
        before = "(?<![0-9])"
    if pattern[-1:].isalpha():
        after = "[sS]?(?![a-z]|(?<=[A-Z])[A-Z](?![a-z]))"
    elif pattern[-1:].isdigit():
        after = "(?![0-9])"
    return re.compile(f"{before}(?i:{re.escape(pattern)}){after}")


def _patterns(custom: dict[str, list[str]] | None) -> dict[str, list[str]]:
    """Every group's patterns in matching order: custom groups first."""
    custom = {g: [p] if isinstance(p, str) else p for g, p in (custom or {}).items()}
    return {**custom, **{g: p for g, p in DEFAULT_GROUP_PATTERNS.items() if g not in custom}}


def classify_topics(
    topic_names: list[str],
    custom_patterns: dict[str, list[str]] | None = None,
) -> list[TopicGroup]:
    """Classify a list of topic names into semantic groups.

    Args:
        topic_names: List of ROS topic names (e.g., "/camera/rgb", "/imu/data").
        custom_patterns: Your own groups, each a list of patterns. They are
            tried before the built-in groups, so a topic both match goes to
            yours; a group named like a built-in one replaces it. A pattern
            matches whole words of a name in any case: ``"/my_sensor"``
            matches ``/my_sensor/imu`` and ``/robot/my_sensor_2``, not
            ``/my_sensorhub``, and ``"wrist"`` matches ``/frontWrist``. A
            name in capitals needs a ``_`` or ``/`` between its words:
            ``"/imu"`` matches ``/IMU_RAW`` and not ``/IMURAW``.

    Returns:
        List of TopicGroups, custom ones first. Topics not matching any
        pattern go into "Other".

    Example::

        for group in classify_topics(bf.topic_names, {"Arm": ["/joint_states", "/gripper"]}):
            print(group.name, group.topics)
    """
    groups: dict[str, list[str]] = {}
    for topic in topic_names:
        groups.setdefault(get_topic_group(topic, custom_patterns), []).append(topic)
    order = [g for g in _patterns(custom_patterns) if g != "Other"] + ["Other"]
    return [TopicGroup(name=g, topics=sorted(groups[g])) for g in order if g in groups]


def get_topic_group(
    topic_name: str,
    custom_patterns: dict[str, list[str]] | None = None,
) -> str:
    """Return the group name for a single topic (see :func:`classify_topics`)."""
    for group_name, patterns in _patterns(custom_patterns).items():
        if any(_pattern_regex(p).search(topic_name) for p in patterns):
            return group_name
    return "Other"
