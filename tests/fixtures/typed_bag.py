"""Small bags with any message type, written by mcap-ros2-support's encoder
rather than the demo generator, so a mistake shared by our writer and reader
can't hide."""

from __future__ import annotations

from pathlib import Path

T0 = 1_700_000_000_000_000_000

BOOL = ("std_msgs/msg/Bool", "bool data\n")
TEXT = ("std_msgs/msg/String", "string data\n")
FLOAT = ("std_msgs/msg/Float64", "float64 data\n")
# A GPS fix needs 8 digits of latitude, an encoder count all of its digits.
FIX = ("robot_msgs/msg/Fix", "float64 latitude\nfloat32 accuracy\nuint64 ticks\nint32 sats\n")


def write_typed_bag(path: Path, topics: dict[str, tuple[str, str]],
                    messages: list[tuple[int, str, dict]]) -> Path:
    """``topics`` maps a name to (type, definition); ``messages`` are (ns after :data:`T0`, topic, fields)."""
    from mcap_ros2.writer import Writer

    with open(path, "wb") as f:
        w = Writer(f)
        schemas = {t: w.register_msgdef(name, text) for t, (name, text) in topics.items()}
        for i, (at, topic, fields) in enumerate(sorted(messages, key=lambda m: m[0])):
            w.write_message(topic, schemas[topic], fields, log_time=T0 + at, publish_time=T0 + at, sequence=i)
        w.finish()
    return path
