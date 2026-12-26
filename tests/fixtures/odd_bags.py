"""Small bags of the kinds a page can trip over, for the dashboard's specs.

- ``robot_names``: 1 s of eight topics whose names share a long start, and
  ``/log``, whose messages are text.
- ``empty``: no topics, no messages.
- ``one_message``: one topic with one message.
- ``hard_numbers``: 10 s at 10 Hz of ``/fix``, a drone that moves 6 m (the
  latitude changes in its fifth decimal) at a constant altitude; ``/steady``,
  0.3 times the time, whose derivative is 0.3 but for its rounding;
  ``/dropouts``, 1.5 with every tenth value infinite and every other tenth
  missing; ``/slow``, a message every 4 s; and three topics without a message, ``/quiet``, ``/quiet_too``
  and the camera ``/dark``.
- ``first_take`` and ``second_take``: one file, recorded twice. 5 s at 10 Hz
  of ``/level``, 1 in the first and 2 in the second, with a silence that the
  health check finds on ``/a_level_...``, a name of 64 letters; and ``/cam``
  at 1 Hz, all red and then all blue. The second is from 1000 s later and
  has ``/extra`` too.
- ``many_fields``: 10 s at 10 Hz of ``/many``, 14 fields, each its number;
  and ``/encoder``, a counter from 2**53 on that moves by 100.

Run (the e2e launcher does)::

    python tests/fixtures/odd_bags.py FOLDER

Each is written as ``NAME.fixture``: not named like a bag, so a scan of the
folder leaves it out.
"""

from __future__ import annotations

import io
import math
import sys
from pathlib import Path

from mcap_ros2.writer import Writer

T0 = 1_600_000_100_000_000_000
_FIX = "float64 latitude\nfloat64 longitude\nfloat64 altitude"
_SEP = "=" * 80
_IMAGE = ("std_msgs/Header header\nstring format\nuint8[] data"
          f"\n{_SEP}\nMSG: std_msgs/Header\nbuiltin_interfaces/Time stamp\nstring frame_id"
          f"\n{_SEP}\nMSG: builtin_interfaces/Time\nint32 sec\nuint32 nanosec")
STATES = ("measured_joint_states", "desired_joint_states", "external_wrench", "robot_state")


def _picture(color: str) -> dict:
    from PIL import Image
    out = io.BytesIO()
    Image.new("RGB", (64, 48), color).save(out, "JPEG")
    return {"header": {"stamp": {"sec": 0, "nanosec": 0}, "frame_id": "cam"}, "format": "jpeg", "data": out.getvalue()}


LONG_NAME = "/" + "a_level_".ljust(63, "x")


def _take(number: int) -> list[tuple]:
    start = (number - 1) * 1000 * 10**9
    camera = _picture(("red", "blue")[number - 1])
    rows = [(start + i * 100_000_000, "/level", "f64", float(number)) for i in range(51)]
    rows += [(start + i * 100_000_000, LONG_NAME, "f64", 0.0) for i in range(51) if not 20 < i < 40]
    rows += [(start + i * 1_000_000_000, "/cam", "image", camera) for i in range(6)]
    if number == 2:
        rows.append((start, "/extra", "f64", 0.0))
    return sorted(rows, key=lambda row: row[0])


def write_odd_bags(folder: Path) -> None:
    robot = [f"/garmi/{side}/franka_robot_state_broadcaster/{name}" for side in ("left", "right") for name in STATES]
    messages = [(i * 50_000_000, topic, "f64", float(i)) for i in range(21) for topic in robot]
    messages += [(i * 100_000_000, "/log", "text", f"step {i}: pick up the red cube") for i in range(11)]
    bags = {
        "robot_names": sorted(messages, key=lambda m: m[0]),
        "empty": [],
        "first_take": _take(1),
        "second_take": _take(2),
        "one_message": [(0, "/only", "f64", 4.0)],
        "hard_numbers": [row for i in range(101) for row in (
            (i * 100_000_000, "/fix", "fix",
             {"latitude": 47.397712 + i * 6e-7, "longitude": 8.545612 + i * 1e-7, "altitude": 488.3}),
            (i * 100_000_000, "/steady", "f64", 0.3 * (i / 10)),
            (i * 100_000_000, "/dropouts", "f64", {3: math.inf, 7: math.nan}.get(i % 10, 1.5)),
            *([(i * 100_000_000, "/slow", "f64", float(i))] if i % 40 == 0 else []),
        )],
        "many_fields": [row for i in range(101) for row in (
            (i * 100_000_000, "/many", "many", {f"q{n:02}": float(n) for n in range(14)}),
            (i * 100_000_000, "/encoder", "i64", 2**53 + i),
        )],
    }
    for name, rows in bags.items():
        with open(folder / f"{name}.fixture", "wb") as f:
            w = Writer(f)
            schemas = {
                "f64": w.register_msgdef("std_msgs/msg/Float64", "float64 data"),
                "i64": w.register_msgdef("std_msgs/msg/Int64", "int64 data"),
                "many": w.register_msgdef("acme_msgs/msg/Many", "\n".join(f"float64 q{n:02}" for n in range(14))),
                "text": w.register_msgdef("std_msgs/msg/String", "string data"),
                "fix": w.register_msgdef("acme_msgs/msg/Fix", _FIX),
                "image": w.register_msgdef("sensor_msgs/msg/CompressedImage", _IMAGE),
            }
            for t, topic, schema, data in rows:
                message = data if isinstance(data, dict) else {"data": data}
                w.write_message(topic, schemas[schema], message, log_time=T0 + t, publish_time=T0 + t)
            if name == "hard_numbers":
                for topic, schema in (("/quiet", "f64"), ("/quiet_too", "f64"), ("/dark", "image")):
                    w._writer.register_channel(topic=topic, message_encoding="cdr", schema_id=schemas[schema].id)
            w.finish()


if __name__ == "__main__":
    write_odd_bags(Path(sys.argv[1]))
