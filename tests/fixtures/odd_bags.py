"""Small bags of the kinds a page can trip over, for the dashboard's specs.

- ``robot_names``: 1 s of eight topics whose names share a long start, and
  ``/log``, whose messages are text.
- ``empty``: no topics, no messages.
- ``one_message``: one topic with one message.
- ``hard_numbers``: 10 s at 10 Hz of ``/fix``, a drone that moves 6 m (the
  latitude changes in its fifth decimal) at a constant altitude; ``/steady``,
  0.3 times the time, whose derivative is 0.3 but for its rounding;
  ``/dropouts``, 1.5 with every tenth value infinite and every other tenth
  missing; and three topics without a message, ``/quiet``, ``/quiet_too``
  and the camera ``/dark``.
- ``many_fields``: 10 s at 10 Hz of ``/many``, 14 fields, each its number;
  and ``/encoder``, a counter from 2**53 on that moves by 100.

Run (the e2e launcher does)::

    python tests/fixtures/odd_bags.py FOLDER

Each is written as ``NAME.fixture``: not named like a bag, so a scan of the
folder leaves it out.
"""

from __future__ import annotations

import math
import sys
from pathlib import Path

from mcap_ros2.writer import Writer

T0 = 1_600_000_100_000_000_000
_FIX = "float64 latitude\nfloat64 longitude\nfloat64 altitude"
STATES = ("measured_joint_states", "desired_joint_states", "external_wrench", "robot_state")


def write_odd_bags(folder: Path) -> None:
    robot = [f"/garmi/{side}/franka_robot_state_broadcaster/{name}" for side in ("left", "right") for name in STATES]
    messages = [(i * 50_000_000, topic, "f64", float(i)) for i in range(21) for topic in robot]
    messages += [(i * 100_000_000, "/log", "text", f"step {i}: pick up the red cube") for i in range(11)]
    bags = {
        "robot_names": sorted(messages, key=lambda m: m[0]),
        "empty": [],
        "one_message": [(0, "/only", "f64", 4.0)],
        "hard_numbers": [row for i in range(101) for row in (
            (i * 100_000_000, "/fix", "fix",
             {"latitude": 47.397712 + i * 6e-7, "longitude": 8.545612 + i * 1e-7, "altitude": 488.3}),
            (i * 100_000_000, "/steady", "f64", 0.3 * (i / 10)),
            (i * 100_000_000, "/dropouts", "f64", {3: math.inf, 7: math.nan}.get(i % 10, 1.5)),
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
                "image": w.register_msgdef("sensor_msgs/msg/CompressedImage", "string format\nuint8[] data"),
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
