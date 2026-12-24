"""Small bags of the kinds a page can trip over, for the dashboard's specs.

- ``robot_names``: 1 s of eight topics whose names share a long start, and
  ``/log``, whose messages are text.
- ``empty``: no topics, no messages.
- ``one_message``: one topic with one message.

Run (the e2e launcher does)::

    python tests/fixtures/odd_bags.py FOLDER

Each is written as ``NAME.fixture``: not named like a bag, so a scan of the
folder leaves it out.
"""

from __future__ import annotations

import sys
from pathlib import Path

from mcap_ros2.writer import Writer

T0 = 1_600_000_100_000_000_000
STATES = ("measured_joint_states", "desired_joint_states", "external_wrench", "robot_state")


def write_odd_bags(folder: Path) -> None:
    robot = [f"/garmi/{side}/franka_robot_state_broadcaster/{name}" for side in ("left", "right") for name in STATES]
    messages = [(i * 50_000_000, topic, "f64", float(i)) for i in range(21) for topic in robot]
    messages += [(i * 100_000_000, "/log", "text", f"step {i}: pick up the red cube") for i in range(11)]
    bags = {
        "robot_names": sorted(messages, key=lambda m: m[0]),
        "empty": [],
        "one_message": [(0, "/only", "f64", 4.0)],
    }
    for name, rows in bags.items():
        with open(folder / f"{name}.fixture", "wb") as f:
            w = Writer(f)
            schemas = {
                "f64": w.register_msgdef("std_msgs/msg/Float64", "float64 data"),
                "text": w.register_msgdef("std_msgs/msg/String", "string data"),
            }
            for t, topic, schema, data in rows:
                w.write_message(topic, schemas[schema], {"data": data}, log_time=T0 + t, publish_time=T0 + t)
            w.finish()


if __name__ == "__main__":
    write_odd_bags(Path(sys.argv[1]))
