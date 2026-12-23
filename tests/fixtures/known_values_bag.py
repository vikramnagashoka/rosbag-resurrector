"""A 20 s bag whose values say when they were recorded.

A plot, a readout, a table or an export can then be checked against the
data instead of against another code path:

- ``/ramp`` (100 Hz): the value is the time, in seconds from the bag's start.
- ``/late_ramp`` (100 Hz): the same, but its first message is at 8 s.
- ``/fall`` (100 Hz): minus the time. A min/max plot that puts lows first
  draws it as a sawtooth.
- ``/spiky`` (500 Hz, 10,001 messages): 0, except 100 on every 40th
  message. Mean 2.5, sigma 15.61.
- ``/with_nan`` (100 Hz): NaN for the first 2 s and on every 5th message,
  otherwise 1.5.
- ``/joints_grow`` (10 Hz, JointState): two joints for 5 s, then three.
- ``/cam_a`` (3 Hz) and ``/cam_b`` (1 Hz): JPEG frames of 320x240 with their
  number on them. Frame 10 of ``/cam_a`` isn't a JPEG.
- ``/wide`` (10 Hz): 200 numbers, too long a list for columns.

Run (the e2e launcher does)::

    python tests/fixtures/known_values_bag.py OUT.mcap [START_NS]
"""

from __future__ import annotations

import io
import math
import sys
from pathlib import Path

from mcap_ros2.writer import Writer

T0 = 1_700_000_000_000_000_000
DURATION_SEC = 20
SPIKY_COUNT = 10_001
BAD_FRAME = 10

_SEP = "=" * 80
_HEADER = (
    f"\n{_SEP}\nMSG: std_msgs/Header\nbuiltin_interfaces/Time stamp\nstring frame_id"
    f"\n{_SEP}\nMSG: builtin_interfaces/Time\nint32 sec\nuint32 nanosec"
)
_JOINTS = ("std_msgs/Header header\nstring[] name\nfloat64[] position\nfloat64[] velocity\n"
           "float64[] effort" + _HEADER)
_IMAGE = "std_msgs/Header header\nstring format\nuint8[] data" + _HEADER


def _header(t: int) -> dict:
    return {"stamp": {"sec": t // 10**9, "nanosec": t % 10**9}, "frame_id": "base"}


def _jpeg(number: int) -> bytes:
    from PIL import Image, ImageDraw
    image = Image.new("RGB", (320, 240), ((number * 7) % 256, 80, 120))
    draw = ImageDraw.Draw(image)
    # The border shows whether a viewer cuts the picture off.
    draw.rectangle((0, 0, 319, 239), outline=(255, 255, 0), width=4)
    draw.text((20, 100), f"FRAME {number}", fill=(255, 255, 255))
    out = io.BytesIO()
    image.save(out, "JPEG")
    return out.getvalue()


def write_known_values_bag(path: Path, t0: int = T0) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    events: list[tuple[int, str, str, dict]] = []
    for i in range(DURATION_SEC * 100 + 1):
        t = i * 10_000_000
        sec = t / 1e9
        events.append((t, "/ramp", "f64", {"data": sec}))
        events.append((t, "/fall", "f64", {"data": -sec}))
        if sec >= 8:
            events.append((t, "/late_ramp", "f64", {"data": sec}))
        events.append((t, "/with_nan", "f64", {"data": math.nan if i < 200 or i % 5 == 0 else 1.5}))
    for i in range(SPIKY_COUNT):
        events.append((i * 2_000_000, "/spiky", "f64", {"data": 100.0 if i % 40 == 7 else 0.0}))
    for i in range(DURATION_SEC * 10):
        t = i * 100_000_000
        joints = 2 if i < 50 else 3
        events.append((t, "/joints_grow", "joints", {
            "header": _header(t0 + t), "name": [f"joint_{k}" for k in range(joints)],
            "position": [k + t / 1e9 for k in range(joints)], "velocity": [], "effort": [],
        }))
        events.append((t, "/wide", "list", {"data": [float(k) for k in range(200)]}))
    for i in range(DURATION_SEC * 3):
        t = i * 333_000_000
        frame = b"not a jpeg" if i == BAD_FRAME else _jpeg(i)
        events.append((t, "/cam_a", "image", {"header": _header(t0 + t), "format": "jpeg", "data": frame}))
    for i in range(DURATION_SEC):
        t = i * 1_000_000_000
        events.append((t, "/cam_b", "image", {"header": _header(t0 + t), "format": "jpeg", "data": _jpeg(100 + i)}))
    events.sort(key=lambda e: e[0])

    with open(path, "wb") as f:
        w = Writer(f)
        schemas = {
            "f64": w.register_msgdef("std_msgs/msg/Float64", "float64 data"),
            "list": w.register_msgdef("acme_msgs/msg/Values", "float64[] data"),
            "joints": w.register_msgdef("sensor_msgs/msg/JointState", _JOINTS),
            "image": w.register_msgdef("sensor_msgs/msg/CompressedImage", _IMAGE),
        }
        for t, topic, schema, msg in events:
            w.write_message(topic, schemas[schema], msg, log_time=t0 + t, publish_time=t0 + t)
        w.finish()
    return path


if __name__ == "__main__":
    print(write_known_values_bag(Path(sys.argv[1]), *map(int, sys.argv[2:3])))
