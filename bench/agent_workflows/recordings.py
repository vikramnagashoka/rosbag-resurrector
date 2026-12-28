"""Manufacture a small actuator incident without using Resurrector to write or label it."""

from __future__ import annotations

import io
import json
import struct
import sys
from pathlib import Path

from mcap.writer import Writer
from PIL import Image

T0 = 1_781_234_567_000_000_127
STEP = 50_000_000
CDR = b"\x00\x01\x00\x00"


def camera(i: int) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (32, 24), (226, 14, 8) if 43 <= i <= 51 else (8, 190, 16)).save(buf, format="jpeg")
    data = buf.getvalue()
    # CompressedImage with a blank frame id, 'jpeg' format and CDR padding.
    return CDR + struct.pack("<iiI4sI8sI", 0, 0, 1, b"", 5, b"jpeg", len(data)) + data


def drive(path: Path, *, dropout: bool) -> None:
    with path.open("wb") as f:
        w = Writer(f, chunk_size=1800)
        w.start(profile="ros2")
        value = w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data\n")
        count = w.register_schema("std_msgs/msg/UInt64", "ros2msg", b"uint64 data\n")
        image = w.register_schema("sensor_msgs/msg/CompressedImage", "ros2msg",
                                  b"std_msgs/Header header\nstring format\nuint8[] data\n")
        target = w.register_channel("/drive/target", "cdr", value)
        speed = w.register_channel("/drive/speed", "cdr", value)
        counter = w.register_channel("/encoder", "cdr", count)
        front = w.register_channel("/cam/front", "cdr", image)
        for i in range(160):
            t = T0 + i * STEP
            w.add_message(target, t, CDR + struct.pack("<d", 1.0 if 20 <= i < 120 else 0.0), t)
            w.add_message(counter, t, CDR + struct.pack("<Q", 2**60 + i), t)
            if i % 4 == 0:
                w.add_message(front, t, camera(i), t)
            if not (dropout and 39 <= i < 80):
                actual = 0.0 if not 20 <= i < 120 else (0.125 if 43 <= i <= 51 else 0.875)
                w.add_message(speed, t + 8_000_000, CDR + struct.pack("<d", actual), t)
        w.finish()


def make(root: Path) -> None:
    runs = root / "line A"
    runs.mkdir(parents=True, exist_ok=True)
    drive(runs / "run 14.mcap", dropout=False)
    drive(runs / "run 15.mcap", dropout=True)
    (root / "gate.json").write_text(json.dumps({"version": 1, "topics": {
        "/drive/speed": {"type": "std_msgs/msg/Float64", "rate_hz": {"min": 18}},
        "/drive/target": {"type": "std_msgs/msg/Float64"},
    }}))
    msg = root / "src" / "line_msgs" / "msg"
    msg.mkdir(parents=True, exist_ok=True)
    (msg / "Torque.msg").write_text("int32 milli_nm\n")
    with (root / "calibration.mcap").open("wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        schema = w.register_schema("line_msgs/msg/Torque", "ros2idl",
                                   b"module line_msgs { module msg { struct Torque { long milli_nm; }; }; };")
        channel = w.register_channel("/torque", "cdr", schema)
        for i in range(20):
            t = T0 + i * STEP
            w.add_message(channel, t, CDR + struct.pack("<i", i * 25), t)
        w.finish()


if __name__ == "__main__":
    make(Path(sys.argv[1]))
