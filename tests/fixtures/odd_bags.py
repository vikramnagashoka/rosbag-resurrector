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
- ``robot_scene``: 5 s at 10 Hz of a robot that drives along x from 20 m on,
  1 m/s, with a lidar 1 m above its base, turned to the left. ``/points``,
  a wall 2 m ahead of the lidar; ``/markers``, one of each way to draw them,
  one in a frame that has no transform and one that deletes; and
  ``/robot_description``, whose arm ``/tf`` has straight up.
- ``slow_scene``: 10 s of a robot that drives along x, 0.5 m/s, with its
  cloud and its markers at 0 s and 10 s only: the text ``put`` where the robot
  was, and ``carried``, locked to it. ``/tf`` has NaN in map to odom from 1 s
  on and in base to arm from the start; ``an_island``, whose name sorts first,
  is a tree of its own.
- ``marker_shapes``: 1 s of ``/shapes``, a marker of every kind that has
  points, a mesh, and four that can't be seen or not whole.
- ``lost_definition``: 10 s at 10 Hz of ``/own``, whose definition only the
  messages have (rosbag2's noRepeatedSchemas) and is damaged, with the first
  seconds; and from 5 s on ``/later``, with a definition that reads.

Run (the e2e launcher does)::

    python tests/fixtures/odd_bags.py FOLDER

Each is written as ``NAME.fixture``: not named like a bag, so a scan of the
folder leaves it out.
"""

from __future__ import annotations

import io
import math
import struct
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


_HEADER = (f"\n{_SEP}\nMSG: std_msgs/Header\nbuiltin_interfaces/Time stamp\nstring frame_id"
           f"\n{_SEP}\nMSG: builtin_interfaces/Time\nint32 sec\nuint32 nanosec")
_XYZ, _XYZW = "float64 x\nfloat64 y\nfloat64 z", "float64 x\nfloat64 y\nfloat64 z\nfloat64 w"
_TF = ("geometry_msgs/TransformStamped[] transforms"
       f"\n{_SEP}\nMSG: geometry_msgs/TransformStamped\nstd_msgs/Header header\nstring child_frame_id\nTransform transform"
       f"\n{_SEP}\nMSG: geometry_msgs/Transform\nVector3 translation\nQuaternion rotation"
       f"\n{_SEP}\nMSG: geometry_msgs/Vector3\n{_XYZ}\n{_SEP}\nMSG: geometry_msgs/Quaternion\n{_XYZW}{_HEADER}")
_CLOUD = ("std_msgs/Header header\nuint32 height\nuint32 width\nPointField[] fields\nbool is_bigendian\n"
          "uint32 point_step\nuint32 row_step\nuint8[] data\nbool is_dense"
          f"\n{_SEP}\nMSG: sensor_msgs/PointField\nstring name\nuint32 offset\nuint8 datatype\nuint32 count{_HEADER}")
_MARKERS = (f"Marker[] markers\n{_SEP}\nMSG: visualization_msgs/Marker\nstd_msgs/Header header\nstring ns\nint32 id\n"
            "int32 type\nint32 action\ngeometry_msgs/Pose pose\ngeometry_msgs/Vector3 scale\nstd_msgs/ColorRGBA color\n"
            "builtin_interfaces/Duration lifetime\nbool frame_locked\ngeometry_msgs/Point[] points\n"
            "std_msgs/ColorRGBA[] colors\nstring text\nstring mesh_resource\nbool mesh_use_embedded_materials"
            f"\n{_SEP}\nMSG: geometry_msgs/Pose\nPoint position\nQuaternion orientation"
            f"\n{_SEP}\nMSG: geometry_msgs/Point\n{_XYZ}\n{_SEP}\nMSG: geometry_msgs/Vector3\n{_XYZ}"
            f"\n{_SEP}\nMSG: geometry_msgs/Quaternion\n{_XYZW}\n{_SEP}\nMSG: std_msgs/ColorRGBA\nfloat32 r\nfloat32 g\n"
            f"float32 b\nfloat32 a\n{_SEP}\nMSG: builtin_interfaces/Duration\nint32 sec\nuint32 nanosec{_HEADER}")
_ROBOT = """<?xml version="1.0"?>
<robot name="arm_on_a_box">
  <link name="base"><visual><geometry><box size="0.6 0.4 0.2"/></geometry></visual></link>
  <link name="arm"><visual><origin xyz="0.4 0 0"/><geometry><box size="0.8 0.05 0.05"/></geometry></visual></link>
  <joint name="shoulder" type="revolute"><parent link="base"/><child link="arm"/><origin xyz="0 0 0.1"/>
    <axis xyz="0 1 0"/><limit lower="-3" upper="3" effort="1" velocity="1"/></joint>
</robot>
"""


def _in(frame: str) -> dict:
    return {"stamp": {"sec": 0, "nanosec": 0}, "frame_id": frame}


def _edge(parent: str, child: str, xyz: tuple, xyzw: tuple = (0.0, 0.0, 0.0, 1.0)) -> dict:
    return {"header": _in(parent), "child_frame_id": child, "transform": {
        "translation": dict(zip("xyz", xyz)), "rotation": dict(zip("xyzw", xyzw))}}


def _marker(n: int, kind: int, frame: str, xyz: tuple, scale: tuple, **more) -> dict:
    return {"header": _in(frame), "ns": "robot", "id": n, "type": kind, "scale": dict(zip("xyz", scale)),
            "pose": {"position": dict(zip("xyz", xyz)), "orientation": {"x": 0.0, "y": 0.0, "z": 0.0, "w": 1.0}},
            "color": {"r": 1.0, "g": 0.6, "b": 0.1, "a": 1.0}, **more}


def _cloud(points: bytes) -> dict:
    return {"header": _in("lidar"), "height": 1, "width": len(points) // 12, "is_bigendian": False, "point_step": 12,
            "row_step": len(points), "data": points, "is_dense": True,
            "fields": [{"name": axis, "offset": 4 * i, "datatype": 7, "count": 1} for i, axis in enumerate("xyz")]}


def _robot_scene() -> list[tuple]:
    turn = math.sqrt(0.5)
    wall = b"".join(struct.pack("<3f", 2.0, y / 10, z / 10) for y in range(-10, 11) for z in range(11))
    cloud = _cloud(wall)
    line = [{"x": float(i), "y": 0.0, "z": 0.0} for i in range(4)]
    markers = {"markers": [
        _marker(0, 3, "map", (21.0, -1.0, 0.5), (0.2, 0.2, 1.0)),       # a post
        _marker(1, 0, "base", (0.4, 0.0, 0.0), (0.8, 0.1, 0.1)),       # where it drives
        _marker(2, 9, "base", (0.0, 0.0, 2.0), (0.0, 0.0, 0.2), text="robot 7"),
        _marker(3, 5, "base", (0.0, 0.0, 0.0), (0.05, 0.0, 0.0), points=line),
        _marker(4, 1, "elsewhere", (0.0, 0.0, 0.0), (0.2, 0.2, 0.2)),
        _marker(5, 1, "base", (0.0, 0.0, 0.0), (9.0, 9.0, 9.0), action=2),
    ]}
    rows = [(0, "/robot_description", "text", _ROBOT),
            (0, "/tf_static", "tf", {"transforms": [_edge("base", "lidar", (0.0, 0.0, 1.0), (0.0, 0.0, turn, turn))]})]
    for i in range(51):
        t = i * 100_000_000
        rows += [(t, "/tf", "tf", {"transforms": [_edge("map", "base", (20 + i / 10, 0.0, 0.0)),
                                                  _edge("base", "arm", (0.0, 0.0, 0.1), (0.0, -turn, 0.0, turn))]}),
                 (t, "/points", "cloud", cloud), (t, "/markers", "markers", markers)]
    return rows


def _slow_scene() -> list[tuple]:
    cloud = _cloud(struct.pack("<9f", 1, 0, 0, 1, 0.5, 0, 1, 0, 0.5))
    rows = [(0, "/tf_static", "tf", {"transforms": [_edge("base", "lidar", (0.0, 0.0, 1.0)),
                                                    _edge("an_island", "rock", (0.0, 1.0, 0.0))]})]
    for i in range(101):
        t = i * 100_000_000
        rows.append((t, "/tf", "tf", {"transforms": [
            _edge("map", "odom", (0.0 if i < 10 else math.nan, 0.0, 0.0)), _edge("odom", "base", (i / 20, 0.0, 0.0)),
            _edge("base", "arm", (0.0, 0.0, 0.0), (0.0, 0.0, math.nan, 1.0))]}))
        if i % 100 == 0:
            rows += [(t, "/points", "cloud", cloud), (t, "/markers", "markers", {"markers": [
                _marker(0, 9, "base", (0.0, 0.0, 0.05), (0.0, 0.0, 0.2), text="put"),
                _marker(1, 9, "base", (0.0, 0.0, 0.05), (0.0, 0.0, 0.2), text="carried", frame_locked=True)]})]
    return rows


def _marker_shapes() -> list[tuple]:
    """Markers made of points, 60 m from the map's origin, in a bag without transforms."""
    at = lambda *points: [dict(zip("xyz", map(float, p))) for p in points]
    paint = lambda n: [{"r": i / n, "g": 0.4, "b": 1 - i / n, "a": 1.0} for i in range(n)]
    ring = at(*((math.cos(i / 500), math.sin(i / 500), i / 3000) for i in range(3000)))
    row = at(*((i / 2, 0, 0) for i in range(4)))
    corners = at((0, 0, 0), (1, 0, 0), (0, 0, 1), (1, 0, 0), (1, 0, 1), (0, 0, 1))
    size = (0.2, 0.2, 0.2)
    made = lambda n, kind, y, scale=size, z=0.0, **more: _marker(n, kind, "map", (60.0, y, z), scale, **more)
    markers = [
        made(0, 0, -2.0, (0.05, 0.2, 0.0), points=at((0, 0, 0), (1.5, 0, 0.5))),
        made(1, 4, -1.5, points=row, colors=paint(4)),
        made(2, 5, -1.0, points=row),
        made(3, 6, -0.5, points=row, colors=paint(4)),
        made(4, 7, 0.0, points=row),
        made(5, 8, 2.0, (0.03, 0.03, 0.0), points=ring),
        made(6, 11, 0.5, (1.0, 1.0, 1.0), points=corners, colors=paint(6)),
        made(7, 12, 1.0, (0.05, 0.1, 0.0), points=row),
        made(8, 10, 1.5, mesh_resource="package://robot/arm.stl"),
        made(9, 1, 0.0, color={"r": 1.0, "g": 0.0, "b": 0.0, "a": 0.0}),
        made(10, 2, math.nan),
        made(11, 6, -0.5, z=1.0, points=[*row, {"x": math.nan, "y": 0.0, "z": 0.0}]),
        made(12, 8, 0.0),
    ]
    return [(i * 1_000_000_000, "/shapes", "markers", {"markers": markers}) for i in range(2)]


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


def _lost_definition(path: Path) -> None:
    from mcap.writer import CompressionType
    from mcap.writer import Writer as Plain

    with open(path, "wb") as f:
        w = Plain(f, chunk_size=1000, compression=CompressionType.NONE, repeat_schemas=False)
        w.start(profile="ros2")
        topics = [w.register_channel("/own", "cdr", w.register_schema("acme_msgs/msg/Own", "ros2msg", b"int32[3] a\nfloat32 b"))]
        for i in range(101):
            if i == 50:
                own = w.register_schema("acme_msgs/msg/Later", "ros2msg", b"int32[3] c\nfloat32 d")
                topics.append(w.register_channel("/later", "cdr", own))
            for topic in topics:
                w.add_message(topic, T0 + i * 100_000_000, b"\0\1\0\0" + struct.pack("<3if", 1, 2, 3, i), T0)
        w.finish()
    path.write_bytes(path.read_bytes().replace(b"int32[3] a", b"int32[2] a"))


def write_odd_bags(folder: Path) -> None:
    _lost_definition(folder / "lost_definition.fixture")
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
        "robot_scene": _robot_scene(),
        "slow_scene": _slow_scene(),
        "marker_shapes": _marker_shapes(),
        # /a_cam and /a_cloud, first in every list, have no message.
        "quiet_first": sorted([(i * 1_000_000_000, "/b_cam", "image", _picture("red")) for i in range(3)]
                              + [(i * 1_000_000_000, "/b_cloud", "cloud", _cloud(struct.pack("<3f", 1, 2, 3) * 30_000)) for i in range(3)]
                              + [(i * 100_000_000, "/wide", "wide", {f"f{n:02}": float(i * n) for n in range(45)})
                                 for i in range(21)], key=lambda row: row[0]),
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
                "wide": w.register_msgdef("acme_msgs/msg/Wide", "\n".join(f"float64 f{n:02}" for n in range(45))),
                "text": w.register_msgdef("std_msgs/msg/String", "string data"),
                "fix": w.register_msgdef("acme_msgs/msg/Fix", _FIX),
                "image": w.register_msgdef("sensor_msgs/msg/CompressedImage", _IMAGE),
                "tf": w.register_msgdef("tf2_msgs/msg/TFMessage", _TF),
                "cloud": w.register_msgdef("sensor_msgs/msg/PointCloud2", _CLOUD),
                "markers": w.register_msgdef("visualization_msgs/msg/MarkerArray", _MARKERS),
            }
            for t, topic, schema, data in rows:
                message = data if isinstance(data, dict) else {"data": data}
                w.write_message(topic, schemas[schema], message, log_time=T0 + t, publish_time=T0 + t)
            for topic, schema in {"hard_numbers": (("/quiet", "f64"), ("/quiet_too", "f64"), ("/dark", "image")),
                                  "quiet_first": (("/a_cam", "image"), ("/a_cloud", "cloud"))}.get(name, ()):
                w._writer.register_channel(topic=topic, message_encoding="cdr", schema_id=schemas[schema].id)
            w.finish()


if __name__ == "__main__":
    write_odd_bags(Path(sys.argv[1]))
