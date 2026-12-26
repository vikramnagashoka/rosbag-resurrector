"""Decoding and reading, checked against CDR written by mcap_ros2.

Resurrector's synthetic bag generator and its hand-written decoders once
shared the same padding mistakes (padding after every string, padding
empty float64 arrays), so tests built from the generator passed while
real bags decoded wrong: Image step/pixels, most TF messages, Imu with
some frame_id lengths, MarkerArray, JointState with an empty array.

Every message here is encoded by mcap_ros2, which writes CDR the way
real recorders do, from definitions copied out of real bags
(``tests/fixtures/ros2_definitions.py``). Nothing in this file goes
through Resurrector's own encoders.
"""

from __future__ import annotations

import io
import math
import os
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
from mcap.reader import make_reader
from mcap.writer import CompressionType, IndexType, Writer
from mcap_ros2.writer import Writer as Ros2Writer

from resurrector.core.bag_frame import BagFrame, _rows_to_frame
from resurrector.core.exceptions import DamagedBagError, UnreadableBagError
from resurrector.ingest import fast_mcap
from resurrector.ingest.parser import (
    _DECODER_REGISTRY, flatten_into, get_compressed_image_array, get_image_array, parse_bag,
)
from resurrector.ingest.ros2msg import (
    CDRDecodeError, UnsupportedSchema, compile_decoder, compile_row_decoder,
)
from tests.fixtures.ros2_definitions import DEFINITIONS

T0 = 1_700_000_000_000_000_000


def _obj(value):
    """Dicts as attribute objects for mcap_ros2's writer, which reads fields
    with getattr first: on a plain dict, a field named ``items`` or
    ``values`` (DiagnosticStatus has one) would find the dict's method."""
    if isinstance(value, dict):
        return SimpleNamespace(**{k: _obj(v) for k, v in value.items()})
    if isinstance(value, list):
        return [_obj(v) for v in value]
    return value


def _cdr(type_name: str, message: dict, definition: str | None = None) -> bytes:
    """One message's CDR bytes, as mcap_ros2 serializes it."""
    buf = io.BytesIO()
    w = Ros2Writer(buf, compression=CompressionType.NONE)
    schema = w.register_msgdef(type_name, definition or DEFINITIONS[type_name])
    w.write_message("/t", schema, _obj(message), log_time=T0, publish_time=T0)
    w.finish()
    buf.seek(0)
    (_, _, msg), = make_reader(buf).iter_messages()
    return bytes(msg.data)


def _header(frame_id: str, sec: int = 12, nanosec: int = 345) -> dict:
    return {"stamp": {"sec": sec, "nanosec": nanosec}, "frame_id": frame_id}


# Frame ids of every length 0..12 put the field after the header string at
# every possible alignment, which is where the old decoders went wrong.
FRAME_IDS = ["", "a", "ab", "abc", "base", "livox", "imu_lk", "imu_lnk",
             "imu_link", "imu_link9", "camera_rgb", "camera_rgb1", "camera_rgb12"]


class TestBuiltinDecoders:
    @pytest.mark.parametrize("frame_id", FRAME_IDS)
    def test_imu(self, frame_id):
        msg = {
            "header": _header(frame_id),
            "orientation": {"x": 0.1, "y": 0.2, "z": 0.3, "w": 0.9},
            "angular_velocity": {"x": 1.5, "y": -2.5, "z": 3.5},
            "linear_acceleration": {"x": -9.8, "y": 0.01, "z": 7.0},
        }
        d = _DECODER_REGISTRY["sensor_msgs/msg/Imu"](_cdr("sensor_msgs/msg/Imu", msg))
        assert d["header"] == {"stamp_sec": 12, "stamp_nsec": 345, "frame_id": frame_id}
        assert d["orientation"] == msg["orientation"]
        assert d["angular_velocity"] == msg["angular_velocity"]
        assert d["linear_acceleration"] == msg["linear_acceleration"]

    @pytest.mark.parametrize("encoding,dtype,channels", [
        ("mono8", np.uint8, 1), ("rgb8", np.uint8, 3), ("bgra8", np.uint8, 4),
        ("mono16", np.uint16, 1), ("16UC1", np.uint16, 1), ("32FC1", np.float32, 1),
    ])
    @pytest.mark.parametrize("frame_id", ["", "cam", "camera_rgb_optical_frame"])
    def test_image_metadata_and_pixels(self, encoding, dtype, channels, frame_id):
        h, w = 3, 5
        pixels = np.arange(h * w * channels, dtype=dtype).reshape(h, w, channels)
        data = pixels.tobytes()
        msg = {"header": _header(frame_id), "height": h, "width": w, "encoding": encoding,
               "is_bigendian": 0, "step": w * channels * pixels.itemsize, "data": data}
        raw = _cdr("sensor_msgs/msg/Image", msg)
        d = _DECODER_REGISTRY["sensor_msgs/msg/Image"](raw)
        assert (d["height"], d["width"], d["encoding"], d["step"], d["data_length"]) == (
            h, w, encoding, msg["step"], len(data))
        start = 4 + d["_pixel_data_offset"]
        assert raw[start:start + d["data_length"]] == data

    def test_image_array_from_real_layout(self, tmp_path):
        h, w = 4, 6
        rgb = np.arange(h * w * 3, dtype=np.uint8).reshape(h, w, 3)
        path = tmp_path / "img.mcap"
        _write_bag(path, [("/cam", "sensor_msgs/msg/Image", {
            "header": _header("cam"), "height": h, "width": w, "encoding": "rgb8",
            "is_bigendian": 0, "step": w * 3, "data": rgb.tobytes()})])
        (msg,) = parse_bag(path).read_messages()
        assert np.array_equal(get_image_array(msg), rgb)

    @pytest.mark.parametrize("position,velocity,effort", [
        ([1.0, 2.0], [], []), ([], [], []), ([1.0], [2.0], []), ([], [0.5], [0.25]),
        ([1.0, 2.0, 3.0], [4.0, 5.0, 6.0], [7.0, 8.0, 9.0]),
    ])
    @pytest.mark.parametrize("names", [[], ["j1"], ["joint_a", "b"]])
    def test_joint_state_empty_arrays(self, position, velocity, effort, names):
        msg = {"header": _header("base"), "name": names,
               "position": position, "velocity": velocity, "effort": effort}
        d = _DECODER_REGISTRY["sensor_msgs/msg/JointState"](_cdr("sensor_msgs/msg/JointState", msg))
        assert (d["name"], d["position"], d["velocity"], d["effort"]) == (
            names, position, velocity, effort)

    def test_tf_message(self):
        transforms = []
        for i, (parent, child) in enumerate([("map", "odom"), ("odom", "base_link"),
                                             ("base_link", "imu"), ("world", "camera_rgb12")]):
            transforms.append({
                "header": _header(parent, sec=i), "child_frame_id": child,
                "transform": {"translation": {"x": i + 0.5, "y": -1.0, "z": 2.0},
                              "rotation": {"x": 0.0, "y": 0.0, "z": 0.6, "w": 0.8}},
            })
        d = _DECODER_REGISTRY["tf2_msgs/msg/TFMessage"](
            _cdr("tf2_msgs/msg/TFMessage", {"transforms": transforms}))
        got = [(t["parent_frame"], t["child_frame"], tuple(t["translation"]), tuple(t["rotation"]))
               for t in d["transforms"]]
        assert got == [
            (t["header"]["frame_id"], t["child_frame_id"],
             (t["transform"]["translation"]["x"], -1.0, 2.0), (0.0, 0.0, 0.6, 0.8))
            for t in transforms
        ]

    def test_marker_array(self, tmp_path):
        markers = [
            {"header": _header("base"), "ns": "contacts", "id": 1, "type": 2,
             "pose": {"position": {"x": 1.0, "y": 2.0, "z": 3.0}}, "text": "a"},
            {"header": _header("world_frame"), "ns": "b", "id": 7, "type": 1,
             "pose": {"position": {"x": -1.0, "y": 0.5, "z": 0.0}}},
            {"header": _header(""), "ns": "", "id": 9, "type": 3},
        ]
        # The definition here is the Iron+/Jazzy layout (texture and mesh_file
        # fields), so the parser must decode from it rather than from the
        # hand-written Humble-order parser.
        path = _write_bag(Path(tmp_path) / "m.mcap",
                          [("/m", "visualization_msgs/msg/MarkerArray", {"markers": markers})])
        (msg,) = parse_bag(path).read_messages()
        got = msg.data["markers"]
        assert [(m["ns"], m["id"], m["type"]) for m in got] == [("contacts", 1, 2), ("b", 7, 1), ("", 9, 3)]
        assert got[0]["position"] == [1.0, 2.0, 3.0] and got[0]["text"] == "a"
        assert got[1]["frame_id"] == "world_frame" and got[1]["position"] == [-1.0, 0.5, 0.0]


def _plain(value):
    """A decoded message without its offsets into the raw bytes, and with lists for arrays."""
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items() if not k.endswith("_offset")}
    if isinstance(value, (list, np.ndarray)):
        return [_plain(v) for v in value]
    return value


_XYZ, _H = {"x": 1.5, "y": -2.5, "z": 3.5}, _header("camera_rgb1")


class TestTheBagsOwnVersionOfAType:
    """Would catch: a field that the bag's definition adds to a type with a
    built-in decoder lost without a word, or, when it is not the last one,
    every field after it misread."""

    MESSAGES = {
        "sensor_msgs/msg/Imu": {
            "header": _H, "orientation": {**_XYZ, "w": 0.5}, "orientation_covariance": [0.25] * 9, "angular_velocity": _XYZ,
            "angular_velocity_covariance": [0.5] * 9, "linear_acceleration": _XYZ, "linear_acceleration_covariance": [1.0] * 9},
        "sensor_msgs/msg/JointState": {"header": _H, "name": ["a", "bcd"], "position": [1.0, 2.0], "velocity": [], "effort": [5.0]},
        "sensor_msgs/msg/LaserScan": {
            "header": _H, "angle_min": 0.0, "angle_max": 1.0, "angle_increment": 0.5, "time_increment": 0.25, "scan_time": 0.125,
            "range_min": 0.5, "range_max": 9.0, "ranges": [1.0, 2.0, 3.0], "intensities": [4.0]},
        "sensor_msgs/msg/Image": {"header": _H, "height": 2, "width": 3, "encoding": "mono8", "is_bigendian": 0, "step": 3,
                                  "data": b"abcdef"},
        "sensor_msgs/msg/CompressedImage": {"header": _H, "format": "png", "data": b""},  # a PNG, below
        "sensor_msgs/msg/PointCloud2": {
            "header": _H, "height": 1, "width": 2, "fields": [{"name": "x", "offset": 0, "datatype": 7, "count": 1}],
            "is_bigendian": False, "point_step": 4, "row_step": 8, "data": b"01234567", "is_dense": False},
        "tf2_msgs/msg/TFMessage": {"transforms": [
            {"header": _H, "child_frame_id": child, "transform": {"translation": _XYZ, "rotation": {**_XYZ, "w": 0.5}}}
            for child in ("lidar", "wheel_left")]},
        "visualization_msgs/msg/MarkerArray": {"markers": [
            {"header": _H, "ns": "n", "id": i, "type": 4, "pose": {"position": _XYZ}, "scale": _XYZ, "text": "t",
             "points": [_XYZ, _XYZ][:i], "colors": [{"r": 1.0, "g": 0.5, "b": 0.0, "a": 0.25}] * i,
             "mesh_use_embedded_materials": True} for i in (1, 2)]},
    }
    INSIDE = {"tf2_msgs/msg/TFMessage": "geometry_msgs/TransformStamped",
              "visualization_msgs/msg/MarkerArray": "visualization_msgs/Marker"}
    NOT_IN_HUMBLE = ("texture_resource", "texture", "uv_coordinates", "mesh_file")

    def pair(self, path, type_name, where, headless=False, inner=True):
        """A bag with one message on /ours, as ROS defines the type, and the
        same with ``float32 extra`` added on /own: in the transform or the
        marker, or beside their list if not ``inner``."""
        from PIL import Image

        text = DEFINITIONS[type_name]
        text = "\n".join(line for line in text.splitlines() if line.split()[1:2] not in [[f] for f in self.NOT_IN_HUMBLE])
        blocks = text.split("=" * 80 + "\n")
        inside = self.INSIDE.get(type_name) if inner else None
        k = next(i for i, b in enumerate(blocks) if b.startswith(f"MSG: {inside}")) if inside else 0
        lines = blocks[k].splitlines()
        fields = [i for i, line in enumerate(lines) if line and not line.startswith("MSG:") and "=" not in line]
        at = {"first": fields[0], "middle": fields[len(fields) // 2], "last": fields[-1] + 1}[where]
        own = [*blocks[:k], "\n".join([*lines[:at], "float32 extra", *lines[at:]]) + "\n", *blocks[k + 1:]]
        message = dict(self.MESSAGES[type_name])
        if type_name.endswith("CompressedImage"):
            png = io.BytesIO()
            Image.fromarray(np.arange(6, dtype=np.uint8).reshape(2, 3)).save(png, "PNG")
            message["data"] = png.getvalue()
        more = {**message, "extra": 7.5}
        if inside:
            [(items, each)] = message.items()
            more = {items: [{**m, "extra": 7.5} for m in each]}
        with open(path, "wb") as f:
            w = Writer(f)
            w.start(profile="ros2")
            for topic, definition, m in (("/ours", text, message), ("/own", ("=" * 80 + "\n").join(own), more)):
                payload = _cdr(type_name, m, definition)
                if headless:
                    definition = definition.split("=" * 80)[0]
                schema = w.register_schema(type_name, "ros2msg", definition.encode())
                w.add_message(w.register_channel(topic, "cdr", schema), T0, payload, T0)
            w.finish()
        return path

    @pytest.mark.parametrize("where", ["first", "middle", "last"])
    @pytest.mark.parametrize("type_name", MESSAGES)
    def test_has_the_same_values_and_the_field_it_adds(self, tmp_path, type_name, where):
        bag = self.pair(tmp_path / "b.mcap", type_name, where)
        ours, own = (next(parse_bag(bag).read_messages([t])) for t in ("/ours", "/own"))
        want = _plain(ours.data)
        for m in want.get("transforms") or want.get("markers") or [want]:
            m["extra"] = 7.5
        assert _plain(own.data) == want
        for pixels in (get_image_array, get_compressed_image_array):
            if (a := pixels(ours)) is not None:
                assert a.size == 6 and np.array_equal(a, pixels(own))
        if type_name not in self.INSIDE:
            tables = [BagFrame(bag)[t].to_polars() for t in ("/ours", "/own")]
            assert tables[1]["extra"].to_list() == [7.5]
            assert tables[1].select(tables[0].columns).rows() == tables[0].rows()

    @pytest.mark.parametrize("where", ["first", "last"])
    @pytest.mark.parametrize("type_name", INSIDE)
    def test_has_the_field_it_adds_beside_the_list(self, tmp_path, type_name, where):
        """Would catch: a TFMessage with ``uint32 session`` read without it, and never named."""
        bag = self.pair(tmp_path / "b.mcap", type_name, where, inner=False)
        ours, own = (next(parse_bag(bag).read_messages([t])).data for t in ("/ours", "/own"))
        assert _plain(own) == {**_plain(ours), "extra": 7.5}
        if "transforms" in own:  # a contract said a frame that every message has wasn't there
            from resurrector.core.contract import _discover_tf_frames

            parser = parse_bag(bag)
            parser_tf = type("OneTopic", (), {"read_messages": lambda _, topics: parser.read_messages(["/own"])})()
            assert _discover_tf_frames(parser_tf) == {_H["frame_id"], "lidar", "wheel_left"}
        assert BagFrame(bag)["/own"].to_polars()["extra"].to_list() == [7.5]

    def test_a_definition_that_lacks_a_field(self, tmp_path):
        """Would catch: every message failing with ``'w'`` for a reason, though the bag's own definition decodes it."""
        from resurrector.core.contract import _discover_tf_frames

        lacks = {"tf2_msgs/msg/TFMessage": ("float64 w 1", "transforms"),
                 "visualization_msgs/msg/MarkerArray": ("builtin_interfaces/Duration lifetime", "markers")}
        with open(tmp_path / "b.mcap", "wb") as f:
            w = Writer(f)
            w.start(profile="ros2")
            for topic, (name, (field, key)) in zip(("/tf", "/m"), lacks.items()):
                definition = "\n".join(line for line in DEFINITIONS[name].splitlines() if not line.startswith(field))
                assert definition != DEFINITIONS[name].rstrip("\n")
                [items] = self.MESSAGES[name].values()
                payload = _cdr(name, {key: [{k: v for k, v in m.items()} for m in items]}, definition)
                w.add_message(w.register_channel(topic, "cdr", w.register_schema(name, "ros2msg", definition.encode())), T0, payload, T0)
            w.finish()
        parser = parse_bag(tmp_path / "b.mcap")
        tf, m = (next(parser.read_messages([t])).data for t in ("/tf", "/m"))
        assert [t["child_frame_id"] for t in tf["transforms"]] == ["lidar", "wheel_left"] and tf["_count"] == 2
        assert tf["transforms"][0]["transform"]["rotation"] == _XYZ
        assert [x["id"] for x in m["markers"]] == [1, 2] and "lifetime" not in m["markers"][0]
        assert _discover_tf_frames(parser) == {_H["frame_id"], "lidar", "wheel_left"}

    @pytest.mark.parametrize("type_name", list(MESSAGES)[:6])
    def test_when_the_definitions_it_uses_are_left_out(self, tmp_path, type_name):
        bag = self.pair(tmp_path / "b.mcap", type_name, "middle", headless=True)
        assert next(parse_bag(bag).read_messages(["/own"])).data["extra"] == 7.5

    def test_a_newer_marker_keeps_what_ros_added_to_it(self, tmp_path):
        marker = {"header": _H, "id": 1, "texture_resource": "package://a.png", "uv_coordinates": [{"u": 0.5, "v": 1.0}]}
        path = _write_bag(tmp_path / "m.mcap", [("/m", "visualization_msgs/msg/MarkerArray", {"markers": [marker]})])
        [got] = next(parse_bag(path).read_messages()).data["markers"]
        assert got["id"] == 1 and got["texture_resource"] == "package://a.png" and got["uv_coordinates"] == [{"u": 0.5, "v": 1.0}]

    def test_a_time_before_1970(self):
        """Would catch: header.stamp -1 s read as 4,294,967,295 by the built-in decoders."""
        for type_name in ("sensor_msgs/msg/Imu", "sensor_msgs/msg/JointState", "sensor_msgs/msg/Image"):
            message = {**self.MESSAGES[type_name], "header": _header("a", sec=-1)}
            assert _DECODER_REGISTRY[type_name](_cdr(type_name, message))["header"]["stamp_sec"] == -1


# A definition that exercises every construct the schema compiler handles.
CUSTOM = """\
std_msgs/Header header
bool flag
int8 i8
uint8 u8
int16 i16
uint16 u16
int32 i32
uint32 u32
int64 i64
uint64 u64
float32 f32
float64 f64
string name
string<=8 short_name
float32[3] fixed_f32
float64[] seq_f64
int16[<=4] bounded_i16
uint8[] blob
byte[4] fixed_bytes
string[] tags
my_pkg/Item[] items
my_pkg/Item[2] pair
float64[140] long_fixed
int32[] long_seq
int32 CONSTANT=7
string NAME="x"
================================================================================
MSG: my_pkg/Item
string label
float64 value
uint8 kind
================================================================================
MSG: std_msgs/Header
builtin_interfaces/Time stamp
string frame_id
================================================================================
MSG: builtin_interfaces/Time
int32 sec
uint32 nanosec
"""


def _custom_message(**over) -> dict:
    msg = {
        "header": _header("frame"), "flag": True, "i8": -5, "u8": 250, "i16": -300,
        "u16": 60000, "i32": -70000, "u32": 4_000_000_000, "i64": -(2 ** 40), "u64": 2 ** 50,
        "f32": 1.5, "f64": math.pi, "name": "hello", "short_name": "hi",
        "fixed_f32": [1.0, 2.0, 3.0], "seq_f64": [0.5, 0.25], "bounded_i16": [1, -2, 3],
        "blob": b"\x01\x02\x03", "fixed_bytes": b"abcd", "tags": ["x", "yz", ""],
        "items": [{"label": "a", "value": 1.0, "kind": 1}, {"label": "bcd", "value": -2.0, "kind": 2}],
        "pair": [{"label": "p", "value": 3.0, "kind": 3}, {"label": "", "value": 4.0, "kind": 4}],
        "long_fixed": [float(i) for i in range(140)], "long_seq": list(range(130)),
    }
    msg.update(over)
    return msg


class TestSchemaCompiler:
    def test_every_construct(self):
        msg = _custom_message()
        d = compile_decoder("my_pkg/msg/Custom", CUSTOM)(_cdr("my_pkg/msg/Custom", msg, CUSTOM))
        assert d["header"] == {"stamp_sec": 12, "stamp_nsec": 345, "frame_id": "frame"}
        for key in ("flag", "i8", "u8", "i16", "u16", "i32", "u32", "i64", "u64", "f64",
                    "name", "short_name", "seq_f64", "bounded_i16", "tags", "items", "pair"):
            assert d[key] == msg[key], key
        assert d["f32"] == pytest.approx(1.5)
        assert d["fixed_f32"] == [1.0, 2.0, 3.0]
        assert d["blob"] == b"\x01\x02\x03" and d["fixed_bytes"] == b"abcd"
        # Past LIST_MAX elements, arrays come back as NumPy views.
        assert isinstance(d["long_fixed"], np.ndarray) and d["long_fixed"].tolist() == msg["long_fixed"]
        assert isinstance(d["long_seq"], np.ndarray) and d["long_seq"].tolist() == msg["long_seq"]
        assert "CONSTANT" not in d and "NAME" not in d

    @pytest.mark.parametrize("over", [
        {"seq_f64": [], "bounded_i16": [], "blob": b"", "tags": [], "items": [], "long_seq": []},
        {"name": "", "short_name": "abcdefgh", "seq_f64": [1.0]},
        {"tags": ["a" * 9], "items": [{"label": "x" * 5, "value": 9.0, "kind": 9}]},
    ])
    def test_empty_and_odd_lengths(self, over):
        msg = _custom_message(**over)
        d = compile_decoder("my_pkg/msg/Custom", CUSTOM)(_cdr("my_pkg/msg/Custom", msg, CUSTOM))
        for key, value in over.items():
            got = d[key].tolist() if isinstance(d[key], np.ndarray) else d[key]
            assert got == (list(value) if isinstance(value, list) else value), key

    @pytest.mark.parametrize("type_name,message", [
        ("nav_msgs/msg/Odometry", {
            "header": _header("odom"), "child_frame_id": "base_link",
            "pose": {"pose": {"position": {"x": 1.0, "y": 2.0, "z": 3.0},
                              "orientation": {"x": 0.0, "y": 0.0, "z": 0.0, "w": 1.0}},
                     "covariance": [float(i) for i in range(36)]},
            "twist": {"twist": {"linear": {"x": 0.1, "y": 0.0, "z": 0.0},
                                "angular": {"x": 0.0, "y": 0.0, "z": 0.2}}}}),
        ("geometry_msgs/msg/PoseStamped", {
            "header": _header("map"), "pose": {"position": {"x": 1.0, "y": 0.0, "z": 0.0}}}),
        ("diagnostic_msgs/msg/DiagnosticArray", {
            "header": _header("diag"), "status": [
                {"level": 1, "name": "motor", "message": "hot", "hardware_id": "m1",
                 "values": [{"key": "temp", "value": "80"}, {"key": "rpm", "value": "1200"}]}]}),
        ("std_msgs/msg/UInt8MultiArray", {
            "layout": {"dim": [{"label": "x", "size": 3, "stride": 3}], "data_offset": 0},
            "data": b"\x07\x08\x09"}),
        ("sensor_msgs/msg/Imu", {"header": _header("livox"), "orientation": {"w": 1.0}}),
    ])
    def test_rows_match_flattened_dicts(self, type_name, message):
        definition = DEFINITIONS[type_name]
        raw = _cdr(type_name, message)
        nested = compile_decoder(type_name, definition)(raw)
        expected = {"timestamp_ns": 42}
        flatten_into(nested, expected)
        row = compile_row_decoder(type_name, definition)(raw, 42)
        assert row == expected and list(row) == list(expected)

    @pytest.mark.parametrize("over", [
        {},
        {"seq_f64": [], "bounded_i16": [], "blob": b"", "tags": [], "items": [], "long_seq": []},
        {"seq_f64": [float(i) for i in range(129)], "tags": ["a" * 9, "b"], "long_seq": [1]},
        {"items": [{"label": "x" * 5, "value": 9.0, "kind": 9}] * 30, "blob": b"z" * 1001},
    ])
    def test_custom_rows_match_flattened_dicts(self, over):
        # Row decoders skip what rows drop (arrays of messages or strings,
        # numeric arrays past 20, blobs); what they keep must not move.
        raw = _cdr("my_pkg/msg/Custom", _custom_message(**over), CUSTOM)
        expected = {"timestamp_ns": 1}
        flatten_into(compile_decoder("my_pkg/msg/Custom", CUSTOM)(raw), expected)
        row = compile_row_decoder("my_pkg/msg/Custom", CUSTOM)(raw, 1)
        assert row == expected and list(row) == list(expected)

    def test_row_decoder_rejects_what_the_dict_decoder_rejects(self):
        raw = _cdr("my_pkg/msg/Custom", _custom_message(), CUSTOM)
        with pytest.raises(Exception):
            compile_row_decoder("my_pkg/msg/Custom", CUSTOM)(raw[: len(raw) - 40], 1)

    def test_truncated_message_raises(self):
        raw = _cdr("my_pkg/msg/Custom", _custom_message(), CUSTOM)
        decode = compile_decoder("my_pkg/msg/Custom", CUSTOM)
        with pytest.raises((CDRDecodeError, Exception)):
            decode(raw[: len(raw) // 2])

    def test_wrong_definition_is_caught(self):
        # Bytes of a long message read with a short definition leave a lot over.
        raw = _cdr("my_pkg/msg/Custom", _custom_message(), CUSTOM)
        with pytest.raises(CDRDecodeError, match="does not match"):
            compile_decoder("my_pkg/msg/Small", "int32 a\n")(raw)

    def test_short_type_names_resolve_in_the_same_package(self):
        raw = _cdr("my_pkg/msg/Custom", _custom_message(), CUSTOM)
        short = CUSTOM.replace("my_pkg/Item[] items", "Item[] items").replace(
            "my_pkg/Item[2] pair", "Item[2] pair")
        a = compile_decoder("my_pkg/msg/Custom", short)(raw)
        b = compile_decoder("my_pkg/msg/Custom", CUSTOM)(raw)
        assert a["items"] == b["items"] and a["pair"] == b["pair"]

    def test_a_service_definition_is_unsupported(self):
        # Request and response as one message would read the bytes wrong.
        with pytest.raises(UnsupportedSchema, match="service"):
            compile_decoder("my_pkg/srv/Go_Event", "bool a\n---\nbool b\n")

    def test_big_endian_is_rejected(self):
        raw = bytearray(_cdr("geometry_msgs/msg/PoseStamped", {"header": _header("m")}))
        raw[1] = 0  # CDR_BE
        with pytest.raises(CDRDecodeError):
            compile_decoder("geometry_msgs/msg/PoseStamped",
                            DEFINITIONS["geometry_msgs/msg/PoseStamped"])(bytes(raw))


# ---------------------------------------------------------------------------
# The fast reader against the mcap reader
# ---------------------------------------------------------------------------

def _write_bag(path: Path, messages, *, compression=CompressionType.NONE, chunk_size=1 << 20,
               log_times=None, **options):
    """Write ``(topic, type, message)`` tuples with mcap_ros2. ``log_times``
    overrides the default 1 ms spacing (for out-of-order recordings), and
    ``options`` go to the MCAP writer."""
    with open(path, "wb") as f:
        w = Ros2Writer(f, compression=compression, chunk_size=chunk_size)
        if options:
            f.seek(0)
            f.truncate()
            w._writer = Writer(f, compression=compression, chunk_size=chunk_size, **options)
            w._writer.start(profile="ros2", library="test")
        schemas = {}
        for i, (topic, type_name, msg) in enumerate(messages):
            if type_name not in schemas:
                schemas[type_name] = w.register_msgdef(type_name, DEFINITIONS[type_name])
            t = T0 + (log_times[i] if log_times else i * 1_000_000)
            w.write_message(topic, schemas[type_name], _obj(msg), log_time=t, publish_time=t,
                            sequence=i)
        w.finish()
    return path


def _mixed_messages(n: int):
    out = []
    for i in range(n):
        k = i % 4
        if k == 0:
            out.append(("/imu", "sensor_msgs/msg/Imu", {"header": _header("imu" * (i % 3)),
                        "angular_velocity": {"x": float(i)}}))
        elif k == 1:
            out.append(("/joints", "sensor_msgs/msg/JointState", {
                "header": _header("base"), "name": ["a"], "position": [float(i)],
                "velocity": [] if i % 3 else [1.0]}))
        elif k == 2:
            out.append(("/pose", "geometry_msgs/msg/PoseStamped", {
                "header": _header("map"), "pose": {"position": {"x": float(i)}}}))
        else:
            out.append(("/odom", "nav_msgs/msg/Odometry", {
                "header": _header("odom"), "child_frame_id": "b" * (i % 5)}))
    return out


def _reference(path, topics=None, start=None, end=None):
    with open(path, "rb") as f:
        return [(ch.topic, m.log_time, m.sequence, bytes(m.data))
                for _, ch, m in make_reader(f).iter_messages(topics=topics, start_time=start,
                                                             end_time=end)]


def _fast(path, topics=None, start=None, end=None):
    with open(path, "rb") as f:
        summary = make_reader(f).get_summary()
        assert fast_mcap.can_read(summary)
        names = {cid: ch.topic for cid, ch in summary.channels.items()}
        cids = None if topics is None else [c for c, t in names.items() if t in topics]
        return [(names[m.channel_id], m.log_time, m.sequence, m.data)
                for m in fast_mcap.iter_raw(f, summary, cids, start, end)]


class TestFastReader:
    @pytest.mark.parametrize("compression", [CompressionType.NONE, CompressionType.ZSTD,
                                             CompressionType.LZ4])
    @pytest.mark.parametrize("log_times", ["in_order", "shuffled"])
    @pytest.mark.parametrize("threads", [False, True])
    def test_same_messages_same_order(self, tmp_path, monkeypatch, compression, log_times,
                                      threads):
        if threads:
            # Bags bigger than RAM read ahead in worker threads; pretend this one is.
            monkeypatch.setattr(fast_mcap, "_physical_memory", lambda: 1)
        n = 400
        rng = np.random.default_rng(7)
        times = None
        if log_times == "shuffled":
            # Out-of-order log times make chunks overlap in time, the case the
            # cursor merge exists for. Some duplicates test the tie-break.
            times = (rng.integers(0, n // 2, size=n) * 1_000_000).tolist()
        path = _write_bag(tmp_path / "b.mcap", _mixed_messages(n), compression=compression,
                          chunk_size=2048, log_times=times)
        with open(path, "rb") as f:
            summary = make_reader(f).get_summary()
        assert len(summary.chunk_indexes) > 10
        mid = T0 + (n // 4) * 1_000_000
        cases = [
            dict(), dict(topics=["/imu"]), dict(topics=["/joints", "/odom"]),
            dict(start=mid), dict(end=mid), dict(topics=["/pose"], start=mid - 5_000_000, end=mid),
            dict(topics=[]),
        ]
        for case in cases:
            assert _fast(path, **case) == _reference(path, **case), case

    def test_stopping_early_shuts_the_read_ahead_threads_down(self, tmp_path, monkeypatch):
        import threading

        def readers():
            return [t for t in threading.enumerate() if t.name.startswith("mcap-read")]

        monkeypatch.setattr(fast_mcap, "_physical_memory", lambda: 1)
        path = _write_bag(tmp_path / "b.mcap", _mixed_messages(400), chunk_size=2048)
        with open(path, "rb") as f:
            it = fast_mcap.iter_raw(f, make_reader(f).get_summary())
            assert len([next(it) for _ in range(5)]) == 5
            assert readers()
            it.close()
        assert not readers()

    def test_no_pread_falls_back_to_the_mcap_reader(self, tmp_path, monkeypatch):
        # Would catch: the fast reader calling os.pread on Windows, which
        # doesn't have it, so every indexed bag failed to open there.
        path = _write_bag(tmp_path / "b.mcap", _mixed_messages(200), chunk_size=4096)
        bf = BagFrame(path)
        fast = {t: next(bf[t].iter_chunks(chunk_size=10_000)) for t in bf.topic_names}
        fast_health = bf.health_report()
        monkeypatch.delattr(os, "pread")
        with open(path, "rb") as f:
            assert not fast_mcap.can_read(make_reader(f).get_summary())
        bf = BagFrame(path)
        for t in bf.topic_names:
            assert next(bf[t].iter_chunks(chunk_size=10_000)).equals(fast[t]), t
        assert bf.health_report().score == fast_health.score

    @pytest.mark.parametrize("log_times", ["in_order", "shuffled"])
    @pytest.mark.parametrize("options", [
        dict(use_chunking=False),                              # rosbag2's fastwrite preset
        dict(use_chunking=False, use_statistics=False),
        dict(index_types=IndexType.MESSAGE),                   # chunks nothing points at
        dict(index_types=IndexType.NONE, compression=CompressionType.ZSTD),
    ], ids=["no_chunks", "no_chunks_or_counts", "no_chunk_index", "no_index_zstd"])
    def test_file_without_a_chunk_index(self, tmp_path, monkeypatch, options, log_times):
        # Would catch: every message of a topic held in memory to sort them,
        # on the bags `ros2 bag record --storage-preset-profile fastwrite` writes.
        monkeypatch.setattr(fast_mcap, "_SPAN_BYTES", 2048)
        n = 400
        times = None
        if log_times == "shuffled":
            times = (np.random.default_rng(7).integers(0, n // 2, size=n) * 1_000_000).tolist()
        path = _write_bag(tmp_path / "b.mcap", _mixed_messages(n), chunk_size=2048,
                          log_times=times, **options)
        with open(path, "rb") as f:
            summary = make_reader(f).get_summary()
            assert not summary.chunk_indexes
            assert len(fast_mcap._chunks(f, summary)) > 10
        mid = T0 + (n // 4) * 1_000_000
        for case in [
            dict(), dict(topics=["/imu"]), dict(topics=["/joints", "/odom"]),
            dict(start=mid), dict(end=mid), dict(topics=["/pose"], start=mid - 5_000_000, end=mid),
            dict(topics=[]),
        ]:
            assert _fast(path, **case) == _reference(path, **case), case
        with open(path, "rb") as f:
            written = [(m.log_time, m.sequence) for _, _, m in
                       make_reader(f).iter_messages(log_time_order=False)]
            assert [(e[0], e[3]) for e in fast_mcap.iter_file_order(f, summary)] == written
        sizes = [(t, ns, len(data)) for t, ns, _, data in _reference(path)]
        assert list(parse_bag(path).iter_sizes()) == sizes

    def test_file_without_chunks_reads_only_what_is_asked_for(self, tmp_path, monkeypatch):
        # Would catch: reading every camera frame's pixels to plot an IMU, or
        # to check the frames' timing.
        path = tmp_path / "b.mcap"
        with open(path, "wb") as f:
            w = Writer(f, use_chunking=False)
            w.start(profile="ros2", library="test")
            imu = w.register_channel("/imu", "cdr", w.register_schema(
                "sensor_msgs/msg/Imu", "ros2msg", DEFINITIONS["sensor_msgs/msg/Imu"].encode()))
            cam = w.register_channel("/cam", "cdr", 0)
            data = _cdr("sensor_msgs/msg/Imu", {"header": _header("imu")})
            for i in range(20):
                w.add_message(cam, T0 + i * 10, bytes(1_000_000), T0)
                w.add_message(imu, T0 + i * 10 + 1, data, T0)
            w.finish()
        read = []
        pread = os.pread
        monkeypatch.setattr(os, "pread", lambda fd, n, at: read.append(n) or pread(fd, n, at))
        parser = parse_bag(path)
        assert len(list(parser.iter_raw(["/imu"]))) == 20
        assert [s for t, _, s in parser.iter_sizes() if t == "/cam"] == [1_000_000] * 20
        assert sum(read) < 3_000_000  # of 20 MB

    @pytest.mark.parametrize("at, damage", [
        (200, b"\x05" + b"\xff" * 8),             # a length past the end of the file
        (200, bytes(9)),                          # no record starts with a zero
        (0, None),                                # a message fewer than the index counts
    ], ids=["length", "zeros", "missing"])
    def test_damage_in_a_file_without_chunks(self, tmp_path, monkeypatch, at, damage):
        # Would catch: the messages after the damage left out without a word.
        monkeypatch.setattr(fast_mcap, "_SPAN_BYTES", 2048)
        path = _write_bag(tmp_path / "b.mcap", _mixed_messages(400), use_chunking=False)
        raw = bytearray(path.read_bytes())
        with open(path, "rb") as f:
            entries = list(fast_mcap.iter_file_order(f, make_reader(f).get_summary()))
        record = entries[at][7] - fast_mcap._MESSAGE_HEAD
        if damage:
            raw[record:record + len(damage)] = damage
        else:
            raw[record] = 0x80  # a private record, which readers skip
        path.write_bytes(raw)
        bf = BagFrame(path)
        with pytest.raises(DamagedBagError) as e:
            bf["/imu"].to_polars()
        if damage:
            assert e.value.start_sec == pytest.approx(0.199, abs=0.002)
            assert bf.time_slice(0, e.value.start_sec)["/imu"].to_polars().height >= 49
        else:
            assert "399 messages where its index counts 400" in str(e.value)
            assert e.value.start_sec == 0

    def test_index_without_its_topics(self, tmp_path):
        # Would catch: a bag with 400 messages described as one with no topics.
        path = _write_bag(tmp_path / "b.mcap", _mixed_messages(400), repeat_channels=False,
                          repeat_schemas=False)
        with pytest.raises(UnreadableBagError, match="leaves out its topics.*mcap recover"):
            BagFrame(path).metadata


class TestFramesAndHealth:
    def test_iter_chunks_equals_flattened_messages(self, tmp_path):
        path = _write_bag(tmp_path / "b.mcap", _mixed_messages(200), chunk_size=4096)
        bf = BagFrame(path)
        parser = parse_bag(path)
        for topic in bf.topic_names:
            rows = []
            for m in parser.read_messages(topics=[topic]):
                row = {"timestamp_ns": m.timestamp_ns}
                flatten_into(m.data, row)
                rows.append(row)
            (chunk,) = list(bf[topic].iter_chunks(chunk_size=10_000))
            assert chunk.equals(_rows_to_frame(rows)), topic
        # Schema-decoded types are now columns, not timestamp-only rows.
        pose = next(bf["/pose"].iter_chunks())
        assert "pose.position.x" in pose.columns

    def test_health_counts_every_message(self, tmp_path):
        path = _write_bag(tmp_path / "b.mcap", _mixed_messages(200), chunk_size=4096)
        report = BagFrame(path).health_report()
        assert set(report.topic_scores) == {"/imu", "/joints", "/pose", "/odom"}


class TestPrefixReads:
    """Rows of metadata-only types read a payload prefix, not the pixels."""

    def _camera_bag(self, path, n=6, h=120, w=200):
        msgs = []
        for i in range(n):
            pixels = np.full((h, w, 3), i, dtype=np.uint8).tobytes()  # 72 KB: past the prefix
            msgs.append(("/cam", "sensor_msgs/msg/Image", {
                "header": _header("camera_rgb_optical_frame", sec=i), "height": h, "width": w,
                "encoding": "rgb8", "is_bigendian": 0, "step": w * 3, "data": pixels}))
            msgs.append(("/pose", "geometry_msgs/msg/PoseStamped", {
                "header": _header("map", sec=i), "pose": {"position": {"x": float(i)}}}))
        return _write_bag(path, msgs, chunk_size=1 << 18)

    def _reference_frame(self, path, topic):
        rows = []
        for m in parse_bag(path).read_messages(topics=[topic]):
            row = {"timestamp_ns": m.timestamp_ns}
            flatten_into(m.data, row)
            rows.append(row)
        return _rows_to_frame(rows)

    def test_image_rows_from_a_prefix(self, tmp_path):
        path = self._camera_bag(tmp_path / "cam.mcap")
        (chunk,) = list(BagFrame(path)["/cam"].iter_chunks())
        assert chunk.equals(self._reference_frame(path, "/cam"))
        assert chunk["data_length"].to_list() == [120 * 200 * 3] * 6

    def test_a_prefix_too_short_rereads_the_message(self, tmp_path, monkeypatch):
        from resurrector.ingest import parser as parser_mod

        monkeypatch.setattr(parser_mod, "_METADATA_PREFIX", 16)  # cuts into the header
        path = self._camera_bag(tmp_path / "cam.mcap")
        (chunk,) = list(BagFrame(path)["/cam"].iter_chunks())
        assert chunk.equals(self._reference_frame(path, "/cam"))

    @pytest.mark.parametrize("compression", [CompressionType.NONE, CompressionType.ZSTD])
    def test_point_cloud_rows_have_the_stamp_and_is_dense(self, tmp_path, compression):
        """Would catch: a table without either, though is_dense=False is what says points can be NaN."""
        clouds = [("/points", "sensor_msgs/msg/PointCloud2", {
            "header": _header("lidar", sec=i), "height": 1, "width": n, "fields": [
                {"name": axis, "offset": 4 * k, "datatype": 7, "count": 1} for k, axis in enumerate("xyz")],
            "is_bigendian": False, "point_step": 12, "row_step": 12 * n, "data": b"\1" * (12 * n), "is_dense": i % 2 == 0,
        }) for i, n in enumerate([20_000, 20_000, 5, 5, 0, 0])]  # 240 KB is past the prefix, 60 bytes aren't
        path = _write_bag(tmp_path / "pc.mcap", clouds, compression=compression)
        (chunk,) = list(BagFrame(path)["/points"].iter_chunks())
        assert chunk["is_dense"].to_list() == [True, False] * 3
        assert chunk["header.stamp_sec"].to_list() == list(range(6)) and set(chunk["header.stamp_nsec"]) == {345}
        assert chunk.equals(self._reference_frame(path, "/points"))

    @pytest.mark.parametrize("n", [5, 20_000], ids=["read whole", "read to the prefix"])
    def test_a_point_cloud_cut_short_has_no_is_dense(self, tmp_path, n):
        """Would catch: the first byte of the next record read as is_dense."""
        kind = "sensor_msgs/msg/PointCloud2"
        whole = _cdr(kind, {**TestTheBagsOwnVersionOfAType.MESSAGES[kind], "data": b"\1" * 4 * n, "is_dense": True})
        with open(tmp_path / "pc.mcap", "wb") as f:
            w = Writer(f, compression=CompressionType.NONE)
            w.start()
            channel = w.register_channel("/pc", "cdr", w.register_schema(kind, "ros2msg", DEFINITIONS[kind].encode()))
            for i, payload in enumerate((whole, whole[:-1], whole[:-9])):
                w.add_message(channel, T0 + i, payload, T0 + i)
            w.finish()
        assert BagFrame(tmp_path / "pc.mcap")["/pc"].to_polars()["is_dense"].to_list() == [True, None, None]
        assert [m.data["is_dense"] for m in BagFrame(tmp_path / "pc.mcap")["/pc"].iter_messages()] == [True, None, None]

    def test_sizes_without_reading_payloads(self, tmp_path):
        path = self._camera_bag(tmp_path / "cam.mcap")
        got = list(parse_bag(path).iter_sizes())
        with open(path, "rb") as f:
            expected = [(ch.topic, m.log_time, len(m.data))
                        for _, ch, m in make_reader(f).iter_messages()]
        assert got == expected
