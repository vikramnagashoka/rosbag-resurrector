"""An action topic of a LeRobot or RLDS dataset has to have its data in the
action. A camera's was its height and width, a trajectory's was nothing, and
the export was a success."""

from __future__ import annotations

import json
import logging
import re
import sys
from contextlib import closing
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from fastapi.testclient import TestClient
from mcap.reader import make_reader
from mcap.writer import Writer
from typer.testing import CliRunner

from resurrector.agent.tools import _payload_note
from resurrector.cli.main import app as cli
from resurrector.core.bag_frame import _LEFT_OUT, BagFrame
from resurrector.core.concatenated import concatenate_bags
from resurrector.core.dataset import BagRef, DatasetManager, SyncConfig
from resurrector.core.exceptions import (
    DamagedBagError, DecodeFailedError, EmptyExportError, NotAnActionError, TopicNotFoundError, UndecodableTopicError,
)
from resurrector.core.export import Exporter, fields_left_out, left_out_text
from resurrector.core.export_listing import some
from resurrector.core.lerobot_export import MAX_VIDEO_FPS, export_lerobot
from resurrector.core.splits import split_export
from resurrector.dashboard.api import app
from resurrector.ingest.parser import _DECODER_REGISTRY, described, register_decoder, unregister_decoder
from tests.fixtures.rlds import fake_tensorflow, read_rlds
from tests.fixtures.typed_bag import write_typed_bag
from tests.fixtures.undecodable_bag import write_undecodable_bag
from tests.test_damaged_bags import damage, write_bag
from tests.test_lerobot_export import fake_lerobot  # noqa: F401  (a fixture)

VEC = "float64 x\nfloat64 y\n"
LAYOUT = f"std_msgs/MultiArrayLayout layout\n%s[] data\n{'=' * 80}\nMSG: std_msgs/MultiArrayLayout\n" \
         f"std_msgs/MultiArrayDimension[] dim\nuint32 data_offset\n{'=' * 80}\n" \
         "MSG: std_msgs/MultiArrayDimension\nstring label\nuint32 size\nuint32 stride\n"
SCAN = "float32 angle_min\nfloat32 angle_max\nfloat32[] ranges\n"
HEADER = f"std_msgs/Header header\n%s{'=' * 80}\nMSG: std_msgs/Header\nbuiltin_interfaces/Time stamp\nstring frame_id\n" \
         f"{'=' * 80}\nMSG: builtin_interfaces/Time\nint32 sec\nuint32 nanosec\n"
IMAGE = HEADER % "uint32 height\nuint32 width\nstring encoding\nuint8 is_bigendian\nuint32 step\nuint8[] data\n"


def nested(outer: str, name: str, inner: str) -> str:
    return f"{outer}{'=' * 80}\nMSG: {name}\n{inner}"


def layout(n: int) -> dict:
    return {"dim": [{"label": "joints", "size": n, "stride": n}], "data_offset": 0}


def image(i: int) -> dict:
    return {"header": {"stamp": {"sec": 1, "nanosec": i}, "frame_id": "cam"}, "height": 48, "width": 64,
            "encoding": "rgb8", "is_bigendian": 0, "step": 192, "data": bytes([i]) * 9216}


MULTI = "std_msgs/msg/Float64MultiArray", LAYOUT % "float64"
DURATION = f"{'=' * 80}\nMSG: builtin_interfaces/Duration\nint32 sec\nuint32 nanosec\n"
DEBUG = nested("float32[] action\nmy_msgs/Entry[] entries\n", "my_msgs/Entry", "string name\nfloat32 value\n")
POINTS = nested(HEADER % "uint32 height\nuint32 width\nsensor_msgs/PointField[] fields\nbool is_bigendian\nuint32 point_step\n"
                "uint32 row_step\nuint8[] data\nbool is_dense\n", "sensor_msgs/PointField",
                "string name\nuint32 offset\nuint8 datatype\nuint32 count\n")
TRAJECTORY = nested("string[] joint_names\ntrajectory_msgs/JointTrajectoryPoint[] points\n",
                    "trajectory_msgs/JointTrajectoryPoint", "float64[] positions\n")
LOW_CMD = nested("my_msgs/MotorCmd[20] motor_cmd\nuint32 crc\n", "my_msgs/MotorCmd", "float32 q\nfloat32 tau\n")


def cloud(i: int) -> dict:
    fields = [{"name": n, "offset": 4 * k, "datatype": 7, "count": 1} for k, n in enumerate("xyz")]
    return {"header": image(i)["header"], "height": 1, "width": 2, "fields": fields, "is_bigendian": False, "point_step": 12, "row_step": 24,
            "data": bytes(24), "is_dense": True}


# type, definition, message number i, and what the action would lack, or None for one that has its command.
KINDS = {
    "twist": ("geometry_msgs/msg/Twist", nested("geometry_msgs/Vector3 linear\n", "geometry_msgs/Vector3", VEC),
              lambda i: {"linear": {"x": i, "y": 0}}, None),
    "joints by name": ("sensor_msgs/msg/JointState", "string[] name\nfloat64[] position\nfloat64[] velocity\n",
                       lambda i: {"name": ["a", "b"], "position": [i, 1] if i > 5 else [], "velocity": []}, None),
    "joints": (*MULTI, lambda i: {"layout": layout(3), "data": [i, 2, 3]}, None),
    "joints, 3 and then 6": (*MULTI, lambda i: {"layout": layout(3), "data": [i] * (3 if i < 9 else 6)}, None),
    "7 joints, an id and a name": ("my_msgs/msg/Arm", "float64[7] joints\nuint8[16] uuid\nstring name\n",
                                   lambda i: {"joints": [i] * 7, "uuid": bytes(16), "name": "a"}, None),
    "gripper": ("std_msgs/msg/Bool", "bool data\n", lambda i: {"data": i % 2 == 0}, None),
    "encoder counts and an id": ("my_msgs/msg/Counts", "int32[2] counts\nuint8[16] goal_id\n",
                                 lambda i: {"counts": [i, 1], "goal_id": bytes(16)}, None),
    "a pose with a covariance": ("my_msgs/msg/Pose", "float64[6] pose\nfloat64[36] covariance\n",
                                 lambda i: {"pose": [i] * 6, "covariance": [0] * 36}, None),
    "a length of time": ("my_msgs/msg/Open", "builtin_interfaces/Duration open_for\n" + DURATION,
                         lambda i: {"open_for": {"sec": i, "nanosec": 0}}, None),
    "128 numbers": ("my_msgs/msg/N", "float32[] q\n", lambda i: {"q": [i] * 128}, None),
    "129 numbers": ("my_msgs/msg/N", "float32[] q\n", lambda i: {"q": [i] * 129}, "its q (129 numbers) would be left out"),
    "joints, once 200 of them": (*MULTI, lambda i: {"layout": layout(3), "data": [i] * (200 if i == 9 else 3)},
                                 "its data (in the rows where it has more than 128 numbers; up to 200) would be left out"),
    "camera": ("sensor_msgs/msg/Image", IMAGE, image, "its data (the pixels) would be left out"),
    "video": ("foxglove_msgs/msg/CompressedVideo", "uint32 sec\nuint8[] data\nstring format\n",
              lambda i: {"sec": i, "data": bytes(3000), "format": "h264"}, "its data (bytes) would be left out"),
    "points": ("sensor_msgs/msg/PointCloud2", POINTS, cloud, "its data (the points) would be left out"),
    "scan": ("my_msgs/msg/Scan", SCAN, lambda i: {"angle_min": 0, "angle_max": 1, "ranges": [i] * 360},
             "its ranges (360 numbers) would be left out"),
    "360 ranges, always": ("my_msgs/msg/Ring", "uint32 seq\nfloat32[360] ranges\n", lambda i: {"seq": i, "ranges": [i] * 360},
                           "its ranges (360 numbers) would be left out"),
    "trajectory": ("trajectory_msgs/msg/JointTrajectory", TRAJECTORY,
                   lambda i: {"joint_names": ["a"], "points": [{"positions": [i]}]},
                   "its points (a list with positions) would be left out"),
    "motors": ("my_msgs/msg/LowCmd", LOW_CMD, lambda i: {"motor_cmd": [{"q": i, "tau": 0}] * 20, "crc": i},
               "its motor_cmd (20 items with q, tau) would be left out"),
    "200 numbers": (*MULTI, lambda i: {"layout": layout(200), "data": [i] * 200}, "its data (200 numbers) would be left out"),
    "never a number": (*MULTI, lambda i: {"layout": {"dim": [], "data_offset": 0}, "data": []}, "it has no data"),
    "never a number, and a label": (*MULTI, lambda i: {"layout": layout(0), "data": []}, "it has no data"),
    "CAN frame": ("can_msgs/msg/Frame", "uint32 id\nbool is_extended\nuint8 dlc\nuint8[8] data\n",
                  lambda i: {"id": 5, "is_extended": False, "dlc": 8, "data": bytes([i] * 8)}, "its data (8 bytes) would be left out"),
    "CAN frame and a clock": ("my_msgs/msg/Can", "float64 at\nuint32 id\nuint8[8] data\n",
                              lambda i: {"at": i, "id": 5, "data": bytes([i] * 8)}, "its data (8 bytes) would be left out"),
    "a pose and two gripper bytes": ("my_msgs/msg/Hand", "float32[6] pose\nuint8[2] gripper\n",
                                     lambda i: {"pose": [i] * 6, "gripper": bytes([i, 0])}, "its gripper (2 bytes) would be left out"),
    "10 bytes, and later 3,000": ("my_msgs/msg/Vid", "float32 age\nuint8[] data\n",
                                  lambda i: {"age": i, "data": bytes(10 if i < 9 else 3000)}, "its data (bytes) would be left out"),
    "targets and a debug list": ("my_msgs/msg/Policy", DEBUG, lambda i: {"action": [i, 1], "entries": [{"name": "a", "value": i}]},
                                 "its entries (a list with name, value) would be left out"),
    "words": ("my_msgs/msg/Words", "string[] commands\n", lambda i: {"commands": ["go", "left"]}, "its commands (text) would be left out"),
    "a covariance alone": ("my_msgs/msg/Cov", "float64[36] covariance\n", lambda i: {"covariance": [0] * 36},
                           "its covariance (36 numbers) would be left out"),
    "nothing": ("std_msgs/msg/Empty", "# no fields\n", lambda i: {}, "it has no data"),
}


@pytest.fixture(autouse=True)
def _writers(monkeypatch, fake_lerobot):  # noqa: F811
    monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
    monkeypatch.setattr("resurrector.core.export.require_export_dependencies", lambda f: None)
    monkeypatch.setenv("COLUMNS", "1000")


def write(path: Path, kind: str) -> Path:
    twist, (name, text, message, *_) = KINDS["twist"], KINDS[kind]
    return write_typed_bag(path, {"/obs": twist[:2], "/cmd": (name, text)}, [
        (i * 50_000_000, topic, make(i)) for i in range(20) for topic, make in (("/obs", twist[2]), ("/cmd", message))])


def action_of(out: Path, format: str, lerobot) -> list[str]:
    """The fields of the action that the export wrote, as the messages name them."""
    if format == "lerobot":
        names = lerobot.create[-1]["features"].get("action", {}).get("names", [])
    else:
        folder = min(p.parent for p in out.rglob("features.json"))  # of each split, or of the one dataset
        names = [n.removeprefix("action/") for n in read_rlds(folder)[0]["steps"] if n.startswith("action/")]
    return [re.sub(r"^\w+?(/|__)", "", n) for n in names]


def only(names: list[str]) -> str:
    """How a refusal lists the ``names`` an action would have."""
    return f"the action would have only {some(names, 6)}." if names else "there would be no action."


@pytest.mark.parametrize("format", ["lerobot", "rlds"])
@pytest.mark.parametrize("kind", KINDS)
def test_refused_when_the_dataset_would_lack_the_command(tmp_path, fake_lerobot, kind, format):  # noqa: F811
    """Would catch: a reason that says other than what the option then writes."""
    name, *_, lacks = KINDS[kind]
    if kind == "camera" and format == "lerobot":
        lacks = "its pictures would be an observation"
    bag = BagFrame(write(tmp_path / "b.mcap", kind))
    settings = {"format": format, "sync": format == "rlds", "action_topics": ["/cmd"]}
    bag.export(output=tmp_path / "any", allow_any_action=True, **settings)
    action = action_of(tmp_path / "any", format, fake_lerobot)
    if lacks is None:
        bag.export(output=tmp_path / "out", **settings)
        assert action and action_of(tmp_path / "out", format, fake_lerobot) == action
        return
    with pytest.raises(NotAnActionError) as e:
        bag.export(output=tmp_path / "out", **settings)
    assert str(e.value).startswith(f"/cmd ({name}) isn't taken as the action: {lacks}, and {only(action)} The action should")
    # With nothing left there is no "what is left".
    assert e.value.nothing_left == (action == [])
    assert str(e.value).endswith("If what is left is that command, or you want it anyway, use allow_any_action=True." if action else
                                 "To export it anyway, use allow_any_action=True.")
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize("kind", ["twist", "CAN frame"])
def test_concatenated_bags(tmp_path, kind):
    """Would catch: an AttributeError for every RLDS export of them, also without an action."""
    bags = concatenate_bags([write(tmp_path / f"{k}.mcap", kind) for k in "ab"])
    for sync in (True, False):
        Exporter().export(bags, ["/obs", "/cmd"], "rlds", tmp_path / f"plain-{sync}", sync=sync)
    settings = {"sync": True, "action_topics": ["/cmd"]}
    if kind == "CAN frame":
        with pytest.raises(NotAnActionError, match=r"isn't taken as the action in a\.mcap, b\.mcap: its data \(8 bytes\) would"):
            Exporter().export(bags, ["/obs"], "rlds", tmp_path / "out", **settings)
        settings["allow_any_action"] = True
    Exporter().export(bags, ["/obs"], "rlds", tmp_path / "out", **settings)
    assert action_of(tmp_path / "out", "rlds", None)
    split = {"train": 0.5, "val": 0.5}
    split_export(bags, ["/obs"], tmp_path / "numpy", split, "random", format="numpy", downsample_hz=5)
    Exporter().export(bags, ["/obs"], "numpy", tmp_path / "all", downsample_hz=5)
    assert len(np.load(tmp_path / "all" / "obs.npz")["linear.x"]) < 20  # of 40
    split_export(bags, ["/obs"], tmp_path / "random", split, "random", format="parquet")
    rows = [pl.read_parquet(tmp_path / "random" / part / "obs.parquet") for part in split]
    assert sorted(pl.concat(rows)["linear.x"]) == sorted([*range(20)] * 2) and all(map(len, rows))
    # Where they aren't taken, the user is told what to do. Would catch: "no attribute 'duration_sec'".
    for run, said in (
        (lambda out: Exporter().export(bags, ["/obs"], "lerobot", out), r"LeRobot export .* export_lerobot\(\[bag, \.\.\.\]"),
        (lambda out: export_lerobot([bags], ["/obs"], out), r"LeRobot export .* export_lerobot\(\[bag, \.\.\.\]"),
        (lambda out: split_export(bags, ["/obs"], out, split, format="csv"), r'Split each bag by itself, or .* \(strategy="random"\)\.$'),
        (lambda out: split_export(bags, ["/obs"], out, split, format="rlds"), r"Split each bag by itself\.$"),
    ):
        with pytest.raises(ValueError, match=said):
            run(tmp_path / "no")
        assert not (tmp_path / "no").exists()


@pytest.mark.parametrize("joints, what", [(np.arange(7.0), "7 numbers"), (tuple(range(7)), r"List\(Int64\)")])
def test_a_decoder_of_ones_own(tmp_path, joints, what):
    """Would catch: 7 joints that a decoder returns as an array gone, and the action the gripper alone."""
    bag = write(tmp_path / "b.mcap", "gripper")
    register_decoder("std_msgs/msg/Bool", lambda data: {"q": joints, "gripper": 0.5})
    try:
        with pytest.raises(NotAnActionError, match=rf"its q \({what}\) would be left out, and the action would have only gripper\."):
            BagFrame(bag).export(format="lerobot", output=tmp_path / "out", action_topics=["/cmd"])
    finally:
        unregister_decoder("std_msgs/msg/Bool")


GRASP = {"grasp": [1.0, 2.0, 3.0]}


@pytest.mark.parametrize("kind", ["camera", "points"])
@pytest.mark.parametrize("format", ["lerobot", "rlds"])
@pytest.mark.parametrize("beside", ["alone", "beside the built-in fields"])
def test_a_decoder_that_gives_the_command_of_a_picture_or_cloud(tmp_path, monkeypatch, fake_lerobot, kind, format, beside):  # noqa: F811
    """Would catch: a grasp computed from the pixels refused, as the built-in decoder has none of them; and
    the option to take it anyway ending in "No decodable frame"."""
    bag, type_ = BagFrame(write(tmp_path / "b.mcap", kind)), KINDS[kind][0]
    built_in = _DECODER_REGISTRY[type_]
    monkeypatch.setitem(_DECODER_REGISTRY, type_, lambda data: GRASP if beside == "alone" else {**built_in(data), **GRASP})
    ways = [lambda out: bag.export(["/obs"], format, out, sync=format == "rlds", action_topics=["/cmd"])]
    if format == "lerobot":
        ways += [lambda out, t=t: export_lerobot([bag], t, out, action_topics=["/cmd"]) for t in (["/obs"], ["/obs", "/cmd"], None)]
    for i, export in enumerate(ways):
        export(tmp_path / f"{i}")
        action = action_of(tmp_path / f"{i}", format, fake_lerobot)
        assert action[-3:] == ["grasp.0", "grasp.1", "grasp.2"] and (len(action) == 3) == (beside == "alone")
        if format == "lerobot":  # pictures, if the decoder says where they are
            assert ("observation.images.cmd" in fake_lerobot.create[-1]["features"]) == (kind == "camera" and beside != "alone")
    described_too = {"data"} if kind == "camera" else {"data", "fields"}
    assert set(fields_left_out(bag["/cmd"])) == (set() if beside == "alone" else described_too)
    assert set(fields_left_out(bag["/cmd"], "lerobot")) == (set() if beside == "alone" or kind == "camera" else described_too)


def shape(message: dict) -> dict:
    return {"height": message["height"], "width": message["width"]}


@pytest.mark.parametrize("format", ["lerobot", "rlds"])
@pytest.mark.parametrize("kind", ["camera", "points"])
@pytest.mark.parametrize("fields", [
    dict, shape, lambda m: {k: v for k, v in m.items() if not k.startswith("_")}, lambda m: {**m, "_frame": 1},
], ids=["all of them", "its shape", "not where the data is", "and a private one"])
def test_a_decoder_that_only_describes_a_picture_or_cloud(tmp_path, monkeypatch, caplog, fake_lerobot, kind, format, fields):  # noqa: F811
    """One that corrects an encoding, say. Would catch: an action of the picture's height and width, always or
    when the first message is damaged."""
    type_, bag = KINDS[kind][0], BagFrame(write(tmp_path / "b.mcap", kind))
    built_in = _DECODER_REGISTRY[type_]
    whole = "the pixels" if kind == "camera" else "the points"

    def damaged_at_first(data):
        message = built_in(data)
        if message["header"]["stamp_nsec"] == 0:
            raise ValueError("cut short")
        return fields(message)

    def empty_at_first(data):
        message = built_in(data)
        return fields(message) if message["header"]["stamp_nsec"] else {}

    settings = {"sync": format == "rlds", "action_topics": ["/cmd"]}
    for decoder in (damaged_at_first, empty_at_first, lambda data: fields(built_in(data))):
        monkeypatch.setitem(_DECODER_REGISTRY, type_, decoder)
        caplog.clear()
        described(bag["/cmd"])
        assert not caplog.text
        with pytest.raises(NotAnActionError) as e:
            bag.export(["/obs"], format, tmp_path / "out", **settings)
        assert fields_left_out(bag["/cmd"])["data"] == whole
        assert _payload_note(bag, ["/cmd"], "csv")["payload_left_out"] == [{"topic": "/cmd", "type": type_}]
    bag.export(["/obs"], format, tmp_path / "out", **settings, allow_any_action=True)
    pictures = kind == "camera" and format == "lerobot" and "_pixel_data_offset" in fields({"_pixel_data_offset": 0, "height": 1, "width": 1})
    assert (f"isn't taken as the action: {'its pictures would be an observation' if pictures else f'its data ({whole}) would be left out'}, "
            f"and {only(action_of(tmp_path / 'out', format, fake_lerobot))}") in str(e.value)
    assert pictures == (format == "lerobot" and "observation.images.cmd" in fake_lerobot.create[-1]["features"])


@pytest.mark.parametrize("format", ["lerobot", "rlds"])
@pytest.mark.parametrize("kind", ["camera", "points"])
def test_a_decoder_that_finds_nothing_at_first(tmp_path, monkeypatch, fake_lerobot, kind, format):  # noqa: F811
    """Would catch: a video asked of a topic that has a grasp from the third picture on."""
    bag, type_ = BagFrame(write(tmp_path / "b.mcap", kind)), KINDS[kind][0]
    built_in = _DECODER_REGISTRY[type_]
    settings = {"sync": format == "rlds", "action_topics": ["/cmd"]}
    for nothing in (lambda: {}, lambda: 1 / 0):  # or that can't read the first one
        monkeypatch.setitem(_DECODER_REGISTRY, type_, lambda data: GRASP if built_in(data)["header"]["stamp_nsec"] > 1 else nothing())
        bag.export(["/obs"], format, tmp_path / "out", **settings, overwrite=True)
        assert action_of(tmp_path / "out", format, fake_lerobot) == ["grasp.0", "grasp.1", "grasp.2"]
    monkeypatch.setitem(_DECODER_REGISTRY, type_, lambda data: {})
    with pytest.raises(NotAnActionError, match="it has no data, and there would be no action"):
        bag.export(["/obs"], format, tmp_path / "none", **settings)
    bag.export(["/obs"], format, tmp_path / "none", **settings, allow_any_action=True)
    assert action_of(tmp_path / "none", format, fake_lerobot) == []


def test_a_command_from_a_picture_can_be_faster_than_video(tmp_path, monkeypatch):
    """Would catch: a version refused for the rate of a camera it writes no video of."""
    bag = write(tmp_path / "b.mcap", "camera")
    monkeypatch.setitem(_DECODER_REGISTRY, KINDS["camera"][0], lambda data: GRASP)
    with closing(DatasetManager(tmp_path / "index.db")) as mgr:
        mgr.create("ds")
        settings = {"export_format": "lerobot", "downsample_hz": MAX_VIDEO_FPS + 1}
        mgr.create_version("ds", "1", [BagRef(str(bag))], topics=["/obs"], action_topics=["/cmd"], **settings)
        mgr.export_version("ds", "1", tmp_path / "out")
        with pytest.raises(ValueError, match="/cmd would be video"):
            mgr.create_version("ds", "2", [BagRef(str(bag))], topics=["/obs", "/cmd"], **settings)


@pytest.mark.parametrize("kind, built_in", [("camera", "export-frames"), ("points", "decode_pointcloud2_xyz")])
def test_the_way_to_get_what_is_left_out(tmp_path, monkeypatch, caplog, kind, built_in):
    """Would catch: a command that writes the pictures, for the 200 numbers that a decoder of one's own made of them."""
    bag, type_ = BagFrame(write(tmp_path / "b.mcap", kind)), KINDS[kind][0]
    decoder = _DECODER_REGISTRY[type_]

    def said() -> str:
        caplog.clear()
        monkeypatch.setattr("resurrector.core.export._WARNED", set())
        bag.export(["/cmd"], "parquet", tmp_path / "out", overwrite=True)
        note = left_out_text(bag["/cmd"], fields_left_out(bag["/cmd"]), ["c.mcap"])
        assert ("(and the same for c.mcap)" in note) == ("export-frames" in note)
        return caplog.text

    assert built_in in said()
    monkeypatch.setitem(_DECODER_REGISTRY, type_, lambda data: {**decoder(data), **GRASP})
    assert built_in in said()
    monkeypatch.setitem(_DECODER_REGISTRY, type_, lambda data: {"grasps": [1.0] * 200, "n": 3})
    text = said()
    assert "grasps (200 numbers). To get them, use iter_messages() in Python." in text and built_in not in text
    assert _payload_note(bag, ["/cmd"], "csv") == {} and set(fields_left_out(bag["/cmd"], "lerobot")) == {"grasps"}


def test_a_recording_without_a_length(tmp_path):
    """One message, or all at one time. Would catch: "no attribute 'total_duration_sec'" for NumPy at a rate."""
    twist = KINDS["twist"]
    settings = {"format": "numpy", "downsample_hz": 10}
    for n in (1, 3):
        path = write_typed_bag(tmp_path / f"{n}.mcap", {"/obs": twist[:2]}, [(0, "/obs", twist[2](i)) for i in range(n)])
        bag = BagFrame(path)
        bag.export(["/obs"], output=tmp_path / f"{n}", **settings)
        Exporter().export(concatenate_bags([path]), ["/obs"], "numpy", tmp_path / f"joined-{n}", downsample_hz=10)
        for out in (f"{n}", f"joined-{n}"):
            assert np.load(tmp_path / out / "obs.npz")["linear.x"].tolist() == [0]
        with closing(DatasetManager(tmp_path / f"{n}.db")) as mgr:
            mgr.create("ds")
            mgr.create_version("ds", "1", [BagRef(str(path))], export_format="numpy", downsample_hz=10)
            mgr.export_version("ds", "1", tmp_path / f"version-{n}")
    with pytest.raises(EmptyExportError):
        several(tmp_path / "s.mcap").time_slice(0.01, 0.02).export(["/obs"], output=tmp_path / "none", **settings)


@pytest.mark.parametrize("beside, taken", [
    *((f"uint8[4] {name}", True) for name in ("uuid", "goal_id", "crc", "crc32", "sha256", "md5", "hash_2", "checksum", "signature", "mac",
                                              "reserve", "reserved0", "pad", "padding1", "padding_1", "reserved_bytes", "mac_address",
                                              "sha256sum", "unused", "spare", "crc8_0")),
    # Not a name of these, and not bytes.
    *((f"uint8[4] {name}", False) for name in ("humid", "valid", "touch_pad", "left_pad", "padded", "machine", "bids", "target_ids")),
    ("float32[160] crc", False),
])
@pytest.mark.parametrize("format", ["lerobot", "rlds"])
def test_bytes_that_are_no_command_by_their_name(tmp_path, beside, taken, format):
    """Would catch: joint targets refused for the checksum beside them."""
    message = {"q": [1] * 7, beside.split()[1]: bytes(4) if "uint8" in beside else [0] * 160}
    bag = several(tmp_path / "b.mcap", cmd=("my_msgs/msg/Q", f"float32[7] q\n{beside}\n", lambda i: message))
    settings = {"output": tmp_path / "out", "sync": format == "rlds", "action_topics": ["/cmd"]}
    if taken:
        bag.export(["/obs"], format, **settings)
    else:
        with pytest.raises(NotAnActionError, match=f"its {beside.split()[1]} .* would be left out, and the action would have only q.0"):
            bag.export(["/obs"], format, **settings)


def test_a_decoder_whose_array_is_empty_at_first(tmp_path):
    """Would catch: the first 1,000 messages speaking for the rest."""
    bag = write_typed_bag(tmp_path / "b.mcap", {"/obs": KINDS["twist"][:2], "/cmd": KINDS["gripper"][:2]}, [
        (i * 10_000_000, t, m) for i in range(1500) for t, m in (("/obs", KINDS["twist"][2](i)), ("/cmd", {"data": i > 1200}))])
    register_decoder("std_msgs/msg/Bool", lambda data: {"q": np.zeros(7 * data[-1]), "gripper": 0.5})
    try:
        with pytest.raises(NotAnActionError, match=r"its q \(7 numbers\) would be left out"):
            BagFrame(bag).export(format="lerobot", output=tmp_path / "out", action_topics=["/cmd"])
    finally:
        unregister_decoder("std_msgs/msg/Bool")


def several(path: Path, **kinds) -> BagFrame:
    """A bag with /obs and a topic of each of ``kinds``: {its name: (type, definition, message)}."""
    kinds = {"obs": KINDS["twist"], **kinds}
    return BagFrame(write_typed_bag(path, {f"/{t}": k[:2] for t, k in kinds.items()},
                                    [(i * 50_000_000, f"/{t}", k[2](i)) for i in range(9) for t, k in kinds.items() if k[2]]))


STAMP = f"{'=' * 80}\nMSG: builtin_interfaces/Time\nint32 sec\nuint32 nanosec\n"
SAY = ("std_msgs/msg/String", "string data\n", lambda i: {"data": "go"})
SAID = ("my_msgs/msg/Said", "builtin_interfaces/Time stamp\nstring text\n" + STAMP,
        lambda i: {"stamp": {"sec": i, "nanosec": 0}, "text": "go"})
MODE = ("my_msgs/msg/Mode", "uint8 mode\nstring text\n", lambda i: {"mode": i, "text": "go"})
CLOCKED = {name: ("my_msgs/msg/Clocked", f"{type_} {name}\nstring text\n", lambda i, name=name: {name: i, "text": "go"})
           for type_, name in (("float64", "stamp"), ("float64", "time"), ("uint64", "stamp_ns"), ("uint64", "stamp_us"),
                               ("float64", "timestamp_ms"), ("float64", "stamp_seconds"), ("int64", "stamp_nanoseconds"),
                               ("float64", "time_stamp"))}
VIBRATE = ("my_msgs/msg/Vibrate", "uint16 time_ms\n", lambda i: {"time_ms": i})  # for how long
OPEN = ("my_msgs/msg/Open", "float32 time_s\nstring valve\n", lambda i: {"time_s": i, "valve": "a"})
LONG = ("my_msgs/msg/Long", "float64 move_time\nstring text\n", lambda i: {"move_time": i, "text": "go"})
TICK = ("my_msgs/msg/Tick", "builtin_interfaces/Time stamp\n" + STAMP, lambda i: {"stamp": {"sec": i, "nanosec": 0}})


@pytest.mark.parametrize("format, topics, said", [
    ("rlds", {"say": SAY}, {}),
    ("lerobot", {"say": SAY}, {"say": "its data (text) would be left out, and there would be no action."}),
    ("rlds", {"said": SAID}, {}),
    ("lerobot", {"said": SAID}, {"said": "its text (text) would be left out, and the action would have only stamp.sec, stamp.nanosec."}),
    *(("lerobot", {"clocked": k}, {"clocked": f"its text (text) would be left out, and the action would have only {name}."})
      for name, k in CLOCKED.items()),
    ("lerobot", {"long": LONG}, {}),
    ("lerobot", {"vibrate": VIBRATE}, {}),
    ("rlds", {"vibrate": VIBRATE}, {}),
    ("lerobot", {"open": OPEN}, {}),
    ("lerobot", {"mode": MODE}, {}),
    ("lerobot", {"tick": TICK}, {"tick": "it has no data but a time stamp, and the action would have only stamp.sec, stamp.nanosec."}),
    ("rlds", {"tick": TICK}, {"tick": "it has no data but a time stamp, and the action would have only stamp.sec, stamp.nanosec."}),
    # What one topic lacks says nothing of the others.
    ("lerobot", {"arm": KINDS["joints"], "go": KINDS["nothing"]}, {"go": "it has no data, and it would add nothing to the action."}),
    ("rlds", {"go": KINDS["nothing"], "arm": KINDS["joints"]}, {"go": "it has no data, and it would add nothing to the action."}),
    ("lerobot", {"plan": KINDS["trajectory"], "policy": KINDS["targets and a debug list"]}, {
        "plan": "its points (a list with positions) would be left out, and it would add nothing to the action.",
        "policy": "its entries (a list with name, value) would be left out, and of it the action would have only action.0, action.1."}),
    ("rlds", {"policy": KINDS["targets and a debug list"], "go": KINDS["nothing"]}, {
        "policy": "its entries (a list with name, value) would be left out, and of it the action would have only action.0, action.1.",
        "go": "it has no data, and it would add nothing to the action."}),
    ("lerobot", {"plan": KINDS["trajectory"], "say": SAY}, {
        "plan": "its points (a list with positions) would be left out, and there would be no action.",
        "say": "its data (text) would be left out, and there would be no action."}),
    # A topic that never says anything: named by the export, unless it's all there is.
    ("lerobot", {"arm": KINDS["joints"], "quiet": (*SAY[:2], None)}, {}),
    ("lerobot", {"quiet": (*SAY[:2], None)}, {"quiet": "it has no messages in the exported range, and there would be no action."}),
    ("rlds", {"quiet": (*SAY[:2], None)}, {"quiet": "it has no messages in the exported range, and there would be no action."}),
], ids=lambda v: v if isinstance(v, str) else "+".join(v) or "taken")
def test_several_action_topics(tmp_path, format, topics, said):
    bag = several(tmp_path / "b.mcap", **topics)
    settings = {"output": tmp_path / "out", "sync": format == "rlds", "action_topics": [f"/{t}" for t in topics]}
    if said:
        with pytest.raises(NotAnActionError) as e:
            bag.export(["/obs"], format, **settings)
        assert e.value.topics == {f"/{t}": f"/{t} ({topics[t][0]}) isn't taken as the action: {why}" for t, why in said.items()}
        assert e.value.nothing_left == ("only" not in " ".join(said.values()))
        assert not (tmp_path / "out").exists()
        settings["allow_any_action"] = True
    bag.export(["/obs"], format, **settings)


@pytest.mark.parametrize("kind", ["twist", "joints", "camera", "nothing"])
@pytest.mark.parametrize("format", ["lerobot", "rlds"])
def test_silent_in_the_exported_range_only(tmp_path, fake_lerobot, kind, format):  # noqa: F811
    """An RLDS step has the columns of such a topic, without a value. Would catch: "there would be no action"."""
    k = KINDS[kind]
    bag = write_typed_bag(tmp_path / "b.mcap", {"/obs": KINDS["twist"][:2], "/cmd": k[:2]}, [
        (i * 50_000_000, t, m(i)) for i in range(40) for t, m in (("/obs", KINDS["twist"][2]), ("/cmd", k[2])) if t == "/obs" or i < 18])
    late = BagFrame(bag).time_slice(1.2, 1.9)
    settings = {"format": format, "sync": format == "rlds", "action_topics": ["/cmd"]}
    late.export(["/obs"], output=tmp_path / "any", allow_any_action=True, **settings)
    action = action_of(tmp_path / "any", format, fake_lerobot)
    assert bool(action) == (format == "rlds" and kind != "nothing")
    with pytest.raises(NotAnActionError) as e:
        late.export(["/obs"], output=tmp_path / "out", **settings)
    said = f"{only(action)[:-1]}, without a value." if action else only(action)
    assert f": it has no messages in the exported range, and {said} The action should" in str(e.value)
    assert e.value.nothing_left and str(e.value).endswith("To export it anyway, use allow_any_action=True.")


def test_a_version_silent_in_two_ways(tmp_path):
    """One bag has /cmd outside the range only, and one never. Each episode has the columns of both. Would
    catch: "there would be no action" of the one."""
    twist = KINDS["twist"]
    outside = write_typed_bag(tmp_path / "outside.mcap", {"/obs": twist[:2], "/cmd": twist[:2]}, [
        (i * 50_000_000, t, twist[2](i)) for i in range(40) for t in ("/obs", "/cmd") if t == "/obs" or i < 18])
    never = several(tmp_path / "never.mcap", cmd=(*twist[:2], None)).path
    refs = [BagRef(str(outside), start_time="1.2s"), BagRef(str(never))]
    settings = {"topics": ["/obs"], "export_format": "rlds", "action_topics": ["/cmd"], "sync_config": sync_config("rlds")}
    with closing(DatasetManager(tmp_path / "index.db")) as mgr:
        mgr.create("ds")
        with pytest.raises(NotAnActionError) as e:
            mgr.create_version("ds", "1", refs, **settings)
        mgr.create_version("ds", "1", refs, **settings, allow_any_action=True)
        out = mgr.export_version("ds", "1", tmp_path / "out")
    assert str(e.value).startswith("/cmd (geometry_msgs/msg/Twist) isn't taken as the action in outside.mcap, never.mcap: it has no messages "
                                   "in the exported range, and the action would have only linear.x, linear.y, without a value.")
    episodes = [ep for f in Path(out).rglob("features.json") for ep in read_rlds(f.parent)]
    assert len(episodes) == 2 and all({"action/cmd__linear.x", "action/cmd__linear.y"} <= set(ep["steps"]) for ep in episodes)


def test_an_export_without_rows_is_an_empty_export(tmp_path):
    """Would catch: an option offered that ends in another error."""
    bag = several(tmp_path / "b.mcap", quiet=(*SAY[:2], None), still=(*SAY[:2], None))
    for topics, anchor in ((["/still"], None), (["/obs"], "/quiet")):
        with pytest.raises(EmptyExportError):
            bag.export(topics, "rlds", output=tmp_path / "out", sync=True, sync_anchor=anchor, action_topics=["/quiet"])
    empty = BagFrame(write_typed_bag(tmp_path / "empty.mcap", {"/obs": SAY[:2], "/cmd": SAY[:2]}, []))
    for topics in (None, ["/obs"], ["/obs", "/cmd"]):
        with pytest.raises(EmptyExportError):
            export_lerobot([empty], topics, tmp_path / "out", action_topics=["/cmd"])


def test_a_camera_named_only_as_the_action_is_an_observation(tmp_path, fake_lerobot):  # noqa: F811
    """What the refusal says. Would catch: a dataset without the pictures from this function alone."""
    bag = BagFrame(write(tmp_path / "b.mcap", "camera"))
    for topics in (["/obs"], ["/obs", "/cmd"], None):
        with pytest.raises(NotAnActionError, match="its pictures would be an observation"):
            export_lerobot([bag], topics, tmp_path / "out", action_topics=["/cmd"])
        export_lerobot([bag], topics, tmp_path / "out", action_topics=["/cmd"], allow_any_action=True, overwrite=True)
        assert "observation.images.cmd" in fake_lerobot.create[-1]["features"]
    with pytest.raises(TopicNotFoundError, match="/cmmd"):
        export_lerobot([bag], ["/obs"], tmp_path / "no", action_topics=["/cmmd"])


# Each way to make one of these datasets: (bag, out, index, allow) -> None, raising RuntimeError with what a command printed.
SITES = {}


def site(option):
    return lambda run: SITES.setdefault(run.__name__, (option, run))


def run_cli(*args) -> None:
    r = CliRunner().invoke(cli, [str(a) for a in args])
    if r.exit_code:
        raise RuntimeError(" ".join(r.output.split()))


def flag(allow) -> list[str]:
    return ["--allow-any-action"] if allow else []


@site("allow_any_action=True")
def bag_frame(bag, out, index, allow, format):
    BagFrame(bag).export(format=format, output=out, sync=format == "rlds", action_topics=["/cmd"], allow_any_action=allow)


@site("allow_any_action=True")
def bag_frame_split(bag, out, index, allow, format):
    BagFrame(bag).export(format=format, output=out, sync=format == "rlds", action_topics=["/cmd"], allow_any_action=allow,
                         split={"train": 0.5, "val": 0.5})


@site("allow_any_action=True")
def exporter(bag, out, index, allow, format):
    Exporter().export(BagFrame(bag), ["/obs", "/cmd"], format, out, sync=format == "rlds", action_topics=["/cmd"],
                      allow_any_action=allow)


@site("allow_any_action=True")
def splits(bag, out, index, allow, format):
    split_export(BagFrame(bag), ["/obs", "/cmd"], out, {"train": 0.5, "val": 0.5}, format=format, sync=format == "rlds",
                 action_topics=["/cmd"], allow_any_action=allow)


@site("allow_any_action=True")
def lerobot_function(bag, out, index, allow, format):
    if format != "lerobot":
        pytest.skip("lerobot only")
    export_lerobot([BagFrame(bag)], ["/obs", "/cmd"], out, fps=10, action_topics=["/cmd"], allow_any_action=allow)


@site("--allow-any-action")
def cli_export(bag, out, index, allow, format):
    run_cli("export", bag, "-f", format, "-o", out, "--action-topic", "/cmd", *(["--sync", "nearest"] * (format == "rlds")), *flag(allow))


@site("--allow-any-action")
def cli_preset_split(bag, out, index, allow, format):
    run_cli("export", bag, "--preset", format, "-o", out, "--action-topic", "/cmd", "--split", "train=0.5", "--split", "val=0.5", *flag(allow))


def made(index) -> None:
    with closing(DatasetManager(index)) as mgr:
        mgr.create("ds")


def forget_the_option(mgr) -> None:
    """Make the only version one of before there was an option."""
    [(text,)] = mgr.conn.execute("SELECT config_json FROM dataset_versions").fetchall()
    config = json.loads(text)
    config.pop("allow_any_action")
    mgr.conn.execute("UPDATE dataset_versions SET config_json = ?", [json.dumps(config)])


@site("allow_any_action=True")
def dataset_manager(bag, out, index, allow, format):
    made(index)
    with closing(DatasetManager(index)) as mgr:
        try:
            mgr.create_version("ds", "1", [BagRef(str(bag))], export_format=format, action_topics=["/cmd"],
                               sync_config=sync_config(format), allow_any_action=allow)
        except NotAnActionError:
            assert mgr.get_dataset("ds")["versions"] == []
            raise
        mgr.export_version("ds", "1", out)


def sync_config(format):
    return SyncConfig("nearest") if format == "rlds" else None


@site("--allow-any-action")
def cli_dataset(bag, out, index, allow, format):
    made(index)
    run_cli("dataset", "add-version", "ds", "1", "-b", bag, "-f", format, "--action-topic", "/cmd", "--db", index,
            *(["--sync", "nearest"] * (format == "rlds")), *flag(allow))
    run_cli("dataset", "export", "ds", "1", "-o", out, "--db", index)


@site("--allow-any-action of a new version (`dataset add-version`)")
def cli_dataset_of_an_older_version(bag, out, index, allow, format):
    """Its settings say nothing of the option."""
    made(index)
    with closing(DatasetManager(index)) as mgr:
        mgr.create_version("ds", "1", [BagRef(str(bag))], export_format=format, action_topics=["/cmd"],
                           sync_config=sync_config(format), allow_any_action=True)
        if not allow:
            forget_the_option(mgr)
    run_cli("dataset", "export", "ds", "1", "-o", out, "--db", index)


@site("allow_any_action=True")
def dashboard(bag, out, index, allow, format):
    made(index)
    client = TestClient(app)
    r = client.post("/api/datasets/ds/versions", json={
        "version": "1", "bag_refs": [{"path": str(bag)}], "action_topics": ["/cmd"], "export_format": format,
        "sync_config": {} if format == "rlds" else None, **({"allow_any_action": True} if allow else {})})
    if r.status_code != 200:
        detail = r.json()["detail"]
        assert r.status_code == 400 and detail["kind"] == "not_an_action"
        assert detail["why"].endswith('or you want it anyway, choose "Add it anyway".')  # the form's button
        raise RuntimeError(detail["message"])
    r = client.post("/api/datasets/ds/versions/1/export", json={"output_dir": str(out)})
    assert r.status_code == 200, r.text


@pytest.mark.parametrize("format", ["lerobot", "rlds"])
@pytest.mark.parametrize("name", SITES)
def test_every_way_to_export_refuses_a_camera_and_takes_the_option(tmp_path, monkeypatch, fake_lerobot, name, format):  # noqa: F811
    """Would catch: a policy trained to output 48 and 64, from any of these."""
    option, run = SITES[name]
    index, bag = tmp_path / "index.db", write(tmp_path / "b.mcap", "camera")
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(index))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    with pytest.raises((NotAnActionError, RuntimeError)) as e:
        run(bag, tmp_path / "out", index, False, format)
    said = str(e.value)
    lacks = "its pictures would be an observation" if format == "lerobot" else "its data (the pixels) would be left out"
    assert f"/cmd (sensor_msgs/msg/Image) isn't taken as the action: {lacks}, and the action would have only " in said
    assert f"or you want it anyway, use {option}." in said
    assert not (tmp_path / "out").exists() and fake_lerobot.create == []

    index.unlink(missing_ok=True)
    run(bag, tmp_path / "out", index, True, format)
    assert any(n.endswith("height") for n in action_of(tmp_path / "out", format, fake_lerobot))


@pytest.mark.parametrize("settings, said", [
    ({"format": "csv"}, "allow_any_action only applies to the lerobot and rlds formats"),
    ({"format": "lerobot"}, "allow_any_action only applies with action_topics"),
    ({"format": "lerobot", "action_topics": ["/cmd"]}, None),
])
def test_an_option_that_does_nothing_is_named(tmp_path, caplog, settings, said):
    with caplog.at_level(logging.WARNING):
        BagFrame(write(tmp_path / "b.mcap", "twist")).export(output=tmp_path / "o", allow_any_action=True, **settings)
    assert (said or "") in caplog.text and ("allow_any_action" in caplog.text) == bool(said)


def grown(path: Path, empty: int, then: int, n: int = 1500) -> Path:
    """/cmd is a list of joint positions that is empty in the first ``empty`` messages."""
    return write_typed_bag(path, {"/obs": KINDS["twist"][:2], "/cmd": ("my_msgs/msg/J", "bool enable\nfloat32[] position\n")}, [
        (i * 10_000_000, topic, m) for i in range(n) for topic, m in (
            ("/obs", {"linear": {"x": i, "y": 0}}), ("/cmd", {"enable": True, "position": [i] * then if i >= empty else []}))])


def test_the_answer_is_one_for_the_whole_recording(tmp_path, fake_lerobot):  # noqa: F811
    """Would catch: a version that exports once and is refused the second time, as the dashboard had read
    the topic to its end by then; and an action called empty whose numbers come later."""
    late = BagFrame(grown(tmp_path / "late.mcap", 1200, 200))
    with pytest.raises(NotAnActionError, match=r"its position \(200 numbers\) would be left out, and the action would have only enable\."):
        late.export(format="lerobot", output=tmp_path / "out", action_topics=["/cmd"])
    late.time_slice(0, 5).export(format="lerobot", output=tmp_path / "early", action_topics=["/cmd"])
    BagFrame(grown(tmp_path / "ok.mcap", 1200, 6)).export(format="lerobot", output=tmp_path / "ok", action_topics=["/cmd"])

    def message(i):
        return {"on": True, "q": [i, i] if i > 1200 else [], "extra": bytes(4 if i < 1300 else 400)}

    bag = write_typed_bag(tmp_path / "c.mcap", {"/obs": KINDS["twist"][:2], "/cmd": ("my_msgs/msg/C", "bool on\nfloat32[] q\nuint8[] extra\n")},
                          [(i * 10_000_000, t, m) for i in range(1500) for t, m in (("/obs", KINDS["twist"][2](i)), ("/cmd", message(i)))])
    said = []
    for read in (lambda view: None, lambda view: next(view.iter_chunks(10)), lambda view: view.to_polars(), lambda view: view.left_out_fields()):
        _LEFT_OUT.clear()
        read(BagFrame(bag)["/cmd"])
        with pytest.raises(NotAnActionError) as e:
            BagFrame(bag).export(format="lerobot", output=tmp_path / "out", action_topics=["/cmd"])
        said.append(str(e.value))
    BagFrame(bag).export(format="lerobot", output=tmp_path / "any", action_topics=["/cmd"], allow_any_action=True)
    assert set(said) == {said[0]} and f"its extra (bytes) would be left out, and {only(['on', 'q.0', 'q.1'])}" in said[0]
    assert action_of(tmp_path / "any", "lerobot", fake_lerobot) == ["on", "q.0", "q.1"]


def test_the_bags_of_a_version_are_named(tmp_path):
    """Would catch: 50 runs, one of them with a list where the others have none, and no word on which; or the
    reason and the type of one bag given for another."""
    bags = [grown(tmp_path / f"run{k}.mcap", 0, 200 + k if k > 1 else 3, 20) for k in range(4)]
    with closing(DatasetManager(tmp_path / "index.db")) as mgr:
        mgr.create("ds")

        def refused(*paths, format="lerobot") -> str:
            with pytest.raises(NotAnActionError) as e:
                mgr.create_version("ds", "1", [BagRef(str(b)) for b in paths], export_format=format, action_topics=["/cmd"],
                                   sync_config=sync_config(format))
            return e.value.topics["/cmd"]

        assert refused(*bags) == ("/cmd (my_msgs/msg/J) isn't taken as the action in run2.mcap, run3.mcap: its position would be left out, "
                                  "and the action would have only enable.")
        assert refused(*bags[:3]).startswith("/cmd (my_msgs/msg/J) isn't taken as the action in run2.mcap: its position (202 numbers) would")
        twist, camera, plan = (write(tmp_path / f"{n}.mcap", n) for n in ("twist", "camera", "trajectory"))
        assert refused(twist, camera, plan, format="rlds").replace("and the action would have only header.stamp_sec, header.stamp_nsec, "
                                                                   "header.frame_id, height, width, encoding and 3 more", "...") == (
            "/cmd (sensor_msgs/msg/Image) isn't taken as the action in camera.mcap: its data (the pixels) would be left out, .... "
            "/cmd (trajectory_msgs/msg/JointTrajectory) isn't taken as the action in trajectory.mcap: its points (a list with positions) "
            "would be left out, and there would be no action.")
        kinds = [write(tmp_path / f"{i}.mcap", n) for i, n in enumerate(("camera", "trajectory", "points", "motors", "CAN frame"))]
        assert refused(*kinds, format="rlds").endswith(" Nor in 2 more bags.")
        for wrong in (1, "no", None):
            with pytest.raises(ValueError, match="allow_any_action is True or False, got"):
                mgr.create_version("ds", "1", [BagRef(str(bags[0]))], export_format="lerobot", action_topics=["/cmd"],
                                   allow_any_action=wrong)
        assert mgr.get_dataset("ds")["versions"] == []
    with pytest.raises(NotAnActionError, match=r"action in run2\.mcap, run3\.mcap: "):
        export_lerobot([BagFrame(b) for b in bags], ["/obs", "/cmd"], tmp_path / "out", action_topics=["/cmd"])


@pytest.mark.parametrize("format", ["lerobot", "rlds"])
def test_a_run_without_the_command_is_left_to_the_export(tmp_path, format):
    """One of two runs in which nothing was sent on /cmd. Would catch: LeRobot's refusal of bags that differ,
    which an option here can't change, hidden behind this one."""
    quiet = several(tmp_path / "quiet.mcap", cmd=(*KINDS["twist"][:2], None)).path
    with closing(DatasetManager(tmp_path / "index.db")) as mgr:
        mgr.create("ds")
        mgr.create_version("ds", "1", [BagRef(str(write(tmp_path / "a.mcap", "twist"))), BagRef(str(quiet))], topics=["/obs"],
                           export_format=format, action_topics=["/cmd"], sync_config=sync_config(format))
        with pytest.raises(NotAnActionError, match="it has no messages in the exported range, and there would be no action"):
            mgr.create_version("ds", "2", [BagRef(str(quiet))], topics=["/obs"], export_format=format, action_topics=["/cmd"],
                               sync_config=sync_config(format))


@pytest.mark.parametrize("format", ["lerobot", "rlds"])
def test_a_bag_with_nothing_to_export_is_not_named(tmp_path, format):
    """Would catch: the user sent to look at a recording that the dataset takes no row from."""
    still = (*KINDS["twist"][:2], None)
    quiet = several(tmp_path / "quiet.mcap", cmd=still)
    empty = BagFrame(write_typed_bag(tmp_path / "empty.mcap", {"/obs": still[:2], "/cmd": still[:2]}, []))
    said = r"isn't taken as the action in quiet\.mcap: it has no messages"
    settings = {"topics": ["/obs"], "export_format": format, "action_topics": ["/cmd"], "sync_config": sync_config(format)}
    refs = [BagRef(str(b.path)) for b in (quiet, empty)]
    with closing(DatasetManager(tmp_path / "index.db")) as mgr:
        mgr.create("ds")
        with pytest.raises(NotAnActionError, match=said):
            mgr.create_version("ds", "1", refs, **settings)
        mgr.create_version("ds", "1", refs, **settings, allow_any_action=True)
        forget_the_option(mgr)
        with pytest.raises(NotAnActionError, match=said):
            mgr.export_version("ds", "1", tmp_path / "out")
    if format == "lerobot":
        for topics in (["/obs"], None):
            with pytest.raises(NotAnActionError, match=said):
                export_lerobot([quiet, empty], topics, tmp_path / "out", action_topics=["/cmd"])


@pytest.mark.parametrize("format", ["lerobot", "rlds"])
def test_a_bag_without_the_anchor(tmp_path, format):
    """A synced table has a row for each message of its anchor, and LeRobot has its own frames. Would catch: a
    bag refused for its action that gives RLDS no step; and a camera taken in LeRobot, as the anchor is silent."""
    still = (*KINDS["twist"][:2], None)
    good = several(tmp_path / "good.mcap", cmd=KINDS["twist"], tick=TICK)
    camera = several(tmp_path / "camera.mcap", cmd=KINDS["camera"], tick=still)
    settings = {"topics": ["/obs", "/tick"], "export_format": format, "action_topics": ["/cmd"],
                "sync_config": SyncConfig("nearest", anchor="/tick")}
    with closing(DatasetManager(tmp_path / "index.db")) as mgr:
        mgr.create("ds")

        def make_and_export():
            mgr.create_version("ds", "1", [BagRef(str(b.path)) for b in (good, camera)], **settings)
            forget_the_option(mgr)
            mgr.export_version("ds", "1", tmp_path / "out")

        if format == "rlds":
            make_and_export()
        else:
            with pytest.raises(NotAnActionError, match=r"action in camera\.mcap: its pictures would be"):
                make_and_export()
    with pytest.raises(NotAnActionError if format == "lerobot" else EmptyExportError):
        camera.export(["/obs", "/tick"], format, output=tmp_path / "one", sync=True, sync_anchor="/tick", action_topics=["/cmd"])


def test_the_dashboard_says_what_to_press_for_a_version_that_cannot_be_exported(tmp_path, monkeypatch):
    index, bag = tmp_path / "index.db", write(tmp_path / "b.mcap", "camera")
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(index))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    with pytest.raises(RuntimeError):
        SITES["cli_dataset_of_an_older_version"][1](bag, tmp_path / "out", index, False, "lerobot")
    r = TestClient(app).post("/api/datasets/ds/versions/1/export", json={"output_dir": str(tmp_path / "out")})
    assert r.status_code == 400
    assert r.json()["detail"].endswith('or you want it anyway, add it as a new version and choose "Add it anyway".')


@pytest.mark.parametrize("read", ["all of it", "the start"])
def test_the_check_says_nothing_of_its_own(tmp_path, caplog, capsys, read):
    """Would catch: "name is not in the table" for every arm, from a command that makes no table."""
    index, bag = tmp_path / "index.db", write(tmp_path / "b.mcap", "joints by name")
    if read == "the start":  # lists of one length say in the first messages what they hold
        bag = write_typed_bag(tmp_path / "c.mcap", {"/obs": KINDS["twist"][:2], "/cmd": ("my_msgs/msg/F", "string[2] name\nfloat64[2] q\n")}, [
            (i * 10_000_000, t, m) for i in range(2500) for t, m in (("/obs", KINDS["twist"][2](i)), ("/cmd", {"name": ["a", "b"], "q": [i, 1]}))])
    with closing(DatasetManager(index)) as mgr, caplog.at_level(logging.WARNING):
        mgr.create("ds")
        mgr.create_version("ds", "1", [BagRef(str(bag))], export_format="lerobot", action_topics=["/cmd"])
    assert "not in the table" not in caplog.text + capsys.readouterr().err


@pytest.mark.parametrize("format", ["lerobot", "rlds"])
def test_a_version_does_not_put_a_skipped_action_back(tmp_path, fake_lerobot, format):  # noqa: F811
    bag = write_undecodable_bag(tmp_path / "run.mcap")
    with closing(DatasetManager(tmp_path / "index.db")) as mgr:
        mgr.create("ds")
        mgr.create_version("ds", "1", [BagRef(str(bag))], export_format=format,
                           sync_config=SyncConfig() if format == "rlds" else None, action_topics=["/gizmo"])
        with pytest.raises(UndecodableTopicError):
            mgr.export_version("ds", "1", tmp_path)
        out = mgr.export_version("ds", "1", tmp_path, skip_undecodable=True)
        assert action_of(out, format, fake_lerobot) == []
        record = json.loads((out / "dataset_config.json").read_text())
        assert record["config"]["action_topics"] == []
        assert record["not_applied"]["action_topics"] == ["/gizmo"]
        assert "Actions come from" not in (out / "README.md").read_text()
        with pytest.raises(UndecodableTopicError):
            mgr.export_version("ds", "1", tmp_path)


def test_a_topic_that_cannot_be_read_has_its_own_error(tmp_path):
    """Would catch: a damaged recording, or one without definitions, called a wrong choice of topic."""
    write_undecodable_bag(tmp_path / "u.mcap")
    with pytest.raises(UndecodableTopicError):
        BagFrame(tmp_path / "u.mcap").export(format="lerobot", output=tmp_path / "out", action_topics=["/gizmo"])

    bag = write_typed_bag(tmp_path / "b.mcap", {"/obs": KINDS["twist"][:2], "/cmd": KINDS["scan"][:2]}, [
        (i * 50_000_000, t, m) for i in range(20) for t, m in (("/obs", KINDS["twist"][2](i)), ("/cmd", KINDS["scan"][2](i)))])
    with open(bag, "rb") as f, open(tmp_path / "cut.mcap", "wb") as g:
        w = Writer(g)
        w.start(profile="ros2", library="test")
        ids = {}
        for schema, channel, m in make_reader(f).iter_messages():
            if channel.topic not in ids:
                ids[channel.topic] = w.register_channel(channel.topic, "cdr", w.register_schema(schema.name, schema.encoding, schema.data))
            w.add_message(ids[channel.topic], m.log_time, m.data[:6 if channel.topic == "/cmd" else None], m.publish_time)
        w.finish()
    with pytest.raises(DecodeFailedError):
        BagFrame(tmp_path / "cut.mcap").export(format="lerobot", output=tmp_path / "out", action_topics=["/cmd"])

    # A version of a damaged recording can be made, as without an action topic: its export says what is damaged.
    harmed = write_bag(tmp_path / "harmed.mcap")  # /a and /b
    damage(harmed, chunk=0)
    with closing(DatasetManager(tmp_path / "index.db")) as mgr:
        mgr.create("ds")
        for version, actions in (("1", None), ("2", ["/a"])):
            mgr.create_version("ds", version, [BagRef(str(harmed))], export_format="lerobot", action_topics=actions)
            with pytest.raises(DamagedBagError):
                mgr.export_version("ds", version, tmp_path / "out")
