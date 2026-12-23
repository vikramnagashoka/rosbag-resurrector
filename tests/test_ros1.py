"""ROS 1 recordings: read from MCAP, converted from .bag, same tables as ROS 2.

The first part builds its ROS 1 bytes by hand. The second compares with
``rosbags``, so it runs where the [ros1] extra is installed (CI's
extras-test job).
"""

from __future__ import annotations

import io
import random
import shutil
import struct
import subprocess

import numpy as np
import polars as pl
import pytest
from mcap.writer import Writer

from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import UndecodableTopicError
from resurrector.ingest import convert, ros1msg
from resurrector.ingest.parser import load_decoders, parse_bag, register_decoder, unregister_decoder
from resurrector.ingest.ros2msg import CDRDecodeError

HEADER = "Header header\n"
HEADER_DEF = "=" * 80 + "\nMSG: std_msgs/Header\nuint32 seq\ntime stamp\nstring frame_id\n"
XYZ = "float64 x\nfloat64 y\nfloat64 z\n"
IMU = (HEADER + "geometry_msgs/Quaternion orientation\nfloat64[9] orientation_covariance\n"
       "geometry_msgs/Vector3 angular_velocity\nfloat64[9] angular_velocity_covariance\n"
       "geometry_msgs/Vector3 linear_acceleration\nfloat64[9] linear_acceleration_covariance\n"
       + HEADER_DEF + "=" * 80 + f"\nMSG: geometry_msgs/Quaternion\n{XYZ}float64 w\n"
       + "=" * 80 + f"\nMSG: geometry_msgs/Vector3\n{XYZ}")
IMAGE = (HEADER + "uint32 height\nuint32 width\nstring encoding\nuint8 is_bigendian\nuint32 step\nuint8[] data\n"
         + HEADER_DEF)


def _string(s: str) -> bytes:
    return struct.pack("<I", len(s.encode())) + s.encode()


def _header(i: int, frame: str) -> bytes:
    return struct.pack("<III", i, 100 + i, 5) + _string(frame)


def write_ros1_mcap(path, topics: dict, *, encoding="ros1", schema_encoding="ros1msg", profile="ros1"):
    """``{topic: (type, definition, [payload, ...])}`` as ``mcap convert`` writes it, at 10 Hz."""
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile=profile, library="test")
        channels = {}
        for topic, (name, definition, _) in topics.items():
            schema = w.register_schema(name, schema_encoding, definition.encode())
            channels[topic] = w.register_channel(topic, encoding, schema)
        for topic, (_, _, payloads) in topics.items():
            for i, data in enumerate(payloads):
                w.add_message(channels[topic], log_time=10**18 + i * 10**8, data=data,
                              publish_time=10**18 + i * 10**8)
        w.finish()
    return path


@pytest.fixture
def ros1_mcap(tmp_path):
    # An odd-length frame id: everything after it is unaligned in ROS 1.
    imu = [_header(i, "imu_a") + struct.pack("<37d", *(i * 100 + k for k in range(37))) for i in range(20)]
    pixels = np.arange(4 * 6 * 3, dtype=np.uint8)
    image = [_header(i, "cam") + struct.pack("<II", 4, 6) + _string("rgb8") + struct.pack("<BI", 0, 18)
             + struct.pack("<I", 72) + (pixels + i).tobytes() for i in range(20)]
    return write_ros1_mcap(tmp_path / "run.mcap", {
        "/imu": ("sensor_msgs/Imu", IMU, imu), "/camera": ("sensor_msgs/Image", IMAGE, image),
    })


def test_ros1_topics_in_an_mcap_read_like_ros2_ones(ros1_mcap):
    """Would have caught: every converted .bag opening with no decodable topics."""
    bf = BagFrame(ros1_mcap)
    assert bf.undecodable_topics() == []
    assert {t.name: t.message_type for t in bf.topics} == {
        "/imu": "sensor_msgs/msg/Imu", "/camera": "sensor_msgs/msg/Image"}
    df = bf["/imu"].to_polars()
    assert df["header.stamp_sec"].to_list()[:2] == pytest.approx([100.000000005, 101.000000005])
    assert df["orientation.x"][3] == 300 and df["orientation.w"][3] == 303
    assert df["angular_velocity.x"][3] == 313 and df["linear_acceleration.z"][3] == 327
    assert df["header.frame_id"].unique().to_list() == ["imu_a"]
    assert not [c for c in df.columns if "seq" in c]
    images = list(bf["/camera"].iter_images())
    assert len(images) == 20 and images[2][1].shape == (4, 6, 3) and images[2][1].flat[5] == 7
    assert bf.sync(["/imu", "/camera"]).height == 20


def test_ros1_bytes_are_never_read_as_cdr(ros1_mcap, tmp_path):
    """Would have caught: --decoders on a converted bag giving CDR garbage."""
    share = tmp_path / "msgs" / "my_msgs" / "msg"
    share.mkdir(parents=True)
    (share / "Pair.msg").write_text("float64 a\nfloat64 b\n")
    load_decoders(tmp_path / "msgs")
    payload = struct.pack("<dd", 1.5, 2.5)
    # The bag's own definition is unusable, so only the loaded one could read it.
    bag = write_ros1_mcap(tmp_path / "pair.mcap", {"/pair": ("my_msgs/Pair", "other_msgs/Missing x", [payload] * 3)})
    bf = BagFrame(bag)
    [undecodable] = bf.undecodable_topics()
    assert "ROS 1" in undecodable.reason
    with pytest.raises(UndecodableTopicError):
        bf["/pair"].to_polars()


@pytest.mark.parametrize("encoding", ["json", "protobuf"])
def test_payloads_that_arent_ros_are_refused_with_the_reason(tmp_path, encoding):
    bag = write_ros1_mcap(tmp_path / "j.mcap", {"/imu": ("sensor_msgs/msg/Imu", "{}", [b'{"x": 1}'] * 3)},
                          encoding=encoding, schema_encoding="jsonschema", profile="")
    [undecodable] = BagFrame(bag).undecodable_topics()
    assert encoding in undecodable.reason


def test_a_decoder_the_user_registered_still_gets_the_files_own_bytes(tmp_path):
    bag = write_ros1_mcap(tmp_path / "j.mcap", {"/n": ("my/msg/N", "{}", [b"1017", b"1018"])},
                          encoding="json", schema_encoding="jsonschema", profile="")
    register_decoder("my/msg/N", lambda data: {"n": int(data)})
    try:
        assert [m.data["n"] for m in parse_bag(bag).read_messages()] == [1017, 1018]
    finally:
        unregister_decoder("my/msg/N")


def test_damaged_ros1_messages_become_empty_rows_not_a_crash(tmp_path):
    good = _header(1, "f") + struct.pack("<37d", *range(37))
    payloads = [good, good[:50], good + b"\0", b"\xff" * len(good), good]
    bag = write_ros1_mcap(tmp_path / "bad.mcap", {"/imu": ("sensor_msgs/Imu", IMU, payloads)})
    df = BagFrame(bag)["/imu"].to_polars()
    assert df["orientation.x"].is_null().to_list() == [False, True, True, True, False]


def test_a_huge_length_in_the_data_is_refused_before_anything_is_allocated():
    _, _, to_cdr = ros1msg.to_ros2("a/B", b"C[] items\n================\nMSG: a/C\nstring s\n")
    with pytest.raises(CDRDecodeError):
        to_cdr(struct.pack("<I", 0xFFFFFFFF))
    with pytest.raises(CDRDecodeError):
        to_cdr(struct.pack("<I", 1_000_000))


def test_a_definition_that_contains_itself_is_reported(tmp_path):
    bag = write_ros1_mcap(tmp_path / "loop.mcap", {"/x": ("a/B", "a/B child\n", [b"\0" * 8])})
    [undecodable] = BagFrame(bag).undecodable_topics()
    assert "ROS 1 definition" in undecodable.reason


# ---------------------------------------------------------------- against rosbags


@pytest.fixture(scope="module")
def ros1_messages():
    pytest.importorskip("rosbags")
    from tests.fixtures import ros1_messages
    return ros1_messages


def test_every_shared_type_converts_to_the_bytes_ros2_would_send(ros1_messages):
    r = ros1_messages
    types = r.shared_types()
    assert len(types) > 100 and "sensor_msgs/msg/PointCloud2" in types and "tf/msg/tfMessage" in types
    for t in types:
        rng = random.Random(t)
        definition, _ = r.ROS1.generate_msgdef(t)
        _, _, to_cdr = ros1msg.to_ros2(t.replace("/msg/", "/"), definition.encode())
        for _ in range(10):
            message = r.random_message(t, rng)
            assert to_cdr(bytes(r.ROS1.serialize_ros1(message, t))) == r.cdr(message, t), t


def _recording(r):
    """``(topic, ROS 1 type, time_ns, message)`` for one second of a robot."""
    from PIL import Image

    rng = random.Random(7)
    types = r.ROS1.types

    def header(i, frame):
        return types["std_msgs/msg/Header"](
            seq=i, stamp=types["builtin_interfaces/msg/Time"](sec=1_700_000_000, nanosec=i * 10**7), frame_id=frame)

    for i in range(100):
        t = 1_700_000_000 * 10**9 + i * 10**7
        for topic, type_name, every in (
            ("/imu", "sensor_msgs/msg/Imu", 1), ("/joints", "sensor_msgs/msg/JointState", 2),
            ("/scan", "sensor_msgs/msg/LaserScan", 10), ("/tf", "tf2_msgs/msg/TFMessage", 5),
            ("/tf_old", "tf/msg/tfMessage", 5), ("/marker", "visualization_msgs/msg/Marker", 10),
            ("/odom", "nav_msgs/msg/Odometry", 5), ("/info", "sensor_msgs/msg/CameraInfo", 10),
        ):
            if i % every:
                continue
            m = r.random_message(type_name, rng)
            if type_name == "sensor_msgs/msg/JointState":
                m = type(m)(header=header(i, ""), name=["a", "b"], position=np.array([i / 10, 1.0]),
                            velocity=np.array([0.5, i]), effort=np.array([], dtype=np.float64))
            yield topic, type_name, t, m
        if i % 10:
            continue
        pixels = np.random.default_rng(i).integers(0, 255, (8, 10, 3), dtype=np.uint8)
        yield "/camera", "sensor_msgs/msg/Image", t, types["sensor_msgs/msg/Image"](
            header=header(i, "cam"), height=8, width=10, encoding="bgr8", is_bigendian=0, step=30,
            data=pixels.reshape(-1))
        png = io.BytesIO()
        Image.fromarray(pixels).save(png, format="PNG")
        yield "/camera/compressed", "sensor_msgs/msg/CompressedImage", t, types["sensor_msgs/msg/CompressedImage"](
            header=header(i, "camera"), format="png", data=np.frombuffer(png.getvalue(), dtype=np.uint8))
        points = np.random.default_rng(i).random((5, 4), dtype=np.float32)
        field = types["sensor_msgs/msg/PointField"]
        yield "/points", "sensor_msgs/msg/PointCloud2", t, types["sensor_msgs/msg/PointCloud2"](
            header=header(i, "lidar"), height=1, width=5,
            fields=[field(name=n, offset=4 * k, datatype=7, count=1) for k, n in enumerate(("x", "y", "z", "intensity"))],
            is_bigendian=False, point_step=16, row_step=80, data=points.view(np.uint8).reshape(-1), is_dense=True)


@pytest.fixture(scope="module")
def twins(ros1_messages, tmp_path_factory):
    """The same recording as a ROS 1 .bag and as a ROS 2 MCAP."""
    from rosbags.rosbag1 import Writer as BagWriter

    r = ros1_messages
    folder = tmp_path_factory.mktemp("twins")
    bag, ros2 = folder / "run.bag", folder / "ros2.mcap"
    with BagWriter(bag) as w, open(ros2, "wb") as f:
        m2 = Writer(f)
        m2.start(profile="ros2", library="test")
        connections, channels = {}, {}
        for topic, type_name, t, message in _recording(r):
            if topic not in connections:
                connections[topic] = w.add_connection(topic, type_name, typestore=r.ROS1, latching=int(topic == "/info"))
                if topic not in ("/marker", "/info"):  # their ROS 2 types have other fields
                    name = r._RENAMED.get(type_name, type_name)
                    definition = r.ROS2.generate_msgdef(name, ros_version=2)[0]
                    channels[topic] = m2.register_channel(topic, "cdr", m2.register_schema(
                        name, "ros2msg", definition.encode()))
            w.write(connections[topic], t, bytes(r.ROS1.serialize_ros1(message, type_name)))
            if topic in channels:
                m2.add_message(channels[topic], log_time=t, data=r.cdr(message, type_name), publish_time=t)
        m2.finish()
    return bag, ros2


CONVERTERS = [
    "rosbags",
    pytest.param("mcap", marks=pytest.mark.skipif(shutil.which("mcap") is None, reason="the mcap CLI isn't installed")),
]


@pytest.fixture(params=CONVERTERS)
def converted(twins, request, tmp_path, monkeypatch):
    bag, ros2 = twins
    if request.param == "rosbags":
        monkeypatch.setattr(convert.shutil, "which", lambda name: None)
    shutil.copy2(bag, tmp_path / "run.bag")
    return BagFrame(tmp_path / "run.bag"), BagFrame(ros2)


def test_a_ros1_bag_gives_the_same_tables_as_its_ros2_twin(converted):
    ros1, ros2 = converted
    assert ros1.undecodable_topics() == []
    types = {t.name: (t.message_type, t.message_count) for t in ros1.topics}
    assert {t.name: (t.message_type, t.message_count) for t in ros2.topics}.items() <= types.items()
    for t in ros2.topics:
        a, b = ros1[t.name].to_polars(), ros2[t.name].to_polars()
        assert a.columns == b.columns, t.name
        assert a.equals(b, null_equal=True), t.name
    for topic in ("/camera", "/camera/compressed"):
        for (ta, a), (tb, b) in zip(ros1[topic].iter_images(), ros2[topic].iter_images(), strict=True):
            assert ta == tb and np.array_equal(a, b)
    topics = ["/imu", "/joints", "/scan"]
    assert ros1.sync(topics).equals(ros2.sync(topics), null_equal=True)
    # /marker and /info are only in the ROS 1 bag. The stamps are random, so
    # their messages match only if each one was read from the right bytes.
    ours, theirs = ros1.health_report(), ros2.health_report()

    def stamps(report):
        return {i.topic: i.message for i in report.issues
                if i.topic in theirs.topic_scores and "header.stamp" in i.message}
    assert {t: ours.topic_scores[t].score for t in theirs.topic_scores} == {
        t: h.score for t, h in theirs.topic_scores.items()}
    assert stamps(ours) == stamps(theirs) and "/imu" in stamps(ours)


def test_types_ros2_changed_still_decode(converted):
    ros1, _ = converted
    info = ros1["/info"].to_polars()
    assert {"k.0", "p.11", "distortion_model"} <= set(info.columns), info.columns
    markers = [m.data["marker"] for m in ros1["/marker"].iter_messages()]
    assert len(markers) == 10 and {"id", "type", "color"} <= set(markers[0])


def test_both_converters_write_the_same_file(twins, tmp_path, monkeypatch):
    """The [ros1] extra stands in for the mcap CLI, so its output has to match."""
    if shutil.which("mcap") is None:
        pytest.skip("the mcap CLI isn't installed")
    from mcap.reader import make_reader

    bag, _ = twins
    subprocess.run(["mcap", "convert", str(bag), str(tmp_path / "cli.mcap")], check=True, capture_output=True)
    monkeypatch.setattr(convert.shutil, "which", lambda name: None)
    convert.convert_to_mcap(bag, tmp_path / "ours.mcap")

    def content(path):
        with open(path, "rb") as f:
            return sorted(
                (c.topic, c.message_encoding, s.name, s.encoding, s.data.strip(), m.log_time, m.data,
                 c.metadata.get("latching"))
                for s, c, m in make_reader(f).iter_messages())
    assert content(tmp_path / "ours.mcap") == content(tmp_path / "cli.mcap")
