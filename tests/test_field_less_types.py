"""Message types without fields: std_msgs/Empty (a takeoff or e-stop topic)
and the like. The bytes are what ROS 2 Humble's Fast DDS writes for them."""

from __future__ import annotations

import logging

import pytest
from mcap.writer import Writer

from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import UndecodableTopicError
from resurrector.ingest import custom_decoders
from resurrector.ingest.ros1msg import to_ros2
from resurrector.ingest.ros2msg import CDRDecodeError, compile_decoder

T0 = 1_700_000_000_000_000_000
S = 10**9
EMPTY = bytes.fromhex("0001000000aa0000")  # rclpy.serialization.serialize_message(Empty())
FLOAT = bytes.fromhex("000100000000000000000440")  # Float64(data=2.5)

SEP = "\n" + "=" * 80 + "\n"
HOLDER = ("uint8 a\nNothing inner\nfloat64 b\nstd_msgs/Empty e\nuint16 c\nstd_msgs/Empty[] es\nNothing[2] two\n"
          "float32 d\nstring s\nConstants k\nint64 z\n"
          + SEP + "MSG: probe_msgs/Constants\n# only a comment\nuint8 KIND=3\n"
          + SEP + "MSG: probe_msgs/Nothing\n" + SEP + "MSG: std_msgs/Empty\n")
# Holder(a=7, b=1.5, c=513, d=2.25, s="hey", z=-9) with three and with no elements in es
HOLDER_3 = bytes.fromhex("000100000700000000000000000000000000f83f0000010203000000000000000000000000001040"
                         "040000006865790000000000f7ffffffffffffff")
HOLDER_0 = bytes.fromhex("000100000700000000000000000000000000f83f0000010200000000000000000000104004000000"
                         "686579000065790000000000f7ffffffffffffff")


def write(path, topics: dict, *, encoding="cdr", n=20):
    """``topics``: {name: (type, schema encoding, definition, payload)}, ``n`` messages each at 10 Hz."""
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        ids = {t: w.register_channel(t, encoding, w.register_schema(kind, enc, text))
               for t, (kind, enc, text, _) in topics.items()}
        for i in range(n):
            for t, (*_, payload) in topics.items():
                w.add_message(ids[t], T0 + i * S // 10, payload, T0 + i * S // 10)
        w.finish()
    return path


NUM = ("std_msgs/msg/Float64", "ros2msg", b"float64 data\n", FLOAT)


@pytest.fixture
def bag(tmp_path):
    return write(tmp_path / "e.mcap", {
        "/go": ("std_msgs/msg/Empty", "ros2msg", b"", EMPTY),             # as rosbag2 writes it
        "/old": ("std_msgs/msg/Empty", "", b"", EMPTY),                   # a .db3 converted without definitions
        "/mine": ("probe_msgs/msg/Constants", "ros2msg", b"# only a comment\nuint8 KIND=3\n", EMPTY),
        "/req": ("std_srvs/srv/Trigger_Request", "ros2msg", b"", EMPTY),
        "/num": NUM})


FIELD_LESS = ["/go", "/old", "/mine", "/req"]


class TestTheTopic:
    @pytest.mark.parametrize("topic", FIELD_LESS)
    def test_its_table_is_the_times(self, bag, topic, caplog):
        """Would catch: "the bag has no definition of it" for a type that needs none."""
        bf = BagFrame(bag)
        assert bf.undecodable_topics() == [] and bf[topic].undecodable_reason is None
        df = bf[topic].to_polars()
        assert df.columns == ["timestamp_ns"]
        assert df["timestamp_ns"].to_list() == [T0 + i * S // 10 for i in range(20)]
        assert [m.data for m in bf[topic].iter_messages()] == [{}] * 20
        assert bf[topic].left_out_fields() == {} and caplog.text == ""

    @pytest.mark.parametrize("fmt", ["parquet", "csv", "hdf5", "numpy"])
    def test_exports_with_the_rest_of_the_bag(self, bag, fmt, tmp_path):
        out = BagFrame(bag).export(format=fmt, output=str(tmp_path / "o"))
        assert len([p for p in out.iterdir() if p.stem in {"go", "old", "mine", "req", "num"}]) == 5

    @pytest.mark.parametrize("engine", ["eager", "streaming"])
    def test_sync_says_it_has_no_column_and_anchors_on_it(self, bag, engine, caplog):
        """Would catch: a synced table where nothing shows the topic was asked for."""
        bf = BagFrame(bag)
        df = bf.sync(["/num", "/go"], anchor="/num", engine=engine)
        assert df.columns == ["timestamp_ns", "num__data"] and df.height == 20
        assert "/go: the messages have no fields, only a time" in caplog.text
        caplog.clear()
        df = bf.sync(["/num", "/go"], anchor="/go", engine=engine)
        assert df["num__data"].to_list() == [2.5] * 20 and caplog.text == ""


class TestInsideAMessage:
    def test_takes_one_byte(self):
        """Would catch: every field after a nested Empty read one byte early."""
        decode = compile_decoder("probe_msgs/msg/Holder", HOLDER)
        want = {"a": 7, "inner": {}, "b": 1.5, "e": {}, "c": 513, "es": [{}] * 3, "two": [{}, {}],
                "d": 2.25, "s": "hey", "k": {}, "z": -9}
        assert decode(HOLDER_3) == want
        assert decode(HOLDER_0) == {**want, "es": []}

    def test_table_has_the_other_fields_and_leaves_nothing_out(self, tmp_path):
        path = write(tmp_path / "h.mcap", {"/h": ("probe_msgs/msg/Holder", "ros2msg", HOLDER.encode(), HOLDER_3)})
        view = BagFrame(path)["/h"]
        assert view.to_polars().row(0, named=True) == {
            "timestamp_ns": T0, "a": 7, "b": 1.5, "c": 513, "d": 2.25, "s": "hey", "z": -9}
        assert view.left_out_fields() == {}

    def test_a_count_past_the_message_is_an_error_not_a_long_loop(self):
        decode = compile_decoder("t/msg/T", "std_msgs/Empty[] es\n")
        assert decode(bytes.fromhex("00010000 02000000 0000")) == {"es": [{}, {}]}
        with pytest.raises(CDRDecodeError, match="runs past"):
            decode(bytes.fromhex("00010000 00ff0000 0000"))


class TestNoDefinitionIsStillSaid:
    """An empty definition whose messages do hold data is a missing one."""

    @pytest.mark.parametrize("text, reason", [
        (b"", "the bag has no definition of it"),
        (b"# later\n", "its definition can't be decoded (definition of std_msgs/msg/Float64 has no fields)"),
    ])
    def test_undecodable_until_loaded(self, tmp_path, monkeypatch, text, reason):
        path = write(tmp_path / "p.mcap", {"/p": ("std_msgs/msg/Float64", "ros2msg", text, FLOAT), "/q": (
            "probe_msgs/msg/Constants", "ros2msg", b"", EMPTY)})
        monkeypatch.setattr(custom_decoders, "_msg_files", {})
        bf = BagFrame(path)
        assert [(t.topic, t.reason) for t in bf.undecodable_topics()] == [("/p", reason)]
        with pytest.raises(UndecodableTopicError):
            bf["/p"].to_polars()
        assert next(bf["/p"].iter_messages()).data["_unparsed"]
        folder = tmp_path / "ws" / "std_msgs" / "msg"
        folder.mkdir(parents=True)
        (folder / "Float64.msg").write_text("float64 data\n")
        custom_decoders.load_decoders(folder.parent.parent)
        assert BagFrame(path)["/p"].to_polars()["data"].to_list() == [2.5] * 20


class TestRos1:
    """ROS 1 writes no byte at all for a message without fields."""

    def test_topic(self, tmp_path):
        path = write(tmp_path / "r1.mcap", {"/go": ("std_msgs/Empty", "ros1msg", b"", b"")}, encoding="ros1")
        bf = BagFrame(path)
        assert bf.undecodable_topics() == [] and bf["/go"].message_type == "std_msgs/msg/Empty"
        assert bf["/go"].to_polars().shape == (20, 1)

    def test_nested(self):
        text = "uint8 a\nstd_msgs/Empty e\nfloat64 b\nstd_msgs/Empty[] es\nuint16 c" + SEP + "MSG: std_msgs/Empty\n"
        name, definition, to_cdr = to_ros2("t/T", text.encode())
        raw = b"\x07" + bytes.fromhex("000000000000f83f") + b"\x03\0\0\0" + b"\x01\x02"
        assert compile_decoder(name, definition)(to_cdr(raw)) == {
            "a": 7, "e": {}, "b": 1.5, "es": [{}] * 3, "c": 513}


def test_recording_a_playback_keeps_the_topic(tmp_path, caplog):
    """Would catch: the bridge's recorder dropping an Empty topic for want of a definition."""
    from resurrector.bridge.recorder import BridgeRecorder

    source = BagFrame(write(tmp_path / "s.mcap", {"/go": ("std_msgs/msg/Empty", "ros2msg", b"", EMPTY)}))
    with caplog.at_level(logging.WARNING), BridgeRecorder(tmp_path / "out.mcap", source.topics) as rec:
        rec.record("/go", T0, EMPTY)
    assert BagFrame(tmp_path / "out.mcap")["/go"].message_count == 1 and caplog.text == ""
