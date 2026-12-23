"""What a topic's table holds, what it leaves out (and says so), and how
counts and rates are worked out from a file's index."""

from __future__ import annotations

import io
import logging

import numpy as np
import pytest
from mcap.writer import CompressionType, Writer
from mcap_ros2.writer import Writer as Ros2Writer

from resurrector.core import bag_frame
from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import ResurrectorError, UnreadableBagError
from resurrector.ingest.parser import flatten_into, parse_bag
from tests.fixtures.ros2_definitions import DEFINITIONS

T0 = 1_700_000_000_000_000_000
S = 10**9
F64 = "float64 data\n"


@pytest.fixture(autouse=True)
def _warn_again(monkeypatch):
    monkeypatch.setattr(bag_frame, "_WARNED_LEFT_OUT", set())


def write(path, topics: dict, **kw):
    """``topics``: {name: (type, definition, [(seconds, message dict), ...])}, written in time order."""
    with open(path, "wb") as f:
        w = Ros2Writer(f, **kw)
        rows = []
        for name, (kind, definition, msgs) in topics.items():
            schema = w.register_msgdef(kind, definition)
            rows += [(T0 + round(t * S), name, schema, m) for t, m in msgs]
        for t, name, schema, m in sorted(rows, key=lambda r: r[0]):
            w.write_message(topic=name, schema=schema, message=m, log_time=t, publish_time=t)
        w.finish()
    return path


def scalars(times, values=None):
    return ("t/msg/F", F64, [(t, {"data": float(v)}) for t, v in zip(times, values or times)])


class TestLists:
    def test_a_29_joint_robot_gets_every_joint(self, tmp_path, caplog):
        """Would catch: more than 20 joints giving a table with only the
        header, a parquet file without data and a sync that "matches"."""
        names = [f"joint_{i}" for i in range(29)]
        msg = {"header": {"stamp": {"sec": 1, "nanosec": 2}, "frame_id": "b"}, "name": names,
               "position": [i / 10 for i in range(29)], "velocity": [0.5] * 29, "effort": []}
        bag = write(tmp_path / "j.mcap", {
            "/joint_states": ("sensor_msgs/msg/JointState", DEFINITIONS["sensor_msgs/msg/JointState"],
                              [(i / 10, msg) for i in range(5)])})
        view = BagFrame(bag)["/joint_states"]
        df = view.to_polars()
        assert [df[f"position.{i}"][0] for i in range(29)] == msg["position"]
        assert "velocity.28" in df.columns and "effort.0" not in df.columns
        assert view.left_out_fields() == {"name": "29 strings: " + ", ".join(names)}
        assert "/joint_states: 1 field is not in the table: name (29 strings: joint_0, joint_1" in caplog.text

    @pytest.mark.parametrize("n, columns", [(20, 20), (21, 21), (128, 128), (129, 0)])
    def test_embedded_definition_and_dict_agree_on_the_limit(self, tmp_path, n, columns):
        bag = write(tmp_path / "l.mcap", {"/v": ("t/msg/V", f"float32[] seq\nint32[{n}] fixed\n",
                                                 [(0, {"seq": [1.5] * n, "fixed": list(range(n))})])})
        view = BagFrame(bag)["/v"]
        df = view.to_polars()
        for field in ("seq", "fixed"):
            assert sum(c.startswith(field + ".") for c in df.columns) == columns
        row = {"timestamp_ns": T0}
        flatten_into(next(view.iter_messages()).data, row)
        assert row == df.row(0, named=True)
        assert view.left_out_fields() == ({} if columns else {"seq": "129 numbers", "fixed": "129 numbers"})

    def test_laser_ranges_and_message_lists_are_named(self, tmp_path, caplog):
        item = "=" * 80 + "\nMSG: t/Item\nfloat64 q\nstring label\n"
        bag = write(tmp_path / "m.mcap", {
            "/low": ("t/msg/Low", "t/Item[] motors\nuint8[] raw\nfloat64[36] pose_covariance\n" + item,
                     [(0, {"motors": [], "raw": b"", "pose_covariance": [0.0] * 36}),
                      (1, {"motors": [{"q": 1.0, "label": "a"}] * 3, "raw": b"abc", "pose_covariance": [0.0] * 36})])})
        view = BagFrame(bag)["/low"]
        view.to_polars(), BagFrame(bag)["/low"].to_polars()
        assert view.left_out_fields() == {
            "pose_covariance": "36 numbers", "motors": "3 items with q, label", "raw": "3 bytes"}
        lines = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert lines == ["/low: 1 field is not in the table: motors (3 items with q, label). "
                         "Read it with iter_messages()."]  # once per topic; blobs and covariances aren't news

    def test_exports_and_sync_warn_too(self, tmp_path, caplog):
        v = ("t/msg/V", "float32[] ranges\nfloat64 x\n", [(i / 10, {"ranges": [1.0] * 300, "x": 1.0}) for i in range(9)])
        bf = BagFrame(write(tmp_path / "s.mcap", {"/scan": v, "/f": scalars([i / 10 for i in range(9)])}))
        bf.export(topics=["/scan"], output=str(tmp_path / "o"))
        assert "ranges (300 numbers)" in caplog.text
        caplog.clear(), bag_frame._WARNED_LEFT_OUT.clear()
        bf.sync(["/scan", "/f"], engine="streaming")
        assert "ranges (300 numbers)" in caplog.text


def test_a_field_named_timestamp_ns_does_not_replace_the_bag_time(tmp_path):
    """Would catch: sync matching nothing because a message has its own ``timestamp_ns``."""
    times = [i / 10 for i in range(10)]
    bf = BagFrame(write(tmp_path / "t.mcap", {
        "/cam": ("t/msg/C", "int64 timestamp_ns\nfloat64 v\n", [(t, {"timestamp_ns": 7, "v": t}) for t in times]),
        "/ref": scalars(times)}))
    df = bf["/cam"].to_polars()
    assert df["timestamp_ns"].to_list() == [T0 + round(t * S) for t in times]
    assert df["msg.timestamp_ns"].to_list() == [7] * 10
    synced = bf.sync(["/ref", "/cam"], anchor="/ref")
    assert synced["cam__v"].to_list() == pytest.approx(times)


def test_a_registered_decoder_can_return_timestamp_ns(tmp_path):
    from resurrector.ingest.parser import register_decoder, unregister_decoder

    bag = write(tmp_path / "r.mcap", {"/f": scalars([0, 1])})
    register_decoder("t/msg/F", lambda raw: {"timestamp_ns": 5, "data": 1.0})
    try:
        df = BagFrame(bag)["/f"].to_polars()
    finally:
        unregister_decoder("t/msg/F")
    assert df["timestamp_ns"].to_list() == [T0, T0 + S] and df["msg.timestamp_ns"].to_list() == [5, 5]


def test_imu_covariances_are_in_the_message_not_the_table(tmp_path):
    imu = {"header": {"stamp": {"sec": 1, "nanosec": 2}, "frame_id": "abc"},
           "orientation": {"x": 0.0, "y": 0.0, "z": 0.0, "w": 1.0}, "orientation_covariance": [-1.0] + [0.0] * 8,
           "angular_velocity": {"x": 1.0, "y": 2.0, "z": 3.0}, "angular_velocity_covariance": [float(i) for i in range(9)],
           "linear_acceleration": {"x": 4.0, "y": 5.0, "z": 6.0}, "linear_acceleration_covariance": [0.25] * 9}
    bag = write(tmp_path / "i.mcap", {"/imu": ("sensor_msgs/msg/Imu", DEFINITIONS["sensor_msgs/msg/Imu"], [(0, imu)])})
    view = BagFrame(bag)["/imu"]
    data = next(view.iter_messages()).data
    for key in ("orientation_covariance", "angular_velocity_covariance", "linear_acceleration_covariance"):
        assert data[key].tolist() == imu[key]
        assert key in view.left_out_fields() and not any(key in c for c in view.to_polars().columns)


class TestCountsAndRates:
    @pytest.mark.parametrize("kw", [{}, {"chunk_size": 400}, {"chunk_size": 400, "compression": CompressionType.NONE}])
    def test_each_topic_is_rated_over_its_own_span(self, tmp_path, kw):
        """Would catch: a 10 Hz topic in a short bag shown as 10.5 Hz, and one
        that starts late as 3.3 Hz (which hid its gaps from the health check)."""
        bag = write(tmp_path / "r.mcap", {
            "/whole": scalars([i / 100 for i in range(3001)]),
            "/late": scalars([20 + i / 10 for i in range(101)]),
            "/early": scalars([i / 50 for i in range(151)]),
            "/slow": scalars([0, 15, 30]),
            "/latched": scalars([0, 0, 0]),
            "/once": scalars([3]),
        }, **kw)
        info = {t.name: t for t in BagFrame(bag).topics}
        assert {n: t.frequency_hz for n, t in info.items()} == {
            "/whole": 100.0, "/late": 10.0, "/early": 50.0, "/slow": 0.0667, "/latched": None, "/once": None}
        assert (info["/late"].first_time_ns, info["/late"].last_time_ns) == (T0 + 20 * S, T0 + 30 * S)

    def test_chunks_that_overlap_in_time(self, tmp_path):
        """Would catch: taking a topic's first message from the first chunk
        that has it, when a later chunk holds an earlier one."""
        buf = io.BytesIO()
        w = Writer(buf, chunk_size=60)  # a chunk is written once it holds two messages
        w.start()
        sid = w.register_schema("t/msg/F", "ros2msg", F64.encode())
        a, b = (w.register_channel(topic, "cdr", sid) for topic in ("/a", "/b"))
        for cid, sec in [(b, 0), (a, 5), (b, 1), (a, 2), (a, 9), (b, 3), (a, 6), (b, 10)]:
            w.add_message(cid, T0 + sec * S, b"\0\1\0\0" + bytes(8), T0 + sec * S)
        w.finish()
        (tmp_path / "o.mcap").write_bytes(buf.getvalue())
        info = {t.name: t for t in BagFrame(tmp_path / "o.mcap").topics}
        assert [(t.first_time_ns - T0) // S for t in info.values()] == [2, 0]
        assert [(t.last_time_ns - T0) // S for t in info.values()] == [9, 10]

    def raw(self, path, channels, per_channel, **kw):
        buf = io.BytesIO()
        w = Writer(buf, **kw)
        w.start()
        sid = w.register_schema("t/msg/F", "ros2msg", F64.encode())
        cids = [w.register_channel(topic, "cdr", sid) for topic in channels]
        for i in range(per_channel):
            for k, cid in enumerate(cids):
                t = T0 + i * S // 10 + k * S // 20
                w.add_message(cid, t, b"\0\1\0\0" + np.float64(i).tobytes(), t)
        w.finish()
        path.write_bytes(buf.getvalue())
        return path

    @pytest.mark.parametrize("kw", [{}, {"use_chunking": False}])
    def test_file_without_statistics(self, tmp_path, kw):
        """Would catch: 0 messages per topic and a health score of 100 for a
        file whose writer skipped the optional statistics."""
        bf = BagFrame(self.raw(tmp_path / "n.mcap", ["/a", "/b"], 50, use_statistics=False, **kw))
        assert [(t.name, t.message_count, t.frequency_hz) for t in bf.topics] == [("/a", 50, 10.0), ("/b", 50, 10.0)]
        assert bf.message_count == 100 and bf.metadata.start_time_ns == T0
        assert bf.metadata.duration_sec == pytest.approx(4.95)

    def test_topic_on_two_channels_is_one_topic(self, tmp_path):
        """Would catch: a merged bag listing /a twice, each with half its messages."""
        bf = BagFrame(self.raw(tmp_path / "c.mcap", ["/a", "/a"], 100))
        [topic] = bf.topics
        assert topic.message_count == 200 == len(bf["/a"].to_polars()) and topic.frequency_hz == 20.0


class TestUnreadable:
    @pytest.mark.parametrize("make, why", [
        (lambda b: b"", "the file is empty (0 bytes)"),
        (lambda b: b"#!/bin/sh\necho hi\n", "it isn't an MCAP file"),
        (lambda b: b[:8], "it was cut off or damaged"),
        (lambda b: b[:len(b) // 2], "it was cut off or damaged"),
    ], ids=["empty", "text", "magic-only", "half"])
    def test_one_error_that_says_what_is_wrong(self, tmp_path, make, why):
        good = write(tmp_path / "g.mcap", {"/a": scalars([i / 10 for i in range(500)])}).read_bytes()
        bad = tmp_path / "bad.mcap"
        bad.write_bytes(make(good))
        for use in (lambda: BagFrame(bad).topics, lambda: parse_bag(bad).undecodable_topics()):
            with pytest.raises(UnreadableBagError) as e:
                use()
            assert str(e.value).startswith(f"Can't read {bad}: {why}")
            assert isinstance(e.value, ResurrectorError) and isinstance(e.value, ValueError)
