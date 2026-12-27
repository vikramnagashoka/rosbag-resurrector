"""Tests for the 3D scene primitives in resurrector/core/scene.py.

Covers:
- TFTree insert / lookup / chain math (identity, parent-of, sibling, broken)
- Static-vs-dynamic transform precedence
- TF history bound enforcement
- TFMessage CDR parser round-trip
- PointCloud2 CDR parser round-trip + xyz decode + decimation + NaN filtering
"""

from __future__ import annotations

import math
import random
import struct
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import numpy as np
import pytest

from resurrector.core.scene import (
    PointCloud2Meta,
    TFTree,
    Transform,
    TransformLog,
    decode_pointcloud2_xyz,
    parse_pointcloud2_meta,
    parse_tf_message,
)
from resurrector.ingest.parser import MCAPParser


# ---------------------------------------------------------------------------
# CDR builders (synthetic test fixtures)
# ---------------------------------------------------------------------------


def _build_string(s: str) -> bytes:
    raw = s.encode("utf-8") + b"\x00"
    return struct.pack("<I", len(raw)) + raw


def _align(buf: bytes, alignment: int) -> bytes:
    pad = (-len(buf)) % alignment
    return buf + b"\x00" * pad


def _build_tf_message(transforms: list[tuple[str, str, int, tuple, tuple]]) -> bytes:
    """Build a synthetic tf2_msgs/TFMessage CDR payload.

    Each input tuple is (parent, child, timestamp_ns, translation, quat).
    """
    cdr = b"\x00\x01\x00\x00"
    body = struct.pack("<I", len(transforms))
    for parent, child, ts_ns, trans, quat in transforms:
        sec = ts_ns // 1_000_000_000
        nsec = ts_ns % 1_000_000_000
        body += struct.pack("<iI", sec, nsec)
        body += _build_string(parent)
        body = _align(body, 4)  # the child string's length is a uint32
        body += _build_string(child)
        body = _align(body, 8)
        body += struct.pack("<3d", *trans)
        body += struct.pack("<4d", *quat)
    return cdr + body


def _build_pointcloud2(
    points: np.ndarray, frame_id: str = "lidar_link",
) -> bytes:
    """Build a PointCloud2 CDR payload from an Nx3 float32 array."""
    n = points.shape[0]
    cdr = b"\x00\x01\x00\x00"
    body = struct.pack("<iI", 0, 0)  # header sec, nsec
    body += _build_string(frame_id)
    body = _align(body, 4)
    body += struct.pack("<II", 1, n)  # height=1, width=n
    body += struct.pack("<I", 3)  # 3 fields
    for name, off in (("x", 0), ("y", 4), ("z", 8)):
        body += _build_string(name)
        body = _align(body, 4)
        body += struct.pack("<I", off)
        body += struct.pack("<B", 7)  # FLOAT32
        body += b"\x00\x00\x00"
        body += struct.pack("<I", 1)  # count
    body += struct.pack("<B", 0)  # is_bigendian
    body = _align(body, 4)
    body += struct.pack("<II", 12, 12 * n)  # point_step, row_step
    body += struct.pack("<I", points.nbytes)
    body += points.astype(np.float32).tobytes()
    body += struct.pack("<B", 1)  # is_dense
    return cdr + body


# ---------------------------------------------------------------------------
# TFTree
# ---------------------------------------------------------------------------


class TestTFTreeBasics:
    def test_empty_tree(self):
        tree = TFTree()
        assert tree.frames() == set()
        assert tree.root_frames() == []
        assert tree.lookup_at("anything", 0) is None
        assert tree.chain("a", "b", 0) is None

    def test_add_static_transform(self):
        tree = TFTree()
        tf = Transform("world", "base", 0, (1.0, 0, 0), (0, 0, 0, 1), is_static=True)
        tree.add(tf)
        assert "world" in tree.frames()
        assert "base" in tree.frames()
        # Lookup at any time returns the static
        assert tree.lookup_at("base", 0) == tf
        assert tree.lookup_at("base", 999_999_999_999) == tf

    def test_add_dynamic_transform(self):
        tree = TFTree()
        tf1 = Transform("world", "base", 1000, (1.0, 0, 0), (0, 0, 0, 1))
        tf2 = Transform("world", "base", 2000, (2.0, 0, 0), (0, 0, 0, 1))
        tree.add(tf1)
        tree.add(tf2)
        assert tree.lookup_at("base", 1000).translation == (1.0, 0, 0)
        assert tree.lookup_at("base", 2000).translation == (2.0, 0, 0)
        # Nearest-time
        assert tree.lookup_at("base", 1100).translation == (1.0, 0, 0)
        assert tree.lookup_at("base", 1900).translation == (2.0, 0, 0)
        # Outside range — returns boundary
        assert tree.lookup_at("base", 0).translation == (1.0, 0, 0)
        assert tree.lookup_at("base", 9999).translation == (2.0, 0, 0)

    def test_static_overrides_dynamic_lookup(self):
        """If both static and dynamic exist for a child, static wins (matches tf2 behavior)."""
        tree = TFTree()
        tree.add(Transform("world", "base", 0, (10, 0, 0), (0, 0, 0, 1)))
        tree.add(Transform("world", "base", 0, (1, 0, 0), (0, 0, 0, 1), is_static=True))
        assert tree.lookup_at("base", 999).translation == (1, 0, 0)

    def test_root_frames(self):
        tree = TFTree()
        tree.add(Transform("world", "base", 0, (0, 0, 0), (0, 0, 0, 1), is_static=True))
        tree.add(Transform("base", "imu", 0, (0, 0, 0), (0, 0, 0, 1), is_static=True))
        tree.add(Transform("base", "lidar", 0, (0, 0, 0), (0, 0, 0, 1), is_static=True))
        assert tree.root_frames() == ["world"]

    def test_history_eviction(self):
        tree = TFTree(max_history=5)
        for i in range(10):
            tree.add(Transform("a", "b", i * 1000, (float(i), 0, 0), (0, 0, 0, 1)))
        # Only the last 5 should remain
        # Earliest reachable now is i=5 (translation x=5.0)
        assert tree.lookup_at("b", 0).translation == (5.0, 0, 0)
        assert tree.lookup_at("b", 9000).translation == (9.0, 0, 0)

    @pytest.mark.parametrize("static", [False, True])
    @pytest.mark.parametrize("field, n", [("translation", 3), ("rotation", 4)])
    @pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
    def test_no_number_leaves_the_one_before(self, static, field, n, bad):
        good = Transform("map", "odom", 10, (1.0, 2.0, 3.0), (0.0, 0.0, 0.0, 1.0), static)
        for i in range(n):
            tree = TFTree()
            numbers = list(getattr(good, field))
            numbers[i] = bad
            tree.add(good)
            tree.add(replace(good, timestamp_ns=20, **{field: tuple(numbers)}))
            assert tree.lookup_at("odom", 20) == good
            assert tree.ignored == {"odom": 1}

    def test_out_of_order_insert_keeps_sorted(self):
        tree = TFTree()
        tree.add(Transform("a", "b", 3000, (3.0, 0, 0), (0, 0, 0, 1)))
        tree.add(Transform("a", "b", 1000, (1.0, 0, 0), (0, 0, 0, 1)))
        tree.add(Transform("a", "b", 2000, (2.0, 0, 0), (0, 0, 0, 1)))
        assert tree.lookup_at("b", 1500).translation == (1.0, 0, 0)
        assert tree.lookup_at("b", 2500).translation == (2.0, 0, 0)


class TestTransformLog:
    """Its answers are those of a pass from the start, at any time and in any order."""

    def test_static_recalibration_is_not_retroactive(self, tmp_path):
        """A late first calibration places early clouds. Later updates only move later clouds."""
        from mcap.writer import Writer

        path = tmp_path / "static.mcap"
        with path.open("wb") as f:
            w = Writer(f)
            w.start(profile="ros2")
            ch = w.register_channel("/tf_static", "cdr", w.register_schema("tf2_msgs/msg/TFMessage", "ros2msg", b""))
            for t, x in [(1, 1.0), (2, math.nan), (3, 5.0)]:
                raw = _build_tf_message([("base", "lidar", 0, (x, 0, 0), (0, 0, 0, 1))])
                w.add_message(ch, t, raw, t)
            w.finish()
        log = TransformLog(MCAPParser(path))
        for t, x in [(3, 5), (0, 1), (2, 1), (1, 1), (4, 5)]:
            tree = log.at(t)
            assert tree.lookup_at("lidar", t).translation[0] == x
            assert tree.ignored == ({"lidar": 1} if t >= 2 else {})

    @pytest.fixture(scope="class")
    def bag(self, tmp_path_factory):
        from mcap.writer import Writer
        from resurrector.demo.scene_bag import encode_tf_message

        rng, start = random.Random(4), 1_780_000_000_123_456_890
        path, sent, t = tmp_path_factory.mktemp("tf") / "tf.mcap", [], start
        with open(path, "wb") as f:
            w = Writer(f, chunk_size=20_000)
            w.start(profile="ros2", library="t")
            schema = w.register_schema("tf2_msgs/msg/TFMessage", "ros2msg", b"")
            channel = w.register_channel("/tf", "cdr", schema)
            for i in range(6000):
                t += rng.choice([0, 0, 1000, 10**6])  # some at the same time
                parent, x = "map" if i < 3000 else "odom", math.nan if rng.random() < 0.05 else float(i)
                sent.append((t, parent, f"f{rng.randrange(12)}", x))
                w.add_message(channel, t, encode_tf_message([{
                    "parent": parent, "child": sent[-1][2], "ts_sec": 0, "ts_nsec": 0,
                    "translation": (x, 0.0, 0.0), "rotation": (0.0, 0.0, 0.0, 1.0)}]), t)
            w.finish()
        return path, sent

    def test_at_any_time(self, bag, monkeypatch):
        """Would catch: a frame where it was at a mark, or one that a mark lost."""
        path, sent = bag
        first, last = sent[0][0], sent[-1][0]
        log = TransformLog(MCAPParser(path))
        read, messages = MCAPParser.read_messages, []

        def counted(self, *args):
            for message in read(self, *args):
                messages.append(message.timestamp_ns)
                yield message
        monkeypatch.setattr(MCAPParser, "read_messages", counted)
        times = [last, first - 5, first, last + 10**9, *(t for t, *_ in random.Random(1).sample(sent, 60))]
        for time_ns in times:
            messages.clear()
            tree = log.at(time_ns)
            by_then = [s for s in sent if s[0] <= time_ns]
            good = {child: (parent, x) for _, parent, child, x in by_then if not math.isnan(x)}
            assert {e["child_frame"]: (e["parent_frame"], e["translation"][0]) for e in tree.to_dict(time_ns)["edges"]} == good
            assert tree.ignored == Counter(child for _, _, child, x in by_then if math.isnan(x))
            assert time_ns is times[0] or len(messages) <= 510  # not all 6000 again
        assert len(log._marks) == 12

    def test_at_most_so_many_marks(self, bag, monkeypatch):
        """Would catch: memory that grows with the recording's length."""
        monkeypatch.setattr(TransformLog, "MARKS", 4)
        log = TransformLog(MCAPParser(bag[0]))
        log.at(bag[1][-1][0])
        assert len(log._marks) <= 4 and all(len(h) == 1 for _, tree in log._marks for h in tree._dynamic.values())

    def test_asked_for_several_times_at_once(self, bag):
        """Would catch: a page that asks for its cloud, markers and frames together and gets a half-read tree."""
        path, sent = bag
        times = [t for t, *_ in random.Random(2).sample(sent, 40)]
        one_by_one = TransformLog(MCAPParser(path))
        log = TransformLog(MCAPParser(path))
        with ThreadPoolExecutor(8) as pool:
            assert list(pool.map(lambda t: log.at(t).to_dict(t), times)) == [one_by_one.at(t).to_dict(t) for t in times]


class TestTFTreeChain:
    def setup_method(self):
        self.tree = TFTree()
        # world ─┬─ base ──┬── imu
        #        │         └── camera
        self.tree.add(Transform("world", "base", 0, (1.0, 0, 0), (0, 0, 0, 1), is_static=True))
        self.tree.add(Transform("base", "imu", 0, (0, 0.5, 0.1), (0, 0, 0, 1), is_static=True))
        self.tree.add(Transform("base", "camera", 0, (0.2, 0, 0.3), (0, 0, 0, 1), is_static=True))

    def test_identity_chain(self):
        m = self.tree.chain("imu", "imu", 0)
        np.testing.assert_array_equal(m, np.eye(4))

    def test_parent_chain(self):
        # world ← imu → translation = (1.0, 0.5, 0.1)
        m = self.tree.chain("world", "imu", 0)
        np.testing.assert_allclose(m[0:3, 3], (1.0, 0.5, 0.1), atol=1e-9)

    def test_inverse_chain(self):
        # imu ← world → translation = (-1.0, -0.5, -0.1)
        m = self.tree.chain("imu", "world", 0)
        np.testing.assert_allclose(m[0:3, 3], (-1.0, -0.5, -0.1), atol=1e-9)

    def test_sibling_chain(self):
        # camera ← imu = (camera ← base) @ (base ← imu)
        # = inv(0.2, 0, 0.3) @ (0, 0.5, 0.1) = (-0.2, 0.5, -0.2)
        m = self.tree.chain("camera", "imu", 0)
        np.testing.assert_allclose(m[0:3, 3], (-0.2, 0.5, -0.2), atol=1e-9)

    def test_unknown_frame_returns_none(self):
        assert self.tree.chain("world", "ghost", 0) is None
        assert self.tree.chain("ghost", "world", 0) is None

    def test_disconnected_frames_returns_none(self):
        tree = TFTree()
        tree.add(Transform("a", "b", 0, (0, 0, 0), (0, 0, 0, 1), is_static=True))
        tree.add(Transform("c", "d", 0, (0, 0, 0), (0, 0, 0, 1), is_static=True))
        assert tree.chain("b", "d", 0) is None


class TestTFTreeRotation:
    def test_90_deg_rotation(self):
        # base → child rotated +90° about z (q = (0, 0, sin(45°), cos(45°)))
        s = np.sin(np.pi / 4)
        c = np.cos(np.pi / 4)
        tree = TFTree()
        tree.add(Transform("base", "child", 0, (0, 0, 0), (0, 0, s, c), is_static=True))
        m = tree.chain("base", "child", 0)
        # Point (1, 0, 0) in child should map to (0, 1, 0) in base
        p_child = np.array([1.0, 0, 0, 1.0])
        p_base = m @ p_child
        np.testing.assert_allclose(p_base[:3], (0, 1, 0), atol=1e-9)

    def test_quaternion_normalization_robust_to_drift(self):
        tree = TFTree()
        # Slightly de-normalized quaternion (norm ≈ 1.001)
        tree.add(Transform("a", "b", 0, (0, 0, 0), (0.001, 0, 0, 1.0), is_static=True))
        m = tree.chain("a", "b", 0)
        # Should still be ~identity rotation, no NaN
        assert m is not None
        assert np.isfinite(m).all()


class TestTFTreeSerialization:
    def test_to_dict_returns_resolved_edges(self):
        tree = TFTree()
        tree.add(Transform("world", "base", 1000, (1.0, 0, 0), (0, 0, 0, 1)))
        tree.add(Transform("base", "imu", 0, (0, 0.5, 0), (0, 0, 0, 1), is_static=True))
        out = tree.to_dict(1000)
        assert out["time_ns"] == 1000
        assert sorted(out["frames"]) == ["base", "imu", "world"]
        assert "world" in out["roots"]
        assert out["static_count"] == 1
        assert out["dynamic_count"] == 1
        assert len(out["edges"]) == 2
        # Each edge has the standard shape
        for edge in out["edges"]:
            assert "parent_frame" in edge
            assert "child_frame" in edge
            assert "translation" in edge
            assert "rotation" in edge


# ---------------------------------------------------------------------------
# parse_tf_message — CDR round-trip
# ---------------------------------------------------------------------------


class TestParseTFMessage:
    def test_single_transform(self):
        raw = _build_tf_message([
            ("world", "base", 100_500_000_000, (1.0, 2.0, 3.0), (0, 0, 0, 1)),
        ])
        out = parse_tf_message(raw, is_static=False)
        assert len(out) == 1
        t = out[0]
        assert t.parent_frame == "world"
        assert t.child_frame == "base"
        assert t.timestamp_ns == 100_500_000_000
        assert t.translation == (1.0, 2.0, 3.0)
        assert t.rotation == (0, 0, 0, 1)
        assert t.is_static is False

    def test_static_flag_propagates(self):
        raw = _build_tf_message([("a", "b", 0, (0, 0, 0), (0, 0, 0, 1))])
        out = parse_tf_message(raw, is_static=True)
        assert out[0].is_static is True

    def test_multiple_transforms(self):
        raw = _build_tf_message([
            ("world", "base", 0, (1, 0, 0), (0, 0, 0, 1)),
            ("base", "imu", 0, (0, 1, 0), (0, 0, 0, 1)),
            ("base", "lidar", 0, (0, 0, 1), (0, 0, 0, 1)),
        ])
        out = parse_tf_message(raw, is_static=False)
        assert len(out) == 3
        assert {t.child_frame for t in out} == {"base", "imu", "lidar"}

    def test_empty_payload_returns_empty(self):
        assert parse_tf_message(b"", is_static=False) == []
        assert parse_tf_message(b"\x00\x01\x00\x00", is_static=False) == []

    def test_malformed_payload_returns_empty(self):
        # Truncated body
        assert parse_tf_message(b"\x00\x01\x00\x00\x05\x00\x00\x00", is_static=False) == []


# ---------------------------------------------------------------------------
# PointCloud2 — parse meta + decode xyz
# ---------------------------------------------------------------------------


class TestPointCloud2:
    def test_parse_meta_basic(self):
        pts = np.array([[1, 2, 3], [4, 5, 6]], dtype=np.float32)
        raw = _build_pointcloud2(pts, frame_id="lidar")
        meta = parse_pointcloud2_meta(raw)
        assert meta is not None
        assert meta.frame_id == "lidar"
        assert meta.height == 1
        assert meta.width == 2
        assert meta.point_step == 12
        assert len(meta.fields) == 3
        assert {f["name"] for f in meta.fields} == {"x", "y", "z"}

    def test_decode_xyz_round_trip(self):
        pts = np.array([
            [1.0, 2.0, 3.0],
            [-4.0, 5.5, 0.0],
            [10.0, -10.0, 100.0],
        ], dtype=np.float32)
        raw = _build_pointcloud2(pts)
        meta = parse_pointcloud2_meta(raw)
        out = decode_pointcloud2_xyz(raw, meta)
        np.testing.assert_array_equal(out, pts)

    def test_decode_decimation(self):
        pts = np.arange(300, dtype=np.float32).reshape(100, 3)
        raw = _build_pointcloud2(pts)
        meta = parse_pointcloud2_meta(raw)
        out = decode_pointcloud2_xyz(raw, meta, max_points=10)
        assert out.tolist() == pts[::10].tolist()

    @pytest.mark.parametrize("n, most", [(199, 100), (101, 100), (100, 100), (99, 100), (1000, 999), (7, 3)])
    def test_max_points_is_the_most_returned(self, n, most):
        """Would catch: up to twice as many (199 points for 100)."""
        raw = _build_pointcloud2(np.ones((n, 3), np.float32))
        got = len(decode_pointcloud2_xyz(raw, parse_pointcloud2_meta(raw), max_points=most))
        assert got == n if n <= most else most / 2 <= got <= most

    def test_max_points_counts_the_points_that_are_there(self):
        """Would catch: a depth camera's cloud, mostly NaN, thinned to a few points."""
        pts = np.full((1000, 3), np.nan, np.float32)
        pts[::10] = 1.0
        raw = _build_pointcloud2(pts)
        assert len(decode_pointcloud2_xyz(raw, parse_pointcloud2_meta(raw), max_points=100)) == 100

    @pytest.mark.parametrize("most", [None, 5])
    @pytest.mark.parametrize("big", [False, True])
    @pytest.mark.parametrize("pad", [0, 4, 6])
    def test_padded_rows_and_big_endian(self, pad, big, most):
        """Would catch: points read from the padding, or with their bytes the wrong way round."""
        points = np.arange(1, 25).reshape(2, 4, 3)
        wire = np.concatenate([points, 99 * np.ones((2, 4, 1))], axis=2).astype(">f4" if big else "<f4")  # and an intensity
        meta = PointCloud2Meta(
            frame_id="lidar", height=2, width=4, point_step=16, row_step=64 + pad, is_bigendian=big, is_dense=True,
            fields=[{"name": n, "offset": 4 * i, "datatype": 7, "count": 1} for i, n in enumerate("xyz")],
            data_offset=8, data_length=2 * (64 + pad))
        raw = bytes(8) + b"".join(row.tobytes() + bytes(pad) for row in wire)
        assert decode_pointcloud2_xyz(raw, meta, max_points=most).tolist() == points.reshape(-1, 3)[::2 if most else 1].tolist()
        # Cut short: keep complete points even in a partial row.
        cut = decode_pointcloud2_xyz(raw[:-pad - 1], meta)
        assert cut.tolist() == points.reshape(-1, 3)[:-1].tolist()
        assert decode_pointcloud2_xyz(raw[:8 + 31], meta).tolist() == points[0, :1].tolist()

    def test_one_row_that_was_cut_short(self):
        """Its whole points, whatever ``row_step`` says: drivers leave it at 0."""
        pts = np.arange(30, dtype=np.float32).reshape(10, 3)
        raw = _build_pointcloud2(pts)
        meta = parse_pointcloud2_meta(raw)
        meta.row_step = 0
        assert decode_pointcloud2_xyz(raw, meta).tolist() == pts.tolist()
        end = meta.data_offset + 5 * 12 + 7
        assert decode_pointcloud2_xyz(raw[:end], meta).tolist() == pts[:5].tolist()
        assert decode_pointcloud2_xyz(raw[:meta.data_offset + 11], meta) is None

    @pytest.mark.parametrize("step", [0, 8])
    def test_a_point_too_short_for_its_fields(self, step):
        raw = _build_pointcloud2(np.ones((4, 3), np.float32))
        meta = parse_pointcloud2_meta(raw)
        meta.point_step = step
        assert decode_pointcloud2_xyz(raw, meta) is None

    def test_decode_filters_nan(self):
        pts = np.array([
            [1.0, 2.0, 3.0],
            [float("nan"), 5.0, 6.0],
            [7.0, 8.0, 9.0],
        ], dtype=np.float32)
        raw = _build_pointcloud2(pts)
        meta = parse_pointcloud2_meta(raw)
        out = decode_pointcloud2_xyz(raw, meta)
        assert out.shape[0] == 2
        np.testing.assert_array_equal(out[0], [1, 2, 3])
        np.testing.assert_array_equal(out[1], [7, 8, 9])

    def test_decode_empty_returns_zero_array(self):
        pts = np.zeros((0, 3), dtype=np.float32)
        raw = _build_pointcloud2(pts)
        meta = parse_pointcloud2_meta(raw)
        out = decode_pointcloud2_xyz(raw, meta)
        assert out.shape == (0, 3)

    def test_malformed_returns_none_meta(self):
        assert parse_pointcloud2_meta(b"") is None
        assert parse_pointcloud2_meta(b"\x00\x01\x00\x00\x00") is None

    def test_decode_without_xyz_returns_none(self):
        # Build a malformed PointCloud2 with non-xyz field names
        cdr = b"\x00\x01\x00\x00"
        body = struct.pack("<iI", 0, 0)
        body += _build_string("x")  # frame_id
        body = _align(body, 4)
        body += struct.pack("<II", 1, 1)
        body += struct.pack("<I", 1)  # 1 field, but it's "intensity" not xyz
        body += _build_string("intensity")
        body = _align(body, 4)
        body += struct.pack("<I", 0)
        body += struct.pack("<B", 7)
        body += b"\x00\x00\x00"
        body += struct.pack("<I", 1)
        body += struct.pack("<B", 0)
        body = _align(body, 4)
        body += struct.pack("<II", 4, 4)
        body += struct.pack("<I", 4)
        body += struct.pack("<f", 1.5)
        body += struct.pack("<B", 1)
        meta = parse_pointcloud2_meta(cdr + body)
        assert meta is not None
        out = decode_pointcloud2_xyz(cdr + body, meta)
        assert out is None


def test_a_cloud_whose_points_were_cut_short_says_so(tmp_path, monkeypatch):
    """Would catch: half of a cloud drawn as all of it."""
    from fastapi.testclient import TestClient
    from mcap.writer import Writer

    from resurrector.dashboard import api

    whole = _build_pointcloud2(np.ones((100, 3), np.float32))
    path = tmp_path / "cloud.mcap"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="test")
        channel = w.register_channel("/points", "cdr", w.register_schema("sensor_msgs/msg/PointCloud2", "", b""))
        w.add_message(channel, 0, whole, 0)
        w.add_message(channel, 10**9, whole[:-601], 10**9)
        invalid = _build_pointcloud2(np.array([[x, 0, 0] for x in (0, np.nan, 2, np.inf)], np.float32))
        w.add_message(channel, 2 * 10**9, invalid, 2 * 10**9)
        w.finish()
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    client = TestClient(api.app, base_url="http://localhost")
    assert client.post("/api/scan", params={"path": str(tmp_path)}).status_code == 200
    first, second, third = (client.get("/api/bags/1/scene/pointcloud", params={
        "topic": "/points", "t_sec": t, "max_points": 40}).json() for t in (0, 1, 2))
    assert "warning" not in first and (first["n_points"], first["n_recorded"]) == (34, 100)
    assert (second["n_points"], second["n_recorded"]) == (25, 50)
    assert second["warning"] == "This message was cut short: 600 of its 1,200 bytes of points are there"
    assert (third["n_points"], third["n_recorded"]) == (2, 4)
    assert third["points"] == [[0, 0, 0], [2, 0, 0]]
