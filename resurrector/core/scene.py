"""3D scene primitives: TF tree + PointCloud2 decoding.

Two responsibilities:

1. **TF tree** — accumulate ``geometry_msgs/TransformStamped`` records
   from ``/tf`` and ``/tf_static`` and resolve a transform between any
   two frames at a given timestamp by walking parent chains and
   composing the per-edge transforms.

2. **PointCloud2 decoding** — parse ``sensor_msgs/PointCloud2`` CDR
   metadata (height, width, point_step, fields[]) and decode an Nx3
   float32 array of (x, y, z) coordinates from the payload.

Both surfaces are kept small and pure: the bridge / dashboard wires
them up, but the core math is unit-testable without a bag file.
"""

from __future__ import annotations

import bisect
import contextlib
import struct
import threading
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from resurrector.core.units import whole_number


# ---------------------------------------------------------------------------
# TF tree
# ---------------------------------------------------------------------------

# What transforms are read from. Robots in namespaces have topics of their own
# (/robot1/tf) with the same frame names on each, so those aren't mixed in.
TF_TOPICS = ("/tf_static", "/tf")


def tf_left_out(topics: Iterable[Any]) -> list[str]:
    """The names of the :class:`TopicInfo` with transforms that aren't read."""
    return [t.name for t in topics
            if t.message_count and t.name not in TF_TOPICS and t.message_type.endswith("/TFMessage")]


@dataclass(frozen=True)
class Transform:
    """A single parent→child transform at a timestamp.

    Translation is meters, rotation is a unit quaternion (x, y, z, w).
    """
    parent_frame: str
    child_frame: str
    timestamp_ns: int
    translation: tuple[float, float, float]
    rotation: tuple[float, float, float, float]  # (x, y, z, w)
    is_static: bool = False

    def to_matrix(self) -> np.ndarray:
        """Return a 4x4 homogeneous transform matrix."""
        return _tf_to_matrix(self.translation, self.rotation)

    def to_dict(self) -> dict[str, Any]:
        return {
            "parent_frame": self.parent_frame,
            "child_frame": self.child_frame,
            "timestamp_ns": self.timestamp_ns,
            "translation": list(self.translation),
            "rotation": list(self.rotation),
            "is_static": self.is_static,
        }


class TFTree:
    """Accumulates transforms and resolves chains at a given timestamp.

    Static transforms (from ``/tf_static``) are valid for all time.
    Dynamic transforms (from ``/tf``) are stored as a time-sorted list
    per child-frame edge; lookups use the sample nearest in time.

    Memory bound: each child frame stores at most ``max_history``
    dynamic samples (default 10_000), oldest evicted FIFO. For typical
    1-hour bags at 100 Hz, that's ~1.6 minutes of history per edge —
    enough for time-anchored scrubbing within the recent window.
    """

    DEFAULT_MAX_HISTORY = 10_000

    def __init__(self, max_history: int = DEFAULT_MAX_HISTORY):
        # child_frame → list of (timestamp_ns, Transform), sorted ascending
        self._dynamic: dict[str, list[tuple[int, Transform]]] = {}
        # child_frame → static Transform (only one allowed per child)
        self._static: dict[str, Transform] = {}
        self._max_history = max_history
        # child_frame → how many of its transforms were left out, being NaN or infinite
        self.ignored: dict[str, int] = {}
        # how many messages with transforms didn't decode: what is there of them is in the tree
        self.failed = 0

    def copy(self) -> TFTree:
        """A tree with the same transforms, to add others to."""
        new = TFTree(self._max_history)
        new._static, new.ignored, new.failed = dict(self._static), dict(self.ignored), self.failed
        new._dynamic = {child: list(history) for child, history in self._dynamic.items()}
        return new

    def add(self, tf: Transform, at_ns: int | None = None) -> None:
        """Insert a transform. Static and dynamic stored separately.

        Lookups find it by ``at_ns``, or by its own stamp. A bag's messages
        are found by when they were recorded, which a stamp of another
        computer or of a simulation doesn't say. For dynamic edges we keep at most ``max_history`` samples per
        child frame to bound memory on long bags. One with NaN or infinite
        numbers is only counted in ``ignored``, as tf2 ignores it: the one before it holds on.
        """
        if not np.isfinite((*tf.translation, *tf.rotation)).all():
            self.ignored[tf.child_frame] = self.ignored.get(tf.child_frame, 0) + 1
            return
        if tf.is_static:
            self._static[tf.child_frame] = tf
            return
        history = self._dynamic.setdefault(tf.child_frame, [])
        at_ns = tf.timestamp_ns if at_ns is None else at_ns
        # Common case: incoming is newer than the tail → just append.
        # Out-of-order: keep the list sorted (rare; cheap to bisect-insert).
        if not history or at_ns >= history[-1][0]:
            history.append((at_ns, tf))
        else:
            idx = bisect.bisect_left([h[0] for h in history], at_ns)
            history.insert(idx, (at_ns, tf))
        # Evict oldest if over capacity
        if len(history) > self._max_history:
            del history[0:len(history) - self._max_history]

    def add_many(self, transforms: list[Transform]) -> None:
        for tf in transforms:
            self.add(tf)

    def frames(self) -> set[str]:
        """Return the set of all known frame names (parents + children)."""
        out: set[str] = set()
        for tf in self._static.values():
            out.add(tf.parent_frame)
            out.add(tf.child_frame)
        for hist in self._dynamic.values():
            for _, tf in hist:
                out.add(tf.parent_frame)
                out.add(tf.child_frame)
        return out

    def root_frames(self) -> list[str]:
        """Return frames that appear as a parent but never as a child."""
        children: set[str] = set(self._static.keys()) | set(self._dynamic.keys())
        parents: set[str] = set()
        for tf in self._static.values():
            parents.add(tf.parent_frame)
        for hist in self._dynamic.values():
            if hist:
                parents.add(hist[-1][1].parent_frame)
        return sorted(parents - children)

    def lookup_at(self, child_frame: str, time_ns: int) -> Transform | None:
        """Return the transform parent→child at the given time, or None."""
        if child_frame in self._static:
            return self._static[child_frame]
        history = self._dynamic.get(child_frame)
        if not history:
            return None
        # Find nearest sample by absolute time difference (no extrapolation
        # beyond the recorded window — return the boundary sample instead)
        idx = _bisect_nearest([h[0] for h in history], time_ns)
        return history[idx][1]

    def chain(
        self, target_frame: str, source_frame: str, time_ns: int,
    ) -> np.ndarray | None:
        """Resolve target←source as a 4x4 matrix at ``time_ns``.

        Walks parent chains from both target and source to find their
        lowest common ancestor, then composes the per-edge transforms.
        The result M satisfies ``p_target = M @ p_source``.

        Returns ``None`` if either frame is unknown or the chains don't
        meet at a common ancestor (broken / disconnected TF tree).
        """
        if target_frame == source_frame:
            return np.eye(4)
        src_ancestors = self._ancestors(source_frame, time_ns)
        tgt_ancestors = self._ancestors(target_frame, time_ns)
        if src_ancestors is None or tgt_ancestors is None:
            return None
        # Either frame must be known (appears as a parent or child somewhere).
        known = self.frames()
        if source_frame not in known or target_frame not in known:
            return None
        tgt_set = set(tgt_ancestors)
        common: str | None = None
        for a in src_ancestors:
            if a in tgt_set:
                common = a
                break
        if common is None:
            return None
        src_to_common = self._transform_from(source_frame, common, time_ns)
        tgt_to_common = self._transform_from(target_frame, common, time_ns)
        if src_to_common is None or tgt_to_common is None:
            return None
        common_to_tgt = np.linalg.inv(tgt_to_common)
        return common_to_tgt @ src_to_common

    def _transform_from(
        self, frame: str, common: str, time_ns: int,
    ) -> np.ndarray | None:
        """Matrix that takes a point in ``frame`` and gives it in ``common``."""
        if frame == common:
            return np.eye(4)
        M = np.eye(4)
        current = frame
        for _ in range(64):
            if current == common:
                return M
            tf = self.lookup_at(current, time_ns)
            if tf is None:
                return None
            M = tf.to_matrix() @ M
            current = tf.parent_frame
        return None  # cycle / depth limit

    def _ancestors(self, frame: str, time_ns: int) -> list[str] | None:
        """Return [frame, parent, grandparent, ..., root] at the given time.

        Returns ``None`` only if a cycle / depth-limit is hit. An unknown
        starting frame yields ``[frame]`` (the caller's responsibility
        to validate frame existence).
        """
        out = [frame]
        current = frame
        for _ in range(64):
            tf = self.lookup_at(current, time_ns)
            if tf is None:
                return out
            out.append(tf.parent_frame)
            current = tf.parent_frame
        return None

    def to_dict(self, time_ns: int) -> dict[str, Any]:
        """Serialize the tree state at ``time_ns`` for the API.

        Returns each edge's resolved transform plus a list of frames
        and inferred root frames so the frontend can render the tree
        without re-walking.
        """
        edges: list[dict[str, Any]] = []
        for child in sorted(self._static.keys() | self._dynamic.keys()):
            tf = self.lookup_at(child, time_ns)
            if tf is not None:
                edges.append(tf.to_dict())
        return {
            "time_ns": time_ns,
            "edges": edges,
            "frames": sorted(self.frames()),
            "roots": self.root_frames(),
            "static_count": len(self._static),
            "dynamic_count": sum(len(h) for h in self._dynamic.values()),
            "ignored": dict(self.ignored),
            "failed": self.failed,
        }


class TransformLog:
    """A recording's transforms as they were at any time. A static frame's
    first calibration holds from the start, its updates from their log times.

    A time needs all of ``/tf`` before it, a second per 50,000 messages. So
    what holds is kept at up to :data:`MARKS` places on the way, and a time
    is answered from the last one before it. Memory goes with the number of
    frames, not of messages.
    """

    MARKS = 256

    def __init__(self, parser) -> None:
        self._parser = parser
        self._lock = threading.Lock()  # a page asks for its cloud, markers and frames at once
        topics = parser.get_metadata().topics
        counts = {t.name: t.message_count for t in topics}
        self.left_out = tf_left_out(topics)
        self._topics = [t for t in TF_TOPICS if counts.get(t)]
        self._every = max(500, -(-sum(counts[t] for t in self._topics) // self.MARKS))
        self._marks: list[tuple[int, TFTree]] = []  # (time, the transforms of all messages before it)

    def at(self, time_ns: int) -> TFTree:
        """Raises ValueError when the bag's own definition of a transform lacks what placing one takes."""
        with self._lock:
            if not self._marks:
                tree = TFTree(max_history=1)
                # A latched transform can arrive after the first scan. Seed only
                # the first valid one. Count damaged messages during replay.
                if "/tf_static" in self._topics:
                    for msg in self._parser.read_messages(["/tf_static"]):
                        self._add(tree, msg, initial=True)
                    tree.ignored.clear()
                    tree.failed = 0
                self._marks.append((0, tree))
            i = max(bisect.bisect_right(self._marks, time_ns, key=lambda mark: mark[0]) - 1, 0)
            since, tree = self._marks[i]
            tree, new, before, count = tree.copy(), i == len(self._marks) - 1, since, 0
            if not self._topics:
                return tree
            for msg in self._parser.read_messages(self._topics, since, int(time_ns) + 1):
                if new and count >= self._every and msg.timestamp_ns > before:
                    self._marks.append((msg.timestamp_ns, tree.copy()))
                    count = 0
                self._add(tree, msg)
                before, count = msg.timestamp_ns, count + 1
            return tree

    @staticmethod
    def _add(tree: TFTree, msg, *, initial: bool = False) -> None:
        # From the decoded message: the raw bytes follow the bag's own definition.
        topic = msg.topic
        found = msg.data.get("transforms", ())
        if "_parse_error" in msg.data:
            tree.failed += 1
            found = [t.to_dict() for t in parse_tf_message(msg.raw_data)] if "_cut_short" in msg.data else ()
        for t in found:
            if "translation" not in t:
                raise ValueError(f"The transforms on {topic!r} can't be placed: the bag's own definition of "
                                 "them lacks a field that a ROS 2 transform has")
            if initial and tree.lookup_at(t["child_frame"], 0) is not None:
                continue
            tree.add(Transform(t["parent_frame"], t["child_frame"], t["timestamp_ns"], tuple(t["translation"]),
                               tuple(t["rotation"]), topic == "/tf_static"), msg.timestamp_ns)


def _tf_to_matrix(
    translation: tuple[float, float, float],
    rotation: tuple[float, float, float, float],
) -> np.ndarray:
    """Build a 4x4 homogeneous transform from translation + quaternion (x,y,z,w)."""
    qx, qy, qz, qw = rotation
    # Normalize defensively (CDR data sometimes has tiny drift)
    norm = (qx * qx + qy * qy + qz * qz + qw * qw) ** 0.5
    if norm > 0:
        qx, qy, qz, qw = qx / norm, qy / norm, qz / norm, qw / norm
    # Standard quaternion → rotation matrix
    xx = qx * qx
    yy = qy * qy
    zz = qz * qz
    xy = qx * qy
    xz = qx * qz
    yz = qy * qz
    wx = qw * qx
    wy = qw * qy
    wz = qw * qz
    m = np.eye(4, dtype=np.float64)
    m[0, 0] = 1 - 2 * (yy + zz)
    m[0, 1] = 2 * (xy - wz)
    m[0, 2] = 2 * (xz + wy)
    m[1, 0] = 2 * (xy + wz)
    m[1, 1] = 1 - 2 * (xx + zz)
    m[1, 2] = 2 * (yz - wx)
    m[2, 0] = 2 * (xz - wy)
    m[2, 1] = 2 * (yz + wx)
    m[2, 2] = 1 - 2 * (xx + yy)
    m[0, 3] = translation[0]
    m[1, 3] = translation[1]
    m[2, 3] = translation[2]
    return m


def _bisect_nearest(sorted_keys: list[int], target: int) -> int:
    """Return the index of the element nearest to ``target``."""
    import bisect
    idx = bisect.bisect_left(sorted_keys, target)
    if idx == 0:
        return 0
    if idx == len(sorted_keys):
        return idx - 1
    before = sorted_keys[idx - 1]
    after = sorted_keys[idx]
    return idx if abs(after - target) < abs(target - before) else idx - 1


# ---------------------------------------------------------------------------
# CDR parsing for TF + PointCloud2
# ---------------------------------------------------------------------------


def parse_tf_message(raw_data: bytes, is_static: bool = False, strict: bool = False) -> list[Transform]:
    """Decode a ``tf2_msgs/TFMessage`` CDR payload.

    A TFMessage is a length-prefixed sequence of TransformStamped:
    each is ``Header (sec, nsec, frame_id) + child_frame_id + Vector3
    translation + Quaternion rotation``.

    Returns a list of ``Transform`` records: of a message that ends early
    those before that, or with ``strict`` an error (struct.error, IndexError
    or ValueError).
    """
    buf = raw_data[4:]  # skip CDR encapsulation header
    out: list[Transform] = []
    try:
        # Sequence count (uint32, 4-byte aligned)
        (n,) = struct.unpack_from("<I", buf, 0)
        off = 4
        for _ in range(n):
            tf, off = _parse_transform_stamped(buf, off, is_static)
            if tf is not None:
                out.append(tf)
    except Exception:
        if strict:
            raise
    return out


def _parse_transform_stamped(
    buf: bytes, off: int, is_static: bool,
) -> tuple[Transform | None, int]:
    """Parse one TransformStamped starting at ``off``. Returns (tf, new_off)."""
    # Header: sec (int32), nsec (uint32), frame_id (string)
    off = (off + 3) & ~3
    sec, nsec = struct.unpack_from("<iI", buf, off)
    off += 8
    parent_frame, off = _read_cdr_string(buf, off)
    # The next string's length is a uint32, aligned to 4. Reading it right
    # after frame_id's bytes (as this once did) failed on most real
    # TF messages: any frame name whose length isn't a multiple of 4.
    off = (off + 3) & ~3
    child_frame, off = _read_cdr_string(buf, off)
    # Align to 8 for double-precision Vector3 + Quaternion
    off = (off + 7) & ~7
    tx, ty, tz = struct.unpack_from("<3d", buf, off)
    off += 24
    qx, qy, qz, qw = struct.unpack_from("<4d", buf, off)
    off += 32
    timestamp_ns = sec * 1_000_000_000 + nsec
    return Transform(
        parent_frame=parent_frame,
        child_frame=child_frame,
        timestamp_ns=timestamp_ns,
        translation=(tx, ty, tz),
        rotation=(qx, qy, qz, qw),
        is_static=is_static,
    ), off


def transform_from_fields(t: dict[str, Any]) -> Transform:
    """A :class:`Transform` from a schema-decoded TransformStamped dict."""
    header, move, turn = t["header"], t["transform"]["translation"], t["transform"]["rotation"]
    return Transform(
        parent_frame=header["frame_id"],
        child_frame=t["child_frame_id"],
        timestamp_ns=header["stamp_sec"] * 1_000_000_000 + header["stamp_nsec"],
        translation=(move["x"], move["y"], move["z"]),
        rotation=(turn["x"], turn["y"], turn["z"], turn["w"]),
    )


def frame_names(transform: dict[str, Any]) -> tuple[str, str]:
    """The parent and the child of a decoded transform, also of one whose
    definition lacks something a :class:`Transform` needs."""
    return (transform["parent_frame"], transform["child_frame"]) if "parent_frame" in transform else (
        (transform.get("header") or {}).get("frame_id", ""), transform.get("child_frame_id", ""))


def _read_cdr_string(buf: bytes, off: int) -> tuple[str, int]:
    """Read a CDR-encoded length-prefixed string."""
    (n,) = struct.unpack_from("<I", buf, off)
    off += 4
    if n == 0:
        return "", off
    raw = buf[off:off + n]
    off += n
    # Strip trailing null terminator if present
    if raw.endswith(b"\x00"):
        raw = raw[:-1]
    return raw.decode("utf-8", errors="replace"), off


# PointCloud2 field datatype enum (from sensor_msgs/PointField)
_PC_DATATYPES = {
    1: ("b", 1),    # INT8
    2: ("B", 1),    # UINT8
    3: ("h", 2),    # INT16
    4: ("H", 2),    # UINT16
    5: ("i", 4),    # INT32
    6: ("I", 4),    # UINT32
    7: ("f", 4),    # FLOAT32
    8: ("d", 8),    # FLOAT64
}


@dataclass
class PointCloud2Meta:
    """Parsed metadata for a sensor_msgs/PointCloud2 message."""
    frame_id: str
    height: int
    width: int
    point_step: int
    row_step: int
    is_bigendian: bool
    is_dense: bool | None  # False: some points can be NaN. None when the message ends before it
    fields: list[dict[str, Any]] = field(default_factory=list)
    data_offset: int = 0  # offset (within raw_data, AFTER CDR header) where points start
    data_length: int = 0
    stamp_sec: int = 0
    stamp_nsec: int = 0

    @property
    def row_stride(self) -> int:
        """Bytes between rows. Some drivers leave row_step at zero."""
        return max(self.row_step, self.width * self.point_step)

    def recorded_points(self, raw_data: bytes) -> int:
        """Whole points present, including invalid returns and a partial last row."""
        if self.point_step <= 0 or self.width <= 0 or self.height <= 0:
            return 0
        size = max(0, min(self.data_length, len(raw_data) - self.data_offset))
        rows, tail = divmod(size, self.row_stride)
        return min(self.height * self.width, rows * self.width + min(self.width, tail // self.point_step))


def parse_pointcloud2_meta(raw_data: bytes) -> PointCloud2Meta | None:
    """Parse a ``sensor_msgs/PointCloud2`` CDR message header.

    Returns metadata + offset to the raw point bytes. The actual point
    decoding is handled by ``decode_pointcloud2_xyz()`` so callers can
    avoid copying the bytes if they only need metadata.

    Returns ``None`` on parse failure.
    """
    if len(raw_data) < 4:
        return None
    buf = raw_data[4:]
    try:
        # Header
        sec, nsec = struct.unpack_from("<iI", buf, 0)
        off = 8
        frame_id, off = _read_cdr_string(buf, off)
        # Align to 4
        off = (off + 3) & ~3
        height, width = struct.unpack_from("<II", buf, off)
        off += 8
        # Fields[]
        (n_fields,) = struct.unpack_from("<I", buf, off)
        off += 4
        fields = []
        for _ in range(n_fields):
            name, off = _read_cdr_string(buf, off)
            off = (off + 3) & ~3
            f_offset, datatype, count = struct.unpack_from("<IBI", buf, off)
            # PointField CDR layout has padding between datatype (uint8) and count (uint32)
            # datatype starts at off+4 (1 byte), then 3 bytes padding, then count at off+8
            # The above unpack reads it as off..off+9 — fix the offsets:
            f_offset = struct.unpack_from("<I", buf, off)[0]
            datatype = struct.unpack_from("<B", buf, off + 4)[0]
            # Align to 4 for count
            count = struct.unpack_from("<I", buf, off + 8)[0]
            off += 12
            fields.append({
                "name": name,
                "offset": f_offset,
                "datatype": datatype,
                "count": count,
            })
        (is_bigendian,) = struct.unpack_from("<B", buf, off)
        off += 1
        # Align to 4 for point_step / row_step
        off = (off + 3) & ~3
        point_step, row_step = struct.unpack_from("<II", buf, off)
        off += 8
        (data_len,) = struct.unpack_from("<I", buf, off)
        off += 4
        data_offset = off + 4  # +4 for the CDR encapsulation header we skipped
        dense = raw_data[data_offset + data_len:data_offset + data_len + 1]
        return PointCloud2Meta(
            frame_id=frame_id,
            height=height,
            width=width,
            point_step=point_step,
            row_step=row_step,
            is_bigendian=bool(is_bigendian),
            is_dense=bool(dense[0]) if dense else None,
            fields=fields,
            data_offset=data_offset,
            data_length=data_len,
            stamp_sec=sec,
            stamp_nsec=nsec,
        )
    except Exception:
        return None


def pointcloud2_meta_from_fields(m: dict[str, Any]) -> PointCloud2Meta:
    """:class:`PointCloud2Meta` from a decoded PointCloud2 (``Message.data``), which
    follows the bag's own definition of the type. KeyError for a damaged message."""
    return PointCloud2Meta(
        frame_id=m["header"]["frame_id"],
        **{k: m[k] for k in ("height", "width", "point_step", "row_step", "is_bigendian", "fields")},
        is_dense=m.get("is_dense", True),
        data_offset=m["_pointcloud_data_offset"],
        data_length=m["_pointcloud_data_length"],
    )


def decode_pointcloud2_xyz(
    raw_data: bytes, meta: PointCloud2Meta, max_points: int | None = None,
) -> np.ndarray | None:
    """Decode the (x, y, z) points of a PointCloud2 into an Nx3 float32 array.

    Follows the message's ``row_step`` (rows can end in padding) and
    ``is_bigendian``. Skips fields other than x/y/z, and points where one of
    them is NaN or infinite. Returns ``None`` if x/y/z aren't present as
    float32 fields (the common case; uncommon encodings are deferred to
    v0.6+ when we have real data to test on), or without one whole point.

    ``max_points`` is the most points returned, taken evenly over the cloud:
    useful for the API layer to enforce wire-size budgets. None: all of them.
    """
    if max_points is not None:
        max_points = whole_number("max_points", max_points)
    fields = {f["name"]: f for f in meta.fields}
    offsets = [fields[axis]["offset"] for axis in "xyz" if axis in fields and fields[axis]["datatype"] == 7]
    if len(offsets) < 3 or max(offsets) + 4 > meta.point_step:
        return None
    if meta.height * meta.width == 0:
        return np.zeros((0, 3), dtype=np.float32)

    payload = memoryview(raw_data)[meta.data_offset:meta.data_offset + meta.data_length]
    count = meta.recorded_points(raw_data)
    if not count:
        return None

    point = np.dtype({"names": list("xyz"), "formats": [">f4" if meta.is_bigendian else "<f4"] * 3,
                      "offsets": offsets, "itemsize": meta.point_step})
    rows, tail = divmod(count, meta.width)
    out = np.empty((count, 3), dtype=np.float32)
    if rows:
        cloud = np.ndarray((rows, meta.width), point, payload, strides=(meta.row_stride, meta.point_step))
        whole = out[:rows * meta.width].reshape(rows, meta.width, 3)
        for i, axis in enumerate("xyz"):
            whole[:, :, i] = cloud[axis]
    if tail:
        last = np.frombuffer(payload, point, count=tail, offset=rows * meta.row_stride)
        for i, axis in enumerate("xyz"):
            out[-tail:, i] = last[axis]
    out = out[np.isfinite(out).all(axis=1)]  # unstructured sweeps are full of NaN
    return thinned(out, max_points)


def thinned(points: np.ndarray, max_points: int | None) -> np.ndarray:
    """At most ``max_points`` of ``points``, taken evenly."""
    return points[:: -(-len(points) // max_points)] if max_points and len(points) > max_points else points


# ---------------------------------------------------------------------------
# visualization_msgs/Marker + MarkerArray
# ---------------------------------------------------------------------------


# Marker.type enum values from ROS 2 visualization_msgs/Marker
MARKER_TYPES = {
    0: "ARROW",
    1: "CUBE",
    2: "SPHERE",
    3: "CYLINDER",
    4: "LINE_STRIP",
    5: "LINE_LIST",
    6: "CUBE_LIST",
    7: "SPHERE_LIST",
    8: "POINTS",
    9: "TEXT_VIEW_FACING",
    10: "MESH_RESOURCE",
    11: "TRIANGLE_LIST",
    12: "ARROW_STRIP",
}

# Marker.action enum
MARKER_ACTIONS = {
    0: "ADD",
    1: "MODIFY",
    2: "DELETE",
    3: "DELETEALL",
}


_NO_POINTS, _NO_COLORS = np.zeros((0, 3)), np.zeros((0, 4), np.float32)
_NO_POINTS.flags.writeable = _NO_COLORS.flags.writeable = False  # every marker without any has these


@dataclass(eq=False)  # arrays have no one answer to ==
class Marker:
    """Decoded visualization_msgs/Marker, as ROS 2 Humble defines it."""
    frame_id: str
    timestamp_ns: int
    ns: str
    id: int
    type: int  # see MARKER_TYPES
    action: int  # see MARKER_ACTIONS
    position: tuple[float, float, float]
    orientation: tuple[float, float, float, float]  # x, y, z, w
    scale: tuple[float, float, float]
    color: tuple[float, float, float, float]  # r, g, b, a
    lifetime_sec: float
    frame_locked: bool
    text: str = ""
    mesh_resource: str = ""
    points: np.ndarray = field(default_factory=lambda: _NO_POINTS)  # Nx3
    colors: np.ndarray = field(default_factory=lambda: _NO_COLORS)  # Nx4, one a point, or none
    mesh_use_embedded_materials: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "timestamp_ns": self.timestamp_ns,
            "ns": self.ns,
            "id": self.id,
            "type": self.type,
            "type_name": MARKER_TYPES.get(self.type, f"UNKNOWN_{self.type}"),
            "action": self.action,
            "action_name": MARKER_ACTIONS.get(self.action, f"UNKNOWN_{self.action}"),
            "position": list(self.position),
            "orientation": list(self.orientation),
            "scale": list(self.scale),
            "color": list(self.color),
            "lifetime_sec": self.lifetime_sec,
            "frame_locked": self.frame_locked,
            "text": self.text,
            "mesh_resource": self.mesh_resource,
            "points": self.points,
            "colors": self.colors,
            "mesh_use_embedded_materials": self.mesh_use_embedded_materials,
        }


def marker_from_fields(m: dict[str, Any]) -> Marker:
    """A :class:`Marker` from a schema-decoded Marker dict (any ROS 2 layout)."""
    header, pose = m["header"], m["pose"]
    p, q, sc, c, life = pose["position"], pose["orientation"], m["scale"], m["color"], m["lifetime"]
    return Marker(
        frame_id=header["frame_id"],
        timestamp_ns=header["stamp_sec"] * 1_000_000_000 + header["stamp_nsec"],
        ns=m["ns"],
        id=m["id"],
        type=m["type"],
        action=m["action"],
        position=(p["x"], p["y"], p["z"]),
        orientation=(q["x"], q["y"], q["z"], q["w"]),
        scale=(sc["x"], sc["y"], sc["z"]),
        color=(c["r"], c["g"], c["b"], c["a"]),
        lifetime_sec=life["sec"] + life["nanosec"] / 1e9,
        frame_locked=bool(m["frame_locked"]),
        text=m.get("text", ""),
        mesh_resource=m.get("mesh_resource", ""),
        points=np.array([(p["x"], p["y"], p["z"]) for p in m.get("points", ())]).reshape(-1, 3),
        colors=np.array([(c["r"], c["g"], c["b"], c["a"]) for c in m.get("colors", ())], np.float32).reshape(-1, 4),
        mesh_use_embedded_materials=bool(m.get("mesh_use_embedded_materials", False)),
    )


# How many points one line, triangle or cube of a marker takes; one, but for these.
_TOGETHER = {5: 2, 11: 3}
_FOR_PAGE = (*(f for f in Marker.__dataclass_fields__ if f not in ("points", "colors")), "type_name", "action_name")


def markers_for_page(markers: list[dict[str, Any]], max_points: int) -> list[dict[str, Any]]:
    """Share a single point budget across a MarkerArray, including strip ends."""
    total = sum(len(m["points"]) for m in markers)
    if total <= max_points:
        return [marker_for_page(m) for m in markers]

    every = -(-total // max_points)
    # Rounding up each marker to whole primitives can still exceed the limit.
    # Share that remainder evenly, carrying unused space to the next marker.
    def sampled_size(m: dict[str, Any]) -> int:
        n, kind = len(m["points"]), m["type"]
        if not n or kind == 0:
            return n
        if kind in (4, 12):
            return len(range(0, n - 1, every)) + 1
        group = _TOGETHER.get(kind, 1)
        return len(range(0, n // group, every)) * group

    sizes = [sampled_size(m) for m in markers]
    sampled = sum(sizes)
    seen = used = 0
    result = []
    for marker, size in zip(markers, sizes):
        seen += size
        allowed = seen * max_points // sampled - used if sampled > max_points else size
        item = marker_for_page(marker, every, allowed)
        used += len(item["points"])
        result.append(item)
    return result


def marker_for_page(marker: dict[str, Any], every: int = 1, allowed: int | None = None) -> dict[str, Any]:
    """A decoded marker as JSON has it: without a texture's or a mesh's bytes, and
    with one in ``every`` of the lines, triangles or cubes that its points make.
    ``n_points`` is how many points were recorded."""
    points, colors = marker["points"], marker["colors"]
    n, kind = len(points), marker["type"]
    together = _TOGETHER.get(kind, 1)
    if together == 3 and len(colors) * 3 == n:  # RViz takes one a triangle too
        colors = np.repeat(colors, 3, axis=0)
    keep = slice(None)
    if every > 1 and n:
        if kind == 0:  # an arrow's two points are its ends
            if allowed is not None and n > allowed:
                keep = slice(0)
        elif kind in (4, 12):
            keep = np.arange(0, n, every)
            if keep[-1] != n - 1:
                keep = np.append(keep, n - 1)
            if allowed is not None and len(keep) > allowed:
                keep = np.linspace(0, n - 1, allowed if allowed >= 2 else 0, dtype=int)
        else:
            groups = np.arange(0, n // together, every)
            if allowed is not None and len(groups) * together > allowed:
                groups = np.linspace(0, n // together, allowed // together, endpoint=False, dtype=int)
            keep = (groups[:, None] * together + np.arange(together)).ravel()
    return {**{k: marker[k] for k in _FOR_PAGE}, "n_points": n, "points": points[keep].tolist(),
            "colors": colors[keep].tolist() if len(colors) == n else []}


def _read_rows(buf: bytes, off: int, dtype: str, width: int) -> tuple[np.ndarray, int]:
    """A CDR sequence of messages that are ``width`` numbers each."""
    off = (off + 3) & ~3
    (n,) = struct.unpack_from("<I", buf, off)
    off += 4
    size = np.dtype(dtype).itemsize
    if n:
        off = (off + size - 1) & -size
    return np.frombuffer(buf, dtype, n * width, off).reshape(n, width), off + n * width * size


def _parse_marker_inline(buf: bytes, off: int, strict: bool = False) -> tuple[Marker | None, int]:
    """Parse a Marker body starting at ``off`` (no CDR header skip).

    Returns ``(marker, new_offset)`` or ``(None, off)`` on parse failure.
    Used by both :func:`parse_marker` (after stripping the CDR header) and
    :func:`parse_marker_array` (which iterates inline marker bodies after
    its sequence-count header).
    """
    try:
        # Header: sec (int32), nsec (uint32), frame_id (string). A marker
        # inside a MarkerArray starts wherever the previous one ended.
        off = (off + 3) & ~3
        sec, nsec = struct.unpack_from("<iI", buf, off)
        off += 8
        frame_id, off = _read_cdr_string(buf, off)
        # ns (string), id (int32), type (int32), action (int32). The ns
        # length is a uint32, so align to 4 after frame_id's bytes.
        off = (off + 3) & ~3
        ns, off = _read_cdr_string(buf, off)
        off = (off + 3) & ~3
        marker_id, marker_type, marker_action = struct.unpack_from(
            "<iii", buf, off,
        )
        off += 12
        # Pose: position + orientation (3+4 float64), align to 8
        off = (off + 7) & ~7
        px, py, pz = struct.unpack_from("<3d", buf, off)
        off += 24
        qx, qy, qz, qw = struct.unpack_from("<4d", buf, off)
        off += 32
        # Scale: Vector3
        sx, sy, sz = struct.unpack_from("<3d", buf, off)
        off += 24
        # Color: ColorRGBA (4 float32)
        cr, cg, cb, ca = struct.unpack_from("<4f", buf, off)
        off += 16
        # Lifetime: Duration (int32 + uint32), align to 4
        off = (off + 3) & ~3
        lt_sec, lt_nsec = struct.unpack_from("<iI", buf, off)
        off += 8
        lifetime = lt_sec + lt_nsec / 1e9
        # frame_locked (bool)
        (frame_locked,) = struct.unpack_from("<B", buf, off)
        off += 1
        # Tail: points[], colors[], text, mesh_resource, mesh_use_embedded_materials.
        # CDR alignment is relative to the buf start (= encapsulation body
        # start), so each uint32 / string-length field needs 4-byte alignment.
        points, colors, text, mesh_resource, embedded = _NO_POINTS, _NO_COLORS, "", "", 0
        # ValueError: a count of more points than the message has bytes for.
        with contextlib.suppress(*(() if strict else (struct.error, IndexError, ValueError))):  # what's before is there
            points, off = _read_rows(buf, off, "<f8", 3)
            colors, off = _read_rows(buf, off, "<f4", 4)
            off = (off + 3) & ~3
            text, off = _read_cdr_string(buf, off)
            off = (off + 3) & ~3
            mesh_resource, off = _read_cdr_string(buf, off)
            (embedded,) = struct.unpack_from("<B", buf, off)
            off += 1

        marker = Marker(
            frame_id=frame_id,
            timestamp_ns=sec * 1_000_000_000 + nsec,
            ns=ns,
            id=marker_id,
            type=marker_type,
            action=marker_action,
            position=(px, py, pz),
            orientation=(qx, qy, qz, qw),
            scale=(sx, sy, sz),
            color=(cr, cg, cb, ca),
            lifetime_sec=lifetime,
            frame_locked=bool(frame_locked),
            text=text,
            mesh_resource=mesh_resource,
            points=points,
            colors=colors,
            mesh_use_embedded_materials=bool(embedded),
        )
        return marker, off
    except (struct.error, IndexError, UnicodeDecodeError):
        if strict:
            raise
        return None, off


def parse_marker(raw_data: bytes, strict: bool = False) -> Marker | None:
    """Parse a single visualization_msgs/Marker CDR message.

    Returns None on malformed input, and a marker without the points, colors
    and texts that a message ends before. With ``strict`` both are errors
    (struct.error, IndexError or ValueError).
    """
    marker, _ = _parse_marker_inline(raw_data[4:], 0, strict)
    return marker


def parse_marker_array(raw_data: bytes, strict: bool = False) -> list[Marker]:
    """Parse a visualization_msgs/MarkerArray CDR payload.

    Wire format: CDR encapsulation header (4 bytes) + uint32 sequence
    count + N inline Marker bodies (no per-marker CDR header). Returns
    the decoded list; if a marker mid-sequence fails to parse, we stop
    rather than continue with potentially mis-aligned offsets. With
    ``strict`` that is an error, as in :func:`parse_marker`.
    """
    buf = raw_data[4:]  # strip CDR encapsulation header
    try:
        (n,) = struct.unpack_from("<I", buf, 0)
    except struct.error:
        if strict:
            raise
        return []
    out: list[Marker] = []
    off = 4
    for _ in range(n):
        marker, new_off = _parse_marker_inline(buf, off, strict)
        if marker is None:
            break  # mis-aligned or truncated; stop rather than emit garbage
        out.append(marker)
        off = new_off
    return out
