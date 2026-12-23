"""Random messages of any ROS 1 type, and what ROS 2 would serialize for them.

Built on ``rosbags``, an independent implementation of both formats, so
Resurrector's own ROS 1 reading isn't checked against itself. Callers do
``pytest.importorskip("rosbags")`` first.
"""

from __future__ import annotations

import random

import numpy as np
from rosbags.interfaces import Nodetype
from rosbags.typesys import Stores, get_types_from_msg, get_typestore

ROS1 = get_typestore(Stores.ROS1_NOETIC)
ROS2 = get_typestore(Stores.ROS2_HUMBLE)
# rosbags' ROS 1 types leave out both tf packages.
for _name in ("tf/msg/tfMessage", "tf2_msgs/msg/TFMessage"):
    ROS1.register(get_types_from_msg("geometry_msgs/TransformStamped[] transforms\n", _name))

_RENAMED = {"tf/msg/tfMessage": "tf2_msgs/msg/TFMessage"}


def _scalar(base: str, rng: random.Random):
    if base == "string":
        return "".join(rng.choice("abc é/") for _ in range(rng.randrange(6)))
    if base == "bool":
        return bool(rng.randrange(2))
    if base in ("byte", "octet"):
        return rng.randrange(128)  # int8 in ROS 1, uint8 in ROS 2: the same byte
    if base.startswith("float"):
        return float(np.dtype(base).type(rng.uniform(-1e3, 1e3)))
    info = np.iinfo(np.dtype({"char": "uint8"}.get(base, base)))
    return rng.randint(int(info.min), int(info.max))


def random_message(type_name: str, rng: random.Random):
    """An instance of a ROS 1 type with random values and array lengths."""
    values = {}
    for name, (kind, detail) in ROS1.fielddefs[type_name][1]:
        if kind == Nodetype.BASE:
            values[name] = _scalar(detail[0], rng)
        elif kind == Nodetype.NAME:
            values[name] = random_message(detail, rng)
        else:
            (elem_kind, elem), size = detail
            n = size if kind == Nodetype.ARRAY else rng.choice((0, 1, 2, 5))
            if elem_kind == Nodetype.NAME:
                values[name] = [random_message(elem, rng) for _ in range(n)]
            elif elem[0] == "string":
                values[name] = [_scalar("string", rng) for _ in range(n)]
            else:
                dtype = {"byte": "uint8", "char": "uint8", "octet": "uint8"}.get(elem[0], elem[0])
                values[name] = np.array([_scalar(elem[0], rng) for _ in range(n)], dtype=dtype)
    return ROS1.types[type_name](**values)


def as_ros2(message, type_name: str):
    """The same message built from ROS 2's types."""
    type_name = _RENAMED.get(type_name, type_name)
    values = {}
    for name, (kind, detail) in ROS2.fielddefs[type_name][1]:
        value = getattr(message, name)
        if kind == Nodetype.NAME:
            value = as_ros2(value, detail)
        elif kind in (Nodetype.ARRAY, Nodetype.SEQUENCE) and detail[0][0] == Nodetype.NAME:
            value = [as_ros2(v, detail[0][1]) for v in value]
        values[name] = value
    return ROS2.types[type_name](**values)


def cdr(message, type_name: str) -> bytes:
    """What a ROS 2 publisher would send for a ROS 1 message."""
    return bytes(ROS2.serialize_cdr(as_ros2(message, type_name), _RENAMED.get(type_name, type_name)))


def _shape(store, name: str) -> tuple:
    """A type's fields all the way down, leaving out Header.seq."""
    out = []
    for field, (kind, detail) in store.fielddefs[name][1]:
        if name == "std_msgs/msg/Header" and field == "seq":
            continue
        inner = detail if kind == Nodetype.NAME else detail[0][1] if kind in (
            Nodetype.ARRAY, Nodetype.SEQUENCE) and detail[0][0] == Nodetype.NAME else None
        out.append((field, _shape(store, inner) if inner else str((kind.name, detail))))
    return tuple(out)


def shared_types() -> list[str]:
    """ROS 1 types with the same fields in ROS 2, Header.seq aside."""
    return [t for t in sorted(ROS1.fielddefs)
            if ROS1.fielddefs[t][1] and t != "std_msgs/msg/Empty" and _RENAMED.get(t, t) in ROS2.fielddefs
            and _shape(ROS1, t) == _shape(ROS2, _RENAMED.get(t, t))]
