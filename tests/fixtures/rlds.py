"""Read an RLDS export without tensorflow, and a stand-in for the part of
tensorflow the writer uses, which has no wheel for every Python we test."""

from __future__ import annotations

import importlib.machinery
import json
import struct
import types
from pathlib import Path


def _varint(n: int) -> bytes:
    n &= 2**64 - 1
    out = b""
    while n > 127:
        out, n = out + bytes([n & 127 | 128]), n >> 7
    return out + bytes([n])


def fake_tensorflow() -> types.ModuleType:
    """``tf.train``'s value lists, serialized as protocol buffers does."""

    class BytesList:
        def __init__(self, value):
            self.value = value

        def SerializeToString(self) -> bytes:
            assert all(isinstance(v, bytes) for v in self.value)
            return b"".join(b"\x0a" + _varint(len(v)) + v for v in self.value)

    class Int64List:
        def __init__(self, value):
            self.value = value

        def SerializeToString(self) -> bytes:
            packed = b"".join(_varint(v) for v in self.value)
            return b"\x0a" + _varint(len(packed)) + packed if packed else b""

    tf = types.ModuleType("tensorflow")
    # A real spec, so the exporter's find_spec check sees it as installed.
    tf.__spec__ = importlib.machinery.ModuleSpec("tensorflow", loader=None)
    tf.train = types.SimpleNamespace(BytesList=BytesList, Int64List=Int64List)
    return tf


def _crc32c(data: bytes) -> int:
    crc = 0xFFFFFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = crc >> 1 ^ (0x82F63B78 if crc & 1 else 0)
    return crc ^ 0xFFFFFFFF


def _masked(data: bytes) -> int:
    crc = _crc32c(data)
    return ((crc >> 15 | crc << 17) + 0xA282EAD8) & 0xFFFFFFFF


def _fields(data: bytes):
    """``(field number, value)`` of a message; every field here is length-delimited."""
    i = 0
    while i < len(data):
        tag, i = data[i], i + 1
        assert tag & 7 == 2, tag
        n, i = _read_varint(data, i)
        yield tag >> 3, data[i:i + n]
        i += n


def _read_varint(data: bytes, i: int) -> tuple[int, int]:
    n = shift = 0
    while True:
        n |= (data[i] & 127) << shift
        i, shift = i + 1, shift + 7
        if not data[i - 1] & 128:
            return n, i


def _values(feature: bytes) -> list:
    [(kind, body)] = _fields(feature)
    if kind == 1:
        return [v for _, v in _fields(body)]
    packed = b"".join(v for _, v in _fields(body))
    if kind == 2:
        return [v for v, in struct.iter_unpack("<f", packed)]
    out, i = [], 0
    while i < len(packed):
        n, i = _read_varint(packed, i)
        out.append(n - 2**64 if n >= 2**63 else n)
    return out


def _decoded(spec: dict, value):
    if spec["pythonClassName"].endswith("Text"):
        return value.decode()
    dtype = spec["tensor"]["dtype"]
    if spec["tensor"]["encoding"] == "bytes":
        assert dtype == "float64"
        return struct.unpack("<d", value)[0]
    if dtype == "bool":
        return bool(value)
    return value % 2**64 if dtype == "uint64" else value


def _spec(features: dict) -> dict:
    """``{"a/b": feature}`` for every leaf."""
    out = {}
    for name, f in features["featuresDict"]["features"].items():
        if "featuresDict" in f:
            out.update({f"{name}/{k}": v for k, v in _spec(f).items()})
        else:
            out[name] = f
    return out


def step_types(folder: Path) -> dict[str, str]:
    """``{"observation/x": "float64"}`` for every field of a step."""
    features = json.loads((folder / "features.json").read_text())["featuresDict"]["features"]
    return {
        name: "text" if f["pythonClassName"].endswith("Text") else f["tensor"]["dtype"]
        for name, f in _spec(features["steps"]["sequence"]["feature"]).items()
    }


def read_rlds(folder: Path) -> list[dict]:
    """``[{"bag": name, "steps": {field: [one value per step]}}]``, checking
    each record's checksums, the shard names and that every step has every
    field ``features.json`` lists."""
    info = json.loads((folder / "dataset_info.json").read_text())
    features = json.loads((folder / "features.json").read_text())["featuresDict"]["features"]
    spec = _spec(features["steps"]["sequence"]["feature"])
    [split] = info["splits"]
    n = len(split["shardLengths"])
    shards = [folder / f"{info['name']}-{split['name']}.tfrecord-{i:05d}-of-{n:05d}" for i in range(n)]
    assert sorted(folder.glob("*.tfrecord*")) == shards
    episodes = []
    for shard in shards:
        data = shard.read_bytes()
        (size, head_crc), body = struct.unpack("<QI", data[:12]), data[12:-4]
        assert size == len(body) and head_crc == _masked(data[:8])
        assert struct.unpack("<I", data[-4:])[0] == _masked(body)
        [(_, entries)] = _fields(body)
        lists = {}
        for _, entry in _fields(entries):
            (_, key), (_, feature) = _fields(entry)
            lists[key.decode()] = _values(feature)
        [bag] = lists.pop("episode_metadata/bag")
        assert set(lists) == {f"steps/{name}" for name in spec}
        steps = {name: [_decoded(f, v) for v in lists[f"steps/{name}"]] for name, f in spec.items()}
        assert len({len(v) for v in steps.values()}) == 1
        episodes.append({"bag": bag.decode(), "steps": steps})
    return episodes
