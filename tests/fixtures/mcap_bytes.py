"""An MCAP writer that leaves parts of a file out, or writes them wrong, as other
recorders and damaged disks do. The mcap package's writer always writes a sound file."""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass, field
from typing import Callable

import lz4.frame
import zstandard

MAGIC = b"\x89MCAP0\r\n"
POINT = "float64 x\nfloat64 y\nfloat64 z\n"
PACK = {"": bytes, "zstd": zstandard.ZstdCompressor().compress, "lz4": lz4.frame.compress}


def record(op: int, content: bytes) -> bytes:
    return struct.pack("<BQ", op, len(content)) + content


def text(value: str | bytes) -> bytes:
    data = value.encode() if isinstance(value, str) else value
    return struct.pack("<I", len(data)) + data


@dataclass
class Places:
    """Where in the file things are, by chunk."""
    chunks: list[int] = field(default_factory=list)  # the chunk records
    records: list[int] = field(default_factory=list)  # what is in them, when it isn't compressed
    after: list[int] = field(default_factory=list)  # their message indexes
    summary: int = 0


def write(
    path, chunks: list[list[tuple[str, int]]], *, topics=("/a", "/b"), compression: str = "", index: bool = True,
    message_index: bool = True, statistics: bool = True, channels: bool = True, chunk_crc: bool = True,
    summary_crc: bool = True, empty_times: tuple[int, int] = (0, 0),
    index_times: Callable = lambda i, *times: times, header_times: Callable = lambda i, *times: times,
    ends: Callable = lambda *times: times, change: Callable = lambda i, records, at: None, padding: bytes = b"",
    latched: tuple[str, ...] = (),
) -> Places:
    """Points whose x counts up over the file, at each ``(topic, log time)`` of ``chunks``; the
    first chunk holds the definitions, also when it has no messages. ``index_times`` and
    ``header_times`` give the times to write for chunk i from the real ones, ``ends`` the
    recording's. ``change(i, records, at)`` damages the records of a chunk in place, whose
    messages start at the offsets ``at``, after its index was made. ``padding``: more records, after them.
    ``latched``: topics whose channel says so."""
    out, places, entries, times, counts, n = bytearray(MAGIC), Places(), [], [], {}, 0
    out += record(1, text("ros2") + text("test"))
    definitions = record(3, struct.pack("<H", 1) + text("geometry_msgs/msg/Point") + text("ros2msg") + text(POINT))
    definitions += b"".join(record(4, struct.pack("<HH", k, 1) + text(topic) + text("cdr") + text(
                                text("latching") + text("1") if topic in latched else b""))
                            for k, topic in enumerate(topics, 1))
    for i, messages in enumerate(chunks):
        records, at = bytearray(definitions if i == 0 else b""), {}
        for topic, t in messages:
            cid = topics.index(topic) + 1
            at.setdefault(cid, []).append((t, len(records)))
            data = b"\0\1\0\0" + struct.pack("<3d", n, 2 * n, 0.5)
            records += record(5, struct.pack("<HIQQ", cid, n, t, t) + data)
            n, counts[cid] = n + 1, counts.get(cid, 0) + 1
        own = [t for _, t in messages]
        span = (min(own), max(own)) if own else empty_times
        times += own
        crc = zlib.crc32(records) if chunk_crc else 0
        change(i, records, sorted(pos for each in at.values() for _, pos in each))
        packed = PACK[compression](bytes(records))
        places.chunks.append(len(out))
        out += record(6, struct.pack("<QQQI", *header_times(i, *span), len(records), crc)
                      + text(compression) + struct.pack("<Q", len(packed)) + packed)
        places.records.append(len(out) - len(packed))
        places.after.append(len(out))
        length, offsets = len(out) - places.chunks[-1], {}
        for cid, pairs in at.items() if message_index else ():
            offsets[cid] = len(out)
            out += record(7, struct.pack("<HI", cid, 16 * len(pairs)) + b"".join(struct.pack("<QQ", *p) for p in pairs))
        entries.append(struct.pack("<QQQQ", *index_times(i, *span), places.chunks[-1], length)
                       + text(b"".join(struct.pack("<HQ", *o) for o in offsets.items()))
                       + struct.pack("<Q", len(out) - places.after[-1]) + text(compression)
                       + struct.pack("<QQ", len(packed), len(records)))
    out += padding + record(15, struct.pack("<I", 0))
    places.summary = len(out)
    if channels:
        out += definitions
    if statistics:
        out += record(11, struct.pack("<QHIIIIQQ", n, 1, len(topics), 0, 0, len(chunks), *ends(min(times, default=0), max(times, default=0)))
                      + text(b"".join(struct.pack("<HQ", *c) for c in counts.items())))
    if index:
        out += b"".join(record(8, e) for e in entries)
    footer = struct.pack("<BQQQ", 2, 20, places.summary, 0)
    crc = zlib.crc32(out[places.summary:] + footer) if summary_crc else 0
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(bytes(out) + footer + struct.pack("<I", crc) + MAGIC)
    return places
