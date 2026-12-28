"""PlotJuggler's own bridge protocol, version 1, server side.

What PlotJuggler 3.16 and newer speaks from Streaming > "PlotJuggler Bridge".
It sends JSON commands as text and takes data as binary frames of raw CDR
messages, which it decodes with its own ROS parser, so every field arrives,
not only the numbers the JSON stream carries (:mod:`resurrector.bridge.protocol`).

Commands carry ``command``, ``id`` and ``protocol_version``. A reply repeats
the id: PlotJuggler drops any other message while it waits for one, and any
message without ``protocol_version`` 1. The subscribe reply must hold each
accepted topic's schema.

A data frame is 16 bytes of header (magic, message count, uncompressed size,
flags; little-endian uint32), then the messages compressed with zstd::

    [u16 name length][name][u64 time, ns][u32 CDR length][CDR]
"""

from __future__ import annotations

import re
import struct
from collections.abc import Iterable
from typing import Any

import zstandard

from resurrector.ingest.parser import TopicInfo

PROTOCOL_VERSION = 1
_MAGIC = 0x42524A50  # "PJRB"
_HEADER = struct.Struct("<IIII")

# Per frame, before compression. PlotJuggler redraws once per frame.
MAX_FRAME_BYTES = 8 * 1024 * 1024

_compressor = zstandard.ZstdCompressor(level=1)


def problem(topic: TopicInfo) -> str | None:
    """Why PlotJuggler can't read this topic, or None if it can. Its ROS
    parser needs CDR messages and a .msg definition."""
    if topic.message_encoding != "cdr":
        return f"its messages are {topic.message_encoding or 'unlabelled'}, not CDR"
    if topic.schema_encoding != "ros2msg":
        return "the bag has no .msg definition of its type"
    if not topic.schema_data:
        return "its messages have no fields, so there is nothing to plot"
    if re.search(r"^\s*wstring\b", topic.schema_data, re.MULTILINE):
        return "it has a wstring field, which makes PlotJuggler crash"  # 3.17.2
    return None


def reply(command: dict[str, Any], status: str = "success", **fields: Any) -> dict[str, Any]:
    return {"protocol_version": PROTOCOL_VERSION, "id": command.get("id", ""),
            "status": status, **fields}


def topics_reply(command: dict[str, Any], topics: Iterable[TopicInfo]) -> dict[str, Any]:
    return reply(command, topics=[
        {"name": t.name, "type": t.message_type} for t in topics if problem(t) is None
    ])


def subscribe_reply(
    command: dict[str, Any], topics: Iterable[TopicInfo],
) -> tuple[dict[str, Any], list[str]]:
    """The answer to ``subscribe`` and the topics accepted.

    A topic is a name, or ``{"name": ...}``.
    """
    known = {t.name: t for t in topics}
    schemas, failures = {}, []
    for entry in command.get("topics") or []:
        name = entry.get("name") if isinstance(entry, dict) else entry
        topic = known.get(name) if isinstance(name, str) else None
        why = "this bridge doesn't have it" if topic is None else problem(topic)
        if why is None:
            # The definition's encoding, not the messages' ("cdr"): it picks
            # PlotJuggler's parser. Checked with 3.17.2.
            schemas[name] = {"name": topic.message_type, "encoding": topic.schema_encoding,
                             "definition": topic.schema_data}
        else:
            failures.append({"topic": str(name), "reason": why})
    if failures and not schemas:
        message = "; ".join(f"{f['topic']}: {f['reason']}" for f in failures)
        return reply(command, "error", message=message), []
    return reply(command, schemas=schemas, failures=failures), list(schemas)


class ForwardClock:
    """Message times for one connection, that never go back.

    PlotJuggler keeps the last few seconds before the newest time it has
    seen. When a bag loops or is played again from an earlier point, its
    times would all be older than that, and the plot would stand still. So
    time runs on from where it was.
    """

    def __init__(self) -> None:
        self._last: int | None = None
        self._shift = 0

    def __call__(self, timestamp_ns: int) -> int:
        if self._last is not None and timestamp_ns + self._shift < self._last:
            self._shift = self._last - timestamp_ns
        self._last = timestamp_ns + self._shift
        return self._last


def data_frames(messages: Iterable[tuple[str, int, bytes]]) -> Iterable[bytes]:
    """``(topic, time in ns, CDR bytes)`` as binary frames, in order."""
    parts: list[bytes] = []
    size = count = 0
    for topic, timestamp_ns, cdr in messages:
        name = topic.encode()
        part = struct.pack("<H", len(name)) + name + struct.pack("<QI", timestamp_ns, len(cdr)) + cdr
        if count and size + len(part) > MAX_FRAME_BYTES:
            yield _frame(parts, count, size)
            parts, size, count = [], 0, 0
        parts.append(part)
        size += len(part)
        count += 1
    if count:
        yield _frame(parts, count, size)


def _frame(parts: list[bytes], count: int, size: int) -> bytes:
    return _HEADER.pack(_MAGIC, count, size, 0) + _compressor.compress(b"".join(parts))
