"""Read topics, metadata and messages from any supported bag, without ROS.

MCAP is read directly. A ROS 1 ``.bag`` or ROS 2 ``.db3`` recording is
converted to MCAP first (:mod:`resurrector.ingest.convert`). ROS 1 topics in
an MCAP file come out of here in their ROS 2 form, name, definition and bytes
(:mod:`resurrector.ingest.ros1msg`), so nothing downstream has two cases.
"""

from __future__ import annotations

import errno
import math
import os
import re
import shlex
import struct
import threading
import zlib
from array import array
from collections import Counter, OrderedDict
from contextlib import closing, contextmanager, nullcontext, suppress
from contextvars import ContextVar
from copy import copy
from dataclasses import dataclass, field, replace
from functools import lru_cache, partial
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable, Iterable, Iterator, Mapping, NamedTuple, TypeVar
from weakref import WeakSet

import numpy as np

from mcap.exceptions import McapError
from mcap.reader import make_reader
from mcap.records import Channel, Chunk, Message as McapMessage, Schema
from mcap.stream_reader import StreamReader

from resurrector.core.bag_text import short_repr
from resurrector.core.exceptions import (
    BagNotFoundError, DamagedBagError, DecodeFailedError, ImpossibleTimeError, NotABagError, UndecodableTopic,
    UnreadableBagError, bag_problem,
)
from resurrector.core.invocation import command_line
from resurrector.core.part import bag_here, naming, part_logger
from resurrector.core.paths import user_path
from resurrector.ingest import custom_decoders, fast_mcap, ros1msg
from resurrector.ingest.custom_decoders import load_decoders  # noqa: F401  (re-exported)
from resurrector.ingest.images import decode_compressed, decode_raw
from resurrector.ingest.latched import LATCHED_QOS, LatchedMessages, is_latched
from resurrector.ingest.pace import RUN_MESSAGES, RUNS, TOGETHER_NS, fast_runs
from resurrector.ingest.ros2msg import (
    CDRDecodeError, FIELD_LESS_MAX, UnsupportedSchema, compile_decoder, compile_row_decoder, normalize_type_name,
    ROW_LIST_MAX, parse_definitions, payload_column, row_list_max, split_definitions,
)
from resurrector.ingest.standard_msgs import STANDARD_TYPES

logger = part_logger("resurrector.ingest.parser")

_T = TypeVar("_T")


@dataclass
class TopicInfo:
    """Metadata about a topic in a bag file."""
    name: str
    message_type: str
    message_count: int
    frequency_hz: float | None = None
    schema_encoding: str = ""
    schema_data: str = ""
    first_time_ns: int | None = None  # None when only a full read would tell
    last_time_ns: int | None = None
    message_encoding: str = "cdr"
    # The channel's own metadata: rosbag2 keeps the publishers' QoS in
    # "offered_qos_profiles", which `ros2 bag play` publishes with.
    channel_metadata: dict[str, str] = field(default_factory=dict)
    # The other (type, definition) pairs the topic was recorded with, on
    # channels of their own.
    also_recorded_as: list[tuple[str, str]] = field(default_factory=list)

    @property
    def definitions(self) -> set[tuple[str, str]]:
        """Every (type, definition) of the topic: one, unless two publishers disagree."""
        return {(self.message_type, self.schema_data), *self.also_recorded_as}

    @property
    def types(self) -> str:
        """The type; with commas when the topic was recorded with more than one."""
        return ", ".join(sorted({name for name, _ in self.definitions}))

    __repr__ = short_repr


@dataclass
class BagMetadata:
    """Metadata about an entire bag file."""
    path: Path
    format: str  # "mcap", "ros1bag", "ros2db3"
    duration_sec: float
    start_time_ns: int
    end_time_ns: int
    message_count: int
    topics: list[TopicInfo] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)

    __repr__ = short_repr

    @property
    def start_time_sec(self) -> float:
        return self.start_time_ns / 1e9

    @property
    def end_time_sec(self) -> float:
        return self.end_time_ns / 1e9


@dataclass
class Message:
    """A single deserialized message from a bag."""
    topic: str
    timestamp_ns: int
    data: dict[str, Any]
    raw_data: bytes | None = None
    sequence: int = 0
    publish_time_ns: int | None = None  # when the publisher sent it; None where that isn't known

    __repr__ = short_repr

    @property
    def timestamp_sec(self) -> float:
        return self.timestamp_ns / 1e9


_METADATA_DECODERS: set = set()  # filled with the built-in metadata-only decoders
_BUILTIN_DECODERS: set = set()   # and with every built-in one
_SUMMARIES: "OrderedDict[tuple, Any]" = OrderedDict()
_KEPT: "OrderedDict[tuple, fast_mcap.Kept]" = OrderedDict()
_SUMMARIES_LOCK = threading.Lock()
_SUMMARIES_MAX = 2
_KEPT_MAX = 256  # a few numbers each, and reading a file without an index again takes seconds


@dataclass
class _Ros1Channel(Channel):
    """A ROS 1 channel, whose schema :func:`_ros1_to_ros2` has rewritten."""
    to_cdr: "ros1msg.Transcoder | None" = None  # makes a payload the CDR the schema describes


def _summary(f, reader):
    """``reader.get_summary()`` with ROS 1 topics in their ROS 2 form,
    cached for the last couple of files.

    Iterating topic by topic opens the file once per topic, and a summary
    with thousands of chunk indexes takes tens of milliseconds to parse
    each time. Keyed on size, times and inode, so a rewritten file is
    read again. Raises :class:`UnreadableBagError` for a file that isn't
    an MCAP, was cut off, or has no index or a damaged one.
    """
    key = _file_key(f)
    with _SUMMARIES_LOCK:
        hit = _SUMMARIES.get(key)
        if hit is not None:
            _SUMMARIES.move_to_end(key)
            fast_mcap.say_wrong(f, hit)
            return hit
        kept = _KEPT.setdefault(key, fast_mcap.Kept())
        while len(_KEPT) > _KEPT_MAX:
            _KEPT.popitem(last=False)
    with _unreadable(f):
        summary = reader.get_summary()
        if summary is not None:
            summary.kept = kept
            intact = _summary_intact(f)
            if intact is False:
                raise ValueError("the index doesn't match its checksum")
            summary.unchecked = intact is None
            if not summary.unchecked:
                fast_mcap.fill_in_times(f, summary)
            elif not fast_mcap.index_holds_up(f, summary):
                raise ValueError("the index lists data the file doesn't have")
    if summary is None:
        raise UnreadableBagError(f.name, ValueError("it has no index"))
    if (summary.statistics.channel_count > len(summary.channels) if summary.statistics else
            any(not ci.message_index_offsets.keys() <= summary.channels.keys() for ci in summary.chunk_indexes)
            or not summary.channels and fast_mcap.has_messages(f, summary)):
        raise UnreadableBagError(f.name, ValueError("its index leaves out its topics"), (
            "its index leaves out its topics (it was recorded with the noRepeatedChannels storage "
            "option). The mcap command-line tool (https://mcap.dev/guides/cli) can write a copy "
            f"with a full index: mcap recover {shlex.quote(f.name)} -o fixed.mcap"
        ))
    if summary.statistics and any(n and cid not in summary.channels
                                  for cid, n in summary.statistics.channel_message_counts.items()):
        raise UnreadableBagError(f.name, ValueError("its index counts messages of a topic it doesn't list"))
    add_schemas(f, summary)
    summary.own = dict(summary.channels), dict(summary.schemas)
    _ros1_to_ros2(summary)
    fast_mcap.use_kept(summary)
    fast_mcap.say_wrong(f, summary)
    with _SUMMARIES_LOCK:
        _SUMMARIES[key] = summary
        while len(_SUMMARIES) > _SUMMARIES_MAX:
            _SUMMARIES.popitem(last=False)
    return summary


def own_summary(f, reader):
    """:func:`_summary` with the channels and schemas as they are in the file, for a copy of it."""
    summary = copy(_summary(f, reader))
    summary.channels, summary.schemas = summary.own
    return summary


_FOOTER = struct.Struct("<BQQQI8s")  # opcode, length, summary start, summary offsets, CRC, magic


def _summary_intact(f) -> bool | None:
    """Whether the index matches the CRC in the file's footer (None if it stores none)."""
    end = f.seek(-_FOOTER.size, os.SEEK_END)
    footer = f.read(_FOOTER.size)
    _, _, start, _, crc, _ = _FOOTER.unpack(footer)
    if not crc or not start:
        return None
    f.seek(start)
    # The CRC covers the footer too, up to the CRC itself.
    return zlib.crc32(footer[:-12], zlib.crc32(f.read(end - start))) == crc


@dataclass
class _LostChannel(Channel):
    """A channel whose message definition was in a part of the file that is damaged."""
    lost: str = ""  # where, and what is wrong there


def add_schemas(f, summary) -> None:
    """Add the message definitions the index leaves out, as with the noRepeatedSchemas
    storage option: they are among the messages, each before the first that uses it.

    Most recorders write one right before that message, and some all of them at
    the start, so those chunks are read first and seldom any other. A chunk that
    is damaged gives none: a changed definition would decode every message of
    its topic wrongly. The channels left without one become :class:`_LostChannel`.

    A lost one costs no read of the whole file: past the first chunk that reads
    and has a message of the channel (the second of those the index lists, should
    its definition be repeated) there's nothing to look for. Only one that was
    written long before the first message takes a read of all that lies between."""
    counts = summary.statistics.channel_message_counts if summary.statistics else None
    needed = {ch.id: ch.schema_id for ch in summary.channels.values()
              if ch.schema_id and ch.schema_id not in summary.schemas and (counts is None or counts.get(ch.id))}
    if not needed:
        return
    chunks = {ci.chunk_start_offset: ci for ci in sorted(summary.every_chunk, key=lambda ci: ci.chunk_start_offset)}
    first: dict[int, int] = {}  # where in the file each channel's first message is
    enough: dict[int, int] = {}  # and up to where to look for its definition
    for at, ci in chunks.items():
        for cid in needed.keys() & ci.message_index_offsets.keys():
            if first.setdefault(cid, at) == enough.get(cid, at):
                enough[cid] = at
    broken: list[tuple[int, DamagedBagError]] = []  # what doesn't read, and where in the file it is

    def take(record, here: int, size_in_index: int) -> None:
        if isinstance(record, Chunk):
            schemas, channels = fast_mcap.schemas_and_channels(fast_mcap.checked_records(
                record.compression, record.data, record.uncompressed_size, record.uncompressed_crc, size_in_index,
            ), other_types=bool(record.uncompressed_crc))
        else:
            schemas = [record] if isinstance(record, Schema) else []
            channels = {record.channel_id} if isinstance(record, McapMessage) else set()
        for schema in schemas:
            summary.schemas.setdefault(schema.id, schema)
        for cid in channels & needed.keys():
            first[cid] = min(first.get(cid, here), here)
            enough.setdefault(cid, here)

    def last_place() -> float:
        """Up to where in the file to look for the definitions that are still missing."""
        places: dict[int, float] = {}
        for cid, schema_id in needed.items():
            if schema_id not in summary.schemas:
                places[schema_id] = min(places.get(schema_id, math.inf), enough.get(cid, math.inf))
        return max(places.values(), default=-1)

    def doesnt_read(e: Exception, here: int, start: int, end: int) -> None:
        why = e if isinstance(e, fast_mcap._Unreadable) else ValueError(
            f"it can't be read: {e.strerror}" if isinstance(e, OSError) else "its bytes don't parse")
        broken.append((here, fast_mcap.damaged(f.name, summary, why, start, end)))
        for cid in [cid for cid, at in enough.items() if at == here]:  # the next one may have it
            enough[cid] = next((at for at, ci in chunks.items() if at > here and cid in ci.message_index_offsets), here)

    until, known = last_place(), (len(enough), len(summary.schemas), 0)
    for at in dict.fromkeys([*list(chunks)[:1], *sorted(first.values()), *chunks]) or [0]:
        if at > until:
            continue
        ci = chunks.get(at)  # None: there is no index, and this goes through all of the file
        whole = ci or summary.statistics
        here, start, end = at, whole.message_start_time if whole else 0, whole.message_end_time if whole else 0
        try:
            f.seek(at)
            for record in StreamReader(f, skip_magic=at > 0, emit_chunks=True, record_size_limit=None).records:
                here = at or f.tell()
                if ci is not None and not isinstance(record, Chunk):
                    raise fast_mcap._Unreadable("the index points at something else")
                times = ci or (record if isinstance(record, Chunk) else None)
                try:
                    take(record, here, times.uncompressed_size if times else 0)
                except Exception as e:  # what follows this chunk may read
                    doesnt_read(e, here, times.message_start_time, times.message_end_time)
                if known != (known := (len(enough), len(summary.schemas), len(broken))):
                    until = last_place()
                if ci is not None or here >= until:
                    break
                start = max(start, times.message_end_time if times else 0)
        except Exception as e:
            doesnt_read(e, here, start, max(start, end))
    for cid, schema_id in needed.items():
        # It was written before the channel's first message.
        lost = [e for at, e in broken if at <= first.get(cid, at)]
        if schema_id not in summary.schemas and lost:
            e = lost[0].together_with(lost[1:])
            part = "one of the damaged parts" if e.parts[1:] else "a damaged part"
            summary.channels[cid] = _LostChannel(**vars(summary.channels[cid]), lost=(
                f"its definition was in {part} of the bag, {e.where}: {'; '.join(e.reasons)}"))


def _ros1_to_ros2(summary) -> None:
    """Rewrite the summary's ROS 1 channels and schemas to what
    :meth:`MCAPParser.read_messages` yields for them: ``sensor_msgs/Imu`` is
    ``sensor_msgs/msg/Imu``, with a ``ros2msg`` definition, and a latched
    topic has the QoS for that. One whose definition can't be used stays as
    it is, without a ``to_cdr``."""
    schemas = {}
    for cid, channel in summary.channels.items():
        if channel.message_encoding != "ros1" or isinstance(channel, _LostChannel):
            continue
        schema = summary.schemas.get(channel.schema_id)
        to_cdr = None
        if schema is not None and schema.encoding == "ros1msg":
            try:
                name, definition, to_cdr = ros1msg.to_ros2(schema.name, schema.data)
            except UnsupportedSchema:
                pass
            else:
                schemas[schema.id] = replace(schema, name=name, encoding="ros2msg", data=definition)
        summary.channels[cid] = _Ros1Channel(**vars(channel), to_cdr=to_cdr)
        if to_cdr is not None and channel.metadata.get("latching") == "1":
            summary.channels[cid].metadata = {**channel.metadata, "offered_qos_profiles": LATCHED_QOS}
    summary.schemas.update(schemas)


@contextmanager
def _unreadable(f):
    """The mcap reader's errors for bytes that aren't a whole MCAP file, as
    one :class:`UnreadableBagError`."""
    try:
        yield
    except UnreadableBagError:
        raise
    except (McapError, struct.error, ValueError, OverflowError, MemoryError) as e:
        raise UnreadableBagError(f.name, e) from e  # a damaged length asks for any amount
    except OSError as e:
        # The reader seeks back from the end, past the start of a tiny file.
        if e.errno != errno.EINVAL:
            raise
        raise UnreadableBagError(f.name, e) from e


def _reader(f):
    with _unreadable(f):
        return make_reader(f, validate_crcs=True)


def _unknown_channel(f, summary, log_time: int) -> UnreadableBagError:
    return fast_mcap.damaged(
        f.name, summary, ValueError(fast_mcap.NO_CHANNEL), log_time, log_time)


def _rate_hz(count: int, span_sec: float) -> float | None:
    """Average rate of ``count`` messages, the first and last ``span_sec`` apart."""
    if count < 2 or span_sec <= 0:
        return None
    # Nine digits: 200.0, not 200.00000000000003, and still 33.3333 where a limit is 33.333.
    return float(f"{(count - 1) / span_sec:.9g}")


def _file_key(f) -> tuple:
    st = os.fstat(f.fileno())
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


class _Windows:
    """The messages of one topic that lie in its windows, as (times, sizes) of each: ``by_time``
    and ``by_count`` give what :func:`fast_mcap.timing_in_windows` and
    :func:`fast_mcap.timing_by_count` read from an index, for a file without one."""

    def __init__(self, windows: list[tuple[int, int]], ranges: list[tuple[int, int]]) -> None:
        self.windows, self.ranges, self.n = windows, ranges, 0
        self.times, self.sizes = array("q"), array("q")
        self.by_time = [fast_mcap.Timing(_MOST // len(windows)) for _ in windows]
        self.by_count = [fast_mcap.Timing(last - first) for first, last in ranges]

    def add(self, time: int, size: int) -> None:
        self.times.append(time)
        self.sizes.append(size)
        if len(self.times) == 4096:
            self.sort_in()

    def sort_in(self) -> None:
        t, size = np.array(self.times, np.int64), np.array(self.sizes, np.int64)
        del self.times[:], self.sizes[:]
        for timing, (lo, hi) in zip(self.by_time, self.windows):
            if timing.n < _MOST and len(at := np.flatnonzero((t >= lo) & (t <= hi))):
                timing.add(t[at], size[at])
        for timing, (first, last) in zip(self.by_count, self.ranges):
            if first < self.n + len(t) and last > self.n:
                part = slice(max(0, first - self.n), last - self.n)
                timing.add(t[part], size[part])
        self.n += len(t)


# How many messages at most a sample is made of, read from one window or taken from it:
# a burst in one of several isn't how the topic sends.
_MOST, _MOST_OF_SEVERAL = RUNS * RUN_MESSAGES, 8 * RUN_MESSAGES
# Times that step back by less are messages stored slightly out of order.
_STEP_NS = 100_000_000


def _windows(topics: Iterable[TopicInfo]) -> tuple[dict, dict]:
    """For each topic with more than EXACT_MESSAGES: the spans of time to look at, and the
    numbers of the messages to look at if it is silent for most of that."""
    from resurrector.ingest.health_check import EXACT_MESSAGES

    windows, ranges = {}, {}
    for topic in topics:
        n, first, last = topic.message_count, topic.first_time_ns, topic.last_time_ns
        if n <= EXACT_MESSAGES or first is None:
            continue
        first = max(1, first)  # 0: the recorder had no clock yet
        if n <= _MOST or last <= first:
            # A stopped clock can put the whole topic at one time.
            windows[topic.name], ranges[topic.name] = [(first, last)], [(0, min(n, _MOST))]
            continue
        width = (last - first) * RUN_MESSAGES // n
        starts = [first + k * (last - width - first) // (RUNS - 1) for k in range(RUNS)]
        numbers = [k * (n - RUN_MESSAGES) // (RUNS - 1) for k in range(RUNS)]
        windows[topic.name] = [(at, at + width) for at in starts]
        ranges[topic.name] = [(i, i + RUN_MESSAGES) for i in numbers]
    return windows, ranges


def _enough(parts: list[tuple[np.ndarray, np.ndarray]]) -> bool:
    """Whether these windows say how the topic sends: not if it was silent for three quarters of them."""
    return sum(min(len(t), RUN_MESSAGES) for t, _ in parts) >= RUNS * RUN_MESSAGES / 4


# One publisher's entry in rosbag2's list of them, which is YAML.
_PROFILE = re.compile(r"^\s*-?\s*history:", re.MULTILINE)


def _runs_of(parts: list[tuple[np.ndarray, np.ndarray]]) -> tuple[list[np.ndarray], np.ndarray]:
    """The intervals in each (times, sizes), whose messages are in the order they were written,
    and all the sizes that are known. Where the times step back, by a clock that was set or because the topic
    is stored in pieces, one run ends and another begins."""
    runs, most = [], _MOST if len(parts) == 1 else _MOST_OF_SEVERAL
    for t, _ in parts:
        t = t[:most]
        for piece in np.split(t, np.flatnonzero(np.diff(t) < -_STEP_NS) + 1):
            if len(piece) > 1:
                runs.append(np.diff(np.sort(piece)))
    sizes = np.concatenate([np.zeros(0, np.int64), *(size[:most] for _, size in parts)])
    return runs, sizes[sizes >= 0]


def _joined(runs: list[np.ndarray]) -> np.ndarray:
    return np.concatenate([np.zeros(0, dtype=np.int64), *runs])


class MCAPParser:
    """Parser for MCAP format files (ROS2 default)."""

    def __init__(self, path: str | Path):
        self.path = user_path(path)
        if not self.path.exists():
            raise BagNotFoundError(self.path, "MCAP file")
        self._bodies: dict[str, str] | None = None
        self._topics: dict[str, TopicInfo] | None = None

    def _bag_bodies(self) -> dict[str, str]:
        """``{"pkg/Type": fields}`` from every ``ros2msg`` definition the bag
        embeds: what definitions loaded with :func:`load_decoders` borrow
        the types they use from. Read on first use, only when one is needed."""
        if self._bodies is None:
            with open(self.path, "rb") as f:
                summary = _summary(f, _reader(f))
            self._bodies = custom_decoders.bodies_from_schemas(
                summary.schemas.values() if summary else ()
            )
        return self._bodies

    def undecodable_topics(self, topics: list[str] | None = None) -> list[UndecodableTopic]:
        """Topics (of ``topics``, default all) whose message type has no
        decoder: no registered one, no usable embedded definition, and
        nothing loaded with :func:`load_decoders`. Reads only the summary,
        and one message's size where a definition lists no fields."""
        with open(self.path, "rb") as f:
            summary = _summary(f, _reader(f))
        if summary is None:
            return []
        wanted = None if topics is None else {topics} if isinstance(topics, str) else set(topics)
        found: dict[str, UndecodableTopic] = {}
        for channel in summary.channels.values():
            if wanted is not None and channel.topic not in wanted:
                continue
            if channel.topic in found:
                continue
            schema = summary.schemas.get(channel.schema_id) if channel.schema_id else None
            msg_type = schema.name if schema else "unknown"
            decoder, _, reason = _choose_decoder(msg_type, schema, self._bag_bodies, channel)
            if not getattr(decoder, "has_fields", True):
                _, _, reason = _choose_decoder(
                    msg_type, schema, self._bag_bodies, channel, self._first_size(channel.topic))
            if reason is not None:
                found[channel.topic] = UndecodableTopic(
                    channel.topic, msg_type, reason, _loadable(channel, schema), isinstance(channel, _LostChannel))
        return [found[t] for t in sorted(found)]

    def _first_size(self, topic: str) -> int | None:
        """The payload size of the topic's first message, if there is one."""
        try:
            return next((size for _, _, size in self.iter_sizes([topic])), None)
        except UnreadableBagError:
            return None  # reading the messages will say what's wrong

    def get_metadata(self) -> BagMetadata:
        """Read bag metadata without loading messages."""
        with open(self.path, "rb") as f:
            reader = _reader(f)
            summary = _summary(f, reader)

            seen = self._channel_stats(f, summary)
            start_time, end_time = fast_mcap.recording(summary)
            stats = summary.statistics
            total_count = stats.message_count if stats else sum(n for n, _, _ in seen.values())
            duration_sec = max(end_time - start_time, 0) / 1e9

            # One entry per topic: a merged file can hold a topic on several channels.
            schemas_by_id = {s.id: s for s in summary.schemas.values()}
            channels: dict[str, list] = {}
            for channel in summary.channels.values():
                channels.setdefault(channel.topic, []).append(channel)
            topics: list[TopicInfo] = []
            for name in sorted(channels):
                # A channel without messages says nothing about the ones there are.
                recorded = [c for c in channels[name] if c.id in seen] or channels[name]
                mine = [seen[c.id] for c in recorded if c.id in seen]
                msg_count = sum(n for n, _, _ in mine)
                times = [t for _, *span in mine for t in span if t is not None]
                first, last = (min(times), max(times)) if times else (None, None)
                schema = schemas_by_id.get(recorded[0].schema_id)
                kinds = dict.fromkeys(
                    (s.name, s.data.decode("utf-8", errors="replace")) if s else ("unknown", "")
                    for s in (schemas_by_id.get(c.schema_id) for c in recorded))
                (message_type, definition), *others = kinds
                topics.append(TopicInfo(
                    name=name,
                    message_type=message_type,
                    message_count=msg_count,
                    frequency_hz=_rate_hz(msg_count, (last - first) / 1e9) if times else None,
                    schema_encoding=schema.encoding if schema else "",
                    schema_data=definition,
                    first_time_ns=first,
                    last_time_ns=last,
                    message_encoding="cdr" if _to_cdr(recorded[0]) else recorded[0].message_encoding,
                    channel_metadata=dict(recorded[0].metadata),
                    also_recorded_as=others,
                ))

            # Read MCAP-level metadata
            extra_metadata: dict[str, Any] = {}
            # metadata_indexes contains index records; reading full metadata
            # requires iterating messages, so we skip for summary-only reads

            return BagMetadata(
                path=self.path,
                format="mcap",
                duration_sec=duration_sec,
                start_time_ns=start_time,
                end_time_ns=end_time,
                message_count=total_count,
                topics=topics,
                metadata=extra_metadata,
            )

    def _channel_stats(self, f, summary) -> dict[int, tuple[int, int | None, int | None]]:
        """``{channel_id: (message count, first log time, last log time)}`` for
        every channel with messages. Counts come from the file's statistics
        and times from its message indexes, a few small reads; a file
        without one of the two (they're optional) is read through once. Times
        are None for a channel whose messages are all in a damaged part."""
        kept = fast_mcap.kept(summary)
        if kept.stats is not None:
            return kept.stats
        out: dict[int, tuple[int, int | None, int | None]] = {}
        if summary.statistics:
            counts = {cid: n for cid, n in summary.statistics.channel_message_counts.items() if n}
            times = fast_mcap.channel_times(f, summary)
            if not counts.keys() <= times.keys():
                times = {cid: span for cid, (_, *span) in fast_mcap.times_by_reading(f, summary)[0].items()}
            out = {cid: (n, *times.get(cid, (None, None))) for cid, n in counts.items()}
        else:
            out, whole = fast_mcap.times_by_reading(f, summary)
            if not whole and not out:  # nothing reads: this says why
                self._count_into(out)
            elif not whole:
                fast_mcap.say(f, "is damaged in part, and has no count of its messages. The counts here are of those that read: "
                              f"`{command_line('health', self.path)}` tells which part it is.", "counts")
        kept.stats = out
        return out

    def _count_into(self, out: dict[int, tuple[int, int, int]]) -> None:
        """Add ``{channel_id: (count, first, last)}`` of every message to ``out``."""
        for channel, _, t, *_ in self._raw(None, None, None, lambda ch, sc: 0):
            n, first, last = out.get(channel.id, (0, t, t))
            out[channel.id] = (n + 1, min(first, t), max(last, t))

    def _raw(
        self,
        topics: list[str] | None,
        start_time_ns: int | None,
        end_time_ns: int | None,
        prefix_for: Callable[[Any, Any], int | None] | None = None,
    ) -> Iterator[tuple[Any, Any, int, int, bytes, int, int, int]]:
        """``(channel, schema, log_time, sequence, data, size, data_offset, publish_time)``
        per message, in log-time order.

        ``prefix_for(channel, schema)`` may name how many payload bytes a
        channel's caller needs; the reader then may cut ``data`` to
        that (``size`` stays the full length, ``data_offset`` is where the
        payload starts in the file, -1 if it can't be re-read from there).
        """
        if isinstance(topics, str):
            topics = [topics]
        with open(self.path, "rb") as f:
            summary = _summary(f, _reader(f))
            schemas = summary.schemas
            info = {
                cid: (ch, schemas.get(ch.schema_id) if ch.schema_id else None)
                for cid, ch in summary.channels.items()
            }
            prefix = None
            if prefix_for is not None:
                prefix = {cid: n for cid, (ch, sc) in info.items()
                          if (n := prefix_for(ch, sc)) is not None}
            try:
                for m in fast_mcap.iter_raw(
                    f, summary, _channel_ids(summary, topics), start_time_ns, end_time_ns,
                    prefix or None,
                ):
                    channel, schema = info[m.channel_id]
                    yield channel, schema, m.log_time, m.sequence, m.data, m.size, m.data_offset, m.publish_time
            except KeyError:
                raise _unknown_channel(f, summary, m.log_time) from None

    def read_messages(
        self,
        topics: list[str] | None = None,
        start_time_ns: int | None = None,
        end_time_ns: int | None = None,
    ) -> Iterator[Message]:
        """Read messages from the bag, optionally filtered.

        Yields raw Message objects with CDR-encoded data in raw_data
        and a best-effort parsed dict in data, in log-time order. A ROS 1
        message's raw_data is its CDR form too, not the bytes in the file.

        Each topic's decoder is picked once: a registered decoder
        (built-in or :func:`register_decoder`) if there is one, else one
        compiled from the definition the bag embeds for that type
        (:mod:`resurrector.ingest.ros2msg`), else one compiled from
        definitions loaded with :func:`load_decoders`. A type with none
        of these comes back as an ``_unparsed`` placeholder, raw bytes
        included; :meth:`undecodable_topics` lists those topics up front.
        """
        return self._decoded(self._raw(topics, start_time_ns, end_time_ns))

    def _decoded(self, raw: Iterable[tuple]) -> Iterator[Message]:
        """What :meth:`_raw` yields, as :class:`Message` objects."""
        warned: set[str] = set()
        failures = _FailureLog()
        decoders: dict[int, tuple[str, DecoderFn | None, str | None, ros1msg.Transcoder | None]] = {}
        try:
            for channel, schema, log_time, sequence, data, _, _, publish_time in raw:
                entry = decoders.get(channel.id)
                if entry is None:
                    msg_type = schema.name if schema else "unknown"
                    decoder, _, reason = _choose_decoder(
                        msg_type, schema, self._bag_bodies, channel, len(data))
                    entry = decoders[channel.id] = (msg_type, decoder, reason, _to_cdr(channel))
                msg_type, decoder, reason, to_cdr = entry
                if to_cdr is not None:
                    try:
                        data = to_cdr(data)
                    except CDRDecodeError as exc:
                        yield Message(topic=channel.topic, timestamp_ns=log_time, sequence=sequence,
                                      publish_time_ns=publish_time,
                                      data=_decode_failure(msg_type, data, exc, failures))
                        continue
                parsed = _decode_with(decoder, msg_type, data, failures)
                if parsed.get("_unparsed") and (kind := msg_type if schema else channel.topic) not in warned:
                    _warn_unparsed(channel.topic, msg_type, reason, _loadable(channel, schema))
                    warned.add(kind)
                yield Message(topic=channel.topic, timestamp_ns=log_time, data=parsed,
                              raw_data=data, sequence=sequence, publish_time_ns=publish_time)
        finally:
            failures.close()

    def latched_raw(self, before_ns: int, topics: list[str] | None = None) -> list[tuple]:
        """The messages from before ``before_ns`` that latched topics still
        offer then, oldest first, as :meth:`_raw` yields them."""
        with open(self.path, "rb") as f:
            channels = _summary(f, _reader(f)).channels.values()
        ids = {c.id for c in channels if (topics is None or c.topic in topics) and is_latched(c.topic, c.metadata)}
        if not ids:
            return []

        def decoded() -> dict[str, Any]:
            with peeking():
                [message] = self._decoded([raw])
            return message.data

        latched = LatchedMessages()
        try:
            for raw in self._raw(sorted({c.topic for c in channels if c.id in ids}), None, before_ns):
                channel = raw[0]
                if channel.id in ids:
                    latched.add(channel.topic, channel.id, raw, decoded)
        except DamagedBagError as e:
            logger.warning("The first messages of latched topics may be missing or old: %s", bag_problem(e))
        return latched.messages()

    def latched_at(self, time_ns: int, topics: list[str] | None = None) -> list[Message]:
        """What a subscriber that starts at ``time_ns`` is handed first: the
        messages latched topics published before and still offer. Timed at
        ``time_ns``; ``publish_time_ns`` stays the original."""
        return [replace(m, timestamp_ns=time_ns) for m in self._decoded(self.latched_raw(time_ns, topics))]

    def has_checksums(self) -> bool:
        """Whether the file stores a checksum of each chunk. Without them (rosbag2
        writes none by default) a changed byte can't be told from a real value."""
        with open(self.path, "rb") as f:
            return fast_mcap.has_checksums(f, _summary(f, _reader(f)))

    def file_faults(self) -> tuple[str, str]:
        """What was found wrong with the file though its messages read, so far: its times, and
        a part that can't be found. Each a sentence that begins after the file's name, or ""."""
        with open(self.path, "rb") as f:
            summary = _summary(f, _reader(f))
        return fast_mcap.wrong_times(summary), fast_mcap.kept(summary).lost

    def iter_raw(
        self,
        topics: list[str] | None = None,
        start_time_ns: int | None = None,
        end_time_ns: int | None = None,
    ) -> Iterator[tuple[str, int, bytes]]:
        """Yield ``(topic, log_time_ns, message_bytes)`` without decoding anything.

        Same messages and order as :meth:`read_messages`. The bytes are the
        file's own: CDR, or ROS 1's serialization on a ROS 1 topic.
        """
        for channel, _schema, log_time, _seq, data, *_ in self._raw(
            topics, start_time_ns, end_time_ns,
        ):
            yield channel.topic, log_time, data

    def iter_sizes(
        self,
        topics: list[str] | None = None,
        start_time_ns: int | None = None,
        end_time_ns: int | None = None,
    ) -> Iterator[tuple[str, int, int]]:
        """Yield ``(topic, log_time_ns, payload_size)``, reading as little as possible.

        For density and frame times, which need nothing else: in an
        indexed, uncompressed file only each message's record header is
        read, so a bag of camera frames costs a fraction of its size.
        """
        for channel, _schema, log_time, _seq, _data, size, *_ in self._raw(
            topics, start_time_ns, end_time_ns, prefix_for=lambda ch, sc: 0,
        ):
            yield channel.topic, log_time, size

    def iter_timing(
        self, start_time_ns: int | None = None, end_time_ns: int | None = None,
    ) -> Iterator[tuple[str, int, int, int | None]]:
        """Yield ``(topic, log_time_ns, payload_size, header_stamp_ns)`` in file order.

        For the health checks: like :meth:`iter_sizes`, but in the order the
        messages were written, so a log time that steps back is visible, and
        with ``header.stamp`` for the types that start with a
        ``std_msgs/Header`` (read from the first 12 payload bytes). The stamp
        is None for other types, for types the bag has no ``ros2msg``
        definition of, and on a topic with several channels (each publisher
        has its own clock); 0 when the message left it unset.
        """
        with open(self.path, "rb") as f:
            summary = _summary(f, _reader(f))
            per_topic = Counter(ch.topic for ch in summary.channels.values())
            stamp: dict[int, Callable[[bytes], int] | None] = {}
            for cid, ch in summary.channels.items():
                read = _ros1_header_stamp_ns if _to_cdr(ch) else _header_stamp_ns
                stamp[cid] = read if (
                    per_topic[ch.topic] == 1 and (ch.message_encoding == "cdr" or _to_cdr(ch))
                    and _starts_with_header(summary.schemas.get(ch.schema_id))) else None
            topics = {cid: ch.topic for cid, ch in summary.channels.items()}
            prefix = {cid: _STAMP_BYTES if s else 0 for cid, s in stamp.items()}
            for log_time, _, cid, _, _, data, size, _ in fast_mcap.iter_file_order(
                f, summary, start_time_ns, end_time_ns, prefix,
            ):
                if cid not in topics:
                    raise _unknown_channel(f, summary, log_time)
                yield topics[cid], log_time, size, stamp[cid](data) if stamp[cid] else None

    def read_through(self, progress: Callable[[int], None] | None = None) -> None:
        """Raise :class:`UnreadableBagError` when a part of the bag doesn't
        read or a log time isn't a real one. A damaged bag's summary looks like
        a good one's, so whoever calls a bag good reads all of it, about a second
        per GB. ``progress`` is called with the count so far, every 100,000
        messages and at the end, and can raise to stop."""
        n = 0
        for n, _ in enumerate(self.iter_timing(), 1):
            if progress is not None and n % 100_000 == 0:
                progress(n)
        if progress is not None:
            progress(n)

    def all_damage(self, found: DamagedBagError, progress: Callable[[int], None] | None = None) -> DamagedBagError:
        """``found``, the part a read stopped at, as the error that names all
        of the bag's damaged parts. It has neither ``before`` nor ``after``
        when no message of the bag reads. ``progress`` is called with the
        count of messages that do, and can raise to stop."""
        if not (found.before or found.after):
            return found
        with open(self.path, "rb") as f:
            parts = fast_mcap.damaged_parts(f, _summary(f, _reader(f)), progress)
        return parts[0].together_with(parts[1:]) if parts else found

    def sampled_timing(
        self, start_time_ns: int | None = None, end_time_ns: int | None = None,
        progress: Callable[[int], None] | None = None, topics: Iterable[TopicInfo] | None = None,
    ) -> dict[str, tuple[list[np.ndarray], np.ndarray]]:
        """``{topic: (runs of intervals in ns, payload sizes)}`` of each topic with more than
        EXACT_MESSAGES: RUNS times about RUN_MESSAGES messages in a row, at times spread evenly
        over its length, from the message index or, if that can't be used, from the messages.
        How the file is cut into chunks makes no difference. ``topics``: what each has in that
        time, if that isn't all of the bag."""
        return dict(self.iter_samples(start_time_ns, end_time_ns, progress, topics))

    def iter_samples(
        self, start_time_ns: int | None = None, end_time_ns: int | None = None,
        progress: Callable[[int], None] | None = None, topics: Iterable[TopicInfo] | None = None,
    ) -> Iterator[tuple[str, tuple[list[np.ndarray], np.ndarray]]]:
        """:meth:`sampled_timing` one topic after the other, for a bag with 1000 of them."""
        windows, ranges = _windows(self._infos().values() if topics is None else topics)
        if not windows:
            return
        found = None
        with open(self.path, "rb") as f:
            summary = _summary(f, _reader(f))
            if fast_mcap.has_message_index(summary):
                with suppress(ValueError, KeyError, struct.error):  # a damaged index: read the messages
                    # The index uses closed windows, but a caller's end is exclusive.
                    # Without slice metadata these windows cover the whole recording.
                    start = max(1, start_time_ns or 1)
                    end = fast_mcap.TIME_LIMIT if end_time_ns is None else end_time_ns
                    if start_time_ns is not None or end_time_ns is not None:
                        windows = {t: [(max(start, a), min(end - 1, b)) for a, b in spans]
                                   for t, spans in windows.items()}
                    by_time = fast_mcap.timing_in_windows(f, summary, windows, _MOST)
                    if silent := {t: ranges[t] for t, parts in by_time.items()
                                  if len(ranges[t]) > 1 and not _enough(parts)}:
                        by_time |= fast_mcap.timing_by_count(
                            f, summary, silent, start, end)
                    found = by_time
        if found is None:
            found = self._timing_by_reading(windows, ranges, start_time_ns, end_time_ns, progress)
        for topic in list(found):
            yield topic, _runs_of(found.pop(topic))

    def interval_runs(self, topic: str) -> list[np.ndarray]:
        """Intervals between messages of ``topic`` over the whole bag, in runs: all of a small
        topic's as one, else RUNS samples (:meth:`iter_samples`). From the message index, or
        without one from the messages. Empty where the times don't read."""
        return self._from_runs(topic, "intervals", list) or []

    def intervals_ns(self, topic: str) -> np.ndarray:
        """:meth:`interval_runs` in one array, for what doesn't mind where a run ends."""
        return _joined(self.interval_runs(topic))

    def _from_runs(self, topic: str, name: str, make: Callable[[list[np.ndarray]], Any]) -> Any:
        """What ``make`` makes of the :meth:`interval_runs` of ``topic``, and of the others that
        cost no more; None without a message. It is kept with the summary as ``name``, for as
        long as the file is the same. The runs of 1000 topics are 16 MB: who needs a number of
        each keeps that."""
        from resurrector.ingest.health_check import EXACT_MESSAGES

        count = self._infos()[topic].message_count
        if not count:
            return None
        with open(self.path, "rb") as f:
            summary = _summary(f, _reader(f))
            kept = summary.__dict__.setdefault(name, {})
            if topic not in kept:
                if count > EXACT_MESSAGES:
                    found = ((t, runs) for t, (runs, _) in self.iter_samples())
                else:
                    found = self._small_intervals(f, summary, topic).items()
                kept.update((t, make(runs)) for t, runs in found)
        return kept.get(topic)

    def _small_intervals(self, f, summary, topic: str) -> dict[str, list[np.ndarray]]:
        """:meth:`interval_runs` of a topic with no more than EXACT_MESSAGES, and of the others that cost no more."""
        from resurrector.ingest.health_check import EXACT_MESSAGES

        small = [t for t, i in self._infos().items() if i.message_count <= EXACT_MESSAGES]
        if fast_mcap.has_message_index(summary):
            with suppress(ValueError, KeyError, struct.error):  # a damaged index: read the messages
                # A read per chunk: the other small topics' times are beside this one's.
                here = small if len(summary.chunk_indexes) <= 4 * EXACT_MESSAGES else [topic]
                return {t: [np.diff(at)] for t, at in fast_mcap.topic_times(f, summary, here).items() if len(at)}
        times: dict[str, array] = {t: array("q") for t in small}
        with suppress(DamagedBagError, ImpossibleTimeError):
            for name, t, _ in self.iter_sizes(small):
                if t:  # 0: the recorder had no clock yet
                    times[name].append(t)
        return {t: [np.diff(np.sort(np.array(at, dtype=np.int64)))] for t, at in times.items() if len(at)}

    def _timing_by_reading(
        self, windows: dict, ranges: dict, start_time_ns: int | None, end_time_ns: int | None,
        progress: Callable[[int], None] | None = None,
    ) -> dict[str, list[tuple[np.ndarray, np.ndarray]]]:
        """The times and sizes for :meth:`iter_samples` in one pass over the messages, for a
        file whose index can't be used. It ends where the bag is damaged."""
        found = {topic: _Windows(windows[topic], ranges[topic]) for topic in windows}
        try:
            for n, (topic, t, size, _) in enumerate(self.iter_timing(start_time_ns, end_time_ns)):
                if t and topic in found:  # 0: the recorder had no clock yet
                    found[topic].add(t, size)
                if progress is not None and n % 100_000 == 0:
                    progress(0)  # only the pass that follows counts, but this one can be stopped too
        except (DamagedBagError, ImpossibleTimeError):
            pass
        out = {}
        for topic, w in found.items():
            w.sort_in()
            by_time, by_count = ([p.arrays() for p in own if p.n] for own in (w.by_time, w.by_count))
            out[topic] = by_time if _enough(by_time) else by_count
        return out

    def publishers(self) -> dict[str, int]:
        """How many nodes published on each topic when the recording began, by the QoS
        profiles stored with it (one per publisher), or by its channels: a ROS 1 bag has one for each."""
        with open(self.path, "rb") as f:
            summary = _summary(f, _reader(f))
            used = self._channel_stats(f, summary)
        nodes: Counter = Counter()
        for cid, ch in summary.channels.items():
            if cid in used:
                nodes[ch.topic] += max(1, len(_PROFILE.findall(ch.metadata.get("offered_qos_profiles", ""))))
        return dict(nodes)

    def usual_interval_ns(self, topic: str) -> float | None:
        """How long ``topic`` usually takes from one send to the next
        (:func:`usual_interval`): what a silence is measured in. None without a rate."""
        rate = self._infos()[topic].frequency_hz
        usual = self._from_runs(topic, "usual_intervals", lambda runs: usual_interval(_joined(runs)))
        return usual or (1e9 / rate if rate else None)

    def _infos(self) -> dict[str, TopicInfo]:
        if self._topics is None:
            self._topics = {t.name: t for t in self.get_metadata().topics}
        return self._topics

    def iter_rows(
        self,
        topics: list[str] | None = None,
        start_time_ns: int | None = None,
        end_time_ns: int | None = None,
        left: "LeftOut | None" = None,
    ) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield ``(topic, row)``: the flat row ``iter_chunks`` builds a frame from.

        ``row`` is ``{"timestamp_ns": t}`` filled by :func:`flatten_into`
        from :meth:`read_messages`' dict. For a type decoded from its
        embedded definition the row is generated directly, without the
        dict, which is most of what makes ``iter_chunks`` fast.

        ``left`` collects what the rows leave out of the messages, for a read
        of one topic.

        A message that doesn't decode is its timestamp alone. Raises
        :class:`~resurrector.core.exceptions.DecodeFailedError` at the end
        when that was every message of a topic.
        """
        warned: set[str] = set()
        failures = _FailureLog()
        left = LeftOut() if left is None else left
        longest, known = left.longest, 0
        makers: dict[int, tuple[Callable[[bytes, int], dict], Callable[[bytes], None]]] = {}
        none_yet: dict[int, tuple[str, str]] = {}  # channels with no decoded message so far
        fd = -1
        try:
            for channel, schema, log_time, _seq, data, size, offset, _ in self._raw(
                topics, start_time_ns, end_time_ns, prefix_for=_row_prefix,
            ):
                maker = makers.get(channel.id)
                if maker is None:
                    maker = makers[channel.id] = _row_maker(
                        channel.topic, schema, warned, failures, left, self._bag_bodies, channel, size,
                    )
                    none_yet[channel.id] = (channel.topic, schema.name if schema else "unknown")
                make, describe = maker
                if cut := size > len(data) and offset >= 0:
                    if fd < 0:
                        fd = os.open(self.path, os.O_RDONLY | getattr(os, "O_BINARY", 0))  # Windows
                    data = _Head(data, fd, offset, size)
                failed = failures.total
                row = make(data, log_time)
                if cut and len(row) == 1:
                    # The metadata didn't fit in the prefix: decode it all.
                    failed = failures.total
                    data = fast_mcap.pread(fd, size, offset)
                    row = make(data, log_time)
                first = none_yet and failures.total == failed and none_yet.pop(channel.id, None)
                if first or len(longest) != known:
                    known = len(longest)
                    describe(data)
                yield channel.topic, row
            for topic, msg_type in none_yet.values():
                raise DecodeFailedError(topic, msg_type, failures.errors[msg_type], self.path)
        finally:
            failures.close()
            if fd >= 0:
                os.close(fd)


class CDRParseError(ValueError):
    """Raised when a CDR-encoded message is truncated or malformed.

    Indicates the message's declared field counts or string lengths exceed
    the actual buffer size — typically from a corrupted recording or
    a mismatched schema.
    """

    def __init__(self, msg_type: str, offset: int, needed: int, available: int, detail: str = ""):
        self.msg_type = msg_type
        self.offset = offset
        self.needed = needed
        self.available = available
        super().__init__(
            f"CDR parse failed for {msg_type} at offset {offset}: "
            f"needed {needed} bytes, buffer has {available}"
            f"{' — ' + detail if detail else ''}"
        )


def _safe_unpack(fmt: str, buf: bytes, offset: int, msg_type: str = "?") -> tuple:
    """struct.unpack_from with explicit bounds checking.

    Raises CDRParseError with actionable context instead of letting
    struct.error propagate with opaque positional details.

    A zero-byte read (e.g. ``<0d`` for an empty array) is always allowed
    even if offset is at end of buffer, matching struct.unpack_from's
    behavior so that empty trailing arrays don't trip the bounds check.
    """
    needed = struct.calcsize(fmt)
    if needed == 0:
        return ()
    if offset + needed > len(buf):
        raise CDRParseError(msg_type, offset, needed, len(buf) - offset)
    return struct.unpack_from(fmt, buf, offset)


def _safe_read_string(buf: bytes, offset: int, msg_type: str = "?") -> tuple[str, int]:
    """Read a length-prefixed CDR string with bounds validation.

    Returns (string, new_offset). Raises CDRParseError if the declared
    string length would read past the buffer.
    """
    (str_len,) = _safe_unpack("<I", buf, offset, msg_type)
    offset += 4
    if offset + str_len > len(buf):
        raise CDRParseError(
            msg_type, offset, str_len, len(buf) - offset,
            detail=f"string length {str_len} exceeds buffer",
        )
    s = buf[offset:offset + str_len].decode("utf-8", errors="replace").rstrip("\x00")
    offset += str_len
    # Align to 4 bytes
    offset = (offset + 3) & ~3
    return s, offset


# ---------------------------------------------------------------------------
# Pluggable decoder registry (v0.6.0 — Sub-feature B.1)
#
# Decoder functions take the full CDR-encoded message bytes (including
# the 4-byte encapsulation header) and return a dict that becomes
# Message.data. Raising any exception indicates parse failure — the
# parser catches it and returns a {_parse_error: True, ...} placeholder
# so one bad message doesn't abort an entire bag scan.
# ---------------------------------------------------------------------------


DecoderFn = Callable[[bytes], dict[str, Any]]

# msg_type → decoder function. Mutated at import time below to seed the
# built-in decoders, and at runtime by register_decoder().
_DECODER_REGISTRY: dict[str, DecoderFn] = {}


def register_decoder(msg_type: str, decoder: DecoderFn) -> None:
    """Register a custom CDR decoder for a ROS 2 message type.

    Types the bag embeds a ``ros2msg`` definition for decode without
    this, and :func:`load_decoders` covers types with ``.msg`` files.
    Register a decoder for a type neither can describe (otherwise APIs
    that read fields raise :class:`UndecodableTopicError` for it), or to
    override the built-in or embedded decoder.

    Args:
        msg_type: Fully-qualified type string, e.g.
            ``"my_pkg/msg/CustomThing"``. Must exactly match what the
            bag's schema reports.
        decoder: Function ``(raw_data: bytes) -> dict``. Receives the
            full CDR-encoded message bytes including the 4-byte CDR
            encapsulation header. Should return a flat or nested dict;
            nested dicts get dot-flattened by ``BagFrame.iter_chunks()``.
            An object that no table has a type for, such as a UUID, is its
            text there.
            Raise any exception to indicate parse failure — the parser
            catches it and surfaces a ``_parse_error`` placeholder.

    Re-registration is allowed and replaces the existing decoder. One in
    a file that ``RESURRECTOR_DECODERS`` names never replaces yours.

    Example::

        from resurrector.ingest.parser import register_decoder
        import struct

        def decode_my_thing(raw):
            buf = raw[4:]  # skip CDR header
            x, y, z = struct.unpack_from('<3d', buf, 0)
            return {'x': x, 'y': y, 'z': z}

        register_decoder('my_pkg/msg/CustomThing', decode_my_thing)
    """
    if not callable(decoder):
        raise TypeError(f"decoder for {msg_type!r} must be callable")
    if not msg_type:
        raise ValueError("msg_type cannot be empty")
    _DECODER_REGISTRY[msg_type] = decoder
    custom_decoders.registered(msg_type)


def registered_decoder(msg_type: str) -> DecoderFn | None:
    """The registered decoder for ``msg_type``, the user's own before a
    built-in one, or None. Every lookup goes through here: it loads the
    Python files in ``RESURRECTOR_DECODERS`` first."""
    custom_decoders.load_env_python()
    return _DECODER_REGISTRY.get(msg_type)


def unregister_decoder(msg_type: str) -> bool:
    """Remove a registered decoder. Returns True if one was present.

    Useful for tests or hot-reload scenarios. Removing a built-in
    decoder is allowed: that type then decodes from the definition the
    bag embeds, or comes back as ``_unparsed`` placeholders if it has
    none, until another decoder is registered.
    """
    custom_decoders.load_env_python()  # or it would come back when a bag is read
    custom_decoders.registered(msg_type)
    return _DECODER_REGISTRY.pop(msg_type, None) is not None


def list_decoders() -> list[str]:
    """Return all message types with a registered decoder, sorted."""
    custom_decoders.load_env_python()
    return sorted(_DECODER_REGISTRY.keys())


def _parse_cdr_message(msg_type: str, data: bytes) -> dict[str, Any]:
    """Dispatch CDR decoding via the decoder registry.

    Built-in decoders (Imu, JointState, Image, LaserScan,
    CompressedImage, TFMessage, PointCloud2, Marker, MarkerArray) are
    registered at module import. Users add their own via
    :func:`register_decoder`. On malformed input, a CDRParseError is
    caught here and surfaced in the returned dict rather than
    propagating up — so one bad message doesn't abort a whole bag scan.
    """
    return _decode_with(registered_decoder(msg_type), msg_type, data)


def _channel_ids(summary, topics: Iterable[str] | None) -> list[int] | None:
    """Channel ids carrying ``topics`` (None means every channel)."""
    if topics is None:
        return None
    wanted = set(topics)
    return [cid for cid, ch in summary.channels.items() if ch.topic in wanted]


def _no_bodies() -> dict[str, str]:
    return {}


def _to_cdr(channel) -> "ros1msg.Transcoder | None":
    """What turns ``channel``'s payloads into CDR; None if they are that already."""
    return getattr(channel, "to_cdr", None)


def _not_cdr(channel, schema) -> str | None:
    """Why ``channel``'s payloads aren't CDR, the one format decoders and
    definitions here read; None if they are."""
    encoding = channel.message_encoding if channel is not None else "cdr"
    if encoding in ("cdr", "") or _to_cdr(channel) is not None:
        return None
    if encoding != "ros1":
        return f"its messages are {encoding}, and Resurrector reads ROS messages"
    if schema is None or schema.encoding != "ros1msg":
        return "it's ROS 1 data, and the bag has no ros1msg definition of it"
    try:
        ros1msg.to_ros2(schema.name, schema.data)
    except UnsupportedSchema as exc:
        return f"its ROS 1 definition can't be decoded ({exc})"
    return "it's ROS 1 data"


def _loadable(channel, schema) -> bool:
    """Whether loading definitions could decode the channel, where nothing does yet."""
    return schema is not None and _not_cdr(channel, schema) is None


def _choose_decoder(
    msg_type: str, schema, bag_bodies: Callable[[], dict[str, str]] = _no_bodies, channel=None,
    size: int | None = None,
) -> tuple[DecoderFn | None, str | bytes | None, str | None]:
    """``(decoder, definition, reason)`` for one channel.

    In order: the registered decoder for ``msg_type`` (a built-in one only
    where :func:`_own_layout` finds nothing it would miss); one compiled from
    the definition the bag embeds (``schema``); one compiled from
    definitions loaded with :func:`load_decoders`, with types it uses
    filled in from ``bag_bodies()`` and the standard ones Resurrector has.
    ``definition`` is the text a compiled decoder came from (None for a
    registered one). With no decoder, ``reason`` says why, for
    :class:`UndecodableTopicError`.

    All of these read CDR, so ``channel`` rules them out when its payloads
    are something else. Only a decoder the user registered still applies:
    they know what their bytes are.

    A type without fields (``std_msgs/Empty``) has a definition with no text,
    and so has a type whose writer just left its definition out. ``size``, a
    message's length, tells them apart: the second kind's messages hold data.
    """
    if isinstance(channel, _LostChannel):
        return None, None, channel.lost
    decoder = registered_decoder(msg_type)
    not_cdr = _not_cdr(channel, schema)
    if not_cdr is not None:
        own = decoder is not None and decoder not in _BUILTIN_DECODERS
        return (decoder, None, None) if own else (None, None, not_cdr)
    if decoder is not None:
        return *(_own_layout(msg_type, decoder, schema) or (decoder, None)), None
    error = None
    text = schema.data if schema is not None and schema.encoding == "ros2msg" else None
    if text is None and msg_type == "std_msgs/msg/Empty":
        text = b""
    if text is not None:
        try:
            decoder = compile_decoder(msg_type, text)
            if decoder.has_fields or size is None or size <= FIELD_LESS_MAX:
                return decoder, text, None
            if text:
                error = UnsupportedSchema(f"definition of {msg_type} has no fields")
        except UnsupportedSchema as exc:
            error = exc
    loaded = custom_decoders.definition_for(msg_type, bag_bodies)
    if loaded is not None:
        try:
            return compile_decoder(msg_type, loaded), loaded, None
        except UnsupportedSchema as exc:
            error = exc
    if error is not None and error.missing:
        package = error.missing.partition("/")[0]
        reason = f"the {error}, a type it uses: load the folder of the {package} package"
    elif error is not None:
        reason = f"its definition can't be decoded ({error})"
    elif schema is None:
        reason = "the bag doesn't say what type it is"
    elif not schema.data:
        reason = "the bag has no definition of it"
    else:
        reason = f"the bag has only a {schema.encoding} definition of it"
    return None, None, reason


def _decoder_for(msg_type: str, schema) -> DecoderFn | None:
    """The decoder :func:`_choose_decoder` picks, without the bag's other
    definitions to fill in from."""
    return _choose_decoder(msg_type, schema)[0]


# The fields the built-in decoders read, in order. Marker's are ROS 2
# Humble's; Iron and later have four more, in the middle.
_LAYOUTS = {
    **STANDARD_TYPES,
    "visualization_msgs/Marker": (
        "std_msgs/Header header\nstring ns\nint32 id\nint32 type\nint32 action\ngeometry_msgs/Pose pose\n"
        "geometry_msgs/Vector3 scale\nstd_msgs/ColorRGBA color\nbuiltin_interfaces/Duration lifetime\n"
        "bool frame_locked\ngeometry_msgs/Point[] points\nstd_msgs/ColorRGBA[] colors\nstring text\n"
        "string mesh_resource\nbool mesh_use_embedded_materials\n"),
    "visualization_msgs/MarkerArray": "Marker[] markers\n",
}
# What a built-in decoder gives in place of ``data``, for compile_decoder.
_PAYLOADS = {
    "sensor_msgs/Image": ("data_length", "_pixel_data_offset", 4),
    "sensor_msgs/CompressedImage": ("data_length", "_compressed_data_offset", 4),
    "sensor_msgs/PointCloud2": ("_pointcloud_data_length", "_pointcloud_data_offset", 0),
}


def _fields(name: str, text: str) -> dict[str, list]:
    """The fields of type ``name`` and of each one it uses, as ``text`` has
    them, or :data:`_LAYOUTS` for a type a writer left out."""
    defs, found, todo = parse_definitions(name, text), {}, [name]
    while todo:
        name = todo.pop()
        if name not in found and (name in defs or name in _LAYOUTS):
            found[name] = defs[name] if name in defs else parse_definitions(name, _LAYOUTS[name])[name]
            todo += [f.base for f in found[name]]
    return found


def _own_layout(msg_type: str, decoder: DecoderFn, schema) -> tuple[DecoderFn, str | None] | None:
    """``(decoder, definition)`` made from the bag's definition of a type that
    has a built-in decoder, when its fields aren't the ones that decoder reads:
    a newer ROS's, or a robot's own version of the type. None when they are.

    The messages come out as the built-in decoder's do, with the other fields
    beside them. A decoder the user registered is never replaced.
    """
    if decoder not in _BUILTIN_DECODERS or schema is None or schema.encoding != "ros2msg" or not schema.data:
        return None
    return _from_definition(msg_type, decoder, schema.data)


@lru_cache(maxsize=256)
def _from_definition(msg_type: str, decoder: DecoderFn, definition: bytes) -> tuple[DecoderFn, str | None] | None:
    from resurrector.core.scene import marker_from_fields, transform_from_fields

    name = normalize_type_name(msg_type)
    try:
        text = definition.decode("utf-8", "replace")
        used, known = _fields(name, text), _fields(name, _LAYOUTS[name])
        if used == known:
            return None
        given = split_definitions(name, text)
        text += "".join(f"\n{'=' * 80}\nMSG: {n}\n{_LAYOUTS[n]}" for n in used if n not in given and n in _LAYOUTS)
        lacks = {f.name for f in known[name]} - {f.name for f in used[name]}
        payload = None if lacks else _PAYLOADS.get(name)
        generic = compile_decoder(msg_type, text, payload)
    except UnsupportedSchema:
        return None
    if payload:
        return generic, None
    build, kind, key = {
        _parse_tf_message: (transform_from_fields, "geometry_msgs/TransformStamped", "transforms"),
        _parse_marker: (marker_from_fields, "visualization_msgs/Marker", ""),
        _parse_marker_array: (marker_from_fields, "visualization_msgs/Marker", "markers"),
    }.get(decoder, (None, "", ""))
    if build is None or key and known[name][0] not in used[name]:
        return generic, text
    shape = partial(_with_the_rest, build, known[kind])
    if not key:
        return lambda data: {"marker": shape(generic(data))}, None
    return lambda data: _counted(key, map(shape, (fields := generic(data)).pop(key)), fields), None


def _with_the_rest(build: Callable[[dict], Any], known: list, fields: dict[str, Any]) -> dict[str, Any]:
    """What ``build`` makes of a message's ``known`` fields, and the others as
    they are. All as they are when the definition lacks one that ``build`` needs."""
    names = {f.name for f in known}
    try:
        built = build(fields).to_dict()
    except (KeyError, TypeError):
        return fields
    return {**{k: v for k, v in fields.items() if k not in names}, **built}


def _counted(key: str, items: Iterable, others: Mapping[str, Any] = MappingProxyType({})) -> dict[str, Any]:
    items = list(items)
    return {**others, key: items, "_count": len(items)}


def _decode_with(
    decoder: DecoderFn | None, msg_type: str, data: bytes, failures: "_FailureLog | None" = None,
) -> dict[str, Any]:
    """Decode one message, turning failures into placeholders (see above)."""
    if decoder is None:
        logger.debug("No CDR parser for message type '%s' (%d bytes)", msg_type, len(data))
        return {"_unparsed": True, "_msg_type": msg_type, "_raw_size": len(data)}

    try:
        _starts_whole(data)
        return decoder(data)
    except Exception as exc:
        return _decode_failure(msg_type, data, exc, failures)


def _starts_whole(data: bytes) -> None:
    if len(data) < 4:  # also of a type without fields
        raise CDRDecodeError(f"the message is {len(data)} bytes, and the shortest there is has 4")


# Set by a caller that has to report failures itself (an agent never sees the
# log): ``{message type: [count, first error]}``, filled as messages are read.
DECODE_FAILURES: ContextVar[dict[str, list] | None] = ContextVar("resurrector_decode_failures")

_PEEKING: ContextVar[bool] = ContextVar("resurrector_peeking", default=False)


@contextmanager
def peeking(failures: dict[str, list] | None = None) -> Iterator[None]:
    """Reads in the block look at messages another read reports on: what
    doesn't decode is not logged, and counted in ``failures`` alone, as
    ``DECODE_FAILURES`` has it."""
    token, counted, met = _PEEKING.set(True), DECODE_FAILURES.set(failures), _MET.set(None)
    try:
        yield
    finally:
        _MET.reset(met)
        DECODE_FAILURES.reset(counted)
        _PEEKING.reset(token)


class FailuresSaid:
    """Of several reads of the same messages, each from the first one on, how
    many that don't decode were met. :meth:`read` leaves those out of the log
    and of ``DECODE_FAILURES``, so each is said and counted once. How many
    there are is said by :meth:`close`, after the last read."""

    def __init__(self) -> None:
        self.most = 0
        self.of_type: dict[str, int] = {}  # the most that a read met
        self.bag = ""  # which the reads were named after
        self._reads: WeakSet[Iterator] = WeakSet()

    def read(self, items: Iterable[_T]) -> Iterator[_T]:
        """``items`` of one of the reads."""
        self._reads.add(read := self._read(items))
        return read

    def _read(self, items: Iterable[_T]) -> Iterator[_T]:
        met = _Met(self)
        it, done = iter(items), object()
        try:
            while (item := met.run(next, it, done)) is not done:
                yield item
        finally:
            met.run(getattr(it, "close", lambda: None))

    def close(self) -> None:
        for read in list(self._reads):  # one that stopped early counts when it is closed
            read.close()
        with naming(bag=self.bag) if self.bag else nullcontext():
            _say_how_many(self.of_type)
        self.of_type = {}


class _Met:
    """How many messages that don't decode one read has met."""

    def __init__(self, said: FailuresSaid):
        self.said, self._n = said, 0

    def run(self, of: Callable[..., _T], *args: Any) -> _T:
        self.said.bag = self.said.bag or bag_here()
        token = _MET.set(self)
        try:
            return of(*args)
        finally:
            _MET.reset(token)

    def again(self) -> bool:
        """Whether an earlier read met the next one too."""
        self._n += 1
        known, self.said.most = self._n <= self.said.most, max(self._n, self.said.most)
        return known


_MET: ContextVar[_Met | None] = ContextVar("resurrector_met", default=None)


def _decode_failure(
    msg_type: str, data: bytes, exc: Exception, failures: "_FailureLog | None" = None,
) -> dict[str, Any]:
    """Log a message that didn't decode; return its ``_parse_error`` placeholder."""
    seen = DECODE_FAILURES.get(None)
    again = (met := _MET.get()) is not None and met.again()
    if seen is not None and not again:
        where = f" in {bag}" if (bag := bag_here()) else ""
        seen.setdefault(msg_type + where, [0, str(exc) or type(exc).__name__])[0] += 1
    if not again if failures is None else failures.first(msg_type, exc, again):
        logger.warning("CDR parse error for '%s' (%d bytes): %s", msg_type, len(data), exc)
    return {"_parse_error": True, "_msg_type": msg_type, "_raw_size": len(data),
            "_error": str(exc) or type(exc).__name__, **({"_cut_short": True} if isinstance(exc, _CutShort) else {})}


class _FailureLog:
    """Messages that failed to decode during one read.

    The first failure of each type is logged with its error; the rest are
    counted and logged as one line when the read ends, so a topic whose
    every message fails leaves two lines in the log, not one per message.
    """

    def __init__(self) -> None:
        self.counts: dict[str, int] = {}
        self.errors: dict[str, str] = {}  # each type's first
        self.total = 0

    def first(self, msg_type: str, exc: Exception, again: bool = False) -> bool:
        """Whether to log it. ``again``: another read did."""
        self.total += 1
        self.errors.setdefault(msg_type, str(exc) or type(exc).__name__)
        n = self.counts.get(msg_type, 0)
        self.counts[msg_type] = n + 1
        return n == 0 and not again and not _PEEKING.get()

    def close(self) -> None:
        if met := _MET.get():
            most = met.said.of_type
            most.update({t: n for t, n in self.counts.items() if n > most.get(t, 0)})
        else:
            _say_how_many(self.counts)
        self.counts.clear()


def _say_how_many(counts: dict[str, int]) -> None:
    for msg_type, n in counts.items():
        if n > 1 and not _PEEKING.get():
            logger.warning("%d messages of type '%s' failed to decode (the first error is above)", n, msg_type)


def _warn_unparsed(topic: str, msg_type: str, reason: str | None = None, loadable: bool = True) -> None:
    logger.warning(
        "Topic '%s': can't decode %s%s, so its messages carry raw bytes only.%s",
        topic, msg_type, f" ({reason})" if reason else "",
        " Load its definitions with resurrector.load_decoders(path)." if loadable else "",
    )


# Built-in decoders that read only a message's leading metadata (the pixels
# and points stay in raw_data), so a row never needs more than this much.
_METADATA_ONLY = {
    "sensor_msgs/msg/Image", "sensor_msgs/msg/CompressedImage", "sensor_msgs/msg/PointCloud2",
}
_METADATA_PREFIX = 65536


class _Head(bytes):
    """The start of a message whose rest is still in the file."""

    def __new__(cls, data: bytes, fd: int, offset: int, size: int):
        self = super().__new__(cls, data)
        self.fd, self.offset, self.size = fd, offset, size
        return self

    def byte(self, at: int) -> bytes:
        return fast_mcap.pread(self.fd, 1, self.offset + at) if at < self.size else b""


_STAMP_BYTES = 12  # CDR encapsulation (ROS 1: the header's seq), then its sec and nanosec
_STAMP_LE, _STAMP_BE = struct.Struct("<iI").unpack_from, struct.Struct(">iI").unpack_from


def _starts_with_header(schema) -> bool:
    """Whether a type's first field is a ``std_msgs/Header``, by the bag's definition."""
    if schema is None or schema.encoding != "ros2msg" or not schema.data:
        return False
    try:
        fields = parse_definitions(schema.name, schema.data.decode("utf-8", "replace"))[
            normalize_type_name(schema.name)]
    except UnsupportedSchema:
        return False
    return bool(fields) and fields[0].base == "std_msgs/Header" and not fields[0].array


def _header_stamp_ns(data: bytes) -> int:
    """``header.stamp`` of a CDR message that starts with one; 0 if it's cut short."""
    if len(data) < _STAMP_BYTES:
        return 0
    sec, nanosec = (_STAMP_LE if data[1] & 1 else _STAMP_BE)(data, 4)
    return sec * 1_000_000_000 + nanosec


def _ros1_header_stamp_ns(data: bytes) -> int:
    """The same for a ROS 1 message."""
    if len(data) < _STAMP_BYTES:
        return 0
    sec, nanosec = _STAMP_LE(data, 4)
    return sec * 1_000_000_000 + nanosec


def between_sends(
    intervals: np.ndarray, times: np.ndarray | None = None, *, longest_run_ns: int | None = None,
) -> np.ndarray:
    """Intervals (ns) from one send to the next. For a histogram (``times``),
    return counts and take the longest fast run from the original order."""
    from resurrector.core.streaming import SHORTEST_GAP_NS

    n = np.ones(len(intervals), dtype=np.int64) if times is None else times
    apart = n * (intervals >= TOGETHER_NS)
    if (many := apart.sum()) >= 10:
        # A sustained fast run isn't a burst, even if a later slow mode
        # brings the average burst length down.
        longest = longest_run_ns
        if longest is None:
            longest = fast_runs(intervals)[0] if times is None else (intervals * (n - apart)).sum() / many
        if longest < SHORTEST_GAP_NS:
            n = apart
    return intervals[n > 0] if times is None else n


def usual_interval(
    intervals: np.ndarray, times: np.ndarray | None = None, *, longest_run_ns: int | None = None,
) -> float:
    """The mean time between sends, without the silences among ``intervals``
    (ns); 0 for none. The plain mean has the outages in it, so after a long
    one it calls the others normal. ``times``: how often there was each."""
    from resurrector.core.streaming import GAP_INTERVALS

    if times is None:
        intervals = between_sends(intervals)
        n = np.ones(len(intervals), dtype=np.int64)
    else:
        n = between_sends(intervals, times, longest_run_ns=longest_run_ns)
    before, mean = -1, 0.0
    while n.any() and n.sum() != before:
        before, mean = n.sum(), float((intervals * n).sum() / n.sum())
        n = n * (intervals <= GAP_INTERVALS * mean)
    return mean


class Described(NamedTuple):
    """What the messages of a picture or cloud topic have in place of the
    pixels or points: ``located`` when they say where in the message those
    are, ``alone`` when they hold no other data than the picture's or cloud's
    size and layout. Both for the built-in decoders."""
    located: bool
    alone: bool


def described(view) -> Described:
    """See :class:`Described`. For a decoder of the user's own, by the first
    message in which it gives anything."""
    if view.message_type not in _METADATA_ONLY:
        return Described(False, False)
    if registered_decoder(view.message_type) in _METADATA_DECODERS:
        return Described(True, True)
    with peeking(), closing(view.iter_messages()) as messages:
        fields = next((set(m.data) for m in messages if m.data and "_parse_error" not in m.data), set())
    name = view.message_type.replace("/msg/", "/")
    length, offset, _ = _PAYLOADS[name]
    layout = {length, *(f.name for f in parse_definitions(name, _LAYOUTS[name])[name])} - {"data"}
    return Described(offset in fields, bool(fields) and {f for f in fields if not f.startswith("_")} <= layout)


def _row_prefix(channel, schema) -> int | None:
    """How much of a channel's payload :meth:`MCAPParser.iter_rows` needs."""
    if _to_cdr(channel) is not None:
        return None  # it converts whole messages
    msg_type = schema.name if schema else ""
    if msg_type in _METADATA_ONLY and _decoder_for(msg_type, schema) in _METADATA_DECODERS:
        return _METADATA_PREFIX
    return None


def _row_maker(
    topic: str, schema, warned: set[str], failures: _FailureLog, left: "LeftOut",
    bag_bodies: Callable[[], dict[str, str]] = _no_bodies, channel=None, size: int | None = None,
) -> tuple[Callable[[bytes, int], dict], Callable[[bytes], None]]:
    """``make(data, ts) -> row`` for one channel, and ``describe(data)``, which
    adds what that message's row leaves out to ``left``, as
    :meth:`MCAPParser.iter_rows` uses them.

    A registered decoder's dict is flattened. A type decoded from a
    definition (embedded, or loaded with :func:`load_decoders`) gets the
    generated row function, which builds the same row without the dict.
    Placeholders (undecodable, or a message that fails) flatten to the
    timestamp alone.
    """
    msg_type = schema.name if schema else "unknown"
    to_cdr = _to_cdr(channel)
    if to_cdr is not None:
        make_cdr, describe_cdr = _row_maker(topic, schema, warned, failures, left, bag_bodies)

        def make_ros1(data: bytes, ts: int) -> dict:
            try:
                data = to_cdr(data)
            except CDRDecodeError as exc:
                _decode_failure(msg_type, data, exc, failures)
                return {"timestamp_ns": ts}
            return make_cdr(data, ts)
        return make_ros1, lambda data: describe_cdr(to_cdr(data))

    # The same choice read_messages makes.
    decoder, definition, reason = _choose_decoder(msg_type, schema, bag_bodies, channel, size)
    full = decoder
    if decoder is _decode_imu:
        decoder = _decode_imu_row
    row_fn = None
    if decoder is not None and definition is not None:
        row_fn = compile_row_decoder(msg_type, definition)
    seen = left.longest

    def describe(data: bytes) -> None:
        with peeking():
            left.add(_decode_with(full, msg_type, data, _FailureLog()), getattr(row_fn, "grows", None))

    if row_fn is not None:
        def make(data: bytes, ts: int) -> dict:
            try:
                _starts_whole(data)
                return row_fn(data, ts, seen)
            except Exception as exc:
                _decode_failure(msg_type, data, exc, failures)
                return {"timestamp_ns": ts}
        return make, describe

    flat: list = [None]  # compiled flattener, made from the first decoded message

    def make(data: bytes, ts: int) -> dict:
        parsed = _decode_with(decoder, msg_type, data, failures)
        if parsed.get("_unparsed") and (kind := msg_type if schema else topic) not in warned:
            _warn_unparsed(topic, msg_type, reason, _loadable(channel, schema))
            warned.add(kind)
        row = {"timestamp_ns": ts}
        if "_parse_error" in parsed or "_unparsed" in parsed:
            return row
        fn = flat[0]
        if fn is None and parsed:
            fn = flat[0] = _compile_flattener(parsed)
        if fn is None or not fn(parsed, row, seen):
            row = {"timestamp_ns": ts}
            flatten_into(parsed, row)
            left.add(parsed)
        return row
    return make, describe


def _compile_flattener(sample: dict) -> Callable[[dict, dict, dict], bool]:
    """A function filling ``row`` exactly as :func:`flatten_into` would, for
    dicts shaped like ``sample`` (same keys, nested the same way). It keeps
    the longest length of each field it leaves out in its last argument.

    A decoder returns the same shape for every valid message of a type, so
    the dict walk, the type checks and the key strings can be fixed once.
    The function checks the shape as it goes and returns False at the
    first difference (another field, a list that became something else),
    and the caller falls back to ``flatten_into``.
    """
    lines = ["def flat(d, row, seen):", "  try:"]
    env: dict[str, Any] = {"_num": (int, float), "_size": _size}
    counter = [0]

    def emit(node: dict, var: str, prefix: str, depth: int) -> None:
        pad = "    "
        lines.append(f"{pad}if type({var}) is not dict or len({var}) != {len(node)}: return False")
        for key, value in node.items():
            full = f"{prefix}.{key}" if prefix else key
            if key.startswith("_"):
                # Not in rows, but its presence still has to match.
                lines.append(f"{pad}if {key!r} not in {var}: return False")
                continue
            counter[0] += 1
            v = f"x{counter[0]}"
            lines.append(f"{pad}{v} = {var}[{key!r}]")
            cls = type(value)
            if cls is dict:
                emit(value, v, full, depth + 1)
            elif cls is list:
                keys = f"K{counter[0]}"
                note = f"seen[{full!r}] = max(len({v}), seen.get({full!r}, 0))"
                longest = row_list_max(key)
                env[keys] = tuple(f"{full}.{i}" for i in range(longest))
                lines.extend([
                    f"{pad}if type({v}) is not list: return False",
                    f"{pad}if len({v}) <= {longest}:",
                    f"{pad}    for e in {v}:",
                    f"{pad}        if not isinstance(e, _num):",
                    f"{pad}            {note}",
                    f"{pad}            break",
                    f"{pad}    else:",
                    f"{pad}        for i, e in enumerate({v}): row[{keys}[i]] = e",
                    f"{pad}else: {note}",
                ])
            elif isinstance(value, (np.ndarray, bytes, bytearray, memoryview)):
                lines.append(f"{pad}if not isinstance({v}, _skip): return False")
                lines.append(f"{pad}if _size({v}) > seen.get({full!r}, 0): seen[{full!r}] = _size({v})")
                env["_skip"] = (np.ndarray, bytes, bytearray, memoryview)
            else:
                lines.append(f"{pad}if type({v}) in _special: return False")
                column = payload_column(full, "msg" in node)
                lines.append(f"{pad}row[{column!r}] = {v}")
                env["_special"] = (dict, list, np.ndarray, bytes, bytearray, memoryview)

    emit(sample, "d", "", 0)
    # As many fields, but others: a decoder of the user's own can do that.
    lines += ["    return True", "  except KeyError:", "    return False"]
    exec(compile("\n".join(lines) + "\n", "<flattener>", "exec"), env)
    return env["flat"]


def flatten_into(d: dict, out: dict, prefix: str = "") -> None:
    """Flatten a nested dict into ``out`` with dot notation, skipping internal keys.

    The rules every DataFrame column comes from: keys starting with ``_``
    are dropped; nested dicts become ``parent.child``; numeric lists of up
    to 128 values (20 for a covariance) become ``field.0``, ``field.1``
    ...; longer lists, lists of anything else, NumPy arrays and byte blobs
    are left out (:func:`left_out` names them; they stay available from
    ``iter_messages()``). A message field called ``timestamp_ns`` becomes
    ``msg.timestamp_ns``, or ``@timestamp_ns`` if a real ``msg`` field exists.
    The unprefixed ``timestamp_ns`` always holds the log time.
    """
    for key, value in d.items():
        if key.startswith("_"):
            continue
        full_key = f"{prefix}.{key}" if prefix else key
        cls = type(value)
        if cls is dict:
            flatten_into(value, out, full_key)
        elif isinstance(value, dict):  # dict subclasses
            flatten_into(value, out, full_key)
        elif isinstance(value, list):
            if _is_columns(key, value):
                for i, v in enumerate(value):
                    out[f"{full_key}.{i}"] = v
        elif isinstance(value, (np.ndarray, bytes, bytearray, memoryview)):
            continue
        else:
            out[payload_column(full_key, "msg" in d)] = value


def _size(value) -> int:
    return value.size if isinstance(value, np.ndarray) else len(value)


def _is_columns(key: str, value: list) -> bool:
    return len(value) <= row_list_max(key) and all(isinstance(v, (int, float)) for v in value)


def left_out(d: dict, prefix: str = "") -> dict[str, tuple[str, str]]:
    """``{field: (kind, what it holds)}`` for the fields :func:`flatten_into`
    leaves out of a row. ``kind`` is "numbers", "strings", "items" (messages)
    or "bytes"."""
    found: dict[str, tuple[str, str]] = {}
    for key, value in d.items():
        if key.startswith("_"):
            continue
        name = f"{prefix}.{key}" if prefix else key
        if isinstance(value, dict):
            found.update(left_out(value, name))
        elif isinstance(value, (bytes, bytearray, memoryview)):
            if len(value):
                found[name] = ("bytes", f"{len(value):,} bytes")
        elif isinstance(value, np.ndarray):
            if value.size:
                found[name] = ("numbers", f"{value.size:,} number{'s'[:value.size > 1]}")
        elif isinstance(value, list) and value and not _is_columns(key, value):
            if not any(v != {} for v in value):
                continue  # messages without fields
            n = len(value)
            if all(isinstance(v, str) for v in value):
                shown = ", ".join(value[:64])
                found[name] = ("strings", f"{n:,} string{'s'[:n > 1]}: {shown[:600]}"
                               + (" ..." if n > 64 or len(shown) > 600 else ""))
            elif all(isinstance(v, (int, float)) for v in value):
                found[name] = ("numbers", f"{n:,} numbers")
            else:
                inside = f" with {', '.join(list(value[0])[:12])}" if isinstance(value[0], dict) else ""
                found[name] = ("items", f"{n:,} item{'s'[:n > 1]}{inside}")
    return found


_ID = re.compile(r"(^|[._])(uuid|guid|id|hash|sha|md5|checksum|crc|signature|mac|reserved?|unused|spare)"
                 r"\d*(sum|_addr(ess)?|_bytes)?_?\d*$|(^|\.)pad(ding)?_?\d*$", re.I)


_POINT_FIELD = "with name, offset, datatype, count"  # what :func:`left_out` says of a cloud's ``fields``


class LeftOut:
    """What the rows of one read leave out of a topic's messages.

    The row functions keep the longest length of each left-out field that
    can have another one in ``longest``, for every message. A field's first
    one is then decoded whole and described by :func:`left_out`.
    """

    def __init__(self) -> None:
        self.longest: dict[str, int] = {}
        self.columns: set[str] = set()   # the reader's: the first column of each list in the table
        self.last_ns: int | None = None  # the reader's: how far it got
        self.complete = False            # the reader's: whether that was the end
        self._found: dict[str, tuple[str, str, int]] = {}  # field: (kind, what it holds, how long then)
        self._grows: set[str] = set()

    @classmethod
    def of(cls, reads: "Iterable[LeftOut]") -> "LeftOut":
        """What several reads leave out, as one read of all their messages has it."""
        whole = cls()
        for left in reads:
            whole._found |= {name: found for name, found in left._found.items() if name not in whole._found}
            whole.longest = {name: max(n, whole.longest.get(name, 0)) for name, n in {**whole.longest, **left.longest}.items()}
            whole.columns |= left.columns
            whole._grows |= left._grows
        return whole

    def add(self, data: dict, grows: "tuple[str, ...] | None" = None) -> None:
        """Take note of one message. ``grows`` names its fields of variable
        length (default: every list and blob in it)."""
        for name, (kind, what) in left_out(data).items():
            self._found.setdefault(name, (kind, what, self.longest.get(name, 0)))
        self._grows.update(_lists(data) if grows is None else grows)

    def may_change(self) -> bool:
        """Whether a later message could change :meth:`fields`: leave out a
        field no message did so far, or have a list of another length."""
        return any(name not in self._found or self._found[name][0] == "numbers" for name in self._grows)

    def lists(self) -> list[str]:
        """The names of the lists and blobs in the messages read."""
        return sorted(self._grows)

    def fields(self) -> dict[str, tuple[str, str]]:
        """The same as :func:`left_out`, for all the messages."""
        out = {}
        for name, (kind, what, then) in self._found.items():
            longest = self.longest.get(name, 0)
            if kind == "numbers" and f"{name}.0" in self.columns:
                what = f"in the messages where it has more than {row_list_max(name)} numbers; up to {longest:,}"
            elif kind == "numbers" and longest > then:
                what = f"up to {longest:,} numbers"
            out[name] = (kind, what)
        return out

    def data(self) -> dict[str, str]:
        """``{field: what it holds}`` for those of :meth:`fields` that a
        message is sent for: numbers, bytes and messages, however few. Not
        text, covariances, the layout of a ``std_msgs`` array or a cloud's
        points, or bytes that their name says are an id, a checksum or padding."""
        return {
            name: what for name, what in self.for_all().items()
            if self._found[name][0] != "strings" and not name.endswith("layout.dim") and _POINT_FIELD not in what
            and row_list_max(name) == ROW_LIST_MAX and not (self._found[name][0] == "bytes" and _ID.search(name))
        }

    def for_all(self) -> dict[str, str]:
        """:meth:`fields` in words that are true of every message: one with
        10 bytes in a field says nothing of the next one's."""
        out = {}
        for name, (kind, what) in self.fields().items():
            if kind == "strings":
                what = "text"
            elif name in self._grows:
                what = re.sub(r"^[\d,]+ items?", "a list", re.sub(r"^[\d,]+ bytes$", "bytes", what))
            out[name] = what
        return out


def _lists(d: dict, prefix: str = "") -> set[str]:
    """The names of the lists and blobs in a decoded message, as :func:`left_out` names them."""
    found: set[str] = set()
    for key, value in d.items():
        if key.startswith("_"):
            continue
        name = f"{prefix}.{key}" if prefix else key
        if isinstance(value, dict):
            found |= _lists(value, name)
        elif isinstance(value, (list, np.ndarray, bytes, bytearray, memoryview)):
            found.add(name)
    return found


# Built-in decoders — wrap the existing helpers (some take CDR-stripped
# buffers, some take the full data including header) into a uniform
# (raw_data: bytes) → dict signature.

def _decode_imu(data: bytes) -> dict[str, Any]:
    return _parse_imu(data[4:])


def _decode_imu_row(data: bytes) -> dict[str, Any]:
    """:func:`_decode_imu` without the covariances, which rows leave out."""
    return _parse_imu(data[4:], covariances=False)


def _decode_joint_state(data: bytes) -> dict[str, Any]:
    return _parse_joint_state(data[4:])


def _decode_image(data: bytes) -> dict[str, Any]:
    return _parse_image(data[4:])


def _decode_laser_scan(data: bytes) -> dict[str, Any]:
    return _parse_laser_scan(data[4:])


def _decode_compressed_image(data: bytes) -> dict[str, Any]:
    return _parse_compressed_image(data[4:])


# These ones already accept the full data including CDR header
def _register_builtin_decoders() -> None:
    """Seed the registry with the built-in CDR decoders. Idempotent."""
    register_decoder("sensor_msgs/msg/Imu", _decode_imu)
    register_decoder("sensor_msgs/msg/JointState", _decode_joint_state)
    register_decoder("sensor_msgs/msg/Image", _decode_image)
    register_decoder("sensor_msgs/msg/LaserScan", _decode_laser_scan)
    register_decoder("sensor_msgs/msg/CompressedImage", _decode_compressed_image)
    register_decoder("tf2_msgs/msg/TFMessage", _parse_tf_message)
    register_decoder("sensor_msgs/msg/PointCloud2", _parse_pointcloud2)
    register_decoder("visualization_msgs/msg/Marker", _parse_marker)
    register_decoder("visualization_msgs/msg/MarkerArray", _parse_marker_array)
    _METADATA_DECODERS.update((_decode_image, _decode_compressed_image, _parse_pointcloud2))
    _BUILTIN_DECODERS.update(_DECODER_REGISTRY.values())


def _read_string_unpadded(buf: bytes, offset: int, msg_type: str = "?") -> tuple[str, int]:
    """Like :func:`_safe_read_string`, but returns the offset right after the
    string's bytes. CDR pads only to align the *next* field, so a 1-byte
    field after a string starts immediately."""
    (str_len,) = _safe_unpack("<I", buf, offset, msg_type)
    offset += 4
    if offset + str_len > len(buf):
        raise CDRParseError(
            msg_type, offset, str_len, len(buf) - offset,
            detail=f"string length {str_len} exceeds buffer",
        )
    s = buf[offset:offset + str_len].decode("utf-8", errors="replace").rstrip("\x00")
    return s, offset + str_len


def _read_header(buf: bytes, offset: int, msg_type: str = "?") -> tuple[int, int, str, int]:
    """Read a std_msgs/Header from CDR buffer.

    Returns (sec, nsec, frame_id, new_offset). Bounds-checked.
    """
    sec, nsec = _safe_unpack("<iI", buf, offset, msg_type)
    offset += 8
    frame_id, offset = _safe_read_string(buf, offset, msg_type)
    return sec, nsec, frame_id, offset


def _parse_imu(buf: bytes, covariances: bool = True) -> dict[str, Any]:
    """Parse sensor_msgs/Imu from CDR buffer. The three 3x3 covariances come
    back as NumPy arrays, which tables leave out."""
    mt = "sensor_msgs/msg/Imu"
    sec, nsec, frame_id, off = _read_header(buf, 0, mt)
    # orientation: 4 x float64, aligned to 8 (frame_id can end on any
    # 4-byte boundary, so this padding is 0 or 4 bytes)
    off = (off + 7) & ~7
    start = off
    qx, qy, qz, qw = _safe_unpack("<4d", buf, off, mt)
    off += 32
    # orientation_covariance: 9 x float64
    off += 72
    if off > len(buf):
        raise CDRParseError(mt, off, 0, 0, detail="truncated before angular_velocity")
    # angular_velocity: 3 x float64
    gx, gy, gz = _safe_unpack("<3d", buf, off, mt)
    off += 24
    # angular_velocity_covariance: 9 x float64
    off += 72
    if off > len(buf):
        raise CDRParseError(mt, off, 0, 0, detail="truncated before linear_acceleration")
    # linear_acceleration: 3 x float64
    ax, ay, az = _safe_unpack("<3d", buf, off, mt)
    if start + 296 > len(buf):
        raise CDRParseError(mt, off, 0, 0, detail="truncated in linear_acceleration_covariance")

    out = {
        "header": {"stamp_sec": sec, "stamp_nsec": nsec, "frame_id": frame_id},
        "orientation": {"x": qx, "y": qy, "z": qz, "w": qw},
        "angular_velocity": {"x": gx, "y": gy, "z": gz},
        "linear_acceleration": {"x": ax, "y": ay, "z": az},
    }
    if covariances:
        for name, at in (("orientation", 32), ("angular_velocity", 128), ("linear_acceleration", 224)):
            out[f"{name}_covariance"] = np.frombuffer(buf, "<f8", 9, start + at)
    return out


# Upper bounds to guard against malicious / corrupted n-prefixes before
# we try to allocate or read. 10M fields/names is far larger than any
# real ROS message; past this we reject rather than attempt to parse.
_MAX_ARRAY_LEN = 10_000_000


_U32 = struct.Struct("<I")
_STAMP_AND_LENGTH = struct.Struct("<iII")


def _parse_joint_state(buf: bytes) -> dict[str, Any]:
    """Parse sensor_msgs/JointState from CDR buffer (encapsulation header stripped).

    A float64 array is padded to 8 bytes only when it has elements, as
    Fast-CDR writes it. Many drivers publish positions only, so an empty
    ``velocity`` or ``effort`` is common; padding it anyway (as this
    decoder once did) misreads every such message.
    """
    mt = "sensor_msgs/msg/JointState"
    end = len(buf)
    if end < 12:
        raise CDRParseError(mt, 0, 12, end)
    sec, nsec, n = _STAMP_AND_LENGTH.unpack_from(buf, 0)
    off = 12
    if off + n > end:
        raise CDRParseError(mt, off, n, end - off, detail=f"string length {n} exceeds buffer")
    frame_id = buf[off:off + n].decode("utf-8", errors="replace").rstrip("\x00")
    off = (off + n + 3) & ~3

    if off + 4 > end:
        raise CDRParseError(mt, off, 4, end - off)
    (n_names,) = _U32.unpack_from(buf, off)
    off += 4
    if n_names > _MAX_ARRAY_LEN:
        raise CDRParseError(mt, off - 4, 0, 0, detail=f"n_names={n_names} exceeds max")
    names: list[str] = []
    for _ in range(n_names):
        if off + 4 > end:
            raise CDRParseError(mt, off, 4, end - off)
        (n,) = _U32.unpack_from(buf, off)
        off += 4
        if off + n > end:
            raise CDRParseError(mt, off, n, end - off, detail=f"string length {n} exceeds buffer")
        names.append(buf[off:off + n].decode("utf-8", errors="replace").rstrip("\x00"))
        off = (off + n + 3) & ~3

    arrays: list[list[float]] = []
    for _ in range(3):  # position, velocity, effort
        if off + 4 > end:
            raise CDRParseError(mt, off, 4, end - off)
        (n,) = _U32.unpack_from(buf, off)
        off += 4
        if n > _MAX_ARRAY_LEN:
            raise CDRParseError(mt, off - 4, 0, 0, detail=f"array length {n} exceeds max")
        if not n:
            arrays.append([])
            continue
        off = (off + 7) & ~7
        if off + 8 * n > end:
            raise CDRParseError(mt, off, 8 * n, end - off)
        arrays.append(list(struct.unpack_from(f"<{n}d", buf, off)))
        off += 8 * n

    return {
        "header": {"stamp_sec": sec, "stamp_nsec": nsec, "frame_id": frame_id},
        "name": names,
        "position": arrays[0],
        "velocity": arrays[1],
        "effort": arrays[2],
    }


def _parse_image(buf: bytes) -> dict[str, Any]:
    """Parse sensor_msgs/Image from CDR buffer (metadata only, not pixel data)."""
    mt = "sensor_msgs/msg/Image"
    sec, nsec, frame_id, off = _read_header(buf, 0, mt)
    height, width = _safe_unpack("<II", buf, off, mt)
    off += 8
    # is_bigendian is a uint8, so it sits right after the encoding string's
    # bytes; padding comes only before step (uint32). Reading it at the
    # next 4-byte boundary (as this once did) shifted step,
    # data_length and the pixel offset by up to 3 bytes on real bags.
    encoding, off = _read_string_unpadded(buf, off, mt)
    (is_bigendian,) = _safe_unpack("<B", buf, off, mt)
    off += 1
    off = (off + 3) & ~3
    (step,) = _safe_unpack("<I", buf, off, mt)
    off += 4
    (data_len,) = _safe_unpack("<I", buf, off, mt)
    off += 4
    # Don't store pixel data in the dict — too large
    return {
        "header": {"stamp_sec": sec, "stamp_nsec": nsec, "frame_id": frame_id},
        "height": height,
        "width": width,
        "encoding": encoding,
        "is_bigendian": bool(is_bigendian),
        "step": step,
        "data_length": data_len,
        "_pixel_data_offset": off,  # Offset into raw CDR data where pixels start
    }


def _parse_laser_scan(buf: bytes) -> dict[str, Any]:
    """Parse sensor_msgs/LaserScan from CDR buffer."""
    mt = "sensor_msgs/msg/LaserScan"
    sec, nsec, frame_id, off = _read_header(buf, 0, mt)
    angle_min, angle_max, angle_inc, time_inc, scan_time = _safe_unpack("<5f", buf, off, mt)
    off += 20
    range_min, range_max = _safe_unpack("<2f", buf, off, mt)
    off += 8
    (n_ranges,) = _safe_unpack("<I", buf, off, mt)
    off += 4
    if n_ranges > _MAX_ARRAY_LEN:
        raise CDRParseError(mt, off - 4, 0, 0, detail=f"n_ranges={n_ranges} exceeds max")
    ranges = list(_safe_unpack(f"<{n_ranges}f", buf, off, mt)) if n_ranges > 0 else []
    off += n_ranges * 4
    (n_intensities,) = _safe_unpack("<I", buf, off, mt)
    off += 4
    if n_intensities > _MAX_ARRAY_LEN:
        raise CDRParseError(mt, off - 4, 0, 0, detail=f"n_intensities={n_intensities} exceeds max")
    intensities = list(_safe_unpack(f"<{n_intensities}f", buf, off, mt)) if n_intensities > 0 else []

    return {
        "header": {"stamp_sec": sec, "stamp_nsec": nsec, "frame_id": frame_id},
        "angle_min": angle_min,
        "angle_max": angle_max,
        "angle_increment": angle_inc,
        "time_increment": time_inc,
        "scan_time": scan_time,
        "range_min": range_min,
        "range_max": range_max,
        "ranges": ranges,
        "intensities": intensities,
    }


def get_image_array(msg: Message) -> np.ndarray | None:
    """The pixels of a parsed ``sensor_msgs/Image``: RGB(A), gray, or depth in its own type.

    None for a damaged frame (cut off, or no header). Raises
    :class:`~resurrector.core.exceptions.UnsupportedImageEncodingError` for
    an encoding :mod:`resurrector.ingest.images` doesn't read.
    """
    offset = msg.data.get("_pixel_data_offset")
    if msg.raw_data is None or offset is None or not msg.data["encoding"]:
        return None
    d = msg.data
    # Not beyond data_length: what follows it isn't pixels.
    pixels = memoryview(msg.raw_data)[4 + offset:4 + offset + d["data_length"]]
    return decode_raw(pixels, d["encoding"], d["height"], d["width"], d["step"], d["is_bigendian"], msg.topic)


def _parse_compressed_image(buf: bytes) -> dict[str, Any]:
    """Parse sensor_msgs/CompressedImage from CDR buffer.

    CDR layout: Header header + string format + uint8[] data
    """
    mt = "sensor_msgs/msg/CompressedImage"
    sec, nsec, frame_id, off = _read_header(buf, 0, mt)
    fmt, off = _safe_read_string(buf, off, mt)
    # compressed data: uint8[] (length-prefixed)
    (data_len,) = _safe_unpack("<I", buf, off, mt)
    off += 4
    return {
        "header": {"stamp_sec": sec, "stamp_nsec": nsec, "frame_id": frame_id},
        "format": fmt,
        "data_length": data_len,
        "_compressed_data_offset": off,
    }


def get_compressed_image_array(msg: Message) -> np.ndarray | None:
    """The pixels of a CompressedImage (JPEG, PNG or compressedDepth); None for a damaged frame."""
    offset = msg.data.get("_compressed_data_offset")
    if msg.raw_data is None or offset is None:
        return None
    data = msg.raw_data[4 + offset:4 + offset + msg.data["data_length"]]
    return decode_compressed(data, msg.data["format"], msg.topic) if data else None


def _parse_tf_message(raw_data: bytes) -> dict[str, Any]:
    """Parse a tf2_msgs/TFMessage CDR payload into the message dict.

    Stores the decoded TransformStamped list under ``transforms``.
    Each entry has parent_frame, child_frame, translation (xyz),
    rotation (xyzw), timestamp_ns. The full ``raw_data`` is also kept
    on the Message so the dashboard's TFTree builder can re-decode if
    it needs the static-vs-dynamic distinction (which depends on
    topic name, not payload).
    """
    from resurrector.core.scene import parse_tf_message

    return _counted("transforms", [t.to_dict() for t in _read_whole(parse_tf_message, raw_data)])


class _CutShort(CDRDecodeError):
    """A message of a layout Resurrector knows that ends early. In a table it is
    one that failed to decode; the 3D scene draws what is there of it
    (``_cut_short`` in its placeholder)."""

    def __init__(self, raw_data: bytes):
        super().__init__(f"the message ends before its fields do, after {len(raw_data)} bytes")


def _read_whole(parse: Callable[..., Any], raw_data: bytes) -> Any:
    try:
        return parse(raw_data, strict=True)
    except (struct.error, IndexError, ValueError) as e:
        raise _CutShort(raw_data) from e


def _parse_marker(raw_data: bytes) -> dict[str, Any]:
    """Parse a single visualization_msgs/Marker into the message dict."""
    from resurrector.core.scene import parse_marker
    return {"marker": _read_whole(parse_marker, raw_data).to_dict()}


def _parse_marker_array(raw_data: bytes) -> dict[str, Any]:
    """Parse a visualization_msgs/MarkerArray into the message dict."""
    from resurrector.core.scene import parse_marker_array
    return _counted("markers", [m.to_dict() for m in _read_whole(parse_marker_array, raw_data)])


def _parse_pointcloud2(raw_data: bytes) -> dict[str, Any]:
    """Parse PointCloud2 CDR header (metadata only — points stay in raw_data).

    The frontend / API layer pulls the actual points via
    ``decode_pointcloud2_xyz(msg.raw_data, meta)`` to avoid copying
    the (potentially large) payload into the message dict during the
    bag scan.
    """
    from resurrector.core.scene import parse_pointcloud2_meta

    meta = parse_pointcloud2_meta(raw_data)
    if meta is None:
        raise _CutShort(raw_data)
    if meta.is_dense is None and isinstance(raw_data, _Head):  # it comes after the points
        dense = raw_data.byte(meta.data_offset + meta.data_length)
        meta.is_dense = bool(dense[0]) if dense else None
    return {
        "header": {"stamp_sec": meta.stamp_sec, "stamp_nsec": meta.stamp_nsec, "frame_id": meta.frame_id},
        "height": meta.height,
        "width": meta.width,
        "point_step": meta.point_step,
        "row_step": meta.row_step,
        "is_bigendian": meta.is_bigendian,
        "is_dense": meta.is_dense,
        "fields": meta.fields,
        "_pointcloud_data_offset": meta.data_offset,
        "_pointcloud_data_length": meta.data_length,
    }


def resolve_bag_path(path: str | Path) -> Path:
    """The file to open for ``path``.

    A rosbag2 directory recorded with MCAP storage opens as the ``.mcap``
    file inside it. A bag file, and a rosbag2 directory that has to be
    converted first, is returned with ``~`` expanded.

    Raises:
        NotABagError: ``path`` isn't one bag: a directory split into several
            MCAP files (each is a bag of its own here), a plain folder, or
            a file of another kind. The message says what to pass instead.
    """
    from resurrector.ingest import scanner

    path = user_path(path)
    if not path.is_dir():
        if scanner.is_compressed_bag(path):
            raise NotABagError(_compressed(path))
        return path
    files = scanner.ros2_mcap_files(path)
    if len(files) == 1:
        return files[0]
    if files:
        raise NotABagError(
            f"{path.resolve().name} is split into {len(files)} MCAP files ({_names([Path(f.name) for f in files])}); "
            f"open one of them" + (f". {note}" if (note := scanner.missing_note(path)) else "")
        )
    name = path.resolve().name
    if scanner.is_ros2_bag_directory(path):
        shards = scanner.ros2_shards(path)
        if shards and shards[0].name.lower().endswith(".mcap.zstd"):
            raise NotABagError(_compressed(shards[0], then=f"open {name}"))
        if shards:
            return path
        raise NotABagError(f"{name} has a metadata.yaml, but no recording beside it (.mcap or .db3)")
    bags = scanner.bags_at(path)
    if not bags:
        raise NotABagError(f"{name} is a folder with no bags in it ({', '.join(sorted(scanner.BAG_EXTENSIONS))})")
    shown = [b.relative_to(path) for b in bags]
    raise NotABagError(
        f"{name} is a folder with {len(bags)} bag{'s'[:len(bags) > 1]} in it: {_names(shown)}. Pass "
        + ("that one" if len(bags) == 1 else "one of them") + "; scan, health and qc take a whole folder"
    )


def _names(paths: list[Path], limit: int = 3) -> str:
    return ", ".join(str(p) for p in paths[:limit]) + (", ..." if len(paths) > limit else "")


def _compressed(path: Path, then: str = "") -> str:
    """What to do with a file ``ros2 bag record --compression-mode file`` compressed."""
    from resurrector.ingest.scanner import is_ros2_bag_directory

    if path.name.lower().endswith(".db3.zstd") and is_ros2_bag_directory(path.parent):
        how = f"Open its folder, {path.parent.resolve().name}, instead"
    else:
        how = f"Decompress it, then {then or f'open {path.stem}'}: zstd -d {shlex.quote(str(path))}"
    return f"{path.name} is compressed as a whole file, which can't be read as it is. {how}"


def parse_bag(path: str | Path, auto_convert: bool = True) -> MCAPParser:
    """Create a parser for the given bag file.

    Natively supports MCAP. A ROS 1 ``.bag``, a ROS 2 ``.db3`` and a ROS 2
    bag directory of ``.db3`` files are converted to MCAP on first use, by
    :func:`resurrector.ingest.convert.converted_mcap`, which keeps the
    result beside the original so the cost is paid once.

    Args:
        path: Path to the bag file, or a ROS 2 bag directory.
        auto_convert: If True (default), legacy formats are converted
            automatically. Set False to force a ``NotImplementedError``
            — useful when the caller wants to handle conversion itself.

    Raises:
        ConversionError: the recording couldn't be converted (a
            ``NotImplementedError``).
        NotABagError: ``path`` isn't a bag (a ``ValueError``).
        BagNotFoundError: there's nothing at ``path``.
    """
    from resurrector.ingest.convert import converted_mcap, needs_conversion
    from resurrector.ingest.scanner import say_missing

    path = resolve_bag_path(path)
    if path.suffix.lower() == ".mcap" and not path.is_dir():
        parser = MCAPParser(path)
        say_missing(path)
        return parser
    if not needs_conversion(path):
        if not path.exists():
            raise BagNotFoundError(path)
        raise NotABagError(
            f"Unsupported file format: {path.suffix.lower() or path.name!r} (expected .mcap, .bag or .db3)"
        )
    if not auto_convert:
        kind = "ROS 1 .bag" if path.suffix.lower() == ".bag" else "ROS 2 .db3 (SQLite)"
        raise NotImplementedError(
            f"{kind} recordings are read by converting them to MCAP first: pass auto_convert=True, "
            f"or convert it with resurrector.ingest.convert.convert_to_mcap(path)."
        )
    parser = MCAPParser(converted_mcap(path))
    if not path.is_dir():  # a folder is converted whole, or not at all
        say_missing(path)
    return parser


# Register the built-in decoders now that all helper functions are defined.
_register_builtin_decoders()
