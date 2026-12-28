"""Fast raw message iteration over indexed MCAP files.

The mcap library's reader is correct but slow on real bags: for every chunk
it parses each record into a Python object, filters by topic afterwards, and
pushes every message through a heap to keep log-time order. Reading one
topic of a 20-topic bag therefore costs about as much as reading all of it,
and a full read spends most of its time in that bookkeeping.

This reader yields exactly what ``McapReader.iter_messages(log_time_order=True)``
yields (the same messages, in the same order: log time, then chunk file
offset, then position in the chunk) with less work:

- **Channel filter first.** A record's channel id is checked before anything
  is built for it.
- **Message index for topic subsets.** When only some of a chunk's channels
  are wanted, the chunk's message index gives their record offsets, and for
  an uncompressed chunk only those records are read from disk.
- **Merge over chunk cursors, not messages.** Chunks are visited in start-time
  order and a heap holds one cursor per open chunk. A cursor yields every
  message that sorts before the next cursor or unopened chunk without
  touching the heap, so a bag whose chunks don't overlap in time (the usual
  rosbag2 layout) is read chunk by chunk with no per-message heap work.

Memory is bounded by the chunks open at once: one, unless chunks overlap in
time. A file without a chunk index (rosbag2's ``fastwrite`` preset writes no
chunks at all) gets one made up on its first read, from a pass over its record
headers (:func:`_find_chunks`): the mcap reader would hold every message of the
topic to sort them. Chunks without a message index are read whole. No file is left
to the mcap reader: it passes over damage that this one raises for.

Damage: every chunk is checked against the CRC its writer stored, also when
only some topics or record headers are needed. That costs one crc32 pass over
the data; an uncompressed chunk, whose other topics would not be read at all, is
checked the first time only (an IMU beside a camera, 1.5 GB: 0.1 s more, 0.2 s
from disk). Chunks without a CRC, which is how rosbag2 records by default, go
unchecked. The messages read from one of those
are compared with its message index, which holds each one's time, place and channel a second
time (:func:`_agree`): none goes missing or changes its time without a word, and only a changed
value inside a message can't be seen. A chunk that fails its CRC, doesn't parse or lost a
message raises :class:`~resurrector.core.exceptions.DamagedBagError`.

Times: which chunks a time range needs is told by the index, or without one by the chunks'
headers, and no CRC covers a header. Those times are compared with the messages' own
(:func:`index_holds_up`, :func:`times_by_reading`), which are used where they differ.
"""

from __future__ import annotations

import heapq
import io
import logging
import os
import struct
import sys
import threading
import zlib
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from itertools import accumulate, repeat
from operator import itemgetter, sub
from typing import IO, Callable, Iterable, Iterator, Mapping, NamedTuple

from mcap.data_stream import ReadDataStream
from mcap.records import ChunkIndex, Schema

from resurrector.core.exceptions import DamagedBagError, ImpossibleTimeError
from resurrector.ingest.scanner import SAID

logger = logging.getLogger("resurrector.ingest.fast_mcap")

_OP_FOOTER = 0x02
_OP_SCHEMA = 0x03
_OP_CHANNEL = 0x04
_OP_MESSAGE = 0x05
_OP_CHUNK = 0x06
_OP_MESSAGE_INDEX = 0x07
_OP_DATA_END = 0x0F

_RECORD = struct.Struct("<BQ")              # opcode, content length
_MESSAGE = struct.Struct("<HIQQ")           # channel_id, sequence, log_time, publish_time
_MESSAGE_HEAD = _RECORD.size + _MESSAGE.size  # 31 bytes before a message's data
_CHUNK = struct.Struct("<QQQII")            # start, end, uncompressed size, crc, compression len
_CHUNK_TIMES = struct.Struct("<BQQQ")       # opcode, content length, start, end
_CHUNK_CRC = struct.Struct("<I")
_CHUNK_CRC_AT = _RECORD.size + 24           # where a chunk record holds its CRC (0: none)
_INDEX_HEAD = struct.Struct("<HI")          # channel_id, entries byte length

# Log times are unsigned 64-bit; tables, the index and NumPy hold signed ones.
TIME_LIMIT = 2 ** 63

# One chunk's wanted messages:
# (log_time, position, channel_id, sequence, publish_time, data, size, data_offset).
_Entry = tuple
_TIME, _CID = itemgetter(0), itemgetter(2)

# A record is read only up to its prefix when that saves more than this.
_PIECE = 1 << 20  # bytes a CRC is taken over at a time
_PREFIX_SLACK = 4096

_MAGIC_SIZE = 8           # before the first record and after the last
_SPAN_BYTES = 2 * 2**20   # a :class:`_Span` ends with the message that fills it
_WINDOW = 16 * 2**10      # how much is read at a time to look at record headers

# How many chunks ahead to ask the OS to read in the background. For a bag
# bigger than the page cache this keeps the disk busy while the caller
# decodes, instead of waiting on one small read at a time (3x faster health
# checks on a 55 GB bag read cold). A hint, not a read: nothing is copied,
# no memory is held, and it costs almost nothing when the data is cached.
READ_AHEAD = 8

# A bag bigger than physical memory can never sit in the page cache whole,
# so its reads always reach the disk. For those, worker threads also read
# the next PREFETCH chunks themselves (pread releases the GIL), which keeps
# several reads in flight: 3x faster health checks and 2.2x faster topic
# reads on a 55 GB bag on a 24 GB machine, where hints alone give 1.4x.
# Smaller bags skip the threads, which cost up to 50% on cached per-topic
# passes. Memory: PREFETCH chunks' wanted messages.
PREFETCH = 4

_F_RDADVISE = 44  # macOS <sys/fcntl.h>; Python's fcntl module doesn't name it

# Up to this many chunks, or if they overlap in time, all of an index's times are checked.
_FEW_CHUNKS = 1000

_SEEKING = threading.Lock()


def pread(fd: int, n: int, at: int) -> bytes:
    """``os.pread``, which Windows doesn't have: there, a seek and a read that
    leave the file's position as it was."""
    if hasattr(os, "pread"):
        return os.pread(fd, n, at)
    with _SEEKING:
        was = os.lseek(fd, 0, os.SEEK_CUR)
        try:
            os.lseek(fd, at, os.SEEK_SET)
            return os.read(fd, n)
        finally:
            os.lseek(fd, was, os.SEEK_SET)


def _physical_memory() -> int:
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (ValueError, OSError, AttributeError):
        return 0


def _advise(fd: int, offset: int, length: int) -> None:
    """Ask the OS to start reading ``[offset, offset + length)`` now."""
    global _advise
    try:
        if sys.platform == "darwin":
            import fcntl
            fcntl.fcntl(fd, _F_RDADVISE, struct.pack("qi4x", offset, min(length, 2**31 - 1)))
        elif hasattr(os, "posix_fadvise"):
            os.posix_fadvise(fd, offset, length, os.POSIX_FADV_WILLNEED)
    except OSError:
        _advise = lambda fd, offset, length: None  # unsupported here; stop trying

SUPPORTED_COMPRESSION = ("", "zstd", "lz4")

NO_CHANNEL = "a message there is on a channel the bag doesn't have"


class RawMessage(NamedTuple):
    channel_id: int
    sequence: int
    log_time: int
    publish_time: int
    data: bytes
    size: int = -1        # the payload's full length; > len(data) if cut to a prefix
    data_offset: int = -1  # file offset of the payload, when it can be re-read from there


class _Unreadable(ValueError):
    """The file doesn't look the way the summary says."""


class _BadChunk(_Unreadable):
    """Chunk ``ci`` can't be read; the message says why in a few words."""

    def __init__(self, ci, why: str):
        self.ci = ci
        super().__init__(why)


class _BadTime(ValueError):
    """``entries`` (one chunk's) hold a log time past :data:`TIME_LIMIT`."""

    def __init__(self, entries: list):
        self.first = min(e for e in entries if e[0] >= TIME_LIMIT)
        self.last_good = max((e[0] for e in entries if e[0] < TIME_LIMIT), default=None)
        super().__init__(f"log time {self.first[0]}")


@dataclass
class _Span:
    """Consecutive records outside any chunk, read like an uncompressed chunk
    (the names are ``ChunkIndex``'s)."""
    chunk_start_offset: int
    chunk_length: int
    message_start_time: int
    message_end_time: int
    message_index_offsets: frozenset[int]  # the channels with messages here
    damage: str = ""  # why it can't be read
    anywhere: bool = False  # messages are missing, and it isn't known where: every read is told
    placed: bool = False  # the times are :func:`_placed`'s: nothing there tells them
    message_index_length = 0
    compression = ""


@dataclass
class _FoundChunk(ChunkIndex):
    """A chunk of a file without an index. The times are its header's until
    :func:`times_by_reading` has seen its messages."""
    has_crc: bool = False


def has_message_index(summary) -> bool:
    """Whether the file says where in its chunks each message is."""
    return bool(summary.chunk_indexes) and all(ci.message_index_offsets for ci in summary.chunk_indexes)


def index_holds_up(f: IO[bytes], summary) -> bool:
    """Whether there is an index entry for every chunk, and each points inside
    the file, at an index of a channel it has. For a file whose summary has no
    CRC to tell. Entries whose times don't follow those of the chunks around
    them are compared with the chunks; :func:`_check_index` looks at others."""
    entries = summary.chunk_indexes
    if entries and summary.statistics and len(entries) < summary.statistics.chunk_count:
        return False
    file_size = os.fstat(f.fileno()).st_size
    for ci in entries:
        end = ci.chunk_start_offset + ci.chunk_length
        until = end + ci.message_index_length
        if (ci.chunk_start_offset < _MAGIC_SIZE or until > file_size
                or ci.compression == "" and ci.uncompressed_size > ci.chunk_length):
            return False
        for cid, at in ci.message_index_offsets.items():
            if cid not in summary.channels or not end <= at < until:
                return False
    fill_in_times(f, summary)
    entries, odd = summary.chunk_indexes, set()
    in_file = sorted(range(len(entries)), key=lambda i: entries[i].chunk_start_offset)
    for i, j in zip(in_file, in_file[1:]):
        if (entries[j].message_start_time < entries[i].message_start_time
                or entries[j].message_end_time < entries[i].message_end_time):
            odd |= {i, j}
    check_times(f, summary, odd)
    while entries := summary.chunk_indexes:
        first = min(range(len(entries)), key=lambda i: entries[i].message_start_time)
        last = max(range(len(entries)), key=lambda i: entries[i].message_end_time)
        ends = entries[first].message_start_time, entries[last].message_end_time
        if summary.statistics and ends == recording(summary):
            break
        if not check_times(f, summary, {first, last}):
            _set_ends(summary, *ends)
            break
    return True


def fill_in_times(f: IO[bytes], summary) -> None:
    """The times an index gives none for, from the messages: some writers leave
    them out (0). A chunk without messages has none either."""
    summary.every_chunk = list(summary.chunk_indexes)
    check_times(f, summary, [i for i, ci in enumerate(summary.chunk_indexes)
                             if not ci.message_end_time or ci.message_start_time > ci.message_end_time])
    stats, entries = summary.statistics, summary.chunk_indexes
    if entries and stats and stats.message_count and not (stats.message_start_time or stats.message_end_time):
        _set_ends(summary, min(ci.message_start_time for ci in entries), max(ci.message_end_time for ci in entries))


def check_times(f: IO[bytes] | None, summary, which: Iterable[int]) -> bool:
    """Compare the times in these entries of an index with those in the chunks'
    headers, once. Where they differ or there are none, the entry gets the
    times of the chunk's messages, or goes if it has no messages; whether there
    was such a one."""
    known, changed = kept(summary).own_times, False
    for i in which:
        ci = summary.chunk_indexes[i]
        if ci.chunk_start_offset not in known:
            known[ci.chunk_start_offset] = _own_times(f.fileno(), summary, ci)
        if times := known[ci.chunk_start_offset]:
            changed |= _give_times(summary, i, times)
    left = [ci for ci in summary.chunk_indexes if known.get(ci.chunk_start_offset, True)]
    if 0 < len(left) < len(summary.chunk_indexes):  # none left: a recording without messages
        summary.chunk_indexes, changed = left, True
    return changed


def _own_times(fd: int, summary, ci) -> tuple[int, int] | None:
    """The first and last time of a chunk's messages, None if it has none. They
    are those in its index entry when its header has the same."""
    times = ci.message_start_time, ci.message_end_time
    try:
        if 0 < times[1] >= times[0] and _CHUNK_TIMES.unpack(
                pread(fd, _CHUNK_TIMES.size, ci.chunk_start_offset))[2:] == times:
            return times
        entries = _chunk_entries(fd, summary, ci, None, dict.fromkeys(summary.channels, 0))
    except (OSError, MemoryError):
        raise
    except Exception:  # reading it will say what's wrong
        return times
    return (min(map(_TIME, entries)), max(map(_TIME, entries))) if entries else None


def _give_times(summary, i: int, times: tuple[int, int]) -> bool:
    """Give entry ``i`` of the index its messages' times; whether it had others."""
    ci = summary.chunk_indexes[i]
    if times == (had := (ci.message_start_time, ci.message_end_time)):
        return False
    summary.chunk_indexes[i] = replace(ci, message_start_time=times[0], message_end_time=times[1])
    kept(summary).note(had, ci.chunk_start_offset)
    return True


def _check_index(f: IO[bytes], summary, start_time: int | None, end_time: int | None) -> None:
    """:func:`check_times` before a read, for an index without a CRC: a wrong
    time leaves a chunk out of a range. In a big file whose chunks follow one
    another in time, only for those right before the range and right after it
    (a wrong time that isn't between its neighbours' was found at first): a
    look at each takes minutes on a slow disk."""
    if summary.chunk_indexes and getattr(summary, "unchecked", False):
        with kept(summary).lock:  # another read may be changing the same entries
            if not hasattr(summary, "in_order"):
                entries = summary.chunk_indexes
                summary.in_order = len(entries) > _FEW_CHUNKS and not _overlap(entries)
                if not summary.in_order:
                    check_times(f, summary, range(len(entries)))
            changed = summary.in_order
            while changed:
                entries = summary.chunk_indexes
                before = [i for i, ci in enumerate(entries) if start_time is not None and ci.message_end_time < start_time]
                after = [i for i, ci in enumerate(entries) if end_time is not None and ci.message_start_time >= end_time]
                changed = check_times(f, summary, {
                    *([max(before, key=lambda i: entries[i].message_end_time)] if before else []),
                    *([min(after, key=lambda i: entries[i].message_start_time)] if after else [])})
    say_wrong(f, summary)


def _overlap(entries: list) -> bool:
    """Whether a chunk begins before one that was written earlier ends."""
    entries = sorted(entries, key=lambda ci: ci.chunk_start_offset)
    ends = accumulate((ci.message_end_time for ci in entries), max)
    return any(ci.message_start_time < end for ci, end in zip(entries[1:], ends))


def _set_ends(summary, first: int, last: int) -> None:
    """Give the statistics the recording's first and last time, where no CRC
    covers those they have or they have none."""
    stats = summary.statistics
    if not stats:
        return
    had = stats.message_start_time, stats.message_end_time
    if had != (first, last) and (getattr(summary, "unchecked", False) or not any(had)):
        stats.message_start_time, stats.message_end_time = first, last
        kept(summary).note(had, _ENDS)


_ENDS = -1  # stands for the recording's start and end among file offsets


@dataclass
class Kept:
    """What to know of a file for longer than its summary is kept: what only
    :func:`times_by_reading` and :func:`check_times` tell, and what is wrong
    with it. For most files, little."""
    chunks: dict[int, _FoundChunk | _Span] | None = None  # whose header has other times than their messages, by offset
    seen: dict[int, tuple[int, int, int]] | None = None  # per channel: messages, first log time, last. None: not read
    whole: bool = False
    own_times: dict[int, tuple[int, int] | None] = field(default_factory=dict)  # by offset; None: it has no messages
    wrong: set[int] = field(default_factory=set)  # which the file gives other times than their messages, by offset
    untimed: set[int] = field(default_factory=set)  # and which none
    lost: str = ""  # what can't be found in a damaged file, in a sentence
    stats: dict | None = None  # the parser's, per channel
    lock: threading.RLock = field(default_factory=threading.RLock)  # for whoever changes a summary that others use

    def note(self, had: tuple[int, int], at: int) -> None:
        (self.wrong if any(had) else self.untimed).add(at)


def kept(summary) -> Kept:
    return vars(summary).setdefault("kept", Kept())


def say(f: IO[bytes], what: str, about: str) -> None:
    """Log it once a process, and once in each agent call or page."""
    if (key := f"{f.name} {about}") not in SAID.get():
        SAID.get().add(key)
        logger.warning("%s", f"{f.name} {what}")


def wrong_times(summary) -> str:
    """What is known to be wrong with the file's times, or ""."""
    said = []
    for what, at in (("wrong", kept(summary).wrong), ("no", kept(summary).untimed)):
        n = len(at - {_ENDS})
        of = ["1 chunk" if n == 1 else f"{n:,} chunks"] * bool(n) + ["the start or end of the recording"] * (_ENDS in at)
        where = "its chunks' headers" if n and not summary.chunk_indexes else "its index"
        said += [f"{what} times in {where} for {' and '.join(of)}"] * bool(of)
    return said and (f"has {', and '.join(said)}. The messages' own are used here, so none is "
                     "left out. Another program may leave some out of a time range.") or ""


def say_wrong(f: IO[bytes], summary) -> None:
    """Log :func:`wrong_times`, if there are any."""
    if what := wrong_times(summary):
        say(f, what, "times")


def _listed(f: IO[bytes], summary) -> list:
    """The file's chunk index, or what :func:`_find_chunks` makes up for it (once)."""
    if not summary.chunk_indexes and not hasattr(summary, "found_chunks"):
        summary.found_chunks = _find_chunks(f, summary)
        use_kept(summary)
    return _known_chunks(summary)


def has_messages(f: IO[bytes], summary) -> bool:
    """Whether there is anything to read, in a file that doesn't count it."""
    return bool(_listed(f, summary))


def _known_chunks(summary) -> list:
    """The chunk index, or what was found for it, if anything was yet."""
    return summary.chunk_indexes or getattr(summary, "found_chunks", [])


def _chunks(f: IO[bytes], summary) -> list:
    """:func:`_listed`, each chunk with the times of its messages: no checksum
    covers the ones in a chunk's header, which are all there is without an
    index, and a wrong one leaves messages out of a time range or puts them
    in the wrong place."""
    if any(type(ci) is _FoundChunk or _is_lost(ci) for ci in _listed(f, summary)) and kept(summary).seen is None:
        times_by_reading(f, summary)
    return _known_chunks(summary)


def _find_chunks(f: IO[bytes], summary) -> list:
    """An index for a file without one: a :class:`_Span` for every
    :data:`_SPAN_BYTES` of messages outside chunks, and each chunk it does have.

    Reads record headers only. What follows a damaged header can't be found
    again, so it becomes a last span that no read gets past.
    """
    fd = f.fileno()
    out: list = []
    counts: Counter[int] = Counter()  # messages per channel
    n_chunks = 0
    start, first, last, channels = -1, 0, 0, set()  # the open span; start -1: none
    damage = ""
    pos = _MAGIC_SIZE

    def close(end: int) -> None:
        nonlocal start, channels
        if start >= 0:
            out.append(_Span(start, end - start, first, last, frozenset(channels)))
            start, channels = -1, set()

    try:
        for op, at, length, buf, i in _headers(fd, pos, os.fstat(fd).st_size - _MAGIC_SIZE):
            pos = at + _RECORD.size + length
            if op == _OP_MESSAGE:
                cid, _, t, _ = _MESSAGE.unpack_from(buf, i + _RECORD.size)
                counts[cid] += 1
                if cid not in summary.channels:
                    # It belonged to one of the bag's topics: no read may leave it out.
                    close(at)
                    out.append(_Span(at, pos - at, t, t, frozenset(summary.channels), NO_CHANNEL))
                    continue
                if start < 0:
                    start, first, last = at, t, t
                elif t < first:
                    first = t
                elif t > last:
                    last = t
                channels.add(cid)
                if pos - start >= _SPAN_BYTES:
                    close(pos)
            elif op == _OP_CHUNK:
                close(at)
                n_chunks += 1
                out.append(_chunk_at(fd, at, length, summary))
            elif op in (_OP_DATA_END, _OP_FOOTER):
                break
    except _Unreadable as e:
        damage = f"{e}, and what comes after can't be found"
    close(pos)
    stats = summary.statistics
    affected = frozenset(summary.channels)
    anywhere = not damage
    if not damage and stats and n_chunks < stats.chunk_count:  # readers pass over a record of a type they don't know
        damage = f"it holds {n_chunks:,} chunks where its index counts {stats.chunk_count:,}"
    elif not damage and stats and all(isinstance(c, _Span) and not c.damage for c in out):
        n, listed = sum(counts.values()), stats.channel_message_counts
        if stats.message_count != n:
            damage = f"it holds {n:,} messages where its index counts {stats.message_count:,}"
        elif listed:
            affected = frozenset(cid for cid in summary.channels if counts[cid] != listed.get(cid, 0))
            if affected:
                cid = min(affected)
                damage = (f"it holds {counts[cid]:,} messages of {summary.channels[cid].topic} "
                          f"where its index counts {listed.get(cid, 0):,}")
    if damage:
        # Of what follows a damaged header, times_by_reading finds out more.
        first, last = (stats.message_start_time, stats.message_end_time) if stats else (0, 0)
        out.append(_Span(pos, 0, first, last, affected, damage, anywhere))
    return out


def _is_lost(ci) -> bool:
    """Whether it stands for all that comes after a damaged record header."""
    return isinstance(ci, _Span) and bool(ci.damage) and not ci.chunk_length and not ci.anywhere


def _placed(seen: list[tuple[int, int] | None], behind: int, between: tuple[int, int], i: int) -> tuple[int, int]:
    """Between which times the messages of part ``i`` of the file lie, when it
    says nothing usable itself: after those before it and before those after
    it, but for how far messages lie ``behind`` later ones that were written
    before them (they came late, or the clock was set back)."""
    known = [s for s in seen if s]
    since = max((s[1] for s in seen[:i] if s), default=between[0]) - behind
    until = min((s[0] for s in seen[i + 1:] if s), default=between[1]) + behind
    if not known or between[0] < min(s[0] for s in known):
        since = between[0]  # none of the others has the recording's first message
    if not known or between[1] > max(s[1] for s in known):
        until = between[1]
    since, until = max(since, between[0]), min(until, between[1])
    return (since, until) if since <= until else between


def _headers(fd: int, pos: int, end: int) -> Iterator[tuple[int, int, int, bytes, int]]:
    """``(opcode, file offset, content length, buffer, offset in it)`` of every
    record in ``[pos, end)``. The buffer holds the start of the record, enough
    for a message's fixed fields; the rest of a long one is skipped unread."""
    buf, base = b"", pos
    while pos < end:
        i = pos - base
        if i + _MESSAGE_HEAD > len(buf):
            buf, base, i = pread(fd, min(_WINDOW, end - pos), pos), pos, 0
        if len(buf) - i < _RECORD.size:
            raise _Unreadable("it is cut short")
        op, length = _RECORD.unpack_from(buf, i)
        after = pos + _RECORD.size + length
        if op == 0 or after > end or (op == _OP_MESSAGE and length < _MESSAGE.size):
            raise _Unreadable("its bytes don't parse")
        yield op, pos, length, buf, i
        pos = after


def _chunk_at(fd: int, pos: int, length: int, summary) -> _FoundChunk:
    """The index entry for the chunk record at ``pos``. Its message indexes
    aren't looked for: they're marked missing, so all of it is read."""
    size = _RECORD.size + length
    head = pread(fd, min(size, _WINDOW), pos)
    try:
        start, end, uncompressed, crc, n = _CHUNK.unpack_from(head, _RECORD.size)
        at = _RECORD.size + _CHUNK.size
        compression = head[at:at + n].decode()
        (compressed,) = struct.unpack_from("<Q", head, at + n)
    except (struct.error, UnicodeDecodeError):
        raise _Unreadable("its bytes don't parse") from None
    if compression not in SUPPORTED_COMPRESSION:
        raise _Unreadable(f"it is compressed with {compression!r}, which isn't supported")
    return _FoundChunk(
        chunk_length=size, chunk_start_offset=pos, compressed_size=compressed, compression=compression,
        message_end_time=end, message_index_length=0,
        message_index_offsets=dict.fromkeys(summary.channels, pos + size),
        message_start_time=start, uncompressed_size=uncompressed, has_crc=crc != 0)


def iter_raw(
    f: IO[bytes],
    summary,
    channel_ids: Iterable[int] | None = None,
    start_time: int | None = None,
    end_time: int | None = None,
    prefix: dict[int, int] | None = None,
) -> Iterator[RawMessage]:
    """Yield the messages of ``channel_ids`` (all if None) in log-time order.

    ``start_time`` is inclusive and ``end_time`` exclusive, both on log
    time, as in the mcap reader.

    ``prefix`` maps a channel id to how many payload bytes its caller
    needs. In an uncompressed chunk, a larger message of that channel is
    then read only that far (``data`` is cut short, ``size`` is the full
    length and ``data_offset`` says where to re-read it): a camera frame
    costs a header read instead of a megabyte copy when only its metadata
    is wanted. ``{cid: 0}`` reads nothing past the record header.
    """
    for e in _iterate(f, summary, channel_ids, start_time, end_time, prefix):
        yield RawMessage(e[2], e[3], e[0], e[4], e[5], e[6], e[7])


def iter_file_order(
    f: IO[bytes], summary, start_time: int | None = None, end_time: int | None = None,
    prefix: dict[int, int] | None = None,
) -> Iterator[_Entry]:
    """Every message as ``(log_time, position, channel_id, sequence, publish_time,
    data, size, data_offset)``, in the order they were written. Otherwise like
    :func:`iter_raw`; a log time that steps back shows here and not there."""
    return _iterate(f, summary, None, start_time, end_time, prefix, file_order=True)


def _iterate(
    f, summary, channel_ids, start_time, end_time, prefix, file_order=False,
) -> Iterator[_Entry]:
    wanted = None if channel_ids is None else frozenset(channel_ids)
    _check_index(f, summary, start_time, end_time)
    every = _chunks(f, summary)
    mine = [ci for ci in every
            if wanted is None or not ci.message_index_offsets or not wanted.isdisjoint(ci.message_index_offsets)]
    chunks = [ci for ci in mine
              if _in_range(ci, start_time, end_time) or ci.message_start_time > ci.message_end_time]
    if unsure := [ci for ci in mine if isinstance(ci, _Span) and ci.placed and not _in_range(ci, start_time, end_time)]:
        start = recording(summary)[0]
        first, last = ((t - start) / 1e9 for t in (
            min(ci.message_start_time for ci in unsure), max(ci.message_end_time for ci in unsure)))
        what = f"nothing tells the times of what is there, about {first:.3f} s to {last:.3f} s"
        if _is_lost(unsure[-1]):
            what = f"nothing after about {(unsure[-1].message_start_time - start) / 1e9:.3f} s of it can be found"
        kept(summary).lost = (f"is damaged, and {what}. Messages there that came later than any before them "
                              "would be missing from this time range.")
        say(f, kept(summary).lost, "rest")
    if file_order:
        chunks.sort(key=lambda ci: ci.chunk_start_offset)
    else:
        chunks.sort(key=lambda ci: (ci.message_start_time, ci.chunk_start_offset))
    fd = f.fileno()
    n_chunks = len(chunks)
    advised = [0]  # chunks[:advised[0]] have been hinted
    ram = _physical_memory()
    pool = None
    if PREFETCH > 0 and n_chunks > 1 and ram and os.fstat(fd).st_size > ram:
        pool = ThreadPoolExecutor(PREFETCH, thread_name_prefix="mcap-read")
    pending: dict[int, object] = {}
    # The index may be damaged, or there is none and a chunk of a damaged type was passed over.
    count = start_time is None and end_time is None and (
        getattr(summary, "unchecked", False) or not summary.chunk_indexes)
    n_read: Counter[int] = Counter()  # per channel
    checked: set[int] = vars(summary).setdefault("checked_chunks", set())  # by file offset
    whole = summary.chunk_indexes and wanted is start_time is end_time is None
    other: dict[int, tuple[int, int]] = {}  # by file offset, the first and last time of a chunk the index has others for

    def load(ci) -> list[_Entry]:
        entries = _read_chunk(fd, summary, ci, wanted, start_time, end_time, prefix, not file_order,
                              ci.chunk_start_offset in checked)
        checked.add(ci.chunk_start_offset)
        if whole and entries:
            times = min(map(_TIME, entries)), max(map(_TIME, entries))
            if times != (ci.message_start_time, ci.message_end_time):
                other[ci.chunk_start_offset] = times
        return entries

    def read(idx: int) -> list[_Entry]:
        """Chunk ``idx``'s entries, after starting the reads of the next ones."""
        stop = min(idx + 1 + READ_AHEAD, n_chunks)
        for j in range(max(advised[0], idx + 1), stop):
            ci = chunks[j]
            _advise(fd, ci.chunk_start_offset, ci.chunk_length + ci.message_index_length)
        advised[0] = max(advised[0], stop)
        if pool is not None:
            for j in range(idx + 1, min(idx + 1 + PREFETCH, n_chunks)):
                if j not in pending:
                    pending[j] = pool.submit(load, chunks[j])
            future = pending.pop(idx, None)
            entries = future.result() if future is not None else load(chunks[idx])
        else:
            entries = load(chunks[idx])
        if count:
            n_read.update([e[2] for e in entries])
        return entries

    try:
        if file_order:
            for i in range(n_chunks):
                yield from read(i)
        else:
            yield from _merge(chunks, read)
        if count:
            check_count(f.name, summary, n_read, wanted)
        if other:
            with kept(summary).lock:
                kept(summary).own_times.update(other)
                check_times(f, summary, [i for i, ci in enumerate(summary.chunk_indexes) if ci.chunk_start_offset in other])
            say_wrong(f, summary)
    except _BadChunk as e:
        raise damaged(f.name, summary, e, e.ci.message_start_time, e.ci.message_end_time,
                      getattr(e.ci, "anywhere", False)) from e
    except _BadTime as e:
        raise impossible_time(f.name, summary, e.first[2], e.first[0], e.last_good) from None
    finally:
        if pool is not None:
            pool.shutdown(wait=True, cancel_futures=True)


def check_count(path: str, summary, n_read: Mapping[int, int], wanted) -> None:
    """Raise when a whole file gave fewer messages of one of the channels ``wanted``
    (None: all) than its summary counts: a chunk was passed over, or a damaged
    channel id made a message another topic's."""
    if not summary.statistics:
        return
    for cid, listed in summary.statistics.channel_message_counts.items():
        if (wanted is None or cid in wanted) and n_read.get(cid, 0) < listed:
            channel = summary.channels.get(cid)
            raise damaged(path, summary, ValueError(
                f"its index counts {listed:,} messages of {channel.topic if channel else f'channel {cid}'} "
                f"and leads to {n_read.get(cid, 0):,}"
            ), summary.statistics.message_start_time, summary.statistics.message_end_time, anywhere=True)


def recording(summary) -> tuple[int, int]:
    """The first and last log time of the file, from its statistics or, in a file
    without, of its chunks: those that are damaged have a time too."""
    if stats := summary.statistics:
        return stats.message_start_time, stats.message_end_time
    times = [t for ci in _known_chunks(summary) if ci.message_end_time
             for t in (ci.message_start_time, ci.message_end_time) if t < TIME_LIMIT]
    return min(times, default=0), max(times, default=0)


def damaged(path: str, summary, reason: BaseException, first_ns: int, last_ns: int,
            anywhere: bool = False) -> DamagedBagError:
    """The error for messages between two log times that can't be read. Its
    range is rounded out to whole milliseconds, so a read that stops at its
    start or begins at its end stays clear of them."""
    start, end = recording(summary)
    return DamagedBagError(path, reason, (first_ns - start) // 1_000_000 / 1e3,
                           ((last_ns - start) // 1_000_000 + 1) / 1e3, (end - start) / 1e9, anywhere)


def damaged_parts(
    f: IO[bytes], summary, progress: Callable[[int], None] | None = None,
) -> list[DamagedBagError]:
    """Every part of the file that can't be read, in the order of time. A
    read stops at the first; this goes on, through the whole file once.
    ``progress`` is called after each chunk with how many messages do read."""
    fd, parts, readable = f.fileno(), [], 0
    prefix = dict.fromkeys(summary.channels, 0)
    run: tuple[list[str], int, int] | None = None  # why the chunks right before this one don't read, and their times
    for ci in sorted(_chunks(f, summary), key=lambda ci: (ci.message_start_time, ci.chunk_start_offset)):
        try:
            if n := len(_read_chunk(fd, summary, ci, None, None, None, prefix, sort=False)):
                readable, run = readable + n, None
        except _BadChunk as e:
            why, first, last = [str(e)], e.ci.message_start_time, e.ci.message_end_time
            if run:  # nothing reads in between
                why, first, last = list(dict.fromkeys(run[0] + why)), run[1], max(run[2], last)
                parts.pop()
            parts.append(damaged(f.name, summary, e, first, last, getattr(ci, "anywhere", False)))
            parts[-1].reasons = why
            run = (why, first, last)
        except _BadTime as e:
            raise impossible_time(f.name, summary, e.first[2], e.first[0], e.last_good) from None
        if progress is not None:
            progress(readable)
    return parts


def impossible_time(path: str, summary, channel_id: int, log_time: int,
                    last_good: int | None = None) -> ImpossibleTimeError:
    """The error for a message past :data:`TIME_LIMIT`. ``last_good`` is the
    latest usable time known in its chunk."""
    ends = [ci.message_end_time for ci in _known_chunks(summary) if ci.message_end_time < TIME_LIMIT]
    last = max(ends + ([] if last_good is None else [last_good]), default=None)
    channel = summary.channels.get(channel_id)
    return ImpossibleTimeError(
        path, channel.topic if channel else f"channel {channel_id}", log_time,
        None if last is None else ((last - recording(summary)[0]) // 1_000_000 + 1) / 1e3)


def has_checksums(f: IO[bytes], summary) -> bool:
    """Whether the chunks store CRCs. The first one tells: it's a setting of
    the writer, for the whole file. A file without chunks has none."""
    first = next((ci for ci in _listed(f, summary) if not isinstance(ci, _Span)), None)
    if first is None:
        return False
    f.seek(first.chunk_start_offset + _CHUNK_CRC_AT)
    return f.read(_CHUNK_CRC.size) != b"\0" * _CHUNK_CRC.size


def channel_times(f: IO[bytes], summary) -> dict[int, tuple[int, int]]:
    """``{channel_id: (first, last)}`` log times, from the message indexes.

    Reads one index record per channel at each end of the recording (a few
    more where chunks overlap in time), never the messages. A channel is
    missing when the file has no index for it.
    """
    if not has_message_index(summary):
        return {}

    def ends(reverse: bool) -> dict[int, int]:
        """Each channel's earliest (latest if ``reverse``) time."""
        sign, pick = (-1, max) if reverse else (1, min)
        edge = (lambda ci: ci.message_end_time) if reverse else (lambda ci: ci.message_start_time)
        best: dict[int, int] = {}
        for ci in sorted(summary.chunk_indexes, key=edge, reverse=reverse):
            for cid, at in ci.message_index_offsets.items():
                if cid in best and sign * edge(ci) >= sign * best[cid]:
                    continue  # nothing in this chunk can come before it
                f.seek(at)
                head = f.read(_RECORD.size + _INDEX_HEAD.size)
                (op, _), (ch, nbytes) = _RECORD.unpack_from(head), _INDEX_HEAD.unpack_from(head, _RECORD.size)
                if op != _OP_MESSAGE_INDEX or ch != cid:
                    raise _Unreadable("its message index is damaged")
                times = struct.unpack(f"<{nbytes // 8}Q", f.read(nbytes))[::2]
                if times and not ci.message_start_time <= min(times) <= max(times) <= ci.message_end_time:
                    raise _Unreadable("its message index is damaged")
                if times:
                    best[cid] = pick(*times, best.get(cid, times[0]))
        return best

    try:
        first, last = ends(False), ends(True)
    except (_Unreadable, struct.error):
        return {}
    return {cid: (t, last[cid]) for cid, t in first.items()}


def times_by_reading(f: IO[bytes], summary) -> tuple[dict[int, tuple[int, int, int]], bool]:
    """``{channel_id: (messages, first log time, last)}``, for a file without
    message indexes or with a damaged one, and whether all of it reads: from
    the header of every message, half a second to three seconds per million.

    In a file without an index, each chunk gets the times of its messages,
    and one that says nothing usable those of :func:`_placed`.
    Read once: :class:`Kept` has it from then on."""
    with (known := kept(summary)).lock:  # another read may be at it
        if known.seen is None:
            _read_times(f, summary, known)
        return known.seen, known.whole


def _read_times(f: IO[bytes], summary, known: Kept) -> None:
    chunks = _listed(f, summary)
    fd, prefix = f.fileno(), dict.fromkeys(summary.channels, 0)
    channels: dict[int, tuple[int, int, int]] = {}
    changed: dict[int, _FoundChunk | _Span] = {}
    stats, timed = summary.statistics, [ci for ci in chunks if ci.message_end_time and not _is_lost(ci)]
    between = (stats.message_start_time, stats.message_end_time) if stats and stats.message_end_time else (
        min((ci.message_start_time for ci in timed), default=0), max((ci.message_end_time for ci in timed), default=0))
    whole, wrong, given = True, set(), any(
        ci.message_end_time for ci in chunks if type(ci) is _FoundChunk)  # some writers leave the times out: all 0
    seen: list[tuple[int, int] | None] = []  # each chunk's first and last time, None where nothing tells
    latest = behind = 0
    for ci in chunks:
        header = (ci.message_start_time, ci.message_end_time)
        usable = between[0] <= header[0] <= header[1] <= between[1] and not _is_lost(ci)
        try:
            entries = _chunk_entries(fd, summary, ci, None, prefix if isinstance(ci, _Span) else None)
        except (OSError, MemoryError):
            raise
        except Exception as e:  # reading it will say what's wrong
            whole = False
            seen.append(header if usable else None)
            if not usable and type(ci) is _FoundChunk:
                why = str(e) if isinstance(e, _Unreadable) else "its bytes don't parse"
                changed[ci.chunk_start_offset] = _damaged_chunk(ci, 0, 0, why)
            continue
        times = [e[0] for e in entries if e[0] < TIME_LIMIT]
        whole = whole and len(times) == len(entries)
        seen.append((min(times), max(times)) if times else None)
        if not isinstance(ci, _Span) and (times or not entries) and (type(ci) is not _FoundChunk or not entries):
            known.own_times[ci.chunk_start_offset] = seen[-1]
        if times:
            behind = max(behind, max(map(sub, accumulate(times, max, initial=latest), times)))
            latest = max(latest, seen[-1][1])
        if type(ci) is _FoundChunk and entries:
            real = _with_real_times(ci, [e[0] for e in entries], between)
            if real != ci:
                changed[ci.chunk_start_offset] = real
            if isinstance(real, _Span):
                whole = False
                seen[-1] = real.message_start_time, real.message_end_time
                continue
            if given and not (
                    ci.message_start_time <= real.message_start_time and real.message_end_time <= ci.message_end_time):
                wrong.add(ci.chunk_start_offset)
        for t, _, cid, *_ in entries:
            if t < TIME_LIMIT:
                n, first, last = channels.get(cid, (0, t, t))
                channels[cid] = (n + 1, t if t < first else first, t if t > last else last)
    if stats and not whole and all(channels.get(cid, (0,))[0] == n for cid, n in stats.channel_message_counts.items()):
        whole = True  # only what comes after the last message is damaged
        known.own_times.update({ci.chunk_start_offset: None for ci in chunks if _is_lost(ci)})
    if not stats and any(seen):  # better than the headers
        between = min(s[0] for s in seen if s), max(s[1] for s in seen if s)
    for i, ci in enumerate(chunks):
        ci = changed.get(ci.chunk_start_offset, ci)
        if seen[i] is None and isinstance(ci, _Span) and ci.damage and not ci.anywhere:
            first, last = _placed(seen, behind, between, i)
            if _is_lost(ci) and not stats:
                last += 1  # it goes on, nothing says how far: a range up to here isn't all of the recording
            changed[ci.chunk_start_offset] = replace(
                ci, message_start_time=first, message_end_time=last, placed=True)
    known.wrong |= wrong
    known.chunks, known.whole, known.seen = changed, whole, channels  # last what says it was read, for other threads
    use_kept(summary)
    say_wrong(f, summary)


def use_kept(summary) -> None:
    """Put what :func:`times_by_reading` and :func:`check_times` found, now or
    for an earlier summary of the same file, into ``summary``."""
    known = kept(summary)
    check_times(None, summary, [i for i, ci in enumerate(summary.chunk_indexes) if ci.chunk_start_offset in known.own_times])
    if known.seen is None:
        return
    if hasattr(summary, "found_chunks"):
        found = [known.chunks.get(ci.chunk_start_offset, ci) for ci in summary.found_chunks]
        summary.found_chunks = [ci for ci in found if known.own_times.get(ci.chunk_start_offset, True)] or found
    if known.whole and known.seen:
        _set_ends(summary, min(s[1] for s in known.seen.values()), max(s[2] for s in known.seen.values()))


def _with_real_times(ci: _FoundChunk, times: list[int], between: tuple[int, int]) -> _FoundChunk | _Span:
    """``ci`` with the first and last of its messages' ``times``. Where its
    header has others and there's no checksum to say that the messages are
    right, it's damaged: from the first to the last of all these times that
    lie ``between`` the recording's first and last, as any of them may be the right ones."""
    start, end, first, last = ci.message_start_time, ci.message_end_time, min(times), max(times)
    if ci.has_crc or not (start or end) or start <= first <= last <= end:
        return replace(ci, message_start_time=first, message_end_time=last)
    may_be = [t for t in (start, end, *times) if between[0] <= t <= between[1]] or [start, end, first, last]
    return _damaged_chunk(ci, min(may_be), max(may_be), "its header has other times than its messages")


def _damaged_chunk(ci: _FoundChunk, first: int, last: int, why: str) -> _Span:
    return _Span(ci.chunk_start_offset, ci.chunk_length, first, last, frozenset(ci.message_index_offsets), why)


class Timing:
    """Log times and payload sizes, in room for about ``room`` of them: with an array for each chunk,
    or one that grows, the samples of 1000 topics take several times as much memory."""

    __slots__ = ("room", "n", "_kept")

    def __init__(self, room: int) -> None:
        self.room, self.n, self._kept = room, 0, None

    def add(self, times, sizes) -> None:
        import numpy as np

        end = self.n + len(times)
        if self._kept is None or end > self._kept.shape[1]:
            kept = np.empty((2, max(end, self.room if self._kept is None else 2 * self.n)), dtype=np.int64)
            if self.n:
                kept[:, :self.n] = self._kept[:, :self.n]
            self._kept = kept
        self._kept[0, self.n:end], self._kept[1, self.n:end] = times, sizes
        self.n = end

    def arrays(self) -> tuple:
        return tuple(self._kept[:, :self.n])


def timing_in_windows(
    f: IO[bytes], summary, windows: dict[str, list[tuple[int, int]]], limit: int,
) -> dict[str, list[tuple]]:
    """``{topic: [(log times, payload sizes) of each window]}``, in the order they were
    written, from the message indexes: ``windows`` are spans of log time, both ends included,
    and of each one the first ``limit`` messages or a few more are given. Raises ValueError,
    KeyError or struct.error for a damaged index."""
    import numpy as np

    chunks = sorted((ci for ci in summary.chunk_indexes if ci.message_end_time < TIME_LIMIT),
                    key=lambda ci: ci.chunk_start_offset)
    begins = np.array([ci.message_start_time for ci in chunks], dtype=np.int64)
    ends = np.array([ci.message_end_time for ci in chunks], dtype=np.int64)
    ids: dict[str, set[int]] = {}
    for cid, ch in summary.channels.items():
        ids.setdefault(ch.topic, set()).add(cid)
    found = {topic: [Timing(limit // len(spans)) for _ in spans] for topic, spans in windows.items()}
    wanted: dict[int, dict[str, list[int]]] = {}  # which windows a chunk is in: a chunk is read once for all topics
    for topic, spans in windows.items():
        for k, (lo, hi) in enumerate(spans):
            for i in np.flatnonzero((ends >= lo) & (begins <= hi)).tolist():
                if not ids[topic].isdisjoint(chunks[i].message_index_offsets):
                    wanted.setdefault(i, {}).setdefault(topic, []).append(k)
    for i, here in sorted(wanted.items()):
        here = {topic: left for topic, ks in here.items()
                if (left := [k for k in ks if found[topic][k].n < limit])}
        if not here:
            continue
        index = _chunk_index(f.fileno(), summary, chunks[i], here)
        for topic, ks in here.items():
            t, size = index[topic]
            for k in ks:
                lo, hi = windows[topic][k]
                inside = np.flatnonzero((t >= lo) & (t <= hi))[:limit]
                found[topic][k].add(t[inside], size[inside])
    return {topic: [timing.arrays() for timing in own if timing.n] for topic, own in found.items()}


def timing_by_count(
    f: IO[bytes], summary, ranges: dict[str, list[tuple[int, int]]], start_time: int, end_time: int,
) -> dict[str, list[tuple]]:
    """``{topic: [(log times, payload sizes) of each range]}``: the messages with these numbers,
    counted from the topic's first one in ``[start_time, end_time)`` in the order they were
    written, for topics that are silent most of the time. Raises what :func:`timing_in_windows` does."""
    ids = {cid: ch.topic for cid, ch in summary.channels.items() if ch.topic in ranges}
    found = {topic: [Timing(last - first) for first, last in numbers] for topic, numbers in ranges.items()}
    counted = dict.fromkeys(ranges, 0)
    for ci in sorted(summary.chunk_indexes, key=lambda ci: ci.chunk_start_offset):
        if ci.message_end_time < start_time or ci.message_start_time >= min(end_time, TIME_LIMIT):
            continue
        here = {topic for cid in ci.message_index_offsets
                if (topic := ids.get(cid)) and counted[topic] < ranges[topic][-1][1]}
        if not here:
            continue
        for topic, (t, size) in _chunk_index(f.fileno(), summary, ci, here).items():
            inside, n = (t >= start_time) & (t < end_time), counted[topic]
            t, size = t[inside], size[inside]
            for timing, (first, last) in zip(found[topic], ranges[topic]):
                if first < n + len(t) and last > n:
                    part = slice(max(0, first - n), last - n)
                    timing.add(t[part], size[part])
            counted[topic] += len(t)
    return {topic: [timing.arrays() for timing in own if timing.n] for topic, own in found.items()}


def topic_times(
    f: IO[bytes], summary, topics, start_time: int = 1, end_time: int = TIME_LIMIT, limit: int | None = None,
) -> dict:
    """The log times of each of ``topics``, sorted, from the message indexes: no
    chunk is read, or decompressed. With ``limit``, no further than the chunk in
    which a topic reaches it. Raises ValueError, KeyError or struct.error for a
    damaged index."""
    import numpy as np

    wanted = {cid: ch.topic for cid, ch in summary.channels.items() if ch.topic in topics}
    parts: dict[str, list] = {topic: [np.empty(0, np.int64)] for topic in topics}
    found = dict.fromkeys(topics, 0)
    chunks = [ci for ci in summary.chunk_indexes if ci.message_end_time >= start_time and ci.message_start_time < end_time]
    for ci in sorted(chunks, key=lambda ci: ci.message_start_time):
        at = {cid: pos for cid, pos in ci.message_index_offsets.items()
              if cid in wanted and (limit is None or found[wanted[cid]] < limit)}
        if not at:
            continue
        first, last = min(at.values()), max(at.values())
        stop = min((pos for pos in ci.message_index_offsets.values() if pos > last),
                   default=ci.chunk_start_offset + ci.chunk_length + ci.message_index_length)
        index = pread(f.fileno(), stop - first, first)
        for cid, pos in at.items():
            begin, nbytes = _index_entries(index, pos - first, cid)
            t = np.frombuffer(index, "<i8", nbytes // 8, begin)[::2]
            t = t[(t >= start_time) & (t < end_time)]
            parts[wanted[cid]].append(t)
            found[wanted[cid]] += len(t)
    return {topic: np.sort(np.concatenate(p)) for topic, p in parts.items()}


def _chunk_index(fd: int, summary, ci, topics) -> dict[str, tuple]:
    """``{topic: (log times, payload sizes)}`` of those of ``topics`` in a chunk, in the order the
    messages were written, from its message indexes. Two nodes' channels of a topic are one there,
    as in the messages. A size is -1 where the index doesn't tell it."""
    import numpy as np

    base = ci.chunk_start_offset + ci.chunk_length
    index = pread(fd, ci.message_index_length, base)
    parts: dict[str, list] = {}
    every = []
    for cid, at in ci.message_index_offsets.items():
        start, nbytes = _index_entries(index, at - base, cid)
        pairs = np.frombuffer(index, "<i8", nbytes // 8, start).reshape(-1, 2)
        every.append(pairs)
        if (topic := summary.channels[cid].topic) in topics:
            parts.setdefault(topic, []).append(pairs)
    times, offsets = np.concatenate(every).T
    # A record ends where the next one starts. Before a channel's first message that one can be
    # the channel's own record, or its schema's.
    ends = np.append(np.sort(offsets), ci.uncompressed_size)
    firsts = np.array([pairs[:, 1].min() for pairs in every if len(pairs)])
    # As signed numbers, a time or offset past 2^63 is negative.
    if len(times) and (times.min() < ci.message_start_time or times.max() > ci.message_end_time
                       or ends[0] < 0 or ends[-2] >= ci.uncompressed_size):
        raise _Unreadable("its message index is damaged")
    out = {}
    for topic, of in parts.items():
        t, o = (of[0] if len(of) == 1 else np.concatenate(of)).T
        if len(of) > 1:
            order = np.argsort(o)
            t, o = t[order], o[order]
        end = ends[np.searchsorted(ends, o, "right")]
        out[topic] = t, np.where(np.isin(end, firsts), -1, end - o - _MESSAGE_HEAD)
    return out


def _merge(chunks: list, read) -> Iterator[_Entry]:
    """Yield the chunks' messages in (log_time, chunk offset, position) order,
    opening chunk ``i`` (via ``read(i)``) only when it could hold the next one."""

    # Heap entries: (log_time, chunk_offset, position, entries, next_index).
    # Keys never tie across chunks (offsets differ), so the list is never compared.
    heap: list = []
    i = given = 0
    n_chunks = len(chunks)
    while True:
        # Open every chunk that sorts before the smallest pending message.
        while i < n_chunks and (
            not heap
            or (chunks[i].message_start_time, chunks[i].chunk_start_offset)
            < (heap[0][0], heap[0][1])
        ):
            ci = chunks[i]
            entries = read(i)
            i += 1
            if entries:
                first = entries[0]
                if first[0] < given:
                    raise _BadChunk(ci, "its index has other times than its messages")
                heapq.heappush(heap, (first[0], ci.chunk_start_offset, first[1], entries, 0))
        if not heap:
            return
        _, offset, _, entries, k = heapq.heappop(heap)
        # Yield from this chunk until something else sorts first.
        if heap:
            bound = (heap[0][0], heap[0][1])
        else:
            bound = None
        if i < n_chunks:
            nxt = (chunks[i].message_start_time, chunks[i].chunk_start_offset)
            bound = nxt if bound is None or nxt < bound else bound
        n = len(entries)
        while k < n:
            e = entries[k]
            if bound is not None and (e[0], offset) > bound:
                break
            yield e
            k += 1
        given = entries[k - 1][0] if k else given
        if k < n:
            e = entries[k]
            heapq.heappush(heap, (e[0], offset, e[1], entries, k))


def _in_range(ci, start_time: int | None, end_time: int | None) -> bool:
    return ((start_time is None or ci.message_end_time >= start_time)
            and (end_time is None or ci.message_start_time < end_time))


def _read_chunk(
    fd: int, summary, ci, wanted, start_time, end_time, prefix=None, sort=True, checked=False,
) -> list[_Entry]:
    """One chunk's wanted messages, by (log_time, position), or by position if not ``sort``.

    Raises :class:`_BadChunk` when its bytes are damaged, and
    :class:`_BadTime` when a wanted message's log time is past
    :data:`TIME_LIMIT`."""
    try:
        entries = _chunk_entries(fd, summary, ci, wanted, prefix, checked)
    except (OSError, MemoryError):
        raise
    except Exception as e:  # each decompressor has its own error types
        why = str(e) if isinstance(e, _Unreadable) else "its bytes don't parse"
        raise _BadChunk(ci, why) from e

    # (log_time, position) is unique within a chunk, so tuple order never reaches
    # the data. Near-linear: recordings are almost always already in order.
    if sort:
        entries.sort()
    if not entries:
        return entries
    last = entries[-1][0] if sort else max(map(_TIME, entries))
    if start_time is not None or end_time is not None:
        entries = [
            e for e in entries
            if (start_time is None or e[0] >= start_time) and (end_time is None or e[0] < end_time)
        ]
    if last >= TIME_LIMIT and any(e[0] >= TIME_LIMIT for e in entries):
        raise _BadTime(entries)
    return entries


def _chunk_entries(fd: int, summary, ci, wanted, prefix=None, checked=False) -> list[_Entry]:
    """One chunk's wanted messages, in no particular order. ``checked``: an
    earlier read compared the chunk with its CRC, so this one needn't read all of it."""
    if isinstance(ci, _Span):
        return _span_entries(fd, summary, ci, wanted, prefix)
    compression, in_chunk = ci.compression, ci.message_index_offsets
    if compression not in SUPPORTED_COMPRESSION:
        raise _Unreadable(f"it is compressed with {compression!r}, which isn't supported")
    head = _RECORD.size + _CHUNK.size + len(compression.encode()) + 8
    records_at = ci.chunk_start_offset + head
    partial = wanted is not None and not wanted.issuperset(in_chunk)

    if compression == "" and in_chunk and (partial or prefix):
        if not checked:
            _check_whole(fd, ci, records_at)
        mine = wanted if wanted is not None else frozenset(in_chunk)
        try:
            return _read_indexed_uncompressed(fd, ci, records_at, mine, prefix)
        except (_Unreadable, struct.error):
            pass  # the index or the chunk is damaged: reading all of it tells which
    length = ci.chunk_length
    if length != head + ci.compressed_size:  # one of the two is damaged, and may ask for all of the file
        length = min(length, head + int.from_bytes(pread(fd, 8, records_at - 8), "little"))
    chunk = pread(fd, length, ci.chunk_start_offset)
    op, _ = _RECORD.unpack_from(chunk, 0)
    if op != _OP_CHUNK or len(chunk) != length:
        raise _Unreadable("the index points at something else")
    (records_len,) = struct.unpack_from("<Q", chunk, head - 8)
    records = memoryview(chunk)[head:head + records_len]
    if len(records) != records_len:
        raise _Unreadable("it is cut short")
    start, end, size, crc, _ = _CHUNK.unpack_from(chunk, _RECORD.size)
    records = checked_records(compression, records, size, crc, ci.uncompressed_size)
    _check_length(ci, head + records_len, crc)
    index = b""
    if ci.message_index_length and (partial or not crc):
        index = pread(fd, ci.message_index_length, ci.chunk_start_offset + ci.chunk_length)
    if partial:
        try:
            entries = _messages_at(records, _index_offsets(index, ci, wanted), wanted)
            if not crc:
                every = _index_offsets(index, ci, in_chunk)
                after = dict(zip(every, [*every[1:], size]))
                for e in entries:
                    _check_reaches(lambda at: records[at:at + _RECORD.size], e[1] + _MESSAGE_HEAD + e[6], after[e[1]])
            if crc or _agree(entries, index, ci, wanted):
                return entries
        except (_Unreadable, struct.error):
            pass  # the index is damaged, the records may be fine: go through them all
    if prefix and not compression:
        entries = _scan_prefixes(records, summary.channels, wanted, records_at, prefix, bool(crc))
    else:
        entries = _scan(records, summary.channels, wanted, records_at if not compression else None, bool(crc))
    if index and not crc:
        _agree(entries, index, ci, wanted)
    elif entries and not crc and type(ci) is not _FoundChunk:  # whose times _with_real_times looks at
        _check_inside(entries, [(start, end), (ci.message_start_time, ci.message_end_time)])
    return entries


def _check_inside(entries: list[_Entry], given: list[tuple[int, int]]) -> None:
    """Raise when messages lie outside both of the times ``given`` for their chunk, in its
    header and in the index: nothing else is there to say that a message's time is right."""
    first, last = min(map(_TIME, entries)), max(map(_TIME, entries))
    if all(map(any, given)) and not any(a <= first and last <= b for a, b in given):
        raise _Unreadable("its header has other times than its messages")


def _agree(entries: list[_Entry], index: bytes, ci, wanted) -> bool:
    """Whether a chunk's messages are the ones its message index lists: the
    same times, places and channels.

    Raises :class:`_Unreadable` when a listed message is missing or has
    another time, unless it's the index that is damaged: one that doesn't
    parse, lists a time its chunk doesn't have, or points beside a message
    that is there. Each channel has an index of its own, so what is said of
    one doesn't depend on which others are read."""
    base = ci.chunk_start_offset + ci.chunk_length
    pairs = {}
    for cid, at in ci.message_index_offsets.items():
        if wanted is None or cid in wanted:
            try:
                pairs[cid] = _index_pairs(index, at - base, cid)
            except (_Unreadable, struct.error):
                pass  # its messages are more than are listed below
    # One changed time or channel changes a sum, and three sums cost a third
    # of comparing the messages one by one, on every message of a recording.
    if (len(entries) == sum(map(len, pairs.values())) // 2
            and sum(map(_CID, entries)) == sum(len(p) // 2 * cid for cid, p in pairs.items())
            and sum(map(_TIME, entries)) == sum(sum(p[::2]) for p in pairs.values())):
        return True
    listed = {(t, pos, cid) for cid, p in pairs.items() for t, pos in zip(p[::2], p[1::2])}
    found = {e[:3] for e in entries}
    others = found - listed
    time_at = {(pos, cid): t for t, pos, cid in others}
    times = Counter((t, cid) for t, _, cid in others)
    lo, hi = ci.message_start_time, ci.message_end_time
    for t, pos, cid in sorted(listed - found):
        read = time_at.get((pos, cid))
        if read is None:
            if not times[t, cid]:
                raise _Unreadable("a message its index lists isn't there")
            times[t, cid] -= 1  # it's there, but not where the index says
        elif lo <= t <= hi or not lo <= read <= hi:
            raise _Unreadable("a message there has another time than its index says")
    return False


def _span_entries(fd: int, summary, span: _Span, wanted, prefix=None) -> list[_Entry]:
    """:func:`_chunk_entries` for a :class:`_Span`. Of a message that isn't
    wanted, or past its prefix, no more is read than its header's window."""
    if span.damage:
        raise _Unreadable(span.damage)
    start, length = span.chunk_start_offset, span.chunk_length
    if not prefix and (wanted is None or wanted.issuperset(span.message_index_offsets)):
        records = pread(fd, length, start)
        if len(records) != length:
            raise _Unreadable("it is cut short")
        return _scan(memoryview(records), summary.channels, wanted, start, other_types=True)
    out = []
    for op, pos, length, buf, i in _headers(fd, start, start + length):
        if op != _OP_MESSAGE:
            continue
        cid, seq, log_time, publish_time = _MESSAGE.unpack_from(buf, i + _RECORD.size)
        if wanted is not None and cid not in wanted:
            continue
        size = length - _MESSAGE.size
        keep = min(size, prefix.get(cid, size)) if prefix else size
        i += _MESSAGE_HEAD
        data = buf[i:i + keep] if i + keep <= len(buf) else pread(fd, keep, pos + _MESSAGE_HEAD)
        if len(data) != keep:
            raise _Unreadable("it is cut short")
        out.append((log_time, pos - start, cid, seq, publish_time, data, size, pos + _MESSAGE_HEAD))
    return out


def _check_length(ci, length: int, crc: int) -> None:
    """Raise for a chunk without a CRC whose head and records don't fill it:
    zeros in its header make it look like one without messages."""
    if not crc and length != ci.chunk_length:
        raise _Unreadable("its parts haven't the length of the whole")


def _check_other(records: memoryview, pos: int, other_types: bool) -> None:
    """Raise for a record that isn't a message but may have been one, before its type was
    damaged. A chunk has only schemas and channels besides, both an id or two and three texts.
    ``other_types``: there may be others, outside a chunk or where a CRC says that all is as written."""
    op, length = _RECORD.unpack_from(records, pos)
    if op == _OP_SCHEMA or op == _OP_CHANNEL:
        at = pos + _RECORD.size + (2 if op == _OP_SCHEMA else 4)
        for _ in range(3):
            at += 4 + int.from_bytes(records[at:at + 4], "little")
        whole = at == pos + _RECORD.size + length
    else:
        whole = op and other_types
    if not whole:
        raise _Unreadable("its bytes don't parse")


def _check_whole(fd: int, ci, records_at: int) -> None:
    """Compare an uncompressed chunk with its index entry and its CRC, if it has
    one, a piece at a time: it can be larger than memory, and few of its
    messages may be wanted."""
    head = pread(fd, records_at - ci.chunk_start_offset, ci.chunk_start_offset)
    if len(head) != records_at - ci.chunk_start_offset or head[0] != _OP_CHUNK:
        raise _Unreadable("the index points at something else")
    _, _, size, want, _ = _CHUNK.unpack_from(head, _RECORD.size)
    if not size == ci.uncompressed_size == int.from_bytes(head[-8:], "little"):
        raise _Unreadable("it hasn't the size its index says")
    _check_length(ci, records_at - ci.chunk_start_offset + size, want)
    crc, at, end = 0, records_at, records_at + size
    while want and at < end:
        piece = pread(fd, min(_PIECE, end - at), at)
        if not piece:
            raise _Unreadable("it is cut short")
        crc, at = zlib.crc32(piece, crc), at + len(piece)
    if crc != want:
        raise _Unreadable("its checksum doesn't match")


def _scan(
    records: memoryview, channels, wanted, records_at: int | None = None, other_types: bool = False,
) -> list[_Entry]:
    """Every message record in a chunk's records, filtered by channel.
    ``records_at`` is the records' file offset (None if decompressed);
    ``channels`` are all the bag has; ``other_types`` is :func:`_check_other`'s."""
    out = []
    append = out.append
    unpack_record = _RECORD.unpack_from
    unpack_message = _MESSAGE.unpack_from
    pos, end = 0, len(records)
    while pos < end:
        op, length = unpack_record(records, pos)
        if op == _OP_MESSAGE:
            cid, seq, log_time, publish_time = unpack_message(records, pos + 9)
            if wanted is None or cid in wanted:
                append((log_time, pos, cid, seq, publish_time,
                        bytes(records[pos + _MESSAGE_HEAD:pos + 9 + length]), length - 22,
                        -1 if records_at is None else records_at + pos + _MESSAGE_HEAD))
            elif cid not in channels:
                raise _Unreadable(NO_CHANNEL)
        else:
            _check_other(records, pos, other_types)
        pos += 9 + length
    if pos != end:
        raise _Unreadable("its bytes don't parse")
    if wanted is None and not channels.keys() >= set(map(_CID, out)):
        raise _Unreadable(NO_CHANNEL)
    return out


def schemas_and_channels(records: memoryview, other_types: bool) -> tuple[list[Schema], set[int]]:
    """The schemas in a chunk's records, and the channels that have messages there.
    ``other_types`` is :func:`_check_other`'s."""
    schemas, channels, pos, end = [], set(), 0, len(records)
    while pos < end:
        op, length = _RECORD.unpack_from(records, pos)
        if op == _OP_MESSAGE:
            channels.add(records[pos + 9] | records[pos + 10] << 8)
        else:
            _check_other(records, pos, other_types)
        if op == _OP_SCHEMA:
            schemas.append(Schema.read(ReadDataStream(io.BytesIO(records[pos + 9:pos + 9 + length]))))
        pos += 9 + length
    if pos != end:
        raise _Unreadable("its bytes don't parse")
    return schemas, channels


def _scan_prefixes(
    records: memoryview, channels, wanted, records_at: int, prefix: dict[int, int], other_types: bool,
) -> list[_Entry]:
    """:func:`_scan`, copying no more of a ``prefix`` channel's payload than its prefix."""
    out = []
    pos, end = 0, len(records)
    while pos < end:
        op, length = _RECORD.unpack_from(records, pos)
        if op == _OP_MESSAGE:
            cid, seq, log_time, publish_time = _MESSAGE.unpack_from(records, pos + 9)
            if cid not in channels:
                raise _Unreadable(NO_CHANNEL)
            if wanted is None or cid in wanted:
                at, size = pos + _MESSAGE_HEAD, length - _MESSAGE.size
                keep = min(size, prefix.get(cid, size))
                out.append((log_time, pos, cid, seq, publish_time,
                            bytes(records[at:at + keep]), size, records_at + at))
        else:
            _check_other(records, pos, other_types)
        pos += 9 + length
    if pos != end:
        raise _Unreadable("its bytes don't parse")
    return out


def _index_entries(index: bytes, pos: int, cid: int) -> tuple[int, int]:
    """Where in ``index`` channel ``cid``'s ``(log time, record offset)``
    pairs start, and their length in bytes, from the index record at
    ``pos``. Its two lengths must agree: a damaged one would drop messages
    without a word."""
    op, length = _RECORD.unpack_from(index, pos)
    ch, nbytes = _INDEX_HEAD.unpack_from(index, pos + _RECORD.size)
    if op != _OP_MESSAGE_INDEX or ch != cid or nbytes % 16 or length != _INDEX_HEAD.size + nbytes:
        raise _Unreadable("its message index is damaged")
    return pos + _RECORD.size + _INDEX_HEAD.size, nbytes


def _index_pairs(index: bytes, pos: int, cid: int) -> tuple[int, ...]:
    """Channel ``cid``'s message index: log time, record offset, log time, ..."""
    at, nbytes = _index_entries(index, pos, cid)
    return struct.unpack_from(f"<{nbytes // 8}Q", index, at)


def _index_offsets(index: bytes, ci, wanted) -> list[int]:
    """The wanted channels' record offsets, sorted, from a chunk's message
    index region."""
    base = ci.chunk_start_offset + ci.chunk_length
    mine: list[int] = []
    for cid, at in ci.message_index_offsets.items():
        if cid in wanted:
            mine.extend(_index_pairs(index, at - base, cid)[1::2])
    mine.sort()
    if len(set(mine)) != len(mine) or (mine and mine[-1] >= ci.uncompressed_size):
        raise _Unreadable("its message index is damaged")
    return mine


def _messages_at(records, offsets: list[int], wanted) -> list[_Entry]:
    out = []
    unpack_record = _RECORD.unpack_from
    unpack_message = _MESSAGE.unpack_from
    for pos in offsets:
        op, length = unpack_record(records, pos)
        if op != _OP_MESSAGE:
            raise _Unreadable("its message index is damaged")
        cid, seq, log_time, publish_time = unpack_message(records, pos + 9)
        if cid not in wanted:
            raise _Unreadable("its message index is damaged")
        out.append((log_time, pos, cid, seq, publish_time,
                    bytes(records[pos + _MESSAGE_HEAD:pos + 9 + length]), length - 22, -1))
    return out


def _read_indexed_uncompressed(fd: int, ci, records_at: int, wanted, prefix=None) -> list[_Entry]:
    """Wanted messages of an uncompressed chunk, reading only their records.

    A record's extent comes from the next indexed record's offset (or the
    end of the records), so runs of consecutive wanted records are read
    with one ``pread`` each and nothing else in the chunk is touched. A
    record of a ``prefix`` channel that is much longer than its prefix is
    read on its own, only that far.
    """
    index = pread(fd, ci.message_index_length, ci.chunk_start_offset + ci.chunk_length)
    every, mine_sorted, owner = _index_owners(index, ci, wanted)
    if not mine_sorted:
        return []
    bounds = every
    bounds.append(ci.uncompressed_size)  # records end == uncompressed size here
    at = {pos: i for i, pos in enumerate(bounds)}
    if len(at) != len(bounds) or bounds[-2] >= ci.uncompressed_size:
        raise _Unreadable("its message index is damaged")

    # (lo, hi, cut) byte ranges to read, each covering whole records or one cut record.
    reads: list[tuple[int, int, bool]] = []
    run_lo = run_hi = -1
    for pos in mine_sorted:
        nxt = bounds[at[pos] + 1]
        limit = None
        if prefix:
            want = prefix.get(owner[pos][0])
            if want is not None and nxt - pos > _MESSAGE_HEAD + want + _PREFIX_SLACK:
                limit = _MESSAGE_HEAD + want
        if limit is not None:
            if run_lo >= 0:
                reads.append((run_lo, run_hi, False))
                run_lo = -1
            reads.append((pos, pos + limit, True))
        elif run_lo >= 0 and run_hi == pos:
            run_hi = nxt
        else:
            if run_lo >= 0:
                reads.append((run_lo, run_hi, False))
            run_lo, run_hi = pos, nxt
    if run_lo >= 0:
        reads.append((run_lo, run_hi, False))

    def head_at(at: int) -> bytes:
        return pread(fd, _RECORD.size, records_at + at)

    out = []
    unpack_record = _RECORD.unpack_from
    unpack_message = _MESSAGE.unpack_from
    i, n_mine = 0, len(mine_sorted)
    for lo, hi, cut in reads:
        buf = pread(fd, hi - lo, records_at + lo)
        n_buf = len(buf)
        if n_buf != hi - lo:
            raise _Unreadable("it is cut short")
        while i < n_mine and mine_sorted[i] < hi:
            pos = mine_sorted[i]
            i += 1
            rel = pos - lo
            op, length = unpack_record(buf, rel)
            if op != _OP_MESSAGE:
                raise _Unreadable("its message index is damaged")
            cid, seq, log_time, publish_time = unpack_message(buf, rel + 9)
            end = rel + 9 + length
            if (cid, log_time) != owner[pos] or (end > n_buf and not cut):
                raise _Unreadable("its message index is damaged")
            _check_reaches(head_at, lo + end, bounds[at[pos] + 1])
            out.append((log_time, pos, cid, seq, publish_time,
                        buf[rel + _MESSAGE_HEAD:end], length - 22,
                        records_at + pos + _MESSAGE_HEAD))
    return out


def _check_reaches(head_at, end: int, nxt: int) -> None:
    """Raise :class:`_Unreadable` unless the message that ends at ``end`` is
    followed by the one its index lists next, at ``nxt``, with nothing but
    schemas and channels in between: its length, or the index, is damaged.
    ``head_at`` reads the start of the record at an offset."""
    while end != nxt:
        head = head_at(end) if end < nxt else b""
        if len(head) < _RECORD.size or head[0] == _OP_MESSAGE:
            raise _Unreadable("a message there hasn't the size its index says")
        end += _RECORD.size + _RECORD.unpack(head)[1]


def _index_owners(index: bytes, ci, wanted) -> tuple[list[int], list[int], dict[int, tuple[int, int]]]:
    """(every indexed record offset, the wanted channels' offsets), both
    sorted, and each wanted offset's ``(channel id, log time)``."""
    base = ci.chunk_start_offset + ci.chunk_length
    every: list[int] = []
    mine: list[int] = []
    owner: dict[int, tuple[int, int]] = {}
    for cid, at in ci.message_index_offsets.items():
        pairs = _index_pairs(index, at - base, cid)
        offsets = pairs[1::2]
        every.extend(offsets)
        if cid in wanted:
            mine.extend(offsets)
            owner.update(zip(offsets, zip(repeat(cid), pairs[::2])))
    every.sort()
    mine.sort()
    return every, mine, owner


def checked_records(compression: str, data, size: int, crc: int, size_in_index: int) -> memoryview:
    """The records in a chunk's ``data``, once they have the size and the CRC (0: none stored) the chunk
    says. Whatever takes records out of a chunk goes through here: a changed byte raises, as a
    ``ValueError`` that says what is wrong in a few words."""
    if size != size_in_index:  # one of the two is damaged, and it's what gets allocated
        raise _Unreadable("it hasn't the size its index says")
    if compression:
        data = _decompress(compression, data, size)
    elif len(data) != size:
        raise _Unreadable("it hasn't the size its index says")
    if crc and zlib.crc32(data) != crc:
        raise _Unreadable("its checksum doesn't match")
    return memoryview(data)


def _decompress(compression: str, data, size: int) -> bytes:
    try:
        if compression == "zstd":
            import zstandard
            try:
                out = zstandard.ZstdDecompressor().decompress(bytes(data), max_output_size=size)
            except MemoryError:  # for the size it says, which is damaged if this takes less
                out = zstandard.ZstdDecompressor().decompressobj().decompress(bytes(data))
        else:
            import lz4.frame
            out = lz4.frame.decompress(bytes(data))
    except MemoryError:
        raise
    except Exception as e:  # ZstdError; lz4 raises RuntimeError
        raise _Unreadable("it doesn't decompress") from e
    if len(out) != size:
        raise _Unreadable("it doesn't decompress to its recorded size")
    return out
