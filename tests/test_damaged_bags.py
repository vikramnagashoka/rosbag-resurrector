"""A damaged bag is named, with where the damage is and what to do.

Before: chunk checksums were never compared, so one flipped bit gave wrong
values or missing rows, a health score of 100 and an export that said it
worked. A chunk that didn't decompress ended in the decompressor's traceback,
without the file's name, and stopped a whole folder; an index-less or cut-off
bag printed the reader's internals; a log time past 2262 was reported as a
bug in Resurrector.
"""

from __future__ import annotations

import json
import os
import re
import struct
import sys
import time
import zlib
from types import SimpleNamespace

import pytest
import zstandard
from fastapi.testclient import TestClient
from mcap._chunk_builder import ChunkBuilder
from mcap.reader import make_reader
from mcap.records import Chunk, Schema
from mcap.writer import CompressionType, IndexType, Writer
from typer.testing import CliRunner

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.cli.main import app
from resurrector.core.bag_diff import diff_bags
from resurrector.core.contract import Contract, check_contract
from resurrector.core.exceptions import DamagedBagError, ImpossibleTimeError, UnreadableBagError
from resurrector.core.invocation import command_line
from resurrector.core.qc import run_qc
from resurrector.core.trim import trim_to_mcap
from resurrector.ingest import fast_mcap, parser
from resurrector.ingest.indexer import BagIndex
from resurrector.ingest.scanner import SAID, scan_path
from tests.fixtures.cli_logging import restored_logging
from tests.fixtures.ros2_definitions import DEFINITIONS
from tests.test_images import raw_msg

START = 1_700_000_000 * 10**9
POINT = "float64 x\nfloat64 y\nfloat64 z\n"
CODECS = [CompressionType.ZSTD, CompressionType.LZ4, CompressionType.NONE]


def write_bag(path, *, compression=CompressionType.ZSTD, chunk_size=8000, seconds=8.0, last_time=None,
              one_after_the_other=False, late=0, set_back=0, **writer):
    """/a at 100 Hz (x counts up, y doubles it) and /b at 10 Hz, several seconds a chunk.
    ``one_after_the_other``: /a for the first half and /b for the second.
    ``late``: every 7th message has a time that much earlier than its place, so chunks overlap.
    ``set_back``: so much is the clock set back halfway."""
    with open(path, "wb") as f:
        w = Writer(f, compression=compression, chunk_size=chunk_size, **writer)
        w.start(profile="ros2", library="test")
        schema = w.register_schema("geometry_msgs/msg/Point", "ros2msg", POINT.encode())
        a, b = (w.register_channel(t, "cdr", schema) for t in ("/a", "/b"))
        n = int(seconds * 100)
        for i in range(n):
            t = START + i * 10**7 - (late + 1 if late and i % 7 == 3 and i > 60 else 0) - (set_back if i >= n / 2 else 0)
            if last_time is not None and i == n - 1:
                t = last_time
            data = b"\0\1\0\0" + struct.pack("<3d", i, 2 * i, 0.5)
            w.add_message(b if one_after_the_other and i >= n / 2 else a, log_time=t, publish_time=t, data=data)
            if i % 10 == 0 and not one_after_the_other:
                w.add_message(b, log_time=t, publish_time=t, data=data)
        w.finish()
    return path


def summary(path):
    with open(path, "rb") as f:
        return make_reader(f).get_summary()


def damage(path, chunk=1, at=0.5, span=1):
    """Flip the bits of ``span`` bytes inside a chunk; its times in seconds from the start."""
    ci = sorted(summary(path).chunk_indexes, key=lambda c: c.message_start_time)[chunk]
    data = bytearray(path.read_bytes())
    pos = ci.chunk_start_offset + int(ci.chunk_length * at)
    for i in range(pos, pos + span):
        data[i] ^= 0xFF
    path.write_bytes(bytes(data))
    return (ci.message_start_time - START) / 1e9, (ci.message_end_time - START) / 1e9


@pytest.fixture
def bag(tmp_path):
    folder = tmp_path / "bags"
    folder.mkdir()
    return write_bag(folder / "run.mcap")


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    SAID.get().clear()
    with restored_logging():
        yield


def cli(*args):
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "2000"})


# ---------------------------------------------------------------- reading


@pytest.mark.parametrize("compression", CODECS)
def test_a_damaged_chunk_is_an_error_that_says_where(tmp_path, compression):
    """Would have caught: wrong values, a health score of 100."""
    path = write_bag(tmp_path / "run.mcap", compression=compression)
    first, last = damage(path)
    sec = (first + last) / 2
    # The damaged message is one of /a's, or the read is of /b alone.
    for read in (BagFrame(path).health_report, BagFrame(path)["/a"].to_polars, BagFrame(path)["/b"].to_polars,
                 BagFrame(path).time_slice(sec, sec + 0.01)["/a"].to_polars,
                 lambda: list(BagFrame(path)["/b"].iter_messages())):
        with pytest.raises(DamagedBagError) as e:
            read()
        assert first - 0.001 <= e.value.start_sec <= first and last <= e.value.end_sec <= last + 0.001
        assert str(path) in str(e.value) and f"{e.value.start_sec:.3f} s to {e.value.end_sec:.3f} s" in str(e.value)


@pytest.mark.parametrize("how", [
    "csv", "parquet", "hdf5", "numpy", "split", "synced csv", "sync eager", "sync streaming",
])
def test_reading_every_topic_checks_uncompressed_chunks_too(tmp_path, how):
    """Would have caught: an export of a whole bag with a flipped bit that wrote
    the wrong value and said it worked, because each topic was read on its own."""
    def read(path):
        bf = BagFrame(path)
        out = str(tmp_path / f"out-{path.stem}")
        if how.startswith("sync "):
            return bf.sync(["/a", "/b"], engine=how.split()[1])
        if how == "split":
            return bf.export(format="csv", output=out, split={"train": 0.5, "test": 0.5}, split_strategy="random")
        return bf.export(format=how.split()[-1], output=out, sync=how.startswith("synced"))

    read(write_bag(tmp_path / "good.mcap", compression=CompressionType.NONE))
    path = write_bag(tmp_path / "bad.mcap", compression=CompressionType.NONE)
    first, last = damage(path)
    with pytest.raises(DamagedBagError) as e:
        read(path)
    assert first - 0.001 <= e.value.start_sec <= first and last <= e.value.end_sec <= last + 0.001


def test_an_export_checks_each_chunk_once(tmp_path, monkeypatch):
    """Two topics, one checksum pass: a camera's megabytes aren't read again for every other topic."""
    path = write_bag(tmp_path / "run.mcap", compression=CompressionType.NONE)
    passes = []
    monkeypatch.setattr(fast_mcap, "zlib", SimpleNamespace(
        crc32=lambda data, start=0: passes.append(1) or zlib.crc32(data, start)))
    bf = BagFrame(path)
    bf.export(format="csv", output=str(tmp_path / "all"))
    assert len(passes) == len(summary(path).chunk_indexes) > 3
    passes.clear()
    BagFrame(path).export(["/b"], format="csv", output=str(tmp_path / "one"))
    assert not passes  # the same file, checked already
    os.utime(path, (1, 1))
    BagFrame(path).export(["/b"], format="csv", output=str(tmp_path / "again"))
    assert len(passes) == len(summary(path).chunk_indexes)


def test_a_chunk_is_checked_a_piece_at_a_time(tmp_path, monkeypatch):
    """Would catch: a bag in one uncompressed chunk of gigabytes, held in memory to read its IMU."""
    path = write_bag(tmp_path / "run.mcap", compression=CompressionType.NONE)
    monkeypatch.setattr(fast_mcap, "_PIECE", 1000)
    longest = []
    monkeypatch.setattr(fast_mcap, "zlib", SimpleNamespace(
        crc32=lambda data, start=0: longest.append(len(data)) or zlib.crc32(data, start)))
    assert len(BagFrame(path)["/b"].to_polars()) and max(longest) == 1000


@pytest.mark.parametrize("compression", CODECS)
def test_the_rest_of_the_bag_still_reads(tmp_path, compression):
    """The error says a time range that leaves the damage out works, so it has to."""
    path = write_bag(tmp_path / "run.mcap", compression=compression)
    whole = BagFrame(path)["/a"].to_polars()
    damage(path)
    bf = BagFrame(path)
    with pytest.raises(DamagedBagError) as e:
        bf.health_report()
    start, end = e.value.start_sec, e.value.end_sec
    before = bf.time_slice(0, start)["/a"].to_polars()
    after = bf.time_slice(end, bf.duration_sec)["/a"].to_polars()
    sec = (whole["timestamp_ns"] - START) / 1e9
    assert before.equals(whole.filter(sec < start)) and before.height
    assert after.equals(whole.filter(sec >= end)) and after.height


@pytest.mark.parametrize("compression", CODECS)
def test_a_damaged_message_index_costs_nothing(tmp_path, compression):
    """The records are all there; the index only says where. Would have caught:
    one topic unreadable in a bag that reads fine as a whole, and a health
    check, which takes each topic's usual rate from the index, stopping at it."""
    path = write_bag(tmp_path / "run.mcap", compression=compression)
    good = {t: BagFrame(path)[t].to_polars() for t in ("/a", "/b")}
    health = BagFrame(path).health_report()
    ci = summary(path).chunk_indexes[1]
    data = bytearray(path.read_bytes())
    index = ci.chunk_start_offset + ci.chunk_length
    for damage_at, junk in (
        (range(index, index + 200), b"\xff"),  # not index records at all
        (range(index + 11, index + 12), b"\x20"),  # /a's holds 2 messages, says one of its two lengths
        (range(index + 23, index + 24), b"\x01"),  # its first message starts a byte further
        (range(index + 26, index + 27), b"\xff"),  # or past the chunk's end
    ):
        broken = bytearray(data)
        for i in damage_at:
            broken[i] = junk[0]
        path.write_bytes(bytes(broken))
        for topic, table in good.items():
            assert BagFrame(path)[topic].to_polars().equals(table), (topic, damage_at)
        report = BagFrame(path).health_report()
        assert (report.score, report.issues) == (health.score, health.issues), damage_at


def test_a_bag_without_checksums_says_so_in_every_health_report(bag, client):
    """rosbag2 records none by default, so there a changed value can't be told from a real one.
    Would catch: only the terminal's table saying it, and an agent or a script told of no issue."""
    plain = write_bag(bag.with_name("plain.mcap"), enable_crcs=False)
    assert client.post("/api/scan", params={"path": str(bag.parent)}).json()["indexed"] == 2
    ids = {b["path"]: b["id"] for b in client.get("/api/bags").json()}
    for path, says in ((bag, False), (plain, True)):
        reports = {
            "Python": str([i.message for i in BagFrame(path).health_report().issues]),
            "a time slice": str([i.message for i in BagFrame(path).time_slice(1, 5).health_report().issues]),
            "terminal": cli("health", path).output,
            "--json": cli("health", path, "--json", "-").stdout,
            "qc": cli("qc", path).output,
            "agent": str(tools.call("health_check", {"bag": str(path)})),
            "agent, one topic": str(tools.call("health_check", {"bag": str(path), "topics": ["/a"]})),
            "dashboard": client.get(f"/api/bags/{ids[str(path)]}/health").text,
        }
        assert {where: "stores no chunk checksums" in text for where, text in reports.items()} == dict.fromkeys(reports, says)
        assert BagFrame(path).health_report().score == 100
        assert cli("qc", path, "--fail-on-error").exit_code == 0


def changed(monkeypatch, path, at=400, writer=None, **fields):
    """A bag without checksums whose ``at``-th message has other ``fields``
    than its index: what a flipped bit in its record leaves."""
    seen, landed = 0, 0

    def damage(data, pos=0):
        """The records in ``data`` from ``pos`` on, the ``at``-th message changed."""
        nonlocal seen, landed
        data = bytearray(data)
        while pos + 9 <= len(data):
            opcode, length = struct.unpack_from("<BQ", data, pos)
            if opcode == 0x05:  # a message
                seen += 1
                if seen == at:
                    for name, value in fields.items():
                        layout, offset = {"channel_id": ("<H", 0), "log_time": ("<Q", 6), "length": ("<Q", -8)}[name]
                        struct.pack_into(layout, data, pos + 9 + offset, value)
                        landed += 1
            pos += 9 + length
        return bytes(data)

    end = ChunkBuilder.end
    with monkeypatch.context() as m:
        m.setattr(ChunkBuilder, "end", lambda chunk: damage(end(chunk)))  # before it's compressed
        write_bag(path, enable_crcs=False, **writer)
    if not seen:  # a file without chunks
        magic = 8
        path.write_bytes(damage(path.read_bytes(), magic))
    assert landed == len(fields), "the bag isn't damaged, so nothing below tests anything"
    return path


@pytest.mark.parametrize("compression", CODECS)
@pytest.mark.parametrize("fields, why", [
    ({"log_time": 2**63 + 5}, "another time"),
    ({"log_time": START + 9 * 10**9}, "another time"),  # a second past the bag's end
    ({"log_time": START}, "another time"),
    ({"channel_id": 2}, "isn't there"),  # /b's
    ({"channel_id": 77}, "isn't there"),  # nobody's
], ids=["year 2262", "past the end", "at the start", "other topic", "no topic"])
def test_a_changed_time_or_topic_shows_without_checksums(tmp_path, monkeypatch, compression, fields, why):
    """Would have caught: a crash in health, a row in the year 2316, and a
    message that left its topic without a word. rosbag2 writes no checksums,
    but each chunk's index holds the times and topics a second time."""
    path = changed(monkeypatch, tmp_path / "run.mcap", **fields, writer={"compression": compression})
    bf = BagFrame(path)
    reads = {
        "one topic": bf["/a"].to_polars, "health": bf.health_report, "sync": lambda: bf.sync(["/a", "/b"]),
        "streaming": lambda: bf.sync(["/a", "/b"], engine="streaming"),
        "export": lambda: bf.export(format="csv", output=str(tmp_path / "out")),
    }
    for how, read in reads.items():
        with pytest.raises(DamagedBagError, match=why) as e:
            read()
        assert str(path) in str(e.value) and "s to " in str(e.value), how
    assert not (tmp_path / "out").exists()
    assert bf["/b"].to_polars().height == 80  # its own messages are all where its index says
    last = bf.time_slice(e.value.end_sec, bf.duration_sec)["/a"].to_polars()
    assert last.height and last["x"][-1] == 799


@pytest.mark.parametrize("fields, why", [
    ({"channel_id": 77}, "on a channel the bag doesn't have"),
    ({"channel_id": 2}, "messages of /a where its index counts 800"),
])
def test_a_changed_topic_shows_in_a_file_without_chunks(tmp_path, monkeypatch, fields, why):
    path = changed(monkeypatch, tmp_path / "run.mcap", **fields, writer={"use_chunking": False})
    for read in (BagFrame(path)["/a"].to_polars, BagFrame(path).health_report):
        with pytest.raises(DamagedBagError, match=why):
            read()


MESSAGE = 22 + 4 + 24  # the length of write_bag's message records


@pytest.mark.parametrize("compression", CODECS)
@pytest.mark.parametrize("length", [MESSAGE - 1, MESSAGE + 1, MESSAGE + 2**40])
@pytest.mark.parametrize("at", [2, 300])  # /b's first message, and one of /a
def test_a_changed_length_shows_without_checksums(tmp_path, monkeypatch, compression, length, at):
    """Would catch: a message read a byte short or long, with 0.5 as another number, and a health check that finds nothing."""
    path = changed(monkeypatch, tmp_path / "run.mcap", at=at, length=length, writer={"compression": compression})
    topic = "/b" if at == 2 else "/a"
    for read in (BagFrame(path)[topic].to_polars, BagFrame(path).health_report, lambda: BagFrame(path).sync(["/a", "/b"])):
        with pytest.raises(DamagedBagError, match="its data from"):
            read()


@pytest.mark.parametrize("compression", CODECS)
def test_health_and_a_topic_agree_when_another_topics_index_is_damaged(tmp_path, monkeypatch, compression):
    """Would catch: a score of 100 for a bag of which /a can't be read, as /b's damaged index in the
    same chunk had health skip the comparison of all of them."""
    path = changed(monkeypatch, tmp_path / "run.mcap", at=400, log_time=START, writer={"compression": compression})
    with pytest.raises(DamagedBagError) as e:
        BagFrame(path)["/a"].to_polars()
    ci = next(c for c in summary(path).chunk_indexes if (c.message_start_time - START) / 1e9 == pytest.approx(e.value.start_sec, abs=0.02))
    data = bytearray(path.read_bytes())
    at = ci.message_index_offsets[2]
    data[at + 9:at + 60] = b"\xff" * 51
    path.write_bytes(bytes(data))
    for read in (BagFrame(path)["/a"].to_polars, BagFrame(path).health_report):
        with pytest.raises(DamagedBagError, match="another time"):
            read()


@pytest.mark.parametrize("checksums", [True, False])
@pytest.mark.parametrize("compression", CODECS)
def test_a_chunk_that_says_another_length_is_damaged(tmp_path, compression, checksums):
    """Would catch: health 100 for a bag whose topics can't be read together. The chunk's checksum
    covers its records, not the field that says how long they are."""
    path = write_bag(tmp_path / "run.mcap", compression=compression, enable_crcs=checksums)
    ci = summary(path).chunk_indexes[1]
    flip_at = ci.chunk_start_offset + 9 + 8 + 8 + 8 + 4 + 4 + len(ci.compression)  # the length of its records
    data = bytearray(path.read_bytes())
    data[flip_at] ^= 0x10
    path.write_bytes(bytes(data))
    bf = BagFrame(path)
    for read in (bf["/a"].to_polars, bf["/b"].to_polars, bf.health_report, lambda: bf.sync(["/a", "/b"])):
        with pytest.raises(DamagedBagError, match="its data from"):
            read()


@pytest.mark.parametrize("writer", [{}, {"use_chunking": False}, {"index_types": IndexType.NONE}],
                         ids=["chunks", "no chunks", "no index of them"])
def test_an_index_that_counts_a_topic_it_doesnt_list(tmp_path, writer):
    """Would catch: a bag with one topic fewer, and no word of it, for one changed bit in the index's
    list of topics."""
    path = write_bag(tmp_path / "run.mcap", enable_crcs=False, **writer)
    record = struct.pack("<HHI", 2, 1, 2) + b"/b"  # channel 2 with schema 1, "/b"
    data = bytearray(path.read_bytes())
    data[data.rindex(record)] = 3  # its number
    path.write_bytes(bytes(data))
    with pytest.raises(UnreadableBagError, match="no usable index"):
        BagFrame(path).metadata


def flip(path, find, at, value):
    """Overwrite a byte of the file's last ``find``, ``at`` bytes into it."""
    data = bytearray(path.read_bytes())
    data[data.rindex(find) + at] = value
    path.write_bytes(bytes(data))


def test_an_index_without_a_checksum_is_checked_against_the_file(tmp_path):
    """Would have caught: "This is a bug in Resurrector" for an entry that
    points past the end of the file, and a chunk nobody missed, in any time range."""
    path = write_bag(tmp_path / "run.mcap", enable_crcs=False)
    good = path.read_bytes()
    ci = summary(path).chunk_indexes[1]
    entry = struct.pack("<QQQ", ci.message_start_time, ci.message_end_time, ci.chunk_start_offset)
    flip(path, entry, 16 + 6, 1)  # the chunk starts 280 TB into the file
    with pytest.raises(UnreadableBagError, match="no usable index.*mcap recover"):
        BagFrame(path).metadata
    path.write_bytes(good)
    flip(path, entry, -9, 0x3F)  # not a chunk index record any more, so it is skipped
    with pytest.raises(UnreadableBagError, match="no usable index.*mcap recover"):  # which finds that chunk too
        BagFrame(path).metadata


@pytest.mark.parametrize("writer, op", [({"index_types": IndexType.NONE}, 0x06), ({"use_chunking": False}, 0x05)],
                         ids=["a chunk", "a message"])
def test_a_record_of_a_damaged_type_is_missed_without_an_index(tmp_path, monkeypatch, writer, op):
    """Would catch: 676 of 800 rows, a score of 100 and a diff, for a file in which nothing points at
    the chunk whose type byte is damaged, so that readers pass it over as one they don't know. And "all
    of its data is damaged" for 1 message of 880."""
    good = write_bag(tmp_path / "good.mcap", **writer)
    path = write_bag(tmp_path / "bad.mcap", **writer)
    data, at, found = bytearray(path.read_bytes()), 8, []
    while at < len(data) - 8:
        if data[at] == op:
            found.append(at)
        at += 9 + struct.unpack_from("<Q", data, at + 1)[0]
    data[found[len(found) // 2]] ^= 0x5A
    path.write_bytes(bytes(data))
    bf = BagFrame(path)
    for read in (bf["/a"].to_polars, bf.health_report, bf.time_slice(1, 2).health_report,
                 bf.time_slice(1, 2)["/a"].to_polars, lambda: diff_bags(good, path)):
        with pytest.raises(DamagedBagError, match=(
                r"some of its messages are missing, and nothing tells which \(it holds [0-9,]+ (chunks|messages) "
                r"where its index counts [0-9,]+\)\. Copy the bag again .* mcap recover")):
            read()
    # As on Windows, where the mcap reader does the reading.
    monkeypatch.setattr(fast_mcap, "can_read", lambda summary: False)
    for read in (BagFrame(path)["/a"].to_polars, BagFrame(path).health_report):
        with pytest.raises(DamagedBagError, match="its index counts [0-9,]+ messages of /[a-z]+ and leads to"):
            read()
    assert BagFrame(good)["/a"].to_polars().height == 800


HALF, FAR, SEC = 5 * 10**8, 2**37, 10**9
# What a damaged start or end of a chunk can be: the function gives both from the real ones.
WRONG_TIMES = {
    "starts later": lambda s, e: (s + HALF, e), "ends earlier": lambda s, e: (s, e - HALF),
    "starts after its end": lambda s, e: (s + FAR, e), "ends before its start": lambda s, e: (s, e - FAR),
    "both later": lambda s, e: (s + SEC, e + SEC), "both earlier": lambda s, e: (s - SEC, e - SEC),
    "far away": lambda s, e: (s + 2**62, e + 2**62), "not given": lambda s, e: (0, 0),
}
HARMLESS = {"starts earlier": lambda s, e: (s - FAR, e), "ends later": lambda s, e: (s, e + FAR)}


def records(path, op):
    """Where the content of each record of a kind starts, outside of chunks."""
    data, at, found = path.read_bytes(), 8, []
    while at < len(data) - 8:
        if data[at] == op:
            found.append(at + 9)
        at += 9 + struct.unpack_from("<Q", data, at + 1)[0]
    return found


def change_times(path, at, wrong):
    """Change the two times at ``at``; the real ones, in seconds from the start."""
    data = bytearray(path.read_bytes())
    was = struct.unpack_from("<QQ", data, at)
    struct.pack_into("<QQ", data, at, *wrong(*was))
    path.write_bytes(bytes(data))
    return tuple((t - START) / 1e9 for t in was)


def middle(places):
    return places[len(places) // 2]


def everything(path, folder, ranges):
    """What each reader of the bag gives, or the error it ends in, for all of it and for parts."""
    bf, out = BagFrame(path), {}

    def trimmed(a, b, to):
        trim_to_mcap(path, to, a or 0.0, 100.0 if b is None else b)
        return BagFrame(to)["/a"].to_polars().rows()

    def exported(part, to):
        part.export(output=str(to), format="csv")
        return [f.read_text() for f in sorted(to.glob("*.csv"))]

    def health(part):
        report = part.health_report()
        return report.score, [i.message for i in report.issues if i.check_name != "damaged_file"]
    for a, b in [(None, None), *ranges]:
        part = bf if a is b is None else bf.time_slice(a, b)
        to = folder / f"{path.parent.name}-{a}-{b}"
        for name, read in {
            "rows": lambda: [part[t].to_polars().rows() for t in ("/a", "/b")],
            "messages": lambda: [(m.timestamp_ns, m.data["x"]) for m in part["/b"].iter_messages()],
            "chunks": lambda: [r for c in part["/a"].iter_chunks(50) for r in c.rows()],
            "sync": lambda: repr(part.sync(["/a", "/b"]).rows()),  # as text: it has NaN, which equals nothing
            "health": lambda: health(part),
            "export": lambda: exported(part, to),
            "trim": lambda: trimmed(a, b, to / "cut.mcap"),
        }.items():
            try:
                out[name, a, b] = read()
            except DamagedBagError as e:
                out[name, a, b] = e
    out["times"] = bf.metadata.start_time_ns, bf.metadata.end_time_ns
    out["counts"] = [(t.name, t.message_count) for t in bf.metadata.topics]
    return out


def two_bags(tmp_path, **options):
    """The same bag twice, in folders of their own: one to damage."""
    paths = [tmp_path / d / "run.mcap" for d in ("good", "bad")]
    for p in paths:
        p.parent.mkdir()
        write_bag(p, chunk_size=15000, **options)
    return paths


def warned(caplog):
    return [r.message for r in caplog.records if "wrong times" in r.message]


def faults(path):
    """What the health report says of the file itself."""
    return [i.message for i in BagFrame(path).health_report().issues if i.check_name == "damaged_file"]


@pytest.mark.parametrize("late", [0, HALF], ids=["in order", "late messages"])
@pytest.mark.parametrize("wrong", WRONG_TIMES | HARMLESS)
def test_wrong_times_in_a_chunks_header_without_an_index(tmp_path, caplog, wrong, late):
    """The checksum holds, so the messages are right, and theirs are the times
    to go by. Would catch: a time range that lacks half a second without a
    word, and a bag with nothing wrong in its messages that can't be read."""
    good, bad = two_bags(tmp_path, index_types=IndexType.NONE, late=late)
    first, last = change_times(bad, middle(records(bad, 0x06)), (WRONG_TIMES | HARMLESS)[wrong])
    ranges = [(first - 0.1, last + 0.1), (first + 0.05, first + 0.2), (last - 0.2, last), (0, first), (last + 0.01, None)]
    assert everything(bad, tmp_path, ranges) == everything(good, tmp_path, ranges)
    assert not diff_bags(good, bad).has_changes
    assert len(warned(caplog)) == len(faults(bad)) == (wrong not in HARMLESS)


@pytest.mark.parametrize("compression", CODECS)
def test_a_writer_that_leaves_out_chunk_times(tmp_path, caplog, compression):
    """All 0, in a file without an index. Would catch: an empty time range."""
    good, bad = two_bags(tmp_path, index_types=IndexType.NONE, compression=compression, enable_crcs=False)
    for at in records(bad, 0x06):
        change_times(bad, at, WRONG_TIMES["not given"])
    ranges = [(1.0, 2.0), (1.4, 1.5), (7.0, None)]
    assert everything(bad, tmp_path, ranges) == everything(good, tmp_path, ranges)
    assert not warned(caplog) and not faults(bad)


@pytest.mark.parametrize("pread", [True, False], ids=["", "as on Windows"])
@pytest.mark.parametrize("crc", [True, False], ids=["checksums", "none"])
@pytest.mark.parametrize("headers", [True, False], ids=["headers too", "index only"])
@pytest.mark.parametrize("some", [1, 2], ids=["all", "every other"])
def test_a_writer_that_leaves_chunk_times_out_of_the_index(tmp_path, caplog, monkeypatch, pread, crc, headers, some):
    """Would catch: 0 rows for a time range, without a word, or with one that says that none is left out."""
    if not pread:
        monkeypatch.delattr(os, "pread")
    good, bad = two_bags(tmp_path, enable_crcs=crc, compression=CompressionType.NONE)
    chunks = records(bad, 0x08)
    for at in chunks[::some] + (records(bad, 0x06) if headers else []):
        change_times(bad, at, WRONG_TIMES["not given"])
    data = bytearray(bad.read_bytes())
    if crc:
        start = struct.unpack_from("<Q", data, len(data) - 28)[0]
        struct.pack_into("<I", data, len(data) - 12, zlib.crc32(data[start:-12]))
        bad.write_bytes(bytes(data))
    ranges = [(1.0, 2.0), (1.4, 1.5), (7.0, None)]
    assert everything(bad, tmp_path, ranges) == everything(good, tmp_path, ranges)
    assert len(warned(caplog)) == 1 and f"in its index for {len(chunks[::some])} chunk" in faults(bad)[0]


@pytest.mark.parametrize("crc", [True, False], ids=["checksums", "none"])
def test_health_says_that_a_file_has_wrong_times(tmp_path, crc):
    """Wherever health is shown. The messages are all there, so no score or gate changes. The wrong entry is the
    second, which starts and ends between its neighbours: only a read of the whole file shows it."""
    good, bad = two_bags(tmp_path, enable_crcs=crc, compression=CompressionType.NONE)
    change_times(bad, records(bad, 0x08)[1], lambda s, e: (s + SEC // 10, e - SEC // 10))
    data = bytearray(bad.read_bytes())
    if crc:
        start = struct.unpack_from("<Q", data, len(data) - 28)[0]
        struct.pack_into("<I", data, len(data) - 12, zlib.crc32(data[start:-12]))
        bad.write_bytes(bytes(data))
    says = "This file has wrong times in its index for 1 chunk. The messages' own are used here"
    for path, want in ((good, 0), (bad, 1)):
        report = BagFrame(path).health_report()
        assert [i.severity.value for i in report.issues if i.message.startswith(says)] == ["warning"] * want
        out = tools.call("health_check", {"bag": str(path)})
        assert sum(i["message"].startswith(says) for i in out["issues"]) == want
        shown = CliRunner().invoke(app, ["health", str(path)], env={"COLUMNS": "400"}).output
        assert (says in " ".join(shown.split())) == want
        assert out["score"] == report.score == BagFrame(good).health_report().score
        for gate in (["qc", str(path)], ["health", str(path), "--json", "-"]):
            ran = CliRunner().invoke(app, gate)
            assert ran.exit_code == 0 and (says in " ".join(ran.output.split())) == want, ran.output


def test_health_of_a_part_before_what_is_lost(tmp_path):
    path = write_bag(tmp_path / "run.mcap", index_types=IndexType.NONE)
    data, at = bytearray(path.read_bytes()), middle(records(path, 0x06))
    data[at - 6] ^= 4  # the third byte of the record's length
    path.write_bytes(data)
    issues = BagFrame(path).time_slice(0, 1).health_report().issues
    assert [i.severity.value for i in issues if "of it can be found" in i.message] == ["warning"]


@pytest.mark.parametrize("compression", CODECS)
@pytest.mark.parametrize("wrong", [w for w in WRONG_TIMES if w != "not given"])
def test_wrong_times_in_a_chunks_header_and_no_checksum(tmp_path, compression, wrong):
    """Nothing tells whether the header or the messages are right: it's damaged there, and beside it the bag reads."""
    path = write_bag(tmp_path / "run.mcap", compression=compression, chunk_size=15000, index_types=IndexType.NONE,
                     enable_crcs=False)
    first, last = change_times(path, middle(records(path, 0x06)), WRONG_TIMES[wrong])
    bf = BagFrame(path)
    part = bf.time_slice(first - 0.1, last + 0.1)
    for read in (bf["/a"].to_polars, bf["/b"].to_polars, part["/a"].to_polars, lambda: list(part["/b"].iter_messages()),
                 lambda: part.sync(["/a", "/b"]), bf.health_report, part.health_report,
                 lambda: bf.export(output=str(tmp_path / "out")), lambda: diff_bags(path, path),
                 lambda: trim_to_mcap(path, tmp_path / "part.mcap", first - 0.1, last + 0.1)):
        with pytest.raises(DamagedBagError, match="its header has other times than its messages") as e:
            read()
    said = tools.call("health_check", {"bag": str(path)})
    assert "other times than its messages" in json.dumps(said)
    start, end = e.value.start_sec, e.value.end_sec
    shift = {"both later": (0, 1), "both earlier": (-1, 0)}.get(wrong, (0, 0))  # either may be where its messages are
    assert (start, end) == pytest.approx((first + shift[0], last + shift[1]), abs=0.002)
    # A range that lies wholly in the time the header leaves out: from it, the chunk isn't in the range.
    for a in (first + 0.05, last - 0.25):
        with pytest.raises(DamagedBagError, match="its header has other times than its messages"):
            BagFrame(path).time_slice(a, a + 0.2)["/a"].to_polars()
    # What the error says to do: read beside it.
    for a, b in ((0, start), (end, 8)):
        assert BagFrame(path).time_slice(a, b)["/a"].to_polars().height == sum(a <= i / 100 < b for i in range(800))


@pytest.mark.parametrize("indexed", [True, False], ids=["with an index", "without"])
@pytest.mark.parametrize("change", [lambda t: t ^ 2**63, lambda t: t ^ 2**62, lambda t: t + 2**40, lambda t: t - 2**40],
                         ids=["bit 63", "bit 62", "18 min later", "18 min earlier"])
def test_a_changed_time_of_a_message(tmp_path, change, indexed):
    """The error names the chunk it is in. Would catch: "from 1.400 s to
    1101.022 s is damaged" in a bag of 8 s, and nothing after it that reads."""
    path = write_bag(tmp_path / "run.mcap", compression=CompressionType.NONE, chunk_size=15000, enable_crcs=False,
                     index_types=IndexType.ALL if indexed else IndexType.NONE)
    chunk = middle(records(path, 0x06))
    data = bytearray(path.read_bytes())
    first, last = ((t - START) / 1e9 for t in struct.unpack_from("<QQ", data, chunk))
    t = START + round((first + last) * 50) * 10**7
    at = data.index(struct.pack("<Q", t), chunk + 16)
    struct.pack_into("<Q", data, at, change(t))
    path.write_bytes(bytes(data))
    for a, b in ((None, None), (first, last), ((t - START) / 1e9 - 0.01, (t - START) / 1e9 + 0.01)):
        with pytest.raises(DamagedBagError, match="time") as e:
            BagFrame(path).time_slice(a or 0, b)["/a"].to_polars()
        assert (e.value.start_sec, e.value.end_sec) == pytest.approx((first, last), abs=0.002)
    start, end = e.value.start_sec, e.value.end_sec
    assert BagFrame(path).time_slice(0, start)["/a"].to_polars().height == round(first * 100)
    assert BagFrame(path).time_slice(end, None)["/a"].to_polars().height == round(799 - last * 100)


@pytest.mark.parametrize("late", [0, HALF], ids=["in order", "late messages"])
@pytest.mark.parametrize("wrong", WRONG_TIMES | HARMLESS)
@pytest.mark.parametrize("where", ["a chunk's entry", "the first chunk's entry", "the statistics"])
@pytest.mark.parametrize("pread", [True, False], ids=["", "as on Windows"])
def test_wrong_times_in_an_index_without_a_checksum(tmp_path, caplog, monkeypatch, pread, where, wrong, late):
    """As rosbag2 writes them by default. Each chunk's own list of its messages
    says better. Would catch: 150 of 300 rows for a time range, without a
    word, and a bag that starts at another time."""
    good, bad = two_bags(tmp_path, enable_crcs=False, late=late, compression=CompressionType.NONE)
    entries = records(bad, 0x08)
    at = {"a chunk's entry": middle(entries), "the first chunk's entry": entries[0],
          "the statistics": records(bad, 0x0B)[0] + 26}[where]
    first, last = change_times(bad, at, (WRONG_TIMES | HARMLESS)[wrong])
    ranges = [(1.0, last + 0.1), (1.05, 1.3), (max(first, 1) + 0.1, max(first, 1) + 0.3), (last - 0.3, last)]
    if not pread:
        monkeypatch.delattr(os, "pread")
    got, right = everything(bad, tmp_path, ranges), everything(good, tmp_path, ranges)
    errors = {k for k, v in got.items() if isinstance(v, DamagedBagError)}
    assert {k: v for k, v in got.items() if k not in errors} == {k: v for k, v in right.items() if k not in errors}
    # Where chunks overlap, an entry whose times could be right is only found out while its messages are read.
    assert not errors or late and pread and where == "a chunk's entry" and wrong in ("starts later", "both later")
    assert errors or len(warned(caplog)) == len(faults(bad)) == 1


@pytest.mark.parametrize("chunked", [True, False], ids=["chunks", "no chunks"])
@pytest.mark.parametrize("order", [{}, {"late": HALF}, {"set_back": 3 * SEC}], ids=["in order", "late", "set back"])
def test_a_part_that_cant_be_found_has_messages_as_late_as_the_rest(tmp_path, caplog, order, chunked):
    """Past a record whose length is damaged, nothing can be found without an
    index. Would catch: a range before the damage without the late messages
    that came after it, or without the seconds that a clock went through twice.
    What is read beside that part comes with a warning: a clock set back only
    after the damage (it is at 0.5) doesn't show."""
    good, bad = two_bags(tmp_path, index_types=IndexType.NONE, use_chunking=chunked, **order)
    rows = BagFrame(good)["/a"].to_polars()
    places, data, read = records(good, 0x06 if chunked else 0x05), good.read_bytes(), 0
    for part in (0.6, 0.75, 0.9) if "set_back" in order else (0.45, 0.6, 0.75, 0.9):
        damaged = bytearray(data)
        damaged[places[int(len(places) * part)] - 6] ^= 4  # the third byte of the record's length
        bad.write_bytes(damaged)
        SAID.get().clear()
        for a in range(0, 80, 2):
            lo, hi = START + a * SEC // 10, START + (a + 3) * SEC // 10
            try:
                got = BagFrame(bad).time_slice(a / 10, (a + 3) / 10)["/a"].to_polars()
            except DamagedBagError as e:
                assert e.start_sec * SEC + START < hi
                continue
            assert got.rows() == rows.filter((rows["timestamp_ns"] >= lo) & (rows["timestamp_ns"] < hi)).rows(), (part, a)
            read += 1
        said = [r.message for r in caplog.records if "nothing after about" in r.message]
        assert len(said) == 1 and re.search(r"run.mcap is damaged, and nothing after about \d\.\d\d\d s of it", said[0])
        caplog.clear()
    assert read > (80 if not order else 60 if "late" in order else 3)


@pytest.mark.parametrize("kind", ["no index", "no message index", "as on Windows"])
@pytest.mark.parametrize("compression", CODECS)
@pytest.mark.parametrize("late", [0, HALF], ids=["in order", "late messages"])
def test_zeros_over_a_chunks_header(tmp_path, monkeypatch, kind, compression, late):
    """A block of the disk that was never written. Would catch: a chunk that looks as if it had no messages,
    and 79 of 100 rows for a time range, without a word."""
    good, bad = two_bags(tmp_path, compression=compression, late=late, index_types={
        "no index": IndexType.NONE, "no message index": IndexType.CHUNK}.get(kind, IndexType.ALL))
    if kind == "as on Windows":
        monkeypatch.delattr(os, "pread")
    rows, data, read = BagFrame(good)["/a"].to_polars(), good.read_bytes(), 0
    at = middle(records(good, 0x06))
    first, last = ((t - START) / 1e9 for t in struct.unpack_from("<QQ", data, at))
    # From: the record's start, its length, its times, its sizes. To: into the messages.
    for start, n in ((-9, 512), (-4, 64), (0, 64), (0, 512), (8, 512), (16, 512), (16, 32)):
        bad.write_bytes(data[:at + start] + bytes(n) + data[at + start + n:])
        for a, b in [(None, None), (first + 0.05, last - 0.05), *((t / 10, t / 10 + 0.5) for t in range(0, 80, 5))]:
            lo, hi = (START + round((a or 0) * SEC), START + (round(b * SEC) if b else 2**40))
            want = rows.filter((rows["timestamp_ns"] >= lo) & (rows["timestamp_ns"] < hi))
            try:
                got = BagFrame(bad).time_slice(a or 0, b)["/a"].to_polars()
            except DamagedBagError as e:
                assert a is None or e.start_sec < b and e.end_sec > a
                continue
            assert got.rows() == want.rows(), (start, n, a, b)
            read += 1
    assert read > 40  # of 126: beside that chunk, the bag reads


@pytest.mark.parametrize("kind", ["no message index", "as on Windows"])
@pytest.mark.parametrize("crc", [True, False], ids=["checksums", "none"])
def test_a_length_past_the_end_of_the_file(tmp_path, monkeypatch, kind, crc):
    """How long a chunk's compressed data is. Would catch: a MemoryError from the mcap reader, which reads that much."""
    path = write_bag(tmp_path / "run.mcap", chunk_size=15000, enable_crcs=crc,
                     index_types=IndexType.CHUNK if "index" in kind else IndexType.ALL)
    if kind == "as on Windows":
        monkeypatch.delattr(os, "pread")
    data, at = path.read_bytes(), middle(records(path, 0x06)) + 32 + len("zstd")
    good = BagFrame(path).time_slice(0, 1)["/a"].to_polars()
    for bit in range(64):
        damaged = bytearray(data)
        damaged[at + bit // 8] ^= 1 << bit % 8
        path.write_bytes(damaged)
        with pytest.raises(UnreadableBagError):
            BagFrame(path)["/a"].to_polars()
        assert BagFrame(path).time_slice(0, 1)["/a"].to_polars().equals(good)


def test_a_size_that_no_memory_holds():
    """Compressed data says how large it is unpacked, which a flipped bit can make any number. Would catch: a
    MemoryError, as if the computer had too little for this bag."""
    raw = os.urandom(1000)
    packed = zstandard.ZstdCompressor().compress(raw)
    assert packed[4] >> 6 == 1  # the size is in the next 2 bytes; 3: in 8
    damaged = packed[:4] + bytes([packed[4] | 0xC0]) + (2**60).to_bytes(8, "little") + packed[7:]
    with pytest.raises(MemoryError):
        zstandard.ZstdDecompressor().decompress(damaged)
    with pytest.raises(fast_mcap._Unreadable, match="decompress"):
        fast_mcap.checked_records("zstd", damaged, 1000, 0, 1000)
    assert fast_mcap.checked_records("zstd", packed, 1000, 0, 1000) == raw


@pytest.mark.parametrize("index", [IndexType.ALL, IndexType.CHUNK, IndexType.NONE], ids=["index", "chunks only", "none"])
@pytest.mark.parametrize("compression", CODECS)
@pytest.mark.parametrize("damaged", ["the definition of /a", "the definition of /b", "nothing", "/a's, which the third has"])
def test_a_lost_definition_is_looked_for_up_to_the_first_messages(tmp_path, monkeypatch, index, compression, damaged):
    """With the noRepeatedSchemas storage option. /b starts halfway, and /c has the type of /a and starts late.
    Would catch: all of the file read each time it is opened, 45 s a GB, for a definition that isn't further on."""
    path = tmp_path / "run.mcap"
    with open(path, "wb") as f:
        w = Writer(f, compression=compression, chunk_size=1000, index_types=index, repeat_schemas=False)
        w.start(profile="ros2")
        one = w.register_schema("demo/msg/One", "ros2msg", b"float64 one")
        a, b, c = w.register_channel("/a", "cdr", one), None, None
        for i in range(800):
            if i == 400:
                b = w.register_channel("/b", "cdr", w.register_schema("demo/msg/Two", "ros2msg", b"float64 two"))
            if i == 700:
                c = w.register_channel("/c", "cdr", one)
            if i == 55 and "third" in damaged:
                w._Writer__chunk_builder.add_schema(Schema(one, b"float64 one", "ros2msg", "demo/msg/One"))
            for ch in (a, b, c):
                if ch:
                    w.add_message(ch, START + i * 10**7, b"\0\1\0\0" + struct.pack("<d", i), START)
        w.finish()
    chunks = records(path, 0x06)
    half = next(k for k, at in enumerate(chunks) if struct.unpack_from("<Q", path.read_bytes(), at + 8)[0] >= START + 4 * SEC)
    if damaged != "nothing":
        data = bytearray(path.read_bytes())
        for k in [0, 1] if "third" in damaged else [half if "/b" in damaged else 0]:
            data[chunks[k] + 60] ^= 0xFF
        path.write_bytes(data)
    read, real = [], parser.StreamReader

    class Counting(real):
        @property
        def records(self):
            for r in super().records:
                read.append(r)
                yield r
    monkeypatch.setattr(parser, "StreamReader", Counting)
    lost = {t.topic: t.reason for t in BagFrame(path)._parser.undecodable_topics()}
    assert set(lost) == {"the definition of /a": {"/a", "/c"}, "the definition of /b": {"/b"}}.get(damaged, set())
    for why in lost.values():
        assert "its definition was in a damaged part of the bag" in why, why
    for topic, name in (("/b", "two"), ("/c", "one")):
        if topic not in lost:
            assert name in BagFrame(path).time_slice(7.5, None)[topic].to_polars().columns
    # What /b needs can be anywhere up to its first message, halfway.
    n = sum(isinstance(r, Chunk) for r in read)
    assert len(chunks) > 40 and n <= (half + 3 if "/b" in damaged or index != IndexType.ALL else 5), (n, half, len(chunks))


def test_times_found_by_reading_outlast_the_summary(tmp_path, caplog):
    """Only the last few summaries are kept, the times found by reading for
    many more files. Would catch: the header's times again, once two other
    bags were open; and a file read twice to find them."""
    good, bad = two_bags(tmp_path, index_types=IndexType.NONE)
    change_times(bad, middle(records(bad, 0x06)), WRONG_TIMES["both later"])
    others = [write_bag(tmp_path / f"{i}.mcap", seconds=1, index_types=IndexType.NONE) for i in range(3)]

    def rows(path):
        return [BagFrame(path).time_slice(a / 10, a / 10 + 0.1)["/a"].to_polars().rows() for a in range(80)]
    assert rows(bad) == rows(good)
    assert BagFrame(bad).metadata.duration_sec == BagFrame(good).metadata.duration_sec
    for other in others:
        BagFrame(other)["/a"].to_polars()
    assert rows(bad) == rows(good)
    assert len(warned(caplog)) == 1
    # Each answer that is read on its own says it, though the times were found before.
    for _ in range(2):
        assert "wrong times" in str(tools.call("read_series", {"bag": str(bad), "topic": "/a", "fields": ["x"]})["notes"])


@pytest.mark.parametrize("compression", CODECS)
def test_a_chunk_whose_size_isnt_the_indexs_is_damaged(tmp_path, compression):
    """Its checksum may be right, and the size is what gets allocated."""
    path = write_bag(tmp_path / "run.mcap", compression=compression)
    damage_its_size(path, 1)
    for read in (BagFrame(path)["/a"].to_polars, BagFrame(path).health_report, BagFrame(path)._parser.read_through):
        with pytest.raises(DamagedBagError, match="hasn't the size its index says"):
            read()


def test_an_uncompressed_chunk_with_two_lengths_is_damaged(tmp_path):
    """Such a chunk gives its length twice. Would catch: one message too few, with the second a message short."""
    path = write_bag(tmp_path / "run.mcap", compression=CompressionType.NONE, enable_crcs=False)
    ci = sorted(summary(path).chunk_indexes, key=lambda c: c.message_start_time)[1]
    data = bytearray(path.read_bytes())
    at = ci.chunk_start_offset + 9 + 28 + 4  # after the record's head, its times, size and checksum, and ""
    (length,) = struct.unpack_from("<Q", data, at)
    assert length == ci.uncompressed_size
    data[at:at + 8] = struct.pack("<Q", length - (9 + 22 + 28))
    path.write_bytes(bytes(data))
    bf = BagFrame(path)
    for read in (bf["/a"].to_polars, bf.health_report, bf._parser.read_through, lambda: list(bf._parser.iter_rows())):
        with pytest.raises(DamagedBagError, match="hasn't the size its index says"):
            read()


def test_a_message_between_two_the_index_lists_is_damage():
    """Would catch: a message passed over without a word, because the index has no entry for it."""
    message = struct.pack("<BQ", 5, 22) + bytes(22)
    schema = struct.pack("<BQ", 3, 10) + bytes(10)

    def reaches(*between):
        data = b"".join([*between, message])
        fast_mcap._check_reaches(lambda at: data[at:at + 9], 0, len(data) - len(message))

    reaches()
    reaches(schema, schema)
    for between in ([message], [schema, message], [schema[:-1]], [b"\x03"]):
        with pytest.raises(fast_mcap._Unreadable, match="hasn't the size its index says"):
            reaches(*between)


def test_bags_without_checksums_read_as_ever(tmp_path):
    """The comparison with the index finds nothing to say about a good bag."""
    want = BagFrame(write_bag(tmp_path / "crc.mcap"))["/a"].to_polars()
    for i, options in enumerate([{"compression": c} for c in CODECS] + [{"use_chunking": False}]):
        bf = BagFrame(write_bag(tmp_path / f"{i}.mcap", enable_crcs=False, **options))
        assert bf["/a"].to_polars().equals(want) and bf["/b"].to_polars().height == 80
        assert bf.health_report().score == 100


def test_a_damaged_index_is_an_error(bag):
    data = bytearray(bag.read_bytes())
    data[-60] ^= 0xFF
    bag.write_bytes(bytes(data))
    with pytest.raises(UnreadableBagError, match="no usable index.*mcap recover"):
        BagFrame(bag).metadata


@pytest.mark.parametrize("last_time", [2**63, 2**64 - 1])
def test_a_time_no_table_can_hold_is_named(tmp_path, last_time):
    """Would have caught: "This is a bug in Resurrector", and DuckDB's cast error."""
    path = write_bag(tmp_path / "run.mcap", last_time=last_time)
    bf = BagFrame(path)
    for read in (bf.health_report, bf["/a"].to_polars, lambda: bf.sync(["/a", "/b"]),
                 lambda: bf.export(["/a"], output=str(tmp_path / "out"))):
        with pytest.raises(ImpossibleTimeError, match="/a has a message at log time .* past the year 2262") as e:
            read()
    assert bf.time_slice(0, e.value.before_sec)["/a"].to_polars().height == 799  # all but that one
    assert bf["/b"].to_polars().height == 80


@pytest.mark.parametrize("seconds", [8.0, 40.0])  # judged by every message, or by a sample of the index
def test_the_agents_statistics_work_before_an_impossible_time(tmp_path, seconds):
    """Would have caught: topic_stats refusing the very window its own hint named,
    because the topic's usual interval was taken from the whole bag."""
    path = write_bag(tmp_path / "run.mcap", seconds=seconds, last_time=2**63)
    ctx = tools.make_context(tmp_path / "out")
    error = tools.call("topic_stats", {"bag": str(path), "topic": "/a"}, ctx)["error"]
    end = float(re.search(r"end=(\d+\.\d+)", error["hint"])[1])
    n = int(seconds * 100) - 1  # all but the last: x is 0, 1, 2 ... at 100 Hz
    stats = tools.call("topic_stats", {"bag": str(path), "topic": "/a", "end": end}, ctx)
    assert (stats["count"], stats["rate_hz"], stats["gaps"]) == (
        n, 100.0, {"count": 0, "threshold_sec": 0.02, "largest": []})
    assert (stats["fields"]["x"]["min"], stats["fields"]["x"]["max"]) == (0, n - 1)
    assert stats["fields"]["x"]["mean"] == pytest.approx((n - 1) / 2, rel=1e-12)


# ---------------------------------------------------------------- commands


@pytest.mark.parametrize("args", [
    ["info"], ["health"], ["quicklook"], ["info", "--json", "-"], ["health", "--json", "-"],
    ["quicklook", "--json", "-"], ["report"], ["export", "-o", "OUT"],
])
def test_commands_answer_with_one_line(bag, tmp_path, args):
    """Would have caught: ZstdError's traceback, with no file name in it."""
    damage(bag, span=40)
    result = cli(args[0], bag, *[str(tmp_path / "out") if a == "OUT" else a for a in args[1:]])
    text = result.output if "-" in args else result.stderr
    assert result.exit_code == 1 and "Traceback" not in result.output
    assert not isinstance(result.exception, Exception) or isinstance(result.exception, SystemExit)
    assert str(bag) in text and "is damaged" in text and "time range" in text
    assert "--start and --end of export and report, or time_slice(start, end) in Python" in text  # both ways to give one


def test_a_folder_goes_on_past_a_damaged_bag(bag):
    """Would have caught: health DIR stopping there, so later bags were never shown."""
    write_bag(bag.with_name("z_good.mcap"))
    damage(bag)
    result = cli("health", bag.parent)
    assert result.exit_code == 1 and "Health Report — z_good.mcap" in result.stdout and str(bag) in result.stderr
    bag.with_name("cut.mcap").write_bytes(bag.read_bytes()[:4000])
    result = cli("scan", bag.parent)
    assert result.exit_code == 0 and "Indexed 2 of 3" in result.stdout
    assert "Error indexing cut.mcap: it was cut off" in result.stderr


def test_a_bag_that_reads_in_part_is_indexed_and_marked(bag, client):
    """Would have caught: a recording with one bad chunk that couldn't be opened
    in the dashboard, or found with list, at all."""
    write_bag(bag.with_name("z_good.mcap"))
    start, end = damage(bag)
    result = cli("scan", bag.parent)
    assert result.exit_code == 0 and "Indexed 2 of 2" in result.stdout
    said = f"its data from {start:.3f} s to"
    assert f"run.mcap: {said}" in result.stderr and "indexed, without a health score" in result.stderr
    assert "damaged" in next(line for line in cli("list").stdout.splitlines() if "run.mcap" in line)
    by_name = {b["path"].rsplit("/")[-1]: b for b in json.loads(cli("list", "--json", "-").stdout)["bags"]}
    assert by_name["run.mcap"]["health_score"] is None and by_name["run.mcap"]["damage"].startswith(said)
    assert by_name["z_good.mcap"]["health_score"] == 100 and by_name["z_good.mcap"]["damage"] is None

    # It isn't read again, isn't clean, and what reads of it is drawn.
    assert "Indexed 0 of 2 bag(s), 2 unchanged" in cli("scan", bag.parent).stdout
    clean = client.get("/api/bags", params={"min_health": 1}).json()
    assert [b["path"] for b in clean] == [str(bag.with_name("z_good.mcap"))]
    [listed] = [b for b in client.get("/api/bags").json() if b["path"] == str(bag)]
    assert listed["damage"].startswith(said) and all(t["health_score"] is None for t in listed["topics"])
    plot = client.get(f"/api/bags/{listed['id']}/topics/a", params={"layout": "series"}).json()
    assert [round(d["start_sec"], 2) for d in plot["damaged"]] == [round(start, 2)] and plot["total"] > 400

    # A good copy in its place is scored, and the mark goes.
    write_bag(bag)
    assert "Indexed 1 of 2 bag(s), 1 unchanged" in cli("scan", bag.parent).stdout
    [listed] = [b for b in client.get("/api/bags").json() if b["path"] == str(bag)]
    assert listed["health_score"] == 100 and listed["damage"] is None


def test_every_damaged_part_is_named(tmp_path, client):
    """Would catch: "its data from 0 s to 2 s is damaged. The rest of it reads" about a bag
    damaged in two more places, where the export that was advised then failed."""
    for name, chunks in {"three.mcap": (0, 2, 4), "touching.mcap": (1, 2, 4)}.items():
        path = write_bag(tmp_path / name, compression=CompressionType.NONE if name == "three.mcap" else CompressionType.ZSTD)
        parts = [damage(path, chunk=i) for i in chunks]
        if name == "touching.mcap":
            parts = [(parts[0][0], parts[1][1]), parts[2]]
        said = [f"from {a:.3f} s to {b + 0.001:.3f} s" for a, b in parts]
        said = f"its data {', '.join(said[:-1])} and {said[-1]} is damaged (its checksum doesn't match)."
        result = cli("scan", path)
        assert result.exit_code == 0 and f"{name}: {said} The rest of it is indexed" in result.stderr, (said, result.stderr)
        assert f"Damaged: {name}: {said} The rest of it reads." in cli("list").stdout
        [listed] = [b for b in client.get("/api/bags").json() if b["path"] == str(path)]
        assert listed["damage"] == f"{said} The rest of it reads."
        # Would catch: only the first part from everything that isn't a scan, and "start=2.001"
        # as the way out, which ran into the next one.
        with pytest.raises(DamagedBagError) as raised:
            BagFrame(path).health_report()
        assert raised.value.all_parts and len(raised.value.parts) == len(parts)
        assert "leaves those parts out (--start" in str(raised.value)
        for command in (("health", path), ("info", path), ("qc", path)):
            assert said in cli(*command).output, command
        assert said in client.get(f"/api/bags/{listed['id']}/health").json()["detail"]
        error = tools.call("health_check", {"bag": str(path)}, tools.make_context(tmp_path / "out"))["error"]
        assert said in error["message"]
        offered = error["hint"].removeprefix("The tools that take start and end still read the rest: ").rstrip(".").split("; or ")
        assert len(offered) == len(parts) + (parts[0][0] > 0)
        for window in offered:
            window = {name: float(value) for name, value in (w.split("=") for w in window.split(", "))}
            assert tools.call("topic_stats", {"bag": str(path), "topic": "/a", **window}, tools.make_context(tmp_path / "out"))["count"]


def test_a_read_that_stops_at_the_damage_says_there_may_be_more(tmp_path):
    """Would catch: "The rest of it still reads" from a read that hasn't seen the rest, or a
    pass over the whole bag for one window of it."""
    path = write_bag(tmp_path / "bag.mcap")
    first, second = damage(path, chunk=1), damage(path, chunk=3)
    with pytest.raises(DamagedBagError) as raised:
        BagFrame(path)["/a"].to_polars()
    # With the command: an error of a Python script or an export is read where nothing else names one.
    assert not raised.value.all_parts and "unless there is more damage: `" in str(raised.value)
    assert f"{command_line('health', str(path))}` names all of it." in str(raised.value)
    with pytest.raises(DamagedBagError) as raised:
        BagFrame(path).time_slice(0, second[0] - 0.01).health_report()
    assert not raised.value.all_parts and raised.value.parts[0][0] == round(first[0], 3)
    error = tools.call("topic_stats", {"bag": str(path), "topic": "/a"}, tools.make_context(tmp_path / "out"))["error"]
    assert "still read what isn't damaged: try end=" in error["hint"] and "health_check names every damaged part." in error["hint"]


@pytest.mark.parametrize("compression", CODECS)
def test_no_way_out_past_the_end_of_the_bag(tmp_path, compression):
    """Would catch: "or start=7.991" about a bag of 7.990 s that is damaged at two places, one
    of them its end: whether something comes after was asked of the first part."""
    path = write_bag(tmp_path / "bag.mcap", compression=compression)
    parts = [damage(path, chunk=0), damage(path, chunk=2), damage(path, chunk=-1)]
    with pytest.raises(DamagedBagError) as raised:
        BagFrame(path).health_report()
    assert [round(end - 0.001, 3) for _, end in raised.value.parts] == [round(end, 3) for _, end in parts]
    assert [end for _, end in raised.value.readable] == [raised.value.parts[1][0], raised.value.parts[2][0]]
    error = tools.call("health_check", {"bag": str(path)}, tools.make_context(tmp_path / "out"))["error"]
    offered = error["hint"].removeprefix("The tools that take start and end still read the rest: ").rstrip(".").split("; or ")
    assert len(offered) == 2 and all("end=" in w for w in offered), offered


def test_the_hint_counts_the_ways_out_it_leaves_out(tmp_path):
    """Would catch: five time ranges offered as if they were all."""
    path = write_bag(tmp_path / "many.mcap", seconds=40.0)
    for chunk in range(1, 17, 2):
        damage(path, chunk=chunk)
    hint = tools.call("health_check", {"bag": str(path)}, tools.make_context(tmp_path / "out"))["error"]["hint"]
    assert hint.count("end=") == 5 and hint.endswith(" (and 4 more)."), hint


def test_a_damaged_bag_is_read_through_once(tmp_path, monkeypatch):
    """Would catch: 1.5 s for each question about a damaged 57 MB bag, and minutes for a big
    one, where a good bag's second answer is instant."""
    monkeypatch.setattr("resurrector.ingest.scanner.recording_ctime_ns", lambda path: 123)
    path = write_bag(tmp_path / "bag.mcap")
    damage(path, chunk=1), damage(path, chunk=3)
    ctx = tools.make_context(tmp_path / "out")
    first = tools.call("health_check", {"bag": str(path)}, ctx)
    window = tools.call("explain_window", {"bag": str(path), "start": 0.0, "end": 0.5}, ctx)
    assert "is damaged" in first["error"]["message"] and "is damaged" in window["health_note"]

    def read_again(*args, **kw):
        pytest.fail("read again")

    monkeypatch.setattr(BagFrame, "health_report", read_again)
    for _ in range(2):  # and by a server that was started again
        ctx = tools.make_context(tmp_path / "out")
        assert tools.call("health_check", {"bag": str(path)}, ctx) == first
        assert tools.call("explain_window", {"bag": str(path), "start": 0.0, "end": 0.5}, ctx) == window
    assert tools.call("find_bags", {"path": str(tmp_path)}, ctx)["bags"][0]["health_score"] is None
    monkeypatch.undo()
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    write_bag(path)  # a good copy in its place
    assert tools.call("health_check", {"bag": str(path)}, tools.make_context(tmp_path / "out"))["score"] == 100


@pytest.mark.skipif(sys.platform == "win32", reason="Windows doesn't tell when a file was written, if its time was set")
@pytest.mark.parametrize("folder", [False, True], ids=["file", "rosbag2 folder"])
def test_a_good_copy_with_the_same_size_and_time_is_a_good_bag(tmp_path, client, folder):
    """Would catch: "is damaged ... Copy the bag again", and the same again once it was, for good: cp -p,
    scp -p and Finder keep a file's time, and one flipped bit its size."""
    path = tmp_path / ("run" if folder else "run.mcap")
    if folder:
        path.mkdir()
        (path / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: mcap\n"
                                            "  relative_file_paths:\n    - run_0.mcap\n")
    file = write_bag(path / "run_0.mcap" if folder else path, compression=CompressionType.LZ4, chunk_size=200_000, seconds=600.0)
    good, before = file.read_bytes(), file.stat()
    start, _ = damage(file, chunk=-2)
    assert file.read_bytes()[:1 << 20] == good[:1 << 20]  # which the index knows
    os.utime(file, ns=(before.st_atime_ns, before.st_mtime_ns))
    ctx = tools.make_context(tmp_path / "out")
    window = {"bag": str(path), "start": 0.0, "end": 600.0}
    assert "is damaged" in tools.call("health_check", {"bag": str(path)}, ctx)["error"]["message"]
    assert "without a health score" in cli("scan", path).stderr
    assert "Indexed 0 of 1 bag(s), 1 unchanged" in cli("scan", path).stdout  # not read again as long as it's the same
    [listed] = client.get("/api/bags").json()
    plot = f"/api/bags/{listed['id']}/topics/a"
    assert client.get(plot, params={"layout": "series"}).json()["damaged"][0]["start_sec"] == pytest.approx(start, abs=0.01)

    file.write_bytes(good)
    os.utime(file, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert (file.stat().st_size, file.stat().st_mtime_ns) == (before.st_size, before.st_mtime_ns)
    for ctx in (ctx, tools.make_context(tmp_path / "out")):
        assert tools.call("health_check", {"bag": str(path)}, ctx)["score"] == 100
        assert "health_note" not in tools.call("explain_window", window, ctx)
    here = client.get(f"/api/bags/{listed['id']}").json()
    assert here["file"] != listed["file"] and (listed["changed"], here["changed"]) == (False, True)  # an open page reads it again
    said = cli("list").stdout
    assert "1 changed since the scan" in said and "damaged" not in said
    assert client.get(plot, params={"layout": "series"}).json()["damaged"] == []
    assert "Indexed 1 of 1 bag(s)" in cli("scan", path).stdout
    [listed] = client.get("/api/bags").json()
    assert listed["health_score"] == 100 and listed["damage"] is None


@pytest.mark.parametrize("change_time", [True, False])
def test_qc_rechecks_a_clean_bag_replaced_with_a_damaged_copy(tmp_path, monkeypatch, change_time):
    """A cached clean verdict must not hide a bad CRC after a same-size copy with preserved mtime."""
    if not change_time:
        monkeypatch.setattr("resurrector.ingest.scanner.recording_ctime_ns", lambda path: None)
    path = write_bag(tmp_path / "run.mcap", compression=CompressionType.NONE)
    before = path.stat()
    args = {"path": str(path)}
    ctx = tools.make_context(tmp_path / "out")
    assert tools.call("run_qc", args, ctx)["passed"]
    damage(path)
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert (path.stat().st_size, path.stat().st_mtime_ns) == (before.st_size, before.st_mtime_ns)
    # Read the on-disk cache from a new context, as a CLI process would.
    again = tools.make_context(tmp_path / "out")
    assert tools.call("bag_summary", {"bag": str(path)}, again)["health_score"] is None
    result = tools.call("run_qc", args, again)
    assert not result["passed"] and result["summary"]["n_errors"] == 1
    assert "damaged" in result["reasons"][0]


def test_damage_is_not_kept_where_nothing_tells_the_files_apart(tmp_path, monkeypatch):
    """Would catch: on Windows, "is damaged" for good after a good copy."""
    monkeypatch.setattr("resurrector.ingest.scanner.recording_ctime_ns", lambda path: None)
    path = write_bag(tmp_path / "bag.mcap")
    good, before = path.read_bytes(), path.stat()
    damage(path)
    ctx = tools.make_context(tmp_path / "out")
    for data in (path.read_bytes(), good):
        path.write_bytes(data)
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        answer = tools.call("health_check", {"bag": str(path)}, ctx)
    assert answer["score"] == 100


def test_damage_that_is_not_all_known_is_not_kept(tmp_path, monkeypatch):
    """Would catch: one damaged part said to be all there is, from then on."""
    path = write_bag(tmp_path / "bag.mcap")
    damage(path, chunk=1), damage(path, chunk=3)
    ctx = tools.make_context(tmp_path / "out")
    with monkeypatch.context() as m:
        m.setattr(fast_mcap, "damaged_parts", lambda *a: [])
        assert " and from " not in tools.call("health_check", {"bag": str(path)}, ctx)["error"]["message"]
    assert " and from " in tools.call("health_check", {"bag": str(path)}, ctx)["error"]["message"]


def test_the_last_damaged_part_is_the_one_that_ends_last():
    """Would catch: a time range offered that begins after the bag's end, of a bag whose chunks overlap."""
    long, short = (DamagedBagError("run.mcap", ValueError("bad"), a, b, bag_end_sec=10.0) for a, b in ((2.0, 10.5), (4.0, 5.0)))
    first = DamagedBagError("run.mcap", ValueError("bad"), 0.0, 1.0, bag_end_sec=10.0)
    assert first.together_with([long, short]).readable == [(1.0, 2.0)]


def test_a_chunk_without_messages_between_two_damaged_ones(tmp_path, monkeypatch):
    """Would catch: a time range offered between them in which nothing is."""
    path = write_bag(tmp_path / "bag.mcap")
    damage(path, chunk=1), damage(path, chunk=3)
    real, chunks = fast_mcap._read_chunk, sorted(summary(path).chunk_indexes, key=lambda c: c.message_start_time)
    monkeypatch.setattr(fast_mcap, "_read_chunk", lambda fd, ci, *a, **kw: (
        [] if ci.chunk_start_offset == chunks[2].chunk_start_offset else real(fd, ci, *a, **kw)))
    with pytest.raises(DamagedBagError) as raised:
        BagFrame(path).health_report()
    assert len(raised.value.parts) == 1


def test_the_count_only_rises_while_all_the_damage_is_looked_for(tmp_path, monkeypatch):
    """Would catch: a progress bar that jumps back to the start at the damage."""
    path = write_bag(tmp_path / "bag.mcap")
    damage(path, chunk=1)
    bf, seen = BagFrame(path), []
    with pytest.raises(DamagedBagError) as found:
        bf["/a"].to_polars()

    def timing(*_):
        yield from (("/none", 0, 0, None) for _ in range(300_000))
        raise found.value

    monkeypatch.setattr(bf._parser, "iter_timing", timing)
    with pytest.raises(DamagedBagError):
        bf.health_report(progress=seen.append)
    assert seen == sorted(seen) and seen[:3] == [100_000, 200_000, 300_000] and len(seen) > 3


def test_a_slice_of_whole_topics_stops_at_its_damage_too(tmp_path, monkeypatch):
    """Would catch: a pass over the whole bag for a slice that nothing was read of to count its
    messages, because each topic is in it from first to last or not at all."""
    path = write_bag(tmp_path / "bag.mcap", one_after_the_other=True)
    first, _ = damage(path, chunk=-2)
    bf = BagFrame(path).time_slice(3.995, None)
    assert [(t.name, t.message_count) for t in bf.topics] == [("/a", 0), ("/b", 400)]
    with pytest.raises(DamagedBagError) as raised:
        bf.health_report()
    assert not raised.value.all_parts and raised.value.start_sec == pytest.approx(first, abs=0.001)


def test_a_health_check_of_a_damaged_bag_can_be_stopped(tmp_path):
    """Would catch: a cancelled call that goes on through the rest of a big bag."""
    path = write_bag(tmp_path / "bag.mcap")
    damage(path, chunk=0)
    seen = []

    def stop(n):
        seen.append(n)
        if len(seen) == 2:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        BagFrame(path).health_report(progress=stop)
    assert seen == sorted(seen) and len(seen) == 2


def damage_its_size(path, chunk):
    """Another kind of damage: how long a chunk is once it is uncompressed."""
    ci = sorted(summary(path).chunk_indexes, key=lambda c: c.message_start_time)[chunk]
    data = bytearray(path.read_bytes())
    data[ci.chunk_start_offset + 9 + 16:ci.chunk_start_offset + 9 + 24] = struct.pack("<Q", 1)
    path.write_bytes(bytes(data))


@pytest.mark.parametrize("chunks, parts", [((1, 3), 2), ((1, 2), 1)], ids=["apart", "side by side"])
def test_different_kinds_of_damage_are_all_said(tmp_path, chunks, parts):
    """Would catch: one reason given for parts that are damaged in two ways, or, between two
    that touch, a way out that holds no message."""
    path = write_bag(tmp_path / "bag.mcap")
    damage(path, chunk=chunks[0])
    damage_its_size(path, chunk=chunks[1])
    with pytest.raises(DamagedBagError) as raised:
        BagFrame(path).health_report()
    why = re.search(r"is damaged \((.*?)\)\. Copy", str(raised.value))[1].split("; ")
    assert len(why) == len(set(why)) == 2, why
    assert len(raised.value.parts) == parts
    for start, end in raised.value.readable:
        assert BagFrame(path).time_slice(start or 0, end or 100)["/a"].message_count > 1


def test_an_impossible_time_after_a_damaged_part_is_named(tmp_path):
    """Would catch: a crash of the scan in a bag that has both."""
    path = write_bag(tmp_path / "bag.mcap", last_time=2**63 + 5)
    damage(path, chunk=1)
    with pytest.raises(ImpossibleTimeError):
        BagFrame(path).health_report()
    result = cli("scan", path)
    assert result.exit_code == 1 and "past the year 2262" in result.stderr


def test_a_bag_damaged_in_many_places_names_the_first_five(tmp_path):
    path = write_bag(tmp_path / "many.mcap", seconds=40.0)
    for chunk in range(1, 17, 2):
        damage(path, chunk=chunk)
    said = next(line for line in cli("scan", path).stderr.splitlines() if "many.mcap" in line)
    assert said.count(" s to ") == 5 and " and in 3 more parts is damaged (" in said, said


@pytest.mark.parametrize("compression", CODECS)
def test_a_bag_whose_every_chunk_is_damaged_is_not_indexed(tmp_path, compression):
    """Would catch: a bag of which nothing reads listed as "The rest of it reads."."""
    path = write_bag(tmp_path / "bags.mcap", compression=compression)
    for chunk in range(len(summary(path).chunk_indexes)):
        damage(path, chunk=chunk) if chunk % 2 else damage_its_size(path, chunk=chunk)
    result = cli("scan", path)
    assert result.exit_code == 1 and "all of its data is damaged" in result.stderr and "time range" not in result.stderr


def test_explain_offers_no_other_window_than_the_one_it_read(bag):
    """Would catch: "with a time range that leaves that part out (--start and --end ...)" about
    a window that already does, on a page that has no --start."""
    from resurrector.core.copilot import gather_evidence

    start, end = damage(bag)
    note = gather_evidence(bag, 0, start)["health_note"]
    assert f"its data from {start:.3f} s to" in note and note.endswith("(its checksum doesn't match).")


def test_the_mark_goes_with_the_file_it_was_for(bag, tmp_path):
    """Would catch: a good copy still shown as damaged, when a scan was stopped before it scored it."""
    index = BagIndex(tmp_path / "marks.db")
    bag_id = index.upsert_bag(next(iter(scan_path(bag))), BagFrame(bag).metadata)
    index.update_health_score(bag_id, None, "its data from 1 s to 2 s is damaged.")
    assert index.get_bag(bag_id)["damage"]
    write_bag(bag, seconds=9.0)
    assert index.upsert_bag(next(iter(scan_path(bag))), BagFrame(bag).metadata) == bag_id
    assert index.get_bag(bag_id)["damage"] is None
    index.close()


def test_watch_indexes_a_bag_that_reads_in_part(bag, monkeypatch):
    def stop(seconds):
        raise KeyboardInterrupt

    damage(bag)
    monkeypatch.setattr(time, "sleep", stop)
    result = cli("watch", bag.parent)
    assert "Indexed without a health score: its data from" in result.stdout, result.output
    result = cli("list")
    assert "1 bag." in result.stdout and "Damaged: run.mcap: its data from" in result.stdout


def test_a_bag_damaged_all_through_is_not_indexed(tmp_path):
    path = write_bag(tmp_path / "bags.mcap", chunk_size=10**6)
    damage(path, chunk=0)
    result = cli("scan", path)
    assert result.exit_code == 1 and "all of its data is damaged" in result.stderr


@pytest.mark.parametrize("compression", CODECS)
def test_camera_frames_after_the_damage_are_found(tmp_path, client, compression):
    """Would have caught: no frame at all from a camera topic with one bad chunk."""
    path = tmp_path / "cam.mcap"
    kind = "sensor_msgs/msg/Image"
    with open(path, "wb") as f:
        w = Writer(f, compression=compression, chunk_size=20_000)
        w.start(profile="ros2", library="test")
        cam = w.register_channel("/cam", "cdr", w.register_schema(kind, "ros2msg", DEFINITIONS[kind].encode()))
        for i in range(100):
            t = START + i * 10**8
            w.add_message(cam, log_time=t, publish_time=t, data=raw_msg("rgb8", bytes([i]) * 1200, 60, h=20, w=20))
        w.finish()
    start, end = damage(path, span=40)
    body = client.post("/api/scan", params={"path": str(path)}).json()
    assert body["indexed"] == 1 and body["errors"] == [] and body["damaged"][0]["file"] == str(path)
    bag_id = client.get("/api/bags").json()[0]["id"]
    good = [i for i in range(100) if not start <= i / 10 <= end]
    at = f"/api/bags/{bag_id}/scene/camera-frame-at"
    last = client.get(at, params={"topic": "/cam", "t_sec": 9.9}).json()
    assert last["t_sec"] == 9.9 and len(good) - 1 <= last["frame_index"] <= 99
    assert client.get(f"/api/bags/{bag_id}/topics/cam/frame/{last['frame_index']}").status_code == 200
    # Would catch: a slider to frame 99, with nothing to show for its last ones.
    frames = client.get(at, params={"topic": "/cam", "frame": 0}).json()["frames"]
    assert frames == last["frames"] == last["frame_index"] + 1 < 100
    for past in (client.get(at, params={"topic": "/cam", "frame": 99}),
                 client.get(f"/api/bags/{bag_id}/topics/cam/frame/99")):
        assert past.status_code == 404 and past.json()["detail"] == (
            f"/cam has no frame 99: {frames} of its 100 frames can be read. The others are in damaged parts of the bag.")


def test_qc_and_contract_say_what_is_wrong_without_the_exceptions_name(bag):
    write_bag(bag.with_name("z_good.mcap"))
    cut = bag.with_name("cut.mcap")
    cut.write_bytes(bag.read_bytes()[:4000])
    damage(bag)
    by_name = {b.bag_path.rsplit("/")[-1]: b.issues for b in run_qc([bag.parent]).bags}
    assert not by_name["z_good.mcap"]
    for name, words in (("run.mcap", "is damaged"), ("cut.mcap", f"mcap recover {cut} -o fixed.mcap")):
        [issue] = by_name[name]
        assert issue.code == "bag_unreadable" and words in issue.message and "Error" not in issue.message
    [violation] = check_contract(cut, Contract(version=1)).violations
    assert violation.code == "bag_unreadable" and "mcap recover" in violation.message


def test_quicklook_on_topics_without_messages(tmp_path):
    """Would have caught: ZeroDivisionError."""
    result = cli("quicklook", write_bag(tmp_path / "quiet.mcap", seconds=0))
    assert result.exit_code == 0 and "The bag has no messages." in result.output and "/a" in result.output


def test_a_bag_written_without_an_index_says_how_to_get_one(tmp_path):
    path = write_bag(tmp_path / "noindex.mcap", index_types=IndexType.NONE, repeat_channels=False,
                     repeat_schemas=False, use_statistics=False, use_summary_offsets=False)
    result = cli("info", path)
    assert result.exit_code == 1 and f"mcap recover {path} -o fixed.mcap" in result.stderr


# ---------------------------------------------------------------- agent tools


def test_agent_tools_name_the_window_that_still_reads(bag, tmp_path):
    damage(bag)
    ctx = tools.make_context(tmp_path / "out")
    error = tools.call("health_check", {"bag": str(bag)}, ctx)["error"]
    assert error["code"] == "tool_failed" and "is damaged" in error["message"]
    before, after = (part.split("=") for part in error["hint"].rstrip(".").split(": ")[1].split("; or "))
    for name, value in (before, after):
        stats = tools.call("topic_stats", {"bag": str(bag), "topic": "/a", name: float(value)}, ctx)
        assert stats.get("count"), stats
    # Every tool that takes a window, which the hint promises: some also looked at the rest of the bag.
    w = {"bag": str(bag), "start": 0.0, "end": float(before[1])}
    for name, args in [("read_series", {"topic": "/b", "fields": ["x"]}), ("find_events", {"topic": "/b", "where": "x > 5"}),
                       ("sync_topics", {"topics": ["/a", "/b"]}), ("explain_window", {}), ("topic_stats", {"topic": "/b"})]:
        result = tools.call(name, {**w, **args}, ctx)
        assert "error" not in result, (name, result)
        if name == "explain_window":  # no list of issues, which would read as a healthy window
            assert "health_issues" not in result and "is damaged" in result["health_note"]
    assert "No field 'nope'" in tools.call("read_series", {**w, "topic": "/b", "fields": ["nope"]}, ctx)["error"]["message"]


def test_no_way_out_is_offered_when_there_is_none(tmp_path, client):
    """Would have caught: "The rest of it still reads" about a short bag, which is one chunk."""
    whole = write_bag(tmp_path / "whole.mcap", seconds=0.5)
    client.post("/api/scan", params={"path": str(tmp_path)})
    damage(whole, chunk=0)
    ctx = tools.make_context(tmp_path / "out")
    error = tools.call("health_check", {"bag": str(whole)}, ctx)["error"]
    page = client.get("/api/bags/1/stats", params={"topic": "/a"}).json()["detail"]
    trim = client.post("/api/bags/1/trim", json={"topics": ["/a"], "format": "mcap", "start_sec": 0, "end_sec": 0.2,
                                                 "output_path": str(tmp_path / "t.mcap")}).json()["detail"]
    for text in (error["message"], page, trim, cli("health", whole).output):
        assert "all of its data is damaged" in text and "Copy the bag again" in text
        assert not any(way in text for way in ("The rest", "To save the rest", "Trim", "leave it out", "--start"))
    assert "No time range" in error["hint"]


@pytest.mark.parametrize("chunk, offered", [(0, "start"), (-1, "end")])
def test_the_hint_names_only_the_side_that_reads(tmp_path, chunk, offered):
    path = write_bag(tmp_path / "run.mcap")
    damage(path, chunk=chunk)
    ctx = tools.make_context(tmp_path / "out")
    hint = tools.call("health_check", {"bag": str(path)}, ctx)["error"]["hint"]
    (name, value), = (part.split("=") for part in hint.rstrip(".").split(": ")[1].split("; or "))
    assert name == offered
    assert tools.call("topic_stats", {"bag": str(path), "topic": "/a", name: float(value)}, ctx)["count"]


def test_find_bags_says_what_to_do_about_a_bag_that_is_cut_off(bag, tmp_path):
    """Would have caught: "RecordLengthLimitExceeded: unknown (opcode 210)" and nothing else."""
    bag.write_bytes(bag.read_bytes()[:4000])
    ctx = tools.make_context(tmp_path / "out")
    [entry] = tools.call("find_bags", {"path": str(bag.parent)}, ctx)["bags"]
    assert entry["error"].startswith("it was cut off") and entry["error"].endswith(f"mcap recover {bag} -o fixed.mcap")
    not_a_bag = bag.with_name("notes.mcap")
    not_a_bag.write_text("some notes")
    error = tools.call("bag_summary", {"bag": str(not_a_bag)}, ctx)["error"]
    assert error["message"].endswith("it isn't an MCAP file") and "find_bags" in error["hint"]


# ---------------------------------------------------------------- dashboard


@pytest.fixture
def client():
    from resurrector.dashboard.api import app as api
    return TestClient(api)


def test_dashboard_answers_422_for_a_bag_damaged_since_the_scan(bag, client):
    """Would have caught: a 500 with nothing to act on."""
    assert client.post("/api/scan", params={"path": str(bag.parent)}).json()["indexed"] == 1
    damage(bag)
    for url in ("health", "topics/a", "sync?topics=/a,/b"):
        r = client.get(f"/api/bags/1/{url}")
        assert r.status_code == 422 and "is damaged" in r.json()["detail"], (url, r.text)


def test_dashboard_scan_uses_the_cli_words(bag, client):
    write_bag(bag.with_name("z_good.mcap"))
    bag.write_bytes(bag.read_bytes()[:4000])
    body = client.post("/api/scan", params={"path": str(bag.parent)}).json()
    assert body["indexed"] == 1
    streamed = client.post("/api/scan?stream=true", params={"path": str(bag.parent)}).text
    for text in (body["errors"][0]["error"], streamed):
        assert "it was cut off or damaged" in text and "mcap recover" in text and "opcode" not in text


@pytest.fixture
def twice(bag, client):
    """The bag, indexed while it was whole, then damaged in two places: where those are."""
    client.post("/api/scan", params={"path": str(bag.parent)})
    last = len(summary(bag).chunk_indexes) - 1
    return [damage(bag, chunk=1), damage(bag, chunk=last - 1)]


def test_a_plot_shows_what_reads_around_the_damage(client, twice):
    """Would have caught: every plot of a bag with one bad chunk replaced by an error."""
    r = client.get("/api/bags/1/topics/a", params={"layout": "series", "max_points": 2000})
    got = r.json()
    assert r.status_code == 200, got
    assert [(round(d["start_sec"], 2), round(d["end_sec"], 2)) for d in got["damaged"]] == [
        (round(a, 2), round(b, 2)) for a, b in twice]
    t, v = got["series"]["x"]["t"], got["series"]["x"]["v"]
    assert t == sorted(t) and v.count(None) == 2  # one break per damaged part
    good = [i for i in range(800) if not any(a <= i / 100 <= b for a, b in twice)]
    assert [x for x in v if x is not None] == good and got["total"] == len(good)
    # One window clear of the damage has nothing to say about it.
    clear = client.get("/api/bags/1/topics/a", params={"layout": "series", "end_sec": got["damaged"][0]["start_sec"]})
    assert clear.json()["damaged"] == []


def test_the_density_strip_counts_around_the_damage(bag, client, twice):
    """Would catch: no density for a bag with one bad chunk, messages at the
    edge of a damaged part counted twice or not at all, and a damaged part
    that looks like a time when nothing was recorded."""
    got = client.get("/api/bags/1/density", params={"bins": 100}).json()
    assert [(d["start_sec"], d["end_sec"]) for d in got["damaged"]] == [
        (pytest.approx(a, abs=0.002), pytest.approx(b, abs=0.002)) for a, b in twice]
    for topic, row in got["density"].items():
        bf = BagFrame(bag)
        edges = [0, *(x for d in got["damaged"] for x in (d["start_sec"], d["end_sec"])), None]
        good = sum(sum(len(c) for c in bf.time_slice(a, b)[topic].iter_chunks()) for a, b in zip(edges[::2], edges[1::2]))
        assert row["total"] == sum(row["bins"]) == good > 0, topic
    assert sum(not n for n in got["density"]["/a"]["bins"]) > 1


def test_a_window_that_is_all_damaged_says_so(client, twice):
    start, end = twice[0]
    r = client.get("/api/bags/1/topics/a", params={"layout": "series", "start_sec": start + 0.01, "end_sec": end})
    assert r.status_code == 422 and "is damaged" in r.json()["detail"]


def test_the_pages_name_a_way_out_they_have(client, twice, tmp_path):
    """Would have caught: "--start and --end, or time_slice(start, end) in Python" on a page."""
    detail = client.get("/api/bags/1/stats", params={"topic": "/a"}).json()["detail"]
    assert "Trim manually" in detail and "--start" not in detail
    trim = {"topics": ["/a"], "format": "mcap", "output_path": str(tmp_path / "good.mcap"), "start_sec": 0}
    refused = client.post("/api/bags/1/trim", json={**trim, "end_sec": 8})
    assert refused.status_code == 400 and "leave it out" in refused.json()["detail"]
    kept = client.post("/api/bags/1/trim", json={**trim, "end_sec": twice[0][0]})
    assert kept.status_code == 200 and BagFrame(kept.json()["output"]).topics[0].message_count > 0
