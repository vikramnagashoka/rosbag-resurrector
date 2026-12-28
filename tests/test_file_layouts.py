"""One reader for every kind of file: with an index or without, on Windows too.

Each test runs over the parts an MCAP file may lack, since what was right in a
file with all of them was wrong in others: a chunk without messages moved the
start of a recording to 1970, zeros in a chunk were passed over, a file without
statistics didn't open for one damaged chunk.
"""

from __future__ import annotations

import json
import logging
import os
import struct
import threading
import time
import tracemalloc

import pytest

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.core.exceptions import DamagedBagError, UnreadableBagError
from resurrector.ingest import fast_mcap
from resurrector.ingest.scanner import SAID
from tests.fixtures.mcap_bytes import record, write
from tests.test_damaged_bags import START, _isolated, cli, everything, faults, warned  # noqa: F401

SEC = 10**9
STEP = SEC // 50  # between two messages: /a and /b take turns
PLAIN = {"chunk_crc": False, "summary_crc": False}  # as ros2 bag record writes them by default
KINDS = {
    "checksums": {}, "plain": PLAIN, "zstd": {**PLAIN, "compression": "zstd"},
    "no message index": {**PLAIN, "message_index": False}, "no index": {**PLAIN, "index": False},
    "no index, checksums": {"index": False}, "no statistics": {**PLAIN, "statistics": False},
    "chunks only": {**PLAIN, "index": False, "message_index": False, "statistics": False, "compression": "lz4"},
}


@pytest.fixture(params=["", "as on Windows"])
def system(request, monkeypatch):
    if request.param:
        monkeypatch.delattr(os, "pread")


def messages(first=0.0, last=8.0, topics=("/a", "/b")):
    """Every 20 ms from ``first`` to ``last``, in seconds from the start."""
    return [(topics[i % len(topics)], START + i * STEP) for i in range(round(first * 50), round(last * 50))]


def seconds(length=8):
    """Chunks of a second each."""
    return [messages(k, k + 1) for k in range(length)]


@pytest.mark.parametrize("times", [(0, 0), (2**64 - 1, 0)], ids=["times 0", "no times yet"])
@pytest.mark.parametrize("places", [[0], [3], [8], [0, 1, 5]], ids=str)
@pytest.mark.parametrize("kind", KINDS)
def test_a_chunk_without_messages_changes_nothing(tmp_path, caplog, system, kind, places, times):
    """Would catch: a recording of 1,700,000,019 s, 0 of 50 rows for a second of it, "Topic starts
    1700000000.0s after bag start", and "wrong times in its index" for a file with nothing wrong."""
    good, odd = tmp_path / "good" / "run.mcap", tmp_path / "odd" / "run.mcap"
    chunks = seconds()
    write(good, chunks, **KINDS[kind])
    for i in places:
        chunks.insert(i, [])
    write(odd, chunks, empty_times=times, **KINDS[kind])
    ranges = [(0.0, 1.0), (2.5, 3.2), (7.5, None)]
    assert everything(odd, tmp_path, ranges) == everything(good, tmp_path, ranges)
    assert not warned(caplog) and not faults(odd) and BagFrame(odd).health_report().score == 100


def test_a_recording_of_empty_chunks_opens(tmp_path, system):
    path = tmp_path / "run.mcap"
    for statistics in (True, False):
        write(path, [[], []], statistics=statistics)
        meta = BagFrame(path).metadata
        assert (meta.message_count, meta.duration_sec, [t.name for t in meta.topics]) == (0, 0, ["/a", "/b"])


def put(n, data):
    """Write ``data`` over the ``n``-th message of chunk 4."""
    def change(i, records, at):
        if i == 4:
            records[at[n]:at[n] + len(data)] = data
    return change


def field(n, layout, offset, value):
    """Give one field of the ``n``-th message of chunk 4 another value."""
    def change(i, records, at):
        if i == 4:
            struct.pack_into(layout, records, at[n] + offset, value)
    return change


HARM = {
    "zeros": put(10, bytes(900)), "a message index": field(10, "<B", 0, 0x07), "a channel": field(10, "<B", 0, 0x04),
    "a schema": field(10, "<B", 0, 0x03), "an unknown record": field(10, "<B", 0, 0x45),
    "nobody's message": field(10, "<H", 9, 34), "an hour later": field(10, "<Q", 15, START + 3600 * SEC),
    "at the start": field(10, "<Q", 15, START),
}


@pytest.mark.parametrize("harm", HARM)
@pytest.mark.parametrize("kind", [k for k in KINDS if k != "checksums" and "checksums" not in k])
def test_a_message_that_isnt_one_any_more_is_missed_in_a_range(tmp_path, system, kind, harm):
    """Would catch: 45 of 50 rows without a word, on Windows and in files without message indexes."""
    path = tmp_path / "run.mcap"
    write(path, seconds(), change=HARM[harm], **KINDS[kind])
    bf = BagFrame(path)
    if harm == "at the start" and not KINDS[kind].get("index", True):
        # Its header or the message is right: it may be at either.
        with pytest.raises(DamagedBagError, match="its header has other times than its messages"):
            bf.time_slice(4.1, 4.4)["/a"].to_polars()
        return
    for part in (bf.time_slice(3.5, 5.5), bf.time_slice(4.1, 4.4), bf):
        for read in (part["/a"].to_polars, lambda: list(part["/a"].iter_messages()), part.health_report):
            with pytest.raises(DamagedBagError) as e:
                read()
            assert 3.9 <= e.value.start_sec <= 4.0 and 4.98 <= e.value.end_sec <= 5.0
    for a, b, n in ((0, 4.0, 100), (5.0, None, 75)):  # what the error says to do
        assert bf.time_slice(a, b)["/a"].to_polars().height == n
    assert "4.0" in json.dumps(tools.call("read_series", {"bag": str(path), "topic": "/a", "fields": ["x"]}))


def test_two_reads_at_once_of_a_file_with_a_wrong_time(tmp_path, monkeypatch, system):
    """The first one looks at the chunk while the second goes by its entry. Would catch: 0 of 400
    messages for the second, which the dashboard then keeps."""
    path = tmp_path / "run.mcap"
    write(path, seconds(), index_times=lambda i, a, b: (a + SEC // 4, b - SEC // 4) if i == 4 else (a, b), **PLAIN)

    def slowly(real):
        def scan(*args, **kwargs):
            time.sleep(0.02)
            return real(*args, **kwargs)
        return scan
    for name in ("_scan", "_scan_prefixes"):
        monkeypatch.setattr(fast_mcap, name, slowly(getattr(fast_mcap, name)))
    bf, got, start = BagFrame(path), {}, threading.Barrier(4)
    bf.metadata

    def read(k):
        start.wait()
        got[k] = len(list(bf.time_slice(4.0, 4.2)["/a" if k % 2 else "/b"].iter_messages()))
    threads = [threading.Thread(target=read, args=(k,)) for k in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert got == {0: 5, 1: 5, 2: 5, 3: 5}


@pytest.mark.parametrize("bad", [0, 4, 7])
@pytest.mark.parametrize("index", [True, False], ids=["index", "no index"])
def test_a_damaged_chunk_in_a_file_without_statistics(tmp_path, caplog, system, index, bad):
    """Would catch: a bag that doesn't open, so that no range of it can be read, and seconds
    that are counted from the second chunk when the first is the damaged one."""
    path = tmp_path / "run.mcap"
    at = write(path, seconds(), index=index, statistics=False)
    data = bytearray(path.read_bytes())
    data[at.records[bad] + 700] ^= 1
    path.write_bytes(data)
    bf = BagFrame(path)
    assert (bf.metadata.message_count, bf.metadata.start_time_ns, bf.duration_sec) == (350, START, 7.98)
    assert "is damaged in part, and has no count of its messages. The counts here are of those that read" in caplog.text
    with pytest.raises(DamagedBagError, match="its checksum doesn't match") as e:
        bf.health_report()
    first, last = (e.value.start_sec, e.value.end_sec)
    assert (first, last) == (bad, bad + 0.981)
    if bad:
        assert bf.time_slice(0, first)["/a"].to_polars()["x"].to_list() == [float(i) for i in range(0, bad * 50, 2)]
    if bad < 7:
        assert bf.time_slice(last, None)["/a"].to_polars()["x"].to_list() == [float(i) for i in range(bad * 50 + 50, 400, 2)]
    ran = cli("export", path, "-t", "/a", "-o", tmp_path / "out", "--start", 2 if bad != 4 else 5, "--end", 4 if bad != 4 else 7)
    assert ran.exit_code == 0, ran.output


def test_what_follows_a_damaged_header_in_a_file_without_index_or_statistics(tmp_path, system):
    """Would catch: "its data from 3.980 s to 3.981 s is damaged" for a file that goes on for
    seconds after that, and an error for the range up to there."""
    path = tmp_path / "run.mcap"
    at = write(path, seconds(), index=False, statistics=False)
    data = bytearray(path.read_bytes())
    data[at.chunks[4] + 5] ^= 1  # the record's length
    path.write_bytes(data)
    bf = BagFrame(path)
    with pytest.raises(DamagedBagError, match="what comes after can't be found") as e:
        bf["/a"].to_polars()
    assert bf.time_slice(0, e.value.start_sec)["/b"].to_polars().height == 99  # all but the one at that moment
    assert ["nothing after about 3.980 s of it can be found" in i for i in faults_of(bf.time_slice(0, 2))] == [True]


def faults_of(part):
    return [i.message for i in part.health_report().issues if i.check_name == "damaged_file"]


def test_damage_after_the_last_message(tmp_path, system):
    """All that the file counts is there. Would catch: "from 7.980 s to 7.981 s is damaged"."""
    path = tmp_path / "run.mcap"
    at = write(path, seconds(), index=False, **PLAIN)
    data = bytearray(path.read_bytes())
    data[at.after[7] + 5] ^= 1  # the length of a message index
    path.write_bytes(data)
    assert BagFrame(path)["/a"].to_polars().height == 200 and BagFrame(path).health_report().score == 100


@pytest.mark.parametrize("change", [lambda a, b: (a, a + SEC // 5), lambda a, b: (b - SEC // 5, b)], ids=["end", "start"])
def test_a_wrong_time_where_chunks_overlap(tmp_path, caplog, system, change):
    """/a and /b in chunks of their own, as with a cache for each topic. Would catch: 0 of 35 rows without a
    word, as only the chunk with the latest end before the range was looked at."""
    chunks = [messages(a, b, [t]) for t, a, b in (
        ("/a", 0, 1.5), ("/b", 0, 1.8), ("/b", 1.8, 3.0), ("/a", 1.5, 2.4), ("/a", 2.4, 4.0), ("/b", 3.0, 4.0))]
    good = tmp_path / "good" / "run.mcap"
    write(good, chunks, **PLAIN)
    ranges = [(2.2, 2.35), (2.6, 2.95), (1.8, 2.0), (3.0, None)]
    want = everything(good, tmp_path, ranges)
    for k in range(6):
        for n, (a, b) in enumerate(ranges):  # each the first thing that's read of a file
            bad = tmp_path / f"bad {k} {n}" / "run.mcap"
            write(bad, chunks, index_times=lambda i, a, b: change(a, b) if i == k else (a, b), **PLAIN)
            SAID.get().clear(), caplog.clear()
            part = BagFrame(bad).time_slice(a, b)
            assert [part[t].to_polars().rows() for t in ("/a", "/b")] == want["rows", a, b], (k, a)
        assert everything(bad, tmp_path / str(k), ranges) == want, k
        assert len(warned(caplog)) == len(faults(bad)) == 1


@pytest.mark.parametrize("bit", [24, 30, 40])
def test_a_damaged_length_doesnt_read_the_file_into_memory(tmp_path, system, bit):
    """In a file without an index, the length in a chunk's header is all there is. Would catch: +258 MB for a
    file of 300 MB."""
    path = tmp_path / "run.mcap"
    at = write(path, seconds(), index=False, padding=record(0x0C, bytes(2**20)) * 40, **PLAIN)
    data = bytearray(path.read_bytes())
    data[at.chunks[4] + 1 + bit // 8] ^= 1 << bit % 8
    path.write_bytes(data)
    del data
    tracemalloc.start()
    try:
        with pytest.raises(DamagedBagError):
            BagFrame(path)["/a"].to_polars()
        assert tracemalloc.get_traced_memory()[1] < 12 * 2**20
    finally:
        tracemalloc.stop()


@pytest.mark.parametrize("crc", [True, False], ids=["checksums", "none"])
@pytest.mark.parametrize("counts", [True, False], ids=["statistics too", "index only"])
def test_a_recorder_that_writes_no_times(tmp_path, caplog, monkeypatch, system, counts, crc):
    """Would catch: "Duration: 0.0s" and nothing in any range; "wrong times" for times it doesn't give;
    and every chunk read again each time a file is opened, when there are more than two."""
    good, paths = tmp_path / "good" / "run.mcap", [tmp_path / f"{k}" / "run.mcap" for k in range(4)]
    kind, none = {"chunk_crc": crc, "summary_crc": crc}, lambda *_: (0, 0)
    write(good, seconds(), **kind)
    for path in paths:
        write(path, seconds(), index_times=none, header_times=none, **({"ends": none} if counts else {}), **kind)
    ranges = [(1.0, 2.0), (4.4, 4.5), (7.0, None)]
    want = everything(good, tmp_path, ranges)
    assert everything(paths[0], tmp_path, ranges) == want
    also = " and the start or end of the recording" * counts
    assert [f"has no times in its index for 8 chunks{also}. The messages' own are used here" in m for m in warned(caplog)] == [True]
    assert "has no times" in faults(paths[0])[0] and BagFrame(paths[0]).health_report().score == 100
    read, real = [], fast_mcap._chunk_entries
    monkeypatch.setattr(fast_mcap, "_chunk_entries", lambda *a, **kw: read.append(1) or real(*a, **kw))
    for again in range(2):
        read.clear()
        assert [BagFrame(p).duration_sec for p in paths] == [7.98] * 4
    assert not read


def test_a_range_beside_damage_whose_time_is_a_guess(tmp_path, caplog, system):
    """The chunk's header is zeros, so where its messages were is told from the ones around it. /b's come half a
    second late. Would catch: 45 of 50 messages for the range before it, without a word."""
    chunks = [messages(0, 2, ["/a"]), messages(0, 2, ["/b"]), messages(2, 4, ["/a"]), messages(2, 4, ["/b"]),
              messages(4, 6, ["/a"]), messages(3.5, 6, ["/b"]), messages(6, 8, ["/a"]), messages(6, 8, ["/b"])]
    path = tmp_path / "run.mcap"
    for bad in range(8):
        at = write(path, chunks, index=False)
        data = bytearray(path.read_bytes())
        data[at.chunks[bad] + 9:at.chunks[bad] + 37] = bytes(28)
        data[at.records[bad] + 700] ^= 1
        path.write_bytes(data)
        for k in range(0, 16):
            lo, hi = START + k * SEC // 2, START + (k + 1) * SEC // 2
            right = sorted(t for c in chunks for _, t in c if lo <= t < hi)
            SAID.get().clear(), caplog.clear()
            try:
                got = [m.timestamp_ns for m in BagFrame(path)._parser.read_messages(None, lo, hi)]
            except DamagedBagError:
                continue
            assert got == right or "nothing tells the times of what is there" in caplog.text, (bad, k)


@pytest.mark.parametrize("kind", KINDS)
def test_a_summary_without_its_topics(tmp_path, system, kind):
    """The noRepeatedChannels option. Would catch: a bag of 0 topics, or one that is "damaged"."""
    write(tmp_path / "run.mcap", seconds(), channels=False, **KINDS[kind])
    with pytest.raises(UnreadableBagError, match="mcap recover") as e:
        BagFrame(tmp_path / "run.mcap").metadata
    assert "leaves out its topics" in str(e.value) or "no usable index" in str(e.value)
    assert not isinstance(e.value, DamagedBagError)


@pytest.mark.parametrize("statistics", [True, False], ids=["statistics", "none"])
@pytest.mark.parametrize("command", ["info", "quicklook"])
def test_info_of_a_damaged_bag(tmp_path, command, statistics):
    """Would catch: a bag of which nothing at all is shown, when its topics and counts are all there."""
    path = tmp_path / "run.mcap"
    at = write(path, seconds(), statistics=statistics)
    data = bytearray(path.read_bytes())
    data[at.records[4] + 700] ^= 1
    path.write_bytes(data)
    ran = cli(command, path)
    assert ran.exit_code == 1 and "/a" in ran.stdout and "Duration: 8.0s" in ran.stdout, ran.output
    assert "from 4.000 s to 4.981 s is damaged" in ran.stderr and "health still covers" not in ran.output
    for to in ("-", tmp_path / "out.json"):
        ran = cli(command, path, "--json", to)
        assert ran.exit_code == 1 and "from 4.000 s to 4.981 s is damaged" in ran.stderr
        out = json.loads(ran.stdout if to == "-" else to.read_text())
        assert [(t["topic"], t["count"], t["health_score"]) for t in out["topics"]] == [
            (t, 200 if statistics else 175, None) for t in ("/a", "/b")]
        assert out["health_score"] is None and "from 4.000 s to 4.981 s is damaged" in out["health_error"]


async def test_log_lines_name_the_bag_of_a_playback_of_several(tmp_path, caplog):
    """Would catch: the same words twice for two bags whose messages don't decode."""
    from resurrector.bridge.multibag import BagPlaybackConfig, MultiBagPlayback

    for name in ("one", "two"):
        write(tmp_path / f"{name}.mcap", [messages(0, 0.2)], **PLAIN)
        data = (tmp_path / f"{name}.mcap").read_bytes()
        (tmp_path / f"{name}.mcap").write_bytes(data.replace(b"float64 x\nfloat64 y\nfloat64 z\n", b"float64[4] x\n# there are four\n"))
    both = MultiBagPlayback([BagPlaybackConfig(tmp_path / f"{name}.mcap", name) for name in ("one", "two")], speed=20)
    with caplog.at_level(logging.WARNING, "resurrector"):
        await both.play()
        for task in [e._task for e in both._engines if e._task]:
            await task
    lines = [r.getMessage() for r in caplog.records if "failed to decode" in r.getMessage()]
    assert sorted(line.split(":")[0] for line in lines) == ["one", "two"], caplog.text
