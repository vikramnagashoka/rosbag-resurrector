"""The dashboard's synced table: one sync, then rows from its file."""

from __future__ import annotations

import asyncio
import gc
import math
import os
import struct
import weakref

import polars as pl
import pytest

from resurrector.core import sync as core_sync
from resurrector.core.bag_frame import BagFrame, TopicView
from resurrector.dashboard import synced_table
from resurrector.dashboard.synced_table import SyncedTable, synced_tables
from tests.fixtures.known_values_bag import T0, write_known_values_bag
from tests.test_api_plot_values import client, known  # noqa: F401 (fixtures)

TOPICS = ["/ramp", "/with_nan", "/joints_grow"]


@pytest.fixture(autouse=True)
def _no_tables():
    synced_tables.clear()
    yield
    synced_tables.clear()


@pytest.mark.parametrize("disk", ["fits", "full"])
def test_the_file_holds_the_table(monkeypatch, disk):
    """Would catch: a row off by one across two batches, a time found in the
    wrong batch when several rows share it, a type changed by the file."""
    monkeypatch.setattr(synced_table, "ROWS_PER_BATCH", 7)
    if disk == "full":
        def no_room(*a, **kw):
            raise OSError(28, "No space left on device")
        monkeypatch.setattr(synced_table.tempfile, "TemporaryFile", no_room)
    n = 40
    df = pl.DataFrame({
        "timestamp_ns": [2**62 + (i // 3) * 10 for i in range(n)],  # three rows at each time
        "value": [float("nan") if i % 5 == 0 else i / 3 for i in range(n)],
        "big": pl.Series([2**63 + i for i in range(n)], dtype=pl.UInt64),
        "text": [None if i % 4 == 0 else f"été {i}" for i in range(n)],
        "on": [None if i == 9 else i % 2 == 0 for i in range(n)],
        "ranges": [[float(i), None, 0.5] if i % 2 else [] for i in range(n)],
        "never": pl.Series([None] * n, dtype=pl.Null),
    })
    table = SyncedTable([df])
    assert (table.total, table.stored) == (n, disk == "fits")
    for first, rows in ((0, 5), (5, 5), (6, 2), (7, 7), (0, 40), (33, 100), (40, 5)):
        got = table.rows(first, rows)
        assert got.schema == df.schema and got.equals(df.slice(first, rows)), (first, rows)
    for ts in [0, *(2**62 + d for d in range(-1, 145)), 2**63 - 1]:
        assert table.row_at(ts) == df["timestamp_ns"].search_sorted(ts), ts
    empty = SyncedTable([df.clear()])
    assert (empty.total, empty.rows(0, 50).schema, empty.row_at(5)) == (0, df.schema, 0)
    assert SyncedTable([]).rows(0, 50).schema == {"timestamp_ns": pl.Int64}


@pytest.fixture(scope="module")
def changing(tmp_path_factory):
    """Fields that start late, and numbers that become another type."""
    from tests.test_tables_and_rates import DEFINITIONS, write

    def joints(i):
        return {"header": {"stamp": {"sec": 1, "nanosec": 2}, "frame_id": "b"}, "name": ["a"],
                "position": [float(i)], "velocity": [i * 2.0] if i >= 70 else [], "effort": []}

    def numbers(shift):
        return [(i / 10 + shift, {"data": 2**63 + i if i >= 90 else i}) for i in range(300)]

    return write(tmp_path_factory.mktemp("changing") / "c.mcap", {
        "/joints": ("sensor_msgs/msg/JointState", DEFINITIONS["sensor_msgs/msg/JointState"],
                    [(i / 10 + 0.01, joints(i)) for i in range(290)]),
        "/counts": ("std_msgs/msg/UInt64", "uint64 data", numbers(0)),
        "/more": ("std_msgs/msg/UInt64", "uint64 data", numbers(0.02)),
        "/text": ("std_msgs/msg/String", "string data", [(i / 5, {"data": f"é {i}"}) for i in range(100)]),
    })


@pytest.mark.parametrize("room", [None, 0, 9_000], ids=["fits", "full", "fills up"])
@pytest.mark.parametrize("anchor", ["/joints", "/counts"])
@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("method", core_sync.SYNC_METHODS)
def test_it_holds_what_sync_returns(changing, monkeypatch, method, engine, anchor, room):
    """Would catch: a table written chunk by chunk with the columns and types
    of its first chunk, and null where ``sync`` has NaN before a field starts."""
    monkeypatch.setattr(core_sync, "_MIN_READ_CHUNK", 1)
    monkeypatch.setattr(core_sync, "SYNC_CHUNK_SIZE", 16)
    monkeypatch.setattr(core_sync, "SCHEMA_ROWS", 32)
    monkeypatch.setattr(synced_table, "ROWS_PER_BATCH", 7)
    if room is not None:
        _disk_with_room_for(room, monkeypatch)
    bf = BagFrame(changing)
    options = {"method": method, "anchor": anchor, "engine": engine}
    whole = core_sync.synchronize(core_sync.views_of(bf, bf.topic_names), **options)
    table = SyncedTable(*core_sync.whole_table_chunks(core_sync.views_of(bf, bf.topic_names), **options))
    assert (table.total, table.stored) == (whole.height, room is None)
    assert whole.schema["counts__data"] == (pl.UInt64 if anchor == "/counts" else pl.Float64)
    for first, rows in ((0, 5), (0, 1000), (60, 20), (85, 10), (whole.height - 3, 10), (whole.height, 5)):
        got, expected = table.rows(first, rows), whole.slice(first, rows)
        assert got.schema == expected.schema and got.equals(expected, null_equal=True), (first, rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("method", core_sync.SYNC_METHODS)
async def test_a_long_table_has_the_rows_of_a_short_one(changing, tmp_path, monkeypatch, method):
    """Would catch: a table read chunk by chunk that refuses or changes what
    one loaded whole holds: a type that changes late, a field that starts late."""
    from httpx import ASGITransport, AsyncClient
    from mcap.writer import Writer

    from resurrector.dashboard.api import app
    from resurrector.ingest.indexer import BagIndex, index_bag
    from resurrector.ingest.scanner import scan_path

    path = tmp_path / "numbers.mcap"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        whole, broken, other = (
            w.register_channel(topic, "cdr", w.register_schema(name, "ros2msg", text)) for topic, name, text in (
                ("/n", "std_msgs/msg/Int32", b"int32 data"), ("/n", "std_msgs/msg/Float64", b"float64 data"),
                ("/m", "std_msgs/msg/Int32", b"int32 data")))
        for i in range(200):
            at = T0 + i * 10**7
            w.add_message(broken if i >= 90 else whole, at, b"\0\1\0\0" + (
                struct.pack("<d", i / 4) if i >= 90 else struct.pack("<i", i)), at)
            w.add_message(other, at + 5, b"\0\1\0\0" + struct.pack("<i", -i), at + 5)
        w.finish()
    for name, size in {"_MIN_READ_CHUNK": 1, "SYNC_CHUNK_SIZE": 16, "SCHEMA_ROWS": 32}.items():
        monkeypatch.setattr(core_sync, name, size)
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", f"{tmp_path}{os.pathsep}{changing.parent}")
    index = BagIndex(tmp_path / "index.db")
    ids = {p: index_bag(index, scan_path(p)[0])[0] for p in (path, changing)}
    index.close()
    asked = [(path, "/n,/m", "/n"), (path, "/n,/m", "/m"), (changing, "/joints,/counts,/text", "/joints"),
             (changing, "/joints,/counts,/more", "/counts")]
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://localhost") as page:
        for bag, topics, anchor in asked:
            answers = []
            for most in (10**6, 0):
                synced_tables.clear()
                monkeypatch.setattr(synced_table, "LOADED_WHOLE", most)
                r = await page.get(f"/api/bags/{ids[bag]}/sync", params={
                    "topics": topics, "anchor": anchor, "method": method, "limit": 500})
                assert r.status_code == 200, r.text
                answers.append({**r.json(), "columns": sorted(r.json()["columns"])})
            assert answers[0] == answers[1], (topics, anchor)
            assert answers[0]["total"] == BagFrame(bag).sync(
                topics.split(","), method=method, anchor=anchor).height


def _disk_with_room_for(size: int, monkeypatch) -> list[weakref.ref]:
    """Writes half of what doesn't fit, and then says that the disk is full.
    Returns the files made on it."""
    make, files = synced_table.tempfile.TemporaryFile, []

    class Disk:
        def __init__(self, **kw):
            self.file, self.left = make(**kw), size
            files.append(weakref.ref(self))

        def write(self, data):
            if not self.left:
                raise OSError(28, "No space left on device")
            data = data[:self.left]
            self.left -= len(data)
            return self.file.write(data)

        def __getattr__(self, name):
            return getattr(self.file, name)

    monkeypatch.setattr(synced_table.tempfile, "TemporaryFile", Disk)
    return files


@pytest.mark.asyncio
@pytest.mark.parametrize("room, in_memory, leaves, status", [
    (9_000, 2**20, False, 200), (9_000, 1000, False, 507), (2**30, 2**20, True, 499),
], ids=["the disk fills up", "and memory too", "the page leaves"])
async def test_the_file_goes_with_the_answer(client, known, monkeypatch, room, in_memory, leaves, status):  # noqa: F811
    """Would catch: a disk that stays full, with a file that has no name, until
    Python looks for reference cycles."""
    files = _disk_with_room_for(room, monkeypatch)
    monkeypatch.setattr(synced_table, "LOADED_WHOLE", 0)  # rows are written while messages are read
    for size, n in {"_MIN_READ_CHUNK": 1, "SYNC_CHUNK_SIZE": 16, "SCHEMA_ROWS": 32}.items():
        monkeypatch.setattr(core_sync, size, n)
    monkeypatch.setattr(synced_table, "MAX_IN_MEMORY", in_memory)

    async def left(request):
        return leaves and bool(files)

    monkeypatch.setattr("starlette.requests.Request.is_disconnected", left)
    gc.collect()
    gc.disable()
    try:
        r = await client.get(f"/api/bags/{known[1]}/sync", params={"topics": "/ramp,/fall", "limit": 1})
        assert (r.status_code, len(files)) == (status, 1), r.text
        assert files[0]() is None or files[0]().closed
    finally:
        gc.enable()


@pytest.mark.asyncio
async def test_a_full_disk_and_a_table_too_large_for_memory(client, known, monkeypatch):  # noqa: F811
    """Would catch: the whole table kept in memory instead."""
    _disk_with_room_for(5_000, monkeypatch)
    url = f"/api/bags/{known[1]}/sync"
    assert (await client.get(url, params={"topics": "/ramp,/fall"})).status_code == 200
    monkeypatch.setattr(synced_table, "MAX_IN_MEMORY", 1000)
    r = await client.get(url, params={"topics": "/ramp,/fall"})
    assert r.status_code == 507
    assert "No space left on device" in r.json()["detail"] and "TMPDIR" in r.json()["detail"]


@pytest.mark.asyncio
async def test_moving_the_cursor_does_not_sync_again(client, known, monkeypatch):  # noqa: F811
    """Would catch: eight rests of the cursor reading two topics of 500,000
    messages eight times, with 1.5 GB of memory."""
    syncs = []
    monkeypatch.setattr("resurrector.ingest.scanner.recording_ctime_ns", lambda _: 123)
    whole, sync = BagFrame.sync, core_sync.whole_table_chunks
    monkeypatch.setattr(core_sync, "whole_table_chunks", lambda *a, **kw: syncs.append(kw["method"]) or sync(*a, **kw))
    url, start = f"/api/bags/{known[1]}/sync", BagFrame(known[2]).metadata.start_time_ns
    for method in ("nearest", "interpolate", "sample_and_hold"):
        df = whole(BagFrame(known[2]), TOPICS, method=method)
        syncs.clear()
        for sec in (0, 3.004, 9.99, 14.5, 19.93, 20):
            body = (await client.get(url, params={
                "topics": ",".join(TOPICS), "method": method, "limit": 50, "around_sec": sec})).json()
            first = max(0, min(df["timestamp_ns"].search_sorted(start + round(sec * 1e9)) - 25, df.height - 50))
            assert (body["first_row"], body["total"]) == (first, df.height)
            for got, row in zip(body["data"], df.slice(first, 50).to_dicts(), strict=True):
                assert got == {k: None if isinstance(v, float) and math.isnan(v) else v for k, v in row.items()}
        assert syncs == [method]


def test_sync_cache_needs_a_change_time(tmp_path, monkeypatch):
    # Windows reports a creation time instead. A preserved mtime can hide a rewrite.
    path = tmp_path / "run.mcap"
    path.touch()
    monkeypatch.setattr("resurrector.ingest.scanner.recording_ctime_ns", lambda _: None)
    assert synced_table.table_key(str(path), TOPICS, "nearest", None) is None
    from resurrector.dashboard.cache import density_cache, topic_cache_key

    assert topic_cache_key(1, "/ramp", None, None, 500, path, "series") is None
    density_cache.set(None, {"count": 5})
    assert density_cache.get(None) is None


@pytest.mark.asyncio
async def test_sync_uses_the_selected_anchor_even_with_a_cached_table(client, known):  # noqa: F811
    url = f"/api/bags/{known[1]}/sync"
    params = {"topics": "/ramp,/late_ramp", "limit": 1}
    for options, rows, start in (({}, 2001, 0), ({"anchor": "/late_ramp"}, 1201, 8), ({"anchor": "/ramp"}, 2001, 0)):
        response = await client.get(url, params={**params, **options})
        assert response.status_code == 200, response.text
        body = response.json()
        assert (body["total"], body["t_sec"]) == (rows, [start])
    bad = await client.get(url, params={**params, "anchor": "/fall"})
    assert bad.status_code == 400 and "anchor" in bad.text


@pytest.mark.asyncio
async def test_a_bag_that_changed_is_synced_again(client, known):  # noqa: F811
    """Would catch: the rows of the recording that was at this path before."""
    async def first_time():
        r = await client.get(f"/api/bags/{known[1]}/sync", params={"topics": "/ramp,/fall", "limit": 1})
        return r.json()["data"][0]["timestamp_ns"]

    was = known[2].read_bytes()
    try:
        assert await first_time() == T0
        write_known_values_bag(known[2], T0 + 10**9)
        assert await first_time() == T0 + 10**9
    finally:
        known[2].write_bytes(was)


@pytest.mark.asyncio
@pytest.mark.parametrize("gone", [False, True])
async def test_a_sync_stops_when_the_page_gives_up(known, monkeypatch, gone):  # noqa: F811
    """Would catch: a table nobody waits for any more, still read to its end."""
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(known[0]))
    from resurrector.dashboard.api import app

    read, whole = [], TopicView._iter_chunks
    monkeypatch.setattr(TopicView, "_iter_chunks", lambda self, parser, size: (
        chunk for chunk in whole(self, parser, 500) if read.append(self.name) or True))
    sent, messages = [], iter([{"type": "http.request", "body": b""}])

    async def receive():
        message = next(messages, None)
        if message or gone:
            return message or {"type": "http.disconnect"}
        await asyncio.Event().wait()

    async def send(message):
        sent.append(message)

    await app({
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET", "scheme": "http",
        "path": f"/api/bags/{known[1]}/sync", "raw_path": b"", "root_path": "",
        "query_string": b"topics=/ramp,/fall", "headers": [(b"host", b"localhost")],
        "client": ("127.0.0.1", 1), "server": ("127.0.0.1", 80),
    }, receive, send)
    assert (sent[0]["status"], len(read)) == ((499, 2) if gone else (200, 10))   # 5 chunks of 500 a topic
