"""The dashboard's synced table: one sync, then rows from its file."""

from __future__ import annotations

import asyncio
import math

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
    table = SyncedTable(df, {"notes": ["a note"]})
    assert (table.total, table.about, table.stored) == (n, {"notes": ["a note"]}, disk == "fits")
    for first, rows in ((0, 5), (5, 5), (6, 2), (7, 7), (0, 40), (33, 100), (40, 5)):
        got = table.rows(first, rows)
        assert got.schema == df.schema and got.equals(df.slice(first, rows)), (first, rows)
    for ts in [0, *(2**62 + d for d in range(-1, 145)), 2**63 - 1]:
        assert table.row_at(ts) == df["timestamp_ns"].search_sorted(ts), ts
    empty = SyncedTable(df.clear(), {})
    assert (empty.total, empty.rows(0, 50).schema, empty.row_at(5)) == (0, df.schema, 0)


@pytest.mark.asyncio
async def test_moving_the_cursor_does_not_sync_again(client, known, monkeypatch):  # noqa: F811
    """Would catch: eight rests of the cursor reading two topics of 500,000
    messages eight times, with 1.5 GB of memory."""
    syncs = []
    monkeypatch.setattr("resurrector.ingest.scanner.recording_ctime_ns", lambda _: 123)
    whole, sync = BagFrame.sync, core_sync.synchronize
    monkeypatch.setattr(core_sync, "synchronize", lambda *a, **kw: syncs.append(kw["method"]) or sync(*a, **kw))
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
