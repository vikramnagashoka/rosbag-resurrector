"""uint64 values of 2**63 and more, which don't fit an int64.

Polars read such a field as Int128, which NumPy and Arrow don't have: the
sync, ``to_numpy()`` and the synced exports ended in a PanicException (not an
Exception, so no handler caught it), and the LeRobot export left the field
out without a word. Every value here is compared with the one written.
"""

from __future__ import annotations

import json
import subprocess
import sys

import numpy as np
import polars as pl
import pytest
from fastapi.testclient import TestClient

from resurrector.agent import tools
from resurrector.core import export as export_module
from resurrector.core.bag_frame import BagFrame
from resurrector.core.streaming import concat_chunks
from resurrector.core.transforms import apply_polars_expression, iter_downsample_temporal
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.typed_bag import FLOAT, write_typed_bag

HASH = ("my_msgs/msg/Hash", "uint64 id\nuint64 late\nuint64 early\nint64 delta\n")
STEP = 10_000_000


def _row(i: int) -> dict:
    """`id` is big in every other message, `late` only from 60 on, `early` only before 60."""
    return {"id": 2**64 - 1 - i if i % 2 else i, "late": 2**63 + i if i >= 60 else i,
            "early": 2**63 + i if i < 60 else i, "delta": -i}


ROWS = [_row(i) for i in range(100)]


@pytest.fixture
def bag(tmp_path):
    messages = [(i * STEP, "/hash", row) for i, row in enumerate(ROWS)]
    messages += [(i * STEP, "/x", {"data": i / 2}) for i in range(120)]
    return write_typed_bag(tmp_path / "hash.mcap", {"/hash": HASH, "/x": FLOAT}, messages)


def _exact(df: pl.DataFrame, prefix: str = "") -> bool:
    return all(df[prefix + c].to_list() == [r[c] for r in ROWS] for c in ROWS[0])


def _rounded(df, prefix: str = "") -> bool:
    return all(np.array_equal(np.asarray(df[prefix + c])[:100], [float(r[c]) for r in ROWS]) for c in ROWS[0])


def test_every_table_has_the_values_written(bag):
    view = BagFrame(bag)["/hash"]
    assert _exact(view.to_polars())
    # Chunks of small values are Int64, chunks with a big one UInt64: polars
    # makes Float64 of the two, which rounds.
    chunks = list(view.iter_chunks(25))
    assert {c.schema["late"] for c in chunks} == {pl.Int64(), pl.UInt64()}
    assert _exact(concat_chunks(chunks))
    assert _exact(concat_chunks(iter_downsample_temporal(chunks, 100)))
    with view.materialize_ipc_cache(25) as cache:
        assert _exact(cache.scan().collect())
    assert view.to_numpy()["id"].tolist() == [r["id"] for r in ROWS]
    assert view.to_pandas()["id"].tolist() == [r["id"] for r in ROWS]


@pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_a_sync_keeps_the_anchors_values_and_says_which_others_it_rounds(bag, engine, method, caplog, monkeypatch):
    monkeypatch.setattr("resurrector.core.sync._MIN_READ_CHUNK", 25)
    monkeypatch.setattr("resurrector.core.sync.SYNC_CHUNK_SIZE", 25)
    monkeypatch.setattr("resurrector.core.sync.SCHEMA_ROWS", 25)
    bf = BagFrame(bag)
    assert _exact(bf.sync(["/hash", "/x"], anchor="/hash", engine=engine, method=method), "hash__")
    assert "2**53" not in caplog.text
    assert _rounded(bf.sync(["/hash", "/x"], anchor="/x", engine=engine, method=method), "hash__")
    assert "/hash has integers beyond +/-2**53 in" in caplog.text and "export /hash without sync" in caplog.text


def test_every_format_holds_them_or_says_it_rounds(bag, tmp_path, monkeypatch, caplog):
    h5py = pytest.importorskip("h5py")
    # Parquet took its types from the first chunk, and failed on the first big value after it.
    monkeypatch.setattr(export_module, "CHUNK_SIZE", 25)
    bf = BagFrame(bag)
    out = tmp_path / "out"
    for fmt in ("csv", "parquet"):
        bf.export(topics=["/hash"], format=fmt, output=out / fmt)
    assert _exact(pl.read_csv(out / "csv" / "hash.csv", schema_overrides=bf["/hash"].to_polars().schema))
    assert _exact(pl.read_parquet(out / "parquet" / "hash.parquet"))
    assert [p.name for p in (out / "parquet").iterdir() if not p.name.startswith(".")] == ["hash.parquet"]
    assert "2**53" not in caplog.text
    for fmt in ("hdf5", "numpy"):
        caplog.clear()
        bf.export(topics=["/hash"], format=fmt, output=out / fmt)
        assert "'late' has integers beyond +/-2**53" in caplog.text
    assert _rounded(np.load(out / "numpy" / "hash.npz"))
    with h5py.File(out / "hdf5" / "hash.h5") as f:
        assert _rounded(f["hash"])


def test_an_expression_works_on_them(bag):
    """In UInt64, 0 - 1 is 18446744073709551615 and `big > -1` is null."""
    df = BagFrame(bag)["/hash"].to_polars()
    assert apply_polars_expression(df, 'pl.col("late") - 1').to_list() == [r["late"] - 1 for r in ROWS]
    assert apply_polars_expression(df, 'pl.col("id") > -1').to_list() == [True] * 100


def test_the_agent_tools_find_and_sync_them(bag, tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setattr(tools, "CHUNK_SIZE", 25)
    ctx = tools.make_context(tmp_path / "out")
    for where, found in ((f"late >= {2**63}", 40), ("early > -1", 100), (f"id == {2**64 - 2}", 1)):
        r = tools.call("find_events", {"bag": str(bag), "topic": "/hash", "where": where}, ctx)
        assert sum(e["messages"] for e in r["events"]) == found, r
    # A process of its own: a PanicException left `resurrector tool` with no output at all.
    done = subprocess.run(
        [sys.executable, "-m", "resurrector", "tool", "sync_topics", "--out", str(tmp_path / "o"), "--args",
         json.dumps({"bag": str(bag), "topics": ["/hash", "/x"]})], capture_output=True, text=True, check=True)
    assert _rounded(pl.read_parquet(json.loads(done.stdout)["path"]), "hash__")


def test_the_dashboard_exports_them(bag, tmp_path, monkeypatch):
    """It answered 500 for the synced export."""
    from resurrector.dashboard.api import app

    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    index = BagIndex()
    bag_id = index_bag(index, scan_path(bag)[0])[0]
    index.close()
    client = TestClient(app, raise_server_exceptions=False)
    r = client.post(f"/api/bags/{bag_id}/export", params={
        "topics": "/hash,/x", "format": "parquet", "sync": True, "output_dir": str(tmp_path / "o")})
    assert r.status_code == 200, r.text
    assert _rounded(pl.read_parquet(tmp_path / "o" / "synced.parquet"), "hash__")
    r = client.get(f"/api/bags/{bag_id}/topics/hash", params={"limit": 100})
    assert [row["id"] for row in json.loads(r.text)["data"]] == [r["id"] for r in ROWS]


def test_numpy_and_pandas_say_when_a_gap_rounds_them(tmp_path, caplog):
    """An array column with a value missing is float64 there."""
    bag = write_typed_bag(tmp_path / "ids.mcap", {"/ids": ("my_msgs/msg/Ids", "uint64[] ids\n")},
                          [(i * STEP, "/ids", {"ids": [2**63 + 1] * (i % 2 + 1)}) for i in range(4)])
    view = BagFrame(bag)["/ids"]
    view.to_polars()
    assert "2**53" not in caplog.text
    view.to_numpy()
    assert "/ids: ids.1 has integers beyond +/-2**53 and no value in some messages" in caplog.text
    caplog.clear()
    view.to_pandas()
    assert "ids.1" in caplog.text
