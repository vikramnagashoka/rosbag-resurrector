"""uint64 values of 2**63 and more, which don't fit an int64.

Polars read such a field as Int128, which NumPy and Arrow don't have: the
sync, ``to_numpy()`` and the synced exports ended in a PanicException (not an
Exception, so no handler caught it), and the LeRobot export left the field
out without a word. Every value here is compared with the one written.
"""

from __future__ import annotations

import json
import math
import re
import subprocess
import sys
from itertools import accumulate

import numpy as np
import polars as pl
import pytest
from fastapi.testclient import TestClient

from resurrector.agent import tools
from resurrector.core import export as export_module
from resurrector.core.bag_frame import BagFrame
from resurrector.core.streaming import concat_chunks
from resurrector.core.transforms import apply_polars_expression, evaluate_message_filter, filter_message, iter_downsample_temporal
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


@pytest.mark.parametrize("other", [[0.5, -1.5], [-1, 3], [None, 0.25], [True, False]])
def test_a_column_beside_one_of_uint64_keeps_its_values(other):
    """A chunk with a value of 2**63 made every other chunk's column UInt64: 0.5 was 0, and -1.5 raised an error."""
    big = [2**63 + 2049, 5]
    chunks = [pl.DataFrame({"a": big, "b": big}, schema={"a": pl.UInt64, "b": pl.UInt64}),
              pl.DataFrame({"a": other, "b": [1, 2]})]
    for order in (chunks, chunks[::-1]):
        table = concat_chunks(order)
        a = [v for c in order for v in c["a"].to_list()]
        assert table["a"].dtype == (pl.UInt64 if other == [True, False] else pl.Float64)  # polars 2 has Int128 for -1
        assert table["a"].to_list() == [v if v is None or table["a"].dtype == pl.UInt64 else float(v) for v in a]
        assert table["b"].to_list() == [v for c in order for v in c["b"].to_list()]  # whole, whatever `a` has


@pytest.mark.parametrize("others", [
    [pl.Series([1, 2], dtype=pl.Int32)], [pl.Series([1, 2], dtype=pl.UInt8)], [pl.Series([None, None], dtype=pl.Null), pl.Series([1, 2])],
    [pl.Series([None, None], dtype=pl.Null)],
], ids=["int32", "uint8", "null and int64", "null"])
def test_whole_numbers_of_any_size_beside_uint64_stay_whole(others):
    """Would catch: 2**63 + 2049 as 2**63 + 2048 beside a small type, or a chunk without a value."""
    columns = [pl.Series([2**63 + 2049, 5], dtype=pl.UInt64), *others]
    for order in (columns, columns[::-1]):
        table = concat_chunks([pl.DataFrame({"x": c}) for c in order])
        assert table["x"].dtype == pl.UInt64 and table["x"].to_list() == [v for c in order for v in c.to_list()]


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


CLOCK = 1_700_000_010_000_000_000
WHOLE = {
    "timestamp_ns": [CLOCK + i * 10**7 for i in range(2001)], "i": [2**60 + i for i in range(2001)],
    "u": [2**63 + i for i in range(2001)], "s": [i % 5 for i in range(2001)], "b": [i % 2 == 0 for i in range(2001)],
}
T, I, U, S, B = WHOLE.values()


@pytest.mark.parametrize("expression, value", [
    ('pl.col("timestamp_ns").sum()', sum(T)), ('pl.col("i").sum()', sum(I)), ('pl.col("u").sum()', sum(U)),
    ('pl.col("i").cum_sum()', list(accumulate(I))), ('pl.col("i") * 16', [i * 16 for i in I]),
    ('16 * pl.col("i")', [i * 16 for i in I]), ('pl.col("i").mul(other=16)', [i * 16 for i in I]),
    ('pl.col("i") ** 2', [i * i for i in I]), ('pl.col("i").pow(2)', [i * i for i in I]),
    ('pl.col("i").pow(exponent=2)', [i * i for i in I]), ('pl.col("s") ** 3', [float(s**3) for s in S]),
    ('pl.col("i") ** 3', [float(i) ** 3 for i in I]), ('2 ** (pl.col("s") + 60)', [2.0 ** (s + 60) for s in S]),
    ('pl.col("i").product()', math.inf), ('(pl.col("s") * 0 + 2).head(100).product()', 2.0**100),
    ('-pl.col("i")', [-i for i in I]), ('-pl.col("u")', [-u for u in U]), ('pl.col("s").neg()', [-s for s in S]),
    ('pl.col("i").len() - 5000', -2999), ('pl.col("i").count().sub(5000)', -2999), ('pl.col("b").sum() - 5000', -3999),
    ('pl.sum_horizontal("b", "b") - 3', [2 * b - 3 for b in B]), ('pl.col("u").diff()', [None] + [1] * 2000),
    ('pl.col("u") - pl.col("u").max()', [u - U[-1] for u in U]), ('pl.col("i") // 3', [i // 3 for i in I]),
    ('pl.col("i") % 7', [i % 7 for i in I]), ('pl.col("i").arg_max()', 2000), ('pl.col("u").arg_max()', 2000),
    ('pl.col("u").arg_min()', 0), ('pl.col("u")', U), ('pl.col("i").mean()', pytest.approx(sum(I) / 2001, rel=1e-12)),
    ('pl.col("i").rolling_sum_by("timestamp_ns", "20000000i")', [I[0], *map(sum, zip(I, I[1:]))]),
    ('pl.col("s").rolling_max_by(by=pl.col("timestamp_ns"), window_size="10000000i")', S),
    ('pl.when(pl.col("b")).then(pl.col("i") * 100)', [i * 100 if b else None for i, b in zip(I, B)]),
    # These depend on how many bits the field has.
    ('(pl.col("s") - 1).bitwise_count_ones().min()', 0), ('pl.col("s").bitwise_count_zeros().max()', 32),
    ('pl.col("i").reinterpret(signed=False)', I), ('pl.col("s").upper_bound()', 2**31 - 1),
    ('pl.col("s").ewm_mean_by("timestamp_ns", half_life="10000000i").head(2)', [0.0, 0.5]),
])
def test_an_expression_counts_as_python_does(expression, value):
    """Would catch: a sum of 2,001 clock times of 7499110447442502656, of 3401700020010000000000."""
    table = pl.DataFrame(WHOLE, schema_overrides={"u": pl.UInt64, "s": pl.Int32})
    got = apply_polars_expression(table, expression)
    assert (got.to_list() if isinstance(value, list) else got[0]) == value
    # Only what 64 bits don't hold has a type that NumPy lacks.
    whole = [v for v in (value if isinstance(value, list) else [value]) if type(v) is int] or [0]
    fits = -2**63 <= min(whole) and max(whole) < 2**63 or min(whole) >= 0 and max(whole) < 2**64
    assert (got.dtype != pl.Int128) == fits


@pytest.mark.parametrize("where, holds", [
    ("n * 16 > 0", True), ("n + n < 0", False), ("-n < 0", True), ("n.neg() < 0", True), ("n.mul(16) < n", False),
    ("n ** 2 > n", True), ("n.pow(2) < 0", False), ("n ** 3 > n", True), ("n - 2 * n < 0", True)])
@pytest.mark.parametrize("kind", ["int64", "uint64"])
def test_a_condition_counts_as_python_does(tmp_path, kind, where, holds):
    """The same in the bridge's filter and find_events. Would catch: a counter of 2**60 that times 16 is 0."""
    path = write_typed_bag(tmp_path / "n.mcap", {"/t": ("acme_msgs/msg/N", f"{kind} n\n")},
                           [(i * STEP, "/t", {"n": 2**60 + i}) for i in range(20)])
    found = tools.call("find_events", {"bag": str(path), "topic": "/t", "where": where})
    assert sum(e["messages"] for e in found["events"]) == 20 * holds
    names = re.sub(r"\bn\b", 'pl.col("n")', where)
    assert evaluate_message_filter({"n": 2**60}, names) is holds


@pytest.mark.parametrize("site", ["transform", "bridge", "find_events"])
def test_a_crash_inside_polars_is_said_as_an_error(tmp_path, monkeypatch, site):
    """Its PanicException isn't an Exception. Would catch: a server that hangs up instead of answering."""
    def crash(*_a, **_k):
        raise pl.exceptions.PanicException("not implemented")

    path = write_typed_bag(tmp_path / "n.mcap", {"/t": ("acme_msgs/msg/N", "int64 n\n")}, [(0, "/t", {"n": 1})])
    table = pl.DataFrame({"n": [1]})
    monkeypatch.setattr(pl.LazyFrame, "collect", crash)
    if site == "bridge":  # from polars 2 on, a select of a DataFrame goes another way
        monkeypatch.setattr(pl.DataFrame, "select", crash)
    if site == "transform":
        with pytest.raises(ValueError, match="not implemented"):
            apply_polars_expression(table, 'pl.col("n") + 1')
    elif site == "bridge":
        passes, why = filter_message({"n": 1}, 'pl.col("n") > 0')
        assert not passes and "not implemented" in why
    else:
        monkeypatch.undo()
        whole = pl.DataFrame.select
        monkeypatch.setattr(pl.DataFrame, "select", lambda self, *a, **k: (
            crash() if len(a) == 2 and a[0] == "timestamp_ns" else whole(self, *a, **k)))
        error = tools.call("find_events", {"bag": str(path), "topic": "/t", "where": "n > 0"})["error"]
        assert error["code"] == "bad_expression" and "not implemented" in error["message"]
