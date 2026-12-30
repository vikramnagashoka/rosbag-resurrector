"""What every way to align topics has to say or do alike: bf.sync on both
engines, exports, splits, dataset versions, the dashboard and the agent."""

from __future__ import annotations

import json
import sys

import numpy as np
import polars as pl
import pytest
from fastapi.testclient import TestClient
from polars.testing import assert_frame_equal
from typer.testing import CliRunner

from resurrector import concatenate_bags
from resurrector.agent import tools
from resurrector.cli.main import app as cli
from resurrector.core import concatenated
from resurrector.core.bag_frame import BagFrame
from resurrector.core.dataset import BagRef, DatasetManager, SyncConfig
from resurrector.core.exceptions import AnchorNotSyncedError, LargeTopicError
from resurrector.core.sync import iter_synchronize, synchronize, views_of
from resurrector.dashboard.api import app
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.rlds import fake_tensorflow
from tests.test_bag_diff import _numbers
from tests.test_tables_and_rates import scalars, write

INT = "int64 data\n"


def ints(times):
    return ("t/msg/I", INT, [(t, {"data": i}) for i, t in enumerate(times)])


def every(step, start, stop):
    return [start + i * step for i in range(round((stop - start) / step))]


@pytest.fixture(autouse=True)
def _own_state(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    monkeypatch.setenv("COLUMNS", "300")


def index(bag) -> int:
    db = BagIndex()
    try:
        return index_bag(db, scan_path(bag)[0])[0]
    finally:
        db.close()


def version(tmp_path, bags, topics, sync, format="parquet"):
    """The folder of a new dataset version's export."""
    manager = DatasetManager(tmp_path / "ds.db")
    manager.create("ds")
    manager.create_version("ds", "1", [BagRef(path=str(b)) for b in bags], topics=topics, sync_config=sync,
                           export_format=format)
    return manager.export_version("ds", "1", str(tmp_path / "ds"))


# ------------------------------------------------ values held past a topic's end

BOTH = ["/a", "/b"]


@pytest.fixture
def stops(tmp_path):
    """/a runs for 10 s, /b from 3 to 5 s, both at 10 Hz."""
    return write(tmp_path / "stops.mcap", {"/a": scalars(every(0.1, 0, 10)), "/b": scalars(every(0.1, 3, 5))})


def expected(bag, method, tolerance, boundary="null"):
    """The rows outside /b's time that show a value, counted from the table."""
    df = synchronize(views_of(BagFrame(bag), BOTH), method, tolerance, "/a", boundary=boundary)
    t = (df["timestamp_ns"] - df["timestamp_ns"][0]).to_numpy() / 1e9
    shown = df["b__data"].is_not_nan().to_numpy()
    return int((shown & (t > 4.95)).sum()), int((shown & (t < 2.95)).sum())


def lines(after, before, name="tolerance_ms"):
    return [f"{n} rows are {where} message of /b and show its value, up to {far} s {how}. Set {name} to leave them empty."
            for n, where, far, how in ((after, "after the last", "5.00", "old"), (before, "before the first", "3.00", "early"))
            if n]


HELD = [
    # method, tolerance, boundary, rows after /b, rows before it
    ("sample_and_hold", None, "null", 50, 0),
    ("sample_and_hold", "no limit", "null", 50, 0),
    ("sample_and_hold", float("inf"), "null", 50, 0),
    ("nearest", "no limit", "null", 50, 30),
    ("interpolate", None, "hold", 50, 30),
    # A limit someone set, and rows without a value: nothing to say.
    ("sample_and_hold", 2000, "null", 0, 0),
    ("nearest", None, "null", 0, 0),
    ("nearest", 10_000, "null", 0, 0),
    ("interpolate", None, "null", 0, 0),
    ("interpolate", None, "drop", 0, 0),
]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("method, tolerance, boundary, after, before", HELD)
def test_values_from_outside_a_topics_time_are_said(stops, caplog, engine, method, tolerance, boundary, after, before):
    """Would catch: /b's last value in the 5 s after /b stopped, looking like
    a measurement, with no word about it."""
    views = views_of(BagFrame(stops), BOTH)
    list(iter_synchronize(views, method, tolerance, "/a", engine=engine, boundary=boundary, chunk_size=7))
    assert caplog.messages == lines(after, before)
    if after or before:
        assert expected(stops, method, tolerance, boundary) == (after, before)


@pytest.mark.parametrize("tolerance", [None, "no limit"])
def test_every_door_says_which_values_are_held(stops, tmp_path, caplog, tolerance):
    """Would catch: only the dashboard's table saying so, and only when the tolerance was left out."""
    said, asked = lines(50, 0), {} if tolerance is None else {"tolerance_ms": tolerance}
    number, client = index(stops), TestClient(app, raise_server_exceptions=False)
    r = client.get(f"/api/bags/{number}/sync", params={"topics": "/a,/b", "method": "sample_and_hold", **asked})
    assert r.json()["notes"] == said
    r = client.post(f"/api/bags/{number}/export", params={
        "topics": "/a,/b", "sync": True, "sync_method": "sample_and_hold", "output_dir": str(tmp_path / "x"),
        **({} if tolerance is None else {"sync_tolerance_ms": tolerance})})
    assert r.json()["notes"] == lines(50, 0, "sync_tolerance_ms"), r.text
    for call, args in (("sync_topics", {"method": "sample_and_hold", **asked}),
                       ("export", {"sync": {"method": "sample_and_hold", **asked}})):
        out = tools.call(call, {"bag": str(stops), "topics": BOTH, **args})
        assert said[0] in out["notes"], out
    caplog.clear()
    version(tmp_path, [stops], BOTH, SyncConfig(method="sample_and_hold", tolerance_ms=tolerance))
    assert caplog.messages == lines(50, 0, "tolerance_ms of a new version")
    caplog.clear()
    flags = [] if tolerance is None else ["--sync-tolerance-ms", tolerance]
    r = CliRunner().invoke(cli, ["export", str(stops), "-t", "/a", "-t", "/b", "--sync", "sample_and_hold", *flags,
                                 "-o", str(tmp_path / "cli")])
    assert r.exit_code == 0 and caplog.messages == lines(50, 0, "--sync-tolerance-ms"), r.output


def test_values_as_old_as_usual_are_not_news(tmp_path, caplog):
    """Would catch: a warning on every bag, because a 1 Hz topic's last value
    is up to a second old at the end, as it is in between; and on /map, sent once to stay."""
    from resurrector.ingest.latched import LATCHED_QOS

    slow = {"/a": scalars(every(0.01, 0, 10)), "/slow": scalars(every(1, 0, 10)), "/tf_static": scalars([0])}
    bf = BagFrame(write(tmp_path / "slow.mcap", slow))
    for engine in ("eager", "streaming"):
        bf.sync(list(slow), method="sample_and_hold", engine=engine)
    assert caplog.messages == []
    bf = BagFrame(write(tmp_path / "map.mcap", {"/a": slow["/a"], "/map": scalars([0]), "/goal": scalars([2])}))
    for info in bf.topics:
        if info.name == "/map":
            info.channel_metadata["offered_qos_profiles"] = LATCHED_QOS
    for engine in ("eager", "streaming"):
        caplog.clear()
        bf.sync(["/a", "/map", "/goal"], method="sample_and_hold", engine=engine)
        assert [m.split(" message of ")[1].split()[0] for m in caplog.messages] == ["/goal"]


# ------------------------------------------------ two messages at one time


@pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
def test_of_messages_at_one_time_every_engine_takes_the_last(tmp_path, method):
    """Would catch: a value that changes when the topic passes a million messages."""
    times = [t + off for t in range(20) for off in (0.01, 0.01, 0.01)]
    bf = BagFrame(write(tmp_path / "twice.mcap", {
        "/a": scalars([t + off for t in range(20) for off in (0, 0.01, 0.02)]),
        "/b": ints(sorted(times))}))
    eager, streaming = (bf.sync(BOTH, method=method, anchor="/a", engine=e) for e in ("eager", "streaming"))
    assert_frame_equal(eager, streaming)
    at = eager.filter((pl.col("timestamp_ns") % 10**9) == 10**7)["b__data"]
    assert at.to_list() == [3 * i + 2 for i in range(20)]


# ------------------------------------------------ one anchor for one dataset


@pytest.fixture
def swaps(tmp_path):
    """/a has the most messages in all, /b in the second half."""
    return write(tmp_path / "swaps.mcap", {
        "/a": ints(every(0.01, 0, 5) + every(0.1, 5, 10)), "/b": ints(every(0.1, 0, 5) + every(0.02, 5, 10)),
        "/end": scalars([10])})


def tables(folder, parts):
    return [pl.read_parquet(folder / p / "synced.parquet") for p in parts]


HALVES = {"train": 0.5, "val": 0.5}


@pytest.mark.parametrize("door", ["python", "cli"])
def test_the_splits_of_an_export_fit_together(swaps, tmp_path, door):
    """Would catch: train with a row per message of /a and val with one per
    message of /b, their columns in another order and of other types."""
    out = tmp_path / "x"
    if door == "python":
        BagFrame(swaps).export(BOTH, output=str(out), sync=True, split=HALVES)
    else:
        r = CliRunner().invoke(cli, ["export", str(swaps), "-t", "/a", "-t", "/b", "--sync", "nearest", "--split", "train=.5",
                                     "--split", "val=.5", "-o", str(out)])
        assert r.exit_code == 0 and "Synced: nearest to /a, with" in " ".join(r.output.split()), r.output
    train, val = tables(out, HALVES)
    assert train.schema == val.schema and train.schema["a__data"] == pl.Int64
    assert (train.height, val.height) == (500, 50)
    assert json.loads((out / ".resurrector-export.json").read_text())["sync"]["anchor"] == "/a"


def test_the_bags_of_a_version_fit_together(swaps, tmp_path):
    other = write(tmp_path / "other.mcap", {"/a": ints(every(0.1, 0, 5)), "/b": ints(every(0.05, 0, 5))})
    out = version(tmp_path, [swaps, other], BOTH, SyncConfig())
    first, second = (pl.read_parquet(p) for p in sorted(out.rglob("synced.parquet")))
    assert first.schema == second.schema and first.schema["a__data"] == pl.Int64
    assert json.loads((out / ".resurrector-export.json").read_text())["sync"]["anchor"] == "/a"


def test_an_anchor_that_one_part_lacks_is_not_picked(tmp_path, caplog):
    """Would catch: a val split left out, because the topic with the most
    messages in the whole bag has none there."""
    first = every(0.01, 0, 5)
    bag = write(tmp_path / "ends.mcap", {"/a": ints(first), "/b": ints(every(0.1, 0, 10)), "/c": ints([10])})
    BagFrame(bag).export([*BOTH, "/c"], output=str(tmp_path / "x"), sync=True, split=HALVES)
    train, val = tables(tmp_path / "x", HALVES)
    assert (train.height, val.height) == (50, 50) and train.schema["b__data"] == val.schema["b__data"] == pl.Int64

    caplog.clear()
    bag = write(tmp_path / "apart.mcap", {"/a": ints(first), "/b": ints(every(0.1, 5, 10)), "/end": scalars([10])})
    BagFrame(bag).export(BOTH, output=str(tmp_path / "y"), sync=True, split=HALVES)
    train, val = tables(tmp_path / "y", HALVES)
    assert (train.height, val.height) == (500, 50)
    said = [m for m in caplog.messages if m.startswith("No topic has messages in every split")]
    assert len(said) == 1 and said[0].endswith("name it with sync_anchor. A split without messages on it is left out.")
    out = BagFrame(bag).export(BOTH, output=str(tmp_path / "z"), sync=True, split=HALVES, sync_anchor="/a")
    assert [p.parent.name for p in out.rglob("synced.parquet")] == ["train"]


@pytest.mark.parametrize("shares", ["a topic without messages", "no topic"])
@pytest.mark.parametrize("door", ["python", "cli"])
def test_a_versions_export_names_settings_that_can_be_given(tmp_path, monkeypatch, caplog, door, shares):
    """Would catch: "name it with sync_anchor" and "Set tolerance_ms" from `dataset export`, which takes neither."""
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "v.db"))
    five = ("float64 data", [i * 10**8 for i in range(50)])
    short = ("float64 data", [10**8])
    other = {"/c": five, "/d": short} | ({"/a": ("float64 data", [])} if shares != "no topic" else {})
    bags = [_numbers(tmp_path / "one.mcap", {"/a": five, "/b": short}), _numbers(tmp_path / "two.mcap", other)]

    def export(name, anchor=None, bags=bags):
        caplog.clear()
        out = tmp_path / "out" / door / name
        if door == "python":
            mgr = DatasetManager(tmp_path / "v.db")
            try:
                mgr.get_dataset("d") or mgr.create("d")
                mgr.create_version("d", name, [BagRef(str(b)) for b in bags],
                                   sync_config=SyncConfig("sample_and_hold", anchor=anchor))
                mgr.export_version("d", name, str(out))
            finally:
                mgr.close()
        else:
            CliRunner().invoke(cli, ["dataset", "create", "d"])
            for args in (["add-version", "d", name, *(a for b in bags for a in ("-b", str(b))), "--sync", "sample_and_hold",
                          *(["--sync-anchor", anchor] if anchor else [])], ["export", "d", name, "-o", str(out)]):
                r = CliRunner().invoke(cli, ["dataset", *args])
                assert r.exit_code == 0, r.output
        return [m for m in caplog.messages if m.startswith("No topic has")], [m for m in caplog.messages if "to leave" in m], out

    flags = {"python": ("sync_anchor of a new version", "tolerance_ms of a new version"),
             "cli": ("--sync-anchor of a new version (`dataset add-version`)", "--sync-tolerance-ms of a new version (`dataset add-version`)")}
    (anchor,), late, _ = export("1")
    assert late and all(f"Set {flags[door][1]} to leave" in m for m in late), late
    if shares == "no topic":
        assert anchor.endswith("To sync all to one topic, use only bags that have it.")
        assert not export("2", bags=bags[:1])[0]
    else:
        assert anchor.endswith(f"name it with {flags[door][0]}. A bag without messages on it is left out.")
        none, _, out = export("2", anchor="/a")
        assert not none and len(list(out.rglob("synced.parquet"))) == 1


# ------------------------------------------------ the types of an RLDS dataset's splits


def test_rlds_splits_have_the_same_columns_and_types(tmp_path, monkeypatch):
    """Would catch: a text with no message in val made a float64 there, and a
    flag with a gap in one split a float64 in that one, so tf.data can't join them."""
    monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
    monkeypatch.setattr("resurrector.core.export._module_installed", lambda name: True)
    flags = ("t/msg/B", "bool data\n", [(t, {"data": True}) for t in every(0.1, 0, 7)])
    words = ("t/msg/S", "string data\n", [(t, {"data": "w"}) for t in every(0.1, 0, 5)])
    counts = ("t/msg/I", INT, [(t, {"data": 7}) for t in every(0.1, 5, 10)])
    grows = ("t/msg/L", "float64[] data\n", [(t, {"data": [1.0] * (1 + (t > 8))}) for t in every(0.1, 0, 10)])
    bag = write(tmp_path / "types.mcap", {"/a": scalars(every(0.1, 0, 10)), "/flag": flags, "/word": words,
                                          "/count": counts, "/grows": grows})
    split = {"train": 0.5, "val": 0.25, "test": 0.25}
    topics = ["/a", "/flag", "/word", "/count", "/grows"]
    for sync in (True, False):
        out = tmp_path / f"x{sync}"
        BagFrame(bag).export(topics, format="rlds", output=str(out), sync=sync, sync_anchor="/a" if sync else None, split=split)
        for dataset in ([""] if sync else ["a", "flag", "word", "count", "grows"]):
            features = [json.loads((out / s / dataset / "features.json").read_text()) for s in split
                        if (out / s / dataset / "features.json").exists()]
            assert all(f == features[0] for f in features), dataset
            if sync:
                assert len(features) == 3
                assert not list(out.rglob(".columns"))
    steps = features_of(tmp_path / "xTrue" / "val")
    assert "text_feature" in steps["word__data"]["pythonClassName"] and "grows__data.1" in steps


def features_of(folder):
    root = json.loads((folder / "features.json").read_text())["featuresDict"]["features"]
    steps = root["steps"]["sequence"]["feature"]["featuresDict"]["features"]
    return steps["observation"]["featuresDict"]["features"]


def test_a_text_column_without_a_value_is_empty_text(tmp_path, monkeypatch):
    """Would catch: a whole dataset where it matched no row calling it a float64."""
    from resurrector.core.rlds_export import RldsWriter

    monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
    chunk = pl.DataFrame({"timestamp_ns": [1, 2], "s": pl.Series([None, None], dtype=pl.String),
                          "b": pl.Series([None, None], dtype=pl.Binary), "n": pl.Series([None, None], dtype=pl.Int64),
                          "u": pl.Series([None, None])})
    writer = RldsWriter(tmp_path)
    writer.episode("a", [chunk])
    writer.finish("")
    assert not writer.failures
    feature = features_of(tmp_path)
    kinds = {name: (f["pythonClassName"].rsplit(".")[-1], f.get("tensor", {}).get("dtype")) for name, f in feature.items()}
    assert kinds == {"s": ("Text", None), "b": ("Scalar", "string"), "n": ("Tensor", "float64"), "u": ("Tensor", "float64")}


# ------------------------------------------------ what's wrong is one error


def test_an_anchor_outside_the_topics_is_one_error(stops, tmp_path):
    """Would catch: a KeyError from bf.sync and a ValueError from bf.export, so code that catches one misses the other."""
    bf = BagFrame(write(tmp_path / "c.mcap", {t: scalars(every(0.1, 0, 2)) for t in ("/a", "/b", "/c")}))
    for call in (lambda: bf.sync(BOTH, anchor="/c"),
                 lambda: iter_synchronize(views_of(bf, BOTH), anchor="/c"),
                 lambda: bf.export(BOTH, output=str(tmp_path / "x"), sync=True, sync_anchor="/c"),
                 lambda: bf.export(BOTH, output=str(tmp_path / "x"), sync=True, sync_anchor="/c", split=HALVES)):
        with pytest.raises(AnchorNotSyncedError) as e:
            call()
        assert isinstance(e.value, KeyError) and isinstance(e.value, ValueError)
        assert str(e.value) == "The anchor /c isn't one of the synced topics: /a, /b."


# ------------------------------------------------ bags end to end


def test_concatenated_bags_can_be_aligned(tmp_path, monkeypatch):
    """Would catch: a TypeError, and a topic over the limit read into memory without being asked."""
    bags = [write(tmp_path / f"{i}.mcap", {"/a": ints(every(0.1, 10 * i, 10 * i + 5)), "/b": ints(every(0.2, 10 * i, 10 * i + 5))})
            for i in range(3)]
    both = concatenate_bags(bags)
    frames = [synchronize(views_of(both, BOTH), engine=e) for e in ("auto", "eager", "streaming")]
    each = pl.concat([BagFrame(b).sync(BOTH, anchor="/a") for b in bags])
    for df in frames:
        assert_frame_equal(df, each)
    from resurrector.core.export import Exporter

    Exporter().export(both, BOTH, output_dir=str(tmp_path / "x"), sync=True)
    assert_frame_equal(pl.read_parquet(tmp_path / "x" / "synced.parquet"), each)

    monkeypatch.setattr(concatenated, "LARGE_TOPIC_THRESHOLD", 100)
    with pytest.raises(LargeTopicError, match="150 messages"):
        both["/a"].to_polars()
    assert both["/a"].to_polars(force=True).height == 150 and np.all(both["/b"].to_polars()["data"].to_numpy() >= 0)


def test_the_dashboard_names_what_it_synced_with(stops):
    """Would catch: "Auto (most messages)" with no word on which topic that was."""
    client, number = TestClient(app), index(stops)
    for asked, used in (({}, ("/a", 50)), ({"method": "interpolate"}, ("/a", "no limit")),
                        ({"anchor": "/b", "tolerance_ms": 5}, ("/b", 5))):
        for _ in range(2):  # the second is answered from the file the first left
            r = client.get(f"/api/bags/{number}/sync", params={"topics": "/a,/b", **asked}).json()
            assert (r["anchor"], r["tolerance_ms"]) == used


