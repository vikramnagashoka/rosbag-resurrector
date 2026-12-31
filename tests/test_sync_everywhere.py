"""What every way to align topics has to say or do alike: bf.sync on both
engines, exports, splits, dataset versions, the dashboard and the agent."""

from __future__ import annotations

import json
import re
import struct
import sys
from importlib.util import find_spec
from pathlib import Path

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
from resurrector.core import sync as sync_module
from resurrector.core.bag_frame import BagFrame
from resurrector.core.dataset import BagRef, DatasetManager, SyncConfig
from resurrector.core.exceptions import AnchorNotSyncedError, LargeTopicError, SyncSchemaDriftError
from resurrector.core.sync import iter_synchronize, start_sync, synchronize, views_of
from resurrector.core.transforms import iter_downsample_temporal
from resurrector.dashboard.api import app
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures import mcap_bytes
from tests.fixtures.rlds import fake_tensorflow
from tests.test_bag_diff import _numbers
from tests.test_tables_and_rates import scalars, write

INT = "int64 data\n"


def ints(times):
    return ("t/msg/I", INT, [(t, {"data": i}) for i, t in enumerate(times)])


def write_bytes(path, topics):
    """``topics``: {name: (type, definition, [(seconds, the message's bytes), ...])}."""
    from mcap.writer import Writer

    with open(path, "wb") as f:
        w = Writer(f)
        w.start()
        rows = []
        for name, (kind, definition, msgs) in topics.items():
            channel = w.register_channel(name, "cdr", w.register_schema(kind, "ros2msg", definition.encode()))
            rows += [(1_700_000_000_000_000_000 + round(t * 1e9), channel, b"\0\1\0\0" + data) for t, data in msgs]
        for ns, channel, data in sorted(rows, key=lambda r: r[0]):
            w.add_message(channel, ns, data, ns)
        w.finish()
    return path


def every(step, start, stop):
    return [start + i * step for i in range(round((stop - start) / step))]


@pytest.fixture(autouse=True)
def _own_state(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    monkeypatch.setenv("COLUMNS", "300")
    monkeypatch.setattr(sync_module, "_COUNTED_TOGETHER", 1)  # so that small bags have several parts to count


TOGETHER = sync_module._COUNTED_TOGETHER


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


BOTH = ["/a", "/b"]
METHODS = ["nearest", "sample_and_hold", "interpolate"]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("anchor", BOTH)
def test_every_file_has_a_missing_value_as_sync_gives_it(tmp_path, monkeypatch, engine, anchor):
    """Would catch: NaN in a file for the anchor's own rows without a value, which are null in the table."""
    monkeypatch.setattr(sync_module, "LARGE_TOPIC_THRESHOLD", 0 if engine == "streaming" else 10**6)
    lists = lambda start: ("t/msg/L", "float64 x\nfloat64[] v\n", [
        (t, {"x": t, "v": [] if i < 10 or i % 7 == 0 else [i / 2]}) for i, t in enumerate(every(0.1, start, start + 3))])
    bag = write(tmp_path / "x.mcap", {"/a": lists(0), "/b": lists(1)})
    bf = BagFrame(bag)
    want = bf.sync(BOTH, anchor=anchor, engine="eager")
    ours, other = (f"{t[1]}__v.0" for t in (anchor, *(t for t in BOTH if t != anchor)))
    assert want[ours].null_count() == 13 and want[ours].is_nan().sum() == want[other].null_count() == 0 < want[other].is_nan().sum()

    def read(folder):
        [file] = [p for p in folder.rglob("*") if p.suffix in (".csv", ".parquet")]
        return pl.read_parquet(file) if file.suffix == ".parquet" else pl.read_csv(file, schema_overrides=want.schema)

    options, tables = {"sync": True, "sync_anchor": anchor}, {"sync()": bf.sync(BOTH, anchor=anchor, engine=engine)}
    for format in "parquet", "csv":
        bf.export(topics=BOTH, format=format, output=str(tmp_path / format), **options)
        tables[f"export, {format}"] = read(tmp_path / format)
        bf.export(topics=BOTH, format=format, output=str(tmp_path / f"split-{format}"), split={"train": 0.5, "val": 0.5}, split_strategy="random", **options)
        tables[f"split, {format}"] = pl.concat([read(tmp_path / f"split-{format}" / s) for s in ("train", "val")]).sort("timestamp_ns")
        done = CliRunner().invoke(cli, ["export", str(bag), "-t", "/a", "-t", "/b", "--sync", "nearest", "--sync-anchor", anchor,
                                        "--format", format, "--output", str(tmp_path / f"cli-{format}")])
        assert done.exit_code == 0, done.output
        tables[f"command, {format}"] = read(tmp_path / f"cli-{format}")
        answer = tools.call("export", {"bag": str(bag), "topics": BOTH, "format": format, "sync": {"anchor": anchor}})
        tables[f"agent's export, {format}"] = read(tmp_path / "agent" / Path(answer["path"]).relative_to(tmp_path / "agent"))
    tables["dataset version"] = read(version(tmp_path, [bag], BOTH, SyncConfig(anchor=anchor)))
    tables["agent's sync_topics"] = pl.read_parquet(tools.call("sync_topics", {"bag": str(bag), "topics": BOTH, "anchor": anchor})["path"])
    for name, table in tables.items():
        assert_frame_equal(table.select(want.columns), want), name


# ------------------------------------------------ values held past a topic's end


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




# ------------------------------------------------ a topic that no row has a value of

NAN = float("nan")
NEAR = "the nearest message is {} ms from a row, and tolerance_ms is {} ms. Raise it to match them"
RATE = "those that have one aren't among the rows kept at 1 Hz. Raise the rate (downsample_hz){} to get some"
AFTER_ALL = scalars(every(0.1, 5, 7))
OFF = scalars([t + 0.05 for t in every(0.1, 0, 2)])
NO_MATCH = {
    # /b, method, tolerance, boundary: why no row of /a, at 10 Hz from 0 to 1.9 s, has a value of it
    "after, nearest": (AFTER_ALL, "nearest", None, "null",
                       "its first message comes 3.10 s after the last row, and tolerance_ms is 50 ms"),
    "after, held": (AFTER_ALL, "sample_and_hold", None, "null", "its first message comes 3.10 s after the last row"),
    "after, held, limit": (AFTER_ALL, "sample_and_hold", 80, "null", "its first message comes 3.10 s after the last row"),
    "after, interpolated": (AFTER_ALL, "interpolate", None, "null", "its first message comes 3.10 s after the last row"),
    "after, edges held": (AFTER_ALL, "interpolate", 80, "hold",
                          "its first message comes 3.10 s after the last row, and tolerance_ms is 80 ms"),
    "off, nearest": (OFF, "nearest", 20, "null",
                     "the nearest message is 50 ms from a row, and tolerance_ms is 20 ms. Raise it to match them"),
    "off, held": (OFF, "sample_and_hold", 20, "null",
                  "the last message before a row is 50 ms old or older, and tolerance_ms is 20 ms. Raise it to match them"),
    "off, interpolated": (OFF, "interpolate", 20, "null", "the messages on both sides of a row are 100 ms apart or more, "
                          "and tolerance_ms is 20 ms. Raise it to match them"),
    "just over": (scalars([t + 0.050000001 for t in every(1, 0, 2)]), "nearest", 49.9999, "null",
                  "the nearest message is 50 ms from a row, and tolerance_ms is 49.9999 ms. Raise it to match them"),
    "a tenth over": (scalars([t + 0.0234001 for t in every(1, 0, 2)]), "sample_and_hold", 12.34567, "null",
                     "the last message before a row is 76.6 ms old or older, and tolerance_ms is 12.34567 ms. Raise it to match them"),
    "over a second": (scalars([5.0344]), "nearest", None, "null",
                      "its first message comes 3.14 s after the last row, and tolerance_ms is 50 ms"),
    "between two rows": (scalars([0.52, 0.54]), "interpolate", None, "null", "no row is between two of its messages"),
    "between two rows, edges held": (scalars([0.52, 0.54]), "interpolate", 10, "hold", NEAR.format(20, 10)),
    "one, edges held": (scalars([0.52]), "interpolate", 10, "hold", NEAR.format(20, 10)),
    **{f"NaN, {name}": (scalars(every(0.1, 0.03, 2), [NAN] * 20), method, tolerance, "null", why)
       for name, method, tolerance, why in (
           ("nearest", "nearest", None, "the messages nearest to the rows have none"),
           ("nearest, too far as well", "nearest", 20, "the messages nearest to the rows have none"),
           ("held", "sample_and_hold", None, "the last messages before the rows have none"),
           ("held, too far as well", "sample_and_hold", 20, "the last messages before the rows have none"),
           ("interpolated", "interpolate", None, "the messages around the rows have no field with a value on both sides"),
           ("interpolated, too far as well", "interpolate", 20, "the messages around the rows have no field with a value on both sides"))},
    "NaN, after": (scalars([5, 6], [NAN, 1]), "nearest", None, "null", "its first message comes 3.10 s after the last row, and has none either"),
    "NaN, after, held": (scalars([5, 6], [NAN, 1]), "sample_and_hold", None, "null", "its first message comes 3.10 s after the last row"),
    "NaN, edges held": (scalars([0.52], [NAN]), "interpolate", 10, "hold",
                        "the messages around the rows have no field with a value on both sides"),
    "every other NaN": (scalars(every(0.1, 0.05, 2), [NAN, 1] * 10), "interpolate", None, "null",
                        "the messages around the rows have no field with a value on both sides"),
    "one NaN, the rest too far": (scalars([0, *every(0.1, 0.13, 2)], [NAN] + [1] * 19), "nearest", 20, "null",
                                  "the messages nearest to some rows have none, and for others " + NEAR.format(30, 20)),
    "NaN nearer than the rest": (scalars([0.41, 1.03], [NAN, 1]), "nearest", 5, "null",
                                 "the messages nearest to some rows have none, and for others " + NEAR.format(30, 5)),
    "one between NaN, the rest too far apart": (
        scalars([0.05, 0.15, 1.05, 1.95], [NAN, 1, 1, 1]), "interpolate", 100, "null",
        "the messages around some rows have no field with a value on both sides, and for others the messages on both sides "
        "of a row are 900 ms apart or more, and tolerance_ms is 100 ms. Raise it to match them"),
}


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("case", NO_MATCH)
def test_a_topic_that_no_row_has_a_value_of_is_said(tmp_path, caplog, case, engine):
    """Would catch: 0 of 20 rows with a value of /b, and not a word about it,
    or a reason that isn't the one."""
    b, method, tolerance, boundary, why = NO_MATCH[case]
    views = views_of(BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 2)), "/b": b})), BOTH)

    def sync(tolerance):
        return pl.concat(iter_synchronize(views, method, tolerance, "/a", engine=engine, boundary=boundary, chunk_size=7))

    df = sync(tolerance)
    assert df.height == 20 and df["b__data"].is_nan().all()
    assert caplog.messages == [f"No row has a value of /b: {why}."]
    if "tolerance_ms is" in why:  # the distance it gives is enough
        far, unit = re.search(r"([\d.]+) (ms|s) (?:apart|from|old|after)", why).groups()
        assert sync(float(far) * (1000 if unit == "s" else 1))["b__data"].is_not_nan().any()


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_a_topic_of_text_that_no_row_has_a_value_of(tmp_path, caplog, engine):
    """Would catch: "the messages nearest to the rows have none" of messages that hold text."""
    b = ("t/msg/S", "string data\n", [(t + 0.05, {"data": "x"}) for t in every(0.1, 0, 2)])
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 2)), "/b": b}))
    assert bf.sync(BOTH, tolerance_ms=20, anchor="/a", engine=engine)["b__data"].is_null().all()
    assert caplog.messages == [f"No row has a value of /b: {NEAR.format(50, 20)}."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_an_anchor_without_a_value_is_said(tmp_path, caplog, engine):
    """Would catch: a dead sensor that nobody hears of, because it is the busiest topic."""
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 2), [NAN] * 20), "/b": scalars(every(0.2, 0, 2))}))
    for method in METHODS:
        caplog.clear()
        assert bf.sync(BOTH, method, engine=engine)["b__data"].is_not_nan().any()
        assert caplog.messages == ["No row has a value of /a: the rows are its messages, and they have none."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_a_topic_from_before_the_first_row(tmp_path, caplog, engine):
    """Would catch: "tolerance_ms is 50 ms", which nobody would raise to minutes, as all there is on a topic sent once at the start."""
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 5, 7)), "/b": scalars(every(0.1, 0, 1))}))
    held = ". With sample_and_hold and no limit, every row has its value"
    for method, tolerance, limit in (("nearest", None, f", and tolerance_ms is 50 ms{held}"), ("interpolate", None, ""),
                                     ("sample_and_hold", 80, ", and tolerance_ms is 80 ms")):
        caplog.clear()
        bf.sync(BOTH, method, tolerance, "/a", engine=engine)
        assert caplog.messages == [f"No row has a value of /b: its last message comes 4.10 s before the first row{limit}."]
    assert bf.sync(BOTH, "sample_and_hold", None, "/a", engine=engine)["b__data"].to_list() == [0.9] * 20
    caplog.clear()  # but not when that one has none
    bf = BagFrame(write(tmp_path / "y.mcap", {"/a": scalars(every(0.1, 5, 7)), "/b": scalars([0, 1], [1, NAN])}))
    assert bf.sync(BOTH, anchor="/a", engine=engine)["b__data"].is_nan().all()
    assert caplog.messages == ["No row has a value of /b: its last message comes 4.00 s before the first row, and has none either."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("method, tolerance", [("nearest", 50), ("sample_and_hold", 50), ("interpolate", 100)])
def test_one_match_right_on_the_limit_is_enough(tmp_path, caplog, engine, method, tolerance):
    """Would catch: a topic with one value called one without."""
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 2)), "/b": scalars([0.45, 0.55, 3])}))
    df = bf.sync(BOTH, method, tolerance, "/a", engine=engine)
    assert df["b__data"].is_not_nan().sum() >= 1 and caplog.messages == []
    bf.sync(BOTH, method, tolerance - 0.001, "/a", engine=engine)
    assert len(caplog.messages) == 1 and caplog.messages[0].startswith("No row has a value of /b: ")


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_rows_that_were_dropped_give_no_reason(tmp_path, caplog, engine):
    """Would catch: "100 ms apart" and "Raise it", from rows that aren't in the table."""
    bf = BagFrame(write(tmp_path / "x.mcap", {
        "/a": scalars(every(0.1, 0, 4)), "/b": scalars([0.05, 0.15, 3.05]), "/c": scalars([0.9, 1.4, 1.9])}))
    df = bf.sync(["/a", "/b", "/c"], "interpolate", 80, "/a", boundary="drop", engine=engine)
    assert df.height == 11 and df["b__data"].is_nan().all()
    assert caplog.messages == ["No row has a value of /b: the messages on both sides of a row are 2.90 s apart or more, "
                               "and tolerance_ms is 80 ms. Raise it to match them."]
    caplog.clear()
    df = bf.sync(["/a", "/b", "/c"], "interpolate", 120, "/a", boundary="drop", engine=engine)  # which one dropped row matches
    assert caplog.messages == ["No row has a value of /b: the messages on both sides of a row are 2.90 s apart or more, "
                               "and tolerance_ms is 120 ms. Raise it to match them."]


MOSTLY_NAN = scalars(every(0.01, 0, 10), [1] * 5 + [NAN] * 995)
RAISE = "and tolerance_ms is {} ms. Raise it to match more"
RAISE_OR_HOLD = "and tolerance_ms is {} ms. Raise it, or use sample_and_hold and no limit, to match more"
FEW = {
    # /b, method, tolerance, boundary: how many of the 1,000 rows of /a, at 100 Hz from 0 to 9.99 s, have a value of it, and why
    "one, nearest": (scalars([0.5]), "nearest", 20, "null", 5, "it has 1 message, " + RAISE_OR_HOLD.format(20)),
    "one, at the end": (scalars([9]), "nearest", 20, "null", 5, "it has 1 message, " + RAISE.format(20)),
    "one, held": (scalars([5]), "sample_and_hold", 50, "null", 6, "its first message comes 5.00 s after the first row, " + RAISE.format(50)),
    "one, held, most rows after it": (scalars([1]), "sample_and_hold", 50, "null", 6, "it has 1 message, " + RAISE.format(50)),
    "one, edges held": (scalars([5]), "interpolate", 30, "hold", 7, "it has 1 message, " + RAISE.format(30)),
    "one text": (("t/msg/S", "string data\n", [(0.5, {"data": "x"})]), "nearest", 20, "null", 5, "it has 1 message, " + RAISE_OR_HOLD.format(20)),
    "a burst": (scalars(every(0.001, 1, 1.02)), "nearest", 10, "null", 4,
                "it has 20 messages, in 19 ms of the table's 9.99 s, " + RAISE.format(10)),
    "a burst, and more later": (scalars([*every(0.001, 1, 1.02), *every(0.01, 12, 22)]), "nearest", 10, "null", 4,
                                "the nearest message is 11 ms or more from the others, " + RAISE.format(10)),
    "some before, a burst": (scalars([*every(0.01, -9, 0), 0.5]), "nearest", 1, "null", 1,
                             "it has 901 messages, some of them outside the table's 9.99 s, " + RAISE.format(1)),
    "all of them just off": (scalars([0, *every(0.01, 0.014, 10)]), "nearest", 0, "null", 1, "the nearest message is 4 ms or more from the others, " + RAISE.format(0)),
    "one for ten rows, just off": (scalars([0, *every(0.1, 0.104, 10)]), "nearest", 1, "null", 1,
                                   "the nearest message is 4 ms or more from the others, " + RAISE.format(1)),
    "just off, then a NaN": (scalars([0, *(x for t in every(0.01, 0, 10) for x in (t + 0.003, t + 0.006))], [1] + [1, NAN] * 1000), "nearest", 1, "null", 1,
                             "the nearest message is 3 ms or more from the others, " + RAISE.format(1)),
    "at the end, held": (scalars([9.93]), "sample_and_hold", None, "null", 7, "its first message comes 9.93 s after the first row. "
                         "6 rows are after the last message of /b and show its value, up to 0.060 s old"),
    "all of them just off, held": (scalars([0, *every(0.01, 0.014, 10)]), "sample_and_hold", 1, "null", 1,
                                   "the last message before is 6 ms old or older for the others, " + RAISE.format(1)),
    "all of them just off, interpolated": (scalars([0, *every(0.01, 0.014, 10)]), "interpolate", 1, "null", 1,
                                           "the messages on both sides are 10 ms apart or more for the others, " + RAISE.format(1)),
    "a burst, interpolated": (scalars(every(0.001, 1, 1.02)), "interpolate", None, "null", 2, "it has 20 messages, in 19 ms of the table's 9.99 s"),
    "starts at the end, held": (scalars([9.95, 9.97]), "sample_and_hold", None, "null", 5, "its first message comes 9.95 s after the first row"),
    "from before": (scalars([-3, -0.02]), "nearest", None, "null", 4, "its last message comes 20 ms before the first row, " + RAISE_OR_HOLD.format(50)),
    "from before, held": (scalars([-3, -0.02]), "sample_and_hold", 50, "null", 4, "its last message comes 20 ms before the first row, " + RAISE.format(50)),
    "after all": (scalars([10.01, 12]), "nearest", None, "null", 4, "its first message comes 20 ms after the last row, " + RAISE.format(50)),
    "most NaN, nearest": (MOSTLY_NAN, "nearest", None, "null", 5, "the messages nearest to the others have none"),
    "most NaN, held": (MOSTLY_NAN, "sample_and_hold", None, "null", 5, "the last messages before the others have none"),
    "most NaN, interpolated": (MOSTLY_NAN, "interpolate", None, "null", 5,
                               "the messages around the others have no field with a value on both sides"),
    "most NaN, some far": (scalars([*every(0.01, 0, 6), 9.99], [1] * 5 + [NAN] * 595 + [1]), "nearest", 25, "null", 8,
                           "the messages nearest to 794 of the others have none"),
    "NaN, then late, held": (scalars([0, *every(1, 7, 10)], [1, NAN, NAN, NAN]), "sample_and_hold", 40, "null", 5,
                             "it has 4 messages, in 9.00 s of the table's 9.99 s, " + RAISE.format(40)),
    "one, then a NaN": (scalars([1, 9.5], [1, NAN]), "nearest", 20, "null", 5,
                        "it has 2 messages, in 8.50 s of the table's 9.99 s, " + RAISE.format(20)),
    "two, then a NaN": (scalars([0.5, 6, 9.5], [1, 1, NAN]), "nearest", 10, "null", 6,
                        "it has 3 messages, in 9.00 s of the table's 9.99 s, " + RAISE.format(10)),
    "NaN, just off, none": (scalars([*every(0.01, 0.004, 5.5), 5.51], [NAN] * 275 + [1] * 276), "interpolate", 1, "null", 1,
                            "it has 551 messages, in 5.51 s of the table's 9.99 s, " + RAISE.format(1)),
    "half NaN, held": (scalars([0, 0.05], [1, NAN]), "sample_and_hold", None, "null", 5, "the last messages before the others have none"),
    "a third NaN, interpolated": (scalars([0, 0.05, 5, 9.99], [1, 1, NAN, 1]), "interpolate", None, "null", 7,
                                  "the messages around the others have no field with a value on both sides"),
}


@pytest.mark.parametrize("engine", ["eager", "streaming", "streaming, 50 at a time"])
@pytest.mark.parametrize("case", FEW)
def test_a_topic_that_few_rows_have_a_value_of_is_said(tmp_path, caplog, monkeypatch, case, engine):
    """Would catch: 5 of 1,000 rows with a value of /b, and not a word about it, a reason that isn't the one,
    how many messages were read said as how many there are, or advice that gives no more of them."""
    if engine.endswith("time"):
        for name in "SCHEMA_ROWS", "_MIN_READ_CHUNK":
            monkeypatch.setattr(sync_module, name, 50)
        engine = "streaming"
    b, method, tolerance, boundary, n, why = FEW[case]
    views = views_of(BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.01, 0, 10)), "/b": b})), BOTH)

    def sync(method=method, tolerance=tolerance):
        df = pl.concat(iter_synchronize(views, method, tolerance, "/a", engine=engine, boundary=boundary, chunk_size=70))
        assert df.height == 1000
        return (df["b__data"].is_not_null() if case == "one text" else df["b__data"].is_not_nan()).sum()

    assert sync() == n
    assert caplog.messages == [f"Only {n} of 1,000 rows {'has' if n == 1 else 'have'} a value of /b: {why}."]
    if "Raise it" in why:
        assert sync(tolerance=20 if tolerance in (0, 1) else 2 * (tolerance or 50)) > n
    if "sample_and_hold" in why:
        assert sync("sample_and_hold", None) > 500


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("rows", [100, 101])
def test_one_row_in_a_small_table(tmp_path, caplog, rows, engine):
    """Would catch: a limit that is off by one where 1% is one row."""
    BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.01, 0, rows / 100 - 0.005)), "/b": scalars([0.5])})).sync(
        BOTH, tolerance_ms=1, anchor="/a", engine=engine)
    assert [m.split(":")[0] for m in caplog.messages] == ["Only 1 of 101 rows has a value of /b"] * (rows == 101)


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("n", [1, 9, 10, 11])
def test_one_row_in_a_hundred_is_not_few(tmp_path, caplog, n, engine):
    """Would catch: a limit that is off by one, "1 rows have", and a second line where one message is said to be too few."""
    bag = write(tmp_path / "x.mcap", {"/a": scalars(every(0.01, 0, 10)), "/b": scalars(every(0.5, 1, 1 + n / 2))})
    BagFrame(bag).sync(BOTH, tolerance_ms=1, anchor="/a", engine=engine)
    has = "1 of 1,000 rows has" if n == 1 else "9 of 1,000 rows have"
    assert [m.split(":")[0] for m in caplog.messages] == ([f"Only {has} a value of /b"] if n < 10 else [])
    caplog.clear()
    if n == 1:
        assert BagFrame(bag).sync(BOTH, "interpolate", anchor="/a", engine=engine)["b__data"].is_not_nan().sum() == 1
        assert caplog.messages == ["/b has one message in this range, too few to interpolate: only a row at that exact time can have a value."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_an_anchor_with_few_values_is_said(tmp_path, caplog, engine):
    """Would catch: "Raise it" of a limit that the rows' own topic has nothing to do with."""
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": MOSTLY_NAN, "/b": scalars(every(0.02, 0, 10))}))
    for method in METHODS:
        caplog.clear()
        bf.sync(BOTH, method, engine=engine)
        assert caplog.messages == ["Only 5 of 1,000 rows have a value of /a: the rows are its messages, and the others have none."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("fields", ["same", "late"])
def test_few_rows_of_joined_bags(tmp_path, caplog, monkeypatch, engine, fields):
    """Would catch: a share of one bag's rows, or a length of time across recordings that are a day apart."""
    from resurrector.core import sync

    if fields == "late":  # its column first comes in a later chunk
        for name in "SCHEMA_ROWS", "_MIN_READ_CHUNK", "SYNC_CHUNK_SIZE":
            monkeypatch.setattr(sync, name, 100)
    paths = [write(tmp_path / f"{i}.mcap", {"/a": scalars(every(0.01, 86400 * i, 86400 * i + 6)), **(
        {} if i else {"/b": scalars(every(0.001, 1, 1.02))})}) for i in range(2)]
    df = concatenate_bags(paths).sync(BOTH, tolerance_ms=10, anchor="/a", engine=engine)
    assert (df.height, df["b__data"].is_not_nan().sum()) == (1200, 4)
    assert [m for m in caplog.messages if "rows" in m] == [
        "Only 4 of 1,200 rows have a value of /b: the nearest message is 11 ms or more from 596 of the others, " + RAISE.format(10) + "."]  # held, all rows of the other bag would have one


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_a_topic_of_joined_bags_is_away_from_the_rows_by_time(tmp_path, caplog, engine):
    """Would catch: "after the first row" of a table whose first row isn't its earliest, and sample_and_hold advised
    where the rows of a day later would have a value of it."""
    day = 86400
    late, early = (write(tmp_path / f"{i}.mcap", {"/a": scalars(every(0.01, t, t + 6)), **({"/b": scalars([day + 5.97])} if t else {})})
                   for i, t in enumerate((day, 0)))
    joined = concatenate_bags([late, early], mode="index")
    joined.sync(BOTH, "sample_and_hold", anchor="/a", engine=engine)
    assert "Only 3 of 1,200 rows have a value of /b: its first message comes 86405.97 s after the earliest row." in caplog.messages
    caplog.clear()
    joined.sync(BOTH, "nearest", 0, anchor="/a", engine=engine)
    assert [m for m in caplog.messages if "sample_and_hold" in m] == []
    caplog.clear()
    first = write(tmp_path / "first.mcap", {"/a": scalars(every(0.01, 5, 6)), "/b": scalars([0])})
    next_day = write(tmp_path / "next.mcap", {"/a": scalars(every(0.01, day, day + 1))})
    concatenate_bags([first, next_day]).sync(BOTH, "nearest", anchor="/a", engine=engine)
    assert caplog.messages == ["No row has a value of /b: its last message comes 5.00 s before the first row, and tolerance_ms is 50 ms."]
    caplog.clear()
    much_later = write(tmp_path / "much_later.mcap", {"/a": scalars(every(0.01, day, day + 1)), "/b": scalars([day + 3])})
    concatenate_bags([much_later, first], mode="index").sync(["/a", "/b"], "sample_and_hold", 50, anchor="/a", engine=engine)
    assert caplog.messages[-1] == "No row has a value of /b: the last message before a row is 5.00 s old or older, and tolerance_ms is 50 ms. Raise it to match them."
    caplog.clear()
    only_later = write(tmp_path / "only_later.mcap", {"/a": scalars(every(0.01, 5, 6))})
    concatenate_bags([much_later, only_later], mode="index").sync(BOTH, anchor="/a", engine=engine)
    assert caplog.messages == ["No row has a value of /b: its first message comes 2.01 s after the latest row, and tolerance_ms is 50 ms."]
    caplog.clear()
    just_off = write(tmp_path / "just_off.mcap", {"/a": scalars(every(0.01, 5, 7)), "/b": scalars([5, *every(0.01, 5.014, 7)])})
    concatenate_bags([just_off, next_day]).sync(BOTH, tolerance_ms=1, anchor="/a", engine=engine)
    assert caplog.messages == ["Only 1 of 300 rows has a value of /b: the nearest message is 4 ms or more from 199 of the others, and tolerance_ms is 1 ms. "
                               "Raise it to match more."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize("b, says", [
    (every(0.01, 0, 0.1), "Only 10 of 1,010 rows have a value of /b: the others are in a recording without a message of it."),
    # 1 of its own 10 rows has one, 8 of which are too far from it
    ([0.05], "Only 1 of 1,010 rows has a value of /b: 1,000 of the others are in a recording without a message of it."),
    ([0.004], "No row has a value of /b: "),
])
def test_rows_of_a_day_without_the_topic(tmp_path, caplog, engine, method, b, says):
    """Would catch: "Raise it" to 24 hours, which gives the rows of one day the values of another."""
    monday = write(tmp_path / "monday.mcap", {"/a": scalars(every(0.01, 0, 10))})
    tuesday = write(tmp_path / "tuesday.mcap", {"/a": scalars(every(0.01, 86400, 86400.1)), "/b": scalars([86400 + t for t in b])})
    concatenate_bags([monday, tuesday]).sync(BOTH, method, 1, "/a", engine=engine)
    [said] = [m for m in caplog.messages if "too few" not in m] or [says]
    assert said.startswith(says) and ("Raise it" in said) == (b == [0.004] and method != "interpolate")


DAY = 86400
TWO_DAYS = {  # rows of /a on Monday, on Tuesday, both at 100 Hz, then /b on Tuesday, the method and limit, and what is said
    "most NaN": (2000, 1000, scalars(every(0.01, DAY, DAY + 10), [1] * 5 + [NAN] * 995), "nearest", 1,
                 "Only 5 of 3,000 rows have a value of /b: the messages nearest to 995 of the others have none."),
    "before, then NaN": (1000, 10, scalars([DAY - 1, *every(0.01, DAY, DAY + 0.1)], [1] + [NAN] * 10), "nearest", 1,
                         "No row has a value of /b: the messages nearest to some rows have none, and the others are in a recording without a message of it."),
    "few on Monday": (10, 500, scalars([DAY + 2]), "nearest", 20, "Only 5 of 510 rows have a value of /b: it has 1 message, " + "and tolerance_ms is 20 ms. Raise it to match more."),
    "two on Tuesday": (10, 1500, scalars([DAY + 2, DAY + 4]), "nearest", 20, "Only 10 of 1,510 rows have a value of /b: it has 2 messages, and tolerance_ms is 20 ms. Raise it to match more."),
    "one for 50 rows of its own": (2000, 600, scalars([DAY, *every(0.4, DAY + 0.104, DAY + 6)]), "nearest", 1,
                                   "Only 1 of 2,600 rows has a value of /b: the nearest message is 4 ms or more from 599 of the others, and tolerance_ms is 1 ms. Raise it to match more."),
}


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("case", TWO_DAYS)
def test_rows_of_a_day_without_the_topic_are_counted_apart(tmp_path, caplog, case, engine):
    """Would catch: "86380.01 s or more from 2,000 of the others. Raise it", or a few such rows as the reason for all of them."""
    monday, tuesday, b, method, tolerance, says = TWO_DAYS[case]
    bags = [write(tmp_path / "monday.mcap", {"/a": scalars(every(0.01, 0, monday / 100))}),
            write(tmp_path / "tuesday.mcap", {"/a": scalars(every(0.01, DAY, DAY + tuesday / 100)), "/b": b})]
    df = concatenate_bags(bags).sync(BOTH, method, tolerance, "/a", engine=engine)
    assert df.height == monday + tuesday and caplog.messages == [says]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_rows_between_two_other_days(tmp_path, caplog, engine):
    """Would catch: "no row is between two of its messages" of a table with rows of the day between."""
    days = [{"/b": scalars([1])}, {"/a": scalars([DAY])}, {"/a": scalars([2 * DAY + 5]), "/b": scalars([2 * DAY + 1, 2 * DAY + 2])}]
    paths = [write(tmp_path / f"{i}.mcap", {**day, "/c": scalars([i * DAY + 1])}) for i, day in enumerate(days)]
    concatenate_bags(paths).sync([*BOTH, "/c"], "interpolate", 2000, "/a", engine=engine)
    assert "No row has a value of /b: no row is between two of its messages in its own recording." in caplog.messages


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_rows_with_a_value_of_the_other_trial_are_not_without_one(tmp_path, caplog, engine):
    """Would catch: "5,000 of the others", with the 20 that have a value of the other trial."""
    long = write(tmp_path / "1.mcap", {"/a": scalars(every(0.01, 0, 50))})
    short = write(tmp_path / "2.mcap", {name: scalars(every(0.01, 0, 0.2)) for name in BOTH})
    df = concatenate_bags([long, short]).sync(BOTH, "nearest", 1, "/a", engine=engine)
    assert (df.height, df["b__data"].is_not_nan().sum()) == (5020, 40)
    assert caplog.messages[0] == "Only 40 of 5,020 rows have a value of /b: the others are in a recording without a message of it."
    assert caplog.messages[1].startswith("Rows of one bag have values of another: /b in 20 rows.")


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_a_topic_of_the_days_before_and_after(tmp_path, caplog, engine):
    """Would catch: "Raise it to match them", where the only messages are of other recordings. Bags without a topic in
    common can be of two recorders of one robot, and then a limit does match them."""
    for others, says in (["/c"], "the rows are in a recording without a message of it."), ([], "the nearest message is 86398.00 s from a row, and "
                                                                                          "tolerance_ms is 50 ms. Raise it to match them."):
        caplog.clear()
        days = [write(tmp_path / f"{i}.mcap", {name: scalars([86400 * i + t for t in (1, 2, 3)]) for name in [topic, *others]})
                for i, topic in enumerate(("/b", "/a", "/b"))]
        concatenate_bags(days).sync([*BOTH, *others], anchor="/a", engine=engine)
        assert caplog.messages == [f"No row has a value of /b: {says}"]


@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize("late_from, late_to, why", [
    (500, 501, {"interpolate": "the messages around {} have no field with a value on both sides", "nearest": "the messages nearest to {} have none",
                "sample_and_hold": "the last messages before {} have none"}),
    (100, 1000, None),
])
def test_a_field_left_out_is_the_reason_where_it_has_the_values(tmp_path, caplog, monkeypatch, method, late_from, late_to, why):
    """Would catch: the field that was left out as the reason for 995 rows, where one message has it."""
    for name in "SCHEMA_ROWS", "_MIN_READ_CHUNK":
        monkeypatch.setattr(sync_module, name, 32)
    b = [(t, {"p": [1.0 if i < 5 else NAN], "q": [2.0] if late_from <= i < late_to else []}) for i, t in enumerate(every(0.01, 0, 10))]
    views = views_of(BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.01, 0, 10)), "/b": ("t/msg/L", "float64[] p\nfloat64[] q\n", b)})), BOTH)
    list(iter_synchronize(views, method, anchor="/a", engine="streaming", chunk_size=64))
    [left_out, said] = caplog.messages
    assert left_out.endswith("so these are left out. Pass late_columns='add' to iter_synchronize() to have them.")
    assert said == f"Only 5 of 1,000 rows have a value of /b: {why[method].format('the others') if why else LATE}."
    caplog.clear()
    df = pl.concat(iter_synchronize(views, method, anchor="/a", engine="streaming", chunk_size=64, late_columns="add"), how="diagonal")
    assert df["b__q.0"].is_finite().sum() == late_to - late_from
    assert [m.split(":")[0] for m in caplog.messages] == (["Only 6 of 1,000 rows have a value of /b"] if why else [])


LATE = "its fields that start later aren't in the table"


@pytest.mark.parametrize("n, says", [(5, "Only 5 of 1,000 rows have"), (0, "No row has")])
@pytest.mark.parametrize("late_from", [100, 900, 1000])
def test_a_field_left_out_of_the_anchor(tmp_path, caplog, monkeypatch, n, says, late_from):
    """Would catch: "the others have none" of 900 messages of the anchor that have one in the field that was left out."""
    for name in "SCHEMA_ROWS", "_MIN_READ_CHUNK":
        monkeypatch.setattr(sync_module, name, 32)
    b = [(t, {"p": [1.0 if i < n else NAN], "q": [2.0] if i >= late_from else []}) for i, t in enumerate(every(0.01, 0, 10))]
    views = views_of(BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.01, 0, 10)), "/b": ("t/msg/L", "float64[] p\nfloat64[] q\n", b)})), BOTH)
    chunks = list(iter_synchronize(views, anchor="/b", engine="streaming", chunk_size=64))
    why = LATE if late_from == 100 else f"the rows are its messages, and {'the others' if n else 'they'} have none"
    assert caplog.messages[late_from < 1000:] == [f"{says} a value of /b: {why}."] and not any("\0" in c for k in chunks for c in k.columns)


@pytest.mark.parametrize("method, rows, says", [
    # each second message has it, at 2.01, 2.03, ...
    ("interpolate", every(0.02, 2.005, 9), "the messages around the rows have no field with a value on both sides"),
    ("nearest", every(0.02, 2.013, 9), LATE),
    ("sample_and_hold", every(0.02, 12, 15), "its last message comes 2.01 s before the first row"),
    ("nearest, q is NaN", every(0.02, 2.013, 9), "the messages nearest to the rows have none"),
])
def test_a_field_left_out_that_gives_no_row_a_value_is_no_reason(tmp_path, caplog, monkeypatch, method, rows, says):
    """Would catch: "aren't in the table" where the row would have no value with the field either, and "has none either"
    of a message that has one in it."""
    for name in "SCHEMA_ROWS", "_MIN_READ_CHUNK":
        monkeypatch.setattr(sync_module, name, 32)
    b = [(t, {"p": [NAN], "q": [NAN if "NaN" in method else 2.0] if i >= 100 and i % 2 else []}) for i, t in enumerate(every(0.01, 0, 10))]
    views = views_of(BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(rows), "/b": ("t/msg/L", "float64[] p\nfloat64[] q\n", b)})), BOTH)
    list(iter_synchronize(views, method.split(",")[0], anchor="/a", engine="streaming", chunk_size=64))
    [left_out, said] = caplog.messages
    assert "q.0" in left_out and said == f"No row has a value of /b: {says}."


def test_what_waits_to_be_counted_is_small(monkeypatch):
    """Would catch: 5,000 rows of a long text, or of 1,000 fields, held for a count."""
    looks = []
    monkeypatch.setattr(sync_module, "_COUNTED_TOGETHER", TOGETHER)
    chunk = pl.DataFrame({"n": [1.0, NAN, None], "s": ["x" * 1000, None, ""], "l": [[1], None, []], "t": [True, False, None]})
    assert [c.equals(chunk) for c in sync_module._looked_at([chunk] * 2, looks.append)] == [True, True]
    is_there = pl.DataFrame({"n": [1.0, NAN, None], "s": [True, None, True], "l": [True, None, True], "t": [True, False, None]})
    [look] = looks
    assert_frame_equal(look, pl.concat([is_there] * 2))
    looks.clear()
    wide = pl.DataFrame({f"{i}": [0.0] * 100 for i in range(1000)})
    assert len(list(sync_module._looked_at([wide] * 25, looks.append))) == 25 and [k.height for k in looks] == [1000, 1000, 500]


@pytest.mark.parametrize("n, says", [(5, "Only 5 of 1,000 rows have"), (0, "No row has")])
def test_a_field_left_out_is_no_message_without_a_value(tmp_path, caplog, monkeypatch, n, says):
    """Would catch: "the messages nearest to the rows have none" of messages whose field iter_synchronize left out."""
    for name in "SCHEMA_ROWS", "_MIN_READ_CHUNK":
        monkeypatch.setattr(sync_module, name, 32)
    b = [(t, {"p": [1.0 if i < n else NAN], "q": [2.0] if i >= 100 else []}) for i, t in enumerate(every(0.01, 0, 10))]
    views = views_of(BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.01, 0, 10)), "/b": ("t/msg/L", "float64[] p\nfloat64[] q\n", b)})), BOTH)
    chunks = list(iter_synchronize(views, anchor="/a", engine="streaming", chunk_size=64))
    [left_out, *said] = caplog.messages
    assert "q.0" in left_out and all("b__q.0" not in c.columns for c in chunks)
    assert said == ([f"{says} a value of /b: its fields that start later aren't in the table."])


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("hz", [None, 50])
def test_small_chunks_are_counted_together(tmp_path, monkeypatch, caplog, engine, hz):
    """Would catch: twice the time for chunks of 100 rows, from a count of each, or a line about the last ones only."""
    monkeypatch.setattr(sync_module, "_COUNTED_TOGETHER", TOGETHER)
    looks = []
    look = sync_module.RowsWithValues.look
    monkeypatch.setattr(sync_module.RowsWithValues, "look", lambda self, rows: looks.append(rows.height) or look(self, rows))
    views = views_of(BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.001, 0, 12)), "/b": scalars([7])})), BOTH)
    chunks = list(start_sync(views, method="sample_and_hold", tolerance_ms=50, anchor="/a", engine=engine, chunk_size=10, downsample_hz=hz))
    assert max(c.height for c in chunks) <= 11
    assert looks == [5000, 5000, 2000] if hz is None else len(looks) == 4 and sum(looks) == 12600
    assert caplog.messages == [f"Only {'51 of 12,000' if hz is None else '3 of 600'} rows have a value of /b: its first message "
                               "comes 7.00 s after the first row, and tolerance_ms is 50 ms. Raise it to match more."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_few_rows_at_a_lower_rate(tmp_path, caplog, engine):
    """Would catch: "Raise it to match more" of a topic that the rows left out have, or a share of all the rows for a table of some."""
    odd, even = every(0.02, 0.01, 0.61), [3, 4]
    views = views_of(BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.01, 0, 20)), "/b": scalars(sorted(odd + even))})), BOTH)

    def sync(hz):
        caplog.clear()
        chunks = start_sync(views, tolerance_ms=1, anchor="/a", engine=engine, downsample_hz=hz, chunk_size=70)
        return pl.concat(chunks)["b__data"].is_not_nan().sum()

    assert sync(None) == 32 and caplog.messages == []
    assert sync(50) == 2 and caplog.messages == [
        "Only 2 of 1,000 rows have a value of /b: most of those that have one aren't among the rows kept at 50 Hz. "
        "Raise the rate (downsample_hz) to get more."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_few_rows_at_a_rate_that_keeps_most_of_them(tmp_path, caplog, engine):
    """1% of all the rows have a value, and 98 of the 100 that do are kept. Would catch: "most of those that have one
    aren't among the rows kept"."""
    views = views_of(BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.01, 0, 100)), "/b": scalars([*every(0.01, 0.5, 1.485), 1.5])})), BOTH)
    chunks = start_sync(views, tolerance_ms=1, anchor="/a", engine=engine, downsample_hz=99)
    df = pl.concat(chunks)
    n = df["b__data"].is_not_nan().sum()
    assert n == 98 and df.height == 9900
    assert caplog.messages == [f"Only {n} of {df.height:,} rows have a value of /b: it has 100 messages, in 1.00 s of the table's "
                               f"{(df['timestamp_ns'][-1] - df['timestamp_ns'][0]) / 1e9:.2f} s, " + RAISE_OR_HOLD.format(1) + "."]


NONE_OR_FEW = {
    # /a, /b: what is said of the synced table, and of 5 rows a second of it
    "none": (every(0.1, 0, 2), AFTER_ALL, "No row has a value of /b: its first message comes 3.10 s after the last row, and {} is 50 ms.",
             "No row has a value of /b: its first message comes 3.20 s after the last row, and {} is 50 ms."),
    "few": (every(0.01, 0, 21), scalars([5]), "Only 11 of 2,100 rows have a value of /b: it has 1 message, and {} is 50 ms. "
            "Raise it, or use sample_and_hold and no limit, to match more.", "Only 1 of 105 rows has a value of /b: it has 1 message, "
            "and {} is 50 ms. Raise it, or use sample_and_hold and no limit, to match more."),
}


@pytest.mark.parametrize("case", NONE_OR_FEW)
def test_every_door_names_a_topic_that_no_row_has_a_value_of(tmp_path, caplog, monkeypatch, case):
    """Would catch: a file with an empty column, reported as a synced export, from any of them."""
    from resurrector.core.export import Exporter

    monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
    monkeypatch.setattr("resurrector.core.export._module_installed", lambda name: True)
    a, b, why, at_5_hz = NONE_OR_FEW[case]
    bag = write(tmp_path / "x.mcap", {"/a": scalars(a), "/b": b})
    number, client = index(bag), TestClient(app, raise_server_exceptions=False)
    for _ in range(2):  # the second is answered from the file the first left
        r = client.get(f"/api/bags/{number}/sync", params={"topics": "/a,/b", "anchor": "/a"})
        assert r.json()["notes"] == [why.format("tolerance_ms")]
    r = client.post(f"/api/bags/{number}/export", params={
        "topics": "/a,/b", "sync": True, "sync_anchor": "/a", "output_dir": str(tmp_path / "x")})
    assert r.json()["notes"] == [why.format("sync_tolerance_ms")], r.text
    for call, args in (("sync_topics", {"anchor": "/a"}), ("export", {"sync": {"anchor": "/a"}})):
        out = tools.call(call, {"bag": str(bag), "topics": BOTH, **args})
        assert why.format("tolerance_ms") in out["notes"], out
    caplog.clear()
    version(tmp_path, [bag], BOTH, SyncConfig(anchor="/a"))
    assert caplog.messages == [why.format("tolerance_ms of a new version")]
    caplog.clear()
    r = CliRunner().invoke(cli, ["export", str(bag), "-t", "/a", "-t", "/b", "--sync", "nearest", "--sync-anchor", "/a",
                                 "-o", str(tmp_path / "cli")])
    assert r.exit_code == 0 and caplog.messages == [why.format("--sync-tolerance-ms")], r.output
    for format in ("parquet", "csv", "hdf5", "numpy", "rlds", *(["zarr"] if find_spec("zarr") else [])):
        for hz in (None, 5):
            caplog.clear()
            Exporter().export(BagFrame(bag), BOTH, format, tmp_path / f"{format}{hz}", sync=True, sync_anchor="/a",
                              downsample_hz=hz)
            assert caplog.messages == [(at_5_hz if hz else why).format("sync_tolerance_ms")], (format, hz)


def test_every_door_has_the_notes_about_a_field(tmp_path):
    """Would catch: what is said of a field that is in the table taken for what is said of those left out,
    which the dashboard and the agent show in a place of its own, and so shown nowhere."""
    from uuid import UUID

    from resurrector.ingest.parser import register_decoder, unregister_decoder

    kind = "t/msg/Odd"
    register_decoder(kind, lambda data: {"data": UUID(int=7), "Data": 2, "list": [0.5] * 400})
    try:
        bag = write_bytes(tmp_path / "x.mcap", {
            "/a": ("t/msg/F", "float64 data\n", [(t, struct.pack("<d", t)) for t in every(0.1, 0, 1)]),
            "/b": (kind, "uint8 x\n", [(t, b"\0") for t in every(0.1, 0, 1)])})
        text = ("/b: data holds UUID objects, which a table has no type for, so it has their text. To have something else, "
                f"return numbers or text from the decoder of {kind}.")
        case = "synced.zarr: b__Data is in the array "
        number, client = index(bag), TestClient(app, raise_server_exceptions=False)
        for anchor in BOTH:  # the second is another table
            r = client.get(f"/api/bags/{number}/sync", params={"topics": "/a,/b", "anchor": anchor})
            assert r.json()["notes"] == [text] and r.json()["left_out"] == {"/b": {"list": "400 numbers"}}
        assert text in (out := tools.call("sync_topics", {"bag": str(bag), "topics": BOTH, "anchor": "/a"}))["notes"], out
        assert not any("not in the" in note for note in out["notes"]) and [f["field"] for f in out["fields_left_out"]] == ["list"]
        for format in ("parquet", *(["zarr"] if find_spec("zarr") else [])):
            r = client.post(f"/api/bags/{number}/export", params={
                "topics": "/a,/b", "format": format, "sync": True, "sync_anchor": "/a", "output_dir": str(tmp_path / format)})
            notes = [r.json()["notes"], tools.call("export", {"bag": str(bag), "topics": BOTH, "format": format, "sync": {"anchor": "/a"}})["notes"]]
            for said in notes:
                assert text in said and any(n.startswith(case) for n in said) == (format == "zarr"), notes
                assert not any("not in the export" in n for n in said), notes
    finally:
        unregister_decoder(kind)


@pytest.mark.parametrize("strategy", ["time", "random"])
def test_a_split_without_a_value_of_a_topic_is_named(tmp_path, caplog, strategy):
    """Would catch: a val set with an empty column, because the one stretch with /b is all in train."""
    bag = write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 10)), "/b": scalars([5.5]), "/end": scalars([10])})
    BagFrame(bag).export(BOTH, output=str(tmp_path / "x"), sync=True, sync_anchor="/a", split=HALVES,
                         split_strategy=strategy)
    empty = [s for s, df in zip(HALVES, tables(tmp_path / "x", HALVES)) if df["b__data"].is_nan().all()]
    assert len(empty) == 1
    if strategy == "time":
        assert caplog.messages == [f"Split '{empty[0]}': /b has no messages in this range, so there are no values "
                                   f"(NaN, or null) in its columns."]
    else:
        assert caplog.messages == [f"Split '{empty[0]}': No row has a value of /b: those that have one are in the other splits."]


@pytest.mark.parametrize("strategy", ["time", "random"])
@pytest.mark.parametrize("n", [12, 20, 3])
def test_a_split_where_few_rows_have_a_value_is_named(tmp_path, caplog, strategy, n):
    """Would catch: a val set where 3 of 475 rows have a value of /b, as most that do are in train, and not a word about it,
    or the same line for each split of a table where few do."""
    bag = write(tmp_path / "x.mcap", {"/a": scalars(every(0.01, 0, 10)), "/b": scalars(every(0.5 if strategy == "random" else 0.1, 0, 10)[:n] + [9])})
    BagFrame(bag).export(BOTH, output=str(tmp_path / "x"), sync=True, sync_anchor="/a", sync_tolerance_ms=1, split=HALVES, split_strategy=strategy)
    has = {s: (df["b__data"].is_not_nan().sum(), df.height) for s, df in zip(HALVES, tables(tmp_path / "x", HALVES))}
    few = {s: f"Split '{s}': Only {k} of {rows} rows {'has' if k == 1 else 'have'} a value of /b" for s, (k, rows) in has.items() if 0 < k * 100 < rows}
    said = [m.split(". In all")[0].split(":", 2) for m in caplog.messages]
    if strategy == "random" and n == 3:
        assert [m.split(":")[0] for m in caplog.messages] == ["Only 4 of 1,000 rows have a value of /b"]
    else:
        assert [":".join(m[:2]) for m in said] == list(few.values()) and len(few) == {("random", 20): 0, ("time", 3): 2}.get((strategy, n), 1), (has, said)
        if strategy == "random" and few:
            assert caplog.messages[0].endswith("rows have a value of /b. In all the splits together, 13 of 1,000 do.")


@pytest.mark.parametrize("format", ["parquet", "hdf5"])
def test_what_is_said_of_the_rows_is_said_of_those_written(tmp_path, caplog, stops, format):
    """Would catch: "50 rows show its value" for a file of 10, and nothing for
    one whose rate leaves out every row that has a value."""
    from resurrector.core.export import Exporter

    Exporter().export(BagFrame(stops), BOTH, format, tmp_path / "held", sync=True, sync_anchor="/a",
                      sync_method="sample_and_hold", downsample_hz=1)
    assert caplog.messages == ["5 rows are after the last message of /b and show its value, up to 4.10 s old. "
                               "Set sync_tolerance_ms to leave them empty."]
    caplog.clear()
    half = write(tmp_path / "half.mcap", {"/a": scalars(every(0.1, 0, 10)), "/b": scalars(every(1, 0.5, 10))})
    Exporter().export(BagFrame(half), BOTH, format, tmp_path / "half", sync=True, sync_anchor="/a", downsample_hz=1)
    assert caplog.messages == ["No row has a value of /b: those that have one aren't among the rows kept at 1 Hz. "
                               "Raise the rate (downsample_hz), or sync_tolerance_ms to 500, to get some."]
    caplog.clear()
    off = write(tmp_path / "off.mcap", {"/a": scalars(every(0.1, 0, 10)), "/b": scalars(every(1, 0.53, 10))})
    Exporter().export(BagFrame(off), BOTH, format, tmp_path / "off", sync=True, sync_anchor="/a", sync_tolerance_ms=5, downsample_hz=1)
    assert caplog.messages == ["No row has a value of /b: the nearest message is 470 ms from a row, "
                               "and sync_tolerance_ms is 5 ms. Raise it to match them."]


AT_1_HZ = {
    # /b, method, tolerance, boundary: why none of the ten rows left of /a, at 10 Hz from 0 to 9.9 s, has a value of it
    "between the rows left": (scalars(every(1, 0.5, 10)), "nearest", None, "null", RATE.format(", or tolerance_ms to 500,")),
    "between them, held": (scalars(every(1, 0.5, 10)), "sample_and_hold", 20, "null", RATE.format(", or tolerance_ms to 500,")),
    "between them, interpolated": (scalars([0.43, 0.57, 3.2, 3.9]), "interpolate", 200, "null", RATE.format(", or tolerance_ms to 2630,")),
    "NaN at the rows left": (scalars(every(0.5, 0, 10), [NAN, 1] * 10), "nearest", 5, "null", RATE.format("")),
    "after the last one left": (scalars([9.7]), "nearest", None, "null", RATE.format(", or tolerance_ms to 700,")),
    "one, interpolated": (scalars([5.5]), "interpolate", None, "null", RATE.format("")),
    "too far from all": (scalars(every(1, 0.53, 10)), "nearest", 5, "null",
                         "the nearest message is 470 ms from a row, and tolerance_ms is 5 ms. Raise it to match them"),
    "too far from all, and NaN": (scalars(every(1, 0.53, 10), [NAN] * 10), "nearest", 5, "null", "the messages nearest to the rows have none"),
    "NaN after the last one left": (scalars([9.23, 9.7], [NAN, 1]), "nearest", 5, "null",
                                    RATE.format("")),
}


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("case", AT_1_HZ)
def test_what_is_said_to_help_at_a_lower_rate_does(tmp_path, caplog, case, engine):
    """Would catch: "Raise it to match them" after which the topic is as empty as before,
    because the 30 ms were those of a row that the rate leaves out."""
    b, method, tolerance, boundary, why = AT_1_HZ[case]
    views = views_of(BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 10)), "/b": b})), BOTH)

    def sync(tolerance=tolerance, hz=1):
        chunks = start_sync(views, method=method, tolerance_ms=tolerance, anchor="/a", engine=engine, boundary=boundary,
                               downsample_hz=hz, chunk_size=7)
        return pl.concat(chunks)

    df = sync()
    assert df.columns == ["timestamp_ns", "a__data", "b__data"] and df.height in (10, 11) and df["b__data"].is_nan().all()
    assert caplog.messages[-1] == f"No row has a value of /b: {why}."
    assert caplog.messages[:-1] == (["/b has one message in this range, too few to interpolate: only a row at that exact time "
                                     "can have a value."] if case == "one, interpolated" else [])
    if "Raise the rate" in why:
        assert sync(hz=None)["b__data"].is_not_nan().any()
    if far := re.search(r"tolerance_ms to ([\d.]+),|([\d.]+) ms from", why):  # as it is: the setting is in ms
        assert sync(float(far.group(1) or far.group(2)))["b__data"].is_not_nan().any()


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_one_message_at_a_rows_time_without_a_value(tmp_path, caplog, engine):
    """Would catch: "only a row at that exact time has a value", over a table where that one has none either."""
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 2)), "/b": scalars([1], [NAN])}))
    bf.sync(BOTH, "interpolate", anchor="/a", engine=engine)
    few = "/b has one message in this range, too few to interpolate: only a row at that exact time can have a value."
    assert caplog.messages == [few, "No row has a value of /b: the messages around the rows have no field with a value on both sides."]
    caplog.clear()
    bf = BagFrame(write(tmp_path / "y.mcap", {"/a": scalars(every(0.1, 0, 2)), "/b": scalars([1.03])}))
    bf.sync(BOTH, "interpolate", anchor="/a", engine=engine)
    assert caplog.messages == [few]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_one_message_with_its_edges_held(tmp_path, caplog, engine):
    """Would catch: "only a row at that exact time has a value" over a table where every row has it."""
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 2)), "/b": scalars([1])}))
    df = bf.sync(BOTH, "interpolate", anchor="/a", engine=engine, boundary="hold")
    assert (df["b__data"] == 1).all() and not any("too few" in m for m in caplog.messages)


def test_a_random_split_says_what_is_true_of_the_table_once(tmp_path, caplog):
    """Would catch: the same line for each of three splits, or for a split that has no rows."""
    three = {"train": 0.6, "val": 0.2, "test": 0.2}

    def said(**topics):
        caplog.clear()
        out = tmp_path / str(len(list(tmp_path.iterdir())))
        BagFrame(write(tmp_path / f"{out.name}.mcap", topics)).export(
            list(topics), output=str(out), sync=True, sync_anchor="/a", split=three, split_strategy="random")
        return caplog.messages

    ten = scalars(every(0.1, 0, 10))
    assert said(**{"/a": ten, "/b": scalars([20, 21])}) == [
        "No row has a value of /b: its first message comes 10.10 s after the last row, and sync_tolerance_ms is 50 ms."]
    assert said(**{"/a": scalars([1]), "/b": scalars([1])}) == []  # two of the splits are empty


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("bags", [1, 2])
def test_a_topic_without_a_column_is_said(tmp_path, caplog, monkeypatch, engine, bags):
    """Would catch: a synced topic that the table has nothing of, and no word about it."""
    # As mcap_ros2 writes them. Its older versions can't write a type without fields.
    paths = [write_bytes(tmp_path / f"{i}.mcap", {
        "/a": ("t/msg/F", "float64 data\n", [(t, struct.pack("<d", t)) for t in every(0.1, i, i + 1)]),
        "/empty": ("t/msg/E", "", [(i, b"\0")]),
        "/bytes": ("t/msg/B", "uint8[] data\n", [(i, struct.pack("<I", 400) + bytes(400))])}) for i in range(bags)]
    bf = BagFrame(paths[0]) if bags == 1 else concatenate_bags(paths)
    views = views_of(bf, ["/a", "/empty", "/bytes"])
    assert synchronize(views, engine=engine).columns == ["timestamp_ns", "a__data"]
    assert caplog.messages == [
        "/bytes: the synced table has no column for it, because all that its messages hold is left out of tables: "
        "data (400 bytes). To get it, use iter_messages() in Python.",
        "/empty: the messages have no fields, only a time, so the synced table has no column for it. "
        "Make it the anchor for a row per message, or read it without sync."]
    for anchor, no_column in ("/bytes", ["/bytes", "/empty"]), ("/empty", ["/bytes"]):
        caplog.clear()
        assert synchronize(views, anchor=anchor, engine=engine).height == bags
        assert [m.split(":")[0] for m in caplog.messages if "has no column" in m] == no_column, caplog.messages
    caplog.clear()
    from resurrector.core import export

    for sync in (True, False):
        caplog.clear()
        export.Exporter().export(bf, ["/a", "/bytes"], output_dir=str(tmp_path / str(sync)), sync=sync)
        assert caplog.messages == ["/bytes: 1 field is not in the export: data (400 bytes). To get them, use iter_messages() in Python."]
        listing = json.loads((tmp_path / str(sync) / ".resurrector-export.json").read_text())
        assert listing["fields_left_out"] == {"/bytes": {"data": "400 bytes"}}


def _bytes(n):
    return struct.pack("<I", n) + bytes(n)


FLOATS = "float64[] data\n"
LEFT_OUT = "/b: the synced table has no column for it, because all that its messages hold is left out of tables: {}. To get it, use iter_messages() in Python."
ONLY_EMPTY = "/b: the synced table has no column for it, because up to the last row its messages hold only an empty list: data."
NO_FIELDS = ("/b: the messages have no fields, only a time, so the synced table has no column for it. "
             "Make it the anchor for a row per message, or read it without sync.")
NO_COLUMN = {
    # /b in each bag (its definition and the length of its list), then what is said of it, and with it as the anchor
    "bytes": ([("uint8[] data\n", 400)], LEFT_OUT.format("data (400 bytes)"), ...),
    "no bytes": ([("uint8[] data\n", 0)], ONLY_EMPTY, ...),
    "an empty list": ([(FLOATS, 0)], ONLY_EMPTY, ...),
    "no fields": ([("", None)], NO_FIELDS, None),
    "no bytes, then some": ([("uint8[] data\n", 0), ("uint8[] data\n", 400)], LEFT_OUT.format("data (400 bytes)"), ...),
    "no fields, then bytes": ([("", None), ("uint8[] data\n", 400)], LEFT_OUT.format("data (400 bytes)"), ...),
    "no fields, then an empty list": ([("", None), (FLOATS, 0)], ONLY_EMPTY, ...),
    "an empty list, then numbers": ([(FLOATS, 0), (FLOATS, 2)], None, None),
    "a long list": ([(FLOATS, 300)], "/b: 1 field is not in the table: data (300 numbers). Read it with iter_messages().", ...),
    "a long list, then a longer": ([(FLOATS, 300), (FLOATS, 400)],
                                   "/b: 1 field is not in the table: data (300 numbers). Read it with iter_messages().", ...),
}


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("order", ["", "other bag first"])
@pytest.mark.parametrize("case", NO_COLUMN)
def test_why_a_topic_has_no_column(tmp_path, caplog, case, order, engine):
    """Would catch: "the messages have no fields, only a time" of bytes in the second bag or of a list
    that is empty so far, and two lines for one topic."""
    kinds, said, as_anchor = NO_COLUMN[case]
    bodies = {"uint8[] data\n": lambda n: _bytes(n), FLOATS: lambda n: struct.pack("<II", n, 0) + bytes(8 * n), "": lambda n: b"\0"}
    paths = [write_bytes(tmp_path / f"{i}.mcap", {
        "/a": ("t/msg/F", "float64 data\n", [(t, struct.pack("<d", t)) for t in every(0.1, i, i + 1)]),
        "/b": ("t/msg/B", text, [(t, bodies[text](n)) for t in every(0.1, i, i + 1)])}) for i, (text, n) in enumerate(kinds)]
    if order and len(paths) == 1:
        pytest.skip("one bag")
    bf = BagFrame(paths[0]) if len(paths) == 1 else concatenate_bags(paths[::-1] if order else paths, mode="index")
    df = bf.sync(BOTH, anchor="/a", engine=engine)
    assert df.columns == ["timestamp_ns", "a__data", *(["b__data.0", "b__data.1"] if said is None else [])]
    if order and "longer" in case:
        said = said.replace("300", "400")
    assert caplog.messages == ([said] if said else [])
    caplog.clear()
    bf.sync(BOTH, anchor="/b", engine=engine)
    assert len([m for m in caplog.messages if m.startswith("/b: ")]) == (1 if as_anchor else 0), caplog.messages


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("late", ["add", "drop"])
def test_a_list_that_fills_after_the_first_messages(tmp_path, caplog, monkeypatch, engine, late):
    """Would catch: "no fields, only a time" beside a table that has them."""
    from resurrector.core import sync

    monkeypatch.setattr(sync, "SCHEMA_ROWS", 10)
    monkeypatch.setattr(sync, "_MIN_READ_CHUNK", 5)
    b = ("t/msg/B", FLOATS, [(t, {"data": [1.0] if t >= 1.5 else []}) for t in every(0.1, 0, 2)])
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 2)), "/b": b}))
    df = pl.concat(iter_synchronize(views_of(bf, BOTH), anchor="/a", engine=engine, chunk_size=5, late_columns=late), how="diagonal")
    dropped = engine == "streaming" and late == "drop"
    assert ("b__data.0" in df.columns) != dropped
    assert [m for m in caplog.messages if "no column" in m or "no fields" in m] == []
    assert len(caplog.messages) == dropped and all("gained columns ['data.0']" in m for m in caplog.messages)


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize("lengths, what", [
    ((3, 300), "in the messages where it has more than 128 numbers; up to 300"), ((200, 300), "up to 300 numbers"),
    ((300, 200), "300 numbers"), ((3, 300, 200), "in the messages where it has more than 128 numbers; up to 300"), ((300, 3), "in the messages where it has more than 128 numbers; up to 300")])
def test_an_export_of_joined_bags_names_what_it_leaves_out_as_of_one(tmp_path, caplog, monkeypatch, sync, lengths, what):
    """Would catch: "data (300 numbers) is not in the export" beside its columns data.0 to data.2."""
    from resurrector.core import export

    paths = [write(tmp_path / f"{i}.mcap", {"/a": scalars(every(0.1, i, i + 1)), "/b": (
        "t/msg/B", FLOATS + ("string[] names\n" if i else ""),
        [(t, {"data": [0.5] * n, **({"names": ["x"]} if i else {})}) for t in every(0.1, i, i + 1)])}) for i, n in enumerate(lengths)]
    both = concatenate_bags(paths)
    export.Exporter().export(both, BOTH, "hdf5", output_dir=str(tmp_path / "x"), sync=sync)
    held = {"data": what, "names": "1 string: x"}
    assert both["/b"].left_out_fields() == held and list(both["/b"].left_out_fields()) == ["data", "names"]
    assert json.loads((tmp_path / "x" / ".resurrector-export.json").read_text())["fields_left_out"] == {"/b": held}
    assert caplog.messages == [f"/b: 2 fields are not in the export: data ({what}); names (1 string: x). "
                               "To get them, use iter_messages() in Python."]


@pytest.mark.parametrize("anchor", BOTH)
@pytest.mark.parametrize("number, value", [("int64", 7), ("float64", 0.5), ("bool", True)])
@pytest.mark.parametrize("starts", [(0, 2), (2, 0), (0, 0.05), (0.05, 0)], ids=str)
@pytest.mark.parametrize("ahead", [50_000, 3])
def test_text_in_one_bag_and_a_number_in_another(tmp_path, monkeypatch, starts, number, value, anchor, ahead):
    """Would catch: an error from one engine, for bags that are read again in the order of their times,
    or where the number comes after the messages that are read ahead."""
    from resurrector.core import sync

    monkeypatch.setattr(sync, "SCHEMA_ROWS", ahead)
    paths = [write(tmp_path / f"{kind}.mcap", {"/a": scalars(every(0.1, start, start + 0.4)), "/b": (
        "t/msg/B", f"{kind} x\n", [(t, {"x": x}) for t in every(0.1, start, start + 0.4)])})
             for start, (kind, x) in zip(starts, {"string": "on", number: value}.items())]
    views = views_of(concatenate_bags(paths, mode="index"), BOTH)
    eager, streaming = (synchronize(views, engine=engine, anchor=anchor) for engine in ("eager", "streaming"))
    assert_frame_equal(streaming, eager)
    assert set(eager["b__x"]) == {"on", str(value).lower() if value is True else str(value)}
    if ahead == 3:  # rows with the number as a number were given out
        with pytest.raises(SyncSchemaDriftError, match="'/b' column 'x' .* at first, String later.*engine='eager'"):
            synchronize(views_of(concatenate_bags(paths[::-1], mode="index"), BOTH), engine="streaming", anchor=anchor)


TYPES = {"uint64": 2**63 + 2049, "int64": 2**60 + 1, "int32": -7, "float64": 0.5, "bool": True}


@pytest.mark.parametrize("first, second", [(a, b) for a in TYPES for b in TYPES if a != b])
@pytest.mark.parametrize("anchor", BOTH)
@pytest.mark.parametrize("bags", ["in order", "at once"])
def test_a_field_of_another_type_in_another_bag(tmp_path, caplog, first, second, anchor, bags):
    """Would catch: "conversion from i64 to u64 failed" from one engine, and integers that the other rounds without a word."""
    def bag(i, kind):
        start = 2 * i if bags == "in order" else 0.05 * (1 - i)
        times = every(0.1, start, start + 0.4)
        return write(tmp_path / f"{i}.mcap", {"/a": scalars(times), "/b": (
            "t/msg/B", f"{kind} x\n", [(t, {"x": TYPES[kind]}) for t in times])})

    both = concatenate_bags([bag(0, first), bag(1, second)], mode="index")
    tables, said = [], []
    for engine, small, late in ("eager", False, "add"), ("streaming", False, "add"), ("streaming", False, "drop"), (
            "streaming", True, "add"), ("streaming", True, "drop"):
        caplog.clear()
        with pytest.MonkeyPatch.context() as m:
            if small:  # the second type comes after the columns are fixed
                from resurrector.core import sync
                m.setattr(sync, "SCHEMA_ROWS", 2)
                m.setattr(sync, "_MIN_READ_CHUNK", 1)
                m.setattr(concatenated, "_LEAST_ROWS", 2)
            try:
                tables.append(pl.concat(iter_synchronize(views_of(both, BOTH), anchor=anchor, engine=engine, chunk_size=2,
                                                         late_columns=late), how="vertical_relaxed"))
            except SyncSchemaDriftError as e:  # every chunk has the same columns, unless asked for others
                assert small and late == "drop" and "pass late_columns='add' to iter_synchronize()" in str(e)
                continue
        said.append(caplog.messages)
    for table in tables[1:]:
        assert_frame_equal(table, tables[0], check_dtypes=False)
    x = tables[0]["b__x"]
    exact = [TYPES[first]] * 4 + [TYPES[second]] * 4
    rounded = x.dtype == pl.Float64 and {first, second} & {"int64", "uint64"}
    assert x.to_list() == ([float(v) for v in exact] if x.dtype == pl.Float64 else exact)
    line = ("/b has integers beyond +/-2**53 in x, and the synced table rounds them (its columns are Float64). "
            "To keep them exact, read /b from each bag without sync.")
    assert said[0] == ([line] if rounded else []) and all(s == said[0] for s in said), said


CHANGES = {
    # the field in each bag, and what a table has of it
    "whole, then a fraction": ([("int32", 3), ("float64", 0.5)], [3, 0.5]),
    "a fraction, then whole": ([("float64", 0.5), ("int32", 3)], [0.5, 3]),
    "float32, then float64": ([("float32", 0.5), ("float64", 0.1)], [0.5, 0.1]),
    "yes or no, then a number": ([("bool", True), ("int32", 3)], [1, 3]),
    "small, then over 2**63": ([("uint64", 7), ("uint64", 2**63 + 2049)], [7, 2**63 + 2049]),
    "missing, below 0, then over 2**63": ([None, ("int32", -7), ("uint64", 2**63 + 2048)], [None, -7, 2**63 + 2048]),
    "below 0, then over 2**63, then a fraction": ([("int32", -7), ("uint64", 2**63 + 2048), ("float64", 0.5)], [-7, 2**63 + 2048, 0.5]),
}


@pytest.mark.parametrize("format", ["parquet", "csv", "hdf5", "zarr"])
@pytest.mark.parametrize("engine", ["eager", "streaming", "not synced"])
@pytest.mark.parametrize("case", CHANGES)
def test_a_field_that_changes_its_type_is_whole_in_the_file(tmp_path, monkeypatch, case, engine, format):
    """Would catch: "couldn't write column b__x", and the rest of it missing, for a field that is a whole number in one
    bag and a fraction in the next, in some formats, on one engine, or in one order of the bags."""
    from resurrector.core import export, sync
    from resurrector.core.exceptions import ResurrectorError

    if format in ("hdf5", "zarr"):
        pytest.importorskip({"hdf5": "h5py"}.get(format, format))
    fields, values = CHANGES[case]
    monkeypatch.setattr(sync, "LARGE_TOPIC_THRESHOLD", 1 if engine == "streaming" else 10**6)
    for module, name in (sync, "SCHEMA_ROWS"), (sync, "_MIN_READ_CHUNK"), (sync, "SYNC_CHUNK_SIZE"), (export, "CHUNK_SIZE"):
        monkeypatch.setattr(module, name, 2)
    paths = [write(tmp_path / f"{i}.mcap", {"/a": scalars(every(0.1, 5 * i, 5 * i + 0.4)), "/b": (
        "t/msg/B", "float64 y\n" + (f"{field[0]} x\n" if field else ""),
        [(t, {"y": t, **({"x": field[1]} if field else {})}) for t in every(0.1, 5 * i, 5 * i + 0.4)])}) for i, field in enumerate(fields)]
    synced = engine != "not synced"
    # No whole number type has both, and one bag's rows are in the file before the next is read.
    stops = "below 0, then over 2**63" in case and (engine, format) == ("not synced", "parquet")
    for anchor in BOTH if synced else (None,):
        out = tmp_path / f"out{anchor and anchor[1:]}"
        try:
            export.Exporter().export(concatenate_bags(paths, mode="index"), BOTH, format, out, sync=synced, sync_anchor=anchor)
        except ResurrectorError as e:
            assert stops and "x: TypeError: uint64 values from row " in str(e)
            continue
        assert not stops
        x, name = ("b__x", "synced") if synced else ("x", "b")
        if format == "parquet":
            found = pl.read_parquet(out / f"{name}.parquet")[x].to_list()
        elif format == "csv":
            found = [None if v in (None, "", "NaN") else float({"true": 1, "false": 0}.get(v, v)) for v in
                     pl.read_csv(out / f"{name}.csv", infer_schema=False)[x]]
        elif format == "hdf5":
            import h5py

            with h5py.File(out / f"{name}.h5") as f:
                found = f[name][x][:].tolist()
        else:
            import zarr

            found = zarr.open_group(str(out / f"{name}.zarr"), mode="r")[x][:].tolist()
        found = [None if v is None or v != v else v for v in found]
        if format == "parquet" and anchor != "/a" and 2**63 + 2049 in values:
            assert found == [v for v in values for _ in range(4)], "to the last digit"
        assert [v if v is None else float(v) for v in found] == [v if v is None else float(v) for v in values for _ in range(4)]


@pytest.mark.parametrize("big", [2**63 + 2049, 2**62])
def test_the_agents_table_has_a_number_that_grows_past_an_int64(tmp_path, monkeypatch, big):
    """Would catch: an Arrow error in place of the table, once a uint64 field of the anchor reaches 2**63."""
    from resurrector.core import sync

    monkeypatch.setattr(sync, "LARGE_TOPIC_THRESHOLD", 1)
    for name in "SCHEMA_ROWS", "_MIN_READ_CHUNK", "SYNC_CHUNK_SIZE":
        monkeypatch.setattr(sync, name, 2)
    values = [1, 2, 3, big, big + 1, 4]
    bag = write(tmp_path / "x.mcap", {"/a": ("t/msg/U", "uint64 n\n", [(k / 10, {"n": v}) for k, v in enumerate(values)]),
                                      "/b": scalars(every(0.1, 0, 0.6))})
    answer = tools.call("sync_topics", {"bag": str(bag), "topics": BOTH, "anchor": "/a"})
    assert "error" not in answer, answer
    assert pl.read_parquet(answer["path"])["a__n"].to_list() == values and answer["rows"] == 6
    assert [p.suffix for p in __import__("pathlib").Path(answer["path"]).parent.iterdir()].count(".parquet") == 1


@pytest.mark.parametrize("tool, more", [("sync_topics", {"anchor": "/a"}), ("export", {"format": "parquet"})])
def test_an_agent_isnt_sent_to_a_file_that_was_removed(tmp_path, monkeypatch, tool, more):
    """Would catch: a table with 2**53 + 1 as null, given as whole, or "These
    columns are in that file" about a folder that the tool has removed. One
    topic, written with two definitions."""
    from mcap.reader import make_reader
    from mcap.writer import Writer

    from resurrector.core import export, sync

    monkeypatch.setattr(sync, "LARGE_TOPIC_THRESHOLD", 1)
    monkeypatch.setattr(export, "CHUNK_SIZE", 5)
    for name in "SCHEMA_ROWS", "_MIN_READ_CHUNK", "SYNC_CHUNK_SIZE":
        monkeypatch.setattr(sync, name, 2)
    with open(tmp_path / "x.mcap", "wb") as f:
        both = Writer(f)
        both.start(profile="ros2", library="test")
        for part, (kind, value) in enumerate({"int64": 2**53 + 1, "float64": 0.5}.items()):
            times = every(0.1, part, part + 1)
            one = write(tmp_path / f"{part}.mcap", {"/a": (f"t/msg/N{part}", f"{kind} n\n", [(t, {"n": value}) for t in times]),
                                                           "/b": scalars(times)})
            ids = {}
            with open(one, "rb") as g:
                for schema, channel, m in make_reader(g).iter_messages():
                    if channel.id not in ids:
                        ids[channel.id] = both.register_channel(
                            channel.topic, channel.message_encoding, both.register_schema(schema.name, schema.encoding, schema.data))
                    both.add_message(ids[channel.id], m.log_time, m.data, m.publish_time)
        both.finish()
    answer = tools.call(tool, {"bag": str(tmp_path / "x.mcap"), "topics": BOTH, **more})
    said = answer["error"]["message"]
    assert "n: TypeError: double values from row" in said and said.endswith("The files were removed.") and ".partial" not in said, said


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_an_integer_that_is_rounded_where_two_bags_are_merged_is_said(tmp_path, monkeypatch, caplog, engine):
    """Would catch: one big number, already a fraction's type beside the other bag's when it was looked at."""
    from resurrector.core import sync

    for module, name in (sync, "SCHEMA_ROWS"), (sync, "_MIN_READ_CHUNK"), (concatenated, "_LEAST_ROWS"):
        monkeypatch.setattr(module, name, 2)
    values = {"float64": [0.5] * 8, "int64": [1, 1, 1, 2**60 + 1, 1, 1, 1, 1]}
    times = {"float64": every(0.1, 0.05, 0.85), "int64": every(0.1, 0, 0.8)}
    both = concatenate_bags([write(tmp_path / f"{kind}.mcap", {"/a": scalars(times[kind]), "/b": (
        "t/msg/B", f"{kind} x\n", [(t, {"x": x}) for t, x in zip(times[kind], values[kind])])}) for kind in values], mode="index")
    list(iter_synchronize(views_of(both, BOTH), anchor="/a", engine=engine, chunk_size=4))
    assert "/b has integers beyond +/-2**53 in x" in caplog.text


@pytest.mark.parametrize("door", ["export", "export_rlds"])
def test_an_action_of_which_no_step_has_a_value_is_said(tmp_path, caplog, monkeypatch, door):
    """Would catch: a dataset without a single action, because the user took one with data left out."""
    from resurrector.core.export import Exporter
    from resurrector.core.rlds_export import export_rlds

    monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
    monkeypatch.setattr("resurrector.core.export._module_installed", lambda name: True)
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 2)), "/act": (
        "t/msg/A", "float64 speed\nuint8[] data\n", [(t, {"speed": 1.0, "data": [1] * 300}) for t in every(0.1, 5, 7)])}))
    if door == "export":
        Exporter().export(bf, ["/a", "/act"], "rlds", tmp_path / "x", sync=True, sync_anchor="/a", action_topics=["/act"],
                          allow_any_action=True)
        why = ("No step has a value of the action topic /act: it has values from 5.00 to 6.90 s, and the dataset's steps are "
               "from 0.00 to 1.90 s.")
    else:
        (tmp_path / "x").mkdir()
        export_rlds([(bf, ["/a", "/act"])], tmp_path / "x", sync=True, sync_anchor="/a", action_topics=["/act"])
        why = "No row has a value of /act: its first message comes 3.10 s after the last row, and tolerance_ms is 50 ms."
    assert [m for m in caplog.messages if "value of" in m] == [why]


# ------------------------------------------------ joined bags


def joined(tmp_path, mode, **bags):
    """``bags``: {name: {topic: times}}. No two values are the same, but those of :class:`Silent` times are NaN."""
    paths = [write(tmp_path / f"{name}.mcap", {
        t: scalars(times, [NAN if isinstance(times, Silent) else 1000 * i + 100 * j + n for n in range(len(times))])
        for j, (t, times) in enumerate(topics.items())}) for i, (name, topics) in enumerate(bags.items())]
    return concatenate_bags(paths, mode=mode)


class Silent(list):
    pass


def at(start, *topics, stop=2, shift=0.0):
    """/a at 10 Hz and /b at 5 Hz, a bit after it, from ``start`` s for ``stop`` s."""
    return {t: every({"/a": 0.1, "/b": 0.2}[t], start + {"/a": 0, "/b": 0.013}[t] + shift, start + stop + {"/a": 0, "/b": 0.013}[t] + shift)
            for t in topics or BOTH}


JOINED = {
    "in order": {"x": at(0), "y": at(10)},
    "later first": {"y": at(10), "x": at(0)},
    "three, middle last": {"x": at(0), "z": at(20), "y": at(10)},
    "all at once": {"x": at(0), "y": at(0, shift=0.031), "z": at(0, shift=0.057)},
    "one inside another": {"x": at(0, stop=6), "y": at(2, stop=1, shift=0.031)},
    "a topic that starts late": {"x": {"/a": every(0.1, 20, 22), "/b": [0, *every(0.1, 20.013, 22)]}, "y": at(5)},
    "one without /b": {"y": at(10), "x": at(0, "/a"), "z": {"/a": every(0.1, 5.031, 7), "/b": []}},
    "one ends as another starts": {"y": at(2), "x": {"/a": every(0.1, 0, 2), "/b": [*every(0.2, 0.013, 2), 2.013]}},
    "several at one time": {"x": {"/a": [0, 0, 0.5, 1, 1, 1], "/b": [0.01] * 3 + [1] * 3},
                            "y": {"/a": [0, 0.5, 0.5, 1], "/b": [0.01] * 2 + [1] * 5}},
    "rows long after the bags": {"w": {"/b": every(0.1, 100, 102)}, "x": {"/b": every(0.1, 0, 2)}, "y": {"/a": every(0.1, 104, 106)}},
}


@pytest.mark.parametrize("chunks", ["usual", "small"])
@pytest.mark.parametrize("mode", ["time", "index"])
@pytest.mark.parametrize("bags", JOINED)
def test_joined_bags_match_as_one_recording_would(tmp_path, monkeypatch, caplog, bags, mode, chunks):
    """Would catch: the streaming engine stopping before it reached the messages
    that it needed, so that a topic over a million messages had no value in any
    row; and "Join the bags with mode='time'" for bags that were."""
    from resurrector.core import sync

    if chunks == "small":
        for module, name in ((sync, "_MIN_READ_CHUNK"), (sync, "SCHEMA_ROWS"), (sync, "READ_AHEAD_BYTES"), (concatenated, "_LEAST_ROWS")):
            monkeypatch.setattr(module, name, 1)
    both = joined(tmp_path, mode, **JOINED[bags])
    rows = [both[t].to_polars() for t in BOTH]
    one = BagFrame(write(tmp_path / "one.mcap", {
        t: ("t/msg/F", "float64 data\n", [((ns - 1_700_000_000_000_000_000) / 1e9, {"data": v}) for ns, v in df.sort("timestamp_ns", maintain_order=True).iter_rows()])
        for t, df in zip(BOTH, rows)}))
    for method, tolerance, boundary in (("nearest", None, "null"), ("nearest", "no limit", "null"), ("sample_and_hold", None, "null"),
                                        ("interpolate", None, "null"), ("interpolate", 150, "hold"), ("interpolate", None, "drop")):
        whole = one.sync(BOTH, method, tolerance, "/a", boundary=boundary)
        said = []
        for engine in ("eager", "streaming"):
            caplog.clear()
            found = list(iter_synchronize(views_of(both, BOTH), method, tolerance, "/a", engine=engine, boundary=boundary,
                                          chunk_size=3 if chunks == "small" else 1000))
            df = pl.concat(found) if found else whole.clear()
            said.append(caplog.messages)
            assert df.height == whole.height
            if not found:  # "drop" where no row is between two messages of /b
                continue
            assert_frame_equal(df.sort("timestamp_ns", maintain_order=True), whole)
            kept = rows[0].filter(rows[0]["timestamp_ns"].is_in(df["timestamp_ns"].implode()))
            assert df["a__data"].to_list() == kept["data"].to_list(), "the rows come as the bags are read"
        assert said[0] == said[1]


SAID = "Rows of one bag have values of another: {}. The first is a row of {} with {} of {}. To keep the bags apart, sync each on its own."
OTHERS = {
    # bags, method, tolerance: what is said
    "clocks from 0": ({"t1": at(0), "t2": at(0, shift=0.08)}, "nearest", None, SAID.format("/b in 19 rows", "t1", "/b", "t2")),
    "three": ({"t1": at(0), "t2": at(0, shift=0.004), "t3": at(0, shift=0.008)}, "nearest", None, SAID.format("/b in 20 rows", "t2", "/b", "t1")),
    "no topic overlaps": ({"t1": {"/a": every(0.1, 0, 10), "/b": every(0.1, 0, 3)}, "t2": {"/a": [10.2, 10.3], "/b": every(0.1, 4, 14)}},
                          "nearest", None, SAID.format("/b in 60 rows", "t1", "/b", "t2")),
    "held a week later": ({"t1": at(0), "t2": {"/a": every(0.1, 6e5, 6e5 + 2), "/b": [6e5 + 1.95]}}, "sample_and_hold", None,
                          SAID.format("/b in 20 rows", "t2", "/b", "t1")),
    "held, within a limit": ({"t1": at(0), "t2": {"/a": every(0.1, 6e5, 6e5 + 2), "/b": [6e5 + 1.05]}}, "sample_and_hold", 5000, None),
    "between two": ({"t1": at(0), "t2": at(10)}, "interpolate", None, SAID.format("/b in 2 rows", "t1", "/b", "t2")),
    "a bag without it": ({"t1": at(0), "t2": {**at(0, shift=0.031), "/b": []}, "t3": {"/a": [9], "/b": []}}, "nearest", None,
            SAID.format("/b in 10 rows", "t2", "/b", "t1")),
    "parts of one": ({f"p{i}": at(2 * i) for i in range(4)}, "interpolate", None, None),
    "a part that starts early": ({"p0": at(0), "p1": at(1.85)}, "nearest", None, None),
    "NaN": ({"t1": at(0), "t2": {**at(0, shift=0.08), "/b": Silent(every(0.2, 0.093, 2))}}, "nearest", None,
            SAID.format("/b in 9 rows", "t2", "/b", "t1")),
    "no topic in common": ({"arm": at(0, "/a"), "hand": at(0, "/b")}, "nearest", None, None),
    # Its second part has the topic that the other recording has too.
    "a part without it": ({"t1": at(0, "/a"), "t2": {"/a": every(0.1, 2, 4), "/b": every(0.2, 2.013, 3.013)}, "t3": at(3, "/b")},
                          "nearest", None, SAID.format("/b in 5 rows", "t2", "/b", "t3")),
}


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("case", OTHERS)
def test_values_from_another_recording_are_counted(tmp_path, caplog, monkeypatch, engine, case):
    """Would catch: half the rows of two trials with the other trial's message, and nothing said."""
    from resurrector.core import sync
    from resurrector.core.export import Exporter

    bags, method, tolerance, said = OTHERS[case]
    both = joined(tmp_path, "time", **bags)
    df = pl.concat(iter_synchronize(views_of(both, BOTH), method, tolerance, "/a", engine=engine, chunk_size=7))
    assert caplog.messages == ([said] if said else [])
    assert df.columns == ["timestamp_ns", "a__data", "b__data"]
    if said and method != "interpolate":  # a value's hundreds are its topic, and its thousands its bag
        of = df.filter(pl.col("b__data").is_not_nan() & (pl.col("a__data") // 1000 != pl.col("b__data") // 1000))
        assert f"/b in {of.height} row" in said
    caplog.clear()
    monkeypatch.setattr(sync, "LARGE_TOPIC_THRESHOLD", 1 if engine == "streaming" else 10**6)
    Exporter().export(both, BOTH, output_dir=str(tmp_path / "x"), sync=True, sync_method=method, sync_tolerance_ms=tolerance,
                      sync_anchor="/a")
    assert caplog.messages == ([said] if said else [])
    assert_frame_equal(pl.read_parquet(tmp_path / "x" / "synced.parquet"), df)



@pytest.mark.parametrize("arm, hand, later", [(10, 5, 0.15), (10, 10, 0.4), (30, 10, 0.05), (100, 50, 0.012), (0.5, 10, 0.3), (10, 5, 20)])
def test_two_recorders_of_one_robot(tmp_path, caplog, arm, hand, later):
    """Would catch: "Rows of one bag have values of another" for a robot whose arm and hand
    each have a recorder, because the arm's second file starts nearest to the end of the hand's first."""
    def parts(topic, hz, start):
        return [{topic: [start + n / hz for n in range(round(60 * hz * i), round(60 * hz * (i + 1)))]} for i in range(3)]

    bags = {f"{name}{i}": part for name, whole in (("arm", parts("/a", arm, 0)), ("hand", parts("/b", hand, later)))
            for i, part in enumerate(whole)}
    both = joined(tmp_path, "time", **bags)
    assert both._apart(BOTH) is None
    both.sync(BOTH, anchor="/a", tolerance_ms=1000)
    assert caplog.messages == []


def starts(*times, topics=("/a", "/b"), hz=10):
    """Bags of 2 s that start at ``times``."""
    return {f"b{i}": {t: [start + n / hz for n in range(round(2 * hz))] for t in topics} for i, start in enumerate(times)}


ONE_RECORDING = {
    "0.8 s later": (starts(0, 2.7), True), "1.2 s later": (starts(0, 3.1), False),
    "90 ms early": (starts(0, 1.81), True), "110 ms early": (starts(0, 1.79), False),
    "at 1 Hz, 1.9 s later": (starts(0, 2.9, hz=1), True), "at 1 Hz, 2.1 s later": (starts(0, 3.1, hz=1), False),
    "the nearest end of two": (starts(0, 0.4, 2.35, 1000), {(0,), (1, 2), (3,)}),
    "two that start where one ends": (starts(0, 2.1, 2.15), {(0, 1), (2,)}),
}


@pytest.mark.parametrize("case", ONE_RECORDING)
def test_which_bags_are_of_one_recording(tmp_path, case):
    bags, one = ONE_RECORDING[case]
    found = joined(tmp_path, "time", **bags)._apart(BOTH)
    if isinstance(one, bool):
        assert (found is None) == one
        return
    apart, recording = found
    assert {tuple(np.flatnonzero(recording == r)) for r in recording} == one
    assert (apart == (recording[:, None] != recording)).all()


def test_bags_of_slow_topics_go_on_for_10_seconds_at_most(tmp_path):
    slow = {"/a": [0, 60, 120], "/b": [1, 61, 121]}
    for later, one in (9, True), (11, False):
        both = joined(tmp_path, "time", p0=slow, p1={t: [121 + later + s for s in times] for t, times in slow.items()})
        assert (both._apart(BOTH) is None) == one


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("stops_in", [[0], [1], [0, 1]])
def test_a_value_held_after_its_topic_stopped_in_one_of_two_trials(tmp_path, caplog, engine, stops_in):
    """Would catch: 0.8 s old values in every row at the end of a trial, and no word, as the trials are a week apart."""
    week = 604_800
    trial = {"/a": every(0.1, 0, 2), "/b": every(0.1, 0, 2)}
    bags = {f"t{i}": {t: [week * i + s for s in (times[:12] if t == "/b" and i in stops_in else times)] for t, times in trial.items()}
            for i in range(2)}
    both = joined(tmp_path, "time", **bags)
    both.sync(BOTH, "sample_and_hold", anchor="/a", engine=engine)
    assert caplog.messages == [f"{8 * len(stops_in)} rows are after the last message of /b in their recording and show its value, "
                               "up to 0.80 s old. Set tolerance_ms to leave them empty."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("stops, said", [(4, []), (3.2, [
    "8 rows are after the last message of /b in their recording and show its value, up to 0.80 s old. Set tolerance_ms to leave them empty."])])
def test_a_recording_in_parts_read_in_another_order(tmp_path, caplog, engine, stops, said):
    """Would catch: the second part's rows called older than /b's last message, which is in that part."""
    both = joined(tmp_path, "index", p2={"/a": every(0.1, 2, 4), "/b": every(0.1, 2, stops)}, p1={t: every(0.1, 0, 2) for t in BOTH},
                  other={t: every(0.1, 1000, 1002) for t in BOTH})
    both.sync(BOTH, "sample_and_hold", anchor="/a", engine=engine)
    assert caplog.messages == said


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_the_usual_age_is_that_of_the_whole_topic(tmp_path, monkeypatch, caplog, engine):
    """Would catch: a topic judged by the messages that one of the reads of the bags took."""
    from resurrector.core import sync

    for name in "_MIN_READ_CHUNK", "SCHEMA_ROWS":
        monkeypatch.setattr(sync, name, 5)
    dense = every(0.1, 0, 10)
    both = joined(tmp_path, "index", p1={"/a": dense, "/b": dense}, p3={"/a": every(0.1, 20, 30), "/b": [20]},
                  p2={"/a": every(0.1, 10, 20), "/b": [10]}, p4={"/a": every(0.1, 30, 34.6), "/b": every(0.1, 30, 34)})
    assert both._apart(BOTH) is None
    # 142 messages in 33.9 s: 0.48 s is usual
    df = pl.concat(iter_synchronize(views_of(both, BOTH), "sample_and_hold", anchor="/a", engine=engine, chunk_size=5))
    assert df.height == 346 and caplog.messages == [
        "6 rows are after the last message of /b and show its value, up to 0.60 s old. Set tolerance_ms to leave them empty."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_an_old_value_is_said_from_twice_the_usual_age(tmp_path, caplog, engine):
    """Would catch: a limit of ten times the interval, under which 1.9 s without a message at 1 Hz's pace is nothing."""
    for last, said in (5.9, []), (6.2, ["1 row is after the last message of /b and shows its value, up to 2.20 s old. "
                                        "Set tolerance_ms to leave it empty."]):
        caplog.clear()
        bf = BagFrame(write(tmp_path / f"{last}.mcap", {"/a": scalars([0, 1, 2, 3, 4, last]), "/b": scalars([0, 1, 2, 3, 4])}))
        bf.sync(BOTH, "sample_and_hold", anchor="/a", engine=engine)
        assert caplog.messages == said


def test_joined_bags_have_a_sync_of_their_own(tmp_path):
    """Would catch: AttributeError for what every bag has."""
    import inspect

    both = joined(tmp_path, "index", y=at(10), x=at(0))
    assert_frame_equal(both.sync(BOTH), synchronize(views_of(both, BOTH)))
    options = {"tolerance_ms": 150, "anchor": "/b", "engine": "streaming", "boundary": "hold"}
    assert_frame_equal(both.sync(BOTH, "interpolate", **options), synchronize(views_of(both, BOTH), "interpolate", **options))
    first = list(inspect.signature(BagFrame.sync).parameters)[:5]
    assert list(inspect.signature(concatenated.ConcatenatedBagFrame.sync).parameters)[:5] == first
    with pytest.raises(TypeError):
        both.sync(BOTH, tolerance=5)


def test_bags_that_overlap_share_a_chunk(tmp_path, monkeypatch):
    """Would catch: a whole chunk of each of 20 bags in memory at once."""
    sizes = []
    was = concatenated.ConcatenatedTopicView._read
    monkeypatch.setattr(concatenated.ConcatenatedTopicView, "_read",
                        lambda self, i, size, *a, **k: sizes.append((self.name, size)) or was(self, i, size, *a, **k))
    both = joined(tmp_path, "index", **{f"b{i}": at(0, shift=i / 1000) for i in range(20)})
    list(iter_synchronize(views_of(both, BOTH), anchor="/a", engine="streaming", chunk_size=10_000))
    assert {size for topic, size in sizes if topic == "/b"} == {10_000, 500}  # to find the columns, and merged


def test_the_check_of_an_action_reads_bags_that_overlap_once(tmp_path, monkeypatch):
    """Would catch: 7 s, in place of 10 ms, to find that no row has a value in 100 trials that each start at 0."""
    from resurrector.core.rows_taken import EpisodeRows, Rows

    both = joined(tmp_path, "index", **{f"b{i}": {"/a": every(0.1, 0, 1), "/b": Silent(every(0.1, i / 1000, 1))} for i in range(8)})
    read = []
    was = concatenated.ConcatenatedTopicView._read
    monkeypatch.setattr(concatenated.ConcatenatedTopicView, "_read", lambda self, i, *a, **k: read.append(i) or was(self, i, *a, **k))
    assert EpisodeRows(Rows("rlds", anchor="/a"), both, BOTH, ["/b"]).value_of("/b")[0] is False
    assert sorted(read) == list(range(8))


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_joined_bags_with_other_fields(tmp_path, caplog, engine):
    """Would catch: a field of the second bag lost, or its numbers under another type, where the two are merged."""
    def bag(file, start, **fields):
        text = "".join(f"{kind} {f}\n" for f, (kind, _) in fields.items())
        return write(tmp_path / f"{file}.mcap", {"/a": scalars(every(0.1, start, start + 2)), "/b": (
            "t/msg/V", text, [(t, {f: v for f, (_, v) in fields.items()}) for t in every(0.1, start, start + 2)])})

    both = concatenate_bags([bag("late", 1.03, x=("int32", 2), name=("string", "n"), l=("int32[]", [1, 2]), flag=("bool", True)),
                             bag("early", 0, x=("float64", 0.5), l=("int32[]", [1, 2, 3]), flag=("float64", 0.25))], mode="index")
    # A flag in one bag that is a number in the other fits a column of numbers.
    df = synchronize(views_of(both, BOTH), "interpolate", anchor="/a", engine=engine, boundary="hold")
    assert set(df["b__flag"]) == {0.25, 1.0}
    df = synchronize(views_of(both, BOTH), anchor="/a", engine=engine)
    assert df.height == 40 and sorted(df["b__x"].value_counts().rows()) == [(0.5, 20), (2.0, 20)]
    assert (df["b__name"].is_null() == (df["b__x"] == 0.5)).all()
    assert dict(df.schema)["b__x"] == pl.Float64 and (df["b__l.2"].is_nan() == (df["b__x"] == 2)).all()


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("rows", [[0, 0.15], [0.15, 0.3]], ids=["before", "after"])
def test_the_size_of_a_chunk_does_not_change_the_reason(tmp_path, caplog, engine, rows):
    """Would catch: of a held edge and a gap that are equally far, another one named for each chunk size."""
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(rows), "/b": scalars([0.1, 0.2])}))
    for size in (1, 10):
        caplog.clear()
        list(iter_synchronize(views_of(bf, BOTH), "interpolate", 5, "/a", engine=engine, boundary="hold", chunk_size=size))
        assert caplog.messages == ["No row has a value of /b: the messages on both sides of a row are 100 ms apart or more, "
                                   "and tolerance_ms is 5 ms. Raise it to match them."]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
def test_the_first_row_named_is_the_first_of_the_table(tmp_path, caplog, engine):
    """Would catch: an example far down the table, because its topic comes first."""
    ten = every(0.1, 0, 1)
    both = joined(tmp_path, "time", t1={"/a": ten, "/b": every(0.1, 0, 0.8), "/c": [0]}, t2={"/a": [0.004], "/b": [0.904], "/c": [0.304]})
    for order, rows in (("/b", "/c"), "/b in 2 rows, /c in 2 rows"), (("/c", "/b"), "/c in 2 rows, /b in 2 rows"):
        caplog.clear()
        list(iter_synchronize(views_of(both, ["/a", *order]), anchor="/a", engine=engine, chunk_size=4))
        assert caplog.messages == [SAID.format(rows, "t1", "/c", "t2")]


def test_a_topic_without_messages_is_no_topic_in_common(tmp_path, caplog):
    """Would catch: "Rows of one bag have values of another" for two files of one robot,
    of which one lists the other's topics too, as recorders do."""
    s = 1_000_000_000
    mcap_bytes.write(tmp_path / "arm.mcap", [[("/a", i * s // 10) for i in range(10, 20)]])
    mcap_bytes.write(tmp_path / "hand.mcap", [[("/b", i * s // 10) for i in range(10, 20)]])
    for engine in ("eager", "streaming"):
        df = synchronize(views_of(concatenate_bags([tmp_path / "arm.mcap", tmp_path / "hand.mcap"]), BOTH), engine=engine)
        assert df["b__x"].is_not_nan().all() and caplog.messages == []


def test_reading_joined_bags_again_says_nothing_again(tmp_path, caplog, monkeypatch):
    """Would catch: a message that doesn't decode, or a column left out, named once per bag that is joined."""
    from resurrector.core import sync

    monkeypatch.setattr(sync, "SCHEMA_ROWS", 5)

    def bag(start, field):
        times = every(0.1, start, start + 1)
        b = [(t + 0.01, struct.pack("<d", k)[:2 if (start, k) == (0, 3) else 8]) for k, t in enumerate(times)]
        return write_bytes(tmp_path / f"{start}.mcap", {
            "/a": ("t/msg/A", "float64 a\n", [(t, bytes(8)) for t in times]), "/b": ("t/msg/B", f"float64 {field}\n", b)})

    both = concatenate_bags([bag(20, "x"), bag(10, "y"), bag(5, "x"), bag(0, "x")], mode="index")
    df = pl.concat(iter_synchronize(views_of(both, BOTH), anchor="/a", engine="streaming"))
    assert df.height == 40 and df["b__x"].is_nan().sum() == 10 + 1
    assert len([m for m in caplog.messages if "gained columns ['y']" in m]) == 1, caplog.messages
    assert len([m for m in caplog.messages if "requires a buffer" in m]) == 1, caplog.messages
    caplog.clear()  # and one bag's topic, for each bag of the anchor
    df = pl.concat(iter_synchronize({"/a": both["/a"], "/b": BagFrame(tmp_path / "0.mcap")["/b"]}, "nearest", 1e6, "/a", engine="streaming"))
    assert df.height == 40 and len([m for m in caplog.messages if "requires a buffer" in m]) == 1, caplog.messages


@pytest.mark.parametrize("first_rows", [2, 50_000])
@pytest.mark.parametrize("bags", ["one", "one, too big to keep", "in order", "later first", "at once"])
def test_a_message_that_does_not_decode_is_said_and_counted_once(tmp_path, caplog, monkeypatch, bags, first_rows):
    """Would catch: one bad message reported as two, as it is read once for the columns and
    again for the rows; and one after the first rows of a bag, reported by neither."""
    from resurrector.core import sync
    from resurrector.ingest.parser import DECODE_FAILURES

    def bag(start, bad):
        times = every(0.1, start, start + 1)
        return write_bytes(tmp_path / f"{start}.mcap", {
            "/a": ("t/msg/A", "float64 a\n", [(t, bytes(8)) for t in times]),
            "/b": ("t/msg/B", "float64 x\n", [(t + 0.01, struct.pack("<d", k)[:2 if k in bad else 8]) for k, t in enumerate(times)])})

    monkeypatch.setattr(sync, "SCHEMA_ROWS", first_rows)
    monkeypatch.setattr(sync, "_MIN_READ_CHUNK", 2)
    if "too big" in bags:
        monkeypatch.setattr(sync, "READ_AHEAD_BYTES", 1)
    paths = [bag(start, bad) for start, bad in {"in order": ((0, [1]), (20, [1, 6])), "later first": ((20, [1, 6]), (0, [1])),
                                                "at once": ((0, [1]), (0.03, [6]))}.get(bags, ((0, [1, 6]),))]
    bad = {"in order": 3, "later first": 3}.get(bags, 2)
    views = views_of(concatenate_bags(paths, mode="index") if len(paths) > 1 else BagFrame(paths[0]), BOTH)
    said = []
    for engine in ("eager", "streaming"):
        caplog.clear()
        counts = {}
        token = DECODE_FAILURES.set(counts)
        try:
            df = pl.concat(iter_synchronize(views, anchor="/a", engine=engine, chunk_size=2))
        finally:
            DECODE_FAILURES.reset(token)
        assert df["b__x"].is_nan().sum() == bad and sum(n for n, _ in counts.values()) == bad, (engine, counts)
        said.append(sorted(caplog.messages))
        assert len([m for m in caplog.messages if "CDR parse error" in m]) == len(paths), caplog.messages
    assert said[0] == said[1]
    if len(paths) == 1:
        monkeypatch.setattr(sync, "LARGE_TOPIC_THRESHOLD", 1)
        answer = tools.call("sync_topics", {"bag": str(paths[0]), "topics": BOTH, "anchor": "/a"})
        assert answer["decode_failures"]["t/msg/B"]["messages"] == bad


@pytest.mark.parametrize("topics", [BOTH, BOTH[::-1]])
@pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
@pytest.mark.parametrize("stops", ["at the end", "early", "with an error"])
def test_how_many_did_not_decode_is_said_when_a_read_stops_early(tmp_path, caplog, monkeypatch, topics, method, stops):
    """Would catch: "3 messages failed to decode" left out where a topic goes on after the anchor's last message,
    or after an error, whose traceback keeps the reads open."""
    from resurrector.core import sync

    monkeypatch.setattr(sync, "SCHEMA_ROWS", 4)
    monkeypatch.setattr(sync, "_MIN_READ_CHUNK", 2)
    bag = write_bytes(tmp_path / "x.mcap", {
        "/a": ("t/msg/A", "float64 a\n", [(t, bytes(2 if k in (1, 2, 3) else 8)) for k, t in enumerate(every(0.1, 0, 1))]),
        "/b": ("t/msg/B", "float64 x\n", [(t, bytes(2 if k in (1, 2, 3) else 8)) for k, t in enumerate(every(0.1, 0.01, 3))])})
    rows = iter_synchronize(views_of(BagFrame(bag), topics), method, anchor="/a", engine="streaming", chunk_size=6)
    if stops == "with an error":
        rows_of = sync._row_chunks

        def fails(*args):
            yield next(rows_of(*args))
            raise OSError("the drive is gone")

        monkeypatch.setattr(sync, "_row_chunks", fails)
        with pytest.raises(OSError):
            list(rows)
    else:
        next(rows)
        rows.close() if stops == "early" else list(rows)
    assert sorted(m.split(" (the first")[0] for m in caplog.messages if "failed to decode" in m) == [
        f"3 messages of type 't/msg/{x}' failed to decode" for x in "AB"]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("anchor_at", [None, 10])
def test_how_many_did_not_decode_is_said_when_there_are_no_rows(tmp_path, caplog, engine, anchor_at):
    """Would catch: "3 messages failed to decode" left out where the anchor has no messages."""
    bag = write_bytes(tmp_path / "x.mcap", {
        "/a": ("t/msg/A", "float64 a\n", [] if anchor_at is None else [(anchor_at, bytes(8))]),
        "/b": ("t/msg/B", "float64 x\n", [(t, bytes(2 if k in (1, 2, 3) else 8)) for k, t in enumerate(every(0.1, 0, 1))])})
    assert BagFrame(bag).time_slice(0, 2).sync(BOTH, anchor="/a", engine=engine).height == 0
    assert [m.split(" (the first")[0] for m in caplog.messages if "failed to decode" in m] == ["3 messages of type 't/msg/B' failed to decode"]


@pytest.mark.parametrize("anchor", ["/a", None])
def test_one_message_of_each_topic_is_too_few_of_the_other_one(tmp_path, caplog, anchor):
    """Would catch: the anchor called too short to interpolate, by one engine and only when it is picked."""
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars([0]), "/b": scalars([0.5])}))
    for engine in ("eager", "streaming"):
        caplog.clear()
        assert bf.sync(BOTH, "interpolate", anchor=anchor, engine=engine).height == 1
        assert caplog.messages == [
            "/b has one message in this range, too few to interpolate: only a row at that exact time can have a value."], engine


def test_joined_bags_are_read_no_more_than_the_rows_need(tmp_path, monkeypatch):
    """Would catch: every bag read again for each one that starts earlier, or for two rows at one time."""
    read = []
    was = concatenated.ConcatenatedTopicView._read

    def note(self, i, *a, **k):
        if self._topic == "/b":
            read.append(self._numbers[i])
        return was(self, i, *a, **k)

    monkeypatch.setattr(concatenated.ConcatenatedTopicView, "_read", note)

    def bags_read(*bags):
        both = joined(tmp_path, "index", **{str(i): bag for i, bag in enumerate(bags)})
        read.clear()
        synchronize(views_of(both, BOTH), anchor="/a", engine="streaming")
        return read

    twice = {"/a": [0, 0, 1, 1], "/b": [0, 0, 1, 1]}
    # Once for their columns. Then, for the rows of each bag, from the bag
    # with the last message before them to the first message after them.
    assert bags_read(at(30), at(20), at(10), twice) == [0, 1, 2, 3, *(1, 0), *(2, 1, 0), *(3, 2, 1), *(3, 2)]
    assert bags_read(twice, at(10), at(20)) == [0, 1, 2]
    assert bags_read({"/a": [10, 11], "/b": [10, 11]}, twice) == [0, 1, 0, *(1, 0)]


def test_the_rows_that_an_action_is_checked_in_come_by_their_times(tmp_path):
    """Would catch: the first action taken at 20.1 s, for joined bags of which the second has one at 3.1 s."""
    from resurrector.core.rows_taken import EpisodeRows, Rows

    both = joined(tmp_path, "index", y={"/a": every(0.5, 20, 30), "/b": [20.1, 24.1]}, x={"/a": every(0.5, 0, 10), "/b": [3.1, 8.1]})
    start = both["/a"].to_polars()["timestamp_ns"].min()
    for method, tolerance, first, last in ("nearest", 200, 3.1, 24.1), ("sample_and_hold", None, 3.1, 24.1), ("nearest", 50, None, None):
        found = EpisodeRows(Rows("rlds", 1.0, method, tolerance, "/a"), both, BOTH, ["/b"]).taken("/b")
        assert (found and tuple((t - start) / 1e9 for t in found)) == (first and (first, last)), (method, tolerance)


def test_what_gets_the_data_left_out_is_of_the_bag_that_has_it(tmp_path, caplog):
    """Would catch: iter_messages() named for pictures that export-frames writes, because the first bag has a number there."""
    from resurrector.core.export import Exporter
    from tests.fixtures.ros2_definitions import DEFINITIONS

    kind = "sensor_msgs/msg/CompressedImage"
    paths = [write(tmp_path / "0.mcap", {"/x": scalars([0, 1])}), write(tmp_path / "1.mcap", {"/x": (kind, DEFINITIONS[kind], [
        (t, {"header": {"stamp": {"sec": 0, "nanosec": 0}, "frame_id": ""}, "format": "png", "data": bytes(9)}) for t in (2, 3)])})]
    Exporter().export(concatenate_bags(paths), ["/x"], "hdf5", tmp_path / "x")
    assert len(caplog.messages) == 1 and f"export-frames {paths[1]} -t /x" in caplog.messages[0], caplog.messages


@pytest.mark.parametrize("latched", [(), (0,), (1,), (0, 1)])
def test_a_topic_that_one_part_calls_latched_holds(tmp_path, caplog, latched):
    """Would catch: a warning of an old value for a topic whose messages do hold, because the other part's writer didn't say so."""
    s, paths = 1_000_000_000, []
    for i in range(2):
        paths.append(tmp_path / f"{i}.mcap")
        a = range(20 * i + 10, 20 * i + 30) if i == 0 else range(30, 90)
        mcap_bytes.write(paths[i], [[("/a", n * s // 10) for n in a] + [("/b", (2 * i + 1) * s)]], latched=("/b",) if i in latched else ())
    concatenate_bags(paths).sync(BOTH, "sample_and_hold", anchor="/a")
    assert [m.split(" of /b")[0] for m in caplog.messages] == ([] if latched else ["59 rows are after the last message"])


def test_a_latched_topic_of_the_first_part_holds(tmp_path, caplog):
    """Would catch: "20 rows are after the last message of /tf_static" for joined bags."""
    bags = [write(tmp_path / f"{i}.mcap", {"/a": scalars(every(0.1, 2 * i, 2 * i + 2)), **({} if i else {"/tf_static": scalars([0])})})
            for i in range(2)]
    df = synchronize(views_of(concatenate_bags(bags), ["/a", "/tf_static"]), "sample_and_hold", anchor="/a")
    assert (df["tf_static__data"] == 0).all() and caplog.messages == []


def test_a_view_is_read_until_it_is_past_the_last_row(tmp_path):
    """Would catch: a sync that reads a large topic to its end for a short anchor, or never returns from a live one."""
    bf = BagFrame(write(tmp_path / "x.mcap", {"/a": scalars(every(0.1, 0, 1)), "/b": scalars(every(0.1, 0, 60))}))
    read = []

    class Live:
        name, message_count = "/b", 2_000_000

        def iter_chunks(self, chunk_size):
            df = bf["/b"].to_polars()
            while len(read) < 5:
                read.append(len(read))
                yield df.with_columns(pl.col("timestamp_ns") + read[-1] * 60_000_000_000)
            raise AssertionError("it never ends")

    from resurrector.core import sync

    with pytest.MonkeyPatch.context() as m:
        m.setattr(sync, "SCHEMA_ROWS", 100)
        assert synchronize({"/a": bf["/a"], "/b": Live()}, anchor="/a")["b__data"].is_not_nan().all()
    assert read == [0]


def test_a_lower_rate_starts_again_only_where_the_time_goes_back():
    """Would catch: the first row of the second bag lost, or a grid for each of two rows a few ms out of order."""
    def at_1_hz(*seconds):
        chunks = [pl.DataFrame({"timestamp_ns": [round(t * 1e9) for t in part]}) for part in seconds]
        return [t / 1e9 for c in iter_downsample_temporal(chunks, 1) for t in c["timestamp_ns"]]

    assert at_1_hz([10, 11, 12], [0, 1, 2]) == at_1_hz([10, 11, 12, 0, 1, 2]) == [10, 11, 12, 0, 1, 2]
    assert at_1_hz([0, 0.4, 0.396, 0.8, 1.3, 1.296, 2]) == at_1_hz([0, 0.4], [0.396, 0.8, 1.3], [1.296, 2]) == [0, 0.8, 2]


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize("order", ["later first", "in order"])
def test_a_lower_rate_of_joined_bags_in_any_order(tmp_path, sync, order):
    """Would catch: a grid that runs on from the later bag, which the earlier one's rows are all before."""
    from resurrector.core.export import Exporter

    bags = JOINED[order]
    Exporter().export(joined(tmp_path, "index", **bags), BOTH, output_dir=str(tmp_path / "x"), sync=sync, downsample_hz=2)
    df = pl.read_parquet(tmp_path / "x" / ("synced.parquet" if sync else "a.parquet"))
    at = ((df["timestamp_ns"] - df["timestamp_ns"].min()) / 1e9).round(3).to_list()
    # In order it is one grid, on which 1.9 s is the nearest row to 2 s.
    assert sorted(at) == [0, 0.5, 1, 1.5, *([1.9] if order == "in order" else []), 10, 10.5, 11, 11.5]
