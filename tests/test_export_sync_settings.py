"""An export takes the method, tolerance and anchor of ``bf.sync``.

Each table here is compared with what ``bf.sync`` gives for the same
settings: over the dashboard's route, ``bf.export``, the CLI, the agent's
tool, every format, both kinds of split and a dataset version.
"""

from __future__ import annotations

import json
import struct
import sys
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from fastapi.testclient import TestClient
from mcap.writer import Writer
from typer.testing import CliRunner

from resurrector.agent import tools
from resurrector.cli.main import app as cli
from resurrector.core.bag_frame import BagFrame
from resurrector.core.dataset import BagRef, DatasetManager, SyncConfig
from resurrector.core.exceptions import EmptyExportError, LargeTopicError, TopicNotFoundError
from resurrector.core.export import _module_installed
from resurrector.dashboard.api import app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.rlds import fake_tensorflow, read_rlds

T0 = 1_700_000_000_000_000_000
TOPICS = ["/fast", "/slow"]


def _bag(path, slow=5, fast=100, odd=False):
    """The value is the time in ms. /fast: every 10 ms for 1 s. /slow: at 3,
    103, ... ms. /silent never has a message. /odd, on request, has a type
    without a definition."""
    with open(path, "wb") as f:
        w = Writer(f)
        w.start()
        schema = w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data")
        ids = {t: w.register_channel(t, "cdr", schema) for t in (*TOPICS, "/silent")}
        for topic, at in (("/fast", range(0, 10 * fast, 10)), ("/slow", range(3, 100 * slow, 100))):
            for ms in at:
                t = T0 + ms * 10**6
                w.add_message(ids[topic], t, struct.pack("<4sd", b"\0\1\0\0", ms), t)
        if odd:
            channel = w.register_channel("/odd", "cdr", w.register_schema("weird_msgs/msg/Odd", "", b""))
            w.add_message(channel, T0, b"\0\1\0\0abcd", T0)
        w.finish()
    return path


@pytest.fixture
def bag(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    return _bag(tmp_path / "run.mcap")


def _indexed(bag):
    index = BagIndex()
    try:
        return index_bag(index, scan_path(bag)[0])[0]
    finally:
        index.close()


@pytest.fixture
def client(bag):
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def export(bag, client, tmp_path):
    """POST /api/bags/{id}/export of the two topics, synced."""
    number = _indexed(bag)

    def post(out, **settings):
        return client.post(f"/api/bags/{number}/export", params={
            "topics": ",".join(TOPICS), "sync": True, "output_dir": str(tmp_path / out), **settings})
    return post


# What each setting changes at 40 ms, between /slow's 3 and 103, and the rows.
SETTINGS = {
    "nothing set": ({}, 3, 100),
    "nearest": ({"method": "nearest"}, 3, 100),
    "interpolate": ({"method": "interpolate"}, 40, 100),
    "sample and hold": ({"method": "sample_and_hold"}, 3, 100),
    "a tolerance that drops the match": ({"tolerance_ms": 20}, None, 100),
    "the same, holding": ({"method": "sample_and_hold", "tolerance_ms": 20}, None, 100),
    "no tolerance at all": ({"tolerance_ms": 0}, None, 100),
    "an anchor": ({"anchor": "/slow"}, None, 5),
    "all three": ({"method": "sample_and_hold", "tolerance_ms": 2, "anchor": "/slow"}, None, 5),
}


@pytest.mark.parametrize("settings, at_40_ms, rows", SETTINGS.values(), ids=SETTINGS)
def test_the_exported_table_is_the_one_sync_gives(bag, export, tmp_path, settings, at_40_ms, rows):
    """Would catch: a tolerance or an anchor set in the export dialog, and the default table in the file."""
    asked = {f"sync_{name}": value for name, value in settings.items()}
    r = export("route", **asked)
    assert r.status_code == 200, r.text
    table = pl.read_parquet(tmp_path / "route" / "synced.parquet")
    BagFrame(bag).export(TOPICS, output=str(tmp_path / "python"), sync=True, **asked)
    synced = BagFrame(bag).sync(TOPICS, **settings)
    assert table.equals(synced) and table.equals(pl.read_parquet(tmp_path / "python" / "synced.parquet"))
    assert table.height == rows
    if rows == 100:
        value = table["slow__data"][4]
        assert value == pytest.approx(at_40_ms) if at_40_ms is not None else value is None or np.isnan(value)


def _run(*args, said=""):
    r = CliRunner().invoke(cli, [str(a) for a in args])
    assert r.exit_code == 0 and said in r.stderr, r.output
    return r


@pytest.mark.parametrize("settings", [s for s, *_ in SETTINGS.values()], ids=SETTINGS)
def test_the_cli_and_the_agent_give_it_too(bag, tmp_path, monkeypatch, settings):
    """Would catch: --sync that always takes 50 ms and the fastest topic."""
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    settings = {"method": "nearest", **settings}
    want = BagFrame(bag).sync(TOPICS, **settings)
    asked = {"sync" if k == "method" else f"sync_{k}": v for k, v in settings.items()}
    flags = [x for k, v in asked.items() for x in (f"--{k.replace('_', '-')}", v)]
    topics = [x for t in TOPICS for x in ("-t", t)]

    _run("export", bag, *topics, *flags, "-o", tmp_path / "cli")
    said = tools.call("export", {"bag": str(bag), "topics": TOPICS, "sync": settings})
    assert "error" not in said, said
    _run("dataset", "create", "ds")
    _run("dataset", "add-version", "ds", "1", "-b", bag, *topics, *flags)
    _run("dataset", "export", "ds", "1", "-o", tmp_path / "ds")
    for folder in (tmp_path / "cli", Path(said["path"]), tmp_path / "ds"):
        [file] = folder.rglob("synced.parquet")
        assert pl.read_parquet(file).equals(want), file


@pytest.mark.parametrize("asked, why", [
    ({"sync": "closest"}, "closest"),
    ({"sync": "nearest", "sync_tolerance_ms": -1}, "sync_tolerance_ms must be a number, 0 or more"),
    ({"sync": "nearest", "sync_anchor": "/silent"}, "The anchor /silent isn't one of the synced topics: /fast, /slow"),
    ({"preset": "training-tabular", "sync_anchor": "/silent"}, "The anchor /silent isn't one of the synced topics"),
    ({"sync": "nearest", "sync_anchor": "/nope"}, "/nope"),
])
def test_a_wrong_setting_stops_the_cli_and_the_agent(bag, tmp_path, monkeypatch, asked, why):
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    flags = [str(x) for k, v in asked.items() for x in (f"--{k.replace('_', '-')}", v)]
    r = CliRunner().invoke(cli, ["export", str(bag), "-t", "/fast", "-t", "/slow", *flags, "-o", str(tmp_path / "cli")])
    assert r.exit_code != 0 and why in " ".join(r.stderr.split()), r.output
    names = {"sync": "method", "sync_tolerance_ms": "tolerance_ms", "sync_anchor": "anchor"}
    said = tools.call("export", {"bag": str(bag), "topics": TOPICS, "preset": asked.get("preset"),
                                 "sync": {names[k]: v for k, v in asked.items() if k in names}})
    error = said["error"]
    assert why.replace("sync_tolerance", "tolerance") in error["message"], error
    assert error["code"] == ("not_found" if why == "/nope" else "invalid_arguments")
    assert not (tmp_path / "cli").exists() and not [*tmp_path.glob("agent/*")]


def test_the_agents_sync_object(bag, tmp_path, monkeypatch):
    """Would catch: a misspelled setting left out without a word, and {} read as "no sync"."""
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))

    def export(**asked):
        return tools.call("export", {"bag": str(bag), "topics": TOPICS, **asked})
    want = BagFrame(bag).sync(TOPICS)
    for sync in ({}, {"method": None, "anchor": None}):
        [file] = Path(export(sync=sync)["path"]).rglob("synced.parquet")
        assert pl.read_parquet(file).equals(want)
    assert not [*Path(export(sync=None)["path"]).rglob("synced.parquet")]
    # A preset's own sync takes them too: every /slow is 3 ms from the nearest /fast.
    for sync, matched in ((None, True), ({"tolerance_ms": 2}, False)):
        [file] = Path(export(preset="training-tabular", sync=sync)["path"]).rglob("synced.parquet")
        assert (pl.read_parquet(file)["slow__data"].drop_nans().len() > 0) is matched
    for wrong in ({"tolerance": 20}, {"sync_anchor": "/slow"}):
        error = export(sync=wrong)["error"]
        assert error["code"] == "invalid_arguments" and f"sync has no '{next(iter(wrong))}'" in error["message"]
        assert "tolerance_ms" in error["hint"] and "anchor" in error["hint"]
    assert export(sync="nearest")["error"]["code"] == "invalid_arguments"


def test_the_cli_names_a_setting_without_a_sync(bag, tmp_path, caplog):
    out = ["--sync-tolerance-ms", 5, "--sync-anchor", "/slow"]
    _run("export", bag, *out, "-t", "/fast", "-t", "/slow", "-o", tmp_path / "x")
    assert "sync_tolerance_ms only applies with sync; sync_anchor only applies with sync." in caplog.text
    _run("dataset", "create", "ds")
    _run("dataset", "add-version", "ds", "1", "-b", bag, *out,
         said="Not used: --sync-tolerance-ms only applies with --sync; --sync-anchor only applies with --sync.")


@pytest.mark.parametrize("format", ["csv", "hdf5", "numpy", "zarr", "rlds"])
def test_every_format_that_aligns_takes_them(bag, export, tmp_path, monkeypatch, format):
    if format == "rlds" and not _module_installed("tensorflow"):
        monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
    if format == "zarr":
        pytest.importorskip("zarr")
    r = export("out", format=format, sync_method="sample_and_hold", sync_tolerance_ms=2, sync_anchor="/slow")
    assert r.status_code == 200, r.text
    out = tmp_path / "out"
    if format == "csv":
        fast = pl.read_csv(out / "synced.csv")["fast__data"].cast(pl.Float64).fill_null(np.nan)
    elif format == "hdf5":
        import h5py
        with h5py.File(out / "synced.h5") as f:
            fast = f["synced/fast__data"][:]
    elif format == "numpy":
        fast = np.load(out / "synced.npz")["fast__data"]
    elif format == "zarr":
        import zarr
        fast = zarr.open(str(out / "synced.zarr"), mode="r")["fast__data"][:]
    else:
        [episode] = read_rlds(out)
        fast = next(v for name, v in episode["steps"].items() if "fast__data" in name)
    assert len(fast) == 5 and np.isnan(np.asarray(fast, float)).all()   # /fast is 3 ms before each


@pytest.mark.parametrize("settings, why", [
    ({"sync_tolerance_ms": -1}, "sync_tolerance_ms must be a number, 0 or more, got -1.0"),
    ({"sync_tolerance_ms": "nan"}, "sync_tolerance_ms must be a number"),
    ({"sync_tolerance_ms": -1, "sync": False}, "sync_tolerance_ms must be a number"),
    ({"sync_anchor": "/silent"}, "The anchor /silent isn't one of the synced topics: /fast, /slow."),
    ({"sync_anchor": "/nope"}, "/nope"),
    ({"sync_anchor": "/silent", "topics": "/fast,/slow,/silent"}, "'/silent' has none in the exported range"),
])
def test_a_setting_that_cannot_be_used_is_a_400_that_says_why(export, tmp_path, settings, why):
    """Would catch: "Something went wrong" for another anchor, and an error
    that says /fast and /slow have no messages when only the anchor hasn't."""
    r = export("out", **settings)
    assert r.status_code == 400 and why in r.json()["detail"], r.text
    assert "'/fast'" not in r.json()["detail"]
    assert not (tmp_path / "out").exists()


def test_settings_that_do_nothing_are_named(export, tmp_path):
    """Would catch: a tolerance sent without sync, and an export that doesn't say it wasn't used."""
    notes = " ".join(export("a", sync=False, sync_tolerance_ms=5, sync_anchor="/slow").json()["notes"])
    assert "sync_tolerance_ms only applies with sync" in notes
    assert "sync_anchor only applies with sync" in notes and "sync_method" not in notes
    notes = " ".join(export("b", topics="/slow", sync_anchor="/fast").json()["notes"])
    assert "sync needs two topics or more" in notes


@pytest.mark.parametrize("strategy", ["time", "random"])
def test_a_split_takes_them(bag, tmp_path, strategy):
    """Would catch: a split export that aligns with the default settings."""
    def rows(out, **settings):
        BagFrame(bag).export(TOPICS, output=str(tmp_path / out), sync=True, sync_method="sample_and_hold",
                             split={"train": 0.5, "val": 0.5}, split_strategy=strategy, **settings)
        return pl.concat(pl.read_parquet(f) for f in (tmp_path / out).rglob("synced.parquet")).sort("timestamp_ns")

    anchored = rows("anchor", sync_anchor="/slow")
    assert anchored["slow__data"].to_list() == [3, 103, 203, 303, 403]
    assert anchored["fast__data"].to_list() == [0, 100, 200, 300, 400]
    assert rows("tolerance", sync_anchor="/slow", sync_tolerance_ms=2)["fast__data"].is_nan().all()  # they are 3 ms away
    with pytest.raises(ValueError, match="The anchor /silent isn't one of the synced topics"):
        rows("wrong", sync_anchor="/silent")
    assert not (tmp_path / "wrong").exists()


def _left_out(out):
    return {(s.get("split") or s.get("bag"), s["topic"]): s["reason"]
            for s in json.loads((out / ".resurrector-export.json").read_text())["skipped_topics"]}


def test_a_part_without_the_anchor_says_so(bag, tmp_path, monkeypatch):
    """Would catch: /fast named as a topic without messages in a split or a
    bag where only the anchor has none."""
    synced = {"sync": True, "sync_anchor": "/slow"}
    out = BagFrame(bag).export(TOPICS, output=str(tmp_path / "split"), split={"train": 0.5, "val": 0.5}, **synced)
    want = {"/fast": "no messages on the anchor /slow", "/slow": "no messages"}
    assert _left_out(out) == {("val", t): why for t, why in want.items()}
    with pytest.raises(EmptyExportError, match="'/slow' has none"):
        BagFrame(bag).time_slice(0.5, 0.9).export(TOPICS, output=str(tmp_path / "none"), split={"a": 0.5, "b": 0.5}, **synced)

    if not _module_installed("tensorflow"):
        monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
    silent = _bag(tmp_path / "silent.mcap", slow=0)
    mgr = DatasetManager(tmp_path / "datasets.db")
    try:
        mgr.create("ds")
        for format in ("parquet", "rlds"):
            for version, bags in ((format, [bag, silent]), (f"{format}-none", [silent, silent])):
                mgr.create_version("ds", version, [BagRef(path=str(b)) for b in bags], topics=TOPICS,
                                   sync_config=SyncConfig(anchor="/slow"), export_format=format)
            out = mgr.export_version("ds", format, tmp_path / "ds")
            assert _left_out(out) == {("silent.mcap", t): why for t, why in want.items()}
            with pytest.raises(EmptyExportError, match="'/slow' has none"):
                mgr.export_version("ds", f"{format}-none", tmp_path / "ds")
    finally:
        mgr.close()


ODD = "The anchor /odd can't be decoded (weird_msgs/msg/Odd: "


@pytest.mark.parametrize("skip", [False, True], ids=["", "skip_undecodable"])
@pytest.mark.parametrize("topics", [[*TOPICS, "/odd"], ["/fast", "/odd"], TOPICS], ids=lambda t: " ".join(t))
def test_an_anchor_that_cannot_be_decoded_is_named(tmp_path, client, monkeypatch, topics, skip):
    """Would catch: "none of the selected topics can be decoded" for one that
    can't, and advice to leave the anchor out, which gives another table."""
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    monkeypatch.setenv("COLUMNS", "300")
    bag = _bag(tmp_path / "odd.mcap", odd=True)
    number, bf = _indexed(bag), BagFrame(bag)
    flags = [x for t in topics for x in ("-t", t)] + ["--sync", "nearest", "--sync-anchor", "/odd"]
    skipping = ["--skip-undecodable"] if skip else []
    said = {}

    def raised(site, call, error=ValueError):
        with pytest.raises(error) as e:
            call()
        said[site] = str(e.value)

    def refused(site, *args):
        r = CliRunner().invoke(cli, [str(a) for a in args])
        assert r.exit_code == 1, r.output
        said[site] = " ".join(r.stderr.split())

    def answered(site, r):
        assert r.status_code == (422 if "/odd" in topics or "export" in site else 400), r.text
        said[site] = json.dumps(r.json(), ensure_ascii=False)

    asked = {"sync": True, "sync_anchor": "/odd", "skip_undecodable": skip}
    raised("bf.export", lambda: bf.export(topics, output=str(tmp_path / "a"), **asked))
    raised("split", lambda: bf.export(topics, output=str(tmp_path / "b"), split={"a": 0.5, "b": 0.5}, **asked))
    answered("route export", client.post(f"/api/bags/{number}/export", params={
        "topics": ",".join(topics), "output_dir": str(tmp_path / "c"), **asked}))
    refused("cli export", "export", bag, *flags, *skipping, "-o", tmp_path / "d")
    r = tools.call("export", {"bag": str(bag), "topics": topics, "sync": {"anchor": "/odd"}, "skip_undecodable": skip})
    said["agent export"] = r["error"]["message"]
    r = tools.call("sync_topics", {"bag": str(bag), "topics": topics, "anchor": "/odd"})
    said["agent sync_topics"] = r["error"]["message"]
    if "/odd" in topics:
        raised("bf.sync", lambda: bf.sync(topics, anchor="/odd"))
        answered("route sync", client.get(f"/api/bags/{number}/sync", params={"topics": ",".join(topics), "anchor": "/odd"}))
    assert {site: text for site, text in said.items() if ODD not in text} == {}

    said.clear()
    mgr = DatasetManager()   # the CLI's
    try:
        mgr.create("ds")

        def dataset():
            mgr.create_version("ds", "1", [BagRef(path=str(bag))], topics=topics, sync_config=SyncConfig(anchor="/odd"))
            mgr.export_version("ds", "1", tmp_path / "e", skip_undecodable=skip)
        raised("dataset", dataset)
    finally:
        mgr.close()
    if "/odd" in topics:
        refused("cli dataset", "dataset", "export", "ds", "1", *skipping, "-o", tmp_path / "f")
        want = ODD
    else:
        refused("cli dataset", "dataset", "add-version", "ds", "2", "-b", bag, *flags)
        want = "and can't be decoded (weird_msgs/msg/Odd: "
    assert {site: text for site, text in said.items() if want not in text} == {}
    assert not [p for name in "abcdef" for p in (tmp_path / name).glob("*")] and not [*tmp_path.glob("agent/*")]


def test_an_undecodable_topic_that_is_not_used_stops_nothing(tmp_path, bag, caplog):
    """Would catch: "none of the selected topics can be decoded" about /fast."""
    odd = _bag(tmp_path / "odd.mcap", odd=True)
    _run("export", odd, "-t", "/fast", "--action-topic", "/odd", "--skip-undecodable", "-o", tmp_path / "a")
    _run("export", odd, "-t", "/fast", "-t", "/slow", "--sync-anchor", "/odd", "-o", tmp_path / "b")
    assert "sync_anchor only applies with sync" in caplog.text
    _run("export", odd, "-t", "/fast", "--sync", "nearest", "--sync-anchor", "/odd", "-o", tmp_path / "c")


def _strict(text):
    """JSON as every other reader takes it: without Infinity and NaN."""
    def refuse(name):
        raise AssertionError(f"{name} in {text[:300]}")
    return json.loads(text, parse_constant=refuse)


def test_an_infinite_tolerance_is_no_limit_in_every_file_and_answer(bag, export, client, tmp_path, monkeypatch):
    """Would catch: Infinity in a file, which only Python reads, null in an
    answer, which is another tolerance, and "infms"."""
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    inf, bf = float("inf"), BagFrame(bag)
    synced = {"sync": True, "sync_tolerance_ms": inf}
    topics = [x for t in TOPICS for x in ("-t", t)]
    split = {"split": {"a": 0.5, "b": 0.5}}
    bf.export(TOPICS, output=str(tmp_path / "out/python"), **synced)
    bf.export(TOPICS, output=str(tmp_path / "out/time"), **synced, **split)
    bf.export(TOPICS, output=str(tmp_path / "out/random"), **synced, **split, split_strategy="random")
    assert export("out/route", sync_tolerance_ms="inf").status_code == 200
    r = _run("export", bag, *topics, "--sync", "nearest", "--sync-tolerance-ms", "inf", "-o", tmp_path / "out/cli", "--json", "-")
    _strict(r.stdout)
    _strict(json.dumps(tools.call("export", {"bag": str(bag), "topics": TOPICS, "sync": {"tolerance_ms": inf}})))
    r = tools.call("sync_topics", {"bag": str(bag), "topics": TOPICS, "tolerance_ms": inf})
    assert _strict(json.dumps(r))["tolerance_ms"] == "no limit"
    number = client.get("/api/bags").json()[0]["id"]
    _strict(client.get(f"/api/bags/{number}/sync", params={"topics": ",".join(TOPICS), "tolerance_ms": "inf"}).text)

    _run("dataset", "create", "ds")
    _run("dataset", "add-version", "ds", "cli", "-b", bag, *topics, "--sync", "nearest", "--sync-tolerance-ms", "inf")
    made = client.post("/api/datasets/ds/versions", json={
        "version": "route", "bag_refs": [{"path": str(bag)}], "topics": TOPICS,
        "sync_config": {"method": "nearest", "tolerance_ms": "no limit"}})
    assert made.status_code == 200, made.text
    mgr = DatasetManager()
    try:
        mgr.create_version("ds", "python", [BagRef(path=str(bag), end_time=inf)], topics=TOPICS,
                           sync_config=SyncConfig(tolerance_ms=inf))
        mgr.create_version("ds", "0.9", [BagRef(path=str(bag))], topics=TOPICS, sync_config=SyncConfig(tolerance_ms=7.5))
        for (stored,) in mgr.conn.execute("SELECT config_json FROM dataset_versions").fetchall():
            _strict(stored)
        # As versions before 0.10.0 stored it.
        mgr.conn.execute("UPDATE dataset_versions SET config_json = replace(config_json, '7.5', 'Infinity') WHERE version = '0.9'")
        for version in ("cli", "route", "python", "0.9"):
            out = mgr.export_version("ds", version, tmp_path / "out")
            readme = (out / "README.md").read_text()
            assert "- **Sync tolerance**: no limit" in readme and "inf" not in readme.lower().replace("information", ""), readme
            assert pl.read_parquet(next(out.rglob("synced.parquet"))).equals(bf.sync(TOPICS, tolerance_ms=inf))
    finally:
        mgr.close()
    for listed in (_strict(_run("dataset", "list", "--json", "-").stdout), _strict(client.get("/api/datasets").text)):
        assert {v["sync"]["tolerance_ms"] for v in listed["datasets"][0]["versions"]} == {"no limit"}
    files = [f for folder in ("out", "agent") for f in (tmp_path / folder).rglob("*") if f.name.endswith(".json")]
    assert len(files) >= 20
    for f in files:
        _strict(f.read_text())


@pytest.mark.parametrize("anchor", [5, "", ["/fast"]])
def test_an_anchor_that_is_not_a_name_is_named(bag, tmp_path, monkeypatch, anchor):
    """Would catch: "topics must be a list of topic names" for a wrong anchor."""
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    bf, why = BagFrame(bag), "The anchor must be the name of a topic, not "
    mgr = DatasetManager(tmp_path / "ds.db")
    mgr.create("ds")
    for call in (
        lambda: bf.export(TOPICS, output=str(tmp_path / "x"), sync=True, sync_anchor=anchor),
        lambda: bf.export(TOPICS, output=str(tmp_path / "x"), sync_anchor=anchor),
        lambda: bf.sync(TOPICS, anchor=anchor),
        lambda: mgr.create_version("ds", "1", [BagRef(path=str(bag))], topics=TOPICS, sync_config=SyncConfig(anchor=anchor)),
    ):
        with pytest.raises(ValueError, match=why):
            call()
    mgr.close()
    error = tools.call("export", {"bag": str(bag), "topics": TOPICS, "sync": {"anchor": anchor}})["error"]
    assert error["code"] == "invalid_arguments" and why in error["message"] and "sync takes method" in error["hint"]


def test_the_agent_calls_an_anchor_without_rows_an_argument(bag, tmp_path, monkeypatch):
    """Would catch: empty_window or export_failed, whose hints are about the
    time range and the disk, for an anchor to choose again."""
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    demo_bag = generate_bag(tmp_path / "demo.mcap", BagConfig(duration_sec=1))
    for asked, why in (
        ({"bag": str(bag), "topics": ["/fast", "/silent"], "sync": {"anchor": "/silent"}}, "'/silent' has none"),
        ({"bag": str(demo_bag), "preset": "training-tabular", "sync": {"anchor": "/camera/rgb"}},
         "The anchor /camera/rgb isn't one of the synced topics"),
    ):
        error = tools.call("export", asked)["error"]
        assert (error["code"], why in error["message"]) == ("invalid_arguments", True), error
        assert "sync takes method" in error["hint"]


def test_a_preset_leaves_topics_it_does_not_take_alone(tmp_path, bag, monkeypatch):
    """Would catch: camera-only refused because of a topic that has no pictures."""
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    odd = _bag(tmp_path / "odd.mcap", odd=True)
    error = tools.call("export", {"bag": str(odd), "preset": "camera-only"})["error"]
    assert error["code"] == "invalid_arguments" and "exports image topics, and odd.mcap has none" in error["message"]


def test_an_anchor_stops_only_an_export_that_uses_it(bag, tmp_path):
    """Would catch: LeRobot, which has a grid of its own, refused for its
    anchor, and a misspelled one taken where it does nothing."""
    from resurrector.core.export import check_anchor

    bf = BagFrame(bag)
    for format, topics, sync in (("lerobot", TOPICS, True), ("csv", ["/fast"], True), ("csv", TOPICS, False)):
        check_anchor(bf, "/silent", topics, format, sync)
        with pytest.raises(TopicNotFoundError, match="/typo"):
            bf.export(topics, format=format, output=str(tmp_path / "x"), sync=sync, sync_anchor="/typo")
    with pytest.raises(ValueError, match="isn't one of the synced topics"):
        check_anchor(bf, "/silent", TOPICS, "csv", True)
    assert not (tmp_path / "x").exists()


@pytest.mark.parametrize("split", [{}, {"split": {"a": 0.5, "b": 0.5}}], ids=["whole", "split"])
def test_the_numpy_limit_counts_the_rows_of_the_anchor(bag, tmp_path, monkeypatch, split):
    """Would catch: a table of 5 rows refused for the 100 messages of /fast."""
    monkeypatch.setattr("resurrector.core.export.NUMPY_HARD_CAP", 20)
    asked = {"format": "numpy", "sync": True, **split}
    BagFrame(bag).export(TOPICS, output=str(tmp_path / "slow"), sync_anchor="/slow", **asked)
    for name, anchor in (("fast", "/fast"), ("auto", None)):
        with pytest.raises(LargeTopicError, match="/fast"):
            BagFrame(bag).export(TOPICS, output=str(tmp_path / name), sync_anchor=anchor, **asked)
        assert not (tmp_path / name).exists()


@pytest.mark.parametrize("split", [{}, {"split": {"a": 0.5, "b": 0.5}},
                                   {"split": {"a": 0.5, "b": 0.5}, "split_strategy": "random"}],
                         ids=["whole", "time", "random"])
def test_the_folder_lists_the_sync_settings(bag, tmp_path, split):
    """Would catch: a folder that doesn't say which anchor and tolerance its rows are of."""
    def export(**settings):
        return BagFrame(bag).export(TOPICS, output=str(tmp_path / "x"), sync=True, **split, **settings)
    for settings in (["nearest", 20, "/fast"], ["interpolate", None, "/slow"], ["nearest", "no limit", None]):
        method, tolerance, anchor = settings
        out = export(sync_method=method, sync_tolerance_ms=float("inf") if tolerance == "no limit" else tolerance, sync_anchor=anchor)
        assert json.loads((out / ".resurrector-export.json").read_text())["settings"]["sync"][1:4] == settings


@pytest.mark.parametrize("split", [{}, {"split": {"a": 0.5, "b": 0.5}},
                                   {"split": {"a": 0.5, "b": 0.5}, "split_strategy": "random"}],
                         ids=["whole", "time", "random"])
def test_an_export_without_a_row_names_what_has_none(bag, tmp_path, split):
    """Would catch: /fast said to have no messages where only the anchor has
    none, and the anchor blamed where nothing has any."""
    def error(bf, topics):
        with pytest.raises(EmptyExportError) as e:
            bf.export(topics, output=str(tmp_path / "x"), sync=True, sync_anchor="/silent", **split)
        return e.value
    only = error(BagFrame(bag), ["/fast", "/silent"])
    assert only.anchor == "/silent" and "'/silent' has none" in str(only)
    every = error(BagFrame(_bag(tmp_path / "none.mcap", slow=0, fast=0)), ["/slow", "/silent"])
    assert every.anchor is None and "/slow" in str(every)
