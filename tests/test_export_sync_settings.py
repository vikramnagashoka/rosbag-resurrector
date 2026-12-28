"""An export takes the method, tolerance and anchor of ``bf.sync``.

Each table here is compared with what ``bf.sync`` gives for the same
settings: over the dashboard's route, ``bf.export``, the CLI, the agent's
tool, every format, both kinds of split and a dataset version.
"""

from __future__ import annotations

import json
import struct
import sys
from contextlib import closing
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from fastapi.testclient import TestClient
from mcap.writer import Writer
from mcap_ros2._dynamic import serialize_dynamic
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
from tests.fixtures.known_values_bag import _IMAGE
from tests.fixtures.rlds import fake_tensorflow, read_rlds

T0 = 1_700_000_000_000_000_000
TOPICS = ["/fast", "/slow"]


def _bag(path, slow=5, fast=100, odd=False, camera=False):
    """The value is the time in ms. /fast: every 10 ms for 1 s. /slow: at 3,
    103, ... ms. /silent never has a message. /odd, on request, has a type
    without a definition, and /cam three pictures."""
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
        if camera:
            name = "sensor_msgs/msg/CompressedImage"
            encode = serialize_dynamic(name, _IMAGE)[name]
            channel = w.register_channel("/cam", "cdr", w.register_schema(name, "ros2msg", _IMAGE.encode()))
            for i in range(3):
                t, header = T0 + i * 10**8, {"stamp": {"sec": 0, "nanosec": 0}, "frame_id": "c"}
                w.add_message(channel, t, encode({"header": header, "format": "png", "data": b"\x89PNG"}), t)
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
    ({"sync": "nearest", "sync_tolerance_ms": -1}, "must be a number, 0 or more, or"),
    ({"sync": "nearest", "sync_anchor": "/silent"}, "The anchor /silent isn't one of the synced topics: /fast, /slow"),
    ({"preset": "training-tabular", "sync_anchor": "/silent"}, "The anchor /silent isn't one of the synced topics"),
    ({"sync": "nearest", "sync_anchor": "/nope"}, "/nope"),
])
def test_a_wrong_setting_stops_the_cli_and_the_agent(bag, tmp_path, monkeypatch, asked, why):
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    flags = [str(x) for k, v in asked.items() for x in (f"--{k.replace('_', '-')}", v)]
    r = CliRunner().invoke(cli, ["export", str(bag), "-t", "/fast", "-t", "/slow", *flags, "-o", str(tmp_path / "cli")])
    assert r.exit_code != 0 and why in " ".join(r.stderr.replace("│", " ").split()), r.output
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
    assert "--sync-tolerance-ms only applies with --sync; --sync-anchor only applies with --sync." in caplog.text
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
    ({"sync_tolerance_ms": -1}, 'sync_tolerance_ms must be a number, 0 or more, or "no limit", got \'-1\''),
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
            def version(name, *bags):
                mgr.create_version("ds", name, [BagRef(path=str(b)) for b in bags], topics=TOPICS,
                                   sync_config=SyncConfig(anchor="/slow"), export_format=format)
            version(format, bag, silent)
            out = mgr.export_version("ds", format, tmp_path / "ds")
            assert _left_out(out) == {("silent.mcap", t): why for t, why in want.items()}
            # Without a row in any bag its export could only fail.
            with pytest.raises(EmptyExportError, match="'/slow' has none.*the version wasn't made"):
                version(f"{format}-none", silent, silent)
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
        said[site] = " ".join(r.stderr.replace("│", " ").split())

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
    assert "--sync-anchor only applies with --sync" in caplog.text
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


def test_a_preset_leaves_topics_it_does_not_take_alone(tmp_path, monkeypatch, client):
    """Would catch: camera-only refused at any site because of a topic that
    has no pictures, or a question about it, and /cam refused with it."""
    import asyncio

    pytest.importorskip("mcp")
    from mcp.client import Client

    from resurrector.agent.server import build_server

    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    odd = _bag(tmp_path / "odd.mcap", odd=True, camera=True)
    out = Path(tools.call("export", {"bag": str(odd), "preset": "camera-only"})["path"])
    assert [f.name for f in out.glob("*.h5")] == ["cam.h5"]
    _run("export", odd, "--preset", "camera-only", "-o", tmp_path / "cli")
    assert [f.name for f in (tmp_path / "cli").glob("*.h5")] == ["cam.h5"]

    asked = []

    async def question(_ctx, params):
        asked.append(params.message)
        raise AssertionError(params.message)

    async def over_mcp(**args):
        async with Client(build_server(str(tmp_path / "mcp")), mode="legacy", elicitation_callback=question) as c:
            return await c.call_tool("export", {"bag": str(odd), **args})
    r = asyncio.run(over_mcp(preset="camera-only"))
    assert not r.is_error and [f.name for f in Path(r.structured_content["path"]).glob("*.h5")] == ["cam.h5"], r
    assert asked == []
    asyncio.run(over_mcp())   # every topic, so /odd too
    assert len(asked) == 1 and "/odd" in asked[0]

    none = _bag(tmp_path / "none.mcap", odd=True)
    error = tools.call("export", {"bag": str(none), "preset": "camera-only"})["error"]
    assert error["code"] == "invalid_arguments" and "exports image topics, and none.mcap has none" in error["message"]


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
    for asked, used in ((["nearest", 20, "/fast"], ["nearest", 20, "/fast"]), (["interpolate", None, "/slow"], ["interpolate", "no limit", "/slow"]),
                        (["nearest", "no limit", None], ["nearest", "no limit", None]), (["nearest", None, None], ["nearest", 50, None])):
        out = export(**dict(zip(("sync_method", "sync_tolerance_ms", "sync_anchor"), asked)))
        listing = json.loads((out / ".resurrector-export.json").read_text())
        assert listing["settings"]["sync"][1:4] == used
        # The same with the anchor that was picked: /fast has the most messages.
        assert listing["sync"] == {"method": used[0], "tolerance_ms": used[1], "anchor": used[2] or "/fast"}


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


# What each way to give a tolerance means, and what no site takes. "no limit"
# is what every file and answer says for an infinite one.
LIMITS = {20: 20, "20": 20, "2e1": 20, 0: 0, "no limit": "no limit", " No Limit ": "no limit", "inf": "no limit",
          "Infinity": "no limit", float("inf"): "no limit"}
NO_LIMITS = [-1, "-1", "fast", "2O", float("nan"), "nan", ""]


@pytest.fixture
def sites(bag, client, tmp_path, monkeypatch):
    """``{site: call(sync settings) -> (error, answer)}`` for each place that
    takes the settings of a sync, by the names ``bf.sync`` has for them."""
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    monkeypatch.setenv("COLUMNS", "300")
    number, bf, made = _indexed(bag), BagFrame(bag), iter(range(10**6))
    topics = [x for t in TOPICS for x in ("-t", t)]

    def named(settings):
        return {k if k.startswith("sync") else f"sync_{k}": v for k, v in settings.items()}

    def out():
        return str(tmp_path / f"out{next(made)}")

    def listed(folder):
        return _strict((Path(folder) / ".resurrector-export.json").read_text())["sync"]

    def python(call):
        try:
            return None, call()
        except (ValueError, KeyError) as e:
            return str(e), None

    def command(*args, read=lambda r: None, **settings):
        flags = [f"{'--sync' if k == 'method' else '--sync-' + k.replace('_', '-')}={v}" for k, v in settings.items()]
        r = CliRunner().invoke(cli, [str(a) for a in (*args, *flags)])
        assert r.exit_code in (0, 1, 2), r.output
        return (" ".join(r.stderr.replace("│", " ").split()), None) if r.exit_code else (None, read(r))

    def http(r, read):
        assert r.status_code in (200, 400), r.text
        return (r.json()["detail"], None) if r.status_code == 400 else (None, read(_strict(r.text)))

    def tool(name, read, **args):
        r = _strict(json.dumps(tools.call(name, {"bag": str(bag), "topics": TOPICS, **args})))
        return (r["error"]["message"], None) if "error" in r else (None, read(r))

    def three(r):
        return {k: r[k] for k in ("method", "tolerance_ms", "anchor")}

    def version(make):
        """Makes a version and returns what its export says."""
        name = f"v{next(made)}"
        error, _ = make(name)
        if error:
            return error, None
        r = client.post(f"/api/datasets/ds/versions/{name}/export", json={"output_dir": str(tmp_path / "ds")})
        said = _strict(r.text)["sync"]
        config = _strict((tmp_path / "ds" / "ds" / name / "dataset_config.json").read_text())["config"]
        assert three(config["sync_config"]) == said == listed(tmp_path / "ds" / "ds" / name)
        return None, said

    def new_version(name, **settings):
        with closing(DatasetManager()) as mgr:
            mgr.create_version("ds", name, [BagRef(path=str(bag))], topics=TOPICS, sync_config=SyncConfig(**settings))

    with closing(DatasetManager()) as mgr:
        mgr.create("ds")
    # A sync without a method is the CLI's --sync alone, which needs one.
    default = lambda s: {"method": "nearest", **s}  # noqa: E731
    return {
        "bf.sync": lambda s: python(lambda: (bf.sync(TOPICS, **s), None)[1]),
        "bf.export": lambda s: python(lambda: listed(bf.export(TOPICS, output=out(), sync=True, **named(s)))),
        "bf.export split": lambda s: python(lambda: listed(
            bf.export(TOPICS, output=out(), sync=True, split={"a": 0.5, "b": 0.5}, **named(s)))),
        "bf.export random split": lambda s: python(lambda: listed(bf.export(
            TOPICS, output=out(), sync=True, split={"a": 0.5, "b": 0.5}, split_strategy="random", **named(s)))),
        "export": lambda s: command("export", bag, *topics, "-o", out(), "--json", "-", **default(s),
                                    read=lambda r: _strict(r.stdout)["sync"]),
        "GET sync": lambda s: http(client.get(f"/api/bags/{number}/sync", params={"topics": ",".join(TOPICS), **s}), lambda r: None),
        "POST export": lambda s: http(client.post(f"/api/bags/{number}/export", params={
            "topics": ",".join(TOPICS), "sync": True, "output_dir": out(), **named(s)}), lambda r: r["sync"]),
        "tool sync_topics": lambda s: tool("sync_topics", three, **s),
        "tool export": lambda s: tool("export", lambda r: r["sync"], sync=s),
        "create_version": lambda s: version(lambda name: python(lambda: new_version(name, **s))),
        "add-version": lambda s: version(lambda name: command("dataset", "add-version", "ds", name, "-b", bag, *topics, **default(s))),
        "POST versions": lambda s: version(lambda name: http(client.post("/api/datasets/ds/versions", json={
            "version": name, "bag_refs": [{"path": str(bag)}], "topics": TOPICS,
            "sync_config": {k: None if v != v else v for k, v in s.items()} if s else s}), lambda r: None)),
    }


NO_ANSWER = {"bf.sync", "GET sync"}   # the table is the answer


def test_every_site_takes_a_tolerance_the_same_way_and_says_which_it_used(sites):
    """Would catch: "no limit" answered by a tool that doesn't take it, "20"
    taken by one tool and not the other, and an export that doesn't say
    which topic it was anchored to."""
    for asked, used in LIMITS.items():
        for site, sync in sites.items():
            if site == "POST versions" and asked == float("inf"):
                continue   # JSON has no such number
            error, said = sync({"tolerance_ms": asked})
            want = None if site in NO_ANSWER else {"method": "nearest", "tolerance_ms": used, "anchor": "/fast"}
            assert (site, asked, error, said) == (site, asked, None, want)
            if want:   # what it says can be sent back
                assert sync(said) == (None, said), site
    for site, sync in sites.items():
        for method, used in (("nearest", 50), ("interpolate", "no limit"), ("sample_and_hold", "no limit")):
            if site not in NO_ANSWER:
                want = {"method": method, "tolerance_ms": used, "anchor": "/slow"}
                assert (site, *sync({"method": method, "anchor": "/slow"})) == (site, None, want)


# How a command says it: by its flag. Typer has a sentence of its own around it.
SAID = {"export": "--sync-tolerance-ms", "add-version": "--sync-tolerance-ms", "bf.export": "sync_tolerance_ms",
        "bf.export split": "sync_tolerance_ms", "bf.export random split": "sync_tolerance_ms", "POST export": "sync_tolerance_ms"}


def test_every_site_refuses_the_same_values_in_its_own_words(sites, bag):
    """Would catch: "sync_tolerance_ms must be ..." where --sync-tolerance-ms
    was typed, "Unknown sync method: .", and a method left empty that made an
    unsynced version."""
    for site, sync in sites.items():
        for wrong in NO_LIMITS:
            if site == "POST versions" and wrong != wrong:
                continue   # JSON has no such number
            error, _ = sync({"tolerance_ms": wrong})
            if site == "tool sync_topics" and wrong == "":
                assert error == "tolerance_ms is empty."
                continue
            assert error and 'must be a number, 0 or more, or "no limit", got' in error, (site, wrong, error)
            assert SAID.get(site, "tolerance_ms") in error, (site, error)
            assert ("sync_tolerance_ms" in error) == ("sync_tolerance_ms" in SAID.get(site, "")), (site, error)
        for wrong in ("closest", ""):
            error, _ = sync({"method": wrong})
            if site == "tool sync_topics" and wrong == "":
                assert error == "method is empty."
                continue
            command = site in ("export", "add-version")
            start = f"Unknown sync method '{wrong}'" if wrong else "--sync is empty" if command else "The sync method is empty"
            assert f"{start}. Choose one of: nearest, interpolate, sample_and_hold." in error, (site, error)
        # An anchor that is in the bag, and not one of the topics.
        error, _ = sync({"anchor": "/silent"})
        assert "/silent" in error and "isn't one of the" in error and "/fast, /slow" in error, (site, error)
    for name in ("sync_topics", "export"):
        for value in (True, [5]):
            asked = {"tolerance_ms": value} if name == "sync_topics" else {"sync": {"tolerance_ms": value}}
            error = tools.call(name, {"bag": str(bag), "topics": TOPICS, **asked})["error"]
            assert error["code"] == "invalid_arguments" and ".float" not in error["message"], error


def test_a_sync_without_settings_is_one_with_the_defaults_everywhere(sites):
    """Would catch: {} as no sync for a version and as the defaults for the
    agent, and a version asked to be synced that wasn't."""
    default = {"method": "nearest", "tolerance_ms": 50, "anchor": "/fast"}
    for site, sync in sites.items():
        empty = [{}]
        if site in ("tool export", "POST versions"):
            empty += [{"method": None}, {"anchor": None}, {"method": None, "tolerance_ms": None, "anchor": None}]
        for settings in empty:
            assert (site, settings, *sync(settings)) == (site, settings, None, None if site in NO_ANSWER else default)


def test_no_sync_says_none(bag, client, tmp_path, monkeypatch):
    """Would catch: a sync in the answer of an export that aligned nothing."""
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))
    number = _indexed(bag)
    for topics, sync in ((TOPICS, None), (["/fast"], {})):
        assert "sync" not in tools.call("export", {"bag": str(bag), "topics": topics, "sync": sync})
        r = client.post(f"/api/bags/{number}/export", params={
            "topics": ",".join(topics), "sync": sync is not None, "output_dir": str(tmp_path / "x"), "overwrite": True})
        assert r.json()["sync"] is None, r.text
    r = _run("export", bag, "-t", "/fast", "-t", "/slow", "-o", tmp_path / "y")
    assert "Synced" not in r.stdout
    r = _run("export", bag, "-t", "/fast", "-t", "/slow", "--sync", "nearest", "-o", tmp_path / "z")
    assert "Synced: nearest to /fast, with a tolerance of 50 ms." in " ".join(r.stdout.split())


@pytest.mark.parametrize("format", ["parquet", "rlds"])
def test_bags_that_share_no_topic_say_the_anchor_of_each(bag, tmp_path, monkeypatch, format):
    """Would catch: the anchor of the last bag said to be that of all, where no topic has messages in both."""
    if format == "rlds" and not _module_installed("tensorflow"):
        monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
    bag, slow = _bag(tmp_path / "run.mcap", slow=0), _bag(tmp_path / "slow.mcap", fast=0)
    _run("dataset", "create", "ds")
    _run("dataset", "add-version", "ds", "1", "-b", bag, "-b", slow, "-t", "/fast", "-t", "/slow", "--sync", "nearest", "-f", format)
    r = _run("dataset", "export", "ds", "1", "-o", tmp_path / "ds")
    assert "nearest to /fast (run.mcap), /slow (slow.mcap), with a tolerance of 50 ms." in " ".join(r.stdout.split())
    out = tmp_path / "ds" / "ds" / "1"
    want = {"method": "nearest", "tolerance_ms": 50, "anchor": None, "anchors": {"run.mcap": "/fast", "slow.mcap": "/slow"}}
    assert json.loads((out / ".resurrector-export.json").read_text())["sync"] == want
    assert json.loads((out / "dataset_config.json").read_text())["config"]["sync_config"] == want
    card = (out / "README.md").read_text()
    assert "- **Anchor topic** of `run.mcap`: `/fast`" in card and "- **Anchor topic** of `slow.mcap`: `/slow`" in card


def test_a_version_that_can_only_fail_is_refused_or_says_so(bag, client, tmp_path, monkeypatch, caplog):
    """Would catch: "Added version 1" for one whose every export stops, for a
    reason that was there when it was made."""
    monkeypatch.setenv("COLUMNS", "300")
    odd, silent = _bag(tmp_path / "odd.mcap", odd=True), _bag(tmp_path / "silent.mcap", slow=0, fast=0)
    monkeypatch.setattr("resurrector.core.export.NUMPY_HARD_CAP", 50)
    monkeypatch.setattr("resurrector.core.export.dependency_error", lambda format: ImportError("no lerobot") if format == "lerobot" else None)
    _run("dataset", "create", "ds")
    refused = {
        "no message on the anchor": ([bag], [*TOPICS, "/silent"], "/silent", "csv", "'/silent' has none"),
        "in no bag": ([silent, silent], TOPICS, None, "csv", "any of the 2 bags"),
        "over the NumPy limit": ([bag], TOPICS, None, "numpy", "at most 50 rows"),
    }
    noted = {
        "an undecodable anchor": ([odd], [*TOPICS, "/odd"], "/odd", "csv", "stop at messages that can't be decoded: /odd"),
        "an undecodable topic": ([odd], [*TOPICS, "/odd"], None, "csv", "stop at messages that can't be decoded: /odd"),
        "no extra": ([bag], TOPICS, None, "lerobot", "will stop as things are now: no lerobot"),
        "a sync LeRobot has no use for": ([bag], TOPICS, "/slow", "lerobot", "sync doesn't apply to lerobot"),
        "a silent bag beside one that isn't": ([bag, silent], TOPICS, "/slow", "csv", None),
        "within the NumPy limit": ([bag], TOPICS, "/slow", "numpy", None),
    }
    for i, (name, (bags, topics, anchor, format, says)) in enumerate([*refused.items(), *noted.items()]):
        args = [x for b in bags for x in ("-b", b)] + [x for t in topics for x in ("-t", t)]
        caplog.clear()
        r = CliRunner().invoke(cli, [str(a) for a in (
            "dataset", "add-version", "ds", f"c{i}", *args, "--sync", "nearest", *(["--sync-anchor", anchor] if anchor else []), "-f", format)])
        said = " ".join([*r.stderr.split(), *caplog.messages])
        assert (name, r.exit_code) == (name, int(name in refused)), r.output
        assert (says in said) if says else said == "", (name, said)
        assert said.count("has none") <= 1, said   # once, not as a warning and an error
        r = client.post("/api/datasets/ds/versions", json={
            "version": f"h{i}", "bag_refs": [{"path": str(b)} for b in bags], "topics": topics, "export_format": format,
            "sync_config": {"anchor": anchor}})
        assert (r.status_code in (400, 413)) == (name in refused), (name, r.text)
        said = r.json()["detail"] if name in refused else " ".join(r.json()["notes"])
        assert (says in said) if says else said == "", (name, said)
        if not says:
            _run("dataset", "export", "ds", f"c{i}", "-o", tmp_path / "ds")
    versions = client.get("/api/datasets/ds").json()["versions"]
    assert len(versions) == 2 * len(noted)


def test_a_silent_anchor_is_said_once(bag, tmp_path, monkeypatch, caplog):
    """Would catch: a warning and an error with the same sentence."""
    monkeypatch.setenv("COLUMNS", "300")
    topics = [x for t in (*TOPICS, "/silent") for x in ("-t", t)]
    for extra in ([], ["--split", "a=0.5", "--split", "b=0.5"], ["--split", "a=0.5", "--split", "b=0.5", "--split-strategy", "random"], ["-f", "numpy"]):
        caplog.clear()
        r = CliRunner().invoke(cli, [str(a) for a in (
            "export", bag, *topics, "--sync", "nearest", "--sync-anchor", "/silent", *extra, "-o", tmp_path / "x")])
        said = r.output + caplog.text
        assert r.exit_code == 1 and "'/silent' has none" in said and said.count("/silent") == 1, said


@pytest.mark.parametrize("split", [{}, {"split": {"a": 0.5, "b": 0.5}}], ids=["whole", "split"])
def test_the_same_export_with_other_settings_takes_the_place_of_the_last(bag, tmp_path, caplog, split):
    """Would catch: a table of other settings replaced without a word, and
    one that somebody edited replaced at all."""
    from resurrector.core.exceptions import EarlierExportError

    bf, out = BagFrame(bag), tmp_path / "x"

    def export(**settings):
        caplog.clear()
        bf.export(TOPICS, output=str(out), sync=True, **split, **settings)
        listing = json.loads((out / ".resurrector-export.json").read_text())
        return listing["sync"]["tolerance_ms"], listing.get("replaced", False), "made with other settings (sync)" in caplog.text
    assert export() == (50, False, False)
    assert export() == (50, True, False)
    assert export(sync_tolerance_ms=50) == (50, True, False)   # the default, said
    assert export(sync_tolerance_ms=2) == (2, True, True)
    [table, *_] = out.rglob("synced.parquet")
    table.write_bytes(table.read_bytes() + b"mine")
    with pytest.raises(EarlierExportError):
        export(sync_tolerance_ms=7)
    assert table.read_bytes().endswith(b"mine")
