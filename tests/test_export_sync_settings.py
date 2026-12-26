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
from resurrector.core.exceptions import EmptyExportError
from resurrector.core.export import _module_installed
from resurrector.dashboard.api import app
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.rlds import fake_tensorflow, read_rlds

T0 = 1_700_000_000_000_000_000
TOPICS = ["/fast", "/slow"]


def _bag(path, slow=5):
    """The value is the time in ms. /fast: every 10 ms for 1 s. /slow: at 3,
    103, ... ms. /silent never has a message."""
    with open(path, "wb") as f:
        w = Writer(f)
        w.start()
        schema = w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data")
        ids = {t: w.register_channel(t, "cdr", schema) for t in (*TOPICS, "/silent")}
        for topic, at in (("/fast", range(0, 1000, 10)), ("/slow", range(3, 100 * slow, 100))):
            for ms in at:
                t = T0 + ms * 10**6
                w.add_message(ids[topic], t, struct.pack("<4sd", b"\0\1\0\0", ms), t)
        w.finish()
    return path


@pytest.fixture
def bag(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    return _bag(tmp_path / "run.mcap")


@pytest.fixture
def export(bag, tmp_path):
    """POST /api/bags/{id}/export of the two topics, synced."""
    index = BagIndex()
    try:
        number = index_bag(index, scan_path(bag)[0])[0]
    finally:
        index.close()
    client = TestClient(app, raise_server_exceptions=False)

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
