"""An export says what it wrote and what it left out.

The files can't: a table has no pixels, a topic without messages has no
file, an option that does nothing looks like one that worked. Each place an
export is started from (Python, CLI, dashboard, agent tool) has to say so.
"""

from __future__ import annotations

import json

import polars as pl
import pytest
from typer.testing import CliRunner

from resurrector.agent import tools
from resurrector.cli.main import app
from resurrector.core import export as export_mod
from resurrector.core.bag_frame import BagFrame
from resurrector.core.output_folder import read_listing
from resurrector.demo.sample_bag import BagConfig, generate_bag
from tests.fixtures.clash_bag import write_clash_bag
from tests.test_tables_and_rates import scalars, write


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    """``/tf`` is registered with no messages; ``/camera/rgb`` has pixels."""
    return generate_bag(tmp_path_factory.mktemp("bag") / "run1.mcap", BagConfig(duration_sec=2.0))


def _cli(*args):
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "500"})


# What no table has of an Imu.
COVARIANCES = ["orientation_covariance", "angular_velocity_covariance", "linear_acceleration_covariance"]
NO_TF = [{"topic": "/tf", "reason": "no messages"}]


class TestTopicsWithoutMessages:
    """Would catch: asking for /tf and /imu/data and getting one file, with
    only a log line to say so."""

    @pytest.mark.parametrize("how", ["plain", "sync", "time", "random"])
    def test_python(self, bag, tmp_path, how):
        kw = {"plain": {}, "sync": {"sync": True},
              "time": {"split": {"train": 0.5, "val": 0.5}},
              "random": {"split": {"train": 0.5, "val": 0.5}, "split_strategy": "random"}}[how]
        BagFrame(bag).export(topics=["/imu/data", "/tf"], format="parquet", output=str(tmp_path / "o"), **kw)
        skipped = read_listing(tmp_path / "o")["skipped_topics"]
        if how == "time":
            assert skipped == [{**NO_TF[0], "split": s} for s in ("train", "val")]
        else:
            assert skipped == NO_TF

    def test_cli_json(self, bag, tmp_path):
        r = _cli("export", bag, "-t", "/imu/data", "-t", "/tf", "-o", tmp_path / "o", "--json", "-")
        assert r.exit_code == 0, r.output
        payload = json.loads(r.stdout)
        assert payload["skipped_topics"] == [{**NO_TF[0], "message_type": "tf2_msgs/msg/TFMessage"}]
        assert payload["files"] == [{"file": "imu_data.parquet", "topic": "/imu/data",
                                     "bytes": (tmp_path / "o" / "imu_data.parquet").stat().st_size}]

    def test_cli_json_of_what_was_there(self, bag, tmp_path):
        """The text output said it, and so did the dashboard's answer."""
        def export(*args):
            return json.loads(_cli("export", bag, "-o", tmp_path / "o", "--json", "-", *args).stdout)

        first, beside = export("-t", "/imu/data"), export("-t", "/joint_states")
        assert (first["replaced"], first["beside"]) == (False, [])
        assert (beside["replaced"], beside["beside"], beside["beside_total"]) == (False, ["imu_data.parquet"], 1)
        again = export("-t", "/imu/data")
        assert (again["replaced"], again["beside"]) == (True, ["joint_states.parquet"])

    def test_agent(self, bag, tmp_path):
        got = tools.call("export", {"bag": str(bag), "topics": ["/imu/data", "/tf"]},
                         tools.make_context(tmp_path / "out"))
        assert got["skipped_topics"] == NO_TF and got["skipped_topics_total"] == 1
        assert [f["file"] for f in got["files"]] == ["imu_data.parquet"]


class TestFieldsLeftOut:
    """Would catch: an image topic exported to HDF5 as height, width and
    encoding, with nothing about the pixels."""

    @pytest.mark.parametrize("fmt", ["parquet", "hdf5", "csv", "numpy"])
    def test_named_with_the_command_that_exports_them(self, bag, tmp_path, fmt, caplog):
        r = _cli("export", bag, "-t", "/camera/rgb", "-f", fmt, "-o", tmp_path / "o")
        assert r.exit_code == 0, r.output
        assert "/camera/rgb: 1 field is not in the export: data (the pixels)" in caplog.text
        assert f"export-frames {bag} -t /camera/rgb" in caplog.text
        assert caplog.text.count("/camera/rgb: ") == 1  # not once per layer that reads it

    def test_json_and_agent(self, bag, tmp_path):
        r = _cli("export", bag, "-t", "/camera/rgb", "-t", "/imu/data", "-o", tmp_path / "o", "--json", "-")
        assert json.loads(r.stdout)["fields_left_out"] == [
            {"topic": "/camera/rgb", "fields": ["data"]}, {"topic": "/imu/data", "fields": COVARIANCES}]
        assert read_listing(tmp_path / "o")["fields_left_out"]["/imu/data"] == {c: "9 numbers" for c in COVARIANCES}
        got = tools.call("export", {"bag": str(bag), "topics": ["/camera/rgb", "/imu/data"]},
                         tools.make_context(tmp_path / "out"))
        assert got["fields_left_out"] == [{"topic": "/camera/rgb", "field": "data", "holds": "the pixels"}] + [
            {"topic": "/imu/data", "field": c, "holds": "9 numbers"} for c in COVARIANCES]

    def test_covariances_on_one_line(self, bag, tmp_path, caplog):
        """Would catch: an Imu's covariances missing from the file without a word."""
        r = _cli("export", bag, "-t", "/imu/data", "-o", tmp_path / "o")
        assert r.exit_code == 0 and caplog.text.count("/imu/data: 3 fields are not in the export") == 1, caplog.text
        assert all(f"{c} (9 numbers)" in caplog.text for c in COVARIANCES)

    def test_nothing_said_when_nothing_is_missing(self, tmp_path, caplog):
        """A covariance of up to 20 numbers on any other message (NavSatFix) is in the table."""
        fix = {"latitude": 1.5, "position_covariance": [float(i) for i in range(9)]}
        bag = write(tmp_path / "n.mcap", {"/fix": ("t/msg/Fix", "float64 latitude\nfloat64[9] position_covariance\n",
                                                   [(i, fix) for i in range(3)])})
        r = _cli("export", bag, "-o", tmp_path / "o")
        assert r.exit_code == 0 and "not in the export" not in caplog.text, r.output
        table = pl.read_parquet(tmp_path / "o" / "fix.parquet")
        assert [table[f"position_covariance.{i}"][0] for i in range(9)] == fix["position_covariance"]

    def test_once_for_all_the_bags_of_a_dataset(self, tmp_path, caplog):
        from resurrector.core.dataset import BagRef, DatasetManager

        bags = [generate_bag(tmp_path / f"{i}.mcap", BagConfig(duration_sec=0.3)) for i in range(3)]
        mgr = DatasetManager(tmp_path / "i.db")
        try:
            mgr.create("ds")
            mgr.create_version("ds", "1", [BagRef(path=str(b)) for b in bags], topics=["/camera/rgb"])
            mgr.export_version("ds", "1", tmp_path / "o")
        finally:
            mgr.close()
        assert caplog.text.count("not in the export") == 1

    def test_once_when_the_export_stops(self, tmp_path, caplog, monkeypatch):
        """Would catch: the same warning again once Python closes the read that a full disk stopped."""
        import errno
        import gc

        import pyarrow.parquet as pq

        write_table, tables = pq.ParquetWriter.write_table, []

        def full_at_the_second(self, *args, **kwargs):
            tables.append(args)
            if len(tables) == 2:
                raise OSError(errno.ENOSPC, "No space left on device")
            return write_table(self, *args, **kwargs)

        monkeypatch.setattr(pq.ParquetWriter, "write_table", full_at_the_second)
        bag = write(tmp_path / "s.mcap", {"/scan": ("t/msg/Scan", "float32[] ranges\nfloat64 x\n", [
            (i / 10, {"ranges": [1.0] * 400, "x": float(i)}) for i in range(60)])})
        with pytest.raises(OSError):
            BagFrame(bag).export(["/scan"], "parquet", str(tmp_path / "o"), split={"a": 0.5, "b": 0.3, "c": 0.2})
        gc.collect()
        assert len(tables) == 2 and caplog.text.count("/scan: 1 field is not in the export") == 1, caplog.text


@pytest.mark.parametrize("empty", [0, 5])
@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize("fmt", ["parquet", "csv", "hdf5", "numpy", "zarr"])
def test_an_object_that_no_table_has_a_type_for_is_its_text(tmp_path, monkeypatch, caplog, fmt, sync, empty):
    """Would catch: the UUIDs of a decoder of one's own as addresses in memory in Parquet, and no file in
    any other format. ``empty``: it has none in the first messages, more than one chunk of them."""
    from uuid import UUID

    from resurrector.ingest.parser import _DECODER_REGISTRY
    from tests.test_export_column_alignment import _need, _read

    _need(fmt)
    monkeypatch.setattr(export_mod, "CHUNK_SIZE", 4)
    monkeypatch.setitem(_DECODER_REGISTRY, "t/msg/Id", lambda raw: {"id": None if raw[4] < empty else UUID(int=raw[4])})
    bag = BagFrame(write(tmp_path / "b.mcap", {"/b": ("t/msg/Id", "uint8 id\n", [(i / 10, {"id": i}) for i in range(10)]),
                                                 "/z": scalars([i / 10 for i in range(10)])}))
    want = [None if i < empty else str(UUID(int=i)) for i in range(10)]
    assert bag["/b"].to_polars()["id"].to_list() == want
    with bag["/b"].materialize_ipc_cache(chunk_size=4) as cache:
        assert cache.scan().collect()["id"].to_list() == want
    for n in range(2):  # each export says it once
        caplog.clear()
        bag.export(["/b", "/z"], fmt, str(tmp_path / f"o{n}"), sync=sync)
        name, column = ("synced", "b__id") if sync else ("b", "id")
        ext = {"hdf5": "h5", "numpy": "npz"}.get(fmt, fmt)
        got = _read(fmt, tmp_path / f"o{n}" / f"{name}.{ext}", name)[column]
        assert [v or None for v in got] == want
        assert [m for m in caplog.messages if "UUID" in m] == [
            "/b: id holds UUID objects, which a table has no type for, so it has their text. To have "
            "something else, return numbers or text from the decoder of t/msg/Id."]


@pytest.fixture
def clash_bag(tmp_path):
    return write_clash_bag(tmp_path / "clash.mcap")


class TestWhichTopicAndHowManyFailed:
    """Would catch: a_b.parquet and a_b_2.parquet with no word on which is /a_b, and 7 messages
    that didn't decode told to people on stderr but not to the program that asked for JSON."""

    @pytest.mark.parametrize("args, files", [
        ([], {"a_b.parquet": "/a/b", "a_b_2.parquet": "/a_b"}),
        (["--split", "x=0.5", "--split", "y=0.5"], {"split_manifest.json": None, **{
            f"{s}/{f}": t for s in "xy" for f, t in (("a_b.parquet", "/a/b"), ("a_b_2.parquet", "/a_b"))}}),
        (["--split", "x=0.5", "--split", "y=0.5", "--split-strategy", "random"], {"split_manifest.json": None, **{
            f"{s}/{f}": t for s in "xy" for f, t in (("a_b.parquet", "/a/b"), ("a_b_2.parquet", "/a_b"))}}),
        (["--sync", "nearest"], {"synced.parquet": None}),
    ])
    def test_cli_json(self, clash_bag, tmp_path, args, files):
        r = _cli("export", clash_bag, "-o", tmp_path / "o", "--json", "-", *args)
        got = json.loads(r.stdout)
        assert {f["file"]: f.get("topic") for f in got["files"]} == files
        assert got["decode_failures"]["sensor_msgs/msg/JointState"]["messages"] == 7  # not once per split
        assert got.get("column_prefixes") == ({"/a/b": "a_b__", "/a_b": "a_b_2__"} if "--sync" in args else None)

    def test_agent(self, clash_bag, tmp_path):
        ctx = tools.make_context(tmp_path / "out")
        got = tools.call("export", {"bag": str(clash_bag)}, ctx)
        assert {f["file"]: f["topic"] for f in got["files"]} == {"a_b.parquet": "/a/b", "a_b_2.parquet": "/a_b"}
        assert got["decode_failures"]["sensor_msgs/msg/JointState"]["messages"] == 7
        got = tools.call("export", {"bag": str(clash_bag), "preset": "training-tabular"}, ctx)
        assert got["column_prefixes"] == {"/a/b": "a_b__", "/a_b": "a_b_2__"}

    @pytest.mark.parametrize("bags, sync", [(1, False), (2, False), (1, True)])
    def test_dataset_readme_and_card(self, clash_bag, tmp_path, bags, sync):
        """Would catch: a reader taking a_b.parquet for /a_b."""
        from resurrector.core.dataset import BagRef, DatasetManager, SyncConfig
        from resurrector.core.publish import build_dataset_card

        mgr = DatasetManager(tmp_path / "i.db")
        try:
            mgr.create("ds")
            mgr.create_version("ds", "1", [BagRef(path=str(clash_bag))] * bags, topics=["/a/b", "/a_b"],
                               sync_config=SyncConfig() if sync else None)
            out = mgr.export_version("ds", "1", tmp_path / "o")
        finally:
            mgr.close()
        readme, card = (out / "README.md").read_text(encoding="utf-8"), build_dataset_card(out, "me/x")
        if sync:
            assert "- `/a_b`: `a_b_2__`" in readme and "- `/a_b`: `synced.parquet`, columns `a_b_2__" in card
            return
        folders = ["000_clash/", "001_clash/"] if bags == 2 else [""]
        assert all(f"| `{f}a_b_2.parquet` | `/a_b` |" in readme for f in folders)
        assert "- `/a_b`: " + ", ".join(f"`{f}a_b_2.parquet`" for f in folders) + "\n" in card


class TestAgentFormat:
    """Would catch: the lerobot and rlds presets writing Parquet tables,
    because the tool's own default format won."""

    @pytest.mark.parametrize("args, fmt", [
        ({"preset": "lerobot"}, "lerobot"), ({"preset": "rlds"}, "rlds"),
        ({"preset": "training-tabular"}, "parquet"), ({"preset": "multimodal"}, "zarr"),
        ({"preset": "training-tabular", "format": "csv"}, "csv"), ({"format": "hdf5"}, "hdf5"), ({}, "parquet"),
    ])
    def test_the_presets_own(self, bag, tmp_path, monkeypatch, args, fmt):
        from pathlib import Path

        asked = {}

        def record(self, *, output, **kw):
            asked.update(kw)
            (Path(output) / "x").write_text("x")

        monkeypatch.setattr(export_mod, "dependency_error", lambda f: None)
        monkeypatch.setattr(BagFrame, "export", record)
        got = tools.call("export", {"bag": str(bag), "topics": ["/imu/data"], **args},
                         tools.make_context(tmp_path / "out"))
        assert "error" not in got, got
        assert asked["format"] == fmt and got["format"] == fmt
        assert f"-{fmt}-" in Path(got["path"]).name

    def test_unknown_preset(self, bag, tmp_path):
        got = tools.call("export", {"bag": str(bag), "preset": "lerobt"}, tools.make_context(tmp_path / "out"))
        assert got["error"]["code"] == "invalid_arguments" and "lerobot" in got["error"]["message"]


class TestUnusedOptions:
    """Would catch: a sync tolerance, seed or action topic that does nothing,
    without a word; and a wrong value for one going unseen."""

    @pytest.mark.parametrize("kw, named", [
        (dict(sync_method="interpolate"), "sync_method"),
        (dict(sync=True), "two topics"),
        (dict(split_strategy="random"), "split_strategy"),
        (dict(action_topics=["/joint_states"]), "action_topics"),
    ])
    def test_warned_about(self, bag, tmp_path, caplog, kw, named):
        BagFrame(bag).export(topics=["/imu/data"], format="parquet", output=str(tmp_path), **kw)
        assert "Not used in this export" in caplog.text and named in caplog.text

    @pytest.mark.parametrize("kw, text", [
        (dict(sync_method="nearset"), "nearset"), (dict(split_strategy="tmie"), "tmie"),
        (dict(action_topics=["/nope"]), "/nope"),
    ])
    def test_a_wrong_value_is_still_an_error(self, bag, tmp_path, kw, text):
        with pytest.raises(ValueError, match=text):
            BagFrame(bag).export(topics=["/imu/data"], format="parquet", output=str(tmp_path / "o"), **kw)
        assert not (tmp_path / "o").exists()

    def test_nothing_said_when_all_are_used(self, bag, tmp_path, caplog):
        BagFrame(bag).export(topics=["/imu/data"], format="parquet", output=str(tmp_path))
        assert "Not used" not in caplog.text


class TestCliTimeRange:
    @pytest.mark.parametrize("args, rows", [
        (["--start", "500ms", "--end", "1s"], 100), (["--start", "1"], 200), (["--end", "0.5"], 100),
    ])
    def test_rows(self, bag, tmp_path, args, rows):
        """Would catch: no way to export a part of a bag from the CLI."""
        r = _cli("export", bag, "-t", "/imu/data", "-o", tmp_path / "o", *args)
        assert r.exit_code == 0, r.output
        assert abs(pl.read_parquet(tmp_path / "o" / "imu_data.parquet").height - rows) <= 1

    @pytest.mark.parametrize("args", [["--start", "3", "--end", "2s"], ["--start", "soon"]])
    def test_a_range_that_is_not_one(self, bag, tmp_path, args):
        r = _cli("export", bag, "-t", "/imu/data", "-o", tmp_path / "o", *args)
        assert r.exit_code == 2 and "Traceback" not in r.output, r.output
        assert not (tmp_path / "o").exists()

    @pytest.mark.parametrize("args", [["--start", "-1"], ["--start=-500ms", "--end", "1"], ["--end", "-1"]])
    def test_a_negative_one(self, bag, tmp_path, args):
        """Would catch: `--start -1`, meant as the last second, exporting the whole bag without a word."""
        r = _cli("export", bag, "-t", "/imu/data", "-o", tmp_path / "o", *args)
        assert r.exit_code == 2 and "can't be negative. This bag runs from 0 to" in r.output, r.output
        assert not (tmp_path / "o").exists()


def _bag(path, topics, field="float64", fmt="<d"):
    """``topics``: name -> (rate in Hz, values of its field ``x``)."""
    import struct

    from mcap.writer import Writer

    with open(path, "wb") as f:
        w = Writer(f)
        w.start("ros2", "test")
        schema = w.register_schema("my_msgs/msg/V", "ros2msg", f"{field} x".encode())
        for topic, (rate, values) in topics.items():
            channel = w.register_channel(topic, "cdr", schema)
            for i, value in enumerate(values):
                ns = 1_700_000_000_000_000_000 + round(i * 1e9 / rate)
                w.add_message(channel, ns, b"\0\1\0\0" + struct.pack(fmt, value), ns)
        w.finish()
    return path


class TestEveryRow:
    def test_downsampling_keeps_a_one_message_topic_and_the_last_sample(self, tmp_path):
        """Would catch: "/goal has no messages in the exported range", and
        999 of 1000 rows at a topic's own rate."""
        bag = _bag(tmp_path / "b.mcap", {"/goal": (1, [1.0]), "/imu": (100, [float(i) for i in range(1000)])})
        BagFrame(bag).export(topics=["/goal", "/imu"], downsample_hz=100, output=str(tmp_path / "o"))
        assert pl.read_parquet(tmp_path / "o" / "goal.parquet").height == 1
        assert pl.read_parquet(tmp_path / "o" / "imu.parquet")["x"].to_list() == [float(i) for i in range(1000)]

    @pytest.mark.parametrize("strategy", ["time", "random"])
    @pytest.mark.parametrize("sync", [False, True])
    def test_splits_add_up(self, bag, tmp_path, strategy, sync):
        """Would catch: a time split whose last window ends before the bag's
        last message."""
        topics = ["/joint_states", "/imu/data"] if sync else ["/joint_states"]
        bf = BagFrame(bag)
        bf.export(topics=topics, format="parquet", output=str(tmp_path / "o"), sync=sync,
                  split={"train": 0.8, "val": 0.1, "test": 0.1}, split_strategy=strategy)
        rows = sum(pl.read_parquet(p).height for p in (tmp_path / "o").rglob("*.parquet"))
        want = bf.sync(topics).height if sync else bf["/joint_states"].message_count
        assert rows == want

    def test_uint64_ids_above_2_63(self, tmp_path):
        """Would catch: "Invalid or unsupported format string: '_pli128'"."""
        ids = [2**63 + 5, 1, 2**64 - 1]
        bag = _bag(tmp_path / "b.mcap", {"/id": (10, ids)}, "uint64", "<Q")
        BagFrame(bag).export(format="parquet", output=str(tmp_path / "o"))
        got = pl.read_parquet(tmp_path / "o" / "id.parquet")["x"]
        assert got.to_list() == ids and got.dtype == pl.UInt64


class TestPlaces:
    @pytest.mark.parametrize("fmt", ["parquet", "csv", "hdf5", "numpy"])
    def test_tilde_is_the_home_folder(self, bag, tmp_path, monkeypatch, fmt):
        """Would catch: a folder literally named '~'."""
        home, cwd = tmp_path / "home", tmp_path / "cwd"
        home.mkdir(), cwd.mkdir()
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.setenv("USERPROFILE", str(home))
        monkeypatch.chdir(cwd)
        BagFrame(bag).export(topics=["/imu/data"], format=fmt, output="~/out")
        assert (home / "out").is_dir() and list(cwd.iterdir()) == []

    @pytest.mark.parametrize("name", ["../evil", "a/b", "..", "", "x."])
    def test_a_split_name_is_one_folder(self, bag, tmp_path, name):
        """Would catch: `--split ../evil=0.5` writing next to the output folder."""
        out = tmp_path / "sp" / "out"
        with pytest.raises(ValueError, match="split name"):
            BagFrame(bag).export(topics=["/imu/data"], output=str(out), split={name: 0.5, "train": 0.5})
        assert not (tmp_path / "sp").exists()


class TestReport:
    @pytest.mark.parametrize("name", ["x.pdf", "x.docx"])
    def test_a_name_that_promises_another_format(self, bag, tmp_path, name):
        """Would catch: an HTML page in x.pdf, exit 0."""
        r = _cli("report", bag, "-o", tmp_path / name)
        assert r.exit_code == 2 and ".html" in r.output, r.output
        assert not (tmp_path / name).exists()

    def test_llm_without_a_key_says_what_it_did(self, bag, tmp_path, monkeypatch):
        """Would catch: --llm quietly giving the rule-based text."""
        monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
        r = _cli("report", bag, "--llm", "-o", tmp_path / "r.html")
        assert r.exit_code == 0 and (tmp_path / "r.html").exists(), r.output
        assert "rule-based" in r.output
        assert r.output.count("No AI summary") == 1  # not logged and printed
