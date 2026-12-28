"""Exports appear whole, and never beside an older one.

Would catch, each seen before 0.10.0: a truncated Parquet under its final
name after a full disk or Ctrl-C; a second export with ``--split`` into the
same folder leaving the old ``val`` beside the new one; and an export
deleting or replacing a file it didn't write.
"""

from __future__ import annotations

import errno
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import polars as pl
import pytest
from typer.testing import CliRunner

from resurrector.cli.main import app as cli
from resurrector.core import export_listing, folder_lock, hidden_folder
from resurrector.core import output_folder as of
from resurrector.core.bag_frame import BagFrame, TopicView
from resurrector.core.exceptions import EarlierExportError, FolderInUseError
from resurrector.core.export import Exporter
from resurrector.core.export_listing import LISTING, exports_in, files_beside, read_listing, stamp_of
from resurrector.core.hidden_folder import settled
from resurrector.core.output_folder import output_file, output_folder
from resurrector.core.trim import trim_to_format, trim_to_mcap
from resurrector.demo.sample_bag import BagConfig, generate_bag

IMU, JOINTS = "/imu/data", "/joint_states"


@pytest.fixture(autouse=True)
def ctrl_c():
    """Python's own handler, which it leaves out where Ctrl-C is ignored (a script's `&` jobs)."""
    before = signal.signal(signal.SIGINT, signal.default_int_handler)
    yield
    signal.signal(signal.SIGINT, before)


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("bag") / "run1.mcap", BagConfig(duration_sec=1.0))


def _names(folder: Path) -> list[str]:
    """Every file under ``folder``, hidden ones but the listing included."""
    return sorted(p.relative_to(folder).as_posix() for p in folder.rglob("*") if p.is_file() and p.name != LISTING)


def _put(output: Path, names: dict[str, str], writes=None, **kw) -> None:
    with output_folder(output, writes or names, **kw) as folder:
        for name, text in names.items():
            (folder / name).parent.mkdir(parents=True, exist_ok=True)
            (folder / name).write_text(text)


class TestSecondExport:
    @pytest.mark.parametrize("fmt", ["parquet", "csv", "hdf5", "numpy"])
    def test_the_same_export_again_replaces_its_files(self, bag, tmp_path, fmt):
        out = tmp_path / "out"
        bf = BagFrame(bag)
        bf.export(topics=[IMU], format=fmt, output=str(out))
        first = _names(out)
        bf.export(topics=[IMU], format=fmt, output=str(out))
        assert _names(out) == first and len(first) == 1

    def test_other_settings_are_refused_and_nothing_changes(self, bag, tmp_path):
        """Ten samples a second beside a file with all of them reads as one dataset."""
        bf = BagFrame(bag)
        bf.export(topics=[IMU, JOINTS], format="parquet", output=str(tmp_path))
        before = {n: (tmp_path / n).stat().st_mtime_ns for n in _names(tmp_path)}
        with pytest.raises(EarlierExportError, match=r"with other settings \(joint_states.parquet\)"):
            bf.export(topics=[IMU], format="parquet", output=str(tmp_path), downsample_hz=10)
        assert {n: (tmp_path / n).stat().st_mtime_ns for n in _names(tmp_path)} == before

    def test_overwrite_removes_what_the_earlier_export_left(self, bag, tmp_path, caplog):
        bf = BagFrame(bag)
        bf.export(topics=[IMU, JOINTS], format="parquet", output=str(tmp_path))
        (tmp_path / "notes.txt").write_text("mine")
        bf.export(topics=[IMU], format="parquet", output=str(tmp_path), overwrite=True, downsample_hz=10)
        assert _names(tmp_path) == ["imu_data.parquet", "notes.txt"]
        assert "joint_states.parquet" in caplog.text

    def test_an_old_split_never_stays_beside_a_new_one(self, bag, tmp_path):
        """train/val/test first, then train/val: test's rows are in train now."""
        bf = BagFrame(bag)
        kw = dict(topics=[IMU], format="parquet", output=str(tmp_path), split_strategy="time")
        bf.export(split={"train": 0.6, "val": 0.2, "test": 0.2}, **kw)
        assert (tmp_path / "test").is_dir()
        with pytest.raises(EarlierExportError, match="test/imu_data.parquet"):
            bf.export(split={"train": 0.8, "val": 0.2}, **kw)
        bf.export(split={"train": 0.8, "val": 0.2}, overwrite=True, **kw)
        assert not (tmp_path / "test").exists()
        rows = sum(pl.read_parquet(tmp_path / n).height for n in _names(tmp_path) if n.endswith(".parquet"))
        assert rows == bf[IMU].message_count

    def test_a_split_and_a_plain_export_do_not_mix(self, bag, tmp_path):
        bf = BagFrame(bag)
        bf.export(topics=[IMU], format="parquet", output=str(tmp_path))
        with pytest.raises(EarlierExportError):
            bf.export(topics=[IMU], format="parquet", output=str(tmp_path), split={"train": 0.8, "val": 0.2})

    def test_cli_names_overwrite(self, bag, tmp_path):
        from resurrector.cli.main import app

        out = tmp_path / "out"
        run = lambda *args: CliRunner().invoke(app, ["export", str(bag), "-o", str(out), "-f", "parquet", *args],
                                               env={"COLUMNS": "300"})
        assert run("-t", IMU, "-t", JOINTS).exit_code == 0
        r = run("-t", IMU, "--downsample", "10")
        assert r.exit_code == 1 and "--overwrite" in r.output and "nothing was written" in r.output, r.output
        r = run("-t", IMU, "--downsample", "10", "--overwrite")
        assert r.exit_code == 0, r.output
        assert _names(out) == ["imu_data.parquet"]


class TestExportsAddUp:
    """`for t in topics: export(t)` and `for f in formats: export(f)` into one
    folder stopped at the second round; with overwrite only the last was left."""

    @pytest.mark.parametrize("overwrite", [False, True])
    def test_topic_by_topic_and_format_by_format(self, bag, tmp_path, overwrite):
        bf = BagFrame(bag)
        for _ in range(2):
            for topic in (IMU, JOINTS):
                for fmt in ("parquet", "csv"):
                    bf.export(topics=[topic], format=fmt, output=str(tmp_path), overwrite=overwrite)
        assert _names(tmp_path) == ["imu_data.csv", "imu_data.parquet", "joint_states.csv", "joint_states.parquet"]
        listing = read_listing(tmp_path)
        assert files_beside(listing) == ["imu_data.csv", "imu_data.parquet", "joint_states.parquet"]
        assert len(listing["beside"]) == 3
        bf.export(topics=[IMU, JOINTS], format="parquet", output=str(tmp_path))
        assert files_beside(read_listing(tmp_path)) == ["imu_data.csv", "joint_states.csv"]

    def test_the_command_says_what_is_beside(self, bag, tmp_path):
        from resurrector.cli.main import app

        for topic in (IMU, JOINTS):
            r = CliRunner().invoke(app, ["export", str(bag), "-t", topic, "-o", str(tmp_path / "out")],
                                   env={"COLUMNS": "300"})
            assert r.exit_code == 0, r.output
        assert "Beside it, from earlier exports: imu_data.parquet." in r.output

    def test_each_topic_at_its_own_rate(self, bag, tmp_path):
        """Other settings are fine where no file of the earlier export goes."""
        bf = BagFrame(bag)
        bf.export(topics=[IMU], output=str(tmp_path))
        bf.export(topics=[JOINTS], output=str(tmp_path), downsample_hz=10)
        assert _names(tmp_path) == ["imu_data.parquet", "joint_states.parquet"]

    def test_another_recording_replaces_all_of_them(self, bag, other, tmp_path):
        for topic in (IMU, JOINTS):
            BagFrame(bag).export(topics=[topic], output=str(tmp_path))
        with pytest.raises(EarlierExportError, match="holds an export of run1.mcap") as e:
            BagFrame(other).export(topics=[IMU], output=str(tmp_path))
        assert e.value.files == ["imu_data.parquet", "joint_states.parquet"]
        BagFrame(other).export(topics=[IMU], output=str(tmp_path), overwrite=True)
        assert _names(tmp_path) == ["imu_data.parquet"] and "beside" not in read_listing(tmp_path)

    def test_an_edited_file_of_an_earlier_one_is_still_protected(self, bag, tmp_path):
        bf = BagFrame(bag)
        for topic in (IMU, JOINTS):
            bf.export(topics=[topic], output=str(tmp_path))
        (tmp_path / "imu_data.parquet").write_text("edited by hand")
        bf.export(topics=[JOINTS], output=str(tmp_path))
        with pytest.raises(EarlierExportError, match="imu_data.parquet, which changed since"):
            bf.export(topics=[IMU], output=str(tmp_path))
        assert (tmp_path / "imu_data.parquet").read_text() == "edited by hand"

    def test_two_topics_with_one_file_name(self, tmp_path):
        """Alone, /a/b and /a_b are both a_b.parquet."""
        about = lambda topic: {"settings": {}, "topics": [topic], "tables": {"a_b.csv": topic}}
        _put(tmp_path, {"a_b.csv": "1"}, about=about("/a/b"))
        with pytest.raises(EarlierExportError, match="already holds /a/b in a_b.csv, where this export would write /a_b,"):
            _put(tmp_path, {"a_b.csv": "2"}, about=about("/a_b"))
        assert (tmp_path / "a_b.csv").read_text() == "1"
        _put(tmp_path, {"a_b.csv": "2"}, about=about("/a_b"), overwrite=True)
        assert (tmp_path / "a_b.csv").read_text() == "2"

    def test_a_dataset_of_other_topics_with_the_same_file_names(self, tmp_path):
        """RLDS names its files after the folder, not the topics."""
        put = lambda text, *topics: _put(tmp_path, {"1.0.0/x.tfrecord": text}, ["1.0.0"],
                                         about={"topics": list(topics), "tables": {}})
        put("1", "/a", "/b")
        for topics in (["/c"], ["/b", "/c"], ["/a"]):  # each would lose a topic that is in there
            with pytest.raises(EarlierExportError, match="holds /a, /b in 1.0.0/x.tfrecord, where this export would write "):
                put("2", *topics)
        assert (tmp_path / "1.0.0" / "x.tfrecord").read_text() == "1"
        put("3", "/a", "/b", "/c")
        assert (tmp_path / "1.0.0" / "x.tfrecord").read_text() == "3"

    def test_a_synced_table_of_other_topics(self, bag, tmp_path):
        """Both are synced.parquet: the second took the first one's place."""
        bf = BagFrame(bag)
        bf.export(topics=[IMU, JOINTS], output=str(tmp_path), sync=True)
        for topics in (["/lidar/scan", "/camera/rgb"], [JOINTS, "/lidar/scan"]):
            with pytest.raises(EarlierExportError, match="already holds /imu/data, /joint_states in synced.parquet"):
                bf.export(topics=topics, output=str(tmp_path), sync=True)
        bf.export(topics=[JOINTS, IMU], output=str(tmp_path), sync=True)
        bf.export(topics=[JOINTS, IMU, "/lidar/scan"], output=str(tmp_path), sync=True)
        assert "lidar_scan__angle_min" in pl.read_parquet(tmp_path / "synced.parquet").columns
        with pytest.raises(EarlierExportError, match="where this export would write /imu/data, /joint_states, so"):
            bf.export(topics=[IMU, JOINTS], output=str(tmp_path), sync=True)
        bf.export(topics=[IMU, JOINTS], output=str(tmp_path), sync=True, format="csv")
        assert _names(tmp_path) == ["synced.csv", "synced.parquet"]

    def test_a_file_you_deleted_is_not_beside(self, bag, tmp_path):
        bf = BagFrame(bag)
        for topic in (IMU, JOINTS):
            bf.export(topics=[topic], output=str(tmp_path))
        (tmp_path / "imu_data.parquet").unlink()
        bf.export(topics=["/lidar/scan"], output=str(tmp_path))
        listing = read_listing(tmp_path)
        assert files_beside(listing) == ["joint_states.parquet"] and [p["topics"] for p in listing["beside"]] == [[JOINTS]]

    @pytest.mark.parametrize("strategy", ["time", "random"])
    def test_the_same_splits(self, bag, tmp_path, strategy):
        """Topic by topic, and a second format: the second export was refused."""
        bf = BagFrame(bag)
        export = lambda topic, fmt="csv", train=0.75: bf.export(
            topics=[topic], format=fmt, output=str(tmp_path), split={"train": train, "val": 1 - train}, split_strategy=strategy)
        for _ in range(2):
            export(IMU)
            export(JOINTS)
            export(JOINTS, "parquet")
        files = [f"{s}/{f}" for s in ("train", "val") for f in ("imu_data.csv", "joint_states.csv", "joint_states.parquet")]
        assert _names(tmp_path) == sorted([*files, "split_manifest.json"])
        listing = read_listing(tmp_path)
        assert files_beside(listing) == [f for f in files if not f.endswith(".parquet")]
        if strategy == "random":  # rows of each table, and of all: those of a second format aren't more rows
            for name, split in json.loads((tmp_path / "split_manifest.json").read_text())["splits"].items():
                rows = {t: pl.read_csv(tmp_path / name / f"{t}.csv").height for t in ("imu_data", "joint_states")}
                assert split["tables"] == rows and split["rows"] == sum(rows.values())
        for other in (lambda: export(IMU, train=0.5), lambda: bf.export(topics=[IMU], format="hdf5", output=str(tmp_path))):
            with pytest.raises(EarlierExportError, match="an export of this recording split differently"):
                other()
        assert len(_names(tmp_path)) == 7
        bf.export(topics=["/lidar/scan"], format="csv", output=str(tmp_path), split={"train": 0.75, "val": 0.25},
                  split_strategy=strategy, downsample_hz=5)  # its own rate, as without a split
        assert len(_names(tmp_path)) == 9

    def test_the_command_does_not_call_that_replacing(self, bag, tmp_path):
        """Only the split manifest is written again."""
        for topic in (IMU, JOINTS):
            r = CliRunner().invoke(cli, ["export", str(bag), "-t", topic, "-o", str(tmp_path / "out"), "--split", "a=0.5",
                                         "--split", "b=0.5"], env={"COLUMNS": "300"})
            assert r.exit_code == 0 and "in place of" not in r.output, r.output
        assert "Beside it, from earlier exports: a/imu_data.parquet, b/imu_data.parquet." in r.output

    @pytest.mark.parametrize(("fmt", "name"), [("rlds", "an RLDS dataset"), ("lerobot", "a LeRobot dataset")])
    def test_a_dataset_that_is_a_whole_folder(self, tmp_path, fmt, name):
        table = dict(names={"a.csv": "1"}, about={"format": "csv", "settings": {}, "tables": {"a.csv": "/a"}, "topics": ["/a"]})
        whole = dict(names={"meta/x": "1"}, about={"format": fmt, "tables": {}, "topics": ["/a"]})
        for i, (first, second) in enumerate([(table, whole), (whole, table)]):
            _put(tmp_path / str(i), **first)
            with pytest.raises(EarlierExportError, match=rf"{name} needs a folder of its own.* Choose another output folder"):
                _put(tmp_path / str(i), **second)
            assert _names(tmp_path / str(i)) == list(first["names"])

    def test_a_store_is_named_once(self, tmp_path):
        about = lambda t: {"settings": {}, "topics": [t], "tables": {f"{t}.zarr": t}}
        for t in ("a", "b"):
            _put(tmp_path, {f"{t}.zarr/zarr.json": "1", f"{t}.zarr/x/0": "1"}, [f"{t}.zarr"], about=about(t))
        assert files_beside(read_listing(tmp_path)) == ["a.zarr"]


class TestACopiedFolder:
    """`cp -r`, a zip, a cloud drive: other times, the same files. They were
    "changed since" and in the way of the same export."""

    def test_it_is_the_same_export(self, bag, other, tmp_path):
        first, copy = tmp_path / "first", tmp_path / "copy"
        BagFrame(bag).export(topics=[IMU, JOINTS], output=str(first))
        shutil.copytree(first, copy, copy_function=shutil.copyfile)
        assert (copy / "imu_data.parquet").stat().st_mtime_ns != (first / "imu_data.parquet").stat().st_mtime_ns
        BagFrame(bag).export(topics=[IMU], output=str(copy))
        assert files_beside(read_listing(copy)) == ["joint_states.parquet"]
        BagFrame(other).export(topics=[IMU], output=str(copy), overwrite=True)
        assert _names(copy) == ["imu_data.parquet"]

    def test_an_edit_that_keeps_the_size(self, tmp_path):
        _put(tmp_path, {"a.csv": "1,2,3"})
        (tmp_path / "a.csv").write_text("1,2,4")
        with pytest.raises(EarlierExportError, match="a.csv, which changed since"):
            _put(tmp_path, {"a.csv": "1,2,3"})

    def test_an_edit_that_keeps_size_and_mtime(self, tmp_path):
        _put(tmp_path, {"a.csv": "1,2,3"})
        path = tmp_path / "a.csv"
        before = path.stat()
        path.write_text("1,2,4")
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        with pytest.raises(EarlierExportError, match="a.csv, which changed since"):
            _put(tmp_path, {"a.csv": "1,2,3"})
        assert path.read_text() == "1,2,4"
        _put(tmp_path, {"a.csv": "1,2,3"}, overwrite=True)
        assert path.read_text() == "1,2,3"

    def test_only_a_file_with_another_time_is_read(self, tmp_path, monkeypatch):
        """Reading a folder of recordings again takes a while."""
        _put(tmp_path, {"a.csv": "1", "b.csv": "1"})
        os.utime(tmp_path / "b.csv", (1, 1))
        read, real = [], export_listing.stamp_of
        monkeypatch.setattr(export_listing, "stamp_of", lambda path: [read.append(path.name), real(path)][1])
        with pytest.raises(EarlierExportError):
            _put(tmp_path, {"c.csv": "1"})
        assert read == ["b.csv"]


def test_topics_that_differ_in_upper_and_lower_case(tmp_path):
    """On macOS and Windows Imu.csv and imu.csv are one file."""
    (tmp_path / "x").touch()
    if not (tmp_path / "X").exists():
        pytest.skip("a disk that tells them apart")
    (tmp_path / "x").unlink()
    about = lambda t: {"settings": {}, "topics": [f"/{t}"], "tables": {f"{t}.csv": f"/{t}"}}
    _put(tmp_path, {"Imu.csv": "1"}, about=about("Imu"))
    with pytest.raises(EarlierExportError, match="already holds /Imu in imu.csv, where this export would write /imu, so"):
        _put(tmp_path, {"imu.csv": "2"}, about=about("imu"))
    _put(tmp_path, {"imu.csv": "2"}, about=about("imu"), overwrite=True)
    assert _names(tmp_path) == ["imu.csv"] and [list(p["files"]) for p in exports_in(tmp_path)] == [["imu.csv"]]
    assert (tmp_path / "imu.csv").read_text() == "2"


@pytest.fixture(scope="module")
def other(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("bag") / "run2.mcap", BagConfig(duration_sec=0.5))


def _dataset(bag: Path, out: Path, overwrite: bool) -> None:
    """A dataset called d, version 1, of this bag: made again, as after `dataset delete`."""
    from resurrector.core.dataset import BagRef, DatasetManager

    mgr = DatasetManager(out.parent / "index.db")
    mgr.delete_dataset("d")
    mgr.create("d")
    mgr.create_version("d", "1", [BagRef(str(bag), topics=[IMU])])
    mgr.export_version("d", "1", str(out), overwrite=overwrite)
    mgr.close()


def _cli(bag: Path, out: Path, overwrite: bool, *args: str) -> None:
    from resurrector.cli.main import app

    r = CliRunner().invoke(app, ["export", str(bag), "-t", IMU, "-o", str(out), *args, *["--overwrite"] * overwrite],
                           env={"COLUMNS": "300"})
    if r.exit_code:
        assert "Export failed" in r.output and "--overwrite" in r.output and "Traceback" not in r.output, r.output
        raise EarlierExportError(out, r.output)


# What exports into a folder, and one of the files it writes there.
DOORS = {
    "python": (lambda bag, out, ow: BagFrame(bag).export(topics=[IMU], output=str(out), overwrite=ow), "imu_data.parquet"),
    "split": (lambda bag, out, ow: BagFrame(bag).export(
        topics=[IMU], output=str(out), split={"train": 0.5, "val": 0.5}, overwrite=ow), "train/imu_data.parquet"),
    "frames": (lambda bag, out, ow: Exporter().export_frames(BagFrame(bag)["/camera/rgb"], out, overwrite=ow),
               "camera_rgb/frame_000000.png"),
    "trim": (lambda bag, out, ow: trim_to_format(bag, out, 0, 0.4, [IMU], "parquet", overwrite=ow), "imu_data.parquet"),
    "dataset": (_dataset, "d/1/imu_data.parquet"),
    "cli": (_cli, "imu_data.parquet"),
}


@pytest.mark.parametrize("door", DOORS)
class TestWhatIsInTheWay:
    """One rule for everything that exports into a folder: it replaces what
    the last export of the same recording wrote, and nothing else unasked.
    Each of these was replaced without a word before."""

    def test_the_same_export_again_needs_no_flag(self, bag, tmp_path, door):
        export, file = DOORS[door]
        out = tmp_path / "out"
        export(bag, out, False)
        first = _names(out)
        export(bag, out, False)
        assert _names(out) == first and file in first

    def test_another_recordings_export(self, bag, other, tmp_path, door):
        export, file = DOORS[door]
        out = tmp_path / "out"
        export(bag, out, False)
        before = (out / file).read_bytes()
        with pytest.raises(EarlierExportError, match="holds an export of run1.mcap.*othing was written"):
            export(other, out, False)
        assert (out / file).read_bytes() == before
        export(other, out, True)
        assert read_listing((out / file).parent if door != "split" else out)["bags"] == ["run2.mcap"]

    def test_a_file_you_edited(self, bag, tmp_path, door):
        export, file = DOORS[door]
        out = tmp_path / "out"
        export(bag, out, False)
        (out / file).write_text("edited by hand")
        with pytest.raises(EarlierExportError, match=f"{Path(file).name}, which changed since"):
            export(bag, out, False)
        assert (out / file).read_text() == "edited by hand"
        export(bag, out, True)
        assert (out / file).stat().st_size > 20

    def test_a_file_you_put_there(self, bag, tmp_path, door):
        export, file = DOORS[door]
        mine = tmp_path / "out" / file
        mine.parent.mkdir(parents=True)
        mine.write_text("mine")
        with pytest.raises(EarlierExportError, match=rf"{mine.name}\. No record says an export wrote it \(0.9.0"):
            export(bag, tmp_path / "out", False)
        assert _names(tmp_path / "out") == [file] and mine.read_text() == "mine"
        export(bag, tmp_path / "out", True)
        assert mine.stat().st_size > 20


def test_another_part_of_the_same_recording_is_other_data(bag, tmp_path):
    bf = BagFrame(bag)
    bf.time_slice(0, 0.5).export(topics=[IMU], output=str(tmp_path))
    bf.time_slice(0, 0.5).export(topics=[IMU], output=str(tmp_path))
    with pytest.raises(EarlierExportError, match="another part of run1.mcap"):
        bf.time_slice(0.5, 1).export(topics=[IMU], output=str(tmp_path))


def test_two_recordings_of_one_name(bag, other, tmp_path):
    for n, source in enumerate((bag, other)):
        (tmp_path / str(n)).mkdir()
        shutil.copy(source, tmp_path / str(n) / "run.mcap")
    BagFrame(tmp_path / "0" / "run.mcap").export(topics=[IMU], output=str(tmp_path / "out"))
    with pytest.raises(EarlierExportError, match="another run.mcap"):
        BagFrame(tmp_path / "1" / "run.mcap").export(topics=[IMU], output=str(tmp_path / "out"))


def test_concatenated_bags_are_told_apart(bag, other, tmp_path):
    """Their listing had no fingerprint, so any two were the same."""
    from resurrector.core.concatenated import concatenate_bags

    Exporter().export(concatenate_bags([bag, bag]), [IMU], "parquet", tmp_path)
    Exporter().export(concatenate_bags([bag, bag]), [IMU], "parquet", tmp_path)
    with pytest.raises(EarlierExportError):
        Exporter().export(concatenate_bags([bag, other]), [IMU], "parquet", tmp_path)


def test_a_listing_that_names_no_recording_is_not_trusted(bag, tmp_path):
    BagFrame(bag).export(topics=[IMU], output=str(tmp_path))
    listing = read_listing(tmp_path)
    (tmp_path / LISTING).write_text(json.dumps({"files": listing["files"]}))
    with pytest.raises(EarlierExportError, match="doesn't say which recording"):
        BagFrame(bag).export(topics=[IMU], output=str(tmp_path))


def test_a_file_you_put_beside_an_export(bag, tmp_path):
    bf = BagFrame(bag)
    bf.export(topics=[IMU], output=str(tmp_path))
    (tmp_path / "joint_states.parquet").write_text("mine")
    with pytest.raises(EarlierExportError, match=r"joint_states.parquet\. No record says an export wrote it \(0.9.0"):
        bf.export(topics=[JOINTS], output=str(tmp_path))


def test_a_file_put_there_during_the_export_is_kept(tmp_path):
    """The check before the work can be an hour old by the end of it."""
    with pytest.raises(EarlierExportError):
        with output_folder(tmp_path, ["a.csv"]) as folder:
            (folder / "a.csv").write_text("ours")
            (tmp_path / "a.csv").write_text("theirs")
    assert (tmp_path / "a.csv").read_text() == "theirs" and _names(tmp_path) == ["a.csv"]


def test_a_folder_where_a_file_goes_stops_it_before_the_old_files_go(tmp_path):
    _put(tmp_path, {"a.csv": "1", "b.csv": "1"})
    (tmp_path / "b.csv").unlink()
    (tmp_path / "b.csv").mkdir()
    with pytest.raises(IsADirectoryError):
        _put(tmp_path, {"b.csv": "2"}, overwrite=True)
    assert (tmp_path / "a.csv").read_text() == "1"


def test_finder_files_are_not_in_the_way(tmp_path):
    (tmp_path / "imu.zarr").mkdir()
    (tmp_path / "imu.zarr" / ".DS_Store").write_text("x")
    _put(tmp_path, {"imu.zarr/.zgroup": "1"}, ["imu.zarr"])
    assert _names(tmp_path) == ["imu.zarr/.zgroup"]


@pytest.mark.parametrize("name", ["clip.mcap", "clip.csv", "clip.mp4"])
def test_a_named_file_that_is_there_needs_overwrite(bag, other, tmp_path, name):
    """trim_to_mcap replaced any other recording at its output."""
    if name == "clip.mp4":
        pytest.importorskip("cv2")
    out = tmp_path / name
    shutil.copy(other, out)
    before = out.read_bytes()
    topic = "/camera/rgb" if name == "clip.mp4" else IMU
    trim = lambda **kw: trim_to_format(bag, out, 0, 0.5, [topic], name.split(".")[1], **kw)
    with pytest.raises(EarlierExportError, match=f"{name} is there already, so nothing was written"):
        trim()
    assert out.read_bytes() == before
    trim(overwrite=True)
    assert out.read_bytes() != before
    if name == "clip.mcap":
        with pytest.raises(EarlierExportError):
            trim_to_mcap(bag, out, 0, 0.5)
        trim_to_mcap(bag, out, 0, 0.5, overwrite=True)


class TestTheDefaultFolder:
    """`resurrector export a.mcap`, then `resurrector export b.mcap`, no -o."""

    @pytest.fixture
    def run(self, tmp_path, monkeypatch, bag, other):
        from resurrector.cli import undecodable
        from resurrector.cli.main import app

        monkeypatch.chdir(tmp_path)

        def run(command: str, source: Path, *args: str, terminal: bool = True):
            monkeypatch.setattr(undecodable, "_interactive", lambda: terminal)
            return CliRunner().invoke(app, [command, str(source), *args], env={"COLUMNS": "300"})
        return run

    def test_a_terminal_gets_a_folder_of_the_bags_own(self, run, bag, other, tmp_path):
        assert run("export", bag, "-t", IMU).exit_code == 0
        for _ in range(2):  # the second time replaces its own
            r = run("export", other, "-t", IMU)
            assert r.exit_code == 0 and "export holds an export of run1.mcap. This one goes to export-run2." in r.output
            assert "Exported to export-run2" in r.output, r.output
        assert read_listing(tmp_path / "export")["bags"] == ["run1.mcap"]
        assert sorted(p.name for p in tmp_path.iterdir()) == ["export", "export-run2"]
        third = generate_bag(tmp_path / "x" / "run2.mcap", BagConfig(duration_sec=0.2))
        r = run("export", third, "-t", IMU)
        assert r.exit_code == 0 and "Exported to export-run2-2" in r.output, r.output

    def test_a_script_stops(self, run, bag, other, tmp_path):
        """It reads ./export next, which holds the other recording."""
        assert run("export", bag, "-t", IMU, terminal=False).exit_code == 0
        r = run("export", other, "-t", IMU, terminal=False)
        assert r.exit_code == 1 and "export holds an export of run1.mcap, so nothing was written" in r.output, r.output
        assert [p.name for p in tmp_path.iterdir()] == ["export"]

    def test_a_folder_you_named_is_never_swapped(self, run, bag, other, tmp_path):
        assert run("export", bag, "-t", IMU, "-o", "export").exit_code == 0
        r = run("export", other, "-t", IMU, "-o", "export")
        assert r.exit_code == 1 and [p.name for p in tmp_path.iterdir()] == ["export"], r.output

    def test_frames_too(self, run, bag, other, tmp_path):
        assert run("export-frames", bag, "-t", "/camera/rgb").exit_code == 0
        r = run("export-frames", other, "-t", "/camera/rgb")
        assert r.exit_code == 0 and (tmp_path / "frames-run2" / "camera_rgb" / "timestamps.csv").is_file(), r.output


class TestFilesThatAreNotOurs:
    def test_never_deleted(self, tmp_path):
        (tmp_path / "keep.parquet").write_text("theirs")
        _put(tmp_path, {"a.parquet": "1"})
        _put(tmp_path, {"b.parquet": "2"}, overwrite=True)
        assert _names(tmp_path) == ["b.parquet", "keep.parquet"]

    def test_one_that_changed_since_is_kept_and_named(self, tmp_path, caplog):
        _put(tmp_path, {"a.csv": "1"})
        (tmp_path / "a.csv").write_text("edited by hand")
        _put(tmp_path, {"b.csv": "2"}, overwrite=True)
        assert (tmp_path / "a.csv").read_text() == "edited by hand"
        assert "a.csv" in caplog.text and "left alone" in caplog.text

    @pytest.mark.parametrize("escape", ["../outside.csv", "ABSOLUTE"])
    def test_a_listing_cannot_point_outside_the_folder(self, tmp_path, escape):
        """The listing is a file anyone can edit or send you."""
        outside = tmp_path / "outside.csv"
        outside.write_text("1")
        out = tmp_path / "out"
        out.mkdir()
        name = str(outside) if escape == "ABSOLUTE" else escape
        (out / LISTING).write_text(json.dumps({"files": {name: stamp_of(outside)}}))
        assert read_listing(out) and exports_in(out) == [{"files": {}, "topics": []}]
        _put(out, {"a.csv": "1"}, overwrite=True)
        assert outside.exists()

    def test_data_from_before_the_listing_is_named(self, tmp_path, caplog):
        """An export folder made by 0.9 has no listing, so its files can't
        be told from yours; say they are there."""
        (tmp_path / "old_topic.parquet").write_text("x")
        _put(tmp_path, {"a.parquet": "1"})
        assert "old_topic.parquet" in caplog.text

    def test_zarr_store_is_replaced_whole(self, tmp_path):
        """Would catch: an older, longer store's chunks inside the new one."""
        _put(tmp_path, {"imu.zarr/.zgroup": "1", "imu.zarr/x/0": "1", "imu.zarr/x/1": "1"}, ["imu.zarr"])
        _put(tmp_path, {"imu.zarr/.zgroup": "2", "imu.zarr/x/0": "2"}, ["imu.zarr"])
        assert _names(tmp_path) == ["imu.zarr/.zgroup", "imu.zarr/x/0"]

    @pytest.mark.parametrize("overwrite", [False, True])
    def test_what_you_added_to_a_zarr_store_stays(self, tmp_path, caplog, overwrite):
        """A store is opened to add arrays to it. The same export again
        deleted them without a word."""
        out = tmp_path / "out"
        store = {"imu.zarr/.zgroup": "1", "imu.zarr/x/0": "1", "imu.zarr/x/1": "1"}
        _put(out, store, ["imu.zarr"])
        (out / "imu.zarr" / "label").mkdir()
        (out / "imu.zarr" / "label" / "0").write_text("mine")
        _put(out, {"imu.zarr/.zgroup": "2", "imu.zarr/x/0": "2"}, ["imu.zarr"], overwrite=overwrite)
        assert _names(out) == ["imu.zarr/.zgroup", "imu.zarr/label/0", "imu.zarr/x/0"]
        assert (out / "imu.zarr" / "label" / "0").read_text() == "mine"
        assert f"Kept in {out}: imu.zarr/label, which no export wrote" in caplog.text
        _put(out, {"imu.zarr/.zgroup": "3"}, ["imu.zarr"], overwrite=overwrite)  # still yours the time after
        assert _names(out) == ["imu.zarr/.zgroup", "imu.zarr/label/0"]

    def test_an_array_of_the_export_that_you_changed_stays_whole(self, tmp_path):
        """One of its files is yours, so all of them stay."""
        _put(tmp_path, {"imu.zarr/x/0": "1", "imu.zarr/x/1": "1", "imu.zarr/y/0": "1"}, ["imu.zarr"])
        (tmp_path / "imu.zarr" / "x" / "1").write_text("edited")
        _put(tmp_path, {"imu.zarr/y/0": "2"}, ["imu.zarr"], overwrite=True)
        assert _names(tmp_path) == ["imu.zarr/x/0", "imu.zarr/x/1", "imu.zarr/y/0"]

    @pytest.mark.parametrize(("bag", "rows", "hz", "why"), [
        ("B", 3, 1, "it held an export of A"), ("A", 5, 1, "5 instead of 3"), ("A", 3, 2, "other export settings")])
    def test_your_array_beside_rows_it_was_not_made_for(self, tmp_path, caplog, bag, rows, hz, why):
        """Labels for the frames of one recording, in the store of another."""
        out = tmp_path / "out"

        def put(bag, rows, hz, **kw):
            _put(out, {"imu.zarr/timestamp_ns/zarr.json": json.dumps({"shape": [rows]})}, ["imu.zarr"],
                 about={"bags": [bag], "fingerprints": [bag], "settings": {"hz": hz}, "topics": ["/imu"],
                        "tables": {"imu.zarr": "/imu"}}, **kw)

        put("A", 3, 1)
        (out / "imu.zarr" / "label").mkdir()
        (out / "imu.zarr" / "label" / "0").write_text("mine")
        put("A", 3, 1)  # the same rows: it fits
        assert "other ones" not in caplog.text
        before = _names(out)
        with pytest.raises(EarlierExportError) as e:
            put(bag, rows, hz)
        assert _names(out) == before
        if bag == "A":
            said = str(e.value)
            assert f"holds imu.zarr/label, which no export wrote, and the rows of imu.zarr would be other ones ({why})" in said
            assert "Choose another output folder to keep both, or pass overwrite=True (--overwrite) to move it" in said
        put(bag, rows, hz, overwrite=True)
        assert (out / "imu.zarr" / "label" / "0").read_text() == "mine"
        assert f"The rows of imu.zarr are other ones now ({why}" in caplog.text

    def test_a_dataset_folder_with_a_file_you_changed(self, tmp_path):
        """LeRobot reads every file in its folder, so nothing may stay there."""
        _put(tmp_path, {"meta/info": "1", "data/0": "1"}, alone=True)
        (tmp_path / "data" / "0").write_text("edited")
        with pytest.raises(FileExistsError, match=r"files that changed since it was exported \(data/0\)"):
            _put(tmp_path, {"meta/info": "2"}, ["meta", "data"], alone=True, overwrite=True)
        assert (tmp_path / "data" / "0").read_text() == "edited" and (tmp_path / "meta" / "info").read_text() == "1"

    def test_your_array_where_the_new_store_has_one_of_that_name(self, tmp_path):
        _put(tmp_path, {"imu.zarr/.zgroup": "1"}, ["imu.zarr"])
        (tmp_path / "imu.zarr" / "x").mkdir()
        (tmp_path / "imu.zarr" / "x" / "0").write_text("mine")
        new = {"imu.zarr/.zgroup": "2", "imu.zarr/x/0": "2"}
        with pytest.raises(EarlierExportError, match=r"imu.zarr/x/0\. No record says"):
            _put(tmp_path, new, ["imu.zarr"])
        assert (tmp_path / "imu.zarr" / "x" / "0").read_text() == "mine"
        _put(tmp_path, new, ["imu.zarr"], overwrite=True)
        assert (tmp_path / "imu.zarr" / "x" / "0").read_text() == "2"

    @pytest.mark.parametrize("beside", [False, True])
    def test_a_store_no_export_is_known_to_have_made(self, tmp_path, caplog, beside):
        """One from 0.9.0, or in a copied folder without its hidden listing.
        --overwrite deleted what someone had added to it, without a word."""
        if beside:
            _put(tmp_path, {"b.csv": "1"})
        for name in ("x/0", "label/0"):
            (tmp_path / "imu.zarr" / name).parent.mkdir(parents=True)
            (tmp_path / "imu.zarr" / name).write_text("1")
        caplog.clear()
        with pytest.raises(EarlierExportError, match=r"imu.zarr/x/0\. No record says an export wrote them \(0.9.0 and"):
            _put(tmp_path, {"imu.zarr/x/0": "2"}, ["imu.zarr"])
        assert not caplog.messages and (tmp_path / "imu.zarr" / "x" / "0").read_text() == "1"
        _put(tmp_path, {"imu.zarr/x/0": "2"}, ["imu.zarr"], overwrite=True)
        assert _names(tmp_path) == ["imu.zarr/label/0", "imu.zarr/x/0"]
        assert (tmp_path / "imu.zarr" / "x" / "0").read_text() == "2"
        assert f"Kept in {tmp_path}: imu.zarr/label. No record says whether an export wrote that" in caplog.text

    @pytest.mark.parametrize("text", [
        "not json", "[]", '{"files": []}', '{"files": {"a.csv": 3}}', '{"files": {"a.csv": ["1", 2]}}',
        '{"files": {}, "beside": {}}', '{"files": {}, "beside": [3]}', '{"files": {}, "bags": [1]}',
        '{"files": {}, "tables": []}', '{"files": {"a.csv": [1, 2]}}', '{"files": {"a.csv": [1, 2, 3]}}',
        '{"files": {}, "format": ["x"]}', '{"files": {}, "beside": [{"files": {}, "format": {}}]}',
        '{"files": {}, "splits": [["train"]]}', '{"files": {}, "splits": {"train": 1}}', "[" * 200_000,
    ], ids=lambda text: text[:60])
    def test_a_listing_no_export_writes(self, tmp_path, text):
        """Would catch: a traceback in the next export."""
        (tmp_path / LISTING).write_text(text)
        assert read_listing(tmp_path) == {}
        _put(tmp_path, {"b.csv": "1"})
        assert list(read_listing(tmp_path)["files"]) == ["b.csv"]

    @pytest.mark.skipif(os.name == "nt", reason="needs symbolic links")
    def test_a_listed_file_behind_a_link(self, tmp_path):
        """`latest` in the folder may lead to files that aren't its own."""
        elsewhere, out = tmp_path / "elsewhere", tmp_path / "out"
        elsewhere.mkdir()
        (elsewhere / "a.csv").write_text("1")
        _put(out, {"sub/a.csv": "1"})
        shutil.rmtree(out / "sub")
        (out / "sub").symlink_to(elsewhere)
        (out / LISTING).write_text(json.dumps({"files": {"sub/a.csv": stamp_of(elsewhere / "a.csv")}}))
        _put(out, {"b.csv": "1"}, overwrite=True)
        assert (elsewhere / "a.csv").read_text() == "1"

    @pytest.mark.skipif(os.name == "nt", reason="needs symbolic links")
    def test_a_split_folder_that_is_a_link_elsewhere(self, bag, tmp_path):
        """Its files would land where nothing keeps track of them."""
        from resurrector.cli.main import app

        elsewhere, out = tmp_path / "elsewhere", tmp_path / "out"
        elsewhere.mkdir()
        out.mkdir()
        (out / "train").symlink_to(elsewhere)
        r = CliRunner().invoke(app, ["export", str(bag), "-t", IMU, "-o", str(out), "--split", "train=0.8", "--split", "val=0.2"],
                               env={"COLUMNS": "300"})
        assert r.exit_code == 1 and "the folder train in it is a link to another place" in r.output, r.output
        assert "Traceback" not in r.output and not list(elsewhere.iterdir()) and os.listdir(out) == ["train"]


class TestNothingHalfWritten:
    def test_failure_leaves_the_old_export_as_it_was(self, tmp_path):
        out = tmp_path / "deep" / "out"
        with pytest.raises(RuntimeError):
            with output_folder(out, ["a.csv"]) as folder:
                (folder / "a.csv").write_text("half")
                raise RuntimeError
        assert not (tmp_path / "deep").exists()  # the folders it made are gone too

        _put(out, {"a.csv": "whole"})
        with pytest.raises(KeyboardInterrupt):
            with output_folder(out, ["a.csv"]) as folder:
                (folder / "a.csv").write_text("half")
                raise KeyboardInterrupt
        assert _names(out) == ["a.csv"] and (out / "a.csv").read_text() == "whole"

    @pytest.mark.parametrize("fmt", ["parquet", "csv", "hdf5", "numpy"])
    def test_disk_full_part_way(self, bag, tmp_path, fmt, monkeypatch):
        """Every format: the second topic fails, the first isn't left as if
        the export had worked."""
        from resurrector.cli.main import app

        seen = []
        real = TopicView.iter_chunks

        def chunks(self, *args, **kw):
            seen.append(self.name)
            if len(set(seen)) > 1:
                raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC), "x")
            return real(self, *args, **kw)

        monkeypatch.setattr(TopicView, "iter_chunks", chunks)
        out = tmp_path / "out"
        r = CliRunner().invoke(app, ["export", str(bag), "-t", IMU, "-t", JOINTS, "-f", fmt, "-o", str(out)],
                               env={"COLUMNS": "300"})
        assert r.exit_code == 1, r.output
        assert "the disk is full" in r.output and "Traceback" not in r.output, r.output
        assert not out.exists()

    @pytest.mark.parametrize("fmt", ["hdf5", "zarr"])
    def test_disk_full_is_not_a_failed_column(self, bag, tmp_path, fmt, monkeypatch):
        """Would catch: a file without its last columns, "exported with 3
        columns left out", because the disk filled up."""
        module = pytest.importorskip({"hdf5": "h5py", "zarr": "zarr"}[fmt])
        kind, grow = (module.Dataset, "resize") if fmt == "hdf5" else (module.Array, "append")
        real = getattr(kind, grow)
        calls = []

        def full(self, *args, **kw):
            calls.append(1)
            if len(calls) == 3:
                raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))
            return real(self, *args, **kw)

        monkeypatch.setattr(kind, grow, full)
        with pytest.raises(OSError) as e:
            BagFrame(bag).export(topics=[IMU], format=fmt, output=str(tmp_path / "out"))
        assert e.value.errno == errno.ENOSPC
        assert not (tmp_path / "out").exists()

    def test_hdf5_stops_before_the_disk_is_full(self, bag, tmp_path, monkeypatch):
        """HDF5 crashes the process (SIGSEGV) when a write fails, so the
        export has to stop while the file can still be closed. Checked by
        hand on a 12 MB disk image: exit code -11 before, a message after."""
        from resurrector.core import export

        usage = lambda free: lambda path: type("U", (), {"total": 10**9, "free": free})()
        monkeypatch.setattr(export.shutil, "disk_usage", usage(4 * 1024 * 1024))
        with pytest.raises(OSError) as e:
            BagFrame(bag).export(topics=[IMU], format="hdf5", output=str(tmp_path / "out"))
        assert e.value.errno == errno.ENOSPC and not (tmp_path / "out").exists()
        monkeypatch.setattr(export.shutil, "disk_usage", usage(64 * 1024 * 1024))
        BagFrame(bag).export(topics=[IMU], format="hdf5", output=str(tmp_path / "out"))

    @pytest.mark.skipif(os.name == "nt" or os.geteuid() == 0, reason="needs POSIX permissions")
    @pytest.mark.parametrize("command", ["export", "demo", "export-frames"])  # report: test_files_to_write.py
    def test_folder_you_cannot_write_to(self, bag, tmp_path, command):
        """Would catch: a PermissionError traceback."""
        from resurrector.cli.main import app

        locked = tmp_path / "locked"
        locked.mkdir()
        locked.chmod(0o555)
        try:
            args = {"export": ["export", str(bag), "-t", IMU, "-o", str(locked / "out")],
                    "demo": ["demo", "-o", str(locked / "d.mcap")],
                    "export-frames": ["export-frames", str(bag), "-t", "/camera/rgb", "-o", str(locked / "f")]}[command]
            r = CliRunner().invoke(app, args, env={"COLUMNS": "300"})
        finally:
            locked.chmod(0o755)
        assert r.exit_code == 1 and "ermission denied" in r.output and "-o" in r.output, r.output
        assert "Traceback" not in r.output and not isinstance(r.exception, PermissionError)
        assert not list(locked.iterdir())

    @pytest.mark.parametrize("locks", [pytest.param(True, marks=pytest.mark.skipif(os.name == "nt", reason="flock")), False])
    def test_what_a_kill_9_left_goes_with_the_next_export(self, tmp_path, monkeypatch, locks):
        """All of a 50 GB export stayed in a hidden folder that nothing told
        you of, for a day. Without locks that is still so: the export may be
        running."""
        old, new, running = (tmp_path / f"{hidden_folder._HERE}{name}" for name in ("aaa", "bbb", "ccc"))
        another_machines = tmp_path / ".resurrector-partial-ddd"  # on some shared disks a lock is per machine
        for p in (old, new, running, another_machines):
            p.mkdir()
            (p / "x.parquet").write_text("half")
        long_ago = time.time() - 2 * 24 * 3600
        for p in (old / "x.parquet", old):
            os.utime(p, (long_ago, long_ago))
        if not locks:
            def flock(*args):
                raise OSError(errno.ENOTSUP, "Operation not supported")

            if os.name != "nt":
                monkeypatch.setattr(folder_lock.fcntl, "flock", flock)
        in_use = folder_lock.InUse(running)
        _put(tmp_path, {"a.csv": "1"})
        assert not old.exists() and new.exists() is not locks and running.exists() and another_machines.exists()
        in_use.end()
        os.utime(another_machines / "x.parquet", (long_ago, long_ago))
        os.utime(another_machines, (long_ago, long_ago))
        _put(tmp_path, {"a.csv": "2"})
        assert not another_machines.exists()

    @pytest.mark.skipif(os.name == "nt", reason="flock")
    def test_a_running_export_is_not_swept(self, tmp_path):
        """However long it hasn't written anything."""
        with output_folder(tmp_path, ["a.csv"], overwrite=True) as folder:
            (folder / "a.csv").write_text("1")
            long_ago = time.time() - 2 * 24 * 3600
            for p in (folder / "a.csv", folder, folder.parent):
                os.utime(p, (long_ago, long_ago))
            _put(tmp_path, {"b.csv": "2"})
            assert folder.exists()
        assert _names(tmp_path) == ["a.csv"]

    @pytest.mark.parametrize("command", [["export", "-t", IMU, "-f", "csv"], ["export-frames", "-t", "/camera/rgb"]])
    @pytest.mark.parametrize("here", [".", "./"])
    def test_into_the_folder_you_are_in(self, bag, tmp_path, monkeypatch, command, here):
        """`-o .`: "PosixPath('.') has an empty name"."""
        monkeypatch.chdir(tmp_path)
        r = CliRunner().invoke(cli, [command[0], str(bag), *command[1:], "-o", here])
        assert r.exit_code == 0 and len(_names(tmp_path)) >= 1, r.output

    @pytest.mark.skipif(os.name == "nt", reason="Windows doesn't rename a folder with open files in it")
    @pytest.mark.parametrize("again", [False, True])
    @pytest.mark.parametrize("what", ["renamed", "deleted"])
    def test_a_folder_that_goes_away_under_it(self, tmp_path, what, again):
        """"Exported to out", and there was no such folder: the files were in
        a hidden one in the renamed folder. ``again``: Zarr makes its folders
        when it needs them, so the store was there without its first half."""
        out, elsewhere = tmp_path / "out", tmp_path / "elsewhere"
        out.mkdir()
        (out / "mine").write_text("1")
        with pytest.raises(OSError, match="moved or deleted while the export ran") as e:
            with output_folder(out, ["a.zarr"]) as folder:
                (folder / "a.zarr").mkdir()
                (folder / "a.zarr" / "x").write_text("1")
                out.rename(elsewhere) if what == "renamed" else shutil.rmtree(out)
                if again:
                    (folder / "a.zarr").mkdir(parents=True)
                (folder / "a.zarr" / "y").write_text("1")
        assert e.value.filename == str(out) and not out.exists()
        assert not elsewhere.exists() or os.listdir(elsewhere) == ["mine"]

    @pytest.mark.skipif(os.name == "nt", reason="Windows doesn't rename a folder with open files in it")
    @pytest.mark.parametrize("kind", ["folder", "file", "store"])
    @pytest.mark.parametrize("linked", [False, True])
    def test_a_copy_that_takes_its_place(self, tmp_path, kind, linked):
        """The folder was moved to a bigger disk and linked back: "Exported
        to out", with the part of the file that the copy had caught."""
        out, copy, gone = tmp_path / "out", tmp_path / "copy", tmp_path / "gone"
        out.mkdir()
        old = out / ("a.zarr/x" if kind == "store" else "a.csv")
        old.parent.mkdir(exist_ok=True)
        old.write_text("old")
        export = (output_folder(out, ["a.csv"], overwrite=True) if kind == "folder"
                  else output_file(out / old.relative_to(out).parts[0], True))
        with pytest.raises(OSError, match="moved or deleted while the export ran"), export as new:
            new = new / "a.csv" if kind == "folder" else new
            if kind == "store":
                new.mkdir()
                new /= "x"
            with open(new, "w") as f:
                f.write("half")
                f.flush()
                shutil.copytree(out, copy)
                out.rename(gone)
                out.symlink_to(copy) if linked else copy.rename(out)
                f.write(" and the rest")
        for folder in (out, gone):
            assert _names(folder) == [old.relative_to(out).as_posix()], folder
            assert (folder / old.relative_to(out)).read_text() == "old"

    @pytest.mark.skipif(os.name == "nt", reason="Windows doesn't rename a folder with open files in it")
    @pytest.mark.parametrize("how", ["made again", "linked"])
    def test_an_empty_folder_of_yours_stays(self, tmp_path, how):
        """Would catch: the one you made at the old name removed, or those
        above the place that the folder was moved to."""
        out = tmp_path / "out"
        with pytest.raises(OSError, match="stop|moved or deleted"), output_folder(out, ["a.csv"]) as folder:
            (folder / "a.csv").write_text("1")
            if how == "made again":
                out.rename(tmp_path / "gone")
                out.mkdir()
            else:
                (tmp_path / "big" / "runs").mkdir(parents=True)
                out.rename(tmp_path / "big" / "runs" / "out")
                out.symlink_to(tmp_path / "big" / "runs" / "out")
                raise OSError("stop")
        assert os.listdir(tmp_path / "out") == [] and out.is_dir()

    def test_a_new_folder_that_a_failed_export_removes(self, tmp_path, monkeypatch):
        """Of two at once into a new folder, the one that failed removed it
        again while the other was starting: "Invalid argument"."""
        real, calls = hidden_folder._sweep, []

        def sweep(folder):
            calls.append(1)
            if len(calls) < 4:
                folder.rmdir()
                raise OSError([errno.EINVAL, errno.ENOTDIR, errno.EEXIST][len(calls) - 1], "gone again", str(folder))
            real(folder)

        monkeypatch.setattr(hidden_folder, "_sweep", sweep)
        _put(tmp_path / "out", {"a.csv": "1"})
        assert _names(tmp_path) == ["out/a.csv"] and len(calls) == 4

    @pytest.mark.skipif(os.name == "nt", reason="POSIX signals")
    @pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM, signal.SIGHUP])
    def test_a_stopped_command_cleans_up(self, bag, tmp_path, signum):
        """Would catch: a truncated file under its final name after Ctrl-C,
        and temporary files left by `kill` or a closed terminal."""
        out = tmp_path / "out"
        code = (
            "import sys, time\n"
            "from resurrector.core import bag_frame\n"
            "real = bag_frame.TopicView.iter_chunks\n"
            "def slow(self, *a, **k):\n"
            "    for c in real(self, *a, **k):\n"
            "        yield c\n"
            "        print('writing', file=sys.stderr, flush=True)\n"
            # Not one long sleep: Python runs a handler between two calls, so a signal
            # that comes just before the sleep starts waits until it ends.
            "        for _ in range(600): time.sleep(0.1)\n"
            "bag_frame.TopicView.iter_chunks = slow\n"
            "from resurrector.cli.main import app\n"
            "app()\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", code, "export", str(bag), "-t", IMU, "-f", "parquet", "-o", str(out)],
            stderr=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True,
        )
        try:
            lines = []
            while not (lines and lines[-1].startswith("writing")):
                line = proc.stderr.readline()
                assert line, "".join(lines)
                lines.append(line)
            proc.send_signal(signum)
            _, err = proc.communicate(timeout=30)
        finally:
            proc.kill()
        assert proc.returncode == 128 + signum, err
        assert "Export stopped. Nothing was written to" in err and "Traceback" not in err, err
        assert not out.exists()


def _fail_at(monkeypatch, n: int, error: BaseException) -> None:
    """The ``n``-th rename from now fails, or a Ctrl-C comes with it."""
    calls, real = [], os.rename

    def rename(a, b):
        calls.append(1)
        if len(calls) == n:
            raise error
        return real(a, b)

    monkeypatch.setattr(os, "rename", rename)


def test_from_its_start_is_all_of_it(bag, tmp_path):
    """`--start 0` was "another part" of the recording."""
    out = tmp_path / "out"
    for args in ([], ["--start", "0"], ["--start", "0s", "--end", "99999"]):
        r = CliRunner().invoke(cli, ["export", str(bag), "-t", IMU, "-o", str(out), *args], env={"COLUMNS": "300"})
        assert r.exit_code == 0, r.output
    part = BagFrame(bag).time_slice("0.2s", "0.8s")
    part.export(topics=[IMU], output=tmp_path / "part")
    part.time_slice(0).export(topics=[IMU], output=tmp_path / "part")
    with pytest.raises(EarlierExportError, match="an export of another part of run1.mcap"):
        part.export(topics=[IMU], output=out)


def test_a_file_that_is_there_is_refused_before_the_work(tmp_path):
    """A video takes minutes. It was refused when it was done."""
    (tmp_path / "v.mp4").write_text("mine")
    with pytest.raises(EarlierExportError), output_file(tmp_path / "v.mp4", overwrite=False):
        pytest.fail("made it first")


def test_a_card_waits_for_an_export_that_moves_in(tmp_path):
    """It added its line to the listing that the export was replacing."""
    _put(tmp_path, {"a.csv": "1"})
    (tmp_path / "README.md").write_text("card")
    noting = threading.Thread(target=of.note_written, args=(tmp_path / "README.md",))
    with settled(tmp_path):
        noting.start()
        noting.join(0.3)
        assert noting.is_alive() or os.name == "nt"
        listing = read_listing(tmp_path)
    noting.join(30)
    assert "README.md" not in listing["files"] and "README.md" in read_listing(tmp_path)["files"]


class TestTheMoves:
    """The old files leave and the new ones arrive one by one. Whatever stops
    that, the folder holds one whole export: a store without half its chunks
    or a folder without either export was the result before."""

    OLD = {"a.csv": "old", "b.csv": "old", "s.zarr/x/0": "old", "s.zarr/x/1": "old"}
    NEW = {"a.csv": "new", "c.csv": "new", "s.zarr/x/0": "new"}
    WRITES = ["a.csv", "b.csv", "c.csv", "s.zarr"]

    @staticmethod
    def _read(folder: Path) -> dict[str, str]:
        return {n: (folder / n).read_text() for n in _names(folder)}

    @pytest.mark.parametrize("n", range(1, 10))
    def test_one_that_fails_takes_back_the_others(self, tmp_path, monkeypatch, n):
        out = tmp_path / "out"
        _put(out, self.OLD, self.WRITES)
        listing = (out / LISTING).read_text()
        (out / "s.zarr" / "label").write_text("mine")
        with monkeypatch.context() as m, pytest.raises(PermissionError):
            _fail_at(m, n, PermissionError(errno.EACCES, "in use", "x"))
            _put(out, self.NEW, self.WRITES)
        assert self._read(out) == {**self.OLD, "s.zarr/label": "mine"} and (out / LISTING).read_text() == listing
        assert sorted(os.listdir(out)) == sorted(["a.csv", "b.csv", "s.zarr", LISTING])
        _put(out, self.NEW, self.WRITES)
        assert self._read(out) == {**self.NEW, "s.zarr/label": "mine"}

    def test_no_empty_folder_stays_behind(self, tmp_path, monkeypatch):
        """The one a file was about to move to."""
        with pytest.raises(PermissionError):
            _fail_at(monkeypatch, 1, PermissionError(errno.EACCES, "in use", "x"))
            (tmp_path / "mine").write_text("1")
            _put(tmp_path, {"train/a.csv": "1"})
        assert os.listdir(tmp_path) == ["mine"]

    def test_there_are_no_more_moves_than_that(self, tmp_path, monkeypatch):
        """So the test above covers each of them."""
        _put(tmp_path, self.OLD, self.WRITES)
        (tmp_path / "s.zarr" / "label").write_text("mine")
        _fail_at(monkeypatch, 10, PermissionError(errno.EACCES, "in use", "x"))
        _put(tmp_path, self.NEW, self.WRITES)

    def test_what_cannot_be_put_back_is_kept_and_named(self, tmp_path, monkeypatch, caplog):
        _put(tmp_path, {"a.csv": "old", "b.csv": "old"})
        real, calls = os.rename, []

        def rename(a, b):
            calls.append(1)
            if len(calls) >= 5:
                raise PermissionError(errno.EACCES, "in use", str(a))
            return real(a, b)

        with monkeypatch.context() as m, pytest.raises(PermissionError):
            m.setattr(os, "rename", rename)
            _put(tmp_path, {"a.csv": "new", "b.csv": "new"})
        kept = sorted(tmp_path.glob(".resurrector-partial-*/old/*.csv"))
        assert [p.read_text() for p in kept] == ["old", "old"]
        last = caplog.messages[-1]
        assert last.startswith(f"These files of {tmp_path} are in its hidden folder, and go back once it can be written to: ")
        assert last.endswith(f"{kept[0]}, {kept[1]}.")
        long_ago = time.time() - 2 * 24 * 3600
        for p in [q for hidden in tmp_path.glob(".resurrector-partial-*") for q in [*hidden.rglob("*"), hidden]]:
            os.utime(p, (long_ago, long_ago))
        # The first export a day later deleted them. Now it puts them back before anything else.
        with pytest.raises(EarlierExportError, match=r"\(a.csv, b.csv\)"):
            _put(tmp_path, {"c.csv": "new"})
        assert self._read(tmp_path) == {"a.csv": "old", "b.csv": "old"}
        assert "The folder is back as it was before that export" in caplog.text

    def _killed(self, monkeypatch, out, n: int, new=NEW, writes=WRITES) -> None:
        """An export into ``out`` that `kill -9` ends at the ``n``-th move, or
        after the last one, before it says that they are all made."""
        with monkeypatch.context() as m, pytest.raises(SystemExit):
            m.setattr(hidden_folder, "_take_back", lambda *a: None)
            m.setattr(hidden_folder, "_discard", lambda *a: None)
            if n <= 9:
                _fail_at(m, n, SystemExit())
            else:
                m.setattr(Path, "unlink", lambda *a, **kw: sys.exit())
            _put(out, new, writes)

    @pytest.mark.parametrize("n", range(1, 11))
    def test_the_next_export_takes_back_what_kill_9_cut_off(self, tmp_path, monkeypatch, caplog, n):
        """The old files were in a hidden folder that nothing told you of,
        and that the first export a day later deleted."""
        _put(tmp_path, self.OLD, self.WRITES)
        listing = (tmp_path / LISTING).read_text()
        (tmp_path / "s.zarr" / "label").write_text("mine")
        self._killed(monkeypatch, tmp_path, n)
        long_ago = time.time() - 2 * 24 * 3600
        for p in tmp_path.rglob("*"):
            os.utime(p, (long_ago, long_ago))
        with pytest.raises(EarlierExportError):  # the check sees the old files
            _put(tmp_path, {"d.csv": "3"})
        assert self._read(tmp_path) == {**self.OLD, "s.zarr/label": "mine"} and (tmp_path / LISTING).read_text() == listing
        assert not list(tmp_path.glob(".resurrector-partial-*"))
        assert caplog.messages == [f"An export into {tmp_path} was cut off while its files moved in. The folder is back "
                                   f"as it was before that export."]
        _put(tmp_path, self.NEW, self.WRITES)
        assert self._read(tmp_path) == {**self.NEW, "s.zarr/label": "mine"}

    def test_your_file_at_the_name_of_one_that_was_cut_off(self, tmp_path, monkeypatch, caplog):
        """You wrote a.csv again when it was gone. Neither is lost."""
        _put(tmp_path, self.OLD, self.WRITES)
        self._killed(monkeypatch, tmp_path, 5)
        assert not (tmp_path / "a.csv").exists()
        (tmp_path / "a.csv").write_text("mine")
        with pytest.raises(EarlierExportError, match="a.csv, which changed since"):
            _put(tmp_path, self.NEW, self.WRITES)
        [old] = tmp_path.glob(".resurrector-partial-*/old/a.csv")
        assert old.read_text() == "old" and (tmp_path / "a.csv").read_text() == "mine"
        assert f"stay until you move or delete them: {old}." in caplog.text
        _put(tmp_path, self.NEW, self.WRITES, overwrite=True)
        assert old.read_text() == "old"

    def test_a_new_file_you_edited_after_the_cut(self, tmp_path, monkeypatch, caplog):
        _put(tmp_path, {"a.csv": "old", "b.csv": "old"})
        self._killed(monkeypatch, tmp_path, 5, {"a.csv": "new", "b.csv": "new"}, None)
        (tmp_path / "a.csv").write_text("new, edited")
        _put(tmp_path, {"a.csv": "3", "b.csv": "3"})
        assert self._read(tmp_path)["a.csv"] == "3"
        [edited] = tmp_path.glob(".resurrector-partial-*/new/a.csv")
        assert edited.read_text() == "new, edited"
        assert caplog.messages == [f"These files couldn't go back to their names in {tmp_path}, and stay until you move "
                                   f"or delete them: {edited}."]  # said once
        shutil.rmtree(edited.parent.parent)
        _put(tmp_path, {"a.csv": "4", "b.csv": "4"})
        assert self._read(tmp_path) == {"a.csv": "4", "b.csv": "4"} and len(caplog.messages) == 1

    @pytest.mark.parametrize("new", ["old", "new"])
    def test_old_files_you_put_back_yourself(self, tmp_path, monkeypatch, new):
        """The next export took them for the new ones: it deleted them where
        both were the same, and hid them where they weren't."""
        _put(tmp_path, {"a.csv": "old", "b.csv": "old"})
        self._killed(monkeypatch, tmp_path, 6, {"a.csv": new, "b.csv": new}, None)
        for p in tmp_path.glob(".resurrector-partial-*/old/*.csv"):
            os.replace(p, tmp_path / p.name)
        for _ in range(2):
            with pytest.raises(EarlierExportError):
                _put(tmp_path, {"c.csv": "3"})
            assert self._read(tmp_path) == {"a.csv": "old", "b.csv": "old"}
        assert not list(tmp_path.glob(".resurrector-partial-*"))

    def test_a_new_file_you_edited_when_the_list_is_gone(self, tmp_path, monkeypatch, caplog):
        """What the export wrote was only in the list, which moves in too: the
        edit was deleted, and "The folder is back as it was"."""
        _put(tmp_path, {"a.csv": "old"})
        self._killed(monkeypatch, tmp_path, 10, {"a.csv": "new", "b.csv": "new"}, None)
        (tmp_path / "a.csv").write_text("new, edited")
        (tmp_path / LISTING).unlink()
        with pytest.raises(EarlierExportError):
            _put(tmp_path, {"c.csv": "3"})
        [edited] = tmp_path.glob(".resurrector-partial-*/new/a.csv")
        assert edited.read_text() == "new, edited" and (tmp_path / "a.csv").read_text() == "old"
        assert "The folder is back" not in caplog.text and f"stay until you move or delete them: {edited}." in caplog.text

    def test_an_array_you_added_to_a_store_of_its_own(self, tmp_path, monkeypatch, caplog):
        """The same for one Zarr store (`trim`): there was no list."""
        def write(text):
            with output_file(tmp_path / "clip.zarr", True) as partial:
                (partial / "x").mkdir(parents=True)
                (partial / "x" / "0").write_text(text)

        write("old")
        with monkeypatch.context() as m, pytest.raises(SystemExit):
            m.setattr(hidden_folder, "_take_back", lambda *a: None)
            m.setattr(hidden_folder, "_discard", lambda *a: None)
            m.setattr(Path, "unlink", lambda *a, **kw: sys.exit())
            write("new")
        (tmp_path / "clip.zarr" / "labels").mkdir()
        (tmp_path / "clip.zarr" / "labels" / "0").write_text("mine")
        for text in ("3", "4"):
            write(text)
            assert (tmp_path / "clip.zarr" / "x" / "0").read_text() == text
        [labels] = tmp_path.glob(".resurrector-partial-*/new/*/labels/0")
        assert labels.read_text() == "mine"
        assert caplog.messages == [f"These files couldn't go back to their names in {tmp_path}, and stay until you move "
                                   f"or delete them: {labels}."]

    def test_what_the_finder_leaves_is_no_file_of_yours(self, tmp_path, monkeypatch, caplog):
        """Whoever looked for their files in the hidden folder kept it, and
        all of the killed export, for good."""
        _put(tmp_path, {"a.csv": "old"})
        self._killed(monkeypatch, tmp_path, 10, {"a.csv": "new"}, None)
        [hidden] = tmp_path.glob(".resurrector-partial-*")
        for folder in ("old", "new"):
            (hidden / folder / ".DS_Store").write_text("x")
        _put(tmp_path, {"a.csv": "3"})
        assert not hidden.exists() and "couldn't go back" not in caplog.text

    def test_an_earlier_file_someone_deleted(self, tmp_path, monkeypatch, caplog):
        _put(tmp_path, {"a.csv": "old", "b.csv": "old"})
        self._killed(monkeypatch, tmp_path, 10, {"a.csv": "new", "b.csv": "new"}, None)
        [old] = tmp_path.glob(".resurrector-partial-*/old/a.csv")
        old.unlink()
        with pytest.raises(EarlierExportError):
            _put(tmp_path, {"c.csv": "3"})
        assert self._read(tmp_path) == {"a.csv": "new", "b.csv": "old"}
        assert "as it was before that export, but for a.csv (changed or deleted since)." in caplog.text

    def test_a_folder_that_was_renamed_during_the_moves(self, tmp_path, monkeypatch, caplog):
        """It looked empty: all of its files were in its hidden folder."""
        out, keep, real, calls = tmp_path / "out", tmp_path / "keep", os.rename, []
        _put(out, {"a.csv": "old", "b.csv": "old"})

        def rename(a, b):
            calls.append(1)
            if len(calls) == 4:
                real(out, keep)
            return real(a, b)

        with monkeypatch.context() as m, pytest.raises(OSError, match="moved or deleted while the export ran"):
            m.setattr(os, "rename", rename)
            _put(out, {"a.csv": "new", "b.csv": "new"})
        assert self._read(keep) == {"a.csv": "old", "b.csv": "old"} and os.listdir(tmp_path) == ["keep"]
        assert not list(keep.glob(".resurrector-partial-*"))
        assert f"An export into {keep} was cut off while its files moved in. The folder is back" in caplog.text

    @pytest.mark.skipif(os.name == "nt", reason="Windows doesn't rename a folder with open files in it")
    def test_a_copy_that_takes_its_place_at_the_last_move(self, tmp_path, monkeypatch):
        """"Exported to out", from an export whose files the copy may have missed."""
        out, gone, real, calls = tmp_path / "out", tmp_path / "gone", os.rename, []
        _put(out, {"a.csv": "old", "b.csv": "old"})

        def rename(a, b):
            real(a, b)
            calls.append(1)
            if len(calls) == 6:  # the two old files and the listing left, the new ones came
                real(out, gone)
                shutil.copytree(gone, out)

        with monkeypatch.context() as m, pytest.raises(OSError, match="moved or deleted while the export ran"):
            m.setattr(os, "rename", rename)
            _put(out, {"a.csv": "new", "b.csv": "new"})
        assert len(calls) > 6 and self._read(out) == self._read(gone) == {"a.csv": "old", "b.csv": "old"}

    def test_the_earlier_file_put_back_by_hand_is_no_change(self, tmp_path, monkeypatch, caplog):
        """The same export again writes the same content, so only its time tells the two apart."""
        _put(tmp_path, {"a.csv": "same", "b.csv": "old"})
        self._killed(monkeypatch, tmp_path, 10, {"a.csv": "same", "b.csv": "new"}, None)
        [old] = tmp_path.glob(".resurrector-partial-*/old/a.csv")
        os.replace(old, tmp_path / "a.csv")
        with pytest.raises(EarlierExportError):
            _put(tmp_path, {"c.csv": "3"})
        assert self._read(tmp_path) == {"a.csv": "same", "b.csv": "old"}
        assert "The folder is back as it was before that export." in caplog.text

    @pytest.mark.skipif(os.name == "nt", reason="flock")
    def test_moves_on_another_machine(self, tmp_path, monkeypatch):
        """On some shared disks a lock is per machine, and this one is free here."""
        _put(tmp_path, {"a.csv": "old"})
        with monkeypatch.context() as m:
            m.setattr(hidden_folder, "_HERE", ".resurrector-partial-other")
            self._killed(monkeypatch, tmp_path, 3, {"a.csv": "new"}, None)
        [record] = tmp_path.glob(".resurrector-partial-other*/moves.json")
        self._in_use_then_taken_back(monkeypatch, tmp_path, record)

    def _in_use_then_taken_back(self, monkeypatch, folder: Path, record: Path) -> None:
        """Would catch: an export into half of another one, which the
        next one then "took back" together with these new files."""
        monkeypatch.setattr(hidden_folder, "_MOVES_TAKE_SECONDS", 0)
        before = {p: p.read_text() for p in folder.rglob("*") if p.is_file()}
        for new, overwrite in [({"b.csv": "3"}, False), ({"a.csv": "3"}, True)]:
            with pytest.raises(FolderInUseError, match="another export was moving its files in") as e:
                _put(folder, new, overwrite=overwrite)
            assert e.value.filename == str(folder) and e.value.minutes == 10
        assert {p: p.read_text() for p in folder.rglob("*") if p.is_file()} == before
        for ago, minutes in [(595, 1), (290, 6)]:
            os.utime(record, (time.time() - ago,) * 2)
            with pytest.raises(FolderInUseError) as e, settled(folder):
                pass
            assert e.value.minutes == minutes
        os.utime(record, (time.time() - 601,) * 2)
        with settled(folder):
            assert not record.exists() and self._read(folder) == {"a.csv": "old"}

    @pytest.mark.skipif(os.name == "nt", reason="flock")
    @pytest.mark.parametrize("done", ["gone", "gone at the look", "no moves"])
    def test_moves_that_end_while_the_next_export_waits(self, tmp_path, monkeypatch, done):
        """Two exports at once, from two machines: the moves of the first take milliseconds."""
        hidden = tmp_path / ".resurrector-partial-otherabc"
        (hidden / "new").mkdir(parents=True)
        (hidden / "moves.json").write_text(json.dumps({"wrote": {}, "moves": [["b.csv", f"{hidden.name}/new/b.csv"]]}))
        naps = []

        def sleep(seconds):
            naps.append(seconds)
            if len(naps) == 3 and done != "gone at the look":
                shutil.rmtree(hidden) if done == "gone" else (hidden / "moves.json").unlink()

        def read(path, inside, real=hidden_folder._read_record):
            record = real(path, inside)
            if len(naps) == 3 and done == "gone at the look":
                shutil.rmtree(hidden, ignore_errors=True)
            return record

        monkeypatch.setattr(hidden_folder.time, "sleep", sleep)
        monkeypatch.setattr(hidden_folder, "_read_record", read)
        _put(tmp_path, {"a.csv": "1"})
        assert len(naps) == 3 and self._read(tmp_path) == {"a.csv": "1"}

    def test_a_running_export_without_moves_is_not_waited_for(self, tmp_path, monkeypatch):
        """One that runs on another machine, for hours maybe, and hasn't got
        to its moves; and what was left of one whose moves were taken back."""
        hidden, left = tmp_path / ".resurrector-partial-otherabc", tmp_path / ".resurrector-partial-otherdef"
        (hidden / "new").mkdir(parents=True)
        (hidden / "new" / "b.csv").write_text("half")
        (left / "old").mkdir(parents=True)
        (left / "old" / "c.csv").write_text("yours")
        (left / "moves.json").write_text('{"moves": [], "wrote": {}}')
        monkeypatch.setattr(hidden_folder.time, "sleep", lambda seconds: pytest.fail("waited"))
        _put(tmp_path, {"a.csv": "1"})
        assert (tmp_path / "a.csv").read_text() == "1" and (hidden / "new" / "b.csv").read_text() == "half"
        assert (left / "old" / "c.csv").read_text() == "yours"

    def test_ctrl_c_while_it_waits(self, tmp_path):
        """Would catch: ten seconds in which Ctrl-C does nothing."""
        hidden = tmp_path / ".resurrector-partial-otherabc"
        (hidden / "new").mkdir(parents=True)
        (hidden / "moves.json").write_text(json.dumps({"wrote": {}, "moves": [["b.csv", f"{hidden.name}/new/b.csv"]]}))
        checks = []

        def check():
            checks.append(1)
            if len(checks) > 3:
                raise KeyboardInterrupt

        started = time.monotonic()
        with pytest.raises(KeyboardInterrupt), settled(tmp_path, check):
            pass
        assert time.monotonic() - started < 5

    def test_moves_are_taken_back_once(self, tmp_path, monkeypatch, caplog):
        """A file "stays until you move or delete" it. Once you had, the next
        export took the moves back again, and the restored file with them."""
        _put(tmp_path, {"a.csv": "old"})
        self._killed(monkeypatch, tmp_path, 10, {"a.csv": "old", "b.csv": "new", "c.csv": "new"}, None)
        (tmp_path / "a.csv").write_text("edited")
        _put(tmp_path, {"a.csv": "old", "b.csv": "new"})  # and these are exported since
        [edited] = tmp_path.glob(".resurrector-partial-*/new/a.csv")
        shutil.rmtree(edited.parent)
        with pytest.raises(EarlierExportError):
            _put(tmp_path, {"d.csv": "3"})
        assert self._read(tmp_path) == {"a.csv": "old", "b.csv": "new"}
        assert not list(tmp_path.glob(".resurrector-partial-*")) and len(caplog.messages) == 1

    def test_a_new_file_you_edited_with_no_earlier_one(self, tmp_path, monkeypatch, caplog):
        """Nothing has to go back to its name, so it can stay there."""
        new = {"a.csv": "new", "b.csv": "new", "s.zarr/x/0": "new", "t.zarr/x/0": "new"}
        self._killed(monkeypatch, tmp_path, 10, new, [*new][:2] + ["s.zarr", "t.zarr"])
        (tmp_path / "a.csv").write_text("edited")
        (tmp_path / "s.zarr" / "label").write_text("mine")
        (tmp_path / "t.zarr" / ".DS_Store").write_text("")
        _put(tmp_path, {"c.csv": "3"})
        assert self._read(tmp_path) == {"a.csv": "edited", "c.csv": "3", "s.zarr/label": "mine", "s.zarr/x/0": "new"}
        assert "back as it was before that export, but for s.zarr, a.csv (changed or deleted since)." in caplog.text
        assert not list(tmp_path.glob(".resurrector-partial-*"))

    def test_your_file_where_the_folder_of_an_old_one_was(self, tmp_path, monkeypatch, caplog):
        _put(tmp_path, {"train/a.csv": "old"})
        self._killed(monkeypatch, tmp_path, 3, {"train/a.csv": "new"}, None)
        assert not (tmp_path / "train").exists() or not (tmp_path / "train").rmdir()
        (tmp_path / "train").write_text("mine")
        for _ in range(2):
            with pytest.raises((EarlierExportError, NotADirectoryError)):
                _put(tmp_path, {"train/a.csv": "3"})
        [old] = tmp_path.glob(".resurrector-partial-*/old/train/a.csv")
        assert old.read_text() == "old" and (tmp_path / "train").read_text() == "mine"
        assert f"stay until you move or delete them: {old}." in caplog.text

    def test_no_export_into_half_of_two(self, tmp_path, monkeypatch):
        """A new file that can't leave yet (on Windows, one that is open)."""
        _put(tmp_path, {"a.csv": "old", "b.csv": "old"})
        self._killed(monkeypatch, tmp_path, 5, {"a.csv": "new", "b.csv": "new"}, None)
        with monkeypatch.context() as m:
            _fail_at(m, 1, PermissionError(errno.EACCES, "in use", "x"))
            with pytest.raises(PermissionError, match="in use") as e:
                _put(tmp_path, {"a.csv": "3"}, overwrite=True)
        assert e.value.filename == str(tmp_path / "a.csv")
        with pytest.raises(EarlierExportError):
            _put(tmp_path, {"c.csv": "3"})
        assert self._read(tmp_path) == {"a.csv": "old", "b.csv": "old"}

    def test_a_disk_that_is_full_before_the_first_move(self, tmp_path, monkeypatch):
        """The record of the moves was there, empty, so nothing deleted the
        new files: a whole export in a hidden folder on a full disk."""
        _put(tmp_path, {"a.csv": "old"})

        def fsync(fd):
            raise OSError(errno.ENOSPC, "No space left on device")

        with monkeypatch.context() as m, pytest.raises(OSError, match="No space left"):
            m.setattr(os, "fsync", fsync)
            _put(tmp_path, {"a.csv": "new"})
        assert sorted(os.listdir(tmp_path)) == [LISTING, "a.csv"] and self._read(tmp_path) == {"a.csv": "old"}

    def test_a_record_that_leads_out_of_the_folder(self, tmp_path, monkeypatch):
        """It is a file in a folder someone can send you."""
        out = tmp_path / "out"
        hidden = out / f"{hidden_folder._HERE}abc"
        (hidden / "old").mkdir(parents=True)
        (hidden / "old" / "x").write_text("1")
        (tmp_path / "theirs").write_text("1")
        old = f"{hidden.name}/old/x"
        (hidden / "moves.json").write_text(json.dumps({"wrote": {}, "moves": [
            ["../planted", old], [str(tmp_path / "planted"), old], ["taken", "../theirs"], 3, [1, 2], ["a"]]}))
        _put(out, {"a.csv": "1"})
        assert sorted(os.listdir(tmp_path)) == ["out", "theirs"] and "taken" not in os.listdir(out)
        assert (hidden / "old" / "x").exists()

    @pytest.mark.parametrize("record", ['{"moves": [["a.csv", ".resur', "[]", "{}", '{"moves": 3}', '{"moves": [], "wrote": 3}'])
    def test_a_record_that_says_nothing(self, tmp_path, record):
        """No export leaves one: it is whole before the first move."""
        hidden = tmp_path / f"{hidden_folder._HERE}abc"
        (hidden / "new").mkdir(parents=True)
        (hidden / "moves.json").write_text(record)
        _put(tmp_path, {"a.csv": "1"})
        assert sorted(os.listdir(tmp_path)) == [LISTING, "a.csv"]

    @pytest.mark.skipif(os.name == "nt", reason="flock")
    def test_on_a_disk_without_locks_moves_under_way_are_left_alone(self, tmp_path, monkeypatch):
        """They may be another export's, not a dead one's."""
        _put(tmp_path, {"a.csv": "old"})
        self._killed(monkeypatch, tmp_path, 3, {"a.csv": "new"}, None)
        [record] = tmp_path.glob(".resurrector-partial-*/moves.json")

        def flock(*args):
            raise OSError(errno.ENOTSUP, "Operation not supported")

        monkeypatch.setattr(folder_lock.fcntl, "flock", flock)
        self._in_use_then_taken_back(monkeypatch, tmp_path, record)

    def _stop_while(self, monkeypatch, module, name: str) -> None:
        """Ctrl-C twice each time ``module.name`` is called."""
        real = getattr(module, name)

        def stopped(*args, **kw):
            signal.raise_signal(signal.SIGINT)
            signal.raise_signal(signal.SIGINT)
            return real(*args, **kw)

        monkeypatch.setattr(module, name, stopped)

    def test_ctrl_c_while_the_old_files_are_deleted(self, tmp_path, monkeypatch):
        """Deleting an old Zarr store of 3,000 files takes a while. A Ctrl-C
        then said "Nothing was written", a second one left the rest there."""
        _put(tmp_path, self.OLD, self.WRITES)
        self._stop_while(monkeypatch, shutil, "rmtree")
        with pytest.raises(KeyboardInterrupt) as e:
            _put(tmp_path, self.NEW, self.WRITES)
        assert e.value.finished == tmp_path and self._read(tmp_path) == self.NEW

    def test_a_second_ctrl_c_while_the_first_cleans_up(self, tmp_path, monkeypatch):
        _put(tmp_path, {"a.csv": "old"})
        self._stop_while(monkeypatch, shutil, "rmtree")
        with pytest.raises(KeyboardInterrupt) as e, output_folder(tmp_path, ["a.csv"]) as folder:
            (folder / "a.csv").write_text("half")
            raise KeyboardInterrupt
        assert not hasattr(e.value, "finished") and self._read(tmp_path) == {"a.csv": "old"}

    @pytest.mark.skipif(os.name == "nt", reason="POSIX signals")
    @pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGHUP])
    def test_a_python_script_that_is_killed_while_they_move(self, bag, tmp_path, signum):
        """Nothing handles these in a script, so they ended it at once, with
        the files of neither export in place."""
        BagFrame(bag).export(output=tmp_path, topics=[IMU, JOINTS])
        code = (
            "import os, signal, sys\n"
            "real, calls = os.rename, []\n"
            "def rename(a, b):\n"
            "    real(a, b)\n"
            "    calls.append(1)\n"
            "    if len(calls) == 4:\n"
            f"        signal.raise_signal({int(signum)})\n"
            "os.rename = rename\n"
            "from resurrector import BagFrame\n"
            f"BagFrame(sys.argv[1]).export(output=sys.argv[2], topics=['{IMU}', '{JOINTS}'], overwrite=True, downsample_hz=5)\n"
        )
        r = subprocess.run([sys.executable, "-c", code, str(bag), str(tmp_path)], capture_output=True, text=True)
        assert r.returncode == -signum, r.stderr
        assert _names(tmp_path) == ["imu_data.parquet", "joint_states.parquet"]
        assert pl.read_parquet(tmp_path / "imu_data.parquet").height == 5

    @pytest.mark.skipif(os.name == "nt", reason="POSIX signals")
    @pytest.mark.parametrize("fmt", ["parquet", "zarr"])
    @pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM, signal.SIGKILL])
    def test_a_stop_while_they_move(self, bag, tmp_path, caplog, fmt, signum):
        """Ctrl-C and `kill` wait for the last move. After `kill -9` the
        next export puts the old files back first."""
        if fmt == "zarr":
            pytest.importorskip("zarr")
        from resurrector.cli.main import app

        out = tmp_path / "out"
        args = ["export", str(bag), "-t", IMU, "-t", JOINTS, "-f", fmt, "-o", str(out)]
        assert CliRunner().invoke(app, args).exit_code == 0
        first = _names(out)
        code = (
            "import os, sys, time\n"
            "real, calls = os.rename, []\n"
            "def rename(a, b):\n"
            "    real(a, b)\n"
            "    calls.append(1)\n"
            "    if len(calls) == 4:\n"
            "        print('moving', file=sys.stderr, flush=True)\n"
            "        time.sleep(1.5)\n"
            "os.rename = rename\n"
            "from resurrector.cli.main import app\n"
            "app()\n"
        )
        proc = subprocess.Popen([sys.executable, "-c", code, *args], stderr=subprocess.PIPE, stdout=subprocess.DEVNULL,
                                text=True, env={**os.environ, "COLUMNS": "300"})
        try:
            while not (line := proc.stderr.readline()).startswith("moving"):
                assert line
            proc.send_signal(signum)
            _, err = proc.communicate(timeout=30)
        finally:
            proc.kill()
        if signum != signal.SIGKILL:
            assert proc.returncode == 128 + signum, err
            assert f"Export was finished when it was stopped. It is in {out}." in err and "Traceback" not in err, err
            assert _names(out) == first
        r = CliRunner().invoke(app, args, env={"COLUMNS": "300"})
        assert r.exit_code == 0 and _names(out) == first, r.output
        assert ("cut off while its files moved in" in caplog.text) == (signum == signal.SIGKILL)
        rows = BagFrame(bag)[IMU].message_count
        if fmt == "parquet":
            assert pl.read_parquet(out / "imu_data.parquet").height == rows


class TestTwoAtOnce:
    """Each finds what the one before it left, as if they had run in turn."""

    @pytest.fixture(autouse=True)
    def slow_moves(self, monkeypatch):
        """So that all of them are there before the first one is done."""
        for module, name in ((of, "_place"), (of.os, "replace")):
            real = getattr(module, name)
            monkeypatch.setattr(module, name, lambda *args, real=real: (time.sleep(0.2), real(*args))[1])

    @staticmethod
    def _run(*exports) -> list[str]:
        """What each said, "" for one that worked."""
        said, start = [], threading.Barrier(len(exports))

        def run(export):
            start.wait()
            try:
                export()
                said.append("")
            except EarlierExportError as e:
                said.append(e.problem)

        threads = [threading.Thread(target=run, args=(e,)) for e in exports]
        [t.start() for t in threads]
        [t.join() for t in threads]
        return sorted(said)

    def test_topics_side_by_side_are_all_listed(self, bag, tmp_path):
        bf = BagFrame(bag)
        export = lambda topic, fmt: lambda: bf.export(topics=[topic], format=fmt, output=tmp_path)
        assert self._run(export(IMU, "parquet"), export(JOINTS, "parquet"), export(IMU, "csv")) == ["", "", ""]
        listing = read_listing(tmp_path)
        assert sorted([*listing["files"], *files_beside(listing)]) == _names(tmp_path) and len(_names(tmp_path)) == 3

    def test_of_two_recordings_one_is_refused(self, bag, other, tmp_path):
        done, refused = self._run(*(lambda b=b: BagFrame(b).export(topics=[IMU], output=tmp_path) for b in (bag, other)))
        assert done == "" and refused.startswith(f"{tmp_path} holds an export of ")

    def test_of_two_trims_to_one_file_one_is_refused(self, bag, tmp_path):
        """Both said they had written it."""
        out = tmp_path / "clip.csv"
        done, refused = self._run(*(lambda end=end: trim_to_format(bag, out, 0, end, [IMU], "csv") for end in (0.3, 0.6)))
        assert done == "" and refused == f"{out} is there already, so nothing was written."


class TestColumnsThatCantBeWritten:
    """The file is otherwise complete, so it is put in place. Not over an
    earlier export: that one may have every column."""

    @pytest.fixture
    def failing(self, monkeypatch):
        from resurrector.core import export

        def fail(self, topics, output, *args, **kw):
            (output / "imu_data.parquet").write_text("one column short")
            raise export.ExportError([export.ExportColumnFailure(IMU, "x", "can't", "parquet")],
                                     output / "imu_data.parquet", "parquet")
        return lambda: monkeypatch.setattr(export.Exporter, "_write", lambda self, bf, topics, fmt, folder, **kw:
                                           fail(self, topics, folder))

    def test_nothing_there_yet(self, bag, tmp_path, failing):
        from resurrector.core.export import ExportError

        failing()
        with pytest.raises(ExportError, match="column") as e:
            BagFrame(bag).export(topics=[IMU], output=str(tmp_path))
        assert e.value.output == tmp_path / "imu_data.parquet" and e.value.output.read_text() == "one column short"

    @pytest.mark.parametrize("overwrite", [False, True])
    def test_an_earlier_export_there(self, bag, tmp_path, failing, overwrite):
        from resurrector.core.export import ExportError

        BagFrame(bag).export(topics=[IMU], output=str(tmp_path))
        before = (tmp_path / "imu_data.parquet").read_bytes()
        failing()
        with pytest.raises(ExportError, match=f"Nothing was written, so the earlier export in {tmp_path} is as it was"):
            BagFrame(bag).export(topics=[IMU], output=str(tmp_path), overwrite=overwrite)
        assert (tmp_path / "imu_data.parquet").read_bytes() == before and _names(tmp_path) == ["imu_data.parquet"]

    def test_beside_an_earlier_export_it_is_put_in_place(self, bag, tmp_path, failing):
        from resurrector.core.export import ExportError

        BagFrame(bag).export(topics=[JOINTS], output=str(tmp_path))
        failing()
        with pytest.raises(ExportError):
            BagFrame(bag).export(topics=[IMU], output=str(tmp_path))
        assert _names(tmp_path) == ["imu_data.parquet", "joint_states.parquet"]


class TestOutputFile:
    @pytest.mark.parametrize("name", ["clip.csv", "clip.zarr"])
    def test_ctrl_c_as_it_gets_its_name(self, tmp_path, monkeypatch, name):
        """The CLI says "finished" by this, or that nothing was written."""
        out = tmp_path / name
        stop = lambda real: lambda *args, **kw: [signal.raise_signal(signal.SIGINT), real(*args, **kw)][1]
        monkeypatch.setattr(os, "replace", stop(os.replace))
        monkeypatch.setattr(shutil, "rmtree", stop(shutil.rmtree))
        with pytest.raises(KeyboardInterrupt) as e, output_file(out, False) as partial:
            partial.write_text("whole")
        assert e.value.finished == out and _names(tmp_path) == [name] and out.read_text() == "whole"

    def test_two_at_once_do_not_share_a_hidden_file(self, tmp_path):
        out = tmp_path / "clip.mcap"
        with output_file(out, True) as one, output_file(out, True) as two:
            assert one != two and {p.parent.parent.parent for p in (one, two)} == {tmp_path}
            assert {p.suffix for p in (one, two)} == {".partial"}  # for whoever scans the folder for bags now
            one.write_text("1")
            two.write_text("2")
        assert _names(tmp_path) == ["clip.mcap"] and out.read_text() == "1"

    def test_one_that_finished_in_between_is_kept(self, tmp_path):
        out = tmp_path / "clip.mcap"
        with pytest.raises(EarlierExportError):
            with output_file(out, False) as partial:
                partial.write_text("mine")
                out.write_text("theirs")
        assert _names(tmp_path) == ["clip.mcap"] and out.read_text() == "theirs"

    def test_a_failure_leaves_nothing(self, tmp_path):
        out = tmp_path / "new" / "clip.mp4"
        with pytest.raises(RuntimeError):
            with output_file(out, False, suffix=True) as partial:
                assert partial.suffix == ".mp4"
                partial.write_text("half")
                raise RuntimeError
        assert not (tmp_path / "new").exists()

    def test_an_error_names_the_file_that_was_asked_for(self, tmp_path, monkeypatch):
        out = tmp_path / "clip.mcap"

        def refuse(a, b):
            raise PermissionError(errno.EACCES, "in use", str(a), None, str(b))

        monkeypatch.setattr(os, "replace", refuse)
        with pytest.raises(PermissionError) as e, output_file(out, False) as partial:
            partial.write_text("x")
        assert e.value.filename == str(out) and _names(tmp_path) == []
        assert str(e.value) == f"[Errno {errno.EACCES}] in use: '{out}'"  # and not "-> None" after it

    def test_an_older_store_comes_back_if_the_new_one_cannot_move_in(self, tmp_path, monkeypatch):
        """It was deleted first."""
        out = tmp_path / "clip.zarr"
        out.mkdir()
        (out / "a").write_text("old")

        def trim():
            with output_file(out, True) as partial:
                partial.mkdir()
                (partial / "b").write_text("new")

        with monkeypatch.context() as m, pytest.raises(PermissionError):
            _fail_at(m, 2, PermissionError(errno.EACCES, "in use", "x"))
            trim()
        assert _names(tmp_path) == ["clip.zarr/a"]
        trim()
        assert _names(tmp_path) == ["clip.zarr/b"]

    def test_a_folder_is_never_replaced_by_a_file(self, tmp_path):
        out = tmp_path / "clip.mcap"
        out.mkdir()
        (out / "mine").write_text("1")
        with pytest.raises(OSError), output_file(out, True) as partial:
            partial.write_text("x")
        assert _names(tmp_path) == ["clip.mcap/mine"]

    @pytest.mark.parametrize("overwrite", [False, True])
    def test_a_trim_short_of_columns_never_replaces_a_whole_one(self, bag, tmp_path, monkeypatch, overwrite):
        from resurrector.core import export

        out = tmp_path / "clip.csv"
        failures = [export.ExportColumnFailure(IMU, "x", "can't", "csv")]

        def fail(self, bf, topics, fmt, folder, *, name):
            (folder / f"{name}.csv").write_text("short")
            raise export.ExportError(failures, folder / f"{name}.csv", "csv")

        if overwrite:
            out.write_text("whole")
        monkeypatch.setattr(export.Exporter, "_write", fail)
        with pytest.raises(export.ExportError) as e:
            trim_to_format(bag, out, 0, 0.5, [IMU], "csv", overwrite=overwrite)
        assert out.read_text() == ("whole" if overwrite else "short") and _names(tmp_path) == ["clip.csv"]
        assert ("Nothing was written, so the earlier export" in str(e.value)) == overwrite


class TestAVideoOnAFullDisk:
    """OpenCV's writer says nothing when the disk is full: the export called
    a file that no player opens a success, over the one that was there."""

    @pytest.fixture
    def cut_off(self, monkeypatch):
        cv2 = pytest.importorskip("cv2")
        real = cv2.VideoWriter

        class Writer:
            def __init__(self, path, *args):
                self.path, self.real = path, real(path, *args)

            def isOpened(self):
                return self.real.isOpened()

            def write(self, frame):
                self.real.write(frame)

            def release(self):
                self.real.release()
                os.truncate(self.path, os.path.getsize(self.path) // 2)

        monkeypatch.setattr(cv2, "VideoWriter", Writer)

    @pytest.mark.parametrize(("free", "says"), [(10**6, "the disk is full"), (10**12, "opencv wrote 0 of 6 frames")])
    def test_it_fails_and_keeps_the_old_one(self, bag, tmp_path, monkeypatch, cut_off, free, says):
        from resurrector.cli.main import app
        from resurrector.core import export

        out = tmp_path / "clip.mp4"
        out.write_text("the old one")
        monkeypatch.setattr(export.shutil, "disk_usage", lambda path: type("U", (), {"total": 10**12, "free": free})())
        r = CliRunner().invoke(app, ["export-frames", str(bag), "-t", "/camera/rgb", "--video", "-o", str(out),
                                     "--max-frames", "6", "--overwrite"], env={"COLUMNS": "300"})
        assert r.exit_code == 1 and says in r.output and f"Can't write to {out}: " in r.output, r.output
        assert out.read_text() == "the old one" and _names(tmp_path) == ["clip.mp4"]


def test_a_video_whose_length_is_an_estimate(tmp_path, monkeypatch):
    """MPEG files have no frame count. OpenCV guesses one, often off by one."""
    cv2 = pytest.importorskip("cv2")
    from resurrector.core.export import _check_video

    class Capture:
        def __init__(self, path):
            self.left = 6

        def isOpened(self):
            return True

        def get(self, prop):
            return 7.0

        def grab(self):
            self.left -= 1
            return self.left >= 0

        def release(self):
            pass

    monkeypatch.setattr(cv2, "VideoCapture", Capture)
    _check_video(tmp_path / "v.mpg", 6)
    with pytest.raises(OSError, match="wrote 6 of 8 frames"):
        _check_video(tmp_path / "v.mpg", 8)


def test_the_listing_says_what_was_exported(bag, tmp_path):
    BagFrame(bag).export(topics=[IMU], format="csv", output=str(tmp_path))
    listing = read_listing(tmp_path)
    assert listing["format"] == "csv" and listing["topics"] == [IMU]
    assert list(listing["files"]) == ["imu_data.csv"]


@pytest.mark.parametrize("command", ["report", "demo", "contract init", "benchmark"])
def test_single_files_are_replaced_whole(bag, tmp_path, command, monkeypatch):
    """report, demo, contract init and benchmark: a failed write leaves the
    file that was there, and the message names it. Would catch: a cut-off HTML
    or MCAP under its final name, and ".c.json.x1y2.tmp" for the file asked for."""
    from resurrector.cli.main import app

    metrics = tmp_path / "m.json"
    metrics.write_text('[{"name": "message_count"}]')
    out = tmp_path / {"report": "r.html", "demo": "d.mcap"}.get(command, "c.json")
    args = {"report": ["report", str(bag), "-o", str(out), "--overwrite"],
            "demo": ["demo", "--force", "-o", str(out)],
            "contract init": ["contract", "init", str(bag), "-o", str(out), "--overwrite"],
            "benchmark": ["benchmark", str(bag), "--metrics", str(metrics), "--baseline", str(out), "--update-baseline"]}[command]
    old = '{"message_count": 1}'
    out.write_text(old)

    def full(source, *a, **k):
        raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC), str(source))

    monkeypatch.setattr(os, "replace", full)
    r = CliRunner().invoke(app, args, env={"COLUMNS": "300", "NO_COLOR": "1"})
    assert r.exit_code == 1 and "the disk is full" in r.output and "Traceback" not in r.output, r.output
    assert str(out) in r.output and ".tmp" not in r.output, r.output
    assert out.read_text() == old
    assert _names(tmp_path) == sorted([out.name, metrics.name])
