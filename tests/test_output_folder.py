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
import time
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from typer.testing import CliRunner

from resurrector.core.bag_frame import BagFrame, TopicView
from resurrector.core.exceptions import EarlierExportError
from resurrector.core.export import Exporter
from resurrector.core.output_folder import LISTING, files_beside, output_file, output_folder, read_listing
from resurrector.core.trim import trim_to_format, trim_to_mcap
from resurrector.demo.sample_bag import BagConfig, generate_bag

IMU, JOINTS = "/imu/data", "/joint_states"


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
        _put(tmp_path, {"1.0.0/x.tfrecord": "1"}, ["1.0.0"], about={"topics": ["/a", "/b"], "tables": {}})
        with pytest.raises(EarlierExportError, match="holds /a, /b in 1.0.0/x.tfrecord, where this export would write /c,"):
            _put(tmp_path, {"1.0.0/x.tfrecord": "2"}, ["1.0.0"], about={"topics": ["/c"], "tables": {}})
        _put(tmp_path, {"1.0.0/x.tfrecord": "3"}, ["1.0.0"], about={"topics": ["/b", "/c"], "tables": {}})

    def test_a_synced_table_of_other_topics(self, bag, tmp_path):
        """Both are synced.parquet: the second took the first one's place."""
        bf = BagFrame(bag)
        bf.export(topics=[IMU, JOINTS], output=str(tmp_path), sync=True)
        with pytest.raises(EarlierExportError, match="already holds /imu/data, /joint_states in "):
            bf.export(topics=["/lidar/scan", "/camera/rgb"], output=str(tmp_path), sync=True)
        bf.export(topics=[JOINTS, IMU], output=str(tmp_path), sync=True)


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
    with pytest.raises(EarlierExportError, match="joint_states.parquet, which no earlier export wrote, so"):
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
        st = outside.stat()
        name = str(outside) if escape == "ABSOLUTE" else escape
        (out / LISTING).write_text(json.dumps({"files": {name: [st.st_size, st.st_mtime_ns]}}))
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
        assert "Kept in the new store: out/imu.zarr/label, which no export wrote" in caplog.text
        _put(out, {"imu.zarr/.zgroup": "3"}, ["imu.zarr"], overwrite=overwrite)  # still yours the time after
        assert _names(out) == ["imu.zarr/.zgroup", "imu.zarr/label/0"]

    def test_your_array_where_the_new_store_has_one_of_that_name(self, tmp_path):
        _put(tmp_path, {"imu.zarr/.zgroup": "1"}, ["imu.zarr"])
        (tmp_path / "imu.zarr" / "x").mkdir()
        (tmp_path / "imu.zarr" / "x" / "0").write_text("mine")
        new = {"imu.zarr/.zgroup": "2", "imu.zarr/x/0": "2"}
        with pytest.raises(EarlierExportError, match="imu.zarr/x/0, which no earlier export wrote"):
            _put(tmp_path, new, ["imu.zarr"])
        assert (tmp_path / "imu.zarr" / "x" / "0").read_text() == "mine"
        _put(tmp_path, new, ["imu.zarr"], overwrite=True)
        assert (tmp_path / "imu.zarr" / "x" / "0").read_text() == "2"

    def test_a_store_no_export_is_known_to_have_made_goes_whole(self, tmp_path):
        """One from 0.9, say: its old arrays would be mixed into the new one."""
        (tmp_path / "imu.zarr" / "old").mkdir(parents=True)
        (tmp_path / "imu.zarr" / "old" / "0").write_text("1")
        with pytest.raises(EarlierExportError, match="imu.zarr/old/0"):
            _put(tmp_path, {"imu.zarr/x/0": "2"}, ["imu.zarr"])
        _put(tmp_path, {"imu.zarr/x/0": "2"}, ["imu.zarr"], overwrite=True)
        assert _names(tmp_path) == ["imu.zarr/x/0"]

    def test_a_real_zarr_store_with_your_labels(self, bag, tmp_path):
        zarr = pytest.importorskip("zarr")
        bf = BagFrame(bag)
        bf.export(topics=[IMU], format="zarr", output=str(tmp_path))
        zarr.open(str(tmp_path / "imu_data.zarr"), mode="a").create_array("label", data=np.arange(5))
        bf.export(topics=[IMU], format="zarr", output=str(tmp_path))
        group = zarr.open(str(tmp_path / "imu_data.zarr"), mode="r")
        assert group["label"][:].tolist() == [0, 1, 2, 3, 4]
        assert group["timestamp_ns"].shape == (bf[IMU].message_count,)

    @pytest.mark.parametrize("text", [
        "not json", "[]", '{"files": []}', '{"files": {"a.csv": 3}}', '{"files": {"a.csv": ["1", 2]}}',
        '{"files": {}, "beside": {}}', '{"files": {}, "beside": [3]}', '{"files": {}, "bags": [1]}',
        '{"files": {}, "tables": []}', '{"files": {}, "moving": {"a.csv": null}}',
    ])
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
        st = (elsewhere / "a.csv").stat()
        (out / LISTING).write_text(json.dumps({"files": {"sub/a.csv": [st.st_size, st.st_mtime_ns]}}))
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
    @pytest.mark.parametrize("command", ["export", "report", "demo", "export-frames"])
    def test_folder_you_cannot_write_to(self, bag, tmp_path, command):
        """Would catch: a PermissionError traceback."""
        from resurrector.cli.main import app

        locked = tmp_path / "locked"
        locked.mkdir()
        locked.chmod(0o555)
        try:
            args = {"export": ["export", str(bag), "-t", IMU, "-o", str(locked / "out")],
                    "report": ["report", str(bag), "-o", str(locked / "r.html")],
                    "demo": ["demo", "-o", str(locked / "d.mcap")],
                    "export-frames": ["export-frames", str(bag), "-t", "/camera/rgb", "-o", str(locked / "f")]}[command]
            r = CliRunner().invoke(app, args, env={"COLUMNS": "300"})
        finally:
            locked.chmod(0o755)
        assert r.exit_code == 1 and "ermission denied" in r.output and "-o" in r.output, r.output
        assert "Traceback" not in r.output and not isinstance(r.exception, PermissionError)
        assert not list(locked.iterdir())

    def test_what_a_kill_9_left_is_swept_after_a_day(self, tmp_path):
        old, new = tmp_path / ".resurrector-partial-aaa", tmp_path / ".resurrector-partial-bbb"
        for p in (old, new):
            p.mkdir()
            (p / "x.parquet").write_text("half")
        long_ago = time.time() - 2 * 24 * 3600
        for p in (old / "x.parquet", old):
            os.utime(p, (long_ago, long_ago))
        _put(tmp_path, {"a.csv": "1"})
        assert not old.exists()
        assert new.exists()  # maybe another export, running now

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
            "        time.sleep(60)\n"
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

    @pytest.mark.parametrize("n", range(1, 9))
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
        kept = list(tmp_path.glob(".resurrector-partial-*-old/files/*.csv"))
        assert sorted(p.read_text() for p in kept) == ["old", "old"]
        assert all(str(p) in caplog.text for p in kept)

    @pytest.mark.skipif(os.name == "nt", reason="POSIX signals")
    @pytest.mark.parametrize("fmt", ["parquet", "zarr"])
    @pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM, signal.SIGKILL])
    def test_a_stop_while_they_move(self, bag, tmp_path, fmt, signum):
        """Ctrl-C and `kill` wait for the last move. After `kill -9` the
        same command works again."""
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
        assert r.exit_code == 0, r.output
        assert [n for n in _names(out) if not n.startswith(".resurrector-partial-")] == first
        rows = BagFrame(bag)[IMU].message_count
        if fmt == "parquet":
            assert pl.read_parquet(out / "imu_data.parquet").height == rows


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
    def test_two_at_once_do_not_share_a_hidden_file(self, tmp_path):
        out = tmp_path / "clip.mcap"
        with output_file(out, True) as one, output_file(out, True) as two:
            assert one != two and one.parent == two.parent == tmp_path and one.name.startswith(".clip.mcap.")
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
        assert e.value.filename == str(out) and e.value.filename2 is None and _names(tmp_path) == []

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


def test_the_listing_says_what_was_exported(bag, tmp_path):
    BagFrame(bag).export(topics=[IMU], format="csv", output=str(tmp_path))
    listing = read_listing(tmp_path)
    assert listing["format"] == "csv" and listing["topics"] == [IMU]
    assert list(listing["files"]) == ["imu_data.csv"]


@pytest.mark.parametrize("command", ["report", "demo"])
def test_single_files_are_replaced_whole(bag, tmp_path, command, monkeypatch):
    """report -o and demo: a failed write leaves the file that was there.
    Would catch: a cut-off HTML or MCAP under its final name."""
    from resurrector.cli.main import app

    out = tmp_path / ("r.html" if command == "report" else "d.mcap")
    args = {"report": ["report", str(bag), "-o", str(out)],
            "demo": ["demo", "--force", "-o", str(out)]}[command]
    out.write_text("the old one")

    def full(*a, **k):
        raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC), str(out))

    monkeypatch.setattr(os, "replace", full)
    r = CliRunner().invoke(app, args, env={"COLUMNS": "300"})
    assert r.exit_code == 1 and "the disk is full" in r.output and "Traceback" not in r.output, r.output
    assert out.read_text() == "the old one"
    assert [p.name for p in tmp_path.iterdir()] == [out.name]
