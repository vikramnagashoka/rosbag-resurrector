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

import polars as pl
import pytest
from typer.testing import CliRunner

from resurrector.core.bag_frame import BagFrame, TopicView
from resurrector.core.exceptions import EarlierExportError
from resurrector.core.export import Exporter
from resurrector.core.output_folder import LISTING, output_folder, read_listing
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

    def test_other_topics_are_refused_and_nothing_changes(self, bag, tmp_path):
        bf = BagFrame(bag)
        bf.export(topics=[IMU, JOINTS], format="parquet", output=str(tmp_path))
        before = {n: (tmp_path / n).stat().st_mtime_ns for n in _names(tmp_path)}
        with pytest.raises(EarlierExportError, match="joint_states.parquet"):
            bf.export(topics=[IMU], format="parquet", output=str(tmp_path))
        assert {n: (tmp_path / n).stat().st_mtime_ns for n in _names(tmp_path)} == before

    def test_overwrite_removes_what_the_earlier_export_left(self, bag, tmp_path, caplog):
        bf = BagFrame(bag)
        bf.export(topics=[IMU, JOINTS], format="parquet", output=str(tmp_path))
        (tmp_path / "notes.txt").write_text("mine")
        bf.export(topics=[IMU], format="csv", output=str(tmp_path), overwrite=True)
        assert _names(tmp_path) == ["imu_data.csv", "notes.txt"]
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
        r = run("-t", IMU)
        assert r.exit_code == 1 and "--overwrite" in r.output and "nothing was written" in r.output, r.output
        r = run("-t", IMU, "--overwrite")
        assert r.exit_code == 0, r.output
        assert _names(out) == ["imu_data.parquet"]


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
        with pytest.raises(EarlierExportError, match=f"{mine.name}, which no earlier export wrote"):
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
