"""Exports appear whole, and never beside an older one.

Would catch, each seen before 0.10.0: a truncated Parquet under its final
name after a full disk or Ctrl-C; a second export with ``--split`` into the
same folder leaving the old ``val`` beside the new one; and an export
deleting a file it didn't write.
"""

from __future__ import annotations

import errno
import json
import os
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
from resurrector.core.output_folder import LISTING, output_folder, read_listing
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
