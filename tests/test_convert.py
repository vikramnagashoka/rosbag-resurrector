"""Tests for converting .bag and .db3 recordings to MCAP.

The converters here are small scripts that stand in for ``mcap`` and
``ros2``; tests/test_ros1.py converts real ROS 1 bags.
"""

from __future__ import annotations

import importlib.metadata
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import textwrap
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import pytest

from mcap.writer import Writer

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.ingest import convert
from resurrector.ingest.convert import (
    ConversionError,
    convert_to_mcap,
    needs_conversion,
)
from resurrector.ingest.parser import parse_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.generate_test_bags import BagConfig, generate_bag


class TestNeedsConversion:
    def test_mcap_does_not_need_conversion(self):
        assert not needs_conversion(Path("foo.mcap"))

    def test_bag_needs_conversion(self):
        assert needs_conversion(Path("foo.bag"))

    def test_db3_needs_conversion(self):
        assert needs_conversion(Path("foo.db3"))

    def test_unknown_does_not_need_conversion(self):
        assert not needs_conversion(Path("foo.xyz"))


class TestConvertToMcap:
    def test_mcap_input_returns_same_path(self, tmp_path):
        mcap = tmp_path / "already.mcap"
        mcap.write_bytes(b"x" * 10)
        assert convert_to_mcap(mcap) == mcap

    def test_missing_file_raises(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            convert_to_mcap(tmp_path / "ghost.bag")

    def test_never_onto_the_recording_itself(self, tmp_path):
        """Would have caught: the converted copy replacing the .bag it was made from."""
        bag = tmp_path / "legacy.bag"
        bag.write_bytes(b"x")
        with pytest.raises(ValueError, match="recording being read"):
            convert_to_mcap(bag, tmp_path / "new" / ".." / "legacy.bag")
        assert bag.read_bytes() == b"x"

    def test_missing_converter_says_what_to_install(self, tmp_path, monkeypatch):
        bag = tmp_path / "legacy.bag"
        bag.write_bytes(b"#ROSBAG V2.0\n")
        monkeypatch.setitem(sys.modules, "rosbags.rosbag1", None)  # import raises ImportError
        with patch("resurrector.ingest.convert.shutil.which", return_value=None):
            with pytest.raises(ConversionError) as exc:
                convert_to_mcap(bag)
        assert exc.value.missing == "mcap"
        assert "[ros1]" in str(exc.value) and "https://mcap.dev/guides/cli" in str(exc.value)
        assert list(tmp_path.iterdir()) == [bag]

    def test_converter_failure_surfaced(self, tmp_path):
        bag = tmp_path / "legacy.bag"
        bag.write_bytes(b"#ROSBAG V2.0\n")

        class FakeResult:
            returncode = 1
            stderr = "simulated failure"
            stdout = ""

        with patch("resurrector.ingest.convert.shutil.which", return_value="/bin/mcap"):
            with patch("resurrector.ingest.convert.subprocess.run", return_value=FakeResult()):
                with pytest.raises(ConversionError) as exc:
                    convert_to_mcap(bag)
        assert "failed" in str(exc.value).lower()
        assert "simulated failure" in str(exc.value)


# ---------------------------------------------------------------- with a stand-in converter

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the stand-in converters are POSIX scripts")

METADATA = "rosbag2_bagfile_information:\n  storage_identifier: sqlite3\n"

FAKE_MCAP = """
    out = sys.argv[3]
    open(out, "wb").write(open(SAMPLE, "rb").read()[:SIZE])
"""
FAKE_ROS2 = """
    import json, os, pathlib
    source, options = sys.argv[sys.argv.index("-i") + 1], sys.argv[sys.argv.index("-o") + 1]
    [bag] = json.load(open(options))["output_bags"]
    assert bag["storage_id"] == "mcap" and bag["all"], bag
    if os.path.isdir(source):  # as ros2 does with a compressed recording
        for f in pathlib.Path(source).glob("*.zstd"):
            f.with_suffix("").write_bytes(b"decompressed")
    out = pathlib.Path(bag["uri"])
    out.mkdir()
    (out / (out.name + "_0.mcap")).write_bytes(open(SAMPLE, "rb").read())
"""


class Converter:
    """Puts a stand-in ``mcap`` or ``ros2`` on PATH and counts its runs."""

    def __init__(self, folder: Path, sample: Path, monkeypatch):
        self.folder, self.sample = folder, sample
        self.log = folder / "runs"
        folder.mkdir()
        monkeypatch.setenv("PATH", str(folder))

    def install(self, name: str, body: str, size: int | None = None, exit_code: int = 0, says: str = "") -> None:
        script = self.folder / name
        script.write_text(f"#!{sys.executable}\nimport sys\nSAMPLE, SIZE = {str(self.sample)!r}, {size}\n"
                          f"open({str(self.log)!r}, 'a').write('run\\n')\n{textwrap.dedent(body)}\n"
                          f"print({says!r}, file=sys.stderr)\nsys.exit({exit_code})\n")
        script.chmod(0o755)

    @property
    def runs(self) -> int:
        return len(self.log.read_text().splitlines()) if self.log.exists() else 0


@pytest.fixture
def converter(tmp_path, monkeypatch):
    sample = generate_bag(tmp_path / "sample" / "sample.mcap", BagConfig(duration_sec=0.5))
    return Converter(tmp_path / "bin", sample, monkeypatch)


@pytest.fixture
def folder(tmp_path):
    root = tmp_path / "bags"
    root.mkdir()
    (root / "run.bag").write_bytes(b"#ROSBAG V2.0\n" + b"x" * 100)
    return root


def db3_folder(root: Path, *files: str) -> Path:
    bag = root / "trip"
    bag.mkdir()
    (bag / "metadata.yaml").write_text(METADATA)
    for name in files:
        (bag / name).write_bytes(b"SQLite format 3\0")
    return bag


def recorded_db3(bag: Path, holds_definitions: bool) -> Path:
    """A small rosbag2 folder: as ROS 2 Iron writes it, or as Humble does, without definitions."""
    pytest.importorskip("rosbags")
    from rosbags.rosbag2 import StoragePlugin, Writer
    from rosbags.typesys import Stores, get_typestore

    store = get_typestore(Stores.ROS2_HUMBLE)
    float64 = store.types["std_msgs/msg/Float64"]
    with Writer(bag, version=9, storage_plugin=StoragePlugin.SQLITE3) as writer:
        topic = writer.add_connection("/v", float64.__msgtype__, typestore=store)
        for i in range(3):
            writer.write(topic, 1_700_000_000_000_000_000 + i * 10**8, store.serialize_cdr(float64(i / 2), topic.msgtype))
    if not holds_definitions:
        with closing(sqlite3.connect(next(bag.glob("*.db3")))) as db:
            db.execute("DROP TABLE message_definitions")
            db.execute("UPDATE schema SET schema_version = 3, ros_distro = 'humble'")
            db.commit()
    return bag


def recorded_ros1(path: Path, n: int, sec: int = 1_700_000_000, chunk: int = 1 << 20) -> Path:
    """A ``.bag`` with ``n`` messages from ``sec`` on, at 100 Hz."""
    pytest.importorskip("rosbags")
    from rosbags.rosbag1 import Writer
    from rosbags.typesys import Stores, get_typestore

    store = get_typestore(Stores.ROS1_NOETIC)
    float64 = store.types["std_msgs/msg/Float64"]
    path.unlink(missing_ok=True)
    with Writer(path) as writer:
        writer.chunk_threshold = chunk
        topics = [writer.add_connection(t, float64.__msgtype__, typestore=store) for t in ("/v", "/w")]
        for i in range(n):
            message = store.serialize_ros1(float64(sec % 100 + i / 100), float64.__msgtype__)
            writer.write(topics[i % 3 == 0], sec * 10**9 + i * 10**7, message)
    return path


def _empty_db(path: Path) -> Path:
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE messages(id INTEGER)")
        db.commit()
    return path


def contents(folder: Path) -> dict:
    return {str(p.relative_to(folder)): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


class TestConversionResult:
    def test_copy_is_made_once_and_again_when_the_bag_changes(self, folder, converter):
        """Would have caught: a bag recorded again under the same name still showing the old data."""
        converter.install("mcap", FAKE_MCAP)
        bag = folder / "run.bag"
        for _ in range(3):
            assert BagFrame(bag).message_count
        assert converter.runs == 1 and sorted(p.name for p in folder.iterdir()) == ["run.bag", "run.bag.mcap"]
        os.utime(bag, (1_700_000_000, 1_700_000_000))  # older is a change too: another file was put there
        BagFrame(bag).message_count
        assert converter.runs == 2

    @pytest.mark.parametrize("how", ["exits", "killed"])
    def test_a_conversion_that_fails_leaves_nothing(self, folder, converter, how):
        """Would have caught: a half-written run.mcap taken for the converted bag from then on."""
        converter.install("mcap", FAKE_MCAP + ("import os\n    os.kill(os.getpid(), 9)" if how == "killed" else ""),
                          size=3000, exit_code=1, says="Error: chunk 3 is broken")
        before = contents(folder)
        with pytest.raises(ConversionError, match="broken" if how == "exits" else "mcap convert failed") as e:
            BagFrame(folder / "run.bag").metadata
        assert contents(folder) == before and str(folder / "run.bag") in str(e.value)
        converter.install("mcap", FAKE_MCAP)
        assert BagFrame(folder / "run.bag").message_count  # and the next try works

    def test_another_recording_with_the_same_stem_is_left_alone(self, folder, converter):
        """Would have caught: run.bag opening as the unrelated run.mcap beside it."""
        converter.install("mcap", FAKE_MCAP)
        other = generate_bag(folder / "run.mcap", BagConfig(duration_sec=2.0))
        before = other.read_bytes()
        assert BagFrame(folder / "run.bag").message_count == BagFrame(converter.sample).message_count
        assert other.read_bytes() == before
        assert [f.path.name for f in scan_path(folder)] == ["run.bag", "run.mcap"]

    def test_a_folder_lists_a_bag_and_its_copy_once(self, folder, converter, tmp_path, monkeypatch):
        """Would have caught: two bags in the index, the dashboard and the agent's list after one conversion."""
        converter.install("mcap", FAKE_MCAP)
        trip = db3_folder(folder, "trip_0.db3", "trip_1.db3")
        converter.install("ros2", FAKE_ROS2)
        before = [f.path for f in scan_path(folder)]
        for bag in before:
            BagFrame(bag).metadata
        assert (folder / "trip.db3.mcap").is_file()
        assert [f.path for f in scan_path(folder)] == before == [folder.resolve() / "run.bag", trip.resolve()]
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
        monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
        listed = tools.call("find_bags", {"path": str(folder)}, tools.make_context(tmp_path / "out"))["bags"]
        assert {(Path(b["path"]).name, b["format"], b["topic_count"] > 0) for b in listed} == {
            ("run.bag", "bag", True), ("trip", "db3", True)}

    def test_a_folder_that_cant_be_written_says_so(self, folder, converter):
        if os.geteuid() == 0:
            pytest.skip("root writes anywhere")
        converter.install("mcap", FAKE_MCAP)
        folder.chmod(0o555)
        try:
            with pytest.raises(ConversionError, match="can't be written.*Copy the recording to a folder"):
                BagFrame(folder / "run.bag").metadata
        finally:
            folder.chmod(0o755)


class TestRos2:
    @pytest.mark.parametrize("what", ["folder", "file"])
    def test_db3_goes_through_ros2(self, folder, converter, what):
        converter.install("ros2", FAKE_ROS2)
        bag = db3_folder(folder, "trip_0.db3")
        opened = bag if what == "folder" else bag / "trip_0.db3"
        assert BagFrame(opened).message_count == BagFrame(converter.sample).message_count
        copy = folder / "trip.db3.mcap" if what == "folder" else bag / "trip_0.db3.mcap"
        assert copy.is_file()
        os.utime(bag / "trip_0.db3", (1_700_000_000, 1_900_000_000))
        BagFrame(opened).metadata
        assert converter.runs == 2  # a changed .db3 is converted again

    def test_a_compressed_recording_stays_as_it_is(self, folder, converter):
        """Would have caught: ros2 leaving the decompressed .db3 in the bag's folder."""
        converter.install("ros2", FAKE_ROS2)
        bag = db3_folder(folder, "trip_0.db3.zstd")
        before = contents(bag)
        assert BagFrame(bag).message_count
        assert contents(bag) == before

    def test_without_ros2_a_folder_and_a_file_say_what_to_do(self, folder, converter, monkeypatch, tmp_path):
        """Would have caught: "Unsupported file format: 'trip'" for a rosbag2 folder."""
        monkeypatch.setattr(convert, "ROS_INSTALL_ROOT", tmp_path / "opt-ros")
        bag = db3_folder(folder, "trip_0.db3")
        for path in (bag, bag / "trip_0.db3"):
            with pytest.raises(ConversionError, match="ros2 isn't on PATH. Without ROS 2, convert it") as e:
                BagFrame(path).metadata
            assert e.value.missing == "ros2"
        setup = tmp_path / "opt-ros" / "jazzy" / "setup.bash"
        setup.parent.mkdir(parents=True)
        setup.touch()
        with pytest.raises(ConversionError, match=f"Run source {setup}, then try again"):
            BagFrame(bag).metadata

    @pytest.mark.parametrize("holds_definitions", [True, False])
    @pytest.mark.parametrize("what", ["folder", "file"])
    def test_the_command_without_ros2_works_as_pasted(self, folder, converter, monkeypatch, tmp_path, what,
                                                      holds_definitions):
        """Would have caught: "only ROS 2 can convert a .db3", which left someone without ROS with nothing to do."""
        pytest.importorskip("rosbags.convert")
        monkeypatch.setattr(convert, "ROS_INSTALL_ROOT", tmp_path / "opt-ros")
        trip = recorded_db3(folder / "my trip", holds_definitions)
        path = trip if what == "folder" else next(trip.glob("*.db3"))
        with pytest.raises(ConversionError) as e:
            BagFrame(path).metadata
        [first, *commands] = e.value.why.splitlines()
        assert len(commands) == (2 if holds_definitions else 3)
        assert ("--src-typestore ros2_humble" in commands[0]) is not holds_definitions
        done = subprocess.run(commands[0], shell=True, capture_output=True, text=True)
        assert done.returncode == 0, done.stderr
        copy = first.partition("then open ")[2].rstrip(":")
        assert BagFrame(copy)["/v"].to_polars()["data"].to_list() == [0.0, 0.5, 1.0]
        # A folder that's there already, a failed first try's too, stops it.
        assert commands[1] == f"If it stops with an error, delete {copy} before you run it again."
        assert subprocess.run(commands[0], shell=True, capture_output=True).returncode != 0
        shutil.rmtree(copy)
        assert subprocess.run(commands[0], shell=True, capture_output=True).returncode == 0

    @pytest.mark.parametrize("version", [None, "0.10.9"])
    def test_without_rosbags_the_install_line_comes_first(self, folder, converter, monkeypatch, tmp_path, version):
        """Would catch: a command whose rosbags isn't there, or can't read a .db3 file on its own."""
        def installed(name):
            if version is None:
                raise importlib.metadata.PackageNotFoundError(name)
            return version

        monkeypatch.setattr(convert, "ROS_INSTALL_ROOT", tmp_path / "opt-ros")
        monkeypatch.setattr("resurrector.ingest.convert.importlib.metadata.version", installed)
        install, _ = convert.rosbags_convert()
        assert "rosbag-resurrector[ros1]" in install
        with pytest.raises(ConversionError) as e:
            BagFrame(db3_folder(folder, "trip_0.db3")).metadata
        assert e.value.why.splitlines()[1] == install

    def test_a_copy_that_installs_nothing_runs_it_with_uvx(self, folder, converter, monkeypatch, tmp_path):
        monkeypatch.setattr(convert, "ROS_INSTALL_ROOT", tmp_path / "opt-ros")
        monkeypatch.setattr("resurrector.core.invocation.install_kind", lambda: "frozen")
        with pytest.raises(ConversionError) as e:
            BagFrame(db3_folder(folder, "trip_0.db3")).metadata
        assert "\nuvx --from 'rosbags>=0.11.2' rosbags-convert --src " in e.value.why
        assert "uvx comes with uv: https://" in e.value.why  # it isn't on this PATH

    def test_the_extra_asks_for_the_rosbags_the_command_needs(self):
        text = (Path(__file__).parents[1] / "pyproject.toml").read_text(encoding="utf-8")
        assert f'ros1 = ["rosbags>={".".join(map(str, convert.ROSBAGS_NEEDED))}"]' in text

    @pytest.mark.parametrize("harm, told", [
        (lambda d: d[:20_000], r"is cut off: 20,000 of its [\d,]+ bytes are there\. Copy it again"),
        (lambda d: d[:len(d) // 2] + bytes(8192) + d[len(d) // 2 + 8192:], r"is damaged \(.+\)\. Copy it again"),
        (lambda d: b"not a database at all " * 9, "isn't an SQLite database"),
        (lambda d: b"", r"is empty \(0 bytes\)\."),
    ], ids=["cut", "hole", "other", "empty"])
    def test_a_damaged_db3_says_so(self, folder, converter, harm, told):
        """Would have caught: "ros2 bag convert failed: No storage could be initialized from the inputs.."."""
        converter.install("ros2", "", exit_code=1,
                          says="No storage could be initialized from the inputs.\nclosing.")
        bag = db3_folder(folder, "trip_0.db3", "trip_1.db3")
        good, bad = bag / "trip_0.db3", bag / "trip_1.db3"
        good.unlink()
        with closing(sqlite3.connect(good)) as db:
            db.execute("CREATE TABLE messages(id INTEGER PRIMARY KEY, data BLOB)")
            db.executemany("INSERT INTO messages(data) VALUES (?)", [(bytes(500),)] * 500)
            db.commit()
        # Nothing wrong with the file: then what ros2 said, with one period.
        with pytest.raises(ConversionError, match=r"failed: No storage could be initialized from the inputs\.$"):
            BagFrame(good).metadata
        bad.write_bytes(harm(good.read_bytes()))
        before = contents(bag)
        with pytest.raises(ConversionError, match=f"{re.escape(str(bad))}: it {told}"):
            BagFrame(bad).metadata
        with pytest.raises(ConversionError, match=f"trip: trip_1.db3 {told}"):
            BagFrame(bag).metadata
        assert contents(bag) == before

    @pytest.mark.parametrize("part", ["file", "folder"])
    def test_a_cut_db3_says_so_without_ros2(self, folder, converter, part):
        """Would have caught: "install ROS 2" for a recording that ROS 2 can't read either."""
        bag = db3_folder(folder, "trip_0.db3", "trip_1.db3")
        good, cut = bag / "trip_0.db3", bag / "trip_1.db3"
        for file in (good, cut):
            file.unlink()
            with closing(sqlite3.connect(file)) as db:
                db.execute("CREATE TABLE messages(id INTEGER PRIMARY KEY, data BLOB)")
                db.executemany("INSERT INTO messages(data) VALUES (?)", [(bytes(500),)] * 500)
                db.commit()
        path = cut if part == "file" else bag
        with pytest.raises(ConversionError) as whole:
            BagFrame(path).metadata
        assert "cut off" not in str(whole.value) and "ros2" in str(whole.value).lower()
        size = cut.stat().st_size
        cut.write_bytes(cut.read_bytes()[:size // 2])
        name = "it" if part == "file" else "trip_1.db3"
        told = re.escape(f"{name} is cut off: {size // 2:,} of its {size:,} bytes are there.")
        with pytest.raises(ConversionError, match=told):
            BagFrame(path).metadata

    @pytest.mark.parametrize(("name", "data", "told"), [
        ("run.db3", b"", "is empty (0 bytes)."),
        ("run.db3", b"hello", "isn't an SQLite database, as a .db3 recording is"),
        ("other.bag", b"", "is empty (0 bytes)."),
        ("other.bag", b"hello", "isn't a ROS 1 bag"),
    ])
    @pytest.mark.parametrize("has_tools", [False, True])
    def test_a_file_that_is_no_recording_needs_no_converter(
            self, folder, converter, tmp_path, monkeypatch, name, data, told, has_tools):
        """Would have caught: "install ROS 2 or rosbags" for a file that neither can read."""
        from typer.testing import CliRunner

        from resurrector.bridge.server import create_bridge_app
        from resurrector.cli.main import app

        if has_tools:
            converter.install("mcap", FAKE_MCAP)
            converter.install("ros2", FAKE_ROS2)
        bag = folder / name
        bag.write_bytes(data)
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
        monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
        before = contents(folder)

        def said(*args):
            return CliRunner().invoke(app, [*args, str(bag)], env={"COLUMNS": "400", "NO_COLOR": "1"}).output

        with pytest.raises(ConversionError) as opened:
            BagFrame(bag).metadata
        with pytest.raises(ConversionError) as bridged:
            create_bridge_app(BagFrame(bag))
        tool = tools.call("health_check", {"bag": str(bag)}, tools.make_context(tmp_path / "out"))
        answers = {"python": str(opened.value), "bridge": str(bridged.value), "agent": tool["error"]["message"],
                   "info": said("info"), "health": said("health"), "scan": said("scan")}
        assert {who: told in text and "nstall" not in text for who, text in answers.items()} == dict.fromkeys(answers, True), answers
        assert contents(folder) == before

    def test_a_folder_with_an_empty_part_names_the_part(self, folder, converter):
        bag = db3_folder(folder, "trip_0.db3", "trip_1.db3")
        (bag / "trip_1.db3").write_bytes(b"")
        with pytest.raises(ConversionError, match=r"trip_1.db3 is empty \(0 bytes\)\.$"):
            BagFrame(bag).metadata

    def test_a_ros2_that_crashes(self, folder, converter):
        """Would have caught: "failed: [INFO] Opened database", all it said before the crash."""
        converter.install("ros2", "", exit_code=139, says="[INFO] [1.2] [rosbag2_storage]: Opened database")
        with pytest.raises(ConversionError, match=r"ros2 bag convert failed: exit code 139\.$"):
            convert_to_mcap(_empty_db(folder / "a.db3"))

    def test_a_ros2_that_cant_write_mcap_names_the_package(self, folder, converter, monkeypatch):
        monkeypatch.setenv("ROS_DISTRO", "humble")
        converter.install("ros2", "pass", says="No plugin with storage id 'mcap' found!")
        with pytest.raises(ConversionError, match="sudo apt install ros-humble-rosbag2-storage-mcap") as e:
            BagFrame(db3_folder(folder, "trip_0.db3")).metadata
        assert e.value.missing == "ros2-mcap-plugin"

    def test_a_copy_made_elsewhere_opens_without_ros2(self, folder, converter):
        """The message sends people to another machine, so what comes back has to work."""
        bag = db3_folder(folder, "trip_0.db3")
        (folder / "trip.db3.mcap").write_bytes(converter.sample.read_bytes())  # newer, not the same time
        assert BagFrame(bag).message_count


class TestReplacedRecording:
    """Would catch: a recording moved into the place of another opening as the
    old one's MCAP copy, because it was recorded before that copy was made."""

    @pytest.mark.parametrize("new", [(50, 1_700_000_000), (100, 1_700_000_001), (0, 0), (99, 1_700_000_000)],
                             ids=["shorter", "later", "empty", "one message less"])
    def test_an_older_bag_beside_mcap_converts_copy(self, tmp_path, monkeypatch, new):
        monkeypatch.setenv("PATH", str(tmp_path))  # the [ros1] extra converts
        bag, copy = recorded_ros1(tmp_path / "run.bag", 100), tmp_path / "run.mcap"
        convert_to_mcap(bag, copy)
        os.utime(copy)
        assert parse_bag(bag).path == copy and [f.path.name for f in scan_path(tmp_path)] == ["run.bag"]
        recorded_ros1(bag, *new)
        os.utime(bag, (1_600_000_000, 1_600_000_000))
        assert parse_bag(bag).path.name == "run.bag.mcap"
        assert [f.path.name for f in scan_path(tmp_path)] == ["run.bag", "run.mcap"]
        assert parse_bag(bag).get_metadata().message_count == new[0]

    @pytest.mark.parametrize("record", [recorded_ros1, lambda bag, n: recorded_db3(bag, True)], ids=["bag", "db3"])
    def test_a_copy_that_came_with_another_recording(self, tmp_path, monkeypatch, caplog, record):
        monkeypatch.setenv("PATH", str(tmp_path))
        bag = record(tmp_path / ("run.bag" if record is recorded_ros1 else "run"), 3)
        monkeypatch.setitem(sys.modules, "rosbags.rosbag1", None)  # no converter here
        copy = convert.converted_path(bag)
        for start, opens in ((1_700_000_000, True), (1_700_000_005, False)):
            with open(copy, "wb") as f:
                w = Writer(f)
                w.start()
                channel = w.register_channel("/v", "cdr", w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data"))
                for i in range(3):
                    t = start * 10**9 + i * (10**7 if record is recorded_ros1 else 10**8)
                    w.add_message(channel, t, b"\0\1\0\0" + bytes(8), t)
                w.finish()
            if opens:
                assert parse_bag(bag).path == copy
            else:
                with pytest.raises(ConversionError):
                    parse_bag(bag)
        assert f"{copy.name} holds another recording than {bag.name}" in caplog.text

    @pytest.mark.parametrize("n, chunk", [(0, 100), (1, 100), (1000, 100), (1000, 1 << 20)])
    def test_the_index_of_a_bag_is_read_as_rosbags_reads_it(self, tmp_path, n, chunk):
        pytest.importorskip("rosbags")
        from rosbags.rosbag1 import Reader

        bag = recorded_ros1(tmp_path / "run.bag", n, chunk=chunk)
        with Reader(bag) as reader:
            times = [t for _, t, _ in reader.messages()]
        assert convert._ros1_index(bag) == (n, min(times, default=0), max(times, default=0))
        cut = tmp_path / "cut.bag"
        cut.write_bytes(bag.read_bytes()[:-30])
        assert convert._ros1_index(cut) is None


class TestAgentTools:
    @pytest.fixture
    def ctx(self, tmp_path, monkeypatch):
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
        monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
        monkeypatch.setattr(convert, "ROS_INSTALL_ROOT", tmp_path / "opt-ros")
        return tools.make_context(tmp_path / "out")

    def test_a_recording_that_needs_a_converter_is_not_a_bug(self, folder, converter, ctx):
        """Would have caught: internal_error, "This is a bug in Resurrector", exit 2."""
        bag = db3_folder(folder, "trip_0.db3")
        error = tools.call("bag_summary", {"bag": str(bag)}, ctx)["error"]
        assert error["code"] == "needs_conversion" and "ros2 isn't on PATH" in error["message"]
        assert f"call again with {bag}_mcap" in error["hint"]
        [_, entry] = tools.call("find_bags", {"path": str(folder)}, ctx)["bags"]
        assert entry["path"] == str(bag) and "ros2 isn't on PATH" in entry["hint"]

    def test_run_qc_covers_every_format(self, folder, converter, ctx):
        """Would have caught: 1 bag of 3 checked, and no word about the other two."""
        generate_bag(folder / "ok.mcap", BagConfig(duration_sec=1.5))
        converter.install("mcap", FAKE_MCAP)
        db3_folder(folder, "trip_0.db3")
        result = tools.call("run_qc", {"path": str(folder)}, ctx)
        issues = {Path(b["bag_path"]).name: [i["code"] for i in b["issues"]] for b in result["bags"]}
        assert set(issues) == {"ok.mcap", "run.bag", "trip"} and issues["trip"] == ["bag_unreadable"]
        assert "bag_unreadable" not in issues["run.bag"]
