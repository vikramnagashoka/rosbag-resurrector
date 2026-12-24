"""Commands that open a bag answer a bad path with one line, not a traceback.

Before: ``resurrector export missing.mcap`` (and ``info``, ``health``, ...)
ended in a Rich traceback box over ``FileNotFoundError: Bag file not
found``; a file that isn't an MCAP ended in ``InvalidMagic`` or
``struct.error`` tracebacks. Now each prints one line to stderr and exits 1.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.scanner import is_compressed_bag
from tests.fixtures.cli_logging import restored_logging

# Each command with the arguments it needs besides the bag path.
COMMANDS = {
    "info": [],
    "health": [],
    "export": ["-o", "{out}"],
    "quicklook": [],
    "export-frames": ["-t", "/camera/rgb", "-o", "{out}"],
    "report": ["-o", "{out}.md"],
}


@pytest.fixture(autouse=True)
def _logging():
    with restored_logging():
        yield


@pytest.fixture(scope="module")
def good_bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("good") / "good.mcap", BagConfig(duration_sec=0.5))


def _bad_paths(tmp_path, good_bag):
    notes = tmp_path / "notes.mcap"
    notes.write_text("my notes")
    cut = tmp_path / "cut.mcap"
    cut.write_bytes(good_bag.read_bytes()[:2000])
    return {
        "missing": (tmp_path / "missing.mcap", "Bag file not found"),
        "not-mcap": (notes, "Can't read"),
        "cut-off": (cut, "Can't read"),
        "folder": (tmp_path, "is a folder with 2 bags in it: cut.mcap, notes.mcap"),
    }


def _run(*args):
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "2000"})


@pytest.mark.parametrize("command", list(COMMANDS))
@pytest.mark.parametrize("case", ["missing", "not-mcap", "cut-off", "folder"])
def test_bad_bag_path_is_one_line(command, case, tmp_path, good_bag):
    if command == "health" and case == "folder":
        pytest.skip("health scans a directory; covered below")
    path, text = _bad_paths(tmp_path, good_bag)[case]
    extra = [a.format(out=tmp_path / "out") for a in COMMANDS[command]]
    result = _run(command, path, *extra)
    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert text in result.stderr, result.stderr
    assert "Traceback" not in result.output
    assert len(result.stderr.strip().splitlines()) == 1, result.stderr


def test_diff_names_the_bad_bag(tmp_path, good_bag):
    result = _run("diff", good_bag, tmp_path / "missing.mcap")
    assert result.exit_code == 1
    assert "Bag file not found" in result.stderr and "missing.mcap" in result.stderr


def test_health_on_a_directory_reports_the_good_bags(tmp_path, good_bag):
    """One unreadable bag in a directory doesn't stop the others' reports;
    the command still exits 1."""
    (tmp_path / "good.mcap").write_bytes(good_bag.read_bytes())
    (tmp_path / "broken.mcap").write_text("not a bag")
    result = _run("health", tmp_path, "-f", "json")
    assert result.exit_code == 1, result.output
    assert "good.mcap" in result.stdout
    assert "Can't read" in result.stderr and "broken.mcap" in result.stderr


def _ros2_mcap_dir(root, good_bag, files=1):
    """A rosbag2 directory recorded with MCAP storage, as `ros2 bag record` writes it."""
    bag_dir = root / "rosbag2_2026_11_24-10_00_00"
    bag_dir.mkdir(parents=True)
    names = [f"{bag_dir.name}_{i}.mcap" for i in range(files)]
    (bag_dir / "metadata.yaml").write_text(
        "rosbag2_bagfile_information:\n  version: 9\n  storage_identifier: mcap\n"
        "  relative_file_paths:\n" + "".join(f"    - {n}\n" for n in names)
    )
    for n in names:
        (bag_dir / n).write_bytes(good_bag.read_bytes())
    return bag_dir


@pytest.mark.parametrize("command", list(COMMANDS))
def test_ros2_mcap_directory_opens(command, tmp_path, good_bag):
    # Would catch: every command answering "Unsupported file format" for
    # the folder `ros2 bag record` writes by default since Iron.
    bag_dir = _ros2_mcap_dir(tmp_path, good_bag)
    extra = [a.format(out=tmp_path / "out") for a in COMMANDS[command]]
    result = _run(command, bag_dir, *extra)
    assert result.exit_code == 0, result.output
    if command in ("info", "quicklook"):
        # The size is the bag file's, not the directory entry's.
        from resurrector.cli.formatters import format_size
        assert format_size(good_bag.stat().st_size) in result.output, result.output


def test_split_ros2_mcap_directory_names_its_files(tmp_path, good_bag):
    bag_dir = _ros2_mcap_dir(tmp_path, good_bag, files=2)
    result = _run("info", bag_dir)
    assert result.exit_code == 1, result.output
    assert "split into 2 MCAP files" in result.stderr, result.stderr


def _ros2_folder(root, *files, storage="mcap"):
    folder = root / "trip"
    folder.mkdir()
    (folder / "metadata.yaml").write_text(f"rosbag2_bagfile_information:\n  storage_identifier: {storage}\n")
    for name in files:
        (folder / name).write_bytes(b"\x28\xb5\x2f\xfd")
    return folder


def test_a_compressed_recording_says_how_to_decompress_it(tmp_path, good_bag):
    """Would have caught: "Unsupported file format: '.zstd'"."""
    folder = _ros2_folder(tmp_path, "trip_0.mcap.zstd")
    shard = folder / "trip_0.mcap.zstd"
    for path in (folder, shard):
        result = _run("info", path)
        assert result.exit_code == 1 and f"zstd -d {shard}" in result.stderr, result.stderr
    (folder / "metadata.yaml").unlink()
    (folder / "good.mcap").write_bytes(good_bag.read_bytes())
    result = _run("scan", folder, "--db", tmp_path / "index.db")
    assert "Indexed 1 of 2" in result.stdout and f"zstd -d {shard}" in result.stderr


@pytest.mark.parametrize("name,is_one", [("a.mcap.zstd", True), ("A.DB3.ZSTD", True), ("notes.txt.zstd", False),
                                         ("a.mcap.old", False)])
def test_which_names_are_a_compressed_bags(name, is_one):
    assert is_compressed_bag(Path(name)) == is_one


def test_a_split_recording_and_an_empty_folder_say_what_they_are(tmp_path, good_bag):
    folder = _ros2_folder(tmp_path)
    assert "has a metadata.yaml, but no recording beside it" in _run("info", folder).stderr
    for i in range(3):
        (folder / f"trip_{i}.mcap").write_bytes(good_bag.read_bytes())
    assert "trip is split into 3 MCAP files (trip_0.mcap, trip_1.mcap, trip_2.mcap); open one" in _run(
        "info", folder).stderr
    (tmp_path / "nothing").mkdir()
    assert "nothing is a folder with no bags in it" in _run("info", tmp_path / "nothing").stderr
