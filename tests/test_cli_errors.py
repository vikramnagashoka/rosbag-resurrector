"""CLI error paths answer with one line on stderr and exit 1, not a traceback.

Before: ``resurrector scan missing/`` ended in a Rich traceback over
``FileNotFoundError``; ``--log-file ./logs/scan.log`` crashed when
``./logs`` didn't exist; ``dataset create`` twice and ``dataset add-version``
on an unknown dataset or a used version string traced back in duckdb or
KeyError; ``add-version`` stored a missing bag, ``-f bogus`` or
``--sync bogus`` and failed only at ``dataset export``; and
``search-frames`` loaded CLIP (a ~600 MB download on first use) before
noticing that no frames were indexed. Every command that opens the index
traced back in duckdb when another process held it or --db named a folder.
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys

import pytest
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.core.export import EXPORT_FORMATS
from resurrector.core.sync import _METHODS as SYNC_METHODS
from resurrector.demo.sample_bag import BagConfig, generate_bag

# chmod 000 doesn't stop root, and Windows ignores it.
needs_posix_permissions = pytest.mark.skipif(
    sys.platform == "win32" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="needs POSIX permissions enforced for this user",
)


@pytest.fixture(scope="module")
def good_bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("good") / "good.mcap", BagConfig(duration_sec=0.5))


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    """Commands without --db use RESURRECTOR_HOME; scan also replaces the
    "resurrector" logger's handlers, which would outlive the test."""
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    logger = logging.getLogger("resurrector")
    handlers, level = list(logger.handlers), logger.level
    yield
    for h in logger.handlers:
        if h not in handlers:
            h.close()
    logger.handlers[:] = handlers
    logger.setLevel(level)


def _run(*args):
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "2000"})


def _assert_one_line_error(result, text: str) -> str:
    """Exit 1 through typer.Exit, ``text`` on stderr in a single line, no
    traceback. Returns the line."""
    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert "Traceback" not in result.output
    lines = result.stderr.strip().splitlines()
    assert len(lines) == 1, result.stderr
    assert text in lines[0], lines[0]
    return lines[0]


# --- scan ---------------------------------------------------------------


def test_scan_missing_path(tmp_path):
    # Would catch: FileNotFoundError from scan_path ending in a traceback.
    result = _run("scan", tmp_path / "nope")
    line = _assert_one_line_error(result, "Path does not exist")
    assert "nope" in line
    assert result.stdout == ""


def test_scan_file_that_is_not_a_bag(tmp_path):
    # Would catch: a typo'd file name answered with "No bag files found."
    # and exit 0, as if it were an empty folder.
    notes = tmp_path / "notes.txt"
    notes.write_text("not a bag")
    line = _assert_one_line_error(_run("scan", notes), "notes.txt isn't a bag file")
    for ext in (".mcap", ".bag", ".db3"):
        assert ext in line


def test_scan_empty_folder_still_exits_0(tmp_path):
    # Control: an empty folder is not an error.
    (tmp_path / "empty").mkdir()
    result = _run("scan", tmp_path / "empty")
    assert result.exit_code == 0, result.output
    assert "No bag files found" in result.stdout


def test_scan_names_a_file_that_isnt_mcap(tmp_path):
    # Would catch: "Error indexing fake.mcap: unpack requires a buffer of
    # 8 bytes", which doesn't say the file is the problem, printed on
    # stdout with exit 0, so `resurrector scan fake.mcap && ...` went on.
    (tmp_path / "fake.mcap").write_text("junk")
    result = _run("scan", tmp_path / "fake.mcap", "--db", tmp_path / "index.db")
    _assert_one_line_error(
        result, "Error indexing fake.mcap: it isn't an MCAP file, or it was cut off mid-write")


def test_scan_folder_with_one_bad_bag(tmp_path, good_bag):
    # Control for the exit code: the good bag is indexed, so exit 0. The
    # bad one is named on stderr, and the summary counts this scan, not
    # the whole index.
    folder = tmp_path / "bags"
    folder.mkdir()
    (folder / "good.mcap").write_bytes(good_bag.read_bytes())
    (folder / "junk.mcap").write_text("junk")
    result = _run("scan", folder, "--db", tmp_path / "index.db")
    assert result.exit_code == 0, result.output
    assert "Error indexing junk.mcap: it isn't an MCAP file" in result.stderr
    assert "Indexed 1 of 2 bag(s). The index holds 1." in result.stdout


def test_scan_folder_where_every_bag_fails(tmp_path, good_bag):
    # Would catch: exit 0 and "Indexed 1 bag(s) total" (the count of the
    # whole index, here a bag from an earlier scan) when nothing in this
    # folder could be indexed.
    db = tmp_path / "index.db"
    assert _run("scan", good_bag, "--db", db).exit_code == 0
    folder = tmp_path / "bags"
    folder.mkdir()
    for name in ("a.mcap", "b.mcap"):
        (folder / name).write_text("junk")
    result = _run("scan", folder, "--db", db)
    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit)
    assert "Traceback" not in result.output
    assert result.stderr.count("Error indexing") == 2
    assert "Indexed" not in result.stdout


@needs_posix_permissions
@pytest.mark.parametrize("command", ["scan", "health", "index-frames", "watch"])
def test_unreadable_bag_in_a_folder(command, tmp_path, good_bag):
    # Would catch: PermissionError from the scanner's fingerprint read
    # ending in a traceback. watch exits on its first scan, before the poll
    # loop.
    folder = tmp_path / "bags"
    folder.mkdir()
    locked = folder / "locked.mcap"
    locked.write_bytes(good_bag.read_bytes())
    locked.chmod(0)
    db = () if command == "health" else ("--db", tmp_path / "index.db")  # health reads no index
    try:
        line = _assert_one_line_error(_run(command, folder, *db), "Can't read")
    finally:
        locked.chmod(0o644)
    assert "locked.mcap: permission denied" in line


def _watch(monkeypatch, polls):
    """Run `watch` with scan_path answering from ``polls`` (the first scan,
    then one per poll) and Ctrl+C after the last poll."""
    import time

    import resurrector.ingest.scanner as scanner

    answers = iter(polls)

    def fake_scan(path, full_hash=False):
        answer = next(answers)
        if isinstance(answer, BaseException):
            raise answer
        return answer() if callable(answer) else answer

    sleeps = iter(range(len(polls)))

    def fake_sleep(seconds):
        if next(sleeps) == len(polls) - 1:
            raise KeyboardInterrupt

    monkeypatch.setattr(scanner, "scan_path", fake_scan)
    monkeypatch.setattr(time, "sleep", fake_sleep)


def test_watch_keeps_going_when_a_poll_cant_read_a_bag(tmp_path, monkeypatch):
    # Would catch: a bag dropped in unreadable (or deleted between listing
    # and reading) raising out of the poll loop and ending a long-running
    # watch in a traceback.
    folder = tmp_path / "rec"
    folder.mkdir()
    locked = str(folder / "locked.mcap")
    _watch(monkeypatch, [[], PermissionError(13, "Permission denied", locked), []])
    result = _run("watch", folder, "--db", tmp_path / "index.db")
    assert result.exit_code == 0, result.output
    assert "Traceback" not in result.output
    assert f"Skipped this poll, can't read {locked}: permission denied" in result.stdout
    assert "Stopped watching." in result.stdout  # the poll after it still ran


def test_watch_stops_when_the_folder_is_gone(tmp_path, monkeypatch):
    # The folder itself vanishing isn't one bad poll: say so and exit 1
    # rather than warn every few seconds forever.
    import shutil

    folder = tmp_path / "rec"
    folder.mkdir()

    def gone():
        shutil.rmtree(folder)
        raise FileNotFoundError(f"Path does not exist: {folder}")

    _watch(monkeypatch, [[], lambda: gone(), []])
    result = _run("watch", folder, "--db", tmp_path / "index.db")
    line = _assert_one_line_error(result, "Stopped watching:")
    assert f"{folder} is gone" in line


# --- --log-file ---------------------------------------------------------


def test_log_file_parent_folders_are_created(tmp_path, good_bag):
    # Would catch: logging.FileHandler raising FileNotFoundError for
    # --log-file ./logs/scan.log when ./logs doesn't exist yet.
    log = tmp_path / "logs" / "deeper" / "scan.log"
    result = _run("scan", good_bag, "--db", tmp_path / "index.db", "--log-file", log)
    assert result.exit_code == 0, result.output
    assert log.is_file()


def _log_folder(tmp_path):
    (tmp_path / "logs").mkdir()
    return tmp_path / "logs", "it's a folder"


def _log_under_file(tmp_path):
    (tmp_path / "notes").write_text("a file, not a folder")
    return tmp_path / "notes" / "scan.log", "part of that path is a file, not a folder"


def _log_in_read_only_folder(tmp_path):
    folder = tmp_path / "ro"
    folder.mkdir()
    folder.chmod(0o555)
    return folder / "scan.log", "permission denied"


@pytest.mark.parametrize("case", [
    _log_folder,
    _log_under_file,
    pytest.param(_log_in_read_only_folder, marks=needs_posix_permissions),
], ids=["is-a-folder", "under-a-file", "read-only-folder"])
def test_log_file_that_cant_be_opened(case, tmp_path, good_bag):
    # Would catch: IsADirectoryError / NotADirectoryError / PermissionError
    # from opening the log file ending in a traceback.
    log, reason = case(tmp_path)
    try:
        result = _run("scan", good_bag, "--db", tmp_path / "index.db", "--log-file", log)
    finally:
        for p in tmp_path.iterdir():
            if p.is_dir():
                p.chmod(0o755)
    line = _assert_one_line_error(result, "Can't write the log file")
    assert reason in line and "--log-file" in line
    assert result.stdout == ""  # failed before scanning anything


def test_setup_logging_failure_leaves_logger_as_it_was(tmp_path):
    # Would catch: handlers cleared before the log file failed to open,
    # leaving a library caller that catches the OSError with no logging.
    from resurrector.logging_config import setup_logging

    logger = logging.getLogger("resurrector")
    marker = logging.NullHandler()
    logger.handlers[:] = [marker]
    (tmp_path / "logs").mkdir()
    with pytest.raises(IsADirectoryError if sys.platform != "win32" else OSError):
        setup_logging(log_file=str(tmp_path / "logs"))
    assert logger.handlers == [marker]


# --- dataset ------------------------------------------------------------


@pytest.fixture
def db(tmp_path):
    return tmp_path / "index.db"


def _create(db, name="ds1"):
    result = _run("dataset", "create", name, "--db", db)
    assert result.exit_code == 0, result.output


def test_dataset_create_twice(db):
    # Would catch: duckdb's ConstraintException traceback on a used name.
    _create(db)
    line = _assert_one_line_error(_run("dataset", "create", "ds1", "--db", db),
                                  "Dataset 'ds1' already exists")
    # With --db: plain `dataset list` would show the default index.
    assert f"resurrector dataset list --db {db}" in line


def test_add_version_to_unknown_dataset(db, good_bag):
    # Would catch: KeyError traceback "Dataset 'nosuch' not found. Create it first."
    result = _run("dataset", "add-version", "nosuch", "1.0", "-b", good_bag, "--db", db)
    line = _assert_one_line_error(result, "Dataset 'nosuch' not found")
    # Would catch: hints without --db, which created 'nosuch' in the
    # default index while this add-version kept failing on --db's.
    assert f"resurrector dataset create --db {db} nosuch" in line
    assert f"resurrector dataset list --db {db}" in line


def test_dataset_hints_quote_the_db_path(tmp_path, good_bag):
    db = tmp_path / "my db [1].db"
    result = _run("dataset", "add-version", "nosuch", "1.0", "-b", good_bag, "--db", db)
    line = _assert_one_line_error(result, "Dataset 'nosuch' not found")
    assert f"resurrector dataset create --db '{db}' nosuch" in line


def test_add_version_unknown_dataset_with_a_leading_dash(db, good_bag):
    # The suggested command must not read the name as an option.
    result = _run("dataset", "add-version", "-b", good_bag, "--db", db, "--", "-x", "1.0")
    line = _assert_one_line_error(result, "Dataset '-x' not found")
    # --db before "--", or it would be read as positional arguments.
    assert f"resurrector dataset create --db {db} -- -x" in line


def test_add_version_twice(db, good_bag):
    # Would catch: duckdb's ConstraintException traceback on a used version.
    _create(db)
    args = ("dataset", "add-version", "ds1", "1.0", "-b", good_bag, "--db", db)
    assert _run(*args).exit_code == 0
    line = _assert_one_line_error(_run(*args), "Dataset 'ds1' already has version '1.0'")
    assert "another version string" in line
    assert f"resurrector dataset list --db {db}" in line


def _versions(db, name="ds1"):
    from resurrector.core.dataset import DatasetManager
    mgr = DatasetManager(db)
    try:
        return mgr.get_dataset(name)["versions"]
    finally:
        mgr.close()


def test_add_version_with_a_missing_bag(db, good_bag, tmp_path):
    # Would catch: a missing --bag stored silently, failing only at
    # `dataset export`.
    _create(db)
    result = _run("dataset", "add-version", "ds1", "1.0",
                  "-b", good_bag, "-b", tmp_path / "missing.mcap", "--db", db)
    line = _assert_one_line_error(result, "Bag not found")
    assert "missing.mcap" in line and "good.mcap" not in line
    assert _versions(db) == []


def test_add_version_with_an_unknown_format(db, good_bag):
    # Would catch: -f bogus stored silently. The choices come from the
    # exporter's own list, so a new format shows up here too.
    _create(db)
    result = _run("dataset", "add-version", "ds1", "1.0", "-b", good_bag, "-f", "bogus", "--db", db)
    line = _assert_one_line_error(result, "Unknown export format 'bogus'")
    assert ", ".join(EXPORT_FORMATS) in line
    assert _versions(db) == []


def test_add_version_with_an_unknown_sync_method(db, good_bag):
    # Would catch: --sync bogus stored silently.
    _create(db)
    result = _run("dataset", "add-version", "ds1", "1.0", "-b", good_bag,
                  "--sync", "bogus", "--db", db)
    line = _assert_one_line_error(result, "Unknown sync method 'bogus'")
    assert ", ".join(SYNC_METHODS) in line
    assert _versions(db) == []


def test_dataset_list_shows_version_labels(db, good_bag):
    # The add-version errors point here to see which labels are in use,
    # so the list has to show them, not just a count.
    _create(db)
    for v in ("1.0", "2026-04-28"):
        assert _run("dataset", "add-version", "ds1", v, "-b", good_bag, "--db", db).exit_code == 0
    result = _run("dataset", "list", "--db", db)
    assert result.exit_code == 0, result.output
    assert "1.0" in result.stdout and "2026-04-28" in result.stdout


def test_dataset_export_with_a_moved_bag(db, good_bag, tmp_path):
    # Would catch: FileNotFoundError traceback when a version's bag was
    # moved or deleted after the version was added.
    moved = tmp_path / "moved.mcap"
    moved.write_bytes(good_bag.read_bytes())
    _create(db)
    assert _run("dataset", "add-version", "ds1", "1.0", "-b", moved, "--db", db).exit_code == 0
    moved.unlink()
    result = _run("dataset", "export", "ds1", "1.0", "-o", tmp_path / "out", "--db", db)
    line = _assert_one_line_error(result, "Export failed: Bag file not found")
    assert "moved.mcap" in line and "resurrector dataset add-version" in line


def test_dataset_export_with_a_bag_that_isnt_mcap(db, good_bag, tmp_path):
    # Would catch: a bare "error: unpack requires a buffer of 8 bytes"
    # traceback that named neither the bag nor the problem.
    junk = tmp_path / "junk.mcap"
    junk.write_text("junk")
    _create(db)
    args = ("dataset", "add-version", "ds1", "1.0", "-b", good_bag, "-b", junk, "--db", db)
    assert _run(*args).exit_code == 0
    result = _run("dataset", "export", "ds1", "1.0", "-o", tmp_path / "out", "--db", db)
    line = _assert_one_line_error(
        result, f"Export failed: Can't read {junk}: it isn't an MCAP file, or it was cut off")
    assert f"resurrector dataset add-version --db {db}" in line
    assert not (tmp_path / "out").exists()


# --- an index that can't be opened ---------------------------------------


@pytest.fixture
def held_index(tmp_path):
    """An index file another process holds open read-write, as a running
    `resurrector watch` or a dashboard request does."""
    db = tmp_path / "held.db"
    holder = subprocess.Popen(
        [sys.executable, "-c",
         "import duckdb, sys; c = duckdb.connect(sys.argv[1]); "
         "print('ready', flush=True); sys.stdin.read()", str(db)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    try:
        assert holder.stdout.readline().strip() == "ready"
        yield db, holder.pid
    finally:
        holder.stdin.close()
        holder.wait(timeout=30)


INDEX_COMMANDS = {
    "scan": lambda bag: ("scan", bag),
    "list": lambda bag: ("list",),
    "tag": lambda bag: ("tag", bag),
    "watch": lambda bag: ("watch", bag.parent),
    "index-frames": lambda bag: ("index-frames", bag),
    "search-frames": lambda bag: ("search-frames", "person"),
    "dataset create": lambda bag: ("dataset", "create", "ds1"),
    "dataset add-version": lambda bag: ("dataset", "add-version", "ds1", "1.0", "-b", bag),
    "dataset export": lambda bag: ("dataset", "export", "ds1", "1.0"),
    "dataset list": lambda bag: ("dataset", "list"),
}


@pytest.mark.parametrize("command", INDEX_COMMANDS)
def test_index_held_by_another_process(command, held_index, good_bag):
    # Would catch: duckdb's "IO Error: Could not set lock on file ...
    # Conflicting lock is held" ending in a traceback, in every command
    # that opens the index.
    db, pid = held_index
    result = _run(*INDEX_COMMANDS[command](good_bag), "--db", db)
    line = _assert_one_line_error(result, f"Can't open the index {db}: another process")
    assert "has it open" in line and "--db" in line
    if sys.platform != "win32":
        assert f"(PID {pid})" in line


@pytest.mark.parametrize("command", ["scan", "dataset list"])
def test_db_that_is_a_folder(command, tmp_path, good_bag):
    folder = tmp_path / "indexes"
    folder.mkdir()
    result = _run(*INDEX_COMMANDS[command](good_bag), "--db", folder)
    line = _assert_one_line_error(result, f"Can't open the index {folder}: it's a folder")
    assert f"--db {folder / 'index.db'}" in line


def test_db_under_a_file(tmp_path):
    # The index's folder can't be created (OSError from mkdir, before duckdb).
    (tmp_path / "notes").write_text("a file")
    db = tmp_path / "notes" / "index.db"
    result = _run("dataset", "list", "--db", db)
    _assert_one_line_error(result, f"Can't open the index {db}: part of that path is a file")


def test_db_that_isnt_an_index(tmp_path):
    notes = tmp_path / "notes.db"
    notes.write_text("not a database")
    result = _run("dataset", "list", "--db", notes)
    _assert_one_line_error(result, f"Can't open the index {notes}: it isn't a resurrector index")


# --- frames -------------------------------------------------------------


class _NoClip:
    """Stands in for CLIPEmbedder: building one is the failure."""

    def __init__(self, *args, **kwargs):
        raise AssertionError("CLIP embedder built with no frames indexed")


@pytest.mark.parametrize("extra", [[], ["--clips"]], ids=["frames", "clips"])
def test_search_frames_with_nothing_indexed_skips_clip(extra, db, monkeypatch):
    # Would catch: the query embedded with CLIP (a ~600 MB download on
    # first use) before checking that any frame embeddings exist.
    import resurrector.core.vision as vision

    monkeypatch.setattr(vision, "CLIPEmbedder", _NoClip)
    result = _run("search-frames", "person walking", "--db", db, *extra)
    line = _assert_one_line_error(result, "No bags have CLIP frame embeddings yet")
    assert "resurrector index-frames <bag-path> --db" in line
    assert str(db) in line
    assert result.stdout == ""


@pytest.mark.parametrize("extra", [[], ["--clips"]], ids=["frames", "clips"])
def test_search_frames_with_no_clip_backend(extra, db, monkeypatch):
    # Would catch: the ImportError for a missing [vision] extra ending in a
    # traceback when the index has frames (indexed by another install).
    # Both backends blocked, so CLIPEmbedder raises its own message.
    from resurrector.ingest.indexer import BagIndex

    monkeypatch.setitem(sys.modules, "sentence_transformers", None)
    monkeypatch.setitem(sys.modules, "openai", None)
    monkeypatch.setattr(BagIndex, "count_frame_embeddings", lambda self, bag_id=None: 3)
    result = _run("search-frames", "person", "--db", db, *extra)
    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert "Traceback" not in result.output
    assert result.stderr.startswith("Semantic search needs the [vision] extra")
    assert "rosbag-resurrector[vision]" in result.stderr
    assert "rosbag-resurrector[vision-openai]" in result.stderr


def test_index_frames_missing_path(db, tmp_path):
    # Would catch: "Bag not indexed: nope.mcap. Run 'resurrector scan'
    # first" and exit 0 for a path that doesn't exist (scan then fails on it).
    result = _run("index-frames", tmp_path / "nope.mcap", "--db", db)
    line = _assert_one_line_error(result, "Path does not exist")
    assert "nope.mcap" in line


def test_index_frames_with_a_relative_path(tmp_path, good_bag, monkeypatch):
    # Would catch: "Bag not indexed: good.mcap. Run 'resurrector scan'
    # first" (exit 0) right after `resurrector scan good.mcap`: scan stores
    # the absolute path, and index-frames looked up the path as typed.
    from resurrector.core.vision import FrameSearchEngine

    monkeypatch.chdir(good_bag.parent)
    db = tmp_path / "index.db"
    assert _run("scan", good_bag.name, "--db", db).exit_code == 0
    indexed = []

    def fake_index_bag(self, bag_id, bag_path, **kwargs):
        indexed.append(bag_path)
        return 7

    monkeypatch.setattr(FrameSearchEngine, "index_bag", fake_index_bag)
    result = _run("index-frames", good_bag.name, "--db", db)
    assert result.exit_code == 0, result.output
    assert "Bag not indexed" not in result.output
    assert indexed == [good_bag.resolve()]
    assert "Indexed 7 frames from 1 bag(s)." in result.stdout


def test_index_frames_on_a_bag_that_wasnt_scanned(db, good_bag, monkeypatch):
    # Would catch: exit 0 with "Indexed 0 frames", so a script went on to
    # search-frames; and a hint without the path and --db to scan with.
    from resurrector.core.vision import FrameSearchEngine

    def never(self, *args, **kwargs):
        raise AssertionError("index_bag called for a bag that isn't in the index")

    monkeypatch.setattr(FrameSearchEngine, "index_bag", never)
    line = _assert_one_line_error(_run("index-frames", good_bag, "--db", db), "Bag not indexed: good.mcap")
    assert f"Run resurrector scan {good_bag} --db {db} first" in line


def test_tag_on_a_bag_that_wasnt_scanned(db, good_bag):
    # Would catch: "Run 'resurrector scan' first" on stdout, without the
    # path or the --db this command used.
    line = _assert_one_line_error(_run("tag", good_bag, "--db", db), "Bag not found in index")
    assert f"Run resurrector scan {good_bag} --db {db} first" in line
