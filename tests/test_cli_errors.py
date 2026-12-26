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
import re
import shutil
import subprocess
import sys

import pytest
import typer.main
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.core.export import EXPORT_FORMATS
from resurrector.core.invocation import command_line
from resurrector.core.sync import SYNC_METHODS
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.indexer import BagIndex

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
        result, "Error indexing fake.mcap: it isn't an MCAP file")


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
@pytest.mark.parametrize("command", ["scan", "health", "index-frames"])
def test_unreadable_bag_in_a_folder(command, tmp_path, good_bag):
    # Would catch: PermissionError from the scanner's fingerprint read
    # ending in a traceback. The only bag can't be read, so exit 1.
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
    assert "locked.mcap: permission denied. Skipped it." in line


@needs_posix_permissions
def test_open_bag_says_permission_denied(tmp_path, good_bag):
    # Would catch: "Can't read run2: it isn't an MCAP file, or it was cut
    # off mid-write ([Errno 13] Permission denied: ...)" for a rosbag2 folder
    # whose .mcap this user can't read (Click checks only the folder).
    bag = tmp_path / "run2"
    bag.mkdir()
    (bag / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: mcap\n")
    shard = bag / "run2_0.mcap"
    shard.write_bytes(good_bag.read_bytes())
    shard.chmod(0)
    try:
        line = _assert_one_line_error(_run("info", bag), "Can't read")
    finally:
        shard.chmod(0o644)
    assert line == f"Can't read {shard}: permission denied"


def test_open_bag_on_a_file_too_short_to_be_an_mcap(tmp_path):
    # Control: the reader's seek past the start of a short file is an
    # OSError (EINVAL) too, and says the file was cut off.
    short = tmp_path / "short.mcap"
    short.write_bytes(b"\x89MCAP0\r\n")
    line = _assert_one_line_error(_run("info", short), "Can't read")
    assert "cut off or damaged, or is still being recorded" in line and "mcap recover" in line


@pytest.fixture
def folder_with_a_locked_bag(tmp_path, good_bag):
    """bags/good.mcap and bags/locked.mcap (chmod 000), plus bags/sub/ (chmod 000) holding a bag."""
    folder = tmp_path / "bags"
    (folder / "sub").mkdir(parents=True)
    (folder / "good.mcap").write_bytes(good_bag.read_bytes())
    (folder / "sub" / "inner.mcap").write_bytes(good_bag.read_bytes())
    locked = folder / "locked.mcap"
    locked.write_bytes(good_bag.read_bytes())
    locked.chmod(0)
    (folder / "sub").chmod(0)
    yield folder
    locked.chmod(0o644)
    (folder / "sub").chmod(0o755)


def _skipped_lines(result):
    return [line for line in result.stderr.splitlines() if "Can't read" in line]


@needs_posix_permissions
def test_scan_skips_what_it_cant_read_and_indexes_the_rest(folder_with_a_locked_bag, tmp_path):
    # Would catch: one unreadable bag (or subfolder: 3.10-3.12 raise on it,
    # 3.13+ dropped it without a word) stopping the scan of the whole folder.
    db = tmp_path / "index.db"
    result = _run("scan", folder_with_a_locked_bag, "--db", db)
    assert result.exit_code == 0, result.output
    assert "Traceback" not in result.output
    skipped = _skipped_lines(result)
    assert len(skipped) == 2, result.stderr
    assert any(line.endswith("locked.mcap: permission denied. Skipped it.") for line in skipped)
    assert any("Can't read folder " in line and line.endswith("sub: permission denied. Skipped it.")
               for line in skipped)
    # The locked folder is named but isn't counted as a bag: it may hold none.
    assert "Indexed 1 of 2 bag(s). The index holds 1." in result.stdout


@needs_posix_permissions
@pytest.mark.parametrize("with_bag", [True, False], ids=["bag-and-lost+found", "only-lost+found"])
def test_a_locked_folder_is_not_a_failed_bag(tmp_path, good_bag, with_bag):
    # Would catch: every ext4 mount root's chmod-000 lost+found counted as
    # a bag that failed, so `scan /mnt/data` said "Indexed 1 of 2", health
    # exited 1 with every bag healthy, and a drive holding no bags made
    # scan exit 1 instead of "No bag files found."
    folder = tmp_path / "mnt"
    (folder / "lost+found").mkdir(parents=True)
    if with_bag:
        (folder / "a.mcap").write_bytes(good_bag.read_bytes())
    (folder / "lost+found").chmod(0)
    try:
        scan = _run("scan", folder, "--db", tmp_path / "index.db")
        health = _run("health", folder, "--format", "json")
    finally:
        (folder / "lost+found").chmod(0o755)
    assert scan.exit_code == 0, scan.output
    assert [line.split("Can't read ")[1] for line in _skipped_lines(scan)] == [
        f"folder {folder / 'lost+found'}: permission denied. Skipped it."]
    if with_bag:
        assert "Indexed 1 of 1 bag(s)." in scan.stdout
        assert health.exit_code == 0, health.output
    else:
        assert "No bag files found." in scan.stdout


@needs_posix_permissions
def test_health_reports_the_readable_bags_and_exits_1(folder_with_a_locked_bag):
    # Health exits 1 when any bag can't be read (as for a bag that isn't an
    # MCAP), but the readable one still gets its report. Would also catch
    # the unreadable one left out of the JSON, which then looks complete.
    result = _run("health", folder_with_a_locked_bag, "--format", "json")
    assert result.exit_code == 1, result.output
    assert len(_skipped_lines(result)) == 2, result.stderr
    import json

    good, locked = (str((folder_with_a_locked_bag / name).resolve()) for name in ("good.mcap", "locked.mcap"))
    bags = json.loads(result.stdout)
    assert set(bags) == {good, locked}
    assert bags[good]["score"] == 100 and "error" not in bags[good]
    assert bags[locked]["score"] is None and "permission denied" in bags[locked]["error"]


@pytest.mark.parametrize("args", [("--json", "-"), ("--format", "json")])
def test_health_json_of_one_unreadable_bag_has_an_entry(tmp_path, good_bag, args):
    """Would catch: nothing on stdout, which no script can parse, where a folder gives an entry."""
    bag = tmp_path / "cut.mcap"
    bag.write_bytes(good_bag.read_bytes()[:3000])
    result = _run("health", bag, *args)
    assert result.exit_code == 1 and "cut.mcap" in result.stderr
    import json

    (path, entry), = json.loads(result.stdout).items()
    assert path == str(bag.resolve()) and entry["score"] is None and "cut off or damaged" in entry["error"]


@needs_posix_permissions
def test_index_frames_goes_on_past_an_unreadable_bag(folder_with_a_locked_bag, tmp_path, monkeypatch):
    from resurrector.core.vision import FrameSearchEngine, TopicIndexResult

    db = tmp_path / "index.db"
    assert _run("scan", folder_with_a_locked_bag, "--db", db).exit_code == 0
    monkeypatch.setattr(FrameSearchEngine, "index_topics",
                        lambda self, bag_id, bag_path, **kw: [TopicIndexResult("/cam", indexed=5, sampled=5)])
    result = _run("index-frames", folder_with_a_locked_bag, "--db", db)
    assert result.exit_code == 0, result.output
    assert len(_skipped_lines(result)) == 2, result.stderr
    assert "Indexed 5 frames from 1 bag(s)." in result.stdout


def _stop_after_polls(monkeypatch, polls, between=lambda n: None):
    """Ctrl+C on the watch's ``polls``-th sleep; ``between(n)`` runs at sleep n."""
    import time

    count = iter(range(1, polls + 1))

    def fake_sleep(seconds):
        n = next(count)
        if n == polls:
            raise KeyboardInterrupt
        between(n)

    monkeypatch.setattr(time, "sleep", fake_sleep)


@needs_posix_permissions
def test_watch_names_an_unreadable_bag_once_and_indexes_it_when_readable(
        folder_with_a_locked_bag, tmp_path, monkeypatch):
    # Would catch: the first scan of watch exiting on one unreadable bag, or
    # the warning repeated on every check.
    locked = folder_with_a_locked_bag / "locked.mcap"
    _stop_after_polls(monkeypatch, 4, between=lambda n: n == 2 and locked.chmod(0o644))
    result = _run("watch", folder_with_a_locked_bag, "--db", tmp_path / "index.db", "--interval", "0.1")
    assert result.exit_code == 0, result.output
    assert "Traceback" not in result.output
    assert result.stderr.count("locked.mcap: permission denied. Trying again every 0.1s.") == 1
    assert result.stderr.count("sub: permission denied. Trying again every 0.1s.") == 1
    assert "New bag detected: locked.mcap" in result.stdout
    assert "Stopped watching." in result.stdout


@pytest.mark.parametrize("interval", ["0", "0.01", "-1", "nan", "inf"])
def test_watch_needs_a_pause_between_checks(tmp_path, interval):
    # Would catch: --interval 0 reading the folder over and over, on a whole core.
    r = _run("watch", tmp_path, "--interval", interval)
    assert r.exit_code == 2 and "isn't between 0.1 and 86400 seconds" in r.stderr


def test_watch_indexes_the_bags_already_in_the_folder(tmp_path, good_bag, monkeypatch):
    # Would catch: watch only marking existing bags as seen, so a folder of
    # recordings stayed out of the index although --help says watch indexes
    # them; and a restart re-indexing bags the index already holds unchanged.
    from resurrector.ingest.indexer import BagIndex

    folder = tmp_path / "rec"
    folder.mkdir()
    (folder / "a.mcap").write_bytes(good_bag.read_bytes())
    db = tmp_path / "index.db"
    _stop_after_polls(monkeypatch, 1)
    result = _run("watch", folder, "--db", db)
    assert result.exit_code == 0, result.output
    assert "Indexing existing bag 1 of 1: a.mcap" in result.stdout
    index = BagIndex(db)
    try:
        bag = index.get_bag_by_path((folder / "a.mcap").resolve())
        assert bag is not None and bag["health_score"] is not None
    finally:
        index.close()

    _stop_after_polls(monkeypatch, 1)
    again = _run("watch", folder, "--db", db)
    assert again.exit_code == 0, again.output
    assert "Indexing existing bag" not in again.stdout


def test_watch_indexes_a_bag_that_failed_once_it_is_complete(tmp_path, good_bag, monkeypatch):
    # Would catch: watch remembering a path the first time it fails (a bag
    # still being recorded is "cut off mid-write"), so it never indexed the
    # finished bag until a restart; and indexing a bag while it still grows.
    from resurrector.ingest.indexer import BagIndex

    folder = tmp_path / "rec"
    folder.mkdir()
    full = good_bag.read_bytes()
    bag = folder / "recording.mcap"
    bag.write_bytes(full[: len(full) // 3])
    db = tmp_path / "index.db"

    def record(n):
        if n == 1:
            bag.write_bytes(full[: 2 * len(full) // 3])  # still growing at this check
        elif n == 2:
            bag.write_bytes(full)

    _stop_after_polls(monkeypatch, 5, between=record)
    result = _run("watch", folder, "--db", db, "--interval", "0.1")
    assert result.exit_code == 0, result.output
    assert "Indexing existing bag 1 of 1: recording.mcap" in result.stdout
    assert "it was cut off or damaged, or is still being recorded" in result.stdout
    # Checks 1 and 2 saw it change; check 3 saw it settled; check 4 left it be.
    assert result.stdout.count("Bag changed, indexing it again: recording.mcap") == 1
    index = BagIndex(db)
    try:
        indexed = index.get_bag_by_path(bag.resolve())
        assert indexed is not None and indexed["health_score"] is not None
    finally:
        index.close()


def _other_program_opens(db) -> None:
    """Another process opens the index to write; raises if it can't."""
    done = subprocess.run(
        [sys.executable, "-c", "import duckdb, sys; duckdb.connect(sys.argv[1]).close()", str(db)],
        capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


@pytest.mark.parametrize("command", ["watch", "scan"])
def test_other_programs_can_use_the_index_meanwhile(command, tmp_path, good_bag, monkeypatch):
    # Would catch: watch holding the index for as long as it runs, and scan
    # while it reads a bag, so the dashboard and every other command said it
    # was busy for minutes or days.
    from resurrector.core.bag_frame import BagFrame

    db = tmp_path / "index.db"
    during = []

    def meanwhile(*args):
        _other_program_opens(db)
        during.append(args)

    report = BagFrame.health_report

    def reading_a_bag(self, *args, **kwargs):
        meanwhile("reading")
        return report(self, *args, **kwargs)

    monkeypatch.setattr(BagFrame, "health_report", reading_a_bag)
    if command == "watch":
        _stop_after_polls(monkeypatch, 2, between=meanwhile)
    result = _run(command, good_bag.parent, "--db", db)
    assert result.exit_code == 0, result.output
    assert len(during) == (2 if command == "watch" else 1), result.output


def test_watch_tries_again_when_the_index_was_busy(tmp_path, good_bag, monkeypatch):
    # Would catch: a bag that settled while a dataset export had the index
    # never being indexed, because watch marks each version of it as tried.
    import resurrector.cli.main as cli
    from resurrector.ingest.indexer import BagIndex

    folder = tmp_path / "rec"
    folder.mkdir()
    db = tmp_path / "index.db"
    monkeypatch.setattr(cli, "_INDEX_WRITE_WAIT_SEC", 0.0)
    holder = None

    def between(n):
        nonlocal holder
        if n == 1:
            shutil.copy(good_bag, folder / "new.mcap")
        elif n == 2:  # the next check finds it settled, and the index taken
            holder = subprocess.Popen(
                [sys.executable, "-c", "import duckdb, sys; c = duckdb.connect(sys.argv[1]); "
                                       "print('ready', flush=True); sys.stdin.read()", str(db)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            assert holder.stdout.readline().strip() == "ready"
        elif n == 3:
            holder.stdin.close()
            holder.wait()  # with a timeout it would poll with the sleep this test counts

    _stop_after_polls(monkeypatch, 6, between=between)
    result = _run("watch", folder, "--db", db, "--interval", "0.1")
    assert result.exit_code == 0, result.output
    assert result.stderr.count("Can't write to the index: ") == 1
    assert result.stdout.count("Indexed: ") == 1
    index = BagIndex(db)
    try:
        assert index.get_bag_by_path((folder / "new.mcap").resolve())["health_score"] is not None
    finally:
        index.close()


def _watch(monkeypatch, polls):
    """Run `watch` with scan_path answering from ``polls`` (the first scan,
    then one per poll) and Ctrl+C after the last poll."""
    import time

    import resurrector.ingest.scanner as scanner

    answers = iter(polls)

    def fake_scan(path, full_hash=False, on_error=None):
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


def test_log_file_that_cant_be_opened(monkeypatch, tmp_path, good_bag):
    # Would catch: an OSError only opening the file shows (a sandbox that denies
    # writes) ending in a traceback. test_files_to_write.py has what is seen before.
    def refused(**kw):
        raise PermissionError(1, "Operation not permitted", str(kw["log_file"]))

    monkeypatch.setattr("resurrector.logging_config.setup_logging", refused)
    result = _run("scan", good_bag, "--db", tmp_path / "index.db", "--log-file", tmp_path / "scan.log")
    line = _assert_one_line_error(result, "Can't write the log file")
    assert "operation not permitted" in line and "--log-file" in line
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
    """An index with nothing in it."""
    db = tmp_path / "index.db"
    BagIndex(db).close()
    return db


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


def test_dataset_names_that_differ_in_case(db, good_bag):
    # Would catch: "Choose a name that differs in more than upper and lower case.. Choose another name;"
    _create(db, "pick")
    line = _assert_one_line_error(_run("dataset", "create", "PICK", "--db", db),
                                  "There is a dataset 'pick' already, and on macOS and Windows 'PICK' would export to the "
                                  "same folder. Choose another name; ")
    assert line.count("Choose") == 1 and ".." not in line
    assert _run("dataset", "add-version", "pick", "v1", "-b", good_bag, "--db", db).exit_code == 0
    line = _assert_one_line_error(_run("dataset", "add-version", "pick", "V1", "-b", good_bag, "--db", db),
                                  "Dataset 'pick' has a version 'v1' already, and on macOS and Windows 'V1' would export to "
                                  "the same folder. Choose another version string; ")
    assert line.count("Choose") == 1 and ".." not in line


def test_add_version_to_unknown_dataset(db, good_bag):
    # Would catch: KeyError traceback "Dataset 'nosuch' not found. Create it first."
    result = _run("dataset", "add-version", "nosuch", "1.0", "-b", good_bag, "--db", db)
    line = _assert_one_line_error(result, "Dataset 'nosuch' not found")
    # Would catch: hints without --db, which created 'nosuch' in the
    # default index while this add-version kept failing on --db's.
    assert f"resurrector dataset create nosuch --db {db}" in line
    assert f"resurrector dataset list --db {db}" in line


def test_dataset_hints_quote_the_db_path(tmp_path, good_bag):
    db = tmp_path / "my db [1].db"
    BagIndex(db).close()
    result = _run("dataset", "add-version", "nosuch", "1.0", "-b", good_bag, "--db", db)
    line = _assert_one_line_error(result, "Dataset 'nosuch' not found")
    assert f"resurrector dataset create nosuch --db '{db}'" in line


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
    assert f"`{command_line('scan', '--db', str(db))}` on its new folder" in line


def test_dataset_export_with_a_bag_that_isnt_mcap(db, good_bag, tmp_path):
    # Would catch: a bare "error: unpack requires a buffer of 8 bytes"
    # traceback that named neither the bag nor the problem.
    junk = tmp_path / "junk.mcap"
    junk.write_text("junk")
    _create(db)
    args = ("dataset", "add-version", "ds1", "1.0", "-b", good_bag, "-b", junk, "--db", db)
    _assert_one_line_error(_run(*args), f"Can't read {junk}: it isn't an MCAP file")
    # A bag that breaks after the version was made.
    shutil.copy(good_bag, junk)
    assert _run(*args).exit_code == 0
    junk.write_text("junk")
    result = _run("dataset", "export", "ds1", "1.0", "-o", tmp_path / "out", "--db", db)
    line = _assert_one_line_error(result, "junk.mcap has changed since version")
    assert "add a new version" in line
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
def test_index_held_by_another_process(command, held_index, good_bag, monkeypatch):
    # Would catch: duckdb's "IO Error: Could not set lock on file ...
    # Conflicting lock is held" ending in a traceback, in every command
    # that opens the index.
    monkeypatch.setattr("resurrector.cli.main._INDEX_WAIT_SEC", 0.1)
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
    assert f"with --db, such as {folder / 'index.db'}" in line


def test_db_under_a_file(tmp_path):
    # The index's folder can't be created (OSError from mkdir, before duckdb).
    (tmp_path / "notes").write_text("a file")
    db = tmp_path / "notes" / "index.db"
    result = _run("dataset", "create", "ds1", "--db", db)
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
    assert "resurrector index-frames --db" in line
    assert str(db) in line
    assert result.stdout == ""


@pytest.mark.parametrize("extra", [[], ["--clips"]], ids=["frames", "clips"])
def test_search_frames_with_no_clip_backend(extra, db, monkeypatch):
    # Would catch: the ImportError for a missing [vision] extra ending in a
    # traceback when the index has frames (indexed by another install).
    from resurrector.ingest.indexer import BagIndex

    monkeypatch.setitem(sys.modules, "sentence_transformers", None)
    monkeypatch.setattr(BagIndex, "count_frame_embeddings", lambda self, bag_id=None: 3)
    result = _run("search-frames", "person", "--db", db, *extra)
    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert "Traceback" not in result.output
    assert result.stderr.startswith("Semantic search needs the [vision] extra")
    assert "rosbag-resurrector[vision]" in result.stderr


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
    from resurrector.core.vision import FrameSearchEngine, TopicIndexResult

    monkeypatch.chdir(good_bag.parent)
    db = tmp_path / "index.db"
    assert _run("scan", good_bag.name, "--db", db).exit_code == 0
    indexed = []

    def fake_index_topics(self, bag_id, bag_path, **kwargs):
        indexed.append(bag_path)
        return [TopicIndexResult("/cam", indexed=7, sampled=7)]

    monkeypatch.setattr(FrameSearchEngine, "index_topics", fake_index_topics)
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
        raise AssertionError("index_topics called for a bag that isn't in the index")

    monkeypatch.setattr(FrameSearchEngine, "index_topics", never)
    line = _assert_one_line_error(_run("index-frames", good_bag, "--db", db), "Bag not indexed: good.mcap")
    assert f"Run {command_line('scan', str(good_bag), '--db', str(db))} first" in line


def test_index_frames_says_why_a_bag_isnt_indexed(tmp_path, good_bag, db, monkeypatch):
    # Would catch: "Bag not indexed: cut.mcap. Run resurrector scan FOLDER first.", right after a
    # scan that couldn't index it.
    from resurrector.core.vision import FrameSearchEngine

    monkeypatch.setattr(FrameSearchEngine, "index_topics", lambda self, *a, **kw: [])
    folder = tmp_path / "bags"
    folder.mkdir()
    shutil.copy(good_bag, folder / "good.mcap")
    (folder / "cut.mcap").write_bytes(good_bag.read_bytes()[:5000])
    assert _run("scan", folder, "--db", db).exit_code == 0
    r = _run("index-frames", folder, "--db", db)
    assert "Bag not indexed" not in r.output and "scan" not in r.stderr
    assert "cut.mcap: it was cut off or damaged" in r.stderr and "mcap recover" in r.stderr


def test_tag_on_a_bag_that_wasnt_scanned(db, good_bag):
    # Would catch: "Run 'resurrector scan' first" on stdout, without the
    # path or the --db this command used.
    line = _assert_one_line_error(_run("tag", good_bag, "--db", db), "Bag not found in index")
    assert f"Run {command_line('scan', str(good_bag), '--db', str(db))} first" in line


@pytest.mark.parametrize("command", [["tag", "--add", "a:b"], ["index-frames"]])
def test_the_scan_a_hint_suggests_runs_as_pasted(command, good_bag, tmp_path, monkeypatch):
    # Would catch: "Run resurrector scan -dash.mcap first" (the ./ typed was
    # dropped, so it's read as options) and a bare resurrector, which may be
    # another install or not on PATH.
    monkeypatch.chdir(tmp_path)
    shutil.copy(good_bag, "-dash.mcap")
    BagIndex("./-my.db").close()
    line = _assert_one_line_error(_run(*command, "./-dash.mcap", "--db", "./-my.db"), "scan")
    suggested = line.partition("Run ")[2].partition(" first")[0]
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([os.getcwd(), *sys.path])}
    r = subprocess.run(suggested, shell=True, cwd="/", env=env, capture_output=True, text=True)
    assert r.returncode == 0 and "Indexed 1 of 1 bag(s)" in r.stdout, r.stdout + r.stderr
    assert _run("tag", "./-dash.mcap", "--db", "./-my.db").exit_code == 0


def test_tag_on_a_path_that_isnt_there(db, good_bag, tmp_path):
    # Would catch: a mistyped bag answered with "Run resurrector scan typo.mcap", which then fails.
    bag = shutil.copy(good_bag, tmp_path / "run.mcap")
    assert _run("scan", bag, "--db", db).exit_code == 0
    _assert_one_line_error(_run("tag", tmp_path / "rum.mcap", "--db", db), f"Bag file not found: {tmp_path}/rum.mcap")
    os.remove(bag)  # one the index holds keeps its tags, there or not
    r = _run("tag", bag, "--add", "task:pick", "--db", db)
    assert r.exit_code == 0 and "Current tags: task:pick" in r.stdout


def test_health_json_on_stdout_is_valid_at_any_width(tmp_path, good_bag):
    # Would catch: the JSON going through Rich, which wrapped a long bag
    # path at the terminal width (a newline inside a key: invalid JSON when
    # piped to a file) and dropped [bracketed] text as markup.
    import json

    folder = tmp_path / "a long folder name for a robot run [arm] on the second day of testing"
    folder.mkdir()
    bag = folder / "pick_and_place_episode_0042_with_wrist_camera.mcap"
    bag.write_bytes(good_bag.read_bytes())
    result = CliRunner().invoke(app, ["health", str(bag), "--format", "json"], env={"COLUMNS": "40"})
    assert result.exit_code == 0, result.output
    assert list(json.loads(result.stdout)) == [str(bag)]


@pytest.mark.parametrize("typed, option, other", [
    (["--sync", "-f", "csv"], "--sync", "-f"),  # was "unexpected extra argument (csv)"
    (["-o", "--overwrite"], "-o", "--overwrite"),  # was an export to a folder named --overwrite
    (["-o", "--format=csv"], "-o", "--format=csv"),
])
def test_an_option_typed_without_its_value(typed, option, other, good_bag, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    r = _run("export", good_bag, "-t", "/imu/data", *typed)
    assert r.exit_code == 2 and f"{option}: it needs a value, and {other} is another option" in r.output
    assert [p.name for p in tmp_path.iterdir()] == []


def test_a_value_can_look_like_an_option(good_bag, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert _run("export", good_bag, "-t", "/imu/data", "-o", "-out").exit_code == 0
    assert _run("export", good_bag, "-t", "/imu/data", "--output=--overwrite").exit_code == 0
    assert {"-out", "--overwrite"} <= {p.name for p in tmp_path.iterdir()}
    assert "can't be negative" in _run("report", good_bag, "--start", "-1", "--end", "2", "-o", "x.html").output


def _options(command: str) -> set[str]:
    group = typer.main.get_command(app)
    for name in command.split():
        group = getattr(group, "commands", {}).get(name)
        if group is None:
            return set()
    return {o for p in group.params for o in p.opts}


NAMED = r"((?:dataset |contract |bridge )?[a-z][a-z-]*)"


@pytest.mark.parametrize("trouble", ["a damaged part", "an impossible time", "too long for NumPy", "too big for RLDS", "gaps"])
def test_advice_names_the_command_that_has_the_option(tmp_path, monkeypatch, trouble):
    """Would catch: `quicklook` saying "leave it out with --ignore-topic", and `dataset export`
    "--format parquet", "--start and --end", options they don't have."""
    from resurrector.core import export
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.dataset import DatasetManager
    from resurrector.core.exceptions import EpisodeTooLargeError
    from tests.test_damaged_bags import damage, write_bag
    from tests.test_health_detection import every, write_bag as write_topics

    bag, db, out, metrics = (tmp_path / n for n in ("run.mcap", "i.db", "out", "metrics.json"))
    metrics.write_text('[{"name": "mean:/a:x"}]')
    write_bag(bag, last_time=2**63 + 5 if trouble == "an impossible time" else None)
    fmt = {"too long for NumPy": "numpy", "too big for RLDS": "rlds"}.get(trouble, "parquet")
    for args in (["create", "ds"], ["add-version", "ds", "1", "-b", bag, "-t", "/a", "-f", fmt]):
        assert (r := _run("dataset", *args, "--db", db)).exit_code == 0, r.output
    exports = [["export", bag, "-t", "/a", "-f", fmt, "-o", out], ["dataset", "export", "ds", "1", "--db", db, "-o", out]]
    reads = [[c, bag] for c in ("info", "health", "quicklook", "qc")] + [["benchmark", bag, "--metrics", metrics]] + [["contract", "init", bag, "-o", out]]
    if trouble == "a damaged part":
        damage(bag)
    elif trouble == "too long for NumPy":
        monkeypatch.setattr(export, "NUMPY_HARD_CAP", 100)
    elif trouble == "too big for RLDS":
        def too_big(*args, **kwargs):  # without tensorflow the writer isn't reached
            raise EpisodeTooLargeError("run.mcap", 5_000_000, 3, 2**31 - 1)
        monkeypatch.setattr(BagFrame, "export", too_big)
        monkeypatch.setattr(DatasetManager, "export_version", too_big)
    elif trouble == "gaps":
        bursts = [*every(10, 2, start=1), *every(10, 2, start=20)]
        write_topics(bag, sorted([("/ref", t, None) for t in every(10, 30)] + [("/contact", t, None) for t in bursts],
                                 key=lambda m: m[1]))
    runs = {"a damaged part": reads + exports, "an impossible time": reads + exports, "gaps": reads[:3]}.get(trouble, exports)
    advised = 0
    for args in runs:
        command = " ".join(args[:2]) if args[0] in ("dataset", "contract") else args[0]
        text = _run(*args).output
        there = set(_options(command)).union(*(
            _options(name) for groups in re.findall(rf"(?: of|:|resurrector) {NAMED}(?: and {NAMED})?", text) for name in groups if name))
        named = set(re.findall(r"(?<![\w-])--[a-z][a-z-]+", text))
        assert named <= there, (args, named - there, text)
        advised += bool(named)
    assert advised >= 2, text


@pytest.mark.parametrize("args, unused", [
    (["export-frames", "BAG", "-t", "/camera/rgb", "--video", "-o", "v.mp4", "-f", "png"], "--format is for images"),
    (["search-frames", "a red cup", "--clip-duration", "5"], "--clip-duration only applies with --clips"),
    (["search-frames", "a red cup", "--clips", "--overwrite"], "--overwrite only applies with --save"),
    (["mcp", "--port", "9000"], "--port only applies with --http"),
])
def test_an_option_that_does_nothing_is_named(args, unused, good_bag, tmp_path, monkeypatch):
    """Would catch: `export-frames --video -f png` answered with an MP4 and no word about -f."""
    from resurrector.agent import server

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(server, "run", lambda *a, **kw: None)
    if args[0] == "export-frames":
        pytest.importorskip("cv2")
    args = [good_bag if a == "BAG" else a for a in args]
    r = _run(*args)
    assert unused in r.stderr and "Not used" in r.stderr, r.output
    at = next(i for i, a in enumerate(args) if a in ("-f", "--clip-duration", "--overwrite", "--port"))
    assert "Not used" not in _run(*args[:at], *(["-o", "2.mp4"] if args[0] == "export-frames" else [])).output
