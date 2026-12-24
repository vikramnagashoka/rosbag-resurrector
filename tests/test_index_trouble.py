"""An index that can't be used: every command, the Python search and the
dashboard say why in the same words, and leave nothing worse behind.

Before: four `resurrector list` at once failed with "another process has it
open"; `scan` blamed each bag for a damaged index and `search("")` raised
DuckDB's own text; a full disk was called a damaged index, and an index begun
on one stayed unreadable once there was room again; an index written by a newer
DuckDB said to upgrade Resurrector, which doesn't change DuckDB; and a mistyped
--db left an empty index at the wrong path.
"""

from __future__ import annotations

import logging
import subprocess
import sys
import threading
import time

import duckdb
import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.core import invocation
from resurrector.core.exceptions import IndexUnusableError
from resurrector.core.query import search
from resurrector.dashboard import api
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import indexer
from resurrector.ingest.indexer import BagIndex

# DuckDB 1.5's own words.
FULL_AT_COMMIT = ('TransactionContext Error: Failed to commit: Could not write file "/d/index.db.wal": '
                  "No space left on device")
FULL_AT_OPEN = ("FATAL Error: Failed to create checkpoint because of error: FATAL Error: Failed to create checkpoint: "
                'IO Error: Could not write file "/d/index.db": No space left on device')
NEWER = ("IO Error: Trying to read a database file with version number 999, but we can only read versions between "
         "64 and 68.\nThe database file was created with an newer version of DuckDB.\n\nNewer DuckDB version might "
         "introduce backward incompatible changes")


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    logger = logging.getLogger("resurrector")
    handlers, level = list(logger.handlers), logger.level
    yield
    logger.handlers[:] = handlers
    logger.setLevel(level)


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("bags") / "run.mcap", BagConfig(duration_sec=0.3))


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "index.db"
    BagIndex(path).close()
    return path


def _run(*args):
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "2000"})


def _one_error(result) -> str:
    assert result.exit_code == 1 and isinstance(result.exception, SystemExit), result.output
    [line] = result.stderr.strip().splitlines()
    return line


# What reads the index, or needs a bag or dataset that's already in it.
READERS = {
    "list": ["list"],
    "list --json": ["list", "--json", "-"],
    "prune": ["prune"],
    "tag": ["tag", "{bag}", "--add", "task:pick"],
    "index-frames": ["index-frames", "{bag}"],
    "search-frames": ["search-frames", "a red box"],
    "dataset list": ["dataset", "list"],
    "dataset add-version": ["dataset", "add-version", "ds1", "1.0", "-b", "{bag}"],
    "dataset export": ["dataset", "export", "ds1", "1.0"],
}


@pytest.mark.parametrize("command", READERS)
def test_a_mistyped_db_is_an_error_and_makes_no_index(command, tmp_path, bag):
    # Would catch: `list --db typo.db` saying "No bags found." and leaving an empty typo.db.
    nope = tmp_path / "typo" / "nope.db"
    line = _one_error(_run(*[a.format(bag=bag) for a in READERS[command]], "--db", nope))
    make = "dataset create NAME" if command.startswith("dataset") else "scan FOLDER"
    assert line == f"No index at {nope}. To make one: resurrector {make} --db {nope}"
    assert not nope.parent.exists()


@pytest.mark.parametrize("command,says", [
    (["list"], "resurrector scan FOLDER"), (["prune"], "Nothing to drop"),
    (["dataset", "list"], "No datasets found"), (["list", "--json", "-"], '"bags": []'),
])
def test_before_the_first_scan_the_default_index_is_empty(command, says, tmp_path):
    # Would catch: the first `list` of a new user answered with an error, or a file made by reading.
    r = _run(*command)
    assert r.exit_code == 0 and says in r.stdout, r.output
    assert not (tmp_path / "home").exists()


@pytest.mark.parametrize("command", ["list", "prune", "tag", "dataset list"])
def test_a_command_waits_while_another_one_has_the_index(command, db, bag):
    # Would catch: two commands started together, and one failing with "another process has it open".
    if command == "tag":
        assert _run("scan", bag, "--db", db).exit_code == 0
    holder = subprocess.Popen(
        [sys.executable, "-c", "import duckdb, sys; c = duckdb.connect(sys.argv[1]); print('open', flush=True); "
                               "sys.stdin.read()", str(db)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert holder.stdout.readline() == "open\n"
        threading.Timer(0.4, holder.stdin.close).start()
        start = time.monotonic()
        r = _run(*[a.format(bag=bag) for a in READERS[command]], "--db", db)
        assert r.exit_code == 0, r.output
        assert time.monotonic() - start > 0.3
    finally:
        holder.wait(10)


# --- A full disk ----------------------------------------------------------------


@pytest.fixture
def disk_fills_up(monkeypatch):
    """Commits fail the way DuckDB fails them on a full disk: rolled back already."""
    class Conn:
        def __init__(self, conn):
            self._conn = conn

        def commit(self):
            self._conn.rollback()
            raise duckdb.TransactionException(FULL_AT_COMMIT)

        def __getattr__(self, name):
            return getattr(self._conn, name)

    real = indexer.connect_index
    monkeypatch.setattr(indexer, "connect_index", lambda *a, **kw: Conn(real(*a, **kw)))


def test_scan_on_a_full_disk(db, bag, disk_fills_up):
    # Would catch: "Error indexing run.mcap: cannot rollback - no transaction is active", which
    # blames the bag and hides the reason, once for every bag in the folder.
    r = _run("scan", bag.parent, "--db", db)
    assert r.exit_code == 1 and "indexing" not in r.stderr, r.output
    assert "Can't write to the index: the disk is full. Free some space" in r.stderr
    assert "Stopped. Indexed 0 of 1 bag(s)" in r.stderr


def test_watch_stops_on_a_full_disk(db, bag, disk_fills_up, monkeypatch):
    # Would catch: the same bag read again at every check, "Trying again." each time, for as long
    # as the disk stays full.
    monkeypatch.setattr(time, "sleep", lambda s: (_ for _ in ()).throw(KeyboardInterrupt))
    r = _run("watch", bag.parent, "--db", db)
    assert r.exit_code == 1, r.output
    assert "Stopped watching. Can't write to the index: the disk is full." in r.stderr


def test_an_index_begun_on_a_full_disk_is_not_left_behind(tmp_path, monkeypatch):
    # Would catch: a half-made index that every later command calls damaged, with space free again.
    def full(self):
        raise duckdb.FatalException(FULL_AT_OPEN)

    path = tmp_path / "new.db"
    with monkeypatch.context() as m:
        m.setattr(BagIndex, "_init_schema", full)
        with pytest.raises(duckdb.FatalException):
            BagIndex(path)
    assert not path.exists()
    BagIndex(path).close()
    monkeypatch.setattr(BagIndex, "_init_schema", full)
    with pytest.raises(duckdb.FatalException):
        BagIndex(path)
    assert path.exists()  # one that was there already stays, whatever fails


# --- The same words everywhere ----------------------------------------------------


PROBLEMS = {
    "full": (duckdb.FatalException(FULL_AT_OPEN), "the disk is full. Free some space"),
    "newer": (duckdb.IOException(NEWER), f"a newer DuckDB than this install's {duckdb.__version__} wrote it. "
                                         "Upgrade DuckDB with: "),
    "damaged": (duckdb.IOException("IO Error: Corrupt database file: computed checksum 1 does not match 2"),
                "it's damaged. Build it again, without its tags, notes and datasets: mv "),
}


@pytest.mark.parametrize("problem", PROBLEMS)
def test_every_surface_says_what_is_wrong(problem, db, bag, monkeypatch):
    # Would catch: a full disk reported as "it's damaged", an index of a newer DuckDB answered with
    # "Upgrade this install" (pip keeps the DuckDB it has), and DuckDB's own text from search() or a 500.
    from resurrector.cli.doctor import _check_index_path

    error, says = PROBLEMS[problem]
    if problem == "newer":
        says += invocation.package_upgrade_command("duckdb")
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
    monkeypatch.setattr(duckdb, "connect", lambda *a, **kw: (_ for _ in ()).throw(error))
    for command in (["list"], ["scan", bag], ["dataset", "list"]):
        assert says in _run(*command).stderr, command
    with pytest.raises(IndexUnusableError, match="Can't read the index") as e:
        search("")
    assert says in str(e.value)
    check = _check_index_path()
    why, _, fix = says.partition(". ")
    assert check.status == "fail" and why in check.detail and fix in check.fix_hint
    with TestClient(api.app) as client:
        r = client.get("/api/bags")
    assert r.status_code == 503 and says in r.json()["detail"]["message"], r.text


def test_scan_stops_at_a_damaged_index(db, bag, monkeypatch):
    # Would catch: "Error indexing run.mcap: FATAL Error ...", blaming a good bag for the index.
    def fails(self, *a, **kw):
        raise duckdb.FatalException("FATAL Error: Invalid Input Error: Corrupt database file: checksum 1 is not 2")

    monkeypatch.setattr(BagIndex, "upsert_bag", fails)
    r = _run("scan", bag, "--db", db)
    assert r.exit_code == 1 and "Error indexing" not in r.stderr
    assert "Can't write to the index: it's damaged. Build it again" in r.stderr and f"--db {db}" in r.stderr


@pytest.mark.parametrize("kind,command", [
    ("venv", ["-m", "pip", "install", "-U", "duckdb"]), ("plain", ["-m", "pip", "install", "-U", "duckdb"]),
    ("conda", ["-m", "pip", "install", "-U", "duckdb"]),
    ("uv-tool", ["uv", "tool", "upgrade", "rosbag-resurrector"]),
    ("pipx", ["pipx", "runpip", "rosbag-resurrector", "install", "-U", "duckdb"]),
    ("uvx", None), ("pipx-run", None), ("frozen", None),
])
def test_the_command_that_upgrades_duckdb_fits_the_install(kind, command, monkeypatch, tmp_path):
    # Would catch: a `pip install` in a pipx or uv tool environment, which has no pip.
    monkeypatch.setattr(invocation, "install_kind", lambda: kind)
    monkeypatch.setattr(invocation, "_install_prefix", lambda: tmp_path / "rosbag-resurrector")
    got = invocation.package_upgrade_command("duckdb")
    assert got is None if command is None else got.split()[-len(command):] == command, got
    _, fix = indexer.index_problem(tmp_path / "index.db", duckdb.IOException(NEWER))
    assert ("pass another index with --db" in fix) == (command is None), fix


def test_threads_that_open_a_new_index_together(tmp_path):
    # Would catch: a new dashboard's first page, whose requests each opened the new index: "Catalog
    # write-write conflict", "Unique file handle conflict", then 'no column "sha256"' for a while.
    from resurrector.core.dataset import DatasetManager

    path, failed = tmp_path / "new.db", []

    def use():
        for _ in range(15):
            try:
                index = BagIndex(path)
                index.list_bags()
                index.close()
                datasets = DatasetManager(path)
                datasets.list_datasets()
                datasets.close()
            except Exception as e:
                failed.append(repr(e)[:120])

    threads = [threading.Thread(target=use) for _ in range(6)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not failed, failed[:3]
    index = BagIndex(path)
    assert index.conn.execute("SELECT count(*) FROM _meta").fetchone() == (1,)
    index.close()
