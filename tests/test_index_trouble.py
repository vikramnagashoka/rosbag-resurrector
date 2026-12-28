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

import contextlib
import logging
import os
import shlex
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import duckdb
import polars as pl
import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.core import invocation
from resurrector.core.exceptions import IndexUnusableError
from resurrector.core.invocation import command_line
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
    assert line == f"No index at {nope}. To make one: {command_line(*make.split(), '--db', str(nope))}"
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
    message = r.json()["detail"]["message"]
    assert r.status_code == 503 and says in message, r.text
    if "scan FOLDER" in message:  # would catch: `dashboard --db X` told to rebuild the default index
        assert f"scan FOLDER --db {shlex.quote(str(db))}" in message


def _sqlite(path):
    with contextlib.closing(sqlite3.connect(path)) as conn:
        conn.execute("CREATE TABLE messages (id INTEGER, data BLOB)")


def _duckdb(path):
    with duckdb.connect(str(path)) as conn:
        conn.execute("CREATE TABLE topics (a INTEGER)")


def _parquet(path):
    pl.DataFrame({"a": [1]}).write_parquet(path)


NOT_AN_INDEX = {
    "metrics.json": lambda p: p.write_text('[{"a": 1}]'), "rows.ndjson": lambda p: p.write_text('{"a": 1}\n'),
    "table.csv": lambda p: p.write_text("a,b\n1,2\n"), "empty.json": lambda p: p.write_text(""),
    "empty.db": lambda p: p.write_text(""), "synced.parquet": _parquet, "run_0.db3": _sqlite, "other.duckdb": _duckdb,
}


@pytest.mark.parametrize("name", NOT_AN_INDEX)
def test_a_file_that_is_no_index_is_refused_and_kept(name, tmp_path, bag, monkeypatch):
    # Would catch: `scan --db metrics.json` saying "Indexed 1 of 1" and keeping nothing (DuckDB opens a .json, .csv or
    # .parquet as an empty database in memory), and our tables added to another program's DuckDB file.
    from resurrector.agent import tools
    from resurrector.cli.doctor import _check_index_path
    from resurrector.core.dataset import DatasetManager

    path = tmp_path / name
    NOT_AN_INDEX[name](path)
    before, says = path.read_bytes(), "it isn't a resurrector index. Pass another path with "
    commands = {**READERS, "scan": ["scan", "{bag}"], "dataset create": ["dataset", "create", "ds1"]}
    for command, args in commands.items():
        result = _run(*(str(bag) if a == "{bag}" else a for a in args), "--db", path)
        assert says + "--db." in _one_error(result).rstrip() and "Indexed" not in result.output, command
    for make in (BagIndex, DatasetManager):
        with pytest.raises(duckdb.IOException, match="is not a resurrector index"):
            make(path)
    with pytest.raises(IndexUnusableError, match="it isn't a resurrector index"):
        search("", db_path=path)

    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(path))
    assert _check_index_path().status == "fail"
    found = tools.call("find_bags", {"path": str(bag.parent), "query": "health:>80"}, tools.make_context(out_dir=tmp_path))
    assert says + "RESURRECTOR_DB_PATH" in found["filters_note"]
    with TestClient(api.app) as client:
        r = client.get("/api/bags")
    assert r.status_code == 503 and says in r.json()["detail"]["message"], r.text
    assert path.read_bytes() == before and not Path(f"{path}.wal").exists()


@pytest.mark.parametrize("name", ["index.json", "index.csv", "index"])
def test_an_index_may_have_any_name(name, tmp_path, bag):
    for _ in range(2):  # a new one, and one that is there
        assert _run("scan", bag, "--db", tmp_path / name).exit_code == 0
        assert "run.mcap" in _run("list", "--db", tmp_path / name).stdout


def test_a_name_is_found_in_any_case(db, bag):
    # Would catch: RUN finding nothing for run.mcap in search() and the Library, while find_bags found it.
    assert _run("scan", bag, "--db", db).exit_code == 0
    for query in ("RUN", "run.MCAP", "run"):
        assert [Path(b["path"]).name for b in search(query, db_path=db)] == ["run.mcap"], query
    assert search("r_n", db_path=db) == []


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="needs a file this user may not write")
@pytest.mark.parametrize("with_dataset", [False, True])
def test_a_read_only_index_is_read(db, bag, with_dataset, monkeypatch):
    """`list`, `dataset list`, `search-frames` and search() wrote nothing and still said "permission denied",
    as `codex exec` gives a shell command a disk it can't write to."""
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
    assert _run("scan", bag).exit_code == 0
    if with_dataset:
        assert _run("dataset", "create", "picks").exit_code == 0
    folder = db.parent
    db.chmod(0o444)
    folder.chmod(0o555)
    try:
        listed, datasets, frames = _run("list"), _run("dataset", "list"), _run("search-frames", "a red box")
        [hit] = search("topic:/imu/data")
        written = _run("tag", bag, "--add", "a:b")
    finally:
        folder.chmod(0o755)
        db.chmod(0o644)
    assert listed.exit_code == 0 and "1 bag." in listed.output, listed.output
    assert datasets.exit_code == 0 and ("picks" if with_dataset else "No datasets") in datasets.output, datasets.output
    assert "No bags have CLIP frame embeddings yet" in frames.output, frames.output
    assert hit["path"] == str(bag.resolve())
    assert written.exit_code == 1 and "Pass an index in a folder you can write to with --db" in written.output


def test_search_says_which_bags_are_gone(tmp_path):
    """search() gave a deleted bag with its score of 100, as if it were there; `list` marks it."""
    for name in ("here", "gone", "other"):
        generate_bag(tmp_path / "bags" / f"{name}.mcap", BagConfig(duration_sec=0.3))
    assert _run("scan", tmp_path / "bags").exit_code == 0
    (tmp_path / "bags" / "gone.mcap").unlink()
    generate_bag(tmp_path / "bags" / "other.mcap", BagConfig(duration_sec=0.5))
    found = {Path(b["path"]).stem: (b["missing"], b["changed"]) for b in search("")}
    assert found == {"here": (False, False), "gone": (True, False), "other": (False, True)}


def test_a_bug_in_a_query_is_not_blamed_on_the_index(db, monkeypatch):
    # Would catch: our own bad SQL answered with 503 "Can't open the index".
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
    monkeypatch.setattr(BagIndex, "list_bags", lambda self, **kw: self.conn.execute("SELECT nope FROM bags"))
    with TestClient(api.app, raise_server_exceptions=False) as client:
        assert client.get("/api/bags").status_code == 500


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
    monkeypatch.setattr(invocation, "_has_pip", lambda: True)
    got = invocation.package_upgrade_command("duckdb")
    assert got is None if command is None else got.split()[-len(command):] == command, got
    _, fix = indexer.index_problem(tmp_path / "index.db", duckdb.IOException(NEWER))
    assert ("pass another index with --db" in fix) == (command is None), fix


@pytest.fixture
def busy_threads():
    """Runs ``use(i)`` over and over in a few threads for a second or two, switching between them
    often. Returns what it raised."""
    def run(use, threads=3, seconds=2.0) -> list[str]:
        failed, end = [], time.monotonic() + seconds

        def loop(i):
            rounds = 0
            while time.monotonic() < end:
                rounds += 1
                try:
                    use(i, rounds)
                except Exception as e:
                    failed.append(f"{type(e).__name__}: {str(e)[:150]}")
                if i % 2:
                    time.sleep(0.001 * (rounds % 4))  # now and then the index is open in one thread only

        workers = [threading.Thread(target=loop, args=(i,)) for i in range(threads)]
        [w.start() for w in workers]
        [w.join() for w in workers]
        return failed

    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-5)
    yield run
    sys.setswitchinterval(interval)


def test_threads_open_write_and_close_one_index(db, bag, busy_threads):
    # Would catch: "Binder Error: Unique file handle conflict", one thread opening the file while
    # another closed it, in a dashboard answering a page's requests.
    assert _run("scan", bag, "--db", db).exit_code == 0

    def use(i, rounds):
        index = BagIndex(db)
        if rounds % 3 == 0:
            index.add_tag(1, f"thread{i}", str(rounds))
        assert index.count() == 1
        index.close()

    assert busy_threads(use) == []


def test_an_index_read_and_written_in_one_process(db, busy_threads):
    # Would catch: DuckDB's "different configuration than existing connections" in a program that
    # searches the index (find_bags opens it read-only) and writes to it.
    def use(i, rounds):
        index = BagIndex(db, read_only=i == 0, wait_sec=5.0)
        index.list_bags()
        index.close()

    assert busy_threads(use, seconds=1.0) == []
    index = BagIndex(db)
    with pytest.raises(duckdb.ConnectionException) as e:
        BagIndex(db, read_only=True)
    index.close()
    assert indexer.index_problem(db, e.value)[0].startswith("this process has it open")


def test_the_dashboard_answers_requests_that_come_together(tmp_path, bag, busy_threads, monkeypatch):
    # Would catch: a few 500s among a page of thumbnails, whose requests each open the index.
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", f"{tmp_path}:{bag.parent}")
    with TestClient(api.app, raise_server_exceptions=False) as client:
        assert client.post("/api/scan", params={"path": str(bag.parent)}).json()["indexed"] == 1

        def use(i, rounds):
            r = client.get(f"/api/bags/1{['', '/annotations', '/health'][rounds % 3]}")
            assert r.status_code == 200, r.text
            if rounds % 5 == 0:
                r = client.post("/api/bags/1/annotations", json={"t_sec": 0.1, "text": "x", "topic": "/imu/data"})
                assert r.status_code == 200, r.text

        assert busy_threads(use, threads=5, seconds=3.0) == []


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
