"""An index whose first writer was killed before close() opens again.

Would catch: DuckDB 1.5 failing to replay a WAL that both creates the
tables and writes rows ("Failure while replaying WAL file ... no default
database set"), so a first `scan` or `watch` stopped by SIGKILL, or by the
terminal closing, left an index every later command died on.
"""

from __future__ import annotations

import contextlib
import os
import shutil
import signal
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from resurrector.core.dataset import DatasetManager
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import indexer
from resurrector.ingest.indexer import BagIndex, index_bag, index_problem
from resurrector.ingest.scanner import scan_path

WRITE_THEN_DIE = textwrap.dedent("""
    import os, signal, sys
    from resurrector.core.dataset import DatasetManager
    from resurrector.ingest.indexer import BagIndex
    from resurrector.ingest.parser import parse_bag
    from resurrector.ingest.scanner import scan_path

    index = BagIndex(sys.argv[1])
    for scanned in scan_path(sys.argv[2]):
        bag_id = index.upsert_bag(scanned, parse_bag(scanned.path).get_metadata())
        index.update_health_score(bag_id, 99)
        index.add_tag(bag_id, "task", "pick")
        index.add_annotation(bag_id, 1, "note")
    datasets = DatasetManager(sys.argv[1])
    datasets.create("before")
    os.kill(os.getpid(), signal.SIGKILL)
""")


@pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL")
def test_index_killed_before_close_opens_again(tmp_path):
    bag = generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=0.5))
    db = tmp_path / "index.db"
    proc = subprocess.run([sys.executable, "-c", WRITE_THEN_DIE, str(db), str(bag)],
                          capture_output=True, text=True, timeout=120)
    assert proc.returncode == -signal.SIGKILL, proc.stderr
    index = BagIndex(db)
    try:
        assert index.count() == 1
    finally:
        index.close()


@pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL")
@pytest.mark.parametrize("before", [0, 1, 2], ids=["new index", "one bag before", "two bags before"])
def test_an_index_whose_writer_was_killed_takes_new_bags(tmp_path, before):
    # Would catch: DuckDB losing the ID counters of a killed writer, so every bag, tag and dataset
    # after that failed with 'Duplicate key "id: 2"', on every try from then on.
    folder = tmp_path / "bags"
    for name in "abc":
        generate_bag(folder / f"{name}.mcap", BagConfig(duration_sec=0.3))
    db = tmp_path / "index.db"
    for n in range(before):  # each closed as it should be
        index = BagIndex(db)
        bag_id, _ = index_bag(index, scan_path(generate_bag(tmp_path / f"old{n}.mcap", BagConfig(duration_sec=0.3)))[0])
        index.add_tag(bag_id, "task", "old")
        index.add_annotation(bag_id, 1, "old")
        index.close()
        datasets = DatasetManager(db)
        datasets.create(f"old{n}")
        datasets.close()
    proc = subprocess.run([sys.executable, "-c", WRITE_THEN_DIE, str(db), str(folder)],
                          capture_output=True, text=True, timeout=120)
    assert proc.returncode == -signal.SIGKILL, proc.stderr
    new = generate_bag(tmp_path / "new.mcap", BagConfig(duration_sec=0.3))
    index = BagIndex(db)
    bag_id, _ = index_bag(index, scan_path(new)[0])
    index.add_tag(bag_id, "task", "place")
    index.add_annotation(bag_id, 1, "new")
    assert bag_id == before + 4 and len(index.get_bag(bag_id)["topics"]) == 6
    index.close()
    datasets = DatasetManager(db)
    datasets.create("after")
    assert {d["name"] for d in datasets.list_datasets()} == {"before", "after", *(f"old{n}" for n in range(before))}
    datasets.close()


MAKE_THEN_DIE = textwrap.dedent("""
    import os, signal, sys, threading, time
    import duckdb
    from resurrector.ingest import indexer

    db, last = sys.argv[1], int(sys.argv[2])
    seen, real = 0, duckdb.connect

    def die():
        global seen
        seen += 1
        if seen == last:
            os.kill(os.getpid(), signal.SIGKILL)

    class Dies:
        def __init__(self, conn):
            self.conn = conn

        def __getattr__(self, name):
            got = getattr(self.conn, name)
            if name not in ("commit", "execute", "close"):
                return got

            def call(*args):
                out = got(*args)
                if name != "execute" or args[0].lstrip().startswith(("CREATE TABLE", "CHECKPOINT")):
                    die()
                return out
            return call

    def link(a, b, real=os.link):
        real(a, b)
        die()

    indexer.duckdb.connect = lambda *a, **kw: Dies(real(*a, **kw))
    indexer.os.link = link
    indexer.BagIndex(db).close()
    print(seen)
""")


@pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL")
def test_a_new_index_killed_while_it_is_made_opens(tmp_path):
    # Would catch: a first `scan` killed between the commit of the tables and the end of the checkpoint,
    # after which every command said that the index is damaged.
    def make(db, last):
        return subprocess.run([sys.executable, "-c", MAKE_THEN_DIE, str(db), str(last)],
                              capture_output=True, text=True, timeout=120)

    steps = int(make(tmp_path / "whole.db", -1).stdout)
    assert steps > 8 and [p.name for p in tmp_path.iterdir()] == ["whole.db"]
    left = 0
    for last in range(1, steps + 1):
        folder = tmp_path / str(last)
        folder.mkdir()
        db = folder / "index.db"
        assert make(db, last).returncode == -signal.SIGKILL, last
        left += bool(list(folder.glob(".index.db.*")))
        index = BagIndex(db)
        # Would catch: what it left there for good, a second name of the index too, which a backup copies again.
        assert [p.name for p in folder.iterdir() if ".new" in p.name] == [], last
        index.add_annotation(1, 1, "note")
        index.close()
        BagIndex(db).close()
        assert [p.name for p in folder.iterdir()] == ["index.db"], last
    assert left > 5


@pytest.mark.skipif(sys.platform == "win32", reason="there is no asking whether a program runs")
def test_only_what_a_dead_program_left_is_deleted(tmp_path):
    # Would catch: the index that another program is just making, or a file of yours, deleted.
    dead = subprocess.Popen([sys.executable, "-c", ""])
    dead.wait()
    at_work, theirs = f".index.db.{os.getppid()}-0123abcd.new", [".index.db.new", ".index.db.bak.new", "index.db.1-0.new"]
    for name in (at_work, *theirs, f".index.db.{dead.pid}-0123abcd.new", f".index.db.{dead.pid}-0123abcd.new.wal",
                 f".index.db.{os.getpid()}-0123abcd.new"):  # left by one that had this program's number
        (tmp_path / name).write_text("x")
        (tmp_path / name).touch()
    for name in theirs:
        os.utime(tmp_path / name, (1, 1))
    BagIndex(tmp_path / "index.db").close()
    assert {p.name for p in tmp_path.iterdir()} == {"index.db", at_work, *theirs}
    # Its number can be another program's by then: after a minute it goes by its age.
    (tmp_path / "index.db").unlink()
    os.utime(tmp_path / at_work, (1, 1))
    BagIndex(tmp_path / "index.db").close()
    assert {p.name for p in tmp_path.iterdir()} == {"index.db", *theirs}


def test_on_windows_no_program_is_asked(tmp_path, monkeypatch):
    # Would catch: os.kill(pid, 0) there, which is a Ctrl-C for the program that has the number.
    left = tmp_path / ".index.db.1-0123abcd.new"
    left.touch()
    with monkeypatch.context() as m:
        m.setattr(indexer.os, "kill", lambda *a: pytest.fail("killed"))
        m.setattr(indexer, "os", SimpleNamespace(**{**vars(os), "name": "nt"}))
        indexer._sweep(tmp_path / "index.db")
        assert left.exists()
        os.utime(left, (1, 1))
        indexer._sweep(tmp_path / "index.db")
    assert not left.exists()


def test_a_folder_that_cannot_be_listed_gets_its_index_whole_too(tmp_path, monkeypatch):
    # Would catch: the index made in place there, as before, for the sake of clearing up.
    def refuses(path):
        raise PermissionError(13, "Permission denied", str(path))

    linked, real = [], os.link
    monkeypatch.setattr(os, "listdir", refuses)
    monkeypatch.setattr(os, "link", lambda a, b: (linked.append(b), real(a, b)))
    BagIndex(tmp_path / "index.db").close()
    assert linked == [tmp_path / "index.db"]


def another_index(new, path):
    """What another program made at ``path`` meanwhile: an index as ``new`` is, and a table to know it by."""
    shutil.copy(new, path)
    with contextlib.closing(duckdb.connect(str(path))) as other:
        other.execute("CREATE TABLE first (x INTEGER)")


def test_two_programs_that_make_the_index_share_it(tmp_path, monkeypatch):
    # Would catch: the second one's empty index over the first one's, with what it held by then.
    db = tmp_path / "index.db"
    real = os.link

    def slower(a, b):
        monkeypatch.setattr(os, "link", real)
        another_index(a, b)
        real(a, b)

    monkeypatch.setattr(os, "link", slower)
    index = BagIndex(db)
    assert index.conn.execute("SELECT count(*) FROM first").fetchall() == [(0,)] and index.count() == 0
    index.close()
    assert [p.name for p in tmp_path.iterdir()] == ["index.db"]


@pytest.mark.parametrize("another", [False, True])
def test_an_index_is_made_on_a_disk_without_links(tmp_path, monkeypatch, another):
    # Would catch: no index at all on an exFAT stick, or the empty one over one that another program made meanwhile.
    def refuses(a, b):
        if another:
            another_index(a, b)
        raise OSError(45, "Operation not supported")

    monkeypatch.setattr(os, "link", refuses)
    index = BagIndex(tmp_path / "index.db")
    assert index.count() == 0
    tables = {name for name, in index.conn.execute("SELECT table_name FROM duckdb_tables()").fetchall()}
    assert ("first" in tables) is another
    index.close()
    assert [p.name for p in tmp_path.iterdir()] == ["index.db"]


def test_an_old_wal_does_not_end_up_in_a_new_index(tmp_path):
    # Would catch: tables of an index that was deleted, without its .wal, in the one made after it.
    old = duckdb.connect(str(tmp_path / "old.db"))
    old.execute("CREATE TABLE ghost (x INTEGER)")
    shutil.copy(tmp_path / "old.db.wal", tmp_path / "index.db.wal")
    old.close()
    index = BagIndex(tmp_path / "index.db")
    assert "ghost" not in {name for name, in index.conn.execute("SELECT table_name FROM duckdb_tables()").fetchall()}
    index.close()


UPGRADE_THEN_DIE = textwrap.dedent("""
    import os, signal, sys
    import duckdb
    from resurrector.ingest import indexer

    last, seen, real = int(sys.argv[2]), 0, indexer.connect_index

    class Dies:
        def __init__(self, conn):
            self.conn = conn

        def __getattr__(self, name):
            got = getattr(self.conn, name)
            if name not in ("execute", "commit"):
                return got

            def call(*args):
                global seen
                out = got(*args)
                if name == "commit" or args[0].lstrip().startswith((
                        "CREATE TABLE bag_scores", "CREATE TABLE index_identity", "UPDATE _meta", "CHECKPOINT")):
                    seen += 1
                    if seen == last:
                        os.kill(os.getpid(), signal.SIGKILL)
                return out
            return call

    indexer.connect_index = lambda *a, **kw: Dies(real(*a, **kw))
    indexer.BagIndex(sys.argv[1]).close()
""")


def _index_of_0_9_0(path) -> None:
    """One tagged bag, in the tables as 0.9.0 left them (schema version 1)."""
    index = BagIndex(path)
    index.conn.execute("INSERT INTO bags (id, path, fingerprint) VALUES (1, '/bags/a.mcap', 'f')")
    index.add_tag(1, "task", "pick")
    for sql in ("DROP TABLE bag_scores", "DROP TABLE index_identity", "UPDATE _meta SET schema_version = 1",
                "CHECKPOINT"):
        index.conn.execute(sql)
    index.close()


@pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL")
def test_an_upgrade_killed_halfway_leaves_the_index_as_it_was(tmp_path):
    # Would catch: DuckDB 1.5 failing to replay a WAL that adds a column, so that a first command after
    # an upgrade, killed within a few ms, left an index with all its tags that nothing could open.
    old = tmp_path / "old.db"
    _index_of_0_9_0(old)
    for last in range(1, 7):  # after each statement of the upgrade, after its commit, and after the checkpoint
        db = tmp_path / f"{last}.db"
        shutil.copy(old, db)
        proc = subprocess.run([sys.executable, "-c", UPGRADE_THEN_DIE, str(db), str(last)],
                              capture_output=True, text=True, timeout=120)
        assert proc.returncode == -signal.SIGKILL, (last, proc.stderr)
        assert Path(f"{db}.wal").exists() == (last == 5), last  # the one that has to be replayed
        with duckdb.connect(str(db)) as conn:
            assert conn.execute("SELECT schema_version FROM _meta").fetchall() == [(3 if last > 4 else 1,)], last
        index = BagIndex(db)
        try:
            assert index.get_bag(1)["tags"] == [{"key": "task", "value": "pick"}], last
            index.update_health_score(1, None, "its end is damaged")
            assert index.get_bag(1)["damage"] == "its end is damaged", last
        finally:
            index.close()


def test_an_index_of_0_9_0_is_read_without_changing_it(tmp_path):
    # Would catch: a search or an agent tool failing on an index that no command has upgraded yet.
    db = tmp_path / "old.db"
    _index_of_0_9_0(db)
    before = db.read_bytes()
    index = BagIndex(db, read_only=True)
    try:
        for bag in (index.get_bag(1), index.get_bag_by_path("/bags/a.mcap"), *index.list_bags(), *index.search("a.mcap")):
            assert bag["path"] == "/bags/a.mcap" and bag["damage"] is None and bag["tags"]
    finally:
        index.close()
    assert db.read_bytes() == before


def test_an_index_with_a_damaged_wal_is_told_to_keep_the_rest(tmp_path, monkeypatch):
    # Would catch: "Build it again, without its tags, notes and datasets", though only what was written
    # last, still beside the file, was damaged.
    db = tmp_path / "my index.db"
    _index_of_0_9_0(db)
    error = duckdb.InternalException("INTERNAL Error: Failure while replaying WAL file")
    wal = Path(f"{db}.wal")
    wal.write_bytes(b"x")
    why, fix = index_problem(db, error, " --db X")
    assert why == "it's damaged" and "Build it again" not in fix and "tags" not in fix
    command = fix[fix.index("mv "):]
    subprocess.run(command, shell=True, check=True)
    assert not wal.exists()
    BagIndex(db).close()
    assert "Build it again, without its tags" in index_problem(db, error, " --db X")[1]
