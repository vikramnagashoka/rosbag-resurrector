"""``resurrector list``, ``prune`` and ``tag``: what the index holds, all of it.

Before: ``list`` stopped at 100 bags without a word, couldn't filter by the
tags ``tag`` writes, answered a bad date with a traceback, and showed a
deleted bag's old score as if the file were there. ``tag`` said "Added tag"
for text it had dropped and "Removed tag" for one that wasn't there, and
didn't find a ROS 2 recording folder.
"""

from __future__ import annotations

import json
import os

import pytest
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.indexer import BagIndex

DAY = 86_400 * 10**9
T0 = 1_767_225_600 * 10**9  # 2026-01-01 00:00 UTC


@pytest.fixture
def db(tmp_path):
    return tmp_path / "index.db"


@pytest.fixture
def bag(tmp_path):
    return generate_bag(tmp_path / "run.mcap", BagConfig(duration_sec=0.3))


def _run(*args, **kw):
    # 80 columns, which a pipe must ignore.
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "80"}, **kw)


def _fill(db, bags):
    """An index of bags given as ``(path, start day of 2026, score)``."""
    index = BagIndex(db)
    index.conn.executemany(
        "INSERT INTO bags (id, path, start_time_ns, message_count, duration_sec, size_bytes, health_score)"
        " VALUES (?, ?, ?, 10, 1.5, 2048, ?)",
        [(i, str(path), T0 + day * DAY, score) for i, (path, day, score) in enumerate(bags, 1)])
    index.close()


def test_list_says_n_of_m(db):
    # Would catch: 130 bags indexed, 100 shown, and nothing said so.
    _fill(db, [(f"/bags/{i:03}.mcap", i, 90) for i in range(130)])
    out = _run("list", "--db", db).stdout
    assert out.count(".mcap") == 100 and "/bags/129.mcap" in out and "/bags/029.mcap" not in out
    assert "Showing 100 of 130 bags, newest first. --limit 0 shows all." in out
    out = _run("list", "--db", db, "--limit", 0).stdout
    # Would catch: the count only said when the table is cut short.
    assert out.count(".mcap") == 130 and "Showing" not in out and "\n130 bags.\n" in out
    assert "\n11 of 130 bags match.\n" in _run("list", "--db", db, "--after", "2026-04-30").stdout
    assert "Showing 5 of 130" in _run("list", "--db", db, "-n", 5).stdout
    payload = json.loads(_run("list", "--db", db, "--json", "-").stdout)
    assert (payload["count"], payload["total"], payload["truncated"]) == (100, 130, True)
    assert "--limit 0" in payload["hint"]


@pytest.mark.parametrize("args,shown", [
    (["--tag", "task:pick"], ["a"]), (["--tag", "task"], ["a", "b"]), (["--tag", "task:nope"], []),
    (["--before", "2026-01-03"], ["a", "b"]),  # c starts on the 3rd at 00:00
    (["--after", "2026-01-03"], ["c"]), (["--min-health", "80"], ["a", "c"]),
])
def test_list_filters(db, args, shown):
    # Would catch: no way to list by tag, though tag's help said list does;
    # --before a date including bags that start on it.
    _fill(db, [("/x/a.mcap", 0, 100), ("/x/b.mcap", 1, 50), ("/x/c.mcap", 2, 80)])
    index = BagIndex(db)
    index.add_tag(1, "task", "pick")
    index.add_tag(2, "task", "place")
    index.close()
    out = _run("list", "--db", db, *args).stdout
    assert [n for n in "abc" if f"/x/{n}.mcap" in out] == shown
    if not shown:
        assert "No bag matches. The index holds 3." in out


@pytest.mark.parametrize("args,option", [
    (["--after", "yesterday"], "--after"), (["--before", "2026-13-01"], "--before"),
    (["--min-health", "101"], "--min-health"), (["--limit", "-1"], "--limit"),
])
def test_list_refuses_a_bad_filter(db, args, option):
    # Would catch: a ValueError traceback for a date, and --min-health 800
    # answered with an empty list.
    r = _run("list", "--db", db, *args)
    assert r.exit_code == 2 and option in r.stderr and "Traceback" not in r.output


def test_an_empty_index_says_how_to_fill_it(db):
    # Would catch: "No bags found." with no next step on a first run, or a
    # hint that forgets the --db in use.
    BagIndex(db).close()
    assert f"resurrector scan FOLDER --db {db}" in _run("list", "--db", db).stdout


def test_a_deleted_bag_is_missing_until_pruned(db, bag, tmp_path):
    # Would catch: a deleted bag listed with its old 100/100, and no command
    # to drop it, or one that drops it unasked.
    gone = generate_bag(tmp_path / "gone.mcap", BagConfig(duration_sec=0.3))
    assert _run("scan", tmp_path, "--db", db).exit_code == 0
    assert "Nothing to drop: all 2" in _run("prune", "--db", db).stdout
    _run("tag", gone, "--add", "task:pick", "--db", db)
    index = BagIndex(db)
    index.add_annotation(index.get_bag_by_path(gone.resolve())["id"], 5, "bumped the table")
    index.close()
    gone.unlink()

    rows = [line for line in _run("list", "--db", db).stdout.splitlines() if ".mcap" in line]
    assert ["missing" in r for r in rows if "gone.mcap" in r] == [True]
    assert ["100/100" in r for r in rows if "run.mcap" in r] == [True]
    assert "1 missing" in _run("list", "--db", db).stdout
    assert {os.path.basename(b["path"]): b["missing"] for b in json.loads(
        _run("list", "--db", db, "--json", "-").stdout)["bags"]} == {"gone.mcap": True, "run.mcap": False}

    # Not a terminal, so it can't ask: it names what would go and stops.
    r = _run("prune", "--db", db)
    assert r.exit_code == 1 and "gone.mcap  (and its 1 tag, 1 note)" in r.stdout
    assert "Dropped nothing. Add --yes" in r.stderr
    assert "gone.mcap" in _run("list", "--db", db).stdout
    r = _run("prune", "--yes", "--db", db)
    assert r.exit_code == 0 and "Dropped 1. The index holds 1." in r.stdout
    out = _run("list", "--db", db).stdout
    assert "gone.mcap" not in out and "run.mcap" in out
    index = BagIndex(db)
    assert index.conn.execute("SELECT COUNT(*) FROM annotations").fetchone() == (0,)
    index.close()


def test_a_bag_cut_or_replaced_since_the_scan_is_marked(db, bag, tmp_path):
    # Would catch: a recording cut short, or replaced by another, listed with the 100/100 of the
    # old file, also after a scan that couldn't read the new one.
    same = generate_bag(tmp_path / "same.mcap", BagConfig(duration_sec=0.3))
    assert _run("scan", tmp_path, "--db", db).exit_code == 0
    assert "2 bags." in _run("list", "--db", db).stdout and "changed" not in _run("list", "--db", db).stdout
    whole = bag.read_bytes()
    bag.write_bytes(whole[:len(whole) // 2])

    def rows(out: str, word: str) -> list[tuple[bool, bool]]:
        return [("run.mcap" in r, word in r) for r in out.splitlines() if ".mcap  │" in r or ".mcap │" in r]

    out = _run("list", "--db", db).stdout
    assert rows(out, "changed") == [(True, True), (False, False)], out
    assert "1 changed since the scan. To score again: " in out
    assert f"resurrector scan {bag.resolve()} --db {db}\n" in out
    for _ in range(2):
        assert _run("scan", tmp_path, "--db", db).exit_code == 0  # the cut bag fails, the other is indexed
        out = _run("list", "--db", db).stdout
        assert rows(out, "damaged") == [(True, True), (False, False)] and "100/100" not in out.split("run.mcap")[1][:60], out
        assert "Damaged: run.mcap: it was cut off or damaged" in out and "changed since" not in out
    entries = json.loads(_run("list", "--db", db, "--json", "-").stdout)["bags"]
    assert {os.path.basename(b["path"]): (b["changed"], b["health_score"]) for b in entries} \
        == {"run.mcap": (False, None), "same.mcap": (False, 100)}

    # The recording is whole again.
    bag.write_bytes(whole)
    assert "changed" in _run("list", "--db", db).stdout
    assert _run("scan", tmp_path, "--db", db).exit_code == 0
    assert "changed" not in _run("list", "--db", db).stdout
    same.unlink()  # gone isn't changed
    assert [(b["missing"], b["changed"]) for b in json.loads(_run("list", "--db", db, "--json", "-").stdout)["bags"]
            if b["path"].endswith("same.mcap")] == [(True, False)]


def test_a_recording_folder_changes_with_any_of_its_files(tmp_path):
    # Would catch: a rosbag2 folder compared by the folder's own size and time.
    from resurrector.ingest.indexer import has_changed
    from resurrector.ingest.scanner import scan_path

    folder = tmp_path / "rec"
    folder.mkdir()
    (folder / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  version: 5\n")
    (folder / "rec_0.db3").write_bytes(b"SQLite format 3\0" + bytes(100))
    [scanned] = scan_path(folder)
    row = {"path": str(scanned.path), "size_bytes": scanned.size_bytes, "mtime": scanned.mtime}
    (folder / "rec.txt").write_text("a note")  # not part of the recording
    assert not has_changed(row)
    with (folder / "rec_0.db3").open("ab") as f:
        f.write(b"more")
    assert has_changed(row)


def test_missing_bags_changes_nothing(db, tmp_path):
    # Would catch: looking for missing bags setting their score to -1, as
    # validate_paths does.
    _fill(db, [(tmp_path / "gone.mcap", 0, 90)])
    index = BagIndex(db)
    assert [b["path"] for b in index.missing_bags()] == [str(tmp_path / "gone.mcap")]
    assert index.list_bags()[0]["health_score"] == 90
    index.close()


def test_search_returns_every_match(db):
    # Would catch: search() stopping at 100 without saying so.
    from resurrector import search

    _fill(db, [(f"/bags/{i:03}.mcap", i, 90) for i in range(130)])
    assert len(search("health:>80", db_path=db)) == 130
    assert len(search("health:>80", db_path=db, limit=7)) == 7


class TestTag:
    @pytest.fixture
    def tagged(self, db, bag):
        assert _run("scan", bag, "--db", db).exit_code == 0
        assert _run("tag", bag, "--add", "task:pick", "--db", db).exit_code == 0
        return lambda *args: _run("tag", bag, *args, "--db", db)

    @pytest.mark.parametrize("bad", ["pick", ":x", "task:", " : "])
    def test_refuses_what_isnt_key_value(self, tagged, bad):
        # Would catch: `--add pick` ignored and followed by "Current tags".
        r = tagged("--add", "a:b", "--add", bad)
        assert r.exit_code == 2 and "isn't key:value" in r.stderr
        assert "Current tags: task:pick\n" in tagged().stdout  # a:b wasn't added either

    @pytest.mark.parametrize("missing", ["robot", "task:place"])
    def test_removing_a_tag_that_isnt_there_is_said(self, tagged, missing):
        # Would catch: "Removed tag: robot" when there was none.
        r = tagged("--remove", missing)
        assert r.exit_code == 1 and f"No tag {missing} on run.mcap" in r.stderr and "It has task:pick." in r.stderr

    def test_a_ros2_recording_folder(self, db, tmp_path):
        # Would catch: "Bag not found in index. Run resurrector scan run_042
        # first", and the same again after that scan: the index has the path
        # of the .mcap inside the folder.
        folder = tmp_path / "recordings" / "run_042"
        folder.mkdir(parents=True)
        generate_bag(folder / "run_042_0.mcap", BagConfig(duration_sec=0.3))
        (folder / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: mcap\n")
        assert _run("scan", folder, "--db", db).exit_code == 0
        r = _run("tag", folder, "--add", "x:y", "--db", db)
        assert r.exit_code == 0, r.output
        assert "run_042_0.mcap" in _run("list", "--tag", "x:y", "--db", db).stdout
        # The folder above it isn't a bag, so advice to scan it wouldn't help.
        r = _run("tag", folder.parent, "--add", "x:y", "--db", db)
        assert r.exit_code == 1 and "is a folder with 1 bag in it" in r.stderr
        # Split into two files: each is a bag of its own.
        generate_bag(folder / "run_042_1.mcap", BagConfig(duration_sec=0.3))
        r = _run("tag", folder, "--add", "x:z", "--db", db)
        assert r.exit_code == 1 and "run_042_0.mcap" in r.stderr and "Traceback" not in r.output


@pytest.mark.parametrize("command", [("list",), ("dataset", "list")], ids=" ".join)
def test_a_look_at_an_index_that_is_not_there_yet_leaves_no_file(tmp_path, monkeypatch, command):
    # Would catch: a file named ":memory:" in the folder where the first command was run.
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    (tmp_path / "here").mkdir()
    monkeypatch.chdir(tmp_path / "here")
    result = _run(*command)
    assert result.exit_code == 0, result.output
    assert list((tmp_path / "here").iterdir()) == [] and not list(tmp_path.glob("home/*.db*"))
