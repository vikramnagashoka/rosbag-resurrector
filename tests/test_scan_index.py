"""What ``resurrector scan`` leaves in the index.

Before: Ctrl+C was reported as an error of the bag being indexed and the scan
went on; ``--full-hash`` did nothing for a bag that was indexed already; frame
offsets were inserted a row at a time (8 s for 6,700 frames); a bag recorded
again under the same name kept the frame times of the old one.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

import duckdb
import pytest
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.core.dataset import BagRef, DatasetManager
from resurrector import BagFrame
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import indexer
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.cli_logging import restored_logging


@pytest.fixture(autouse=True)
def _logging():
    with restored_logging():
        yield


@pytest.fixture
def folder(tmp_path):
    root = tmp_path / "bags"
    root.mkdir()
    for name in ("a", "b", "c"):
        generate_bag(root / f"{name}.mcap", BagConfig(duration_sec=0.5))
    return root


@pytest.fixture
def db(tmp_path):
    return tmp_path / "index.db"


def scan(*args):
    return CliRunner().invoke(app, ["scan", *map(str, args)], env={"COLUMNS": "2000"})


@pytest.mark.parametrize("interrupt", [KeyboardInterrupt, duckdb.InterruptException])
def test_ctrl_c_stops_the_scan_and_keeps_what_is_done(folder, db, monkeypatch, interrupt):
    """DuckDB takes the signal itself while it runs a query and raises its own exception."""
    write = BagIndex.upsert_bag

    def stop_at_b(self, scanned, *args, **kwargs):
        if scanned.path.name == "b.mcap":
            raise interrupt("INTERRUPT Error: Interrupted!")
        return write(self, scanned, *args, **kwargs)

    monkeypatch.setattr(BagIndex, "upsert_bag", stop_at_b)
    result = scan(folder, "--db", db)
    assert result.exit_code == 130 and "Stopped. Indexed 1 of 3 bag(s)" in result.output
    assert "Error" not in result.output
    monkeypatch.undo()
    assert "Indexed 2 of 3 bag(s), 1 unchanged. The index holds 3." in scan(folder, "--db", db).output


@pytest.mark.skipif(sys.platform == "win32", reason="sends SIGINT")
def test_a_real_ctrl_c(folder, db):
    # The handler is set by hand: a test run started in the background (`pytest &`)
    # hands down an ignored SIGINT, and Python then leaves it ignored.
    code = ("import signal; signal.signal(signal.SIGINT, signal.default_int_handler)\n"
            "import sys, time; from resurrector.ingest import indexer; real = indexer.index_bag\n"
            "def slow(*a, **kw):\n    r = real(*a, **kw); print('one done', flush=True)\n    for _ in range(600): time.sleep(0.1)\n    return r\n"
            "indexer.index_bag = slow\nfrom resurrector.cli.main import app\nsys.argv = ['resurrector', *sys.argv[1:]]\napp()")
    p = subprocess.Popen([sys.executable, "-c", code, "scan", str(folder), "--db", str(db)],
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        while "one done" not in p.stdout.readline():
            assert p.poll() is None
        time.sleep(0.2)
        p.send_signal(signal.SIGINT)
        out, _ = p.communicate(timeout=30)
    finally:
        p.kill()
    assert p.returncode == 130 and "Stopped. Indexed 0 of 3" in out and "Traceback" not in out


def test_full_hash_fills_in_bags_that_were_indexed_without_it(folder, db):
    assert scan(folder, "--db", db).exit_code == 0
    assert scan(folder, "--db", db, "--full-hash").exit_code == 0
    assert scan(folder, "--db", db).exit_code == 0  # and a plain scan doesn't drop it
    index = BagIndex(db)
    bag = index.get_bag_by_path((folder / "a.mcap").resolve())
    index.close()
    assert bag["sha256_full"] == hashlib.sha256((folder / "a.mcap").read_bytes()).hexdigest()


def test_only_new_and_changed_bags_are_read_again(folder, db, monkeypatch):
    """Would have caught: a folder with one new recording taking as long as its first scan."""
    read = []
    monkeypatch.setattr(indexer, "index_bag", lambda index, f, **kw: read.append(f.path.name) or index_bag(index, f, **kw))

    def scanned(*args):
        read.clear()
        out = scan(folder, "--db", db, *args).output.splitlines()[-1]
        return out, sorted(read)

    assert scanned() == ("Indexed 3 of 3 bag(s). The index holds 3.", ["a.mcap", "b.mcap", "c.mcap"])
    assert scanned() == ("Indexed 0 of 3 bag(s), 3 unchanged. The index holds 3.", [])
    generate_bag(folder / "d.mcap", BagConfig(duration_sec=0.5))
    generate_bag(folder / "b.mcap", BagConfig(duration_sec=1.0))
    assert scanned() == ("Indexed 2 of 4 bag(s), 2 unchanged. The index holds 4.", ["b.mcap", "d.mcap"])
    index = BagIndex(db)
    index.conn.execute("UPDATE bag_scores SET scored_by = '0.1' WHERE bag_id = (SELECT id FROM bags WHERE path LIKE '%a.mcap')")  # rules may have changed
    index.conn.execute("DELETE FROM frame_offsets WHERE bag_id = (SELECT id FROM bags WHERE path LIKE '%c.mcap')")
    index.close()
    assert scanned("--skip-frame-index") == ("Indexed 1 of 4 bag(s), 3 unchanged. The index holds 4.", ["a.mcap"])
    assert scanned()[1] == ["c.mcap"]
    assert scanned()[1] == []


def test_a_score_another_version_wrote_is_worked_out_again(folder, db):
    """Would have caught: after 0.9 scanned the same index, its scores staying
    whatever you rescanned (it writes ``health_score`` and knows no ``scored_by``)."""
    def scores():
        index = BagIndex(db)
        try:
            return {Path(b["path"]).name: b["health_score"] for b in index.list_bags()}
        finally:
            index.close()

    scan(folder, "--db", db)
    ours = scores()
    index = BagIndex(db)
    index.conn.execute("UPDATE bags SET health_score = health_score - 7 WHERE path LIKE '%b.mcap'")
    index.close()
    assert "Indexed 1 of 3 bag(s), 2 unchanged." in scan(folder, "--db", db).output
    assert scores() == ours


def test_what_another_version_said_of_a_bag_is_looked_at_again(folder, db, monkeypatch):
    """Would catch: a score, or damage, by rules that have changed since."""
    index = BagIndex(db)
    first = scan_path(folder)[0]
    bag_id, _ = index_bag(index, first)
    for damage in (None, "its end is damaged"):
        if damage:
            index.update_health_score(bag_id, None, damage, first.ctime_ns)
        assert index.up_to_date(first)
        with monkeypatch.context() as m:
            m.setattr("resurrector.ingest.indexer.code_version", lambda: "99.0")
            assert not index.up_to_date(first)
    index.close()


def test_what_was_damaged_in_one_file_is_not_said_of_another(folder, db):
    """Would catch: a recording made again, one 0.9 has scored since, or a new bag
    under the ID of one 0.9 removed, still listed as damaged."""
    index = BagIndex(db)
    first, second, _ = scan_path(folder)
    bag_id, _ = index_bag(index, first)

    def damage(bag_id=bag_id):
        return index.get_bag(bag_id)["damage"]

    index.update_health_score(bag_id, None, "its end is damaged", first.ctime_ns)
    assert damage() == "its end is damaged" and index.up_to_date(first)
    # Where nothing tells the damaged file from a good copy with its time (Windows), it's read again.
    index.update_health_score(bag_id, None, "its end is damaged")
    assert damage() == "its end is damaged" and not index.up_to_date(replace(first, ctime_ns=None))
    index.update_health_score(bag_id, None, "its end is damaged", first.ctime_ns - 1)
    assert indexer.has_changed(index.get_bag(bag_id))  # copied again since
    index.conn.execute("UPDATE bags SET health_score = 90 WHERE id = ?", [bag_id])  # as 0.9 writes one
    assert damage() is None and not index.up_to_date(first) and not indexer.has_changed(index.get_bag(bag_id))

    index.update_health_score(bag_id, None, "its end is damaged")
    generate_bag(folder / "a.mcap", BagConfig(duration_sec=1.0))
    [changed, *_] = scan_path(folder)
    index.upsert_bag(changed, BagFrame(changed.path).metadata)
    assert damage() is None

    index.conn.execute("INSERT INTO bag_scores VALUES (?, '0.10.0:damaged', 'gone')", [bag_id + 1])
    assert index.upsert_bag(second, BagFrame(second.path).metadata) == bag_id + 1 and damage(bag_id + 1) is None
    index.update_health_score(bag_id + 1, None, "x")
    index.remove_bag(bag_id + 1)
    assert index.conn.execute("SELECT 1 FROM bag_scores WHERE bag_id = ?", [bag_id + 1]).fetchall() == []
    index.close()


def test_a_bag_whose_scan_was_killed_before_its_score_is_read_again(folder, db):
    """Would have caught: the old score standing for a bag that was recorded again."""
    index = BagIndex(db)
    [first, *_] = scan_path(folder)
    index_bag(index, first)
    assert index.up_to_date(first)
    generate_bag(folder / "a.mcap", BagConfig(duration_sec=1.0))
    [changed, *_] = scan_path(folder)
    index.upsert_bag(changed, BagFrame(changed.path).metadata)
    assert not index.up_to_date(changed) and index.get_bag_by_path(changed.path)["health_score"] is None
    index.close()


def test_a_moved_bag_keeps_its_tags_and_notes(folder, db):
    """Would have caught: a renamed folder's bags coming back as new ones, and
    the tags and notes left on entries whose files are gone."""
    index = BagIndex(db)
    a, b, _ = scan_path(folder)
    ids = [index_bag(index, f)[0] for f in (a, b)]
    index.add_tag(ids[0], "robot", "arm")
    topics = index.get_bag(ids[0])["topics"]
    moved = folder / "kept" / "renamed.mcap"
    moved.parent.mkdir()
    a.path.rename(moved)
    [again] = scan_path(moved)
    assert index_bag(index, again)[0] == ids[0]
    bag = index.get_bag(ids[0])
    assert (bag["path"], bag["tags"], bag["topics"]) == (str(moved.resolve()), [{"key": "robot", "value": "arm"}], topics)

    # A copy is another bag for as long as the first one is there.
    copy = folder / "copy.mcap"
    copy.write_bytes(moved.read_bytes())
    [other] = scan_path(copy)
    assert index_bag(index, other)[0] not in ids
    assert index.count() == 3
    index.close()


@pytest.fixture
def runs(folder):
    """Three recordings that differ (``folder``'s are copies of one)."""
    for i, name in enumerate(("a", "b", "c")):
        generate_bag(folder / f"{name}.mcap", BagConfig(duration_sec=0.5 + i / 10))
    return folder


def tags(db):
    """``{file name: value of its robot tag}``."""
    index = BagIndex(db)
    try:
        return {Path(b["path"]).name: "".join(t["value"] for t in b["tags"]) for b in index.list_bags()}
    finally:
        index.close()


def tag(db, folder, *names):
    index = BagIndex(db)
    for name in names:
        index.add_tag(index.get_bag_by_path(folder / f"{name}.mcap")["id"], "robot", f"{name}'s")
    index.close()


def test_tags_follow_the_recording_when_its_name_is_used_again(runs, db):
    """Would have caught: latest.mcap set aside as z-first.mcap, a new
    recording in its place, and the old one's tags and notes on the new one."""
    (runs / "a.mcap").rename(runs / "latest.mcap")
    assert scan(runs, "--db", db).exit_code == 0
    tag(db, runs, "latest")
    (runs / "latest.mcap").rename(runs / "z-first.mcap")
    generate_bag(runs / "latest.mcap", BagConfig(duration_sec=0.7))
    assert "Indexed 2 of 4 bag(s)" in scan(runs, "--db", db).output
    assert tags(db) == {"b.mcap": "", "c.mcap": "", "latest.mcap": "", "z-first.mcap": "latest's"}


def test_tags_follow_two_bags_that_trade_names(runs, db):
    assert scan(runs, "--db", db).exit_code == 0
    tag(db, runs, "a", "b")
    for old, new in (("a", "x"), ("b", "a"), ("x", "b")):
        (runs / f"{old}.mcap").rename(runs / f"{new}.mcap")
    index = BagIndex(db)
    index_bag(index, scan_path(runs / "a.mcap")[0])  # one scanned, the other not yet
    index.close()
    assert tags(db) == {"a.mcap": "b's", "a (replaced 1).mcap": "a's", "c.mcap": ""}
    assert scan(runs, "--db", db).exit_code == 0
    assert tags(db) == {"a.mcap": "b's", "b.mcap": "a's", "c.mcap": ""}


def test_a_copy_doesnt_take_over_the_entry_of_the_bag_it_was_made_from(folder, db):
    """Would catch: a copy scanned again after the first one was deleted, and the two entries changing places."""
    first, copy = folder / "a.mcap", folder / "copy.mcap"
    copy.write_bytes(first.read_bytes())
    with contextlib.closing(BagIndex(db)) as index:
        ids = [index_bag(index, next(iter(scan_path(p))))[0] for p in (first, copy)]
        first.unlink()
        assert index_bag(index, next(iter(scan_path(copy))))[0] == ids[1]
        assert index.bag_paths() == {ids[0]: str(first), ids[1]: str(copy)}


@pytest.mark.parametrize("names", [("x", "y"), ("x", "x")])
def test_two_scans_at_once_lose_no_bag(folder, db, monkeypatch, names):
    """Would catch: two copies of a bag that is gone, scanned at once in the
    dashboard, both given its entry, so that one of them wasn't in the index;
    and a scan of the same new bag twice, one of them failing."""
    bag = (folder / "a.mcap").read_bytes()
    with contextlib.closing(BagIndex(db)) as index:
        index_bag(index, scan_path(folder / "a.mcap")[0])
    (folder / "a.mcap").unlink()
    paths = [folder / f"{name}.mcap" for name in names]
    for path in paths:
        path.write_bytes(bag)

    look = BagIndex._moved_from
    both = threading.Barrier(2)

    def look_together(index, scanned):
        found = look(index, scanned)
        with contextlib.suppress(threading.BrokenBarrierError):
            both.wait(0.3)
        return found

    monkeypatch.setattr(BagIndex, "_moved_from", look_together)

    def one(path):
        with contextlib.closing(BagIndex(db)) as index:
            return index_bag(index, scan_path(path)[0])[0]

    with ThreadPoolExecutor(2) as pool:
        ids = list(pool.map(one, paths))
    with contextlib.closing(BagIndex(db)) as index:
        assert index.bag_paths() == {i: str(p.resolve()) for i, p in zip(ids, paths)}
        assert index.count() == len(set(names))


def test_a_bag_that_grew_keeps_its_tags(folder, db):
    """The same name and nothing else to go by: it is the same bag."""
    assert scan(folder, "--db", db).exit_code == 0
    tag(db, folder, "a")
    generate_bag(folder / "a.mcap", BagConfig(duration_sec=0.9))
    assert scan(folder, "--db", db).exit_code == 0
    assert tags(db)["a.mcap"] == "a's"


def version_refs(datasets):
    return {version: json.loads(text)["bag_refs"] for version, text in
            datasets.conn.execute("SELECT version, config_json FROM dataset_versions").fetchall()}


def test_dataset_versions_follow_a_moved_bag(runs, db, tmp_path, monkeypatch):
    """Would have caught: a renamed folder whose bags kept their tags after a
    scan, and whose dataset versions could no longer be exported."""
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    assert scan(runs, "--db", db).exit_code == 0
    datasets = DatasetManager(db)
    datasets.create("grasps")
    refs = [BagRef(str(runs / f"{n}.mcap"), topics=["/imu/data"]) for n in ("a", "b")]
    datasets.create_version("grasps", "1.0", refs)
    # As 0.9.0 stored one: the path and no fingerprint.
    datasets.create_version("grasps", "0.9", refs[:1])
    [(old, text)] = datasets.conn.execute(
        "SELECT id, config_json FROM dataset_versions WHERE version = '0.9'").fetchall()
    config = json.loads(text)
    config["bag_refs"] = [{k: v for k, v in r.items() if k not in ("fingerprint", "size", "mtime_ns")}
                          for r in config["bag_refs"]]
    datasets.conn.execute("UPDATE dataset_versions SET config_json = ? WHERE id = ?", [json.dumps(config), old])
    datasets.close()

    # The folder has a new name, and so has b; its old one is another recording's.
    moved = runs.rename(tmp_path / "2026 runs")
    (moved / "b.mcap").rename(moved / "grasp.mcap")
    generate_bag(moved / "b.mcap", BagConfig(duration_sec=0.8))
    result = CliRunner().invoke(app, ["dataset", "export", "grasps", "1.0", "-o", str(tmp_path / "out"), "--db", str(db)],
                                env={"COLUMNS": "2000"})
    assert result.exit_code == 1 and "on its new folder and the version follows it" in " ".join(result.output.split())
    assert scan(moved, "--db", db).exit_code == 0
    datasets = DatasetManager(db)
    assert {version: [Path(r["path"]).name for r in refs] for version, refs in version_refs(datasets).items()} == {
        "0.9": ["a.mcap"], "1.0": ["a.mcap", "grasp.mcap"]}
    for version in ("0.9", "1.0"):
        out = datasets.export_version("grasps", version, str(tmp_path / "out"))
        assert (Path(out) / "README.md").exists()
    datasets.close()


def test_a_copy_leaves_dataset_versions_alone(folder, db, tmp_path):
    datasets = DatasetManager(db)
    datasets.create("grasps")
    datasets.create_version("grasps", "1.0", [BagRef(str(folder / "a.mcap"))])
    datasets.close()
    (folder / "0-copy.mcap").write_bytes((folder / "a.mcap").read_bytes())
    assert scan(folder, "--db", db).exit_code == 0
    datasets = DatasetManager(db)
    assert version_refs(datasets)["1.0"][0]["path"] == str((folder / "a.mcap").resolve())
    datasets.close()


def test_a_search_word_is_taken_as_typed(folder, db):
    """Would have caught: qzx_1 finding bags of any name with one letter
    there, and 100% finding every bag."""
    # Not "run": a search looks at the whole path, and CI's is /tmp/pytest-of-runner.
    for old, new in (("a", "qzx_1"), ("b", "qzx-1"), ("c", "100%")):
        (folder / f"{old}.mcap").rename(folder / f"{new}.mcap")
    assert scan(folder, "--db", db).exit_code == 0
    index = BagIndex(db)
    found = {q: [Path(b["path"]).name for b in index.search(q)] for q in ("qzx_1", "100%", "qzx", "\\")}
    index.close()
    assert found["qzx_1"] == ["qzx_1.mcap"] and found["100%"] == ["100%.mcap"]
    assert len(found["qzx"]) == 2 and not found["\\"]


def test_a_bag_recorded_again_gets_its_own_frame_times(folder, db):
    index = BagIndex(db)
    [first, *_] = scan_path(folder)
    bag_id, _ = index_bag(index, first, frame_offsets=True)
    before = index.get_frame_timestamp(bag_id, "/camera/rgb", 1)
    generate_bag(folder / "a.mcap", BagConfig(duration_sec=0.5, camera_hz=10.0))
    [changed, *_] = scan_path(folder)
    assert index_bag(index, changed, frame_offsets=True)[0] == bag_id
    after = index.get_frame_timestamp(bag_id, "/camera/rgb", 1)
    index.close()
    assert before and after and after != before  # 33 ms and 100 ms into the bag


def test_frame_offsets_go_in_as_one_statement(db):
    """300,000 rows; a row at a time takes minutes."""
    index = BagIndex(db)
    rows = [(i, 10**18 + i) for i in range(300_000)]
    started = time.monotonic()
    index.insert_frame_offsets(1, "/cam", rows)
    index.insert_frame_offsets(1, "/cam", rows[:10] + [(300_000, 5)])  # known ones are skipped
    assert time.monotonic() - started < 20
    assert index.get_frame_timestamp(1, "/cam", 299_999) == 10**18 + 299_999
    assert index.get_frame_timestamp(1, "/cam", 300_000) == 5
    index.close()


def test_a_bag_is_written_with_all_its_topics_or_not_at_all(folder, db):
    """Would have caught: a scan killed between the two leaving a bag that looks indexed, with no topics."""
    index = BagIndex(db)
    [scanned, *_] = scan_path(folder)
    from resurrector import BagFrame

    metadata = BagFrame(scanned.path).metadata
    good = metadata.topics
    metadata.topics = [*good[:2], None]
    with pytest.raises(AttributeError):
        index.upsert_bag(scanned, metadata)
    assert index.count() == 0
    metadata.topics = good
    index.upsert_bag(scanned, metadata)
    assert len(index.get_bag_by_path(scanned.path)["topics"]) == len(good)
    index.close()
