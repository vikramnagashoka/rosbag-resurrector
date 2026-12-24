"""What ``resurrector scan`` leaves in the index.

Before: Ctrl+C was reported as an error of the bag being indexed and the scan
went on; ``--full-hash`` did nothing for a bag that was indexed already; frame
offsets were inserted a row at a time (8 s for 6,700 frames); a bag recorded
again under the same name kept the frame times of the old one.
"""

from __future__ import annotations

import hashlib
import signal
import subprocess
import sys
import time

import duckdb
import pytest
from typer.testing import CliRunner

from resurrector.cli.main import app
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
    def stop_at_b(index, scanned, **kwargs):
        if scanned.path.name == "b.mcap":
            raise interrupt("INTERRUPT Error: Interrupted!")
        return index_bag(index, scanned, **kwargs)

    monkeypatch.setattr(indexer, "index_bag", stop_at_b)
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
            "def slow(*a, **kw):\n    r = real(*a, **kw); print('one done', flush=True); time.sleep(60); return r\n"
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
    index.conn.execute("UPDATE bags SET scored_by = '0.1' WHERE path LIKE '%a.mcap'")  # rules may have changed
    index.conn.execute("DELETE FROM frame_offsets WHERE bag_id = (SELECT id FROM bags WHERE path LIKE '%c.mcap')")
    index.close()
    assert scanned("--skip-frame-index") == ("Indexed 1 of 4 bag(s), 3 unchanged. The index holds 4.", ["a.mcap"])
    assert scanned()[1] == ["c.mcap"]
    assert scanned()[1] == []


def test_a_bag_whose_scan_was_killed_before_its_score_is_read_again(folder, db):
    """Would have caught: the old score standing for a bag that was recorded again."""
    index = BagIndex(db)
    [first, *_] = scan_path(folder)
    index_bag(index, first)
    assert index.up_to_date(first)
    generate_bag(folder / "a.mcap", BagConfig(duration_sec=1.0))
    [changed, *_] = scan_path(folder)
    from resurrector import BagFrame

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
