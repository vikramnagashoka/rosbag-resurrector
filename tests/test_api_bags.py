"""The dashboard's list of bags, and what it says about one it can't open.

The pages show the API's words as they are, so each test checks the message,
not only the status.
"""

from __future__ import annotations

import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from resurrector.dashboard.api import app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.indexer import BagIndex, default_index_path, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.odd_bags import write_odd_bags
from tests.fixtures.run_bags import T0, write_run


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    # Errors as a browser gets them, not raised here.
    return TestClient(app, raise_server_exceptions=False)


def _index(*paths: Path) -> list[int]:
    index = BagIndex()
    try:
        return [index_bag(index, scan_path(p)[0])[0] for p in paths]
    finally:
        index.close()


# --- The list ---------------------------------------------------------------


def _add_records(n: int) -> None:
    index = BagIndex()
    try:
        index.conn.executemany(
            "INSERT INTO bags (id, path, start_time_ns, health_score) VALUES (nextval('bag_id_seq'), ?, ?, 90)",
            [(f"/data/run_{i:03}.mcap", T0 + i) for i in range(n)])
    finally:
        index.close()


def test_every_bag_is_listed(client):
    # Would catch: 50 of 122 bags in the Library, 100 in a search, and nothing saying so.
    _add_records(230)
    for url in ("/api/bags", "/api/bags?search=run_", "/api/search?q=run_", "/api/bags?min_health=80"):
        assert len(client.get(url).json()) == 230, url
    page = client.get("/api/bags", params={"limit": 100, "offset": 200})
    assert (len(page.json()), page.headers["X-Total-Count"]) == (30, "230")
    page = client.get("/api/bags", params={"search": "run_1", "limit": 10, "offset": 95})
    assert (len(page.json()), page.headers["X-Total-Count"]) == (5, "100")


def test_a_filter_that_cannot_be_read_is_named(client):
    # Would catch: "Internal Server Error" for a mistyped date.
    for url in ("/api/bags?after=yesterday", "/api/bags?search=after:yesterday", "/api/search?q=after:yesterday"):
        r = client.get(url)
        assert r.status_code == 400 and "yesterday" in r.json()["detail"], url


def test_bags_with_one_file_name_have_labels_that_tell_them_apart(client, tmp_path):
    # Would catch: Compare runs merging run_a/run.mcap and run_b/run.mcap under the name "run".
    a = write_run(tmp_path / "run_a" / "run.mcap", [(0, 1.0), (1, 1.0)])
    b = write_run(tmp_path / "run_b" / "run.mcap", [(0, 5.0), (1, 5.0)])
    c = write_run(tmp_path / "alone.mcap", [(0, 9.0), (1, 9.0)])
    ids = _index(a, b, c)
    labels = {bag["id"]: bag["label"] for bag in client.get("/api/bags").json()}
    assert [labels[i] for i in ids] == ["run_a/run.mcap", "run_b/run.mcap", "alone.mcap"]
    assert client.get(f"/api/bags/{ids[0]}").json()["label"] == "run_a/run.mcap"
    for body in ({}, {"layout": "series"}):
        r = client.post("/api/compare/topics", json={"bag_ids": ids[:2], "topic": "/signal", **body})
        assert r.json()["labels"] == ["run_a/run.mcap", "run_b/run.mcap"]
    # The same name as on the page even when it isn't needed to tell these two apart.
    r = client.post("/api/compare/topics", json={"bag_ids": [ids[0], ids[2]], "topic": "/signal"})
    assert r.json()["labels"] == ["run_a/run.mcap", "alone.mcap"]
    r = client.post("/api/compare/topics", json={"bag_ids": [ids[2], ids[2]], "topic": "/signal"})
    assert len(set(r.json()["labels"])) == 2


# --- Paths typed into a page --------------------------------------------------


def test_typed_paths_are_read_like_a_shell_reads_them(client, tmp_path, monkeypatch):
    # Would catch: the README's own "~/.resurrector/" refused, and exports to
    # ~/out landing in a folder named "~" beside the dashboard.
    home = tmp_path / "home"
    write_run(home / "my bags" / "a.mcap", [(0, 1.0), (1, 2.0)])
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.chdir(tmp_path)
    for typed in ("~/my bags", "~/my bags/ ", "$HOME/my bags", "${HOME}/my bags", f"'{home}/my bags'", '"~/my bags"'):
        r = client.post("/api/scan", params={"path": typed})
        assert r.status_code == 200 and r.json()["scanned"] == 1 and not r.json()["errors"], (typed, r.text)
    [bag] = client.get("/api/bags").json()
    window = {"start_sec": 0, "end_sec": 1, "topics": ["/signal"], "format": "mcap"}
    r = client.post(f"/api/bags/{bag['id']}/trim", json={**window, "output_path": "~/out/cut.mcap"})
    assert r.status_code == 200, r.text
    r = client.post(f"/api/bags/{bag['id']}/export", params={"topics": "/signal", "format": "csv", "output_dir": "~/out/csv"})
    assert r.status_code == 200, r.text
    assert (home / "out" / "cut.mcap").is_file() and list((home / "out" / "csv").glob("*.csv"))
    assert not (tmp_path / "~").exists()


def test_other_variables_in_a_path_are_left_alone(client, tmp_path, monkeypatch):
    # An error message repeats the path, so expanding any variable would show its value.
    monkeypatch.setenv("SOME_API_KEY", "sk-secret")
    r = client.post("/api/scan", params={"path": "/$SOME_API_KEY/bags"})
    assert r.status_code == 403 and "sk-secret" not in r.text


def test_a_folder_that_is_not_there_is_named_in_full(client, tmp_path):
    r = client.post("/api/scan", params={"path": f" {tmp_path}/nope "})
    assert r.status_code == 400 and f"{tmp_path.resolve()}/nope" in r.json()["detail"]


# --- A bag whose file is gone or locked ---------------------------------------


def _requests(bag: int, other: int, out: Path):
    b = f"/api/bags/{bag}"
    window = "start_sec=0&end_sec=0.5&use_llm=false"
    yield from (("GET", b + path, None) for path in (
        "/health", f"/explain?{window}", f"/report?{window}", "/timeline", "/topics/imu/data",
        "/topics/imu/data?layout=series", "/stats?topic=/imu/data", "/sync?topics=/imu/data,/joint_states",
        "/decoders", "/density", "/topics/camera/rgb/frame/0", "/topics/camera/rgb/thumbnail", "/scene/tf-tree",
        "/scene/pointcloud?topic=/imu/data", "/scene/markers?topic=/imu/data", "/scene/urdf-from-bag",
        "/scene/camera-frame-at?topic=/camera/rgb&t_sec=0",
    ))
    yield "GET", f"/api/diff?bag_a_id={bag}&bag_b_id={other}", None
    yield "GET", f"/api/diff?bag_a_id={other}&bag_b_id={bag}", None
    yield "POST", f"{b}/export?topics=/imu/data&format=csv&output_dir={out}", None
    yield "POST", f"{b}/trim", {
        "start_sec": 0, "end_sec": 0.5, "topics": ["/imu/data"], "format": "mcap", "output_path": str(out / "t.mcap")}
    yield "POST", "/api/transforms/preview", {
        "bag_id": bag, "topic": "/imu/data", "op": "abs", "column": "linear_acceleration.x"}
    yield "POST", "/api/compare/topics", {"bag_ids": [other, bag], "topic": "/imu/data", "layout": "series"}


@pytest.fixture
def two_bags(client, tmp_path):
    bags = [generate_bag(tmp_path / "bags" / name, BagConfig(duration_sec=0.5)) for name in ("gone.mcap", "here.mcap")]
    return bags, _index(*bags)


def _check_all(client, bag, other, out, says: list[str], *status: int) -> None:
    wrong = {}
    for method, url, body in _requests(bag, other, out):
        r = client.request(method, url, json=body)
        detail = r.json().get("detail") if "json" in r.headers["content-type"] else r.text
        if r.status_code not in status or not all(s in str(detail) for s in says):
            wrong[url] = (r.status_code, detail)
    assert not wrong


def test_every_view_says_that_the_file_is_gone(client, two_bags, tmp_path):
    # Would catch: "Internal Server Error" in 20 places, with the reason only in the server's log.
    [gone, _], [bag, other] = two_bags
    gone.unlink()
    _check_all(client, bag, other, tmp_path / "out", ["file is gone", str(gone.resolve())], 404)


@pytest.mark.skipif(sys.platform == "win32" or (hasattr(os, "geteuid") and os.geteuid() == 0),
                    reason="needs POSIX permissions enforced for this user")
def test_every_view_says_that_the_file_is_locked(client, two_bags, tmp_path):
    [locked, _], [bag, other] = two_bags
    locked.chmod(0)
    try:
        _check_all(client, bag, other, tmp_path / "out", ["permission denied", str(locked.resolve())], 403)
    finally:
        locked.chmod(0o644)


def _shardless(path: Path) -> None:
    path.mkdir()
    (path / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: sqlite3\n")


@pytest.mark.parametrize("becomes, says", [
    (Path.mkdir, "is a folder with no bags in it"),
    (_shardless, "has a metadata.yaml, but no recording beside it"),
    (lambda path: (path.mkdir(), (path / "run_0.db3").write_bytes(b"")), "run_0.db3"),
    (lambda path: (path.mkdir(), (path / "run_0.mcap.zstd").write_bytes(b"")), "no bags in it"),
], ids=["empty folder", "no shards", "no metadata", "compressed"])
def test_every_view_says_that_the_folder_holds_no_recording(client, two_bags, tmp_path, becomes, says):
    """Would catch: "Something went wrong in the dashboard (ValueError)" on 20 routes."""
    [path, _], [bag, other] = two_bags
    path.unlink()
    becomes(path)
    _check_all(client, bag, other, tmp_path / "out", [path.name, says], 400, 422)


def test_every_view_says_that_a_rosbag2_folder_is_gone(client, two_bags, tmp_path):
    """Would catch: "Unsupported file format: 'run'" for a path without an ending."""
    [bag, other], folder = two_bags[1], tmp_path / "bags" / "run"
    index = BagIndex()
    index.conn.execute("UPDATE bags SET path = ? WHERE id = ?", [str(folder), bag])
    index.close()
    _check_all(client, bag, other, tmp_path / "out", ["file is gone", str(folder)], 404)


@pytest.mark.parametrize("variable, default", [
    ("RESURRECTOR_UPLOADS_DIR", "uploads"), ("RESURRECTOR_BRIDGE_LOG_DIR", "logs")])
def test_folders_that_variables_name(tmp_path, monkeypatch, variable, default):
    """Would catch: a folder called "~" beside the dashboard, full of uploads."""
    from resurrector.dashboard import api

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    for set_to, folder in (("~/mine", tmp_path / "mine"), ("  ", tmp_path / "x"), ("rel", Path("rel"))):
        monkeypatch.setenv(variable, set_to)
        assert api._folder_setting(variable, tmp_path / "x") == folder
    monkeypatch.setenv(variable, "~/mine")
    if default == "logs":
        assert api._bridge_log_path(9090) == tmp_path / "mine" / "bridge-9090.log"
        return
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    bag = generate_bag(tmp_path / "a.mcap", BagConfig(duration_sec=0.5))
    r = TestClient(app).post("/api/bags/upload?filename=a.mcap", content=bag.read_bytes())
    assert r.status_code == 200 and Path(r.json()["path"]).is_relative_to((tmp_path / "mine").resolve()), r.text
    assert not (tmp_path / "~").exists()


def test_topics_that_end_like_an_address_of_the_camera_pages(client, tmp_path):
    """Would catch: "Topic '/camera' not found" for the topic /camera/thumbnail."""
    from mcap_ros2.writer import Writer

    path = tmp_path / "odd.mcap"
    names = ["/camera/thumbnail", "/robot/frame/3", "/frame/0", "/thumbnail"]
    with open(path, "wb") as f:
        w = Writer(f)
        schema = w.register_msgdef("std_msgs/msg/Float64", "float64 data")
        for i in range(3):
            for k, name in enumerate(names):
                w.write_message(name, schema, {"data": float(k)}, T0 + i, T0)
        w.finish()
    [bag] = _index(path)
    for k, name in enumerate(names):
        r = client.get(f"/api/bags/{bag}/topics{name}")
        assert r.status_code == 200 and {row["data"] for row in r.json()["data"]} == {k}, (name, r.text)
        assert list(client.get(f"/api/bags/{bag}/topics{name}?layout=series").json()["series"]) == ["data"]
        for part in ("/frame/0", "/thumbnail"):  # still the pictures of a topic that isn't one
            assert "is not an image topic" in client.get(f"/api/bags/{bag}/topics{name}{part}").json()["detail"]


def test_every_error_the_core_words_reaches_the_page():
    """Would catch: the reason for a refusal only in the server's log."""
    from resurrector.core import exceptions

    def kinds(of):
        for kind in of.__subclasses__():
            yield kind
            yield from kinds(kind)

    unnamed = [kind.__name__ for kind in kinds(exceptions.ResurrectorError)
               if next(app.exception_handlers[k] for k in kind.__mro__ if k in app.exception_handlers)
               is app.exception_handlers[Exception]]
    assert not unnamed


def test_every_view_says_when_the_index_has_no_such_bag(client, two_bags, tmp_path):
    [_, other] = two_bags[1]
    _check_all(client, 999, other, tmp_path / "out", ["Bag 999", "Library"], 404)


def test_a_missing_bag_is_marked_and_can_be_removed(client, two_bags):
    # Would catch: a deleted bag listed like any other, with no way to be rid of it.
    [gone, here], [bag, other] = two_bags
    note = client.post(f"/api/bags/{bag}/annotations", json={"t_sec": 0.1, "text": "look", "topic": "/imu/data"})
    assert note.status_code == 200
    # Would catch: a bag cut short after the scan shown with its old score and no mark.
    assert {b["changed"] for b in client.get("/api/bags").json()} == {False}
    gone.write_bytes(gone.read_bytes()[:-100])
    assert {b["id"]: b["changed"] for b in client.get("/api/bags").json()} == {bag: True, other: False}
    gone.unlink()
    for url in ("/api/bags", "/api/bags?search=mcap", "/api/search?q=mcap"):  # the last had no "missing"
        assert {b["id"]: b["missing"] for b in client.get(url).json()} == {bag: True, other: False}, url
    assert client.get(f"/api/bags/{bag}").json()["missing"] is True
    assert client.delete(f"/api/bags/{bag}").json() == {"removed": str(gone.resolve())}
    assert [b["id"] for b in client.get("/api/bags").json()] == [other]
    assert client.delete(f"/api/bags/{bag}").status_code == 404
    assert client.delete(f"/api/bags/{other}").status_code == 200 and here.exists()  # the file is never touched


def test_a_note_counts_from_the_start_of_the_recording_that_is_shown(client, tmp_path, monkeypatch):
    # Would catch: a note at 0.4 s of a recording made again and not scanned yet, found 500 s before its start after the scan.
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    run = write_run(tmp_path / "run.mcap", [(0.5, 1.0), (2.0, 2.0)])
    client.post("/api/scan", params={"path": str(run)})
    [bag] = [b["id"] for b in client.get("/api/bags").json() if b["path"] == str(run.resolve())]
    notes = f"/api/bags/{bag}/annotations"
    client.post(notes, json={"t_sec": 0.1, "text": "old"})
    write_run(run, [(0.5, 1.0), (1.0, 2.0), (1.0, 3.0)], t0=T0 + 500 * 10**9)
    made = client.post(notes, json={"t_sec": 0.4, "text": "new"}).json()
    assert made["t_sec"] == pytest.approx(0.4)
    too_late = client.post(notes, json={"t_sec": 1.5, "text": "of the last one"})
    assert too_late.status_code == 400 and "This recording ends at " in too_late.json()["detail"]

    def listed():
        return {n["text"]: round(n["t_sec"], 3) for n in client.get(notes).json()["annotations"]}

    def outside():
        return [n["text"] for n in client.get(notes).json()["annotations"] if not n["in_recording"]]

    before = listed()
    assert before == {"old": -499.9, "new": 0.4} and made["in_recording"] and outside() == ["old"]
    client.post("/api/scan", params={"path": str(run)})
    assert listed() == before and outside() == ["old"]
    assert client.post(notes, json={"t_sec": 1.5, "text": "x"}).status_code == 400
    end = client.get(f"/api/bags/{bag}").json()["duration_sec"]  # a page shows it to the millisecond, rounded up or down
    assert client.post(notes, json={"t_sec": end + 0.0005, "text": "end"}).status_code == 200
    assert outside() == ["old"]
    assert client.post(notes, json={"t_sec": end + 0.0015, "text": "x"}).status_code == 400
    before = listed()
    # A file that can't be read is no reason to lose the notes.
    run.write_bytes(run.read_bytes()[:100])
    assert listed() == before


# --- What isn't about one bag ---------------------------------------------------


def test_a_bug_says_where_its_details_are(client, monkeypatch):
    # Would catch: a bare "Internal Server Error" on the page.
    from resurrector.ingest.indexer import BagIndex as Index

    monkeypatch.setattr(Index, "count_bags", lambda self, **kw: 1 / 0)
    r = client.get("/api/bags")
    assert r.status_code == 500
    assert "ZeroDivisionError" in r.json()["detail"] and "terminal" in r.json()["detail"]


def test_demo_bag_and_uploads_go_to_the_resurrector_folder(client, tmp_path, monkeypatch):
    # Would catch: "Generate demo bag" writing to the real ~/.resurrector when RESURRECTOR_HOME is set.
    monkeypatch.delenv("RESURRECTOR_UPLOADS_DIR", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    state = tmp_path / "state"
    made = client.post("/api/system/generate-demo-bag", json={"name": "demo_x", "duration_sec": 0.5}).json()
    assert Path(made["path"]).parent == state.resolve()
    sent = client.post("/api/bags/upload", params={"filename": "u.mcap"}, content=Path(made["path"]).read_bytes())
    assert Path(sent.json()["path"]).is_relative_to((state / "uploads").resolve())
    assert not (tmp_path / "home").exists()


def test_the_api_docs_carry_the_real_version(client):
    from resurrector import __version__

    assert client.get("/openapi.json").json()["info"]["version"] == __version__


def test_a_mistyped_api_path_is_not_a_page(client):
    # Would catch: /api/typo answering 200 with the app's HTML, and a script
    # from before an upgrade answering with HTML the browser can't run.
    for url in ("/api/typo", "/assets/index-old.js"):
        r = client.get(url)
        assert r.status_code == 404 and "<html" not in r.text, url


def test_health_issues_are_timed_from_the_start_of_the_bag(client, tmp_path):
    # Would catch: the Health page's "1700000005.00s", an epoch time where every other page counts from 0.
    [bag] = _index(write_run(tmp_path / "gap.mcap", [(s / 10, s) for s in range(100) if not 50 <= s < 80]))
    issues = [i for i in client.get(f"/api/bags/{bag}/health").json()["issues"] if i["start_time"] is not None]
    gap = next(i for i in issues if i["topic"] == "/signal")
    assert gap["start_sec"] == pytest.approx(4.9, abs=0.01)
    assert gap["start_time"] == pytest.approx(T0 / 1e9 + 4.9, abs=0.01)
    assert gap["end_sec"] is None or gap["end_sec"] == pytest.approx(8.0, abs=0.01)


@pytest.fixture
def takes(tmp_path):
    """The same file twice, as recorded first and as recorded again."""
    write_odd_bags(tmp_path)
    bag = (tmp_path / "first_take.fixture").rename(tmp_path / "take.mcap")
    return bag, (tmp_path / "second_take.fixture").read_bytes()


def test_a_camera_of_another_recording_is_out_of_date_not_damaged(client, takes):
    # Would catch: "Frame 0 is damaged and doesn't decode" for a file that is
    # whole, but isn't the one that was scanned.
    path, second = takes
    [bag] = _index(path)
    frame = f"/api/bags/{bag}/topics/cam/frame/0"
    red = client.get(frame)
    assert red.status_code == 200
    before = client.get(f"/api/bags/{bag}").json()
    assert before["file"] and client.get(f"/api/bags/{bag}").json()["file"] == before["file"]

    path.write_bytes(second)
    refused = client.get(frame)
    assert refused.status_code == 409
    assert "changed since its last scan" in refused.json()["detail"] and "damaged" not in refused.json()["detail"]
    after = client.get(f"/api/bags/{bag}").json()
    assert after["changed"] is True and after["file"] != before["file"]

    assert _index(path) == [bag]
    assert client.get(f"/api/bags/{bag}").json()["changed"] is False
    blue = client.get(frame)
    assert blue.status_code == 200 and blue.content != red.content


def test_a_touched_file_still_shows_its_camera(client, takes):
    # Would catch: every frame refused after a copy or a sync tool gave the
    # same recording another time.
    path, _ = takes
    [bag] = _index(path)
    os.utime(path, (1, 1))
    assert client.get(f"/api/bags/{bag}").json()["changed"] is True
    assert client.get(f"/api/bags/{bag}/topics/cam/frame/3").status_code == 200


def test_sync_reads_a_replacement_even_if_size_and_mtime_match(client, tmp_path):
    # Would catch a sync page from the old run, both before and after a rescan.
    from mcap.writer import CompressionType
    from mcap_ros2.writer import Writer

    path = tmp_path / "encoders.mcap"

    def write(offset):
        with Writer(str(path), compression=CompressionType.NONE) as writer:
            scalar = writer.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
            for i in range(4):
                for topic in ("/left", "/right"):
                    writer.write_message(topic, scalar, {"data": offset + i}, log_time=T0 + i * 1_000_000)

    def first_value():
        response = client.get(f"/api/bags/{bag}/sync", params={"topics": "/left,/right", "limit": 1})
        assert response.status_code == 200, response.text
        return response.json()["data"][0]["left__data"]

    write(0.25)
    stat = path.stat()
    [bag] = _index(path)
    assert first_value() == 0.25
    time.sleep(0.02)  # Let the filesystem's change clock advance.
    write(100.25)
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert path.stat().st_size == stat.st_size
    assert first_value() == 100.25
    [bag] = _index(path)
    assert first_value() == 100.25


def test_a_recording_folder_has_a_version_too(tmp_path):
    # Would catch: a new part of a ros2 bag folder unseen, since the folder's
    # own time stays when a file in it is written again.
    from resurrector.dashboard.cache import file_version

    folder = tmp_path / "run"
    folder.mkdir()
    (folder / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: sqlite3\n")
    shard = folder / "run_0.db3"
    shard.write_bytes(b"recorded")
    before = file_version(folder)
    stat = folder.stat()
    with open(shard, "ab") as f:
        f.write(b" more")
    os.utime(folder, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert before and file_version(folder) != before
    before, stat = file_version(folder), shard.stat()
    time.sleep(0.02)  # Linux moves a file's change time every 4 to 10 ms
    shard.write_bytes(b"rewritten now")
    os.utime(shard, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert (file_version(folder) != before) is (sys.platform != "win32")  # a good copy in place of a damaged one
    assert file_version(tmp_path / "none.mcap") == ""
    (folder / "metadata.yaml").unlink()
    assert file_version(folder) == ""


def test_a_version_tells_files_of_one_time_apart(tmp_path):
    # Would catch: another recording unseen where a copy keeps the time, or
    # two were written within the same tick of the disk's clock.
    from resurrector.dashboard.cache import file_version

    bag = tmp_path / "run.mcap"
    bag.write_bytes(b"recorded")
    os.utime(bag, (1, 1))
    before = file_version(bag)
    bag.write_bytes(b"recorded more")
    os.utime(bag, (1, 1))
    assert file_version(bag) != before


def test_a_frame_past_the_last_is_told_how_many_there_are(client, takes):
    # Would catch: "Frame 6 not found" for a camera whose last frame is 5.
    [bag] = _index(takes[0])
    for url in (f"/api/bags/{bag}/topics/cam/frame/6", f"/api/bags/{bag}/scene/camera-frame-at?topic=/cam&frame=6"):
        r = client.get(url)
        assert r.status_code == 404 and r.json()["detail"] == "/cam has no frame 6: it has 6, counted from 0."


def test_a_cameras_frame_times_are_read_once_for_all_who_ask(client, takes, monkeypatch):
    # Would catch: every picture of a page that opens reading the whole camera
    # topic, at the same time, and writing its frame times over one another's.
    from resurrector.ingest import frame_index

    [bag] = _index(takes[0])
    built, real = [], frame_index.build_frame_offsets

    def slow(*args, **kwargs):
        built.append(threading.current_thread().name)
        time.sleep(0.3)
        return real(*args, **kwargs)

    monkeypatch.setattr(frame_index, "build_frame_offsets", slow)
    urls = [f"/api/bags/{bag}/scene/camera-frame-at?topic=/cam&t_sec={t}" for t in (0, 2, 4)]
    urls += [f"/api/bags/{bag}/topics/cam/frame/{n}" for n in (0, 1)]
    with ThreadPoolExecutor(len(urls)) as pool:
        answers = list(pool.map(client.get, urls))
    assert [r.status_code for r in answers] == [200] * len(urls)
    assert [r.json()["frame_index"] for r in answers[:3]] == [0, 2, 4] and len(built) == 1


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="permissions don't hold there")
def test_an_index_that_may_not_be_written_to_is_read(client, two_bags):
    """Would catch: every page answered 503 for a read-only index, which list and search read."""
    _, [bag, _] = two_bags
    index = default_index_path()
    folder, mode = index.parent, index.parent.stat().st_mode
    index.chmod(0o444)
    folder.chmod(0o555)
    try:
        for url in ("/api/bags", f"/api/bags/{bag}", f"/api/bags/{bag}/health", f"/api/bags/{bag}/annotations",
                    "/api/search?q=mcap", "/api/datasets"):
            assert client.get(url).status_code == 200, url
        r = client.delete(f"/api/bags/{bag}")
        assert r.status_code == 503 and "Can't write to the index" in r.json()["detail"]["message"], r.text
        assert len(client.get("/api/bags").json()) == 2
    finally:
        folder.chmod(mode)
        index.chmod(0o644)
