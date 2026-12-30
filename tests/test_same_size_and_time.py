"""Another file with a bag's name, size and modification time isn't that bag.

``cp -p``, ``scp -p``, ``rsync -a`` and Finder keep a file's time, and a
flipped bit keeps its size. What the index, a converted copy or a running
dashboard knew of the file before then said nothing about the one there now:
a damaged copy kept its 100/100, whatever you scanned.
"""

from __future__ import annotations

import hashlib
import os
import struct
import sys
import time

import pytest
from fastapi.testclient import TestClient
from mcap.writer import CompressionType, Writer

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.core.exceptions import ConversionError
from resurrector.dashboard.api import app as dashboard
from resurrector.ingest.custom_decoders import definitions_fingerprint, load_decoders
from resurrector.ingest.indexer import BagIndex
from resurrector.ingest.scanner import scan_path
from tests.fixtures.ros2_definitions import DEFINITIONS
from tests.test_convert import FAKE_MCAP, FAKE_ROS2, Converter
from tests.test_damaged_bags import START, _isolated, cli, damage, summary, write_bag  # noqa: F401
from tests.test_images import raw_msg

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="Windows doesn't tell when a file was written, if its time was set")


def put(path, data: bytes, like: os.stat_result) -> None:
    """``data`` at ``path`` as ``cp -p`` leaves it: a new file with the old size and time."""
    path.write_bytes(data)
    now = like
    while now.st_ctime_ns == like.st_ctime_ns:  # Linux counts it in steps of up to 10 ms
        os.utime(path, ns=(like.st_atime_ns, like.st_mtime_ns))
        now = path.stat()
    assert (now.st_size, now.st_mtime_ns) == (like.st_size, like.st_mtime_ns)


def damaged(path, *chunks: int) -> tuple[bytes, os.stat_result]:
    """Damage ``path`` in place, behind its size and time. Returns what it was."""
    good, before = path.read_bytes(), path.stat()
    for chunk in chunks:
        damage(path, chunk=chunk)
    put(path, path.read_bytes(), before)
    return good, before


@pytest.fixture
def client(tmp_path):
    return TestClient(dashboard)


@pytest.fixture(params=["file", "folder"])
def recording(tmp_path, request):
    """A bag of a few MB as (what is scanned, its data file)."""
    path = tmp_path / "bags" / "run.mcap"
    path.parent.mkdir()
    if request.param == "folder":
        path = path.with_suffix("") / "run_0.mcap"
        path.parent.mkdir()
        (path.parent / "metadata.yaml").write_text(
            "rosbag2_bagfile_information:\n  storage_identifier: mcap\n  relative_file_paths:\n    - run_0.mcap\n")
    write_bag(path, compression=CompressionType.LZ4, chunk_size=200_000, seconds=600.0)
    return (path.parent if request.param == "folder" else path), path


def by_cli(path):
    result = cli("scan", path)
    return result.exit_code, result.stdout + result.stderr


def by_dashboard(path):
    body = TestClient(dashboard).post("/api/scan", params={"path": str(path)}).json()
    return int(bool(body["errors"]) and not body["indexed"]), str(body)


def by_watch(path):
    with pytest.MonkeyPatch.context() as m:
        def stop(seconds, sleep=time.sleep):
            if seconds == 7:  # between two checks: a converter is waited for with shorter ones
                raise KeyboardInterrupt
            sleep(seconds)
        m.setattr(time, "sleep", stop)
        said = cli("watch", path if path.is_dir() else path.parent, "--interval", 7).output
    return int("Error:" in said), said


@pytest.mark.parametrize("scan", [by_cli, by_dashboard, by_watch])
def test_a_damaged_copy_loses_the_good_ones_score(recording, client, scan):
    path, file = recording
    assert scan(path)[0] == 0
    [bag] = client.get("/api/bags").json()
    assert bag["health_score"] == 100
    good, before = damaged(file, -2)
    assert file.read_bytes()[:1 << 20] == good[:1 << 20]  # all that the index's fingerprint covers

    code, said = scan(path)
    assert code == 0 and "is damaged (its checksum doesn't match)" in said, said
    [bag] = client.get("/api/bags").json()
    assert bag["health_score"] is None and bag["damage"].endswith("The rest of it reads."), bag
    assert "100/100" not in cli("list").stdout

    put(file, good, before)
    assert scan(path)[0] == 0
    [bag] = client.get("/api/bags").json()
    assert (bag["health_score"], bag["damage"]) == (100, None)


@pytest.mark.parametrize("scan", [by_cli, by_dashboard, by_watch])
@pytest.mark.parametrize("harm", ["every chunk", "cut off", "empty"])
def test_a_bag_that_cant_be_read_any_more_loses_its_score(tmp_path, client, scan, harm):
    """Would catch: "Error indexing run.mcap" from the scan and 100/100 from `list`, for good; or
    "changed since the scan. To score again: resurrector scan", which had just been done."""
    path = write_bag(tmp_path / "bags.mcap")
    assert scan(path)[0] == 0
    cli("tag", path, "--add", "site:berlin")
    if harm == "every chunk":
        good, _ = damaged(path, *range(len(summary(path).chunk_indexes)))
        why = "all of its data is damaged (its checksum doesn't match)."
    else:
        good = path.read_bytes()
        path.write_bytes(good[:len(good) // 2] if harm == "cut off" else b"")
        why = "it was cut off or damaged" if harm == "cut off" else "the file is empty (0 bytes)"
    for _ in range(2):  # and each scan says so, not "1 unchanged"
        code, said = scan(path)
        assert code == 1 and why in said, said
        [bag] = client.get("/api/bags").json()
        assert bag["health_score"] is None and bag["damage"].startswith(why) and not bag["changed"], bag
        assert {t["health_score"] for t in bag["topics"]} == {None}
        listed = cli("list").stdout
        assert f"Damaged: bags.mcap: {why}" in listed and "100/100" not in listed and "changed since" not in listed

    # The recording under another name is still that recording, with its tags.
    copy = tmp_path / "restored" / "copy.mcap"
    copy.parent.mkdir()
    copy.write_bytes(good)
    assert scan(copy)[0] == 0
    [bag] = client.get("/api/bags").json()
    assert bag["path"].endswith("copy.mcap") and bag["health_score"] == 100 and bag["tags"], bag


def test_a_good_copy_of_an_unreadable_bag_is_offered_a_scan(tmp_path, client):
    path = write_bag(tmp_path / "bags.mcap")
    cli("scan", path)
    good, before = damaged(path, *range(len(summary(path).chunk_indexes)))
    cli("scan", path)
    put(path, good, before)
    assert client.get("/api/bags").json()[0]["changed"] and "1 changed since the scan" in cli("list").stdout
    assert "Indexed 1 of 1" in cli("scan", path).stdout and "100/100" in cli("list").stdout


def camera(path, shift=0):
    kind = "sensor_msgs/msg/Image"
    with open(path, "wb") as f:
        w = Writer(f, compression=CompressionType.NONE, chunk_size=200_000)
        w.start(profile="ros2", library="test")
        cam = w.register_channel("/cam", "cdr", w.register_schema(kind, "ros2msg", DEFINITIONS[kind].encode()))
        for i in range(100):
            t = START + i * 10**8 - (shift if i == 64 else 0)
            w.add_message(cam, log_time=t, publish_time=t, data=raw_msg("rgb8", bytes([i]) * 30_000, 300, h=100, w=100))
        w.finish()


@pytest.mark.parametrize("full", [False, True])
@pytest.mark.parametrize("moved", [False, True])
def test_healthy_copy_with_a_different_frame_time(tmp_path, full, moved):
    path = tmp_path / "cam.mcap"
    camera(path)
    assert cli("scan", path, "--full-hash").exit_code == 0
    before = path.stat()
    prefix = path.read_bytes()[:1 << 20]
    if moved:
        path = path.rename(tmp_path / "renamed.mcap")
    camera(path, shift=5_000_000)
    put(path, path.read_bytes(), before)
    assert path.read_bytes()[:1 << 20] == prefix
    assert cli("scan", path, *(["--full-hash"] if full else [])).exit_code == 0
    index = BagIndex()
    try:
        [(bag_id, sha)] = index.conn.execute("SELECT id, sha256_full FROM bags").fetchall()
        assert sha == (hashlib.sha256(path.read_bytes()).hexdigest() if full else None)
        assert index.get_frame_timestamp(bag_id, "/cam", 64) == START + 64 * 10**8 - 5_000_000
    finally:
        index.close()


@pytest.mark.parametrize("keeps_time", [True, False], ids=["cp -p", "cp"])
def test_the_frames_and_the_hash_are_the_ones_of_the_file_that_is_there(tmp_path, client, keeps_time):
    """Would catch: a repaired camera topic without the frames of the part that was damaged, and
    ``--full-hash`` giving the hash of the damaged file for the good one."""
    path = tmp_path / "cam.mcap"
    camera(path)

    def known():
        index = BagIndex()
        try:
            [row] = index.conn.execute("SELECT id, sha256_full FROM bags").fetchall()
            return index.conn.execute("SELECT count(*) FROM frame_offsets").fetchall()[0][0], row[1]
        finally:
            index.close()

    good, before = damaged(path, -3)
    cli("scan", path, "--full-hash")
    frames, sha = known()
    assert 0 < frames < 100 and sha
    put(path, good, before)
    if not keeps_time:
        os.utime(path)
    cli("scan", path)
    assert known() == (100, None)
    cli("scan", path, "--full-hash")
    assert known()[1] not in (None, sha)
    damaged(path, -3)
    cli("scan", path)
    assert known() == (frames, None)


def test_a_file_that_was_only_touched_keeps_what_is_known_of_it(tmp_path):
    """The other side: a new permission or tag costs a read, and nothing else."""
    path = write_bag(tmp_path / "run.mcap")
    cli("scan", path, "--full-hash")
    index = BagIndex()
    [before] = index.conn.execute("SELECT id, sha256_full, health_score FROM bags").fetchall()
    index.close()
    assert before[1]
    path.chmod(0o600)
    assert "changed since" not in cli("list").stdout
    assert "Indexed 1 of 1" in cli("scan", path).stdout
    index = BagIndex()
    assert index.conn.execute("SELECT id, sha256_full, health_score FROM bags").fetchall() == [before]
    index.close()
    assert "1 unchanged" in cli("scan", path).stdout


@pytest.fixture
def db3_parts(tmp_path, monkeypatch):
    folder = tmp_path / "trip"
    folder.mkdir()
    for n in range(2):
        (folder / f"trip_{n}.db3").write_bytes(b"SQLite format 3\0")
    (folder / "metadata.yaml").write_text(
        "rosbag2_bagfile_information:\n  storage_identifier: sqlite3\n  relative_file_paths: [trip_0.db3, trip_1.db3]\n")
    converted = tmp_path / "camera.mcap"
    camera(converted)
    converter = Converter(tmp_path / "bin", converted, monkeypatch)
    converter.install("ros2", FAKE_ROS2)
    assert cli("scan", folder, "--full-hash").exit_code == 0
    return folder, converter


def test_a_change_in_folder_size_alone_invalidates_the_index(db3_parts):
    folder, _ = db3_parts
    [whole] = scan_path(folder)
    (folder / "trip_0.db3").unlink()
    [part] = scan_path(folder)
    assert (part.fingerprint, part.ctime_ns, part.mtime) == (whole.fingerprint, whole.ctime_ns, whole.mtime)
    index = BagIndex()
    try:
        bag_id = index.get_bag_by_path(whole.path)["id"]
        assert index.up_to_date(whole) and index.has_frame_offsets(bag_id, "/cam")
        assert not index.up_to_date(part)
        # A scan interrupted just before scoring the new copy.
        index.upsert_bag(part, BagFrame(folder.with_suffix(".db3.mcap")).metadata)
        assert not index.up_to_date(part) and not index.has_frame_offsets(bag_id, "/cam")
        bag = index.get_bag(bag_id)
        assert bag["sha256_full"] is None and bag["health_score"] is None
    finally:
        index.close()


@pytest.mark.parametrize("ros2", [True, False])
@pytest.mark.parametrize("scan", [by_cli, by_dashboard, by_watch])
def test_a_missing_db3_shard_is_not_hidden_by_an_old_conversion(db3_parts, ros2, scan, client):
    folder, converter = db3_parts
    score = client.get("/api/bags").json()[0]["health_score"]
    assert score is not None
    if not ros2:
        (converter.folder / "ros2").unlink()
    shard = folder / "trip_0.db3"
    data = shard.read_bytes()
    shard.unlink()
    with pytest.raises(ConversionError, match="lists trip_0.db3"):
        BagFrame(folder).metadata
    code, said = scan(folder)
    assert code == 1 and "lists trip_0.db3" in said
    index = BagIndex()
    try:
        bag = index.get_bag_by_path(folder.resolve())
        assert bag["health_score"] is None and bag["sha256_full"] is None
        assert not index.has_frame_offsets(bag["id"], "/cam")
    finally:
        index.close()
    assert BagFrame(folder.with_suffix(".db3.mcap")).message_count == 100
    shard.write_bytes(data)
    os.utime(shard, ns=(1, 1))  # restore it with an older time than metadata.yaml
    assert scan(folder)[0] == 0
    assert BagFrame(folder).message_count == 100
    assert client.get("/api/bags").json()[0]["health_score"] == score


@pytest.mark.parametrize("kind", ["bag", "db3"])
def test_a_recording_copied_again_is_converted_again(tmp_path, monkeypatch, kind):
    """Would catch: the values of the first copy, from the MCAP made of it, for good."""
    root = tmp_path / "bags"
    root.mkdir()
    first, second = (write_bag(tmp_path / f"{s:g}.mcap", seconds=s) for s in (1.0, 2.0))
    converter = Converter(tmp_path / "bin", first, monkeypatch)
    if kind == "bag":
        path = file = root / "run.bag"
        name, body = "mcap", FAKE_MCAP
    else:
        path = root / "run"
        path.mkdir()
        (path / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: sqlite3\n")
        file = path / "run_0.db3"
        name, body = "ros2", FAKE_ROS2
    starts = {"bag": b"#ROSBAG V2.0\n", "db3": b"SQLite format 3\0"}[kind]
    file.write_bytes(starts + b"first")
    converter.install(name, body)
    assert BagFrame(path).duration_sec < 1.01
    time.sleep(0.01)
    put(file, starts + b"again", file.stat())
    converter.sample = second
    converter.install(name, body)
    for _ in range(3):
        assert BagFrame(path).duration_sec > 1.9
    assert converter.runs == 2
    assert [f.path for f in scan_path(root)] == [path.resolve()]

    # Where it can't be converted again, the copy that is there still opens.
    time.sleep(0.01)
    put(file, starts + b"third", file.stat())
    (converter.folder / name).unlink()
    monkeypatch.setitem(sys.modules, "rosbags.rosbag1", None)
    monkeypatch.setattr("resurrector.ingest.convert.importlib.util.find_spec", lambda name: None)
    assert BagFrame(path).duration_sec > 1.9


def test_a_running_program_reads_the_file_that_is_there(tmp_path):
    """Would catch: a dashboard or an MCP server that listed the topics of the file before."""
    def bag(topic: str, fields: str) -> bytes:
        path = tmp_path / "made.mcap"
        with open(path, "wb") as f:
            w = Writer(f, compression=CompressionType.NONE)
            w.start(profile="ros2", library="test")
            schema = w.register_schema("a/msg/B", "ros2msg", fields.encode())
            channel = w.register_channel(topic, "cdr", schema)
            for i in range(5):
                w.add_message(channel, log_time=START + i, publish_time=START + i, data=b"\0\1\0\0" + struct.pack("<2d", i, 2 * i))
            w.finish()
        return path.read_bytes()

    path = tmp_path / "run.mcap"
    path.write_bytes(bag("/aaa", "float64 x\nfloat64 y"))
    assert list(BagFrame(path)["/aaa"].to_polars().columns) == ["timestamp_ns", "x", "y"]
    put(path, bag("/bbb", "float64 v\nfloat64 w"), path.stat())
    assert [t.name for t in BagFrame(path).topics] == ["/bbb"]
    assert list(BagFrame(path)["/bbb"].to_polars().columns) == ["timestamp_ns", "v", "w"]


def test_a_changed_definition_is_another_one(tmp_path):
    """Would catch: an agent's cached answer from a ``.msg`` that has been replaced since."""
    msg = tmp_path / "pkg" / "msg" / "Thing.msg"
    msg.parent.mkdir(parents=True)
    msg.write_text("float32 a\n")
    load_decoders(tmp_path / "pkg")
    before = definitions_fingerprint()
    assert definitions_fingerprint() == before
    put(msg, b"float32 b\n", msg.stat())
    assert definitions_fingerprint() != before


def test_the_agent_tools_see_the_file_that_is_there(recording, tmp_path):
    path, file = recording
    ctx = tools.make_context(tmp_path / "out")
    assert tools.call("health_check", {"bag": str(path)}, ctx)["score"] == 100
    damaged(file, -2)
    assert "is damaged" in tools.call("health_check", {"bag": str(path)}, ctx)["error"]["message"]
    [bag] = tools.call("find_bags", {"path": str(path)}, ctx)["bags"]
    assert bag["health_score"] is None
