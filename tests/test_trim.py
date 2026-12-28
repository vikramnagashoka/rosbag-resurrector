"""Tests for time-range trim of bag files."""

from __future__ import annotations

import logging
import struct
import tempfile
from pathlib import Path

import pytest
from mcap.reader import make_reader
from mcap.writer import Writer

from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import BagEndingError, DamagedBagError, EmptyExportError, TopicNotFoundError
from resurrector.core.trim import trim_to_format, trim_to_mcap
from tests.fixtures.generate_test_bags import BagConfig, generate_bag


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def sample_bag(tmp_dir):
    return generate_bag(tmp_dir / "sample.mcap", BagConfig(duration_sec=4.0))


def _with_attachments(path, *, indexed=True, chunked=True, damaged=False):
    """A bag of 10 s with two attachments and two metadata records, one of them rosbag2's own."""
    from mcap.writer import IndexType

    kinds = IndexType.ALL if indexed else IndexType.CHUNK | IndexType.MESSAGE
    with open(path, "wb") as f:
        w = Writer(f, index_types=kinds, use_chunking=chunked)
        w.start(profile="ros2")
        w.add_attachment(5, 7, "calib.yaml", "text/yaml", b"fx: 500.0")
        channel = w.register_channel("/x", "cdr", w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data"))
        for i in range(10):
            w.add_message(channel, T0 + i * 10**9, b"\0\1\0\0" + struct.pack("<d", i), T0 + i * 10**9)
        w.add_metadata("robot", {"serial": "R-7"})
        w.add_metadata("rosbag2", {"serialized_metadata": "message_count: 10"})
        w.add_attachment(1, 2, "map.pgm", "image/x-portable-graymap", bytes(range(256)))
        w.finish()
    if damaged:
        data = path.read_bytes()
        path.write_bytes(data.replace(b"fx: 500.0", b"fx: 900.0"))
    return path


T0 = 1_700_000_000 * 10**9


@pytest.mark.parametrize("how", [{}, {"indexed": False}, {"chunked": False}, {"indexed": False, "chunked": False}], ids=str)
def test_attachments_and_metadata_come_along(tmp_path, how):
    """Would catch: a clip without the calibration file and the robot's record its recording has, and no word of it."""
    out = trim_to_mcap(_with_attachments(tmp_path / "a.mcap", **how), tmp_path / "clip.mcap", 1, 3, topics=["/x"])
    with open(out, "rb") as f:
        reader = make_reader(f)
        attached = [(a.create_time, a.log_time, a.name, a.media_type, a.data) for a in reader.iter_attachments()]
        assert attached == [(5, 7, "calib.yaml", "text/yaml", b"fx: 500.0"),
                            (1, 2, "map.pgm", "image/x-portable-graymap", bytes(range(256)))]
        assert [(m.name, m.metadata) for m in reader.iter_metadata()] == [("robot", {"serial": "R-7"})]
        assert len(list(reader.iter_messages())) == 2


def test_a_damaged_attachment_is_left_out_and_said(tmp_path, caplog):
    out = trim_to_mcap(_with_attachments(tmp_path / "a.mcap", damaged=True), tmp_path / "clip.mcap", 1, 3)
    with open(out, "rb") as f:
        assert [a.name for a in make_reader(f).iter_attachments()] == ["map.pgm"]
    assert "clip.mcap doesn't have an attachment or metadata record of the recording: damaged there." in caplog.text


class TestTrimToMcap:
    @pytest.mark.parametrize("name,better", [("clip", "clip.mcap"), ("run_1.5s", "run_1.5s.mcap"), ("clip.bag", "clip.mcap")])
    def test_a_name_no_command_opens_is_refused(self, sample_bag, tmp_dir, name, better):
        # Would catch: a trim that worked and a file nothing could open.
        with pytest.raises(BagEndingError) as e:
            trim_to_format(sample_bag, tmp_dir / name, 1.0, 2.0, ["/imu/data"], "mcap")
        assert str(e.value).endswith(f"Use {tmp_dir / better}.") and not (tmp_dir / name).exists()

    def test_creates_output_file(self, sample_bag, tmp_dir):
        out = tmp_dir / "trimmed.mcap"
        trim_to_mcap(sample_bag, out, start_sec=1.0, end_sec=2.0)
        assert out.exists()
        assert out.stat().st_size > 0

    def test_round_trips_via_bagframe(self, sample_bag, tmp_dir):
        out = tmp_dir / "trimmed.mcap"
        trim_to_mcap(sample_bag, out, start_sec=1.0, end_sec=2.0)
        bf = BagFrame(out)
        # The trimmed window is 1 second; topic counts must be lower than
        # the source.
        src = BagFrame(sample_bag)
        assert bf.message_count > 0
        assert bf.message_count < src.message_count

    def test_topic_filter_excludes_others(self, sample_bag, tmp_dir):
        out = tmp_dir / "trimmed.mcap"
        trim_to_mcap(
            sample_bag, out, start_sec=0.5, end_sec=1.5, topics=["/imu/data"],
        )
        bf = BagFrame(out)
        names = {t.name for t in bf.topics}
        assert names == {"/imu/data"}

    def test_rejects_invalid_range(self, sample_bag, tmp_dir):
        with pytest.raises(ValueError, match="end_sec"):
            trim_to_mcap(sample_bag, tmp_dir / "x.mcap", start_sec=2.0, end_sec=1.0)

    def test_creates_parent_dir(self, sample_bag, tmp_dir):
        out = tmp_dir / "nested" / "deep" / "trimmed.mcap"
        trim_to_mcap(sample_bag, out, start_sec=0.0, end_sec=0.5)
        assert out.exists()


class TestNothingToWrite:
    """Would catch: a valid, empty MCAP (or a Parquet of no rows) and no word
    when no topic matched or the window held no messages."""

    @pytest.mark.parametrize("fmt", ["mcap", "parquet", "csv"])
    @pytest.mark.parametrize("topics, start, end, error, text", [
        (["/imu/dta"], 0, 1, TopicNotFoundError, "'/imu/dta' is not in sample.mcap"),
        (["/nope", "/nada"], 0, 1, TopicNotFoundError, "/nope, /nada|'/nope'.*'/nada'"),
        (["/imu/data", "/nope"], 0, 1, TopicNotFoundError, "/nope"),
        (["/imu/data"], 50, 60, EmptyExportError, "/imu/data"),
        (["/tf"], 0, 1, EmptyExportError, "/tf"),  # in the bag, without messages
    ])
    def test_fails_and_leaves_no_file(self, sample_bag, tmp_dir, fmt, topics, start, end, error, text):
        out = tmp_dir / "new" / ("t.mcap" if fmt == "mcap" else "t")
        with pytest.raises(error, match=text):
            trim_to_format(sample_bag, out, start, end, topics=topics, format=fmt)
        assert not (tmp_dir / "new").exists()

    def test_an_older_output_stays(self, sample_bag, tmp_dir):
        out = tmp_dir / "t.mcap"
        out.write_text("the old one")
        with pytest.raises(TopicNotFoundError):
            trim_to_mcap(sample_bag, out, 0, 1, topics=["/nope"])
        assert out.read_text() == "the old one"

    @pytest.mark.parametrize("fmt", ["mcap", "parquet"])
    def test_api_answers_400_naming_the_topics(self, sample_bag, tmp_dir, fmt, monkeypatch):
        from fastapi.testclient import TestClient

        from resurrector.dashboard.api import app
        from resurrector.ingest.indexer import BagIndex
        from resurrector.ingest.parser import parse_bag
        from resurrector.ingest.scanner import scan_path

        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_dir / "index.db"))
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_dir))
        index = BagIndex(tmp_dir / "index.db")
        try:
            bag_id = index.upsert_bag(scan_path(sample_bag)[0], parse_bag(sample_bag).get_metadata())
        finally:
            index.close()
        out = tmp_dir / "new" / "t.mcap"
        body = {"start_sec": 0, "end_sec": 1, "topics": ["/nope", "/nada"], "format": fmt, "output_path": str(out)}
        r = TestClient(app).post(f"/api/bags/{bag_id}/trim", json=body)
        assert r.status_code == 400 and "/nope" in r.json()["detail"] and "/nada" in r.json()["detail"], r.text
        r = TestClient(app).post(f"/api/bags/{bag_id}/trim",
                                 json={**body, "topics": ["/imu/data"], "start_sec": 50, "end_sec": 60})
        assert r.status_code == 400 and "/imu/data" in r.json()["detail"], r.text
        assert not out.parent.exists()
        # Would catch: a camera trimmed to a table with no word about its pixels.
        r = TestClient(app).post(f"/api/bags/{bag_id}/trim", json={**body, "topics": ["/camera/rgb"]})
        left = [(f["topic"], f["fields"]) for f in r.json()["fields_left_out"]]
        assert left == ([] if fmt == "mcap" else [("/camera/rgb", ["data"])]), r.text
        assert Path(r.json()["output"]) == (out if fmt == "mcap" else out.with_suffix("")).resolve()


class TestTrimToFormat:
    def test_mcap_dispatch(self, sample_bag, tmp_dir):
        out = tmp_dir / "out.mcap"
        result = trim_to_format(
            sample_bag, out, 0.5, 1.5, ["/imu/data"], format="mcap",
        )
        assert result == out
        assert out.exists()

    def test_parquet_dispatch(self, sample_bag, tmp_dir):
        out_dir = tmp_dir / "parquet_out"
        out_dir.mkdir()
        trim_to_format(
            sample_bag, out_dir, 0.5, 1.5, ["/imu/data"], format="parquet",
        )
        assert (out_dir / "imu_data.parquet").exists()

    def test_csv_dispatch(self, sample_bag, tmp_dir):
        out_dir = tmp_dir / "csv_out"
        out_dir.mkdir()
        trim_to_format(
            sample_bag, out_dir, 0.5, 1.5, ["/imu/data"], format="csv",
        )
        assert (out_dir / "imu_data.csv").exists()

    @pytest.mark.parametrize("name", ["first.csv", "first.parquet", "first.npz", "first.h5", "first.hdf5", "first.zarr"])
    def test_one_topic_goes_to_the_file_named(self, sample_bag, tmp_dir, name):
        """Would catch: imu_data.csv in place of first.csv, so a second window overwrote the first."""
        fmt = {"npz": "numpy", "h5": "hdf5"}.get(name.split(".")[1], name.split(".")[1])
        if fmt == "zarr":
            pytest.importorskip("zarr")
        out = tmp_dir / "clips"
        assert trim_to_format(sample_bag, out / name, 0.5, 1.5, ["/imu/data"], fmt) == out / name
        assert [p.name for p in out.iterdir()] == [name]

    def test_two_windows_of_a_topic_are_two_files(self, sample_bag, tmp_dir):
        import polars as pl
        for name, start in (("a.csv", 0), ("b.csv", 1)):
            trim_to_format(sample_bag, tmp_dir / name, start, start + 1, ["/imu/data"], "csv")
        a, b = (pl.read_csv(tmp_dir / n)["timestamp_ns"] for n in ("a.csv", "b.csv"))
        assert a.max() < b.min()

    @pytest.mark.parametrize(("fmt", "name", "folder"), [
        ("parquet", "clip.parquet", "clip"), ("hdf5", "clip.hdf5", "clip"), ("numpy", "clip.npz", "clip"),
        ("csv", "run_1.5s", "run_1.5s"),
    ])
    def test_several_topics_get_a_folder_of_their_own(self, sample_bag, tmp_dir, fmt, name, folder):
        """Would catch: a trim to out/clip.parquet replacing the full
        out/imu_data.parquet with its few rows, and out/run_1.5s taken for a
        file, so its tables landed in out/."""
        out = tmp_dir / "out"
        BagFrame(sample_bag).export(topics=["/imu/data", "/joint_states"], format=fmt, output=str(out))
        before = {p.name: p.read_bytes() for p in out.glob("[!.]*")}
        got = trim_to_format(sample_bag, out / name, 0.5, 1.5, ["/imu/data", "/joint_states"], fmt)
        assert got == out / folder and sorted(p.stem for p in got.glob("[!.]*")) == ["imu_data", "joint_states"]
        assert {p.name: p.read_bytes() for p in out.glob("[!.]*") if p.is_file()} == before

    def test_unsupported_format_raises(self, sample_bag, tmp_dir):
        with pytest.raises(ValueError, match="Unsupported"):
            trim_to_format(
                sample_bag, tmp_dir / "x", 0.0, 1.0, ["/imu/data"], format="bogus",
            )

    def test_mp4_requires_one_image_topic(self, sample_bag, tmp_dir):
        with pytest.raises(ValueError, match="one image topic"):
            trim_to_format(
                sample_bag, tmp_dir / "v.mp4", 0.0, 1.0,
                ["/imu/data", "/joint_states"], format="mp4",
            )

    def test_mp4_rejects_non_image_topic(self, sample_bag, tmp_dir):
        with pytest.raises(ValueError, match="not an image"):
            trim_to_format(
                sample_bag, tmp_dir / "v.mp4", 0.0, 1.0,
                ["/imu/data"], format="mp4",
            )

    def test_invalid_range_caught_at_dispatch(self, sample_bag, tmp_dir):
        with pytest.raises(ValueError, match="end_sec"):
            trim_to_format(
                sample_bag, tmp_dir / "out.mcap", 2.0, 1.0,
                ["/imu/data"], format="mcap",
            )


class TestSourceIsNeverTouched:
    """Trimming a recording onto itself used to leave a 0-byte file."""

    # "not made yet": the check ran before the folder was made, so sub/../sample.mcap passed it.
    @pytest.mark.parametrize("how", ["same", "relative", "symlink", "folder not made yet"])
    def test_refuses_to_write_onto_the_source(self, sample_bag, tmp_dir, monkeypatch, how):
        before = sample_bag.read_bytes()
        out = sample_bag
        if how == "relative":
            monkeypatch.chdir(tmp_dir)
            out = Path("sample.mcap")
        elif how == "symlink":
            out = tmp_dir / "link.mcap"
            out.symlink_to(sample_bag)
        elif how == "folder not made yet":
            out = tmp_dir / "sub" / ".." / "sample.mcap"
        with pytest.raises(ValueError, match="recording being read"):
            trim_to_mcap(sample_bag, out, start_sec=1.0, end_sec=2.0)
        assert sample_bag.read_bytes() == before
        assert not (tmp_dir / "sub").exists()

    def test_a_report_refuses_it_too(self, sample_bag, tmp_dir):
        """A report written onto its own bag replaced the recording with a page."""
        from resurrector.core.report import generate_incident_report

        before = sample_bag.read_bytes()
        out = tmp_dir / "sub" / ".." / "sample.mcap"
        with pytest.raises(ValueError, match="recording being read"):
            generate_incident_report(sample_bag, 0, 1, output_path=out)
        with pytest.raises(ValueError, match="recording being read"):
            generate_incident_report(tmp_dir / "other.mcap", 0, 1, output_path=out, baseline_bag=sample_bag)
        assert sample_bag.read_bytes() == before

    def test_a_video_refuses_it_too(self, sample_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.export import Exporter

        pytest.importorskip("cv2")
        before = sample_bag.read_bytes()
        with pytest.raises(ValueError, match="recording being read"):
            Exporter().export_video(BagFrame(sample_bag)["/camera/rgb"], tmp_dir / "sub" / ".." / "sample.mcap")
        assert sample_bag.read_bytes() == before

    def test_any_file_of_a_recording_folder_is_refused(self, tmp_dir):
        """A rosbag2 folder is given by its own path, and read from the files in it."""
        from resurrector.core.export import refuse_to_overwrite_source

        folder = tmp_dir / "run"
        folder.mkdir()
        (folder / "metadata.yaml").write_text("storage_identifier: mcap")
        (folder / "run_0.mcap").write_bytes(b"x")
        for name in ("metadata.yaml", "run_0.mcap", "new/../run_0.mcap"):
            with pytest.raises(ValueError, match="recording being read"):
                refuse_to_overwrite_source(folder / name, tmp_dir / "other.mcap", folder)
        refuse_to_overwrite_source(folder / "summary.json", folder)
        refuse_to_overwrite_source(tmp_dir / "run_0.mcap", folder)

    def test_a_failed_trim_leaves_the_old_output_and_no_partial(self, sample_bag, tmp_dir, monkeypatch):
        import mcap.writer
        out = tmp_dir / "out" / "t.mcap"
        trim_to_mcap(sample_bag, out, start_sec=1.0, end_sec=2.0)
        before = out.read_bytes()

        def full(self, *a, **k):
            raise OSError(28, "No space left on device")
        monkeypatch.setattr(mcap.writer.Writer, "add_message", full)
        with pytest.raises(OSError, match="No space left"):
            trim_to_mcap(sample_bag, out, start_sec=0.0, end_sec=3.0, overwrite=True)
        assert out.read_bytes() == before and [p.name for p in out.parent.iterdir()] == ["t.mcap"]


T0 = 1_700_000_000 * 10**9
LATCHED = "- history: 3\n  depth: 0\n  reliability: 1\n  durability: {}\n  deadline:\n    sec: 9223372036\n"


def _tf(child: str) -> bytes:
    """A TFMessage with one transform, odom to ``child``, as CDR."""
    def text(buf: bytes, s: str) -> bytes:
        buf += b"\0" * (-len(buf) % 4)
        return buf + struct.pack("<I", len(s) + 1) + s.encode() + b"\0"
    body = text(text(struct.pack("<IiI", 1, 1_700_000_000, 0), "odom"), child)
    body += b"\0" * (-len(body) % 8) + struct.pack("<7d", 0, 0, 0, 0, 0, 0, 1)
    return b"\0\1\0\0" + body


def _robot_bag(path: Path, durability: str = "1") -> Path:
    """Static transforms from two nodes, a map sent twice, logs, and a 10 Hz counter, for 6 s."""
    with open(path, "wb") as f:
        w = Writer(f, chunk_size=200)
        w.start(profile="ros2", library="test")
        schema = w.register_schema("std_msgs/msg/Int32", "ros2msg", b"int32 data")
        tf = w.register_schema("tf2_msgs/msg/TFMessage", "ros2msg", b"")
        qos = {"offered_qos_profiles": LATCHED.format(durability)}
        channels = {
            "/tf_static": w.register_channel("/tf_static", "cdr", tf, {}),
            "/map": w.register_channel("/map", "cdr", schema, qos),
            "/rosout": w.register_channel("/rosout", "cdr", schema, qos),
            "/count": w.register_channel("/count", "cdr", schema, {"offered_qos_profiles": LATCHED.format("2")}),
        }
        messages = [("/tf_static", 0.0, _tf("lidar_old")), ("/tf_static", 0.1, _tf("lidar")),
                    ("/tf_static", 0.2, _tf("camera")), ("/tf_static", 0.3, _tf("lidar"))]
        messages += [(t, s, b"\0\1\0\0" + struct.pack("<i", int(s * 10)))
                     for t, s in [("/map", 0.0), ("/map", 1.0), ("/map", 3.0), ("/rosout", 0.5)]]
        messages += [("/count", i / 10, b"\0\1\0\0" + struct.pack("<i", i)) for i in range(60)]
        for topic, sec, data in sorted(messages, key=lambda m: m[1]):
            t = T0 + round(sec * 1e9)
            w.add_message(channels[topic], log_time=t, publish_time=t - 1000, data=data)
        w.finish()
    return path


def _trimmed(path: Path) -> list[tuple[str, float, float, bytes]]:
    with open(path, "rb") as f:
        return [(c.topic, (m.log_time - T0) / 1e9, (m.publish_time + 1000 - T0) / 1e9, m.data)
                for _, c, m in make_reader(f).iter_messages()]


class TestLatchedTopics:
    """A recorder started at the window's start gets the latest message of
    each latched topic. Would have caught: a trimmed bag without static
    transforms or the map, and no word about it."""

    @pytest.mark.parametrize("durability", ["1", "transient_local"])
    def test_the_latest_one_before_the_window_is_kept_at_its_start(self, tmp_dir, durability, caplog):
        bag = _robot_bag(tmp_dir / "robot.mcap", durability)
        before = bag.read_bytes()
        with caplog.at_level(logging.WARNING, logger="resurrector.core.trim"):
            messages = _trimmed(trim_to_mcap(bag, tmp_dir / "out.mcap", 2.0, 4.0))
        assert [m for m in messages if m[0] == "/map"] == [
            ("/map", 2.0, 1.0, b"\0\1\0\0" + struct.pack("<i", 10)),  # its publish time tells when it was sent
            ("/map", 3.0, 3.0, b"\0\1\0\0" + struct.pack("<i", 30)),
        ]
        # One per child frame: each static broadcaster only knows its own.
        assert [m[2:] for m in messages if m[0] == "/tf_static"] == [
            (0.0, _tf("lidar_old")), (0.2, _tf("camera")), (0.3, _tf("lidar"))]
        assert [m[1] for m in messages if m[0] == "/count"] == [i / 10 for i in range(20, 40)]
        assert not [m for m in messages if m[0] == "/rosout"]  # an old log line isn't state
        assert "starts with the latest /map, /tf_static from before 2.000 s" in caplog.text
        assert bag.read_bytes() == before

    def test_nothing_is_added_when_nothing_was_lost(self, tmp_dir, caplog):
        bag = _robot_bag(tmp_dir / "robot.mcap")
        assert len(_trimmed(trim_to_mcap(bag, tmp_dir / "all.mcap", 0.0, 10.0))) == BagFrame(bag).message_count
        only = _trimmed(trim_to_mcap(bag, tmp_dir / "one.mcap", 2.0, 4.0, topics=["/count"]))
        assert {m[0] for m in only} == {"/count"} and not caplog.records

    def test_damage_before_the_window_doesnt_stop_the_trim(self, tmp_dir, caplog):
        """The damaged-bag error says a range past the damage reads, so it has to."""
        bag = _robot_bag(tmp_dir / "robot.mcap")
        with open(bag, "rb") as f:
            ci = make_reader(f).get_summary().chunk_indexes[0]
        data = bytearray(bag.read_bytes())
        data[ci.chunk_start_offset + ci.chunk_length - 20] ^= 0xFF
        bag.write_bytes(bytes(data))
        assert len(_trimmed(trim_to_mcap(bag, tmp_dir / "out.mcap", 2.0, 4.0))) >= 20
        assert "may be missing or old: its data from 0.000 s" in caplog.text
        with pytest.raises(DamagedBagError):
            trim_to_mcap(bag, tmp_dir / "bad.mcap", 0.0, 4.0)
        assert not (tmp_dir / "bad.mcap").exists()


_SEP = "=" * 80 + "\nMSG: "
TF_ROS1 = (
    "geometry_msgs/TransformStamped[] transforms\n"
    f"{_SEP}geometry_msgs/TransformStamped\nHeader header\nstring child_frame_id\nTransform transform\n"
    f"{_SEP}std_msgs/Header\nuint32 seq\ntime stamp\nstring frame_id\n"
    f"{_SEP}geometry_msgs/Transform\nVector3 translation\nQuaternion rotation\n"
    f"{_SEP}geometry_msgs/Vector3\nfloat64 x\nfloat64 y\nfloat64 z\n"
    f"{_SEP}geometry_msgs/Quaternion\nfloat64 x\nfloat64 y\nfloat64 z\nfloat64 w\n"
).encode()


def test_a_ros1_recording_stays_ros1(tmp_dir):
    """Its latched topics say so in another way, and its bytes are copied as they are."""
    path = tmp_dir / "ros1.mcap"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros1", library="test")
        schema = w.register_schema("std_msgs/String", "ros1msg", b"string data")
        latched = w.register_channel("/map_name", "ros1", schema, {"latching": "1"})
        ticks = w.register_channel("/ticks", "ros1", schema, {"latching": "0"})
        tf = w.register_channel("/tf_static", "ros1", w.register_schema("tf2_msgs/TFMessage", "ros1msg", TF_ROS1), {})
        for child in ("lidar", "camera", "lidar"):
            text = b"".join(struct.pack("<I", len(s)) + s.encode() for s in ("base", child))
            w.add_message(tf, log_time=T0, publish_time=T0,
                          data=struct.pack("<4I", 1, 0, 1_700_000_000, 0) + text + struct.pack("<7d", *range(7)))
        for i in range(40):
            for c in (latched, ticks) if i == 0 else (ticks,):
                w.add_message(c, log_time=T0 + i * 10**8, publish_time=T0, data=struct.pack("<I", 2) + b"hi")
        w.finish()
    out = trim_to_mcap(path, tmp_dir / "out.mcap", 1.0, 2.0)
    with open(out, "rb") as f:
        reader = make_reader(f)
        assert reader.get_header().profile == "ros1"
        found = [(s.encoding, c.topic, m.data) for s, c, m in reader.iter_messages()]
    static = [m for m in found if m[1] == "/tf_static"]
    assert [b"camera" in m[2] for m in static] == [True, False]  # the camera's, then the last lidar's
    assert ("ros1msg", "/map_name", b"\2\0\0\0hi") in found and len(found) == 10 + 1 + 2
    assert BagFrame(out)["/map_name"].to_polars()["data"].to_list() == ["hi"]
