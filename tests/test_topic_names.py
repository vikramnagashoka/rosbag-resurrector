"""Names made from topic names, and every place that writes something under one.

``/a/b`` and ``/a_b`` both flatten to ``a_b``. The second used to replace the
first's columns, file, folder or dataset key without a word (PY-23).
"""

from __future__ import annotations

import csv
import json
import logging

import polars as pl
import pytest
from typer.testing import CliRunner

from resurrector.core.bag_frame import BagFrame
from resurrector.core.export import Exporter
from resurrector.core.topic_names import safe_name, safe_names, topic_of_column
from tests.test_agent_tools import write_two_joint_topics
from tests.test_images import pack, raw_msg, write_images

WARNING = "/a/b and /a_b would get the same file name, so they are named: /a/b -> a_b, /a_b -> a_b_2."


class TestSafeNames:
    def test_names_that_do_not_clash_are_what_they_always_were(self, caplog):
        """Would catch: a rename of every export file and synced column people already have."""
        topics = ["/imu/data", "/joint_states", "camera/rgb", "/a"]
        assert safe_names(topics) == safe_names(topics, files=True) == {
            "/imu/data": "imu_data", "/joint_states": "joint_states", "camera/rgb": "camera_rgb", "/a": "a"}
        assert safe_name("/imu/data") == "imu_data" and not caplog.records

    def test_a_clash_is_told_apart_the_same_way_in_any_order(self, caplog):
        """Would catch: names that swap between two exports of the same topics."""
        want = {"/a/b": "a_b", "/a_b": "a_b_2", "a_b": "a_b_3"}
        with caplog.at_level(logging.WARNING):
            assert safe_names(["/a/b", "/a_b", "a_b"]) == want
        assert "/a/b and /a_b and a_b would get the same name" in caplog.text
        assert "/a_b -> a_b_2" in caplog.text
        assert safe_names(["a_b", "/a_b", "/a/b", "/a_b"], quiet=True) == want

    def test_a_suffix_never_takes_another_topics_name(self):
        """Would catch: /a_b renamed onto the topic that is really called /a_b_2."""
        names = safe_names(["/a/b", "/a_b", "/a_b_2", "/a/b_2"], quiet=True)
        assert names == {"/a/b": "a_b", "/a_b": "a_b_3", "/a/b_2": "a_b_2", "/a_b_2": "a_b_2_2"}

    def test_names_that_differ_only_in_case_clash(self):
        """Would catch: /Odom overwriting /odom on macOS and Windows, where they are one file."""
        assert safe_names(["/odom", "/Odom"], files=True, quiet=True) == {"/Odom": "Odom", "/odom": "odom_2"}

    def test_files_and_columns_have_the_same_names(self):
        """Would catch: a_b_2.parquet holding one topic while the synced table's a_b_2__ columns are another's."""
        topics = ["/a_b", "/A_b", "/a/b", "/odom", "/Odom", "/", "/.."]
        assert safe_names(topics, quiet=True) == safe_names(topics, files=True, quiet=True)

    def test_a_file_name_is_never_empty_or_a_parent_folder(self):
        """Would catch: a topic called /.. writing frames into the folder above."""
        names = safe_names(["/", "/..", "/x"], files=True, quiet=True)
        assert names == {"/": "topic", "/..": "topic_2", "/x": "x"}

    def test_a_column_belongs_to_the_longest_prefix(self):
        """Would catch: /a claiming the columns of /a/_b (a__b__x starts with a__ too)."""
        names = safe_names(["/a", "/a/_b"])
        assert topic_of_column("a__x", names) == "/a"
        assert topic_of_column("a__b__x", names) == "/a/_b"
        assert topic_of_column("timestamp_ns", names) is None


@pytest.fixture
def clash_bag(tmp_path):
    """/a/b has 100 messages and /a_b has 60, so their files can't be mistaken for each other."""
    return write_two_joint_topics(tmp_path / "clash.mcap", 100, 0, topics=("/a/b", "/a_b"), second_rows=60)


class TestExports:
    @pytest.mark.parametrize("fmt", ["parquet", "csv"])
    def test_each_topic_gets_its_own_file(self, clash_bag, tmp_path, caplog, fmt):
        out = tmp_path / "o"
        with caplog.at_level(logging.WARNING):
            BagFrame(clash_bag).export(topics=["/a_b", "/a/b"], format=fmt, output=str(out))
        read = {"parquet": pl.read_parquet, "csv": pl.read_csv}[fmt]
        assert {p.stem: read(p).height for p in out.glob(f"*.{fmt}")} == {"a_b": 100, "a_b_2": 60}
        assert caplog.text.count(WARNING) == 1

    def test_zarr_sync_with_names_that_differ_only_in_case(self, tmp_path):
        """Would catch: "An array exists in store" on macOS, where Imu__x and imu__x are one folder."""
        zarr = pytest.importorskip("zarr")
        bag = write_two_joint_topics(tmp_path / "case.mcap", 20, 0, topics=("/Imu", "/imu"), second_rows=10)
        BagFrame(bag).export(topics=["/Imu", "/imu"], format="zarr", output=str(tmp_path / "o"), sync=True)
        store = zarr.open_group(str(tmp_path / "o" / "synced.zarr"), mode="r")
        assert store["Imu__position.0"][:].tolist() == list(range(20))
        assert store["imu_2__position.0"][:].tolist()[:10] == list(range(10))

    def test_one_of_them_alone_keeps_the_plain_name(self, clash_bag, tmp_path, caplog):
        """Would catch: a single-topic export renamed because of a topic it doesn't write."""
        out = tmp_path / "o"
        BagFrame(clash_bag).export(topics=["/a_b"], format="parquet", output=str(out))
        assert pl.read_parquet(out / "a_b.parquet").height == 60 and "same file name" not in caplog.text

    @pytest.mark.parametrize("engine", ["eager", "streaming"])
    def test_sync_keeps_both_topics_columns(self, clash_bag, engine):
        bf = BagFrame(clash_bag)
        df = bf.sync(["/a/b", "/a_b"], engine=engine)
        assert {c.split("__")[0] for c in df.columns if "__" in c} == {"a_b", "a_b_2"}
        one = bf["/a_b"].to_polars().columns
        assert [c for c in df.columns if c.startswith("a_b_2__")] == [f"a_b_2__{c}" for c in one if c != "timestamp_ns"]

    @pytest.mark.parametrize("strategy", ["time", "random"])
    def test_splits_keep_both_topics(self, clash_bag, tmp_path, strategy, caplog):
        out = tmp_path / "o"
        BagFrame(clash_bag).export(topics=["/a/b", "/a_b"], format="parquet", output=str(out),
                                   split={"train": 0.5, "test": 0.5}, split_strategy=strategy)
        rows = {n: sum(pl.read_parquet(p).height for p in out.glob(f"*/{n}.parquet")) for n in ("a_b", "a_b_2")}
        assert rows == {"a_b": 100, "a_b_2": 60}
        assert caplog.text.count(WARNING) == 1  # not once per split


@pytest.fixture
def clash_cameras(tmp_path):
    data, step = pack("bgr8")
    msg = raw_msg("bgr8", data, step)
    return write_images(tmp_path / "cams.mcap", {"/cam/left": [msg] * 6, "/cam_left": [msg] * 4, "/solo": [msg]})


class TestCameras:
    def test_frames_of_two_cameras_in_one_folder(self, clash_cameras, tmp_path):
        """Would catch: the second camera's frames deleting the first's (each export clears its folder)."""
        bf, ex, out = BagFrame(clash_cameras), Exporter(), tmp_path / "o"
        dirs = {t: ex.export_frames(bf[t], out) for t in ("/cam_left", "/cam/left", "/solo")}
        assert {t: d.name for t, d in dirs.items()} == {
            "/cam_left": "cam_left_2", "/cam/left": "cam_left", "/solo": "solo"}
        assert {t: len(list(csv.DictReader(open(d / "timestamps.csv")))) for t, d in dirs.items()} == {
            "/cam_left": 4, "/cam/left": 6, "/solo": 1}

    def test_videos_of_two_cameras_in_one_folder(self, clash_cameras, tmp_path):
        pytest.importorskip("cv2")
        from resurrector.cli.main import app
        for topic in ("/cam/left", "/cam_left"):
            r = CliRunner().invoke(app, ["export-frames", str(clash_cameras), "-t", topic, "--video",
                                         "-o", str(tmp_path / "o")])
            assert r.exit_code == 0, r.output
        assert sorted(p.name for p in (tmp_path / "o").glob("*.mp4")) == ["cam_left.mp4", "cam_left_2.mp4"]

    def test_lerobot_camera_features(self):
        """Would catch: one of two cameras missing from the dataset, or fed the other's frames."""
        from resurrector.core.lerobot_export import _camera_keys
        assert _camera_keys(["/cam/left", "/cam_left", "/wrist-cam"]) == {
            "/cam/left": "observation.images.cam_left", "/cam_left": "observation.images.cam_left_2",
            "/wrist-cam": "observation.images.wrist_cam"}

    def test_agent_get_frame_files(self, clash_cameras, tmp_path, monkeypatch):
        """Would catch: get_frame returning the other camera's picture, both saved as one file."""
        from resurrector.agent import tools
        monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
        ctx = tools.make_context(tmp_path / "out")
        paths = [tools.call("get_frame", {"bag": str(clash_cameras), "topic": t, "time_sec": 0.0}, ctx)["path"]
                 for t in ("/cam/left", "/cam_left")]
        assert len(set(paths)) == 2, paths


def test_agent_sync_topics_says_which_prefix_is_whose(clash_bag, tmp_path, monkeypatch):
    """Would catch: match_rate counting one topic's columns as the other's, or no way to tell them apart."""
    from resurrector.agent import tools
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    ctx = tools.make_context(tmp_path / "out")
    r = tools.call("sync_topics", {"bag": str(clash_bag), "topics": ["/a_b", "/a/b"], "tolerance_ms": 1}, ctx)
    assert r["column_prefixes"] == {"/a_b": "a_b_2__", "/a/b": "a_b__"}, json.dumps(r)
    assert r["match_rate"] == {"a_b": 1.0, "a_b_2": 0.6} and r["rows"] == 100


@pytest.mark.parametrize("command", [
    ("export", "{bag}", "-o", "{out}", "--topics"), ("bridge", "playback", "{bag}", "--no-browser", "--topic"),
    ("tool", "export", "--bag", "{bag}", "--topics"), ("tool", "health_check", "--bag", "{bag}", "--topics"),
    ("tool", "sync_topics", "--bag", "{bag}", "--topics"), ("tool", "read_series", "--bag", "{bag}", "--fields", "x", "--topic")],
    ids=lambda c: " ".join(w for w in c if "{" not in w and w[0] != "-"))
def test_topics_joined_with_commas(tmp_path, monkeypatch, command):
    """Would catch: "Pass at least two different topics" for `--topics /imu/data,/joint_states`, and a name that isn't
    in the bag with no word about the comma."""
    from typer.testing import CliRunner

    from resurrector.cli.main import app
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    bag = generate_bag(tmp_path / "a.mcap", BagConfig(duration_sec=0.5))
    note = "Give each topic on its own, not joined with commas."
    for topics, said in (("/imu/data,/joint_states", True), ("/imu/data, /joint_states", True), ("/imu/data,/nope", False)):
        words = [w.format(bag=bag, out=tmp_path / "out") for w in command]
        r = CliRunner().invoke(app, [*words, topics], env={"COLUMNS": "2000"})
        assert r.exit_code == 1 and topics in r.output, r.output
        assert (note in r.output) is said


def test_topics_joined_with_commas_in_python(tmp_path):
    from resurrector import BagFrame
    from resurrector.core.cross_bag import align_bags_by_offset
    from resurrector.core.vision import no_image_topic
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    bag = BagFrame(generate_bag(tmp_path / "a.mcap", BagConfig(duration_sec=0.5)))
    note = "Give each topic on its own, not joined with commas."
    for topics, said in (("/imu/data,/joint_states", True), ("/imu/data,/nope", False)):
        for read in (lambda: bag[topics], lambda: bag.sync([topics]), lambda: bag.export([topics], output=tmp_path / "o"),
                     lambda: align_bags_by_offset([bag.path], topics)):
            with pytest.raises((KeyError, ValueError)) as e:
                read()
            assert (note in str(e.value)) is said
        assert (note in no_image_topic(bag, topics, [])) is said
