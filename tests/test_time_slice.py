"""A time slice behaves like the bag it was cut from: every method works on
it, and every number describes the slice, not the whole recording."""

from __future__ import annotations

import json
import logging
from datetime import timedelta

import numpy as np
import polars as pl
import pytest

from resurrector.core import bag_frame as bag_frame_module
from resurrector.core.bag_frame import BagFrame, _parse_time
from resurrector.core.dataset import BagRef, DatasetManager
from resurrector.core.exceptions import EmptyExportError, LargeTopicError
from resurrector.demo.sample_bag import BagConfig, generate_bag


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    """5 s from t=0: /imu/data at 200 Hz, /joint_states at 100 Hz, and more."""
    return generate_bag(tmp_path_factory.mktemp("slice") / "run.mcap", BagConfig(duration_sec=5.0))


@pytest.fixture
def bf(bag):
    return BagFrame(bag)


def rel_times(bf, view):
    return (view.to_polars()["timestamp_ns"] - bf.metadata.start_time_ns) / 1e9


# -- What a slice says about itself --


def test_counts_and_rates_are_the_windows(bf):
    # Would have caught: a 2 s slice's repr, len() and message_count giving the whole bag's.
    s = bf.time_slice("1s", "3s")
    imu = s["/imu/data"]
    assert (imu.message_count, len(imu), imu.to_polars().height) == (400, 400, 400)
    assert imu.frequency_hz == bf["/imu/data"].frequency_hz == 200.0
    assert "count=400" in repr(imu) and "t=[1.0s, 3.0s]" in repr(imu)
    assert s.duration_sec == 2.0
    assert s.metadata.start_time_ns == bf.metadata.start_time_ns + 1_000_000_000
    per_topic = {t.name: t.message_count for t in s.topics}
    assert per_topic == {n: s[n].to_polars().height for n in s.topic_names}
    assert s.message_count == sum(per_topic.values()) == s.metadata.message_count
    assert "t=[0.05s, 0.075s]" in repr(bf.time_slice(0.05, 0.075))  # not 0.1s, 0.1s
    # The bag itself is unchanged.
    assert bf["/imu/data"].message_count == 1000 and "t=[" not in repr(bf["/imu/data"])


def test_a_topic_with_nothing_in_the_window_counts_zero(bf):
    s = bf.time_slice(4.9, 4.9001)
    imu = s["/lidar/scan"]
    assert imu.message_count == imu.to_polars().height
    assert s.time_slice(0.00005, None)["/lidar/scan"].message_count == 0
    assert s.time_slice(0.00005, None)["/lidar/scan"].frequency_hz is None


def test_opening_and_reading_a_slice_never_counts(bf, monkeypatch):
    # Counting is a pass over the file: only asking for a count may cost it, once.
    passes = []
    real = bag_frame_module.MCAPParser.iter_sizes
    monkeypatch.setattr(bag_frame_module.MCAPParser, "iter_sizes",
                        lambda self, *a: passes.append(a[0]) or real(self, *a))
    s = bf.time_slice(1, 3)
    imu = s["/imu/data"]
    imu.to_polars(), s.duration_sec, repr(s), "/imu/data" in s.topic_names
    assert passes == []
    imu.message_count, s["/imu/data"].message_count, repr(imu)
    assert passes == [["/imu/data"]]
    s.message_count, s.topics, s["/joint_states"].message_count
    assert len(passes) == 2 and "/imu/data" not in passes[1]
    # A window over the whole bag, or beside it, needs no pass at all.
    passes.clear()
    assert bf.time_slice(None, 60).message_count == bf.message_count
    assert bf.time_slice(60, 70).message_count == 0
    assert passes == []


# -- What a slice can do --


def test_every_bagframe_method_works_on_a_slice(bf, tmp_path, capsys):
    # Would have caught: AttributeError from export, health_report, info, metadata.
    s = bf.time_slice(1, 3)
    out = s.export(topics=["/imu/data"], format="parquet", output=str(tmp_path / "out"))
    exported = pl.read_parquet(out / "imu_data.parquet")
    assert exported.height == 400
    assert exported["timestamp_ns"].min() == s.metadata.start_time_ns

    text = s.info()
    assert "Slice: t=[1.0s, 3.0s] of 5.0s" in text and "whole file" in text
    assert "400" in next(line for line in text.splitlines() if line.startswith("/imu/data"))
    assert s.undecodable_topics() == []
    assert set(s.topic_names) == set(bf.topic_names)
    assert s.path == bf.path
    with pytest.raises(KeyError, match="Available: .*/imu/data"):
        s["/nope"]


def test_health_report_covers_only_the_slice(tmp_path):
    # /imu/data is silent from 3 s to 4 s: only a slice that holds the gap reports it.
    bf = BagFrame(generate_bag(tmp_path / "gap.mcap", BagConfig(
        duration_sec=5.0, time_gap=True, gap_topic="/imu/data", gap_start_sec=3.0, gap_duration_sec=1.0)))
    about_imu = lambda s: [i for i in s.health_report().issues if i.topic == "/imu/data"]
    assert about_imu(bf.time_slice(0.5, 2.5)) == []
    assert about_imu(bf.time_slice(2.5, None))


def test_sync_takes_the_same_arguments_as_the_bags(bf):
    # Would have caught: TypeError for method and tolerance_ms passed by position.
    topics = ["/imu/data", "/joint_states"]
    s = bf.time_slice(1, 3)
    by_position = s.sync(topics, "nearest", 20.0, "/joint_states")
    assert by_position.height == 200
    assert by_position.equals(
        s.sync(topics, method="nearest", tolerance_ms=20.0, anchor="/joint_states"))


def test_a_slice_of_a_slice_counts_from_the_slice(bf):
    inner = bf.time_slice(1, 4).time_slice(1, 2)  # 2 s to 3 s of the bag
    t = rel_times(bf, inner["/imu/data"])
    assert (t.min(), t.max(), len(t)) == (2.0, 2.995, 200)
    assert inner["/imu/data"].message_count == 200
    # It can't reach outside the slice it came from.
    t = rel_times(bf, bf.time_slice(1, 2).time_slice(0.5, 10)["/imu/data"])
    assert (t.min(), t.max()) == (1.5, 1.995)


# -- The guards look at the slice --


def test_the_large_topic_guard_counts_the_slice(bf, monkeypatch):
    # Would have caught: a 5 s slice of a long recording refused for the recording's size.
    monkeypatch.setattr(bag_frame_module, "LARGE_TOPIC_THRESHOLD", 500)
    assert bf.time_slice(1, 3)["/imu/data"].to_polars().height == 400
    with pytest.raises(LargeTopicError) as exc:
        bf.time_slice(1, 4)["/imu/data"].to_polars()
    assert exc.value.message_count == 600


# -- Times --


@pytest.mark.parametrize("given, seconds", [
    (2, 2.0), (1.5, 1.5), (np.float32(1.5), 1.5), (np.int64(2), 2.0), (np.array(2.5), 2.5),
    (timedelta(minutes=1), 60.0), (np.timedelta64(1500, "ms"), 1.5),
    ("10", 10.0), ("10s", 10.0), (" 5 seconds ", 5.0), ("1 sec", 1.0), ("1.5min", 90.0),
    ("2 minutes", 120.0), ("1.5 h", 5400.0), ("250 ms", 0.25), ("3us", 3e-6), ("4 ns", 4e-9),
    ("1e2s", 100.0), (".5s", 0.5), ("-1s", -1.0), (None, None), (float("inf"), None),
])
def test_time_forms(given, seconds):
    # Would have caught: "5 seconds" and NumPy numbers failing with a float() error.
    got = _parse_time(given)
    assert got == (None if seconds is None else pytest.approx(seconds))


@pytest.mark.parametrize("bad", ["abc", "", "5 parsecs", "1:30", "s", float("nan"), "nan", [1], {}])
def test_a_time_that_cant_be_read_says_what_can(bad):
    with pytest.raises(ValueError, match="isn't a time. Use seconds from the bag's start.*'1.5min'"):
        _parse_time(bad)


def test_open_ends(bf):
    n = bf["/imu/data"].message_count
    assert bf.time_slice()["/imu/data"].message_count == n
    assert bf.time_slice("4s")["/imu/data"].message_count == 200  # through the last message
    assert bf.time_slice(None, "1s")["/imu/data"].message_count == 200
    assert bf.time_slice(end=1)["/imu/data"].message_count == 200
    assert bf.time_slice(float("-inf"), float("inf"))["/imu/data"].message_count == n


@pytest.mark.parametrize("fmt", ["parquet", "mcap"])
def test_an_end_at_the_bags_end_keeps_the_last_message(bf, bag, tmp_path, fmt):
    # Would have caught: time_slice(0, bf.duration_sec) and a trim to the end losing one message.
    assert bf.time_slice(0, bf.duration_sec)["/imu/data"].message_count == 1000
    halves = [bf.time_slice(*w)["/imu/data"].message_count for w in ((0, 2.5), (2.5, bf.duration_sec))]
    assert halves == [500, 500]
    inner = bf.time_slice(1, 3)
    assert inner.time_slice(0, inner.duration_sec)["/imu/data"].message_count == 400

    from resurrector.core.trim import trim_to_format
    out = tmp_path / ("t.mcap" if fmt == "mcap" else "t")
    trim_to_format(bag, out, 2.5, bf.duration_sec, ["/imu/data"], fmt)
    rows = (BagFrame(out)["/imu/data"].message_count if fmt == "mcap"
            else pl.read_parquet(out / "imu_data.parquet").height)
    assert rows == 500


def test_a_reversed_range_is_an_error_with_the_bags_range(bf):
    # Would have caught: time_slice(3, 1) giving an empty table and no word why.
    with pytest.raises(ValueError, match=r"time_slice\(3 s, 1 s\) ends before it starts\. "
                                         r"This bag runs from 0 to 4\.995 s"):
        bf.time_slice(3, 1)


@pytest.mark.parametrize("window, epoch", [
    ((100, 200), False), ((-5, -1), False), ((2, 2), False), ((None, 0), False),
    ((1.7e9, 1.7e9 + 5), True), ((1.7e18, None), True),
])
def test_a_window_that_misses_the_bag_warns(bf, caplog, window, epoch):
    with caplog.at_level(logging.WARNING, "resurrector"):
        s = bf.time_slice(*window)
    assert s.message_count == 0
    assert "holds no messages. This bag runs from 0 to 4.995 s" in caplog.text
    assert ("start_time_sec" in caplog.text) is epoch


def test_a_window_inside_the_bag_doesnt_warn(bf, caplog):
    with caplog.at_level(logging.WARNING, "resurrector"):
        bf.time_slice(1, 2), bf.time_slice(-1, 2), bf.time_slice(4, 100), bf.time_slice()
        bf.time_slice(bf.duration_sec, None)  # the last message
    assert caplog.text == ""


def test_a_start_that_counts_from_the_end_warns(bf, caplog):
    # Would catch: time_slice(-1), meant as the last second, giving the whole bag without a word.
    with caplog.at_level(logging.WARNING, "resurrector"):
        assert bf.time_slice(-1).message_count == bf.message_count
    assert "is the whole bag: times count from its start. This bag runs from 0 to 4.995 s" in caplog.text


def test_an_empty_slice_exports_nothing_and_says_so(bf, tmp_path):
    with pytest.raises(EmptyExportError):
        bf.time_slice(100, 200).export(["/imu/data"], output=str(tmp_path / "out"))
    assert not (tmp_path / "out").exists()


# -- What is built on slices --


def test_a_time_split_keeps_the_last_message(bf, tmp_path):
    # Would have caught: every time split losing the bag's final message.
    out = bf.export(["/imu/data"], output=str(tmp_path / "s"), split={"train": 0.8, "test": 0.2})
    parts = [pl.read_parquet(out / n / "imu_data.parquet") for n in ("train", "test")]
    assert pl.concat(parts)["timestamp_ns"].equals(bf["/imu/data"].to_polars()["timestamp_ns"])
    assert json.loads((out / "split_manifest.json").read_text())["splits"]["test"]["end_sec"] == bf.duration_sec


@pytest.mark.parametrize("start, end, rows", [
    ("4s", None, 200), (None, "1s", 200), (0.0, 1.0, 200), ("", "", 1000), (None, None, 1000),
])
def test_a_dataset_ref_with_one_open_end(bag, tmp_path, start, end, rows):
    # Would have caught: a ref with only one end, or a start of 0, exporting the whole bag.
    m = DatasetManager(tmp_path / "d.db")
    m.create("d", "x")
    m.create_version("d", "1.0", [BagRef(str(bag), ["/imu/data"], start, end)])
    out = m.export_version("d", "1.0", tmp_path / "out")
    assert pl.read_parquet(next(out.rglob("imu_data.parquet"))).height == rows


def test_the_dashboard_answers_a_reversed_window_with_the_reason(bag, tmp_path, monkeypatch):
    # Would have caught: the ValueError above turning into a bare 500 in the dashboard.
    from fastapi.testclient import TestClient
    from resurrector.ingest.indexer import BagIndex
    from resurrector.ingest.parser import parse_bag
    from resurrector.ingest.scanner import scan_path

    index = BagIndex(tmp_path / "index.db")
    bag_id = index.upsert_bag(scan_path(bag)[0], parse_bag(bag).get_metadata())
    index.close()
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(bag.parent))
    from resurrector.dashboard.api import app

    url = f"/api/bags/{bag_id}/topics/imu/data"
    r = TestClient(app).get(url, params={"start_sec": 3, "end_sec": 1})
    assert (r.status_code, "ends before it starts" in r.json()["detail"]) == (400, True)
    r = TestClient(app).get(url, params={"start_sec": 1, "end_sec": 3, "limit": 5})
    assert (r.status_code, r.json()["total"], len(r.json()["data"])) == (200, 400, 5)


def test_a_slice_up_to_the_end_holds_the_last_message(tmp_path):
    """Would have caught: time_slice(0, bf.duration_sec) of a bag with one
    message, and the slice at a bag's very end, coming back empty."""
    one = BagFrame(generate_bag(tmp_path / "one.mcap", BagConfig(duration_sec=0.005)))
    assert (one.duration_sec, one.message_count) == (0, 1)
    assert one.time_slice(0, one.duration_sec).message_count == 1
    bf = BagFrame(generate_bag(tmp_path / "run.mcap", BagConfig(duration_sec=1.0)))
    end = bf.duration_sec
    assert bf.time_slice(end, end)["/imu/data"].message_count == 1
    assert bf.time_slice(0.5, 0.5).message_count == 0
