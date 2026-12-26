"""Tests for cross-bag overlay alignment."""

from __future__ import annotations

import math
import tempfile
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from mcap_ros2.writer import Writer

from resurrector.core.cross_bag import (
    _interpolated, align_bags_by_offset, difference_of_bags, unique_labels,
)
from tests.fixtures.generate_test_bags import BagConfig, generate_bag
from tests.fixtures.run_bags import T0, write_run
from tests.fixtures.typed_bag import write_typed_bag


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def two_bags(tmp_dir):
    a = generate_bag(tmp_dir / "run_a.mcap", BagConfig(duration_sec=2.0))
    b = generate_bag(tmp_dir / "run_b.mcap", BagConfig(duration_sec=2.0))
    return a, b


class TestAlignBagsByOffset:
    def test_returns_long_format_with_bag_label(self, two_bags):
        a, b = two_bags
        df = align_bags_by_offset([a, b], topic="/imu/data")
        assert "bag_label" in df.columns
        assert "relative_t_sec" in df.columns
        labels = set(df.get_column("bag_label").unique().to_list())
        assert labels == {"run_a", "run_b"}

    def test_relative_alignment_starts_at_zero(self, two_bags):
        a, b = two_bags
        df = align_bags_by_offset([a, b], topic="/imu/data")
        for label in ("run_a", "run_b"):
            sub = df.filter(pl.col("bag_label") == label)
            assert sub.get_column("relative_t_sec").min() == pytest.approx(
                0.0, abs=1e-3,
            )

    def test_offset_shifts_one_bag(self, two_bags):
        a, b = two_bags
        df = align_bags_by_offset([a, b], topic="/imu/data", offsets_sec=[0.0, 1.5])
        b_min = (
            df.filter(pl.col("bag_label") == "run_b")
            .get_column("relative_t_sec")
            .min()
        )
        assert b_min == pytest.approx(1.5, abs=0.05)

    def test_custom_labels(self, two_bags):
        a, b = two_bags
        df = align_bags_by_offset(
            [a, b], topic="/imu/data", labels=["baseline", "experiment"],
        )
        assert set(df.get_column("bag_label").unique().to_list()) == {
            "baseline", "experiment",
        }

    def test_missing_topic_raises(self, two_bags):
        a, b = two_bags
        with pytest.raises(ValueError, match="does not contain topic"):
            align_bags_by_offset([a, b], topic="/ghost/topic")

    def test_empty_bag_paths_raises(self):
        with pytest.raises(ValueError, match="at least one"):
            align_bags_by_offset([], topic="/imu/data")

    def test_offsets_length_mismatch_raises(self, two_bags):
        a, b = two_bags
        with pytest.raises(ValueError, match="offsets_sec length"):
            align_bags_by_offset([a, b], topic="/imu/data", offsets_sec=[0.0])

    def test_labels_length_mismatch_raises(self, two_bags):
        a, b = two_bags
        with pytest.raises(ValueError, match="labels length"):
            align_bags_by_offset([a, b], topic="/imu/data", labels=["only-one"])

    def test_caps_at_max_points_per_bag(self, two_bags):
        a, b = two_bags
        df = align_bags_by_offset(
            [a, b], topic="/imu/data", max_points_per_bag=50,
        )
        for label in ("run_a", "run_b"):
            sub = df.filter(pl.col("bag_label") == label)
            assert sub.height <= 50

    @pytest.mark.parametrize("n", [2000, 12_000])
    def test_every_value_has_the_time_it_was_recorded_at(self, tmp_dir, n):
        """Would have caught: a row with the lowest `s` and the lowest `c` of a stretch at one time, off by up to 0.29
        of an amplitude of 1. Two fields a quarter turn apart never have their extremes together."""
        bag = write_typed_bag(tmp_dir / "two.mcap", {"/wave": ("acme/msg/Two", "float64 s\nfloat64 c\n")}, [
            (i * 10**9 // 200, "/wave", {"s": math.sin(math.pi * i / 20), "c": math.cos(math.pi * i / 20)})
            for i in range(n)])
        df = align_bags_by_offset([bag], topic="/wave")
        t = df["relative_t_sec"].to_numpy()
        assert len(t) == len(np.unique(t)) and 1000 <= len(t) <= 2000 and (n > 2000 or len(t) == n)
        for name, wave in (("s", np.sin), ("c", np.cos)):
            assert np.abs(df[name].to_numpy() - wave(10 * math.pi * t)).max() < 1e-6
            assert df[name].max() == pytest.approx(1) and df[name].min() == pytest.approx(-1)


class TestUniqueLabels:
    def test_names_are_never_shared(self):
        # Would catch: run_a/run.mcap and run_b/run.mcap both called "run", so
        # a chart grouped by label draws and averages the two as one bag.
        assert unique_labels(["/d/run_a/run.mcap", "/d/run_b/run.mcap", "/d/other.mcap"]) == [
            "run_a/run", "run_b/run", "other"]
        assert unique_labels(["/a/s/run.mcap", "/b/s/run.mcap", "/c/t/run.mcap"]) == ["a/s/run", "b/s/run", "t/run"]
        assert unique_labels(["/d/run.bag", "/d/run.mcap"]) == ["run.bag", "run.mcap"]
        assert unique_labels(["/d/rec_2024.01", "/d/rec_2024.02"]) == ["rec_2024.01", "rec_2024.02"]
        assert unique_labels(["/d/run.mcap", "/d/run.mcap"]) == ["run", "run (2)"]
        assert unique_labels([]) == []
        assert unique_labels(["/d/run_a/run.mcap", "/d/run_b/run.mcap", "/d/other.bag"], extension=True) == [
            "run_a/run.mcap", "run_b/run.mcap", "other.bag"]

    def test_overlay_keeps_two_bags_with_one_name_apart(self, tmp_dir):
        a = write_run(tmp_dir / "run_a" / "run.mcap", [(i / 10, 1.0) for i in range(10)])
        b = write_run(tmp_dir / "run_b" / "run.mcap", [(i / 10, 5.0) for i in range(10)])
        df = align_bags_by_offset([a, b], topic="/signal")
        means = dict(df.group_by("bag_label").agg(pl.col("data").mean()).iter_rows())
        assert means == {"run_a/run": 1.0, "run_b/run": 5.0}

    @pytest.mark.parametrize("which", [0, 1])
    def test_a_bag_without_messages_there_is_named(self, tmp_dir, caplog, which):
        """Would catch: an overlay of two bags that draws one, without a word."""
        from tests.fixtures.sync_fixtures import write_sync_fixture

        times = [T0 + i * 10**8 for i in range(10)]
        full = write_sync_fixture(tmp_dir / "full.mcap", times, times)
        empty = write_sync_fixture(tmp_dir / "empty.mcap", times, [])
        bags = [full, empty] if which else [empty, full]
        assert align_bags_by_offset(bags, topic="/joint_states")["bag_label"].unique().to_list() == ["full"]
        assert "empty has no messages on /joint_states, so it isn't in the overlay." in caplog.messages


class TestDifferenceOfBags:
    @staticmethod
    def _wave(n: int = 1000, hz: float = 100.0, skip=lambda sec: False):
        return [(i / hz, math.sin(i / hz)) for i in range(n) if not skip(i / hz)]

    @pytest.mark.parametrize("max_points", [50, 5000])
    def test_zero_where_the_runs_match(self, tmp_dir, max_points):
        # Would catch: subtracting two min/max envelopes, whose buckets differ
        # per bag, which showed 0.05 between identical recordings.
        a = write_run(tmp_dir / "a.mcap", self._wave())
        b = write_run(tmp_dir / "b.mcap", self._wave(700))
        t, v = difference_of_bags(a, b, "/signal", "data", max_points=max_points)
        assert np.nanmax(np.abs(v)) == 0.0
        # Would catch: b's last value held to the end of a, seconds after b stopped.
        assert np.isfinite(v[t <= 6.98]).all() and np.isnan(v[t > 7.0]).all()
        assert t[0] == 0.0

    def test_second_minus_first_whichever_has_more_messages(self, tmp_dir):
        low = write_run(tmp_dir / "low.mcap", [(i / 10, 1.0) for i in range(100)])
        high = write_run(tmp_dir / "high.mcap", [(i / 50, 4.0) for i in range(400)])
        for a, b, expected in ((low, high, 3.0), (high, low, -3.0)):
            _, v = difference_of_bags(a, b, "/signal", "data")
            assert set(v[np.isfinite(v)]) == {expected}

    def test_nothing_where_one_has_no_data(self, tmp_dir):
        # Would catch: a difference drawn across a dropout or a run of NaN.
        a = write_run(tmp_dir / "a.mcap", self._wave())
        b = write_run(tmp_dir / "b.mcap", self._wave(skip=lambda s: 3 < s < 5))
        t, v = difference_of_bags(a, b, "/signal", "data")
        assert np.isnan(v[(t > 3.01) & (t < 4.99)]).all() and np.isfinite(v[(t < 3) | (t > 5)]).all()
        c = write_run(tmp_dir / "c.mcap", [(s, math.nan if 3 < s < 5 else x) for s, x in self._wave()])
        for pair in ((a, c), (c, a)):
            t, v = difference_of_bags(*pair, "/signal", "data")
            assert np.isnan(v[(t > 3.01) & (t < 4.99)]).all() and np.nanmax(np.abs(v)) == 0.0

    def test_offsets_move_the_bags_like_the_overlay(self, tmp_dir):
        a = write_run(tmp_dir / "a.mcap", [(i / 10, i / 10) for i in range(100)])
        t, v = difference_of_bags(a, a, "/signal", "data", offsets_sec=(0.0, 2.0))
        inside = np.isfinite(v)
        assert v[inside] == pytest.approx(-2.0) and t[inside].min() == pytest.approx(2.0)

    def test_the_same_whatever_the_chunks(self, tmp_dir):
        # Reads two topics side by side: a boundary of one falls inside a chunk of the other.
        rng = np.random.default_rng(3)
        bt, at = np.sort(rng.uniform(0, 10, 900)), np.sort(rng.uniform(1, 9, 500))
        base = (np.round(bt * 1e9).astype(np.int64), rng.normal(size=900))
        other = (np.round(at * 1e9).astype(np.int64), rng.normal(size=500))
        expected = np.interp(base[0], *other, left=np.nan, right=np.nan)

        def cut(series, size):
            return ((series[0][i:i + size], series[1][i:i + size]) for i in range(0, len(series[0]), size))

        for m, n in ((900, 500), (1, 7), (64, 1), (100, 499)):
            pieces = list(_interpolated(cut(base, m), cut(other, n), np.inf))
            assert np.array_equal(np.concatenate([p[0] for p in pieces]), base[0])
            np.testing.assert_allclose(np.concatenate([p[2] for p in pieces]), expected)

    @pytest.mark.parametrize("each", [2, 3, 7])
    def test_samples_that_share_a_time(self, tmp_dir, each):
        """Would catch: two copies of one recording on simulated time, with two messages to a time, 1.0 apart."""
        a = write_run(tmp_dir / "a.mcap", [(i // each / 10, float(i % each)) for i in range(20 * each)])
        _, v = difference_of_bags(a, a, "/signal", "data")
        assert v.tolist() == [0.0] * 20 * each

        t = np.repeat(np.arange(30, dtype=np.int64), each)
        base, other = (t, np.arange(len(t)) * 1.0), (t, np.arange(len(t)) * 1.0 + 5)

        def cut(series, size):
            return ((series[0][i:i + size], series[1][i:i + size]) for i in range(0, len(series[0]), size))

        for m, n in ((len(t), len(t)), (1, 1), (4, 3), (5, 2), (len(t), 1), (1, len(t))):
            pieces = list(_interpolated(cut(base, m), cut(other, n), np.inf))
            assert (np.concatenate([p[2] - p[1] for p in pieces]) == 5).all(), (m, n)
        # One with a single sample at each time goes with every one of the other's there.
        lone = (t[::each], other[1][::each])
        assert np.concatenate([p[2] for p in _interpolated(cut(base, 4), cut(lone, 3), np.inf)]).tolist() == np.repeat(lone[1], each).tolist()

    def test_names_the_bag_without_the_field(self, tmp_dir):
        a = write_run(tmp_dir / "a.mcap", self._wave(10))
        with pytest.raises(ValueError, match="'a'.*'nope'"):
            difference_of_bags(a, a, "/signal", "nope")
        with pytest.raises(ValueError, match="does not contain topic '/nope'"):
            difference_of_bags(a, a, "/nope", "data")
        # Would catch: two bags called run.mcap taken for one, so the field
        # only one of them has gave no error and an empty difference.
        full = write_run(tmp_dir / "run_a" / "run.mcap", self._wave(10))
        text = tmp_dir / "run_b" / "run.mcap"
        text.parent.mkdir()
        with open(text, "wb") as f:
            writer = Writer(f)
            schema = writer.register_msgdef("std_msgs/msg/String", "string data")
            for i in range(10):
                writer.write_message("/signal", schema, {"data": "x"}, T0 + i, T0 + i)
            writer.finish()
        with pytest.raises(ValueError, match="'run_b/run' has no numbers"):
            difference_of_bags(full, text, "/signal", "data")
