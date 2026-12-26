"""NumPy ``.npz`` export refuses topics > NUMPY_HARD_CAP rows up front.

The format can't append, so writing a million-row topic was a 1+ GB memory
spike. :class:`LargeTopicError` sends users on bigger topics to Parquet.
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import numpy as np
import pytest

from resurrector.core import export as export_module
from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import LargeTopicError
from resurrector.core.export import Exporter
from tests.fixtures.generate_test_bags import generate_bag, BagConfig


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def small_bag(tmp_dir):
    """~400 IMU msg, ~200 joint_states msg, etc. — fits comfortably under any cap."""
    return generate_bag(tmp_dir / "small.mcap", BagConfig(duration_sec=2.0))


class TestNumpyHardCap:
    def test_under_cap_succeeds(self, tmp_dir, small_bag):
        bf = BagFrame(small_bag)
        Exporter().export(
            bag_frame=bf, topics=["/imu/data"], format="numpy",
            output_dir=str(tmp_dir / "out"),
        )
        # No exception means the export went through.
        assert (tmp_dir / "out" / "imu_data.npz").exists()

    def test_over_cap_raises(self, monkeypatch, tmp_dir, small_bag):
        """Lower the cap so the small bag's IMU topic (~400 msgs) blows it."""
        monkeypatch.setattr(export_module, "NUMPY_HARD_CAP", 100)
        bf = BagFrame(small_bag)
        with pytest.raises(LargeTopicError) as exc:
            Exporter().export(
                bag_frame=bf, topics=["/imu/data"], format="numpy",
                output_dir=str(tmp_dir / "out"),
            )
        assert exc.value.topic_name == "/imu/data"
        assert exc.value.threshold == 100
        assert exc.value.message_count > 100

    @pytest.mark.parametrize("kwargs", [
        {}, {"sync": True}, {"split": {"a": 0.5, "b": 0.5}},
        {"split": {"a": 0.5, "b": 0.5}, "split_strategy": "random"},
    ], ids=["plain", "sync", "time-split", "random-split"])
    def test_over_cap_says_what_to_use_and_writes_nothing(
        self, monkeypatch, tmp_dir, small_bag, kwargs,
    ):
        """Would catch: the cap's error offering force=True, which export()
        doesn't take, and never naming Parquet; and a synced export going
        past the cap unchecked."""
        monkeypatch.setattr(export_module, "NUMPY_HARD_CAP", 150)
        with pytest.raises(LargeTopicError) as exc:
            BagFrame(small_bag).export(
                topics=["/lidar/scan", "/imu/data"], format="numpy", output=str(tmp_dir / "out"), **kwargs)
        text = str(exc.value)
        count = 200 if kwargs.get("split_strategy") is None and "split" in kwargs else 400
        assert text.startswith(
            f"A NumPy export holds at most 150 rows of a topic, and /imu/data has {count} messages.")
        assert 'format="parquet"' in text and "--format parquet" in text
        assert "force" not in text and "iter_chunks" not in text
        assert exc.value.export_format == "numpy"
        assert not (tmp_dir / "out").exists()

    def test_cap_counts_the_rows_that_would_be_written(self, monkeypatch, tmp_dir, small_bag):
        """Would catch: a short slice, or a big topic downsampled to a few
        rows, refused for the messages it doesn't write."""
        monkeypatch.setattr(export_module, "NUMPY_HARD_CAP", 150)
        bf = BagFrame(small_bag)
        bf.time_slice(0, 0.5).export(["/imu/data"], format="numpy", output=str(tmp_dir / "slice"))
        bf.export(["/imu/data"], format="numpy", output=str(tmp_dir / "slow"), downsample_hz=10)
        for name, rows in (("slice", 100), ("slow", 20)):
            assert len(np.load(tmp_dir / name / "imu_data.npz")["timestamp_ns"]) == rows

    @pytest.mark.parametrize("site", ["exporter", "dataset"])
    def test_a_synced_table_has_the_rows_of_its_anchor(self, monkeypatch, tmp_dir, small_bag, site):
        """Would catch: a table of 20 rows refused for the 400 messages of a
        topic that isn't its anchor."""
        from resurrector.core.dataset import BagRef, DatasetManager, SyncConfig

        lidar, imu = "/lidar/scan", "/imu/data"

        def export(out, anchor, topics=(lidar, imu)):
            if site == "exporter":
                Exporter().export(BagFrame(small_bag), list(topics), "numpy", tmp_dir / out,
                                  sync=True, sync_anchor=anchor)
                return tmp_dir / out
            mgr = DatasetManager(tmp_dir / "index.db")
            try:
                mgr.create(out)
                mgr.create_version(out, "1", bag_refs=[BagRef(path=str(small_bag), topics=list(topics))],
                                   sync_config=SyncConfig(anchor=anchor), export_format="numpy")
                return mgr.export_version(out, "1", tmp_dir)
            finally:
                mgr.close()

        rows = BagFrame(small_bag)[lidar].message_count
        monkeypatch.setattr(export_module, "NUMPY_HARD_CAP", rows)
        table = np.load(next(export("anchored", lidar).glob("*.npz")))
        assert len(table["timestamp_ns"]) == rows
        for out, anchor, topics in (("fastest", None, (lidar, imu)), ("imu", imu, (lidar, imu)), ("one", imu, (imu,))):
            with pytest.raises(LargeTopicError):
                export(out, anchor, topics)
        monkeypatch.setattr(export_module, "NUMPY_HARD_CAP", rows - 1)
        with pytest.raises(LargeTopicError) as exc:
            export("over", lidar)
        assert exc.value.topic_name == lidar

    def test_over_cap_other_formats_still_work(self, monkeypatch, tmp_dir, small_bag):
        """The cap is NumPy-specific. Parquet must still succeed past it."""
        monkeypatch.setattr(export_module, "NUMPY_HARD_CAP", 100)
        bf = BagFrame(small_bag)
        Exporter().export(
            bag_frame=bf, topics=["/imu/data"], format="parquet",
            output_dir=str(tmp_dir / "out"),
        )
        assert (tmp_dir / "out" / "imu_data.parquet").exists()
