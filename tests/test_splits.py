"""Tests for the dataset-split system (Option 1.4).

- validate_split_ratios() catches malformed specs
- _cumulative_time_boundaries() math
- split_export(strategy="time") writes per-split subdirs + manifest
- split_export(strategy="random") streams, honors format / sync /
  downsample, and puts every row in exactly one split
- split_export(strategy="stratified") raises NotImplementedError
- BagFrame.export(split=..., split_strategy=...) end-to-end
- CLI `--split train=0.8 --split val=0.1 --split test=0.1`
"""

from __future__ import annotations

import json
import tempfile
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import numpy as np
import pytest
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.core.splits import (
    _cumulative_time_boundaries,
    split_export,
    validate_split_ratios,
)


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def synth_bag(tmp_dir: Path) -> Path:
    """Synthetic bag: 4 seconds, useful for time-strategy boundary checks."""
    from resurrector.demo.sample_bag import generate_bag, BagConfig
    bag_path = tmp_dir / "synth.mcap"
    generate_bag(bag_path, BagConfig(duration_sec=4.0))
    return bag_path


def _table(folder: Path, fmt: str):
    """The one table of an export folder."""
    import polars as pl

    [path] = folder.iterdir()
    if fmt in ("parquet", "csv"):
        return pl.read_parquet(path) if fmt == "parquet" else pl.read_csv(path)
    if fmt == "numpy":
        return pl.DataFrame(dict(np.load(path)))
    h5py = pytest.importorskip("h5py")
    with h5py.File(path) as f:
        [group] = f.values()
        return pl.DataFrame({name: values[:] for name, values in group.items()})


# ---------------------------------------------------------------------------
# validate_split_ratios
# ---------------------------------------------------------------------------

class TestValidateSplitRatios:
    def test_standard_train_val_test_passes(self):
        validate_split_ratios({"train": 0.8, "val": 0.1, "test": 0.1})

    def test_two_way_passes(self):
        validate_split_ratios({"a": 0.5, "b": 0.5})

    def test_single_split_passes(self):
        validate_split_ratios({"train": 1.0})

    def test_floating_tolerance(self):
        # 0.1 + 0.1 + ... + 0.1 (×10) doesn't quite equal 1.0 in float
        ratios = {f"s{i}": 0.1 for i in range(10)}
        validate_split_ratios(ratios)  # should not raise

    def test_names_that_are_one_folder_on_macos(self):
        """Would catch: "part of that path is a file" half-way through, or test data in the train folder."""
        with pytest.raises(ValueError, match="'Train' and 'train' would be one folder"):
            validate_split_ratios({"Train": 0.8, "train": 0.2})

    def test_nan(self):
        """Would catch: NaN passing every check here, then an error about times."""
        with pytest.raises(ValueError, match="out of range"):
            validate_split_ratios({"train": float("nan")})

    def test_any_real_number_is_a_ratio(self):
        """Would catch: ratios out of a NumPy array refused, as float32 and Fraction were."""
        for make in (float, np.float32, np.float64, Fraction, Decimal):
            assert validate_split_ratios({"a": make(0.75), "b": make(0.25)}) == {"a": 0.75, "b": 0.25}
        assert validate_split_ratios({"all": np.int64(1)}) == {"all": 1.0}
        for wrong in (True, np.True_, "1", None):
            with pytest.raises(ValueError, match="must be numeric"):
                validate_split_ratios({"all": wrong})

    def test_empty_dict_raises(self):
        with pytest.raises(ValueError, match="non-empty"):
            validate_split_ratios({})

    def test_ratios_not_summing_to_one_raises(self):
        with pytest.raises(ValueError, match="sum to 1.0"):
            validate_split_ratios({"train": 0.7, "val": 0.2})  # = 0.9

    def test_negative_ratio_raises(self):
        with pytest.raises(ValueError, match="out of range"):
            validate_split_ratios({"train": 0.8, "val": -0.1, "test": 0.3})

    def test_ratio_over_one_raises(self):
        with pytest.raises(ValueError, match="out of range"):
            validate_split_ratios({"a": 1.5, "b": -0.5})

    def test_zero_ratio_raises(self):
        with pytest.raises(ValueError, match="out of range"):
            validate_split_ratios({"train": 0.0, "val": 1.0})

    def test_non_string_key_raises(self):
        with pytest.raises(ValueError, match="None can't be a split name"):
            validate_split_ratios({None: 1.0})  # type: ignore

    def test_non_numeric_value_raises(self):
        with pytest.raises(ValueError, match="numeric"):
            validate_split_ratios({"train": "0.8"})  # type: ignore


# ---------------------------------------------------------------------------
# _cumulative_time_boundaries
# ---------------------------------------------------------------------------

class TestCumulativeBoundaries:
    def test_three_way_split(self):
        b = _cumulative_time_boundaries(
            {"train": 0.8, "val": 0.1, "test": 0.1}, duration=10.0,
        )
        assert b == [
            ("train", 8.0),
            ("val", 9.0),
            ("test", 10.0),
        ]

    def test_last_boundary_pins_to_duration(self):
        # Floating drift fix
        b = _cumulative_time_boundaries(
            {"a": 1/3, "b": 1/3, "c": 1/3}, duration=10.0,
        )
        assert b[-1][1] == 10.0  # not 9.999999...

    def test_two_way(self):
        b = _cumulative_time_boundaries({"train": 0.7, "test": 0.3}, duration=20.0)
        assert b == [("train", 14.0), ("test", 20.0)]

    def test_preserves_insertion_order(self):
        # Same ratios, different orders → different first-name
        b1 = _cumulative_time_boundaries({"a": 0.5, "b": 0.5}, duration=10.0)
        b2 = _cumulative_time_boundaries({"b": 0.5, "a": 0.5}, duration=10.0)
        assert b1[0][0] == "a"
        assert b2[0][0] == "b"


# ---------------------------------------------------------------------------
# split_export — time strategy
# ---------------------------------------------------------------------------

class TestSplitExportTime:
    def test_writes_three_subdirs(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        out = tmp_dir / "split_out"
        split_export(
            bag_frame=bf,
            topics=["/imu/data"],
            output=out,
            split={"train": 0.5, "val": 0.25, "test": 0.25},
            strategy="time",
            format="parquet",
        )
        assert (out / "train").is_dir()
        assert (out / "val").is_dir()
        assert (out / "test").is_dir()

    def test_writes_manifest(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        out = tmp_dir / "manifest_test"
        split_export(
            bag_frame=bf,
            topics=["/imu/data"],
            output=out,
            split={"train": 0.6, "val": 0.4},
            strategy="time",
            format="parquet",
        )
        manifest_path = out / "split_manifest.json"
        assert manifest_path.exists()
        manifest = json.loads(manifest_path.read_text())
        assert manifest["strategy"] == "time"
        assert manifest["duration_sec"] == bf.duration_sec
        assert "train" in manifest["splits"]
        assert "val" in manifest["splits"]
        assert manifest["splits"]["train"]["start_sec"] == 0.0
        assert manifest["splits"]["val"]["end_sec"] == bf.duration_sec

    def test_each_subdir_has_parquet_output(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        out = tmp_dir / "parquet_check"
        split_export(
            bag_frame=bf,
            topics=["/imu/data"],
            output=out,
            split={"train": 0.5, "test": 0.5},
            strategy="time",
            format="parquet",
        )
        for split_name in ("train", "test"):
            parquet_files = list((out / split_name).rglob("*.parquet"))
            assert parquet_files, f"no parquet found in {out / split_name}"


# ---------------------------------------------------------------------------
# split_export — random strategy
# ---------------------------------------------------------------------------

class TestSplitExportRandom:
    def test_writes_subdirs_with_data(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        out = tmp_dir / "random_out"
        split_export(
            bag_frame=bf,
            topics=["/imu/data"],
            output=out,
            split={"train": 0.7, "val": 0.15, "test": 0.15},
            strategy="random",
            format="parquet",
        )
        # All three should have at least one parquet
        for split_name in ("train", "val", "test"):
            assert list((out / split_name).rglob("*.parquet"))

    def test_random_manifest_records_seed_and_row_counts(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        out = tmp_dir / "random_manifest"
        split_export(
            bag_frame=bf,
            topics=["/imu/data"],
            output=out,
            split={"a": 0.6, "b": 0.4},
            strategy="random",
            format="parquet",
        )
        manifest = json.loads((out / "split_manifest.json").read_text())
        assert manifest["strategy"] == "random"
        assert "seed" in manifest
        assert manifest["splits"]["a"]["rows"] > 0
        assert manifest["splits"]["b"]["rows"] > 0
        # Total rows roughly correct (within some randomness)
        # Synth /imu/data at 200 Hz × 4s = 800 rows (approx)
        total = manifest["splits"]["a"]["rows"] + manifest["splits"]["b"]["rows"]
        assert 600 < total < 1000

    def test_random_is_deterministic_with_fixed_seed(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)

        out_a = tmp_dir / "run_a"
        out_b = tmp_dir / "run_b"
        for out in (out_a, out_b):
            split_export(
                bag_frame=bf,
                topics=["/imu/data"],
                output=out,
                split={"x": 0.5, "y": 0.5},
                strategy="random",
                format="parquet",
            )
        ma = json.loads((out_a / "split_manifest.json").read_text())
        mb = json.loads((out_b / "split_manifest.json").read_text())
        # Same seed (42) → same row counts per split
        assert ma["splits"]["x"]["rows"] == mb["splits"]["x"]["rows"]
        assert ma["splits"]["y"]["rows"] == mb["splits"]["y"]["rows"]

    def test_topic_whose_columns_change_between_chunks(self, tmp_dir, monkeypatch):
        """Would catch: ``ShapeError: unable to vstack, column names don't
        match`` when JointState velocity starts in the second chunk and
        effort stops before the last one (the chunks were joined with a
        vertical concat). Every row lands in exactly one split, with the
        values to_polars() gives it."""
        import polars as pl

        from resurrector.core import bag_frame as bag_frame_module
        from resurrector.core.bag_frame import BagFrame
        from tests.fixtures.changing_columns import write_joint_state_bag

        bag = write_joint_state_bag(tmp_dir / "js.mcap", 400, range(150, 400), 200)
        real = bag_frame_module.TopicView.iter_chunks
        monkeypatch.setattr(
            bag_frame_module.TopicView, "iter_chunks",
            lambda self, chunk_size=150: real(self, chunk_size),
        )
        bf = BagFrame(bag)
        out = tmp_dir / "random_js"
        split_export(
            bag_frame=bf, topics=["/joint_states"], output=out,
            split={"train": 0.5, "val": 0.5}, strategy="random", format="parquet",
        )
        parts = [pl.read_parquet(out / name / "joint_states.parquet") for name in ("train", "val")]
        assert all(p.height for p in parts)
        got = pl.concat(parts, how="diagonal_relaxed").sort("timestamp_ns")
        want = bf["/joint_states"].to_polars()
        assert got.height == want.height == 400
        assert got.select(want.columns).equals(want)


class TestRandomSplitHonorsExportSettings:
    """Would catch: the random strategy writing Parquet whatever -f, --sync
    and --downsample said (v0.8.6 and before), or rows landing in two
    splits or none once it streams one pass per split."""

    @staticmethod
    def _read_rows(path):
        import h5py
        import numpy as np

        if path.suffix == ".h5":
            with h5py.File(path, "r") as f:
                group = f[list(f.keys())[0]]
                return np.asarray(group["timestamp_ns"][:]).tolist()
        import polars as pl
        return pl.read_parquet(path)["timestamp_ns"].to_list()

    @pytest.mark.parametrize("fmt,ext", [("hdf5", ".h5"), ("csv", ".csv"), ("numpy", ".npz")])
    def test_writes_the_requested_format(self, synth_bag, tmp_dir, fmt, ext):
        from resurrector.core.bag_frame import BagFrame
        out = tmp_dir / "fmt"
        split_export(bag_frame=BagFrame(synth_bag), topics=["/imu/data"], output=out,
                     split={"a": 0.5, "b": 0.5}, strategy="random", format=fmt)
        for name in ("a", "b"):
            assert [p.name for p in (out / name).iterdir()] == [f"imu_data{ext}"]

    def test_rows_partition_the_topic_and_repeat_across_runs(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        runs = []
        for run in ("r1", "r2"):
            out = tmp_dir / run
            split_export(bag_frame=bf, topics=["/imu/data"], output=out,
                         split={"a": 0.6, "b": 0.3, "c": 0.1}, strategy="random", format="hdf5")
            runs.append({n: self._read_rows(out / n / "imu_data.h5") for n in ("a", "b", "c")})
        parts = runs[0]
        every = sorted(t for rows in parts.values() for t in rows)
        assert every == bf["/imu/data"].to_polars()["timestamp_ns"].to_list()  # each row once
        assert all(parts.values())
        assert runs[0] == runs[1]
        manifest = json.loads((tmp_dir / "r1" / "split_manifest.json").read_text())
        assert {n: s["rows"] for n, s in manifest["splits"].items()} == {
            n: len(rows) for n, rows in parts.items()}

    def test_sync_splits_whole_synced_rows(self, synth_bag, tmp_dir):
        import polars as pl
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        out = tmp_dir / "sync"
        split_export(bag_frame=bf, topics=["/imu/data", "/joint_states"], output=out,
                     split={"a": 0.5, "b": 0.5}, strategy="random", format="parquet",
                     sync=True, sync_method="nearest")
        parts = [pl.read_parquet(out / n / "synced.parquet") for n in ("a", "b")]
        got = pl.concat(parts).sort("timestamp_ns")
        want = bf.sync(["/imu/data", "/joint_states"], method="nearest").sort("timestamp_ns")
        assert got.select(want.columns).equals(want)

    @pytest.mark.parametrize("fmt", ["parquet", "csv", "hdf5", "numpy"])
    @pytest.mark.parametrize("start", [40, 95])
    def test_sync_has_a_field_that_starts_late_in_every_split(self, tmp_dir, monkeypatch, fmt, start):
        """Would catch: a split without the column, as none of its rows are where it starts, or null for NaN before it."""
        import polars as pl
        from polars.testing import assert_frame_equal
        from resurrector import BagFrame
        from resurrector.core import sync
        from tests.test_agent_tools import write_two_joint_topics

        for name, value in {"LARGE_TOPIC_THRESHOLD": 5, "_MIN_READ_CHUNK": 1, "SYNC_CHUNK_SIZE": 4, "SCHEMA_ROWS": 32}.items():
            monkeypatch.setattr(sync, name, value)
        bag = write_two_joint_topics(tmp_dir / "late.mcap", rows=100, velocity_from=start, width=1)
        split = {"train": 0.9, "val": 0.05, "test": 0.05} if start == 95 else {"train": 0.5, "val": 0.5}
        split_export(BagFrame(bag), ["/a", "/b"], tmp_dir / "out", split, "random", format=fmt, sync=True)
        want = BagFrame(bag).sync(["/a", "/b"], engine="eager")
        assert want["b__velocity.0"].is_finite().sum() == 100 - start
        got = [_table(tmp_dir / "out" / s, fmt) for s in split]
        assert min(df.height for df in got) > 0 and any(df["b__velocity.0"].is_nan().all() for df in got) == (start == 95)
        assert_frame_equal(pl.concat([df.select(want.columns) for df in got]).sort("timestamp_ns"), want, check_dtypes=fmt == "parquet")

    def test_downsample_applies_before_the_split(self, synth_bag, tmp_dir):
        import polars as pl
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        out = tmp_dir / "ds"
        split_export(bag_frame=bf, topics=["/imu/data"], output=out,
                     split={"a": 0.5, "b": 0.5}, strategy="random", format="parquet",
                     downsample_hz=20)
        rows = sum(pl.read_parquet(out / n / "imu_data.parquet").height for n in ("a", "b"))
        assert 70 <= rows <= 90  # 4 s at 20 Hz, not 800 rows at 200 Hz

    def test_streams_in_chunks(self, synth_bag, tmp_dir, monkeypatch):
        """Memory is bounded by the chunk size: no writer ever gets more
        than CHUNK_SIZE rows at once. Would catch: the v0.8.6 random split,
        which concatenated each whole topic and wrote it as one frame."""
        from resurrector.core import export as export_module
        from resurrector.core.bag_frame import BagFrame

        monkeypatch.setattr(export_module, "CHUNK_SIZE", 100)
        seen = []
        real = export_module.Exporter._stream_dataframe_chunks

        def spy(self, chunks, fmt, output_path, name, *rest):
            def watch():
                for chunk in chunks:
                    seen.append(chunk.height)
                    yield chunk
            return real(self, watch(), fmt, output_path, name, *rest)

        monkeypatch.setattr(export_module.Exporter, "_stream_dataframe_chunks", spy)
        split_export(bag_frame=BagFrame(synth_bag), topics=["/imu/data"], output=tmp_dir / "c",
                     split={"a": 0.5, "b": 0.5}, strategy="random", format="parquet")
        assert sum(seen) == BagFrame(synth_bag)["/imu/data"].message_count
        assert len(seen) > 2 and max(seen) <= 100

    def test_lerobot_is_refused_before_writing(self, synth_bag, tmp_dir, monkeypatch):
        from resurrector.core.bag_frame import BagFrame
        monkeypatch.setattr("resurrector.core.export.require_export_dependencies", lambda f: None)
        out = tmp_dir / "lr"
        with pytest.raises(ValueError, match="random split can't write LeRobot.*split_strategy=\"time\" \\(--split-strategy time\\)"):
            split_export(bag_frame=BagFrame(synth_bag), topics=["/camera/rgb"], output=out,
                         split={"a": 0.5, "b": 0.5}, strategy="random", format="lerobot")
        assert not out.exists()

    def test_cli_random_split_writes_hdf5(self, synth_bag, tmp_dir):
        out = tmp_dir / "cli_h5"
        result = CliRunner().invoke(app, [
            "export", str(synth_bag), "-t", "/imu/data", "-f", "hdf5", "-o", str(out),
            "--split", "train=0.8", "--split", "val=0.2", "--split-strategy", "random",
        ])
        assert result.exit_code == 0, result.output
        assert [p.name for p in (out / "train").iterdir()] == ["imu_data.h5"]


class TestTimeSplitEmptyWindow:
    def test_split_with_no_messages_is_skipped(self, synth_bag, tmp_dir, caplog):
        """/camera/compressed is 10 Hz: a 2 ms window between frames has
        none. Would catch: that split failing the whole export."""
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        out = tmp_dir / "gap"
        tiny = 0.002 / bf.duration_sec
        split_export(bag_frame=bf, topics=["/camera/compressed"], output=out,
                     split={"head": 0.4, "gap": tiny, "rest": 0.6 - tiny},
                     strategy="time", format="parquet")
        assert sorted(p.name for p in out.iterdir()) == [
            ".resurrector-export.json", "head", "rest", "split_manifest.json"]
        assert "Split 'gap'" in caplog.text

    def test_every_split_empty_raises(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.exceptions import EmptyExportError
        out = tmp_dir / "empty"
        with pytest.raises(EmptyExportError):
            split_export(bag_frame=BagFrame(synth_bag), topics=["/tf"], output=out,
                         split={"a": 0.5, "b": 0.5}, strategy="time", format="parquet")
        assert not out.exists()


# ---------------------------------------------------------------------------
# Stratified — should raise NotImplementedError
# ---------------------------------------------------------------------------

class TestSplitTimes:
    """A split's times are the recording's, also when a slice of it is split,
    so what the manifest and the log say cuts the same rows out again."""

    WITH_A_GAP = "/gap"  # nothing from 6 to 10 s: the second split of the slices is empty

    @pytest.fixture
    def bag(self, tmp_dir):
        from tests.fixtures.typed_bag import write_typed_bag

        zero = 123_456_789
        return write_typed_bag(tmp_dir / "gap.mcap", {self.WITH_A_GAP: ("pkg/msg/X", "float64 x")}, [
            (zero + i * 50_000_000, self.WITH_A_GAP, {"x": float(i)}) for i in range(400) if not 120 <= i < 200])

    @pytest.mark.parametrize("cut", ["whole", "slice", "slice of a slice", "terminal"])
    def test_cut_the_same_rows_again(self, bag, tmp_dir, caplog, cut):
        import polars as pl
        from resurrector.core.bag_frame import BagFrame

        bf, out = BagFrame(bag), tmp_dir / "out"
        split = dict.fromkeys("abcd", 0.25)
        if cut == "terminal":
            args = ["export", str(bag), "-t", self.WITH_A_GAP, "--start", "2", "--end", "18", "-o", str(out)]
            result = CliRunner().invoke(app, args + [a for n, r in split.items() for a in ("--split", f"{n}={r}")])
            assert result.exit_code == 0, result.output
        else:
            part = {"whole": bf, "slice": bf.time_slice(2, 18), "slice of a slice": bf.time_slice(1, 19).time_slice(1, 17)}[cut]
            part.export([self.WITH_A_GAP], format="parquet", output=str(out), split=split)
        splits = json.loads((out / "split_manifest.json").read_text())["splits"]
        ends = [splits[n]["end_sec"] for n in split]
        assert [splits[n]["start_sec"] for n in split][1:] == ends[:-1]
        assert (splits["a"]["start_sec"], ends[-1]) == ((0.0, bf.duration_sec) if cut == "whole" else (2.0, 18.0))
        for name, at in splits.items():
            rows = bf.time_slice(at["start_sec"], at["end_sec"])[self.WITH_A_GAP].to_polars()
            file = out / name / "gap.parquet"
            assert rows["timestamp_ns"].to_list() == (pl.read_parquet(file)["timestamp_ns"].to_list() if file.exists() else []), name
        if cut != "whole":
            assert "Split 'b' (6.000s to 10.000s) has no messages" in caplog.text


class TestSplitExportStratified:
    def test_stratified_raises(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        with pytest.raises(NotImplementedError, match="stratified"):
            split_export(
                bag_frame=bf,
                topics=["/imu/data"],
                output=tmp_dir / "should_not_create",
                split={"a": 1.0},
                strategy="stratified",
            )

    def test_unknown_strategy_raises_valueerror(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        with pytest.raises(ValueError, match="Unknown split strategy"):
            split_export(
                bag_frame=bf,
                topics=["/imu/data"],
                output=tmp_dir / "x",
                split={"a": 1.0},
                strategy="nonsense",
            )


# ---------------------------------------------------------------------------
# BagFrame.export(split=...) end-to-end
# ---------------------------------------------------------------------------

class TestBagFrameExportSplit:
    def test_split_arg_writes_subdirs(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        out = tmp_dir / "bf_split"
        bf.export(
            topics=["/imu/data"],
            output=str(out),
            format="parquet",
            split={"train": 0.8, "val": 0.1, "test": 0.1},
            split_strategy="time",
        )
        for s in ("train", "val", "test"):
            assert (out / s).is_dir()

    def test_invalid_ratios_raise_via_export(self, synth_bag, tmp_dir):
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        with pytest.raises(ValueError, match="sum to 1.0"):
            bf.export(
                topics=["/imu/data"],
                output=str(tmp_dir / "bad"),
                format="parquet",
                split={"train": 0.5, "val": 0.3},  # sums to 0.8
            )

    def test_split_with_preset(self, synth_bag, tmp_dir):
        """Preset + split should compose: preset's format/sync flow into split_export."""
        from resurrector.core.bag_frame import BagFrame
        bf = BagFrame(synth_bag)
        out = tmp_dir / "preset_split"
        bf.export(
            preset="training-tabular",
            output=str(out),
            split={"train": 0.7, "test": 0.3},
            split_strategy="time",
        )
        assert (out / "train").is_dir()
        assert (out / "test").is_dir()
        # training-tabular preset uses parquet
        assert list((out / "train").rglob("*.parquet"))


# ---------------------------------------------------------------------------
# CLI integration
# ---------------------------------------------------------------------------

class TestCLISplit:
    def test_a_split_given_twice(self, synth_bag, tmp_dir):
        """Would catch: train=0.8 and train=0.2 "don't sum to 1"."""
        r = CliRunner().invoke(app, ["export", str(synth_bag), "--split", "train=0.8", "--split", "train=0.2",
                                     "-o", str(tmp_dir / "o")])
        assert r.exit_code == 2 and "--split train is given twice" in r.output

    def test_cli_split_runs(self, synth_bag, tmp_dir):
        runner = CliRunner()
        result = runner.invoke(app, [
            "export", str(synth_bag),
            "-t", "/imu/data",
            "-o", str(tmp_dir / "cli_split"),
            "--split", "train=0.8",
            "--split", "val=0.1",
            "--split", "test=0.1",
        ])
        assert result.exit_code == 0, f"stdout: {result.stdout}"
        assert "Split (time)" in result.stdout

    def test_cli_split_random_strategy(self, synth_bag, tmp_dir):
        runner = CliRunner()
        result = runner.invoke(app, [
            "export", str(synth_bag),
            "-t", "/imu/data",
            "-o", str(tmp_dir / "cli_random"),
            "--split", "a=0.5",
            "--split", "b=0.5",
            "--split-strategy", "random",
        ])
        assert result.exit_code == 0
        assert "Split (random)" in result.stdout

    def test_cli_split_invalid_format_exits(self, synth_bag, tmp_dir):
        """--split without `=` should fail with exit code 2."""
        runner = CliRunner()
        result = runner.invoke(app, [
            "export", str(synth_bag),
            "-t", "/imu/data",
            "-o", str(tmp_dir / "x"),
            "--split", "no_equals_sign",
        ])
        assert result.exit_code != 0
        assert "Invalid --split" in result.stderr or "expected NAME=RATIO" in result.stderr

    def test_cli_split_bad_ratio_exits(self, synth_bag, tmp_dir):
        runner = CliRunner()
        result = runner.invoke(app, [
            "export", str(synth_bag),
            "-t", "/imu/data",
            "-o", str(tmp_dir / "x2"),
            "--split", "train=notanumber",
        ])
        assert result.exit_code != 0

    def test_cli_split_stratified_exits_with_clear_message(self, synth_bag, tmp_dir):
        runner = CliRunner()
        result = runner.invoke(app, [
            "export", str(synth_bag),
            "-t", "/imu/data",
            "-o", str(tmp_dir / "no_strat"),
            "--split", "train=1.0",
            "--split-strategy", "stratified",
        ])
        assert result.exit_code != 0
        assert "stratified" in result.stderr.lower()
