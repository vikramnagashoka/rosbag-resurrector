"""Tests for the auto-generated dataset README (``dataset_readme.py``).

LeRobot exports ignore ``sync_config`` (frames always sit on a causal
uniform fps grid) and treat ``downsample_hz`` as the fps (default 30). The
README used to describe them with the tabular-export lines anyway, so a
LeRobot dataset claimed a sync method/tolerance it never applied, said
nothing about its frame rate when ``downsample_hz`` was unset, and its
quick start was a generic "load your lerobot files" comment.
"""

from __future__ import annotations

import ast
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

from resurrector.core.dataset_readme import generate_dataset_readme

_SYNC = {"method": "nearest", "tolerance_ms": 50.0, "anchor": "/imu/data"}


@pytest.fixture
def out_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


def _config(fmt: str, *, sync=_SYNC, downsample_hz=None) -> dict:
    return {
        "bag_refs": [
            {"path": "/data/a.mcap", "topics": ["/imu/data"],
             "start_time": None, "end_time": None},
            {"path": "/data/b.mcap", "topics": None,
             "start_time": None, "end_time": None},
        ],
        "topics": ["/imu/data", "/joint_states"],
        "sync_config": sync,
        "export_format": fmt,
        "downsample_hz": downsample_hz,
    }


def _readme(out_dir: Path, config: dict, name: str = "pick-place") -> str:
    path = generate_dataset_readme(
        output_path=out_dir, dataset_name=name, version="1.0",
        config=config, metadata={}, manifest={},
    )
    return path.read_text(encoding="utf-8")


def _quick_start(readme: str) -> str:
    m = re.search(r"## Quick Start\n\n[^`]*```python\n(.*?)```", readme, re.S)
    assert m, "README has no python quick-start block"
    return m.group(1)


class TestLeRobotReadme:
    def test_no_sync_or_downsample_lines(self, out_dir):
        readme = _readme(out_dir, _config("lerobot", downsample_hz=15))
        assert "Sync method" not in readme
        assert "Sync tolerance" not in readme
        assert "Anchor topic" not in readme
        assert "Downsampled to" not in readme

    def test_frame_rate_defaults_to_30(self, out_dir):
        readme = _readme(out_dir, _config("lerobot", downsample_hz=None))
        assert "**Frame rate**: `30 fps`" in readme

    def test_frame_rate_from_downsample_hz(self, out_dir):
        readme = _readme(out_dir, _config("lerobot", downsample_hz=14.6))
        assert "**Frame rate**: `15 fps`" in readme

    def test_frame_rate_prefers_written_metadata(self, out_dir):
        """meta/info.json is what LeRobot actually wrote; trust it."""
        (out_dir / "meta").mkdir()
        (out_dir / "meta" / "info.json").write_text(json.dumps({
            "codebase_version": "v3.0", "fps": 24,
            "total_episodes": 2, "total_frames": 120,
        }))
        readme = _readme(out_dir, _config("lerobot", downsample_hz=None))
        assert "**Frame rate**: `24 fps`" in readme
        assert "**Episodes**: 2 (120 frames)" in readme

    def test_describes_causal_grid_and_one_episode_per_bag(self, out_dir):
        readme = _readme(out_dir, _config("lerobot"))
        assert "at or before" in readme
        # Names, not paths: the folder may be read on another machine.
        assert "- Episode 0: `a.mcap`" in readme
        assert "- Episode 1: `b.mcap`" in readme
        assert "/data/" not in readme

    def test_quick_start_loads_with_lerobot_dataset(self, out_dir):
        readme = _readme(out_dir, _config("lerobot"))
        code = _quick_start(readme)
        ast.parse(code)
        assert "from lerobot.datasets.lerobot_dataset import LeRobotDataset" in code
        assert "root=\".\"" in code and str(out_dir) not in readme


class TestTabularReadmeUnchanged:
    def test_parquet_keeps_sync_and_downsample_lines(self, out_dir):
        readme = _readme(out_dir, _config("parquet", downsample_hz=50))
        assert "**Sync method**: `nearest`" in readme
        assert "**Sync tolerance**: `50.0ms`" in readme
        assert "**Anchor topic**: `/imu/data`" in readme
        assert "**Downsampled to**: `50Hz`" in readme
        assert "Frame rate" not in readme
        assert "pl.read_parquet" in _quick_start(readme)
        assert "- `a.mcap` (no messages to export, so no `000_a/` folder) — topics: /imu/data" in readme


# Each format with what its rows can be compared with.
_FORMATS = ["parquet", "csv", "hdf5", "numpy", "zarr", "rlds", "lerobot"]
_NEEDS = {"zarr": "zarr", "rlds": "tensorflow_datasets", "lerobot": "lerobot"}


@pytest.fixture(scope="module")
def two_bags(tmp_path_factory):
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    folder = tmp_path_factory.mktemp("bags")
    return [generate_bag(folder / f"run{i}.mcap", BagConfig(duration_sec=1.0 + i, camera_hz=5)) for i in (0, 1)]


@pytest.mark.parametrize("fmt", _FORMATS)
def test_quick_start_loads_every_file_from_a_moved_folder(two_bags, tmp_path, fmt):
    """Runs the README's code as written, after the folder moved. Would
    catch: h5py's "'Group' object has no attribute 'shape'", a comment
    instead of code (Zarr, RLDS), only the first of several files loaded,
    and paths from the machine that exported."""
    from resurrector.core.dataset import BagRef, DatasetManager
    from resurrector.core.export import _module_installed

    if not _module_installed(_NEEDS.get(fmt, "polars")):
        pytest.skip(f"{_NEEDS[fmt]} not installed")
    mgr = DatasetManager(tmp_path / "idx.db")
    try:
        mgr.create("pick")
        mgr.create_version("pick", "1.0", [BagRef(path=str(b)) for b in two_bags],
                           topics=["/imu/data", "/joint_states"], export_format=fmt)
        root = mgr.export_version("pick", "1.0", tmp_path / "datasets")
    finally:
        mgr.close()
    moved = root.rename(tmp_path / "it's \"moved\"")
    readme = (moved / "README.md").read_text(encoding="utf-8")
    assert str(tmp_path) not in readme and str(two_bags[0].parent) not in readme
    proc = subprocess.run([sys.executable, "-c", _quick_start(readme)], cwd=moved,
                          capture_output=True, text=True, timeout=300,
                          env={**os.environ, "HF_HUB_OFFLINE": "1"})
    assert proc.returncode == 0, proc.stderr[-2000:]
    out = proc.stdout
    if fmt == "lerobot":
        assert "episodes: 2" in out and "observation.state" in out, out
        return
    if fmt == "rlds":  # a dataset per topic, each with both bags
        for line in ("imu_data run0.mcap 200", "imu_data run1.mcap 400", "joint_states run1.mcap 200"):
            assert line in out, out
        return
    names = [f"{folder}/{topic}" for folder in ("000_run0", "001_run1") for topic in ("imu_data", "joint_states")]
    lines = out.splitlines()
    assert len(lines) == 4 and all(any(n in line for line in lines) for n in names), out
    assert "400" in next(line for line in lines if "001_run1/imu_data" in line), out


def test_every_table_format_has_loading_code():
    """Would catch: a new export format whose README has an empty snippet."""
    from resurrector.core.dataset_readme import _LOADERS
    from resurrector.core.export import EXPORT_FORMATS

    assert set(_LOADERS) == set(EXPORT_FORMATS) - {"lerobot"}
