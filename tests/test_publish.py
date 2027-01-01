"""Tests for HuggingFace dataset publishing — v0.7 Feature A.

All offline: the card builder is a pure function and publish_dataset's
dry_run path does everything except the network upload. We never require
huggingface_hub to be installed for these tests.

Covers:
- Card YAML frontmatter + body structure
- Quality section derived from a QC summary (grade buckets)
- Reading manifest/config from the dataset dir
- dry_run writes README.md, counts files, skips upload
- Missing-directory error
- ImportError surfaced when huggingface_hub absent + not dry_run
- The nested dataset_config.json shape DatasetManager actually writes
  (card + CLI QC both read it), checked against a real export
- Format-aware Loading snippet (LeRobot datasets load via LeRobotDataset)
- LeRobot datasets get the codebase-version tag LeRobotDataset needs
- Card topics follow what export_version exported (per-bag filters win)
- Card read/write is UTF-8 regardless of the locale encoding
"""

from __future__ import annotations

import codecs
import fnmatch
import hashlib
import json
import os
import re
import sys
import tempfile
import types
from pathlib import Path

import pytest
from typer.testing import CliRunner

from resurrector.core import hidden_folder
from resurrector.core.exceptions import FolderInUseError, MissingExtraError, NotADatasetError, PublishError
from resurrector.core.publish import (
    PublishResult,
    build_dataset_card,
    publish_dataset,
)
from resurrector.demo.sample_bag import BagConfig, generate_bag


@pytest.fixture
def dataset_dir():
    with tempfile.TemporaryDirectory() as d:
        p = Path(d)
        # A minimal materialized LeRobot dataset. dataset_config.json has the
        # nested shape DatasetManager.export_version writes: the version
        # config under "config", the card fields under "metadata".
        (p / "dataset_config.json").write_text(json.dumps({
            "name": "pick-place",
            "version": "1.0",
            "config": {
                "export_format": "lerobot",
                "topics": ["/imu/data", "/camera/rgb"],
                "bag_refs": [
                    {"path": "/data/run1.mcap", "topics": None,
                     "start_time": None, "end_time": None},
                    {"path": "/data/run2.mcap", "topics": None,
                     "start_time": None, "end_time": None},
                ],
                "sync_config": None,
                "downsample_hz": None,
            },
            "metadata": {"description": "Pick the red cube."},
            "created_at": "2026-10-01 12:00:00",
        }))
        (p / "meta").mkdir()
        (p / "meta" / "info.json").write_text(json.dumps({
            "codebase_version": "v3.0", "fps": 30,
        }))
        (p / "manifest.json").write_text(json.dumps({
            "data/episode_0.parquet": "abc",
            "data/episode_1.parquet": "def",
            "dataset_config.json": "ghi",
        }))
        (p / "data").mkdir()
        (p / "data" / "episode_0.parquet").write_bytes(b"x")
        (p / "data" / "episode_1.parquet").write_bytes(b"y")
        yield p


class TestBuildDatasetCard:
    def test_has_yaml_frontmatter(self, dataset_dir):
        card = build_dataset_card(dataset_dir, "me/pick-place")
        assert card.startswith("---\n")
        # frontmatter closes before the body
        assert card.count("---") >= 2
        assert "task_categories:" in card

    def test_includes_repo_name_and_overview(self, dataset_dir):
        card = build_dataset_card(dataset_dir, "me/pick-place")
        assert "# pick-place" in card
        assert "lerobot" in card
        assert "## Overview" in card
        # 2 source bags, 2 topics in the config
        assert "| Source bags | 2 |" in card
        assert "| Topics | 2 |" in card

    def test_lists_topics(self, dataset_dir):
        card = build_dataset_card(dataset_dir, "me/pick-place")
        assert "`/imu/data`" in card
        assert "`/camera/rgb`" in card

    def test_lerobot_load_snippet_uses_lerobot_dataset(self, dataset_dir):
        """Would catch: the card telling LeRobot users to call
        ``datasets.load_dataset``, which doesn't understand a LeRobot v3
        layout (videos, episode metadata) and isn't how LeRobot loads it."""
        card = build_dataset_card(dataset_dir, "me/pick-place")
        assert "from lerobot.datasets.lerobot_dataset import LeRobotDataset" in card
        assert 'ds = LeRobotDataset("me/pick-place")' in card
        assert "load_dataset" not in card

    def test_bare_lerobot_export_dir_gets_lerobot_snippet(self):
        """`resurrector export --preset lerobot` writes no dataset_config.json;
        the LeRobot layout itself (meta/info.json) identifies the format."""
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            (p / "meta").mkdir()
            (p / "meta" / "info.json").write_text(json.dumps({
                "codebase_version": "v3.0", "fps": 30,
            }))
            card = build_dataset_card(p, "me/raw")
        assert "| Format | `lerobot` |" in card
        assert 'ds = LeRobotDataset("me/raw")' in card
        assert "load_dataset" not in card

    def test_parquet_load_snippet_still_uses_datasets(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            (p / "dataset_config.json").write_text(json.dumps({
                "config": {"export_format": "parquet", "topics": ["/imu/data"],
                           "bag_refs": [{"path": "/data/a.mcap"}]},
                "metadata": {},
            }))
            card = build_dataset_card(p, "me/tabular")
        assert "from datasets import load_dataset" in card
        assert 'load_dataset("me/tabular")' in card
        assert "LeRobotDataset" not in card

    def test_description_read_from_metadata(self, dataset_dir):
        card = build_dataset_card(dataset_dir, "me/pick-place")
        assert "Pick the red cube." in card

    def test_flat_config_still_read(self):
        """A hand-written flat dataset_config.json keeps working."""
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            (p / "dataset_config.json").write_text(json.dumps({
                "export_format": "hdf5",
                "topics": ["/a", "/b", "/c"],
                "bag_refs": ["/data/run1.mcap"],
                "description": "flat shape",
            }))
            card = build_dataset_card(p, "me/flat")
        assert "| Format | `hdf5` |" in card
        assert "| Source bags | 1 |" in card
        assert "| Topics | 3 |" in card
        assert "flat shape" in card

    def test_quality_section_clean_grade(self, dataset_dir):
        qc = {"summary": {"n_bags": 2, "n_errors": 0, "n_warnings": 0}}
        card = build_dataset_card(dataset_dir, "me/pick-place", qc_summary=qc)
        assert "## Data quality" in card
        assert "Grade: A" in card

    def test_quality_section_error_grade(self, dataset_dir):
        qc = {"summary": {"n_bags": 2, "n_errors": 3, "n_warnings": 1}}
        card = build_dataset_card(dataset_dir, "me/pick-place", qc_summary=qc)
        assert "Grade: D" in card
        assert "Errors: 3" in card

    def test_custom_license_and_tasks(self, dataset_dir):
        card = build_dataset_card(
            dataset_dir, "me/x", license="mit",
            task_categories=["robotics", "reinforcement-learning"],
        )
        assert "license: mit" in card
        assert "- reinforcement-learning" in card

    def test_tolerates_missing_manifest_and_config(self):
        with tempfile.TemporaryDirectory() as d:
            card = build_dataset_card(d, "me/empty")
            assert "# empty" in card
            assert "| Source bags | 0 |" in card


class TestPublishDataset:
    def test_dry_run_writes_card_and_counts_files(self, dataset_dir):
        result = publish_dataset(dataset_dir, "me/pick-place", dry_run=True)
        assert isinstance(result, PublishResult)
        assert result.dry_run is True
        assert result.repo_id == "me/pick-place"
        assert result.url == "https://huggingface.co/datasets/me/pick-place"
        # README.md was written
        assert (dataset_dir / "README.md").exists()
        assert "# pick-place" in (dataset_dir / "README.md").read_text()
        # Counted the files present (config, manifest, 2 parquet, README)
        assert result.n_files >= 4

    def test_dry_run_embeds_qc_grade(self, dataset_dir):
        qc = {"summary": {"n_bags": 2, "n_errors": 0, "n_warnings": 0}}
        publish_dataset(dataset_dir, "me/pick-place", qc_summary=qc, dry_run=True)
        assert "Grade: A" in (dataset_dir / "README.md").read_text()

    def test_missing_directory_raises(self):
        with pytest.raises(FileNotFoundError):
            publish_dataset("/no/such/dir", "me/x", dry_run=True)

    def test_import_error_when_hub_missing_and_not_dry_run(self, dataset_dir, monkeypatch):
        monkeypatch.setitem(sys.modules, "huggingface_hub", None)
        with pytest.raises(MissingExtraError, match="huggingface_hub"):
            publish_dataset(dataset_dir, "me/x", dry_run=False)


_LEROBOT_INFO = {
    "codebase_version": "v3.0",
    "fps": 30,
    "total_episodes": 2,
    "total_frames": 118,
    "features": {
        "observation.state": {"dtype": "float32", "shape": [10],
                              "names": [f"imu/data/f{i}" for i in range(10)]},
        "action": {"dtype": "float32", "shape": [7],
                   "names": [f"joint_states/position.{i}" for i in range(7)]},
        "observation.images.camera_rgb": {"dtype": "video", "shape": [48, 64, 3],
                                          "names": ["height", "width", "channels"]},
        # LeRobot's own per-frame index columns, present in every dataset.
        "timestamp": {"dtype": "float32", "shape": [1], "names": None},
        "frame_index": {"dtype": "int64", "shape": [1], "names": None},
        "episode_index": {"dtype": "int64", "shape": [1], "names": None},
        "index": {"dtype": "int64", "shape": [1], "names": None},
        "task_index": {"dtype": "int64", "shape": [1], "names": None},
    },
}


@pytest.fixture
def bare_lerobot_dir():
    """What `resurrector export --preset lerobot` leaves: LeRobot's own v3
    layout and nothing else (no dataset_config.json, no manifest.json)."""
    with tempfile.TemporaryDirectory() as d:
        p = Path(d)
        for rel in ("data/chunk-000/file-000.parquet",
                    "meta/episodes/chunk-000/file-000.parquet",
                    "meta/tasks.parquet",
                    "videos/observation.images.camera_rgb/chunk-000/file-000.mp4"):
            (p / rel).parent.mkdir(parents=True, exist_ok=True)
            (p / rel).write_bytes(b"x")
        (p / "meta" / "info.json").write_text(json.dumps(_LEROBOT_INFO))
        (p / "meta" / "stats.json").write_text("{}")
        yield p


class TestLeRobotCardFromInfoJson:
    """Would catch: the card for a bare `resurrector export --preset lerobot`
    dir reading only dataset_config.json / manifest.json, which that export
    doesn't write, so its Overview said 'Source bags 0 | Topics 0 | Data
    files 0' for a dataset with episodes, frames and cameras in it."""

    def test_bare_dir_overview_from_info_json(self, bare_lerobot_dir):
        card = build_dataset_card(bare_lerobot_dir, "me/raw")
        assert "| Format | `lerobot` |" in card
        assert "| Episodes | 2 |" in card
        assert "| Frames | 118 |" in card
        assert "| Frame rate | 30 fps |" in card
        # data parquet, 2 meta parquets, 1 mp4 (json metadata isn't data)
        assert "| Data files | 4 |" in card
        assert "| Source bags | 0 |" not in card
        assert "| Topics | 0 |" not in card

    def test_bare_dir_lists_features(self, bare_lerobot_dir):
        card = build_dataset_card(bare_lerobot_dir, "me/raw")
        assert "## Features" in card
        assert "| `observation.state` | float32 | 10 |" in card
        assert "| `action` | float32 | 7 |" in card
        assert "| `observation.images.camera_rgb` | video | 48x64x3 |" in card
        for default in ("timestamp", "frame_index", "episode_index", "index", "task_index"):
            assert f"`{default}`" not in card

    def test_dataset_manager_lerobot_card_adds_info_totals(self, dataset_dir):
        (dataset_dir / "meta" / "info.json").write_text(json.dumps(_LEROBOT_INFO))
        card = build_dataset_card(dataset_dir, "me/pick-place")
        assert "| Source bags | 2 |" in card
        assert "| Topics | 2 |" in card
        assert "| Episodes | 2 |" in card
        assert "| Frames | 118 |" in card
        assert "| `observation.state` | float32 | 10 |" in card

    def test_non_lerobot_card_has_no_lerobot_rows(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            (p / "dataset_config.json").write_text(json.dumps({
                "config": {"export_format": "parquet", "topics": ["/imu/data"],
                           "bag_refs": [{"path": "/data/a.mcap"}]},
                "metadata": {},
            }))
            card = build_dataset_card(p, "me/tabular")
        assert "| Episodes |" not in card
        assert "## Features" not in card


class TestTopicsNone:
    """Would catch: a DatasetManager version created with ``topics=None``
    ("every topic in each bag") showing 'Topics 0' on its card."""

    def test_topics_none_is_all_topics(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            (p / "dataset_config.json").write_text(json.dumps({
                "config": {"export_format": "parquet", "topics": None,
                           "bag_refs": [{"path": "/data/a.mcap"}]},
                "metadata": {},
            }))
            card = build_dataset_card(p, "me/all")
        assert "| Topics | all topics |" in card
        assert "| Topics | 0 |" not in card

    def test_empty_dir_still_reports_zero(self):
        """No config at all is 'unknown', not 'all topics'."""
        with tempfile.TemporaryDirectory() as d:
            card = build_dataset_card(d, "me/empty")
        assert "| Topics | 0 |" in card


class _FakeHub:
    """Stand-in ``huggingface_hub`` module that records HfApi calls and keeps
    the repo's files (``repo``: path -> bytes) as the Hub would."""

    def __init__(self, existing_tags=()):
        self.calls: list[tuple[str, dict]] = []
        self.existing_tags = list(existing_tags)
        self.repo: dict[str, bytes] = {".gitattributes": b"*.parquet filter=lfs"}
        hub = self

        def matches(name, patterns):
            return any(fnmatch.fnmatch(name, p) for p in patterns or ())

        class HfApi:
            def __init__(self, token=None):
                pass

            def create_repo(self, **kw):
                hub.calls.append(("create_repo", kw))

            def upload_folder(self, **kw):
                hub.calls.append(("upload_folder", kw))
                root = Path(kw["folder_path"])
                files = {f.relative_to(root).as_posix(): f.read_bytes() for f in root.rglob("*") if f.is_file()}
                files = {n: b for n, b in files.items() if not matches(n, kw["ignore_patterns"])}
                hub.repo = {n: b for n, b in hub.repo.items() if not matches(n, kw.get("delete_patterns"))} | files

            def upload_file(self, **kw):
                hub.calls.append(("upload_file", kw))
                hub.repo[kw["path_in_repo"]] = kw["path_or_fileobj"]

            def list_repo_tree(self, repo_id, **kw):
                assert kw == {"recursive": True, "repo_type": "dataset"}
                yield types.SimpleNamespace(path="a-folder", tree_id="0")
                for name, data in hub.repo.items():
                    yield types.SimpleNamespace(path=name, blob_id=hashlib.sha1(data).hexdigest(), size=len(data))

            def hf_hub_download(self, repo_id, filename, **kw):
                at = Path(hub.downloads.name) / filename
                at.write_bytes(hub.repo[filename])
                return str(at)

            def list_repo_refs(self, repo_id, **kw):
                hub.calls.append(("list_repo_refs", {"repo_id": repo_id, **kw}))
                return types.SimpleNamespace(
                    tags=[types.SimpleNamespace(name=t) for t in hub.existing_tags],
                )

            def delete_tag(self, repo_id, **kw):
                hub.calls.append(("delete_tag", {"repo_id": repo_id, **kw}))

            def create_tag(self, repo_id, **kw):
                hub.calls.append(("create_tag", {"repo_id": repo_id, **kw}))

        self.downloads = tempfile.TemporaryDirectory()
        self.module = types.ModuleType("huggingface_hub")
        self.module.HfApi = HfApi

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]


class TestLeRobotVersionTag:
    """``LeRobotDataset(repo_id)`` refuses a Hub repo that has no
    codebase-version tag ("Your dataset must be tagged with a codebase
    version"), so the card's snippet only works if publish tags the repo
    the way LeRobot's own push_to_hub does."""

    def test_lerobot_publish_tags_codebase_version(self, dataset_dir, monkeypatch):
        hub = _FakeHub()
        monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
        publish_dataset(dataset_dir, "me/pick-place", dry_run=False)
        tags = [kw for name, kw in hub.calls if name == "create_tag"]
        assert tags == [{"repo_id": "me/pick-place", "tag": "v3.0", "repo_type": "dataset"}]
        assert hub.names().index("create_tag") > hub.names().index("upload_folder")

    def test_republish_moves_existing_tag(self, dataset_dir, monkeypatch):
        """A stale tag would pin LeRobot to the previous upload's commit."""
        hub = _FakeHub(existing_tags=["v3.0"])
        monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
        publish_dataset(dataset_dir, "me/pick-place", dry_run=False)
        names = hub.names()
        assert "delete_tag" in names
        assert names.index("upload_folder") < names.index("delete_tag") < names.index("create_tag")

    def test_non_lerobot_publish_does_not_tag(self, monkeypatch):
        hub = _FakeHub()
        monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            (p / "dataset_config.json").write_text(json.dumps({
                "config": {"export_format": "parquet"}, "metadata": {},
            }))
            (p / "imu.parquet").write_bytes(b"x")
            publish_dataset(p, "me/tabular", dry_run=False)
        assert "upload_folder" in hub.names()
        assert "create_tag" not in hub.names()

    def test_dry_run_never_touches_the_hub(self, dataset_dir, monkeypatch):
        hub = _FakeHub()
        monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
        publish_dataset(dataset_dir, "me/pick-place", dry_run=True)
        assert hub.calls == []


@pytest.fixture
def real_dataset_export():
    """A dataset exported by DatasetManager — the producer whose
    dataset_config.json the card builder and `resurrector publish` read."""
    from resurrector.core.dataset import BagRef, DatasetManager, DatasetMetadata

    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        bag = generate_bag(tmp / "run1.mcap", BagConfig(duration_sec=2.0))
        mgr = DatasetManager(tmp / "idx.db")
        try:
            mgr.create("pick-place")
            mgr.create_version(
                "pick-place", "1.0", [BagRef(path=str(bag))],
                topics=["/imu/data", "/joint_states"],
                export_format="parquet",
                metadata=DatasetMetadata(description="Pick the red cube."),
            )
            out = mgr.export_version("pick-place", "1.0", str(tmp / "datasets"))
        finally:
            mgr.close()
        yield out


class TestRealDatasetExport:
    """Would catch: the card and CLI reading export_format / topics /
    bag_refs / description from the top level of dataset_config.json, when
    DatasetManager nests them under "config" and "metadata". Every
    published dataset showed Format `unknown`, 0 bags, 0 topics, no
    description, and `resurrector publish` always skipped QC."""

    def test_card_reflects_dataset_config(self, real_dataset_export):
        card = build_dataset_card(real_dataset_export, "me/pick-place")
        assert "| Format | `parquet` |" in card
        assert "| Source bags | 1 |" in card
        assert "| Topics | 2 |" in card
        assert "`/imu/data`" in card and "`/joint_states`" in card
        assert "Pick the red cube." in card

    def test_cli_publish_runs_qc_on_recorded_bags(self, real_dataset_export):
        from resurrector.cli.main import app

        result = CliRunner().invoke(app, [
            "publish", str(real_dataset_export),
            "--repo-id", "me/pick-place", "--dry-run",
        ], env={"COLUMNS": "200"})
        assert result.exit_code == 0, result.stdout
        assert "No quality grade" not in result.stdout
        assert "across 1 bag(s)" in result.stdout
        card = (real_dataset_export / "README.md").read_text()
        assert "## Data quality" in card
        assert "Bags checked: 1" in card

    @pytest.mark.parametrize("what, said", [
        ("replaced", "bad.mcap is another recording now"),
        ("one of two gone", "bad.mcap is not there any more"),
        ("put there again", "bad.mcap was copied there, renamed or tagged since"),
    ])
    def test_grades_only_the_bags_it_was_made_from(self, tmp_path, what, said):
        """Would catch: a dataset made from a bag with a dropped topic getting "Grade: A" on its page
        because a good recording is at that path now, or because the bad one of its two is gone."""
        import shutil

        from resurrector.cli.main import app
        from resurrector.core.dataset import BagRef, DatasetManager

        bad = generate_bag(tmp_path / "bad.mcap", BagConfig(duration_sec=3.0))
        good = generate_bag(tmp_path / "good.mcap", BagConfig(duration_sec=2.0))
        mgr = DatasetManager(tmp_path / "i.db")
        try:
            mgr.create("d")
            mgr.create_version("d", "1", [BagRef(path=str(b), topics=["/imu/data"]) for b in (bad, good)])
            out = mgr.export_version("d", "1", tmp_path / "out")
        finally:
            mgr.close()
        if what == "replaced":
            bad.write_bytes(good.read_bytes())
        elif what == "one of two gone":
            bad.unlink()
        else:
            if os.name == "nt":
                pytest.skip("Windows gives no change time")
            shutil.copy2(bad, tmp_path / "copy.mcap")
            os.replace(tmp_path / "copy.mcap", bad)
        r = CliRunner().invoke(app, ["publish", str(out), "--repo-id", "me/x", "--dry-run"])
        assert r.exit_code == 0, r.output
        assert "No quality grade" in r.stdout and said in " ".join(r.stdout.split())
        assert "Grade:" not in (out / "README.md").read_text()

    def test_card_for_all_topics_version(self, tmp_path):
        """DatasetManager stores topics=None for a version without a topic
        filter; the exported card says so instead of 'Topics 0'."""
        from resurrector.core.dataset import BagRef, DatasetManager

        bag = generate_bag(tmp_path / "run1.mcap", BagConfig(duration_sec=1.0))
        mgr = DatasetManager(tmp_path / "idx.db")
        try:
            mgr.create("everything")
            mgr.create_version("everything", "1.0", [BagRef(path=str(bag))],
                               export_format="parquet")
            out = mgr.export_version("everything", "1.0", str(tmp_path / "datasets"))
        finally:
            mgr.close()
        card = build_dataset_card(out, "me/everything")
        assert "| Topics | all topics |" in card
        assert "| Source bags | 1 |" in card

    def test_card_for_per_bag_topic_filter(self, tmp_path):
        """Would catch: a version with topics=None and a per-bag filter
        exporting only that bag's topics while the card said 'all topics'.
        export_version gives a BagRef's own topics precedence."""
        from resurrector.core.dataset import BagRef, DatasetManager

        bag = generate_bag(tmp_path / "run1.mcap", BagConfig(duration_sec=1.0))
        mgr = DatasetManager(tmp_path / "idx.db")
        try:
            mgr.create("imu-only")
            mgr.create_version("imu-only", "1.0",
                               [BagRef(path=str(bag), topics=["/imu/data"])],
                               export_format="parquet")
            out = mgr.export_version("imu-only", "1.0", str(tmp_path / "datasets"))
        finally:
            mgr.close()
        assert sorted(f.name for f in out.glob("*.parquet")) == ["imu_data.parquet"]
        card = build_dataset_card(out, "me/imu-only")
        assert "all topics" not in card
        assert "| Topics | 1 |" in card
        assert "- `/imu/data`" in card


def _card_for(config: dict) -> str:
    with tempfile.TemporaryDirectory() as d:
        p = Path(d)
        (p / "dataset_config.json").write_text(json.dumps({"config": config, "metadata": {}}))
        return build_dataset_card(p, "me/x")


def _ref(path: str, topics: list[str] | None = None) -> dict:
    return {"path": path, "topics": topics, "start_time": None, "end_time": None}


class TestCardTopicsFollowExport:
    """Would catch: the card describing the version-level ``topics`` while
    export_version exports each bag's own filter first (``ref.topics or
    config.topics or every topic in the bag``)."""

    def test_bag_filter_overrides_version_topics(self):
        card = _card_for({"export_format": "parquet", "topics": ["/joint_states"],
                          "bag_refs": [_ref("/data/a.mcap", ["/imu/data"])]})
        assert "| Topics | 1 |" in card
        assert "- `/imu/data`" in card
        assert "/joint_states" not in card

    def test_bag_filters_are_unioned(self):
        card = _card_for({"export_format": "parquet", "topics": None, "bag_refs": [
            _ref("/data/a.mcap", ["/imu/data"]),
            _ref("/data/b.mcap", ["/imu/data", "/joint_states"]),
        ]})
        assert "| Topics | 2 |" in card
        assert "- `/imu/data`" in card and "- `/joint_states`" in card
        assert "all topics" not in card

    def test_mixed_filtered_and_unfiltered_bags(self):
        card = _card_for({"export_format": "parquet", "topics": None, "bag_refs": [
            _ref("/data/a.mcap", ["/imu/data"]),
            _ref("/data/b.mcap"),
        ]})
        assert "| Topics | 1 listed + all topics from 1 of 2 bags |" in card
        assert "- `/imu/data`" in card
        assert "- plus every topic in 1 of 2 source bags (no topic filter)" in card

    def test_empty_version_list_is_all_topics(self):
        """export_version's ``or`` chain treats ``topics=[]`` like None."""
        card = _card_for({"export_format": "parquet", "topics": [],
                          "bag_refs": [_ref("/data/a.mcap")]})
        assert "| Topics | all topics |" in card

    def test_lerobot_bag_filters_count_too(self):
        """Would catch: a LeRobot card that says "all topics" for a version
        whose bags name theirs, which the export follows."""
        card = _card_for({"export_format": "lerobot", "topics": None,
                          "bag_refs": [_ref("/data/a.mcap", ["/imu/data"])]})
        assert "| Topics | 1 |" in card and "- `/imu/data`" in card


def _config_dir(path: Path, metadata: dict, **config) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    (path / "dataset_config.json").write_text(json.dumps(
        {"name": "x", "version": "1", "config": {"export_format": "parquet", **config}, "metadata": metadata}))
    (path / "imu.parquet").write_bytes(b"x")
    return path


class TestLicense:
    """Would catch: apache-2.0 put on a dataset whose own license is
    CC-BY-NC-4.0, or on one nobody licensed."""

    def test_the_datasets_own_license(self, tmp_path):
        d = _config_dir(tmp_path, {"license": "CC-BY-NC-4.0"})
        card = build_dataset_card(d, "me/x")
        assert "\nlicense: cc-by-nc-4.0\n" in card and "| License | CC-BY-NC-4.0 |" in card
        assert "apache" not in card
        assert publish_dataset(d, "me/x", dry_run=True).license == "CC-BY-NC-4.0"

    def test_no_license_is_said_not_invented(self, tmp_path):
        card = build_dataset_card(_config_dir(tmp_path, {}), "me/x")
        assert "license:" not in card.split("---")[1]
        assert "| License | none given: ask the author before you use this data |" in card

    def test_the_option_wins(self, tmp_path):
        card = build_dataset_card(_config_dir(tmp_path, {"license": "mit"}), "me/x", license="cc-by-4.0")
        assert "\nlicense: cc-by-4.0\n" in card and "mit" not in card.split("---")[1]

    def test_a_license_the_hub_does_not_know(self, tmp_path):
        """The Hub refuses a card with an id it doesn't know."""
        front = build_dataset_card(_config_dir(tmp_path, {"license": "Acme Lab: internal"}), "me/x").split("---")[1]
        assert "license: other\nlicense_name: acme-lab-internal\n" in front

    def test_cli_default(self, tmp_path):
        from resurrector.cli.main import app

        d = _config_dir(tmp_path / "ds", {"license": "CC-BY-NC-4.0"})
        r = CliRunner().invoke(app, ["publish", str(d), "--repo-id", "me/x", "--dry-run"], env={"COLUMNS": "200"})
        assert r.exit_code == 0, r.output
        assert "license: cc-by-nc-4.0" in (d / "README.md").read_text(encoding="utf-8")


def test_metadata_reaches_the_card(tmp_path):
    """Would catch: a card that drops the citation, tags, robot and task the
    dataset README had."""
    card = build_dataset_card(_config_dir(tmp_path, {
        "citation": "@misc{x}", "tags": ["kitchen", "a: b"], "robot_type": "armz", "task": "pick",
    }), "me/x")
    front = card.split("---")[1]
    assert "- kitchen\n" in front and '- "a: b"\n' in front
    assert "| Robot | armz |" in card and "| Task | pick |" in card
    assert "## Citation\n\n```\n@misc{x}\n```" in card


class TestRepoId:
    @pytest.mark.parametrize("bad", ["bad id/x/y", "x", "me/", "/x", "me/a b", "me/a--b", "me/..", "me/x.git", "me/" + "a" * 97])
    def test_dry_run_refuses_an_invalid_id(self, tmp_path, bad):
        """Would catch: "would upload to .../bad id/x/y", exit 0."""
        from resurrector.core.exceptions import InvalidRepoIdError

        d = _config_dir(tmp_path, {})
        with pytest.raises(InvalidRepoIdError, match="owner/name"):
            publish_dataset(d, bad, dry_run=True)
        assert not (d / "README.md").exists()

    def test_cli(self, tmp_path):
        from resurrector.cli.main import app

        d = _config_dir(tmp_path, {})
        r = CliRunner().invoke(app, ["publish", str(d), "--repo-id", "bad id/x/y", "--dry-run"], env={"COLUMNS": "200"})
        assert r.exit_code == 2 and "owner/name" in r.output, r.output

    def test_same_rule_as_huggingface_hub(self):
        hub = pytest.importorskip("huggingface_hub.utils")
        from resurrector.core.exceptions import InvalidRepoIdError
        from resurrector.core.publish import check_repo_id

        for repo_id in ("me/x", "me/x.y_z-1", "A1/b", "me/_x", "me/x_", "-me/x", "me/x-", "me/.x", "me/x.", "me/a--b",
                        "me/a..b", "me/x.git", "me/" + "a" * 93, "me/" + "a" * 96, "me/" + "a" * 97):
            try:
                hub.validate_repo_id(repo_id)
                accepted = True
            except hub.HFValidationError:
                accepted = False
            if accepted:
                check_repo_id(repo_id)
            else:
                with pytest.raises(InvalidRepoIdError):
                    check_repo_id(repo_id)


@pytest.fixture
def someones_bag(tmp_path):
    home = tmp_path / "home-of-someone"
    home.mkdir()
    return generate_bag(home / "run1.mcap", BagConfig(duration_sec=0.5))


def _export_version(folder: Path, *bags: Path, fmt: str = "parquet", name: str = "ds") -> Path:
    from resurrector.core.dataset import BagRef, DatasetManager

    mgr = DatasetManager(folder / f"{name}.db")
    try:
        mgr.create(name)
        mgr.create_version(name, "1", [BagRef(path=str(b)) for b in bags], topics=["/imu/data"], export_format=fmt)
        return mgr.export_version(name, "1", folder / "out")
    finally:
        mgr.close()


def _with_a_path(hub: _FakeHub, tmp_path: Path) -> list[str]:
    return [n for n, data in hub.repo.items() if b"home-of-someone" in data or str(tmp_path).encode() in data]


@pytest.mark.parametrize("bags", [1, 2])
@pytest.mark.parametrize("fmt", ["parquet", "csv", "hdf5", "numpy"])
def test_nothing_uploaded_names_a_local_path(someones_bag, tmp_path, monkeypatch, fmt, bags):
    """Would catch: dataset_config.json or the README taking the full path of
    every bag, home folder included, to a public page."""
    bag = someones_bag
    out = _export_version(tmp_path, *[bag] * bags, fmt=fmt)

    hub = _FakeHub()
    monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
    result = publish_dataset(out, "me/x")
    sent = hub.repo
    assert sorted(sent) == sorted([*result.files, ".gitattributes", ".resurrector-publish.json"])
    assert not _with_a_path(hub, tmp_path)
    assert json.loads(sent["dataset_config.json"])["config"]["bag_refs"][0]["path"] == "run1.mcap"
    # The local copy keeps the path: QC and a second export need it.
    assert str(bag) in (out / "dataset_config.json").read_text(encoding="utf-8")


def _gripper(path: Path, topic: str) -> Path:
    from mcap_ros2.writer import Writer

    with Writer(str(path)) as writer:
        schema = writer.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
        for i in range(20):
            t = 1_780_000_000_123_456_789 + i * 10_000_000
            writer.write_message(topic, schema, {"data": float(i)}, log_time=t, publish_time=t)
    return path


def _card_configs(out: Path) -> list[dict]:
    import yaml

    return yaml.safe_load(build_dataset_card(out, "me/grip").split("---", 2)[1])["configs"]


def test_uploaded_paths_keep_the_quoting_of_the_file(tmp_path, monkeypatch):
    name = 'arm "B" & café.mcap'
    bag = str(tmp_path / name)
    out = _config_dir(tmp_path / "out", {}, bag_refs=[{"path": bag}])
    other = 'other "camera" & café.mcap'
    report = {"bag": str(tmp_path / other), "root": str(tmp_path / "robot" / "rosbag2_session")}
    (out / "notes.jsonl").write_text(json.dumps({"report": json.dumps(report)}) + "\n")
    hub = _FakeHub()
    monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
    publish_dataset(out, "me/test")
    assert json.loads(hub.repo["dataset_config.json"])["config"]["bag_refs"] == [{"path": name}]
    assert json.loads(json.loads(hub.repo["notes.jsonl"])["report"]) == {"bag": other, "root": "rosbag2_session"}
    assert json.loads((out / "dataset_config.json").read_bytes())["config"]["bag_refs"] == [{"path": bag}]


def test_published_reports_keep_each_bag_and_its_topics(tmp_path, monkeypatch):
    from resurrector.cli.main import app

    # /dev/imu looks like a file on systems with a /dev directory.
    root, out = tmp_path / "bags", tmp_path / "out"
    for label in ("a", "b"):
        (root / label).mkdir(parents=True)
        bag = _gripper(root / label / "run.mcap", "/dev/imu")
    for args in (["export", bag, "-f", "csv", "-o", out], ["health", root, "--json", out / "health.json"],
                 ["info", bag, "--json", out / "info.json"]):
        result = CliRunner().invoke(app, list(map(str, args)))
        assert result.exit_code == 0, result.output
    hub = _FakeHub()
    monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
    publish_dataset(out, "me/test")
    reports = json.loads(hub.repo["health.json"])
    assert len(reports) == 2 and all("/" not in k and "\\" not in k for k in reports)
    assert all(list(r["topic_scores"]) == ["/dev/imu"] for r in reports.values())
    info = json.loads(hub.repo["info.json"])
    assert info["bag"] in reports and info["topics"][0]["topic"] == "/dev/imu"
    assert b"/dev/imu" in hub.repo["README.md"]


def test_card_keeps_distinct_topics_with_the_same_filename(tmp_path):
    from resurrector.core.dataset import BagRef, DatasetManager

    mgr = DatasetManager(tmp_path / "index.db")
    try:
        mgr.create("grip")
        refs = [BagRef(str(_gripper(tmp_path / f"{i}.mcap", topic)))
                for i, topic in enumerate(("/grip/limit", "/grip_limit", "/grip/limit"))]
        mgr.create_version("grip", "v1", refs)
        out = mgr.export_version("grip", "v1", tmp_path / "out")
    finally:
        mgr.close()
    configs = _card_configs(out)
    assert len({c["config_name"] for c in configs}) == 2
    assert [c["data_files"][0]["path"] for c in configs] == [
        ["000_0/grip_limit.parquet", "002_2/grip_limit.parquet"], ["001_1/grip_limit.parquet"],
    ]


def test_card_keeps_distinct_splits_after_normalization(tmp_path):
    from resurrector import BagFrame

    bf = BagFrame(_gripper(tmp_path / "grip.mcap", "/grip"))
    splits = {"train": .4, "val-1": .2, "val_1": .2, "val_1_2": .2}
    out = bf.export(output=str(tmp_path / "out"), split=splits)
    [config] = _card_configs(out)
    assert len({d["split"] for d in config["data_files"]}) == len(splits)
    assert sorted(d["path"] for d in config["data_files"]) == [[f"{s}/grip.parquet"] for s in sorted(splits)]


@pytest.mark.parametrize("name", ["summary.json", "export.log", "dataset_config.json"])
def test_plain_export_summary_has_no_local_paths_on_the_hub(tmp_path, monkeypatch, name):
    from resurrector.cli.main import app

    p = _gripper(tmp_path / "arm.mcap", "/grip")
    out = tmp_path / "tables"
    report = out / name
    result = CliRunner().invoke(app, ["export", str(p), "-o", str(out), "--json", str(report)])
    assert result.exit_code == 0, result.output
    assert name in publish_dataset(out, "me/grip", dry_run=True).without_paths
    hub = _FakeHub()
    monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
    publish_dataset(out, "me/grip")
    assert not _with_a_path(hub, tmp_path)
    sent = json.loads(hub.repo[name])
    assert sent["bag"] == p.name and sent["path"] == "."
    assert json.loads(report.read_text())["bag"] == str(p.resolve())


def _reports(bag: Path, other: Path, out: Path) -> None:
    """Every report a command writes, next to the data in ``out``."""
    from resurrector.cli.main import app

    base, spec = out.parent / "base.json", out.parent / "spec.json"
    spec.write_text('[{"name": "health_score"}, {"name": "count:/imu/data"}]')
    commands = [
        ["scan", bag, "--log-file", out / "scan.log"], ["scan", bag.parent],
        ["info", bag, "--json", out / "info.json"],
        ["health", bag.parent, "-o", out / "health.json"], ["health", bag, "--format", "json", "-o", out / "scores"],
        ["qc", bag, other, "--json", out / "qc.report"],
        ["quicklook", bag, "--json", out / "quicklook.json"],
        ["list", "--json", out / "list.txt"],
        ["benchmark", bag, "--metrics", spec, "--baseline", base, "--json", out / "bench.json"],
        ["diff", bag, other, "--json", out / "diff.json"],
        ["report", bag, "-s", 0, "-e", 0.4, "-o", out / "incident.html"],
        ["report", bag, "-s", 0, "-e", 0.4, "-o", out / "incident.md", "--json", out / "incident.json"],
        ["contract", "init", other, "-o", out / "contract.yaml"],
        ["contract", "check", bag, "--contract", out / "contract.yaml", "--json", out / "check.json"],
        ["agent", "status", "--json", out / "agent.json"],
    ]
    for command in commands:
        r = CliRunner().invoke(app, [str(a) for a in command])
        assert r.exit_code in (0, 1), (command, r.output)
    for tool in ("bag_summary", "health_check", "find_bags"):
        r = CliRunner().invoke(app, ["tool", tool, "--path" if tool == "find_bags" else "--bag", str(bag)])
        assert "invalid_arguments" not in r.stdout and "outside the folders" not in r.stdout
        (out / f"{tool}.jsonl").write_text(json.dumps(json.loads(r.stdout)) + "\n", encoding="utf-8")


@pytest.mark.parametrize("gone", [False, True], ids=["bags still there", "bags moved since"])
@pytest.mark.parametrize("kind", ["file", "folder", "damaged"])
def test_no_report_next_to_the_data_names_a_local_path(tmp_path, monkeypatch, kind, gone):
    """Would catch: health.json, qc.json, scan.log or incident.html, saved in the dataset's folder,
    taking every bag's full path to a public page. Only `export --json` summaries were cleaned."""
    home = tmp_path / "home-of-someone"
    work = home / "client é & co" / "day 1"
    work.mkdir(parents=True)
    monkeypatch.setenv("RESURRECTOR_HOME", str(home / ".resurrector"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(home))
    bag = generate_bag(work / "run 1.mcap", BagConfig(duration_sec=2.0))
    other = generate_bag(work / "run2.mcap", BagConfig(duration_sec=0.5))
    if kind == "folder":
        folder = work / "trip"
        folder.mkdir()
        bag.rename(folder / "trip_0.mcap")
        (folder / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: mcap\n"
                                              "  relative_file_paths:\n    - trip_0.mcap\n")
        bag = folder
    out = home / "tables"
    from resurrector.core.bag_frame import BagFrame

    BagFrame(bag).export(topics=["/imu/data"], format="csv", output=str(out))
    if kind == "damaged":
        data = bytearray(bag.read_bytes())
        data[len(data) // 3] ^= 0xFF
        bag.write_bytes(bytes(data))
    _reports(bag, other, out)
    from resurrector.core.publish import _without_paths

    before = {p.name: p.read_bytes() for p in out.iterdir() if p.is_file() and not p.name.startswith((".", "README"))}
    if gone:
        work.rename(home / "elsewhere")

    hub = _FakeHub()
    monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
    result = publish_dataset(out, "me/x")
    # Each on its own too: none leans on what another one says.
    alone = {f"{n}, alone": d for n in before for d in _without_paths(out, [n]).values() or [before[n]]}
    leaks = {n: re.findall(rb".{0,60}(?:home-of-someone|client |day 1).{0,60}", data) for n, data in {**hub.repo, **alone}.items()}
    assert not {n: found[:3] for n, found in leaks.items() if found}
    assert {"health.json", "qc.report", "list.txt", "bag_summary.jsonl", *(["scan.log"] if kind == "damaged" else [])} <= set(result.without_paths)
    if kind != "damaged":
        assert {"info.json", "scores", "quicklook.json", "bench.json", "diff.json", "incident.html", "incident.md", "incident.json",
                "contract.yaml", "check.json", "agent.json"} <= {*before}
        assert json.loads(hub.repo["info.json"])["bag"] in (bag.name, "trip_0.mcap")
        assert b"/imu/data" in hub.repo["info.json"]  # a topic isn't a path
    assert {n: (out / n).read_bytes() for n in before} == before  # the ones on disk stay as they are


@pytest.mark.parametrize("text, sent", [
    ("/imu/data in /srv/x/run.mcap, /tf.", "/imu/data in run.mcap, /tf."),
    ('{"topic": "/imu/data", "path": "/srv/x/run_7"}', '{"topic": "/imu/data", "path": "run_7"}'),
    ('{"/srv/x/a.bag": 1, "/srv/x/a.bag.mcap": 2}', '{"a.bag": 1, "a.bag.mcap": 2}'),
    ("open file:///srv/x/run.mcap", "open file://run.mcap"),
    ("mcap recover '/srv/x/run.db3' -o fixed.mcap", "mcap recover 'run.db3' -o fixed.mcap"),
    ("HOME/notes and HOMEstead and xHOME", "~/notes and HOMEstead and xHOME"),
    ("DATA/b.csv", "./b.csv"),
    ("runs/a.mcap and ../a.mcap and https://example.com/a.mcap", "runs/a.mcap and ../a.mcap and https://example.com/a.mcap"),
    ("caf\udce9 /srv/x/run.mcap", None),
    ("from /srv/x/RUN.MCAP and /srv/x/Old.Bag", "from RUN.MCAP and Old.Bag"),
    ('{"path": "/srv/x/run_7"}', '{"path": "run_7"}'),
])
@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig", "utf-16", "utf-16-be", "utf-32"])
def test_what_counts_as_a_path(tmp_path, monkeypatch, text, sent, encoding):
    if sent is None and encoding != "utf-8":
        pytest.skip("a byte that isn't UTF-8")
    monkeypatch.setenv("HOME", str(tmp_path / "someone"))
    data = tmp_path / "data"
    data.mkdir()
    (data / "t.csv").write_text("a\n/srv/x/run.mcap\n")

    def real(s):
        return s.replace("HOME", str(tmp_path / "someone")).replace("DATA", str(data))

    mark = codecs.BOM_UTF16_BE if encoding == "utf-16-be" else b""  # the others write their own
    (data / "notes").write_bytes(mark + real(text).encode(encoding, "surrogateescape"))
    hub = _FakeHub()
    monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
    publish_dataset(data, "me/x")
    assert hub.repo["t.csv"] == b"a\n/srv/x/run.mcap\n"  # recorded data
    if sent is not None:
        assert hub.repo["notes"] == mark + real(sent).encode(encoding)  # as it was written: PowerShell's > makes UTF-16


class TestTheReadme:
    """publish, and a dry run, wrote the card over a README.md someone had
    written, and the next export deleted it."""

    def _export(self, bag, out, topic="/imu/data", fmt="parquet", **kw):
        from resurrector.core.bag_frame import BagFrame

        return BagFrame(bag).export(topics=[topic], format=fmt, output=str(out), **kw)

    @pytest.mark.parametrize("dry_run", [True, False])
    def test_your_own_is_kept(self, someones_bag, tmp_path, monkeypatch, dry_run):
        from resurrector.cli.main import app

        out = self._export(someones_bag, tmp_path / "out")
        (out / "README.md").write_text("# My dataset\nTwo weeks of notes.\n")
        hub = _FakeHub()
        monkeypatch.setitem(sys.modules, "huggingface_hub", types.SimpleNamespace(HfApi=lambda token=None: hub))
        r = CliRunner().invoke(app, ["publish", str(out), "--repo-id", "me/x", *["--dry-run"] * dry_run],
                               env={"COLUMNS": "300"})
        assert r.exit_code == 1 and "README.md is there already" in r.output and "NOTES.md" in r.output, r.output
        assert (out / "README.md").read_text() == "# My dataset\nTwo weeks of notes.\n" and list(hub.repo) == [".gitattributes"]
        self._export(someones_bag, out)
        assert "Two weeks" in (out / "README.md").read_text()

    def test_a_card_you_edited_is_yours(self, someones_bag, tmp_path):
        """It said "Edit freely", and the next publish took the edits away."""
        out = self._export(someones_bag, tmp_path / "out")
        publish_dataset(out, "me/x", dry_run=True)
        card = (out / "README.md").read_text(encoding="utf-8")
        assert "Edit freely" not in card and "Keep notes of your own in another file" in card
        (out / "README.md").write_text(card + "\nThe gripper was changed on day two.\n", encoding="utf-8")
        for _ in range(2):  # an export in between leaves it alone
            with pytest.raises(PublishError, match="README.md was edited since it was made.*NOTES.md"):
                publish_dataset(out, "me/x", dry_run=True)
            assert "day two" in (out / "README.md").read_text(encoding="utf-8")
            self._export(someones_bag, out)
        (out / "README.md").rename(out / "NOTES.md")
        publish_dataset(out, "me/x", dry_run=True)
        assert "day two" in (out / "NOTES.md").read_text(encoding="utf-8")

    @pytest.mark.parametrize("made_by", ["publish", "dataset export"])
    def test_a_card_without_its_last_line(self, someones_bag, tmp_path, made_by, caplog):
        """The odd comment at the end, taken out by whoever added the notes.
        They went with the next card. One from 0.9.0 never had it, so nothing
        tells whether there are notes in it: it is kept beside the new one."""
        if made_by == "publish":
            out = self._export(someones_bag, tmp_path / "out")
            publish_dataset(out, "me/x", dry_run=True)
            of_090 = "> Published with [RosBag Resurrector](x)\n\n---\n*Card auto-generated. Edit freely — re-publishing overwrites it.*"
        else:
            out = _export_version(tmp_path, someones_bag)
            of_090 = "# ds (v1)\n\n> Generated by [RosBag Resurrector](x)\n\n## Quick Start\n\n```python\nimport h5py\n```\n"
        card = (out / "README.md").read_text(encoding="utf-8")
        (out / "README.md").write_text(card[:card.index("<!-- checksum")] + "Day two.\n", encoding="utf-8")
        with pytest.raises(PublishError, match="was edited since"):
            publish_dataset(out, "me/x", dry_run=True)
        for n, name in enumerate((".resurrector-README-before-0.10.0.md", ".resurrector-README-before-0.10.0-2.md"), 1):
            (out / "README.md").write_text(f"{of_090}\nNote {n}.\n", encoding="utf-8")
            for _ in range(2):
                files = publish_dataset(out, "me/x", dry_run=True).files
            assert (out / name).read_text(encoding="utf-8") == f"{of_090}\nNote {n}.\n" and name not in files
            assert "Note" not in (out / "README.md").read_text(encoding="utf-8")
            kept = [m for m in caplog.messages if "it is kept as" in m]
            assert len(kept) == n and f"it is kept as {name}, which isn't uploaded." in kept[-1]
        self._export(someones_bag, out) if made_by == "publish" else None  # and doesn't stop an export

    def test_an_edited_card_in_a_copy_without_the_listing(self, someones_bag, tmp_path):
        """`cp -r out/* there` leaves hidden files behind."""
        out = _export_version(tmp_path, someones_bag)  # its README is a card too
        (out / ".resurrector-export.json").unlink()
        for _ in range(2):
            card = (out / "README.md").read_text(encoding="utf-8")
            for edited in (card.replace("\n## ", "\n## My ", 1), card + "mine\n"):
                (out / "README.md").write_text(edited, encoding="utf-8")
                with pytest.raises(PublishError, match="was edited since"):
                    publish_dataset(out, "me/x", dry_run=True)
            (out / "README.md").write_text(card, encoding="utf-8")
            publish_dataset(out, "me/x", dry_run=True)

    def test_a_card_in_one_split_goes_with_it(self, someones_bag, tmp_path):
        """`publish out/train`: its card stopped the next export into out."""
        split = lambda train: self._export(someones_bag, tmp_path / "out", split={"train": train, "val": 1 - train},
                                           overwrite=train != 0.5)
        train = split(0.5) / "train"
        publish_dataset(train, "me/x", dry_run=True)
        split(0.5)
        assert os.listdir(train) == ["imu_data.parquet"]
        publish_dataset(train, "me/x", dry_run=True)
        (train / "README.md").write_text("mine", encoding="utf-8")
        split(0.8)
        assert sorted(os.listdir(train)) == ["README.md", "imu_data.parquet"]

    def test_a_card_and_a_dataset_exports_readme_are_replaced(self, someones_bag, tmp_path):
        plain = self._export(someones_bag, tmp_path / "plain")
        for folder in (plain, _export_version(tmp_path, someones_bag)):
            for repo in ("me/first", "me/second"):
                publish_dataset(folder, repo, dry_run=True)
            assert "# second" in (folder / "README.md").read_text(encoding="utf-8")

    def test_the_card_counts_every_export_in_the_folder(self, someones_bag, tmp_path):
        """Topic by topic, and Parquet beside HDF5: the card had the last one's."""
        out = tmp_path / "out"
        self._export(someones_bag, out)
        self._export(someones_bag, out, "/joint_states")
        self._export(someones_bag, out, "/joint_states", "hdf5")
        card = build_dataset_card(out, "me/x")
        assert "| Format | `hdf5`, `parquet` |" in card and "| Topics | 2 |" in card and "| Data files | 3 |" in card
        assert '- config_name: "imu_data"' in card and '- config_name: "joint_states"' in card
        assert "- `/joint_states`: `joint_states.h5`, `joint_states.parquet`" in card
        assert 'load_dataset("me/x", "imu_data")' in card
        assert "That reads the `parquet` files only. For the `hdf5` ones (`joint_states.h5`):" in card
        assert "h5py.File" in card

    def test_a_synced_table_beside_another_format(self, someones_bag, tmp_path):
        """Two of the topics were listed with no file, and nothing said that
        the loading code reads the other table only."""
        from resurrector.core.bag_frame import BagFrame

        out = self._export(someones_bag, tmp_path / "out")
        BagFrame(someones_bag).export(topics=["/imu/data", "/joint_states"], format="csv", output=str(out), sync=True)
        card = build_dataset_card(out, "me/x")
        assert "- `/imu/data`: `synced.csv`, `imu_data.parquet`\n- `/joint_states`: `synced.csv`\n" in card
        assert "For the `csv` ones (`synced.csv`):" in card and "read_csv" in card

    def test_only_what_is_still_there_counts(self, someones_bag, tmp_path):
        out = self._export(someones_bag, tmp_path / "out")
        self._export(someones_bag, out, "/joint_states", "hdf5")
        (out / "imu_data.parquet").unlink()
        card = build_dataset_card(out, "me/x")
        assert "| Format | `hdf5` |" in card and "| Topics | 1 |" in card and "imu_data" not in card

    def test_an_export_that_was_cut_off_is_put_right_first(self, someones_bag, tmp_path):
        """Half of the files were in the hidden folder, and not uploaded."""
        out = self._export(someones_bag, tmp_path / "out")
        hidden = self._cut_off(out, "imu_data.parquet")
        assert sorted(publish_dataset(out, "me/x", dry_run=True).files) == ["README.md", "imu_data.parquet"]
        assert not hidden.exists()

    @staticmethod
    def _cut_off(folder: Path, *names: str) -> Path:
        """An export into ``folder`` that `kill -9` ended when these had left."""
        hidden = folder / f"{hidden_folder._HERE}abc"
        (hidden / "old").mkdir(parents=True)
        (hidden / "moves.json").write_text(json.dumps(
            {"moves": [[n, f"{hidden.name}/old/{n}"] for n in names], "wrote": {}}))
        for n in names:
            (hidden / "old" / n).parent.mkdir(exist_ok=True)
            (folder / n).rename(hidden / "old" / n)
        return hidden

    def test_the_command_puts_it_right_before_it_looks(self, someones_bag, tmp_path):
        """"There is no data in out", or a card without the quality of the
        bags: the config was in the hidden folder too."""
        from resurrector.cli.main import app

        out = _export_version(tmp_path, someones_bag)
        names = [p.name for p in out.iterdir()]
        hidden = self._cut_off(out, *names)
        r = CliRunner().invoke(app, ["publish", str(out), "--repo-id", "me/x", "--dry-run"], env={"COLUMNS": "300"})
        assert r.exit_code == 0 and "QC: 0 error(s)" in r.output, r.output
        assert not hidden.exists() and set(names) <= {p.name for p in out.iterdir()}

    def test_a_folder_that_files_may_be_moving_into_is_not_published(self, someones_bag, tmp_path, monkeypatch):
        """In a container, over the folder of another one that was killed: "3
        file(s) would upload", exit 0, and the fourth in the hidden folder."""
        from resurrector.cli.main import app

        out = self._export(someones_bag, tmp_path / "out")
        self._cut_off(out, "imu_data.parquet").rename(out / ".resurrector-partial-otherabc")
        before = {p: p.read_bytes() for p in out.rglob("*") if p.is_file()}
        monkeypatch.setattr(hidden_folder, "_MOVES_TAKE_SECONDS", 0)
        with pytest.raises(FolderInUseError):
            publish_dataset(out, "me/x", dry_run=True)
        r = CliRunner().invoke(app, ["publish", str(out), "--repo-id", "me/x", "--dry-run"], env={"COLUMNS": "300"})
        assert r.exit_code == 1 and r.output.strip() == (
            f"Can't publish {out} yet: another export was moving its files in, and nothing here tells whether it was "
            f"cut off (10 min from now it counts as that).")
        r = CliRunner().invoke(app, ["export", str(someones_bag), "-t", "/imu/data", "-o", str(out)], env={"COLUMNS": "300"})
        assert r.exit_code == 1 and r.output.strip().endswith(
            f"Can't write to {out}: another export was moving its files in, and nothing here tells whether it was cut "
            f"off (10 min from now it counts as that). Run it again then, or choose another place with -o."), r.output
        assert {p: p.read_bytes() for p in out.rglob("*") if p.is_file()} == before

    def test_the_command_when_that_cannot_be_done(self, someones_bag, tmp_path, monkeypatch):
        from resurrector.cli.main import app

        out = self._export(someones_bag, tmp_path / "out")
        self._cut_off(out, "imu_data.parquet")

        def rename(a, b):
            raise PermissionError(13, "Permission denied", str(a))

        monkeypatch.setattr(os, "rename", rename)
        r = CliRunner().invoke(app, ["publish", str(out), "--repo-id", "me/x", "--dry-run"], env={"COLUMNS": "300"})
        assert r.exit_code == 1 and f"{out / 'imu_data.parquet'} can't be put back: permission denied." in r.output, r.output
        assert not (out / "README.md").exists()

    def test_one_split_of_an_export_that_was_cut_off(self, someones_bag, tmp_path, monkeypatch):
        """The hidden folder is one up. The card was of the half that was
        left, and all of it was uploaded. From inside the folder too."""
        out = self._export(someones_bag, tmp_path / "out", split={"train": 0.8, "val": 0.2})
        self._cut_off(out, "train/imu_data.parquet", "val/imu_data.parquet")
        monkeypatch.chdir(out / "train")
        assert sorted(publish_dataset(".", "me/x", dry_run=True).files) == ["README.md", "imu_data.parquet"]
        assert "imu_data" in (out / "train" / "README.md").read_text(encoding="utf-8")
        monkeypatch.chdir(tmp_path)
        self._export(someones_bag, out, split={"train": 0.8, "val": 0.2})  # and that takes the card for its own
        assert os.listdir(out / "train") == ["imu_data.parquet"]


def test_the_quality_warnings_are_named(tmp_path):
    """The command said "1 warning(s)" and not which."""
    from resurrector.cli.main import app

    bag = generate_bag(tmp_path / "gap.mcap", BagConfig(duration_sec=5, time_gap=True, gap_topic="/imu/data",
                                                        gap_start_sec=2, gap_duration_sec=1.5))
    out = _export_version(tmp_path, bag)
    r = CliRunner().invoke(app, ["publish", str(out), "--repo-id", "me/x", "--dry-run"], env={"COLUMNS": "300"})
    assert r.exit_code == 0 and "QC: 1 error(s), 0 warning(s)" in r.output, r.output
    assert "  error: gap.mcap /imu/data: Gap of 1505.0ms detected" in r.output, r.output


class TestWhichFolder:
    def test_a_folder_of_datasets_is_refused(self, someones_bag, tmp_path, monkeypatch):
        """Would catch: `publish out` accepted for out/ds/1, whose dataset_config.json then
        went up with the bags' local paths."""
        from resurrector.cli.main import app

        out = _export_version(tmp_path, someones_bag)
        _export_version(tmp_path, someones_bag, name="other")
        hub = _FakeHub()
        monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
        for folder, inside in ((tmp_path / "out", ["ds/1", "other/1"]), (out.parent, ["1"])):
            with pytest.raises(NotADatasetError) as ei:
                publish_dataset(folder, "me/x")
            assert ei.value.inside == inside and not (folder / "README.md").exists()
            assert (str(out) if len(inside) == 1 else "ds/1, other/1") in str(ei.value)
        assert hub.calls == []
        r = CliRunner().invoke(app, ["publish", str(tmp_path / "out"), "--repo-id", "me/x", "--dry-run"])
        assert r.exit_code == 1 and "ds/1, other/1" in r.output and "Traceback" not in r.output

    def test_a_dataset_inside_a_dataset_keeps_no_path_either(self, someones_bag, tmp_path, monkeypatch):
        """Would catch: only the top dataset_config.json cleaned. 0.9.0's READMEs had full paths too."""
        from resurrector.core.bag_frame import BagFrame

        out = _export_version(tmp_path, someones_bag)
        top = tmp_path / "out"
        BagFrame(someones_bag).export(topics=["/imu/data"], format="csv", output=str(top))
        (out / "README.md").write_text(f"From {someones_bag}", encoding="utf-8")
        hub = _FakeHub()
        monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
        result = publish_dataset(top, "me/x")
        assert not _with_a_path(hub, tmp_path)
        assert hub.repo["ds/1/README.md"] == b"From run1.mcap"
        assert result.without_paths == ["ds/1/README.md", "ds/1/dataset_config.json"]

    def test_a_windows_path(self, tmp_path, monkeypatch):
        """Would catch: a path left in a file because JSON doubles its backslashes."""
        d = _config_dir(tmp_path, {"description": r"from C:\Users\someone\a.mcap"},
                        bag_refs=[_ref(r"C:\Users\someone\a.mcap")])
        hub = _FakeHub()
        monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
        publish_dataset(d, "me/x")
        assert not [n for n, data in hub.repo.items() if b"someone" in data]
        assert json.loads(hub.repo["dataset_config.json"])["metadata"]["description"] == "from a.mcap"

    def test_no_data(self, tmp_path):
        """Would catch: an empty folder "would upload 1 file", the card it had just been given."""
        for made in ({}, {"README.md": "# x", "manifest.json": "{}", ".DS_Store": "x"}):
            for name, text in made.items():
                (tmp_path / name).write_text(text)
            with pytest.raises(NotADatasetError, match="There is no data in"):
                publish_dataset(tmp_path, "me/x", dry_run=True)
            assert sorted(p.name for p in tmp_path.iterdir()) == sorted(made)

    def test_lerobot_splits_go_to_a_repo_each(self, tmp_path):
        """Would catch: a repo with train/ and val/ in it, which LeRobotDataset can't load."""
        for split in ("train", "val"):
            (tmp_path / split / "meta").mkdir(parents=True)
            (tmp_path / split / "meta" / "info.json").write_text(json.dumps({"codebase_version": "v3.0"}))
            (tmp_path / split / "data.parquet").write_bytes(b"x")
        (tmp_path / "split_manifest.json").write_text("{}")
        (tmp_path / ".resurrector-export.json").write_text(json.dumps({"format": "lerobot", "files": {}}))
        with pytest.raises(NotADatasetError, match="each to a repo of its own") as ei:
            publish_dataset(tmp_path, "me/x", dry_run=True)
        assert ei.value.inside == ["train", "val"]
        assert publish_dataset(tmp_path / "train", "me/x-train", dry_run=True).n_files == 3


class TestPublishingAgain:
    """Would catch: the earlier upload's files still in the repo, so that both versions load as one dataset."""

    @pytest.fixture
    def hub(self, monkeypatch):
        hub = _FakeHub()
        monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
        return hub

    def _folder(self, path: Path, **files: str) -> Path:
        path.mkdir()
        for name, text in files.items():
            (path / f"{name}.csv").write_text(text)
        return path

    def test_only_our_own_files_that_are_gone_are_removed(self, hub, tmp_path):
        first = publish_dataset(self._folder(tmp_path / "v1", imu="1", odom="1", edited="1"), "me/x")
        assert first.removed == first.left == []
        hub.repo |= {"edited.csv": b"by hand", "extra.csv": b"by hand", "notes.md": b"by hand", "i[mu].csv": b"by hand"}
        second = publish_dataset(self._folder(tmp_path / "v2", imu="2"), "me/x")
        assert second.removed == ["odom.csv"] and second.left == ["edited.csv", "extra.csv", "i[mu].csv"]
        assert sorted(hub.repo) == [".gitattributes", ".resurrector-publish.json", "README.md", "edited.csv",
                                    "extra.csv", "i[mu].csv", "imu.csv", "notes.md"]
        assert hub.repo["imu.csv"] == b"2" and hub.repo["edited.csv"] == b"by hand"
        # The third knows the second's files, not only the first's.
        third = publish_dataset(self._folder(tmp_path / "v3", other="3"), "me/x")
        assert third.removed == ["imu.csv"]

    def test_a_name_with_wildcards_removes_only_itself(self, hub, tmp_path):
        publish_dataset(self._folder(tmp_path / "v1", **{"[ab]": "1", "*": "1"}), "me/x")
        hub.repo |= {"a.csv": b"by hand"}
        assert publish_dataset(self._folder(tmp_path / "v2", imu="2"), "me/x").removed == ["*.csv", "[ab].csv"]
        assert "a.csv" in hub.repo and "*.csv" not in hub.repo

    def test_a_repo_from_before_this_record(self, hub, tmp_path):
        """Nothing says whose its files are, so they stay and the command says so."""
        from resurrector.cli.main import app

        hub.repo["old.csv"] = b"1"
        d = self._folder(tmp_path / "v1", imu="1")
        r = CliRunner().invoke(app, ["publish", str(d), "--repo-id", "me/x"], env={"COLUMNS": "300"})
        assert r.exit_code == 0 and "old.csv" in hub.repo
        assert "also holds 1 data file(s) this dataset doesn't have: old.csv" in r.output


def test_the_card_does_not_stop_the_next_export(someones_bag, tmp_path):
    """Would catch: the same version refused after a publish because its README.md "changed"."""
    out = _export_version(tmp_path, someones_bag)
    publish_dataset(out, "me/x", dry_run=True)
    from resurrector.core.dataset import DatasetManager

    mgr = DatasetManager(tmp_path / "ds.db")
    try:
        mgr.export_version("ds", "1", tmp_path / "out")
        assert "Quick Start" in (out / "README.md").read_text(encoding="utf-8")
        (out / "README.md").write_text("mine", encoding="utf-8")
        with pytest.raises(FileExistsError):
            mgr.export_version("ds", "1", tmp_path / "out")
    finally:
        mgr.close()


def test_plain_export_card_says_what_it_holds(tmp_path):
    """Would catch: "Format unknown, 0 source bags, 0 topics" for a folder
    `resurrector export` made, and load_dataset over topics that don't share
    columns."""
    from resurrector.core.bag_frame import BagFrame

    bag = generate_bag(tmp_path / "run1.mcap", BagConfig(duration_sec=0.5))
    out = BagFrame(bag).export(topics=["/imu/data", "/joint_states"], format="parquet", output=str(tmp_path / "out"))
    card = build_dataset_card(out, "me/x")
    assert "| Format | `parquet` |" in card and "| Source bags | 1 |" in card and "| Topics | 2 |" in card
    assert '- config_name: "imu_data"' in card and '- config_name: "joint_states"' in card
    assert 'load_dataset("me/x", "imu_data")' in card


def test_no_token_and_no_access_say_what_to_do(dataset_dir, monkeypatch):
    """Would catch: a traceback from huggingface_hub, or a wrong-repo message
    for a missing token."""
    from resurrector.core.exceptions import PublishError

    for status, token, says in ((401, None, "There is no Hugging Face token"), (401, "hf_x", "didn't accept your token"),
                                (403, "hf_x", "can't write to me/x")):
        hub = _FakeHub()

        def refuse(self, status=status, **kw):
            e = RuntimeError("raw text from the Hub")
            e.response = types.SimpleNamespace(status_code=status)
            raise e

        hub.module.HfApi.create_repo = refuse
        monkeypatch.setitem(sys.modules, "huggingface_hub", hub.module)
        with pytest.raises(PublishError, match=says):
            publish_dataset(dataset_dir, "me/x", token=token)


# Outside cp1252 (Windows' usual locale encoding) and ASCII.
_NON_ASCII = "Pick the red cube → 拾取红色方块"

# ascii(), not repr(): the prelude goes on the child's command line, and a
# C-locale Linux Python decodes argv as ASCII, so non-ASCII source there
# fails with "Unable to decode the command from the command line" before
# the test runs. (macOS always decodes argv as UTF-8, which hid this.)
_ASCII_LOCALE_PRELUDE = f"""
import locale, sys
TEXT = {ascii(_NON_ASCII)}
try:
    TEXT.encode(locale.getpreferredencoding(False))
except UnicodeEncodeError:
    pass
else:
    sys.exit(3)  # this locale can encode TEXT, so the run proves nothing
"""


def _run_in_ascii_locale(body: str, *args: str) -> None:
    """Run ``body`` in a Python whose locale encoding can't encode
    ``_NON_ASCII`` (C locale, UTF-8 mode off), like a Windows cp1252 box."""
    import os
    import subprocess

    import resurrector

    root = str(Path(resurrector.__file__).resolve().parent.parent)
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("LC_", "LANG", "PYTHONUTF8", "PYTHONIOENCODING"))}
    env.update(LC_ALL="C", LANG="C", PYTHONUTF8="0",
               PYTHONPATH=os.pathsep.join(filter(None, [root, env.get("PYTHONPATH")])))
    proc = subprocess.run(
        [sys.executable, "-X", "utf8=0", "-c", _ASCII_LOCALE_PRELUDE + body, *args],
        env=env, capture_output=True, text=True, errors="replace", timeout=120,
    )
    if proc.returncode == 3:
        pytest.skip("the C locale here can encode the test text; nothing to prove")
    assert proc.returncode == 0, proc.stderr


class TestCardEncoding:
    """Would catch: README.md written (and dataset_config.json read) in the
    locale encoding. User-written descriptions reach the card, so a
    non-cp1252 character crashed publishing on Windows."""

    def test_card_with_non_ascii_description_writes_utf8(self, tmp_path):
        (tmp_path / "imu.csv").write_text("timestamp_ns")
        _run_in_ascii_locale(
            "from resurrector.core.publish import publish_dataset\n"
            "publish_dataset(sys.argv[1], 'me/x', dry_run=True, extra_description=TEXT)\n",
            str(tmp_path),
        )
        assert _NON_ASCII in (tmp_path / "README.md").read_text(encoding="utf-8")

    def test_utf8_dataset_config_description_reaches_card(self, tmp_path):
        """A hand-written dataset_config.json is UTF-8 (JSON's encoding),
        not escaped ASCII like DatasetManager writes."""
        (tmp_path / "dataset_config.json").write_text(json.dumps({
            "config": {"export_format": "parquet", "topics": ["/imu/data"],
                       "bag_refs": [_ref("/data/a.mcap")]},
            "metadata": {"description": _NON_ASCII},
        }, ensure_ascii=False), encoding="utf-8")
        (tmp_path / "imu.parquet").write_bytes(b"x")
        _run_in_ascii_locale(
            "from resurrector.core.publish import publish_dataset\n"
            "publish_dataset(sys.argv[1], 'me/x', dry_run=True)\n",
            str(tmp_path),
        )
        card = (tmp_path / "README.md").read_text(encoding="utf-8")
        assert _NON_ASCII in card
        assert "| Format | `parquet` |" in card

    def test_dataset_readme_with_non_ascii_description(self, tmp_path):
        """Guard for the dataset README writer, which already forces UTF-8."""
        _run_in_ascii_locale(
            "from pathlib import Path\n"
            "from resurrector.core.dataset_readme import generate_dataset_readme\n"
            "generate_dataset_readme(Path(sys.argv[1]), 'x', '1.0',\n"
            "    {'export_format': 'parquet', 'bag_refs': []},\n"
            "    {'description': TEXT}, {})\n",
            str(tmp_path),
        )
        assert _NON_ASCII in (tmp_path / "README.md").read_text(encoding="utf-8")
