"""Tests for the Dataset layer."""

import json
import os
import shutil
import tempfile
from contextlib import closing
from pathlib import Path

import numpy as np
import pytest

from tests.fixtures.generate_test_bags import generate_bag, BagConfig
from resurrector.core.dataset import (
    DatasetManager, BagRef, SyncConfig, DatasetMetadata,
)
from resurrector.core.exceptions import EmptyExportError
from resurrector.core.export import EXPORT_FORMATS
from resurrector.core.output_folder import read_listing


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def healthy_bag(tmp_dir):
    return generate_bag(tmp_dir / "healthy.mcap", BagConfig(duration_sec=2.0))


@pytest.fixture
def mgr(tmp_dir):
    m = DatasetManager(tmp_dir / "test.db")
    yield m
    m.close()


def _edit_config(mgr, change) -> None:
    """Rewrite each version's stored config, as an older release would have it."""
    for vid, text in mgr.conn.execute("SELECT id, config_json FROM dataset_versions").fetchall():
        config = json.loads(text)
        change(config)
        mgr.conn.execute("UPDATE dataset_versions SET config_json = ? WHERE id = ?", [json.dumps(config), vid])


def _forget_fingerprints(mgr) -> None:
    def forget(config):
        for ref in config["bag_refs"]:
            for key in ("size", "fingerprint", "mtime_ns"):
                ref.pop(key)
    _edit_config(mgr, forget)


class TestDatasetManager:
    def test_create_dataset(self, mgr):
        did = mgr.create("test-dataset", description="A test dataset")
        assert did > 0

    def test_create_duplicate_fails(self, mgr):
        mgr.create("test-dataset")
        with pytest.raises(Exception):
            mgr.create("test-dataset")

    def test_list_datasets(self, mgr):
        mgr.create("ds1")
        mgr.create("ds2")
        datasets = mgr.list_datasets()
        assert len(datasets) == 2
        names = {ds["name"] for ds in datasets}
        assert names == {"ds1", "ds2"}

    def test_get_dataset(self, mgr):
        mgr.create("myds", description="hello")
        ds = mgr.get_dataset("myds")
        assert ds is not None
        assert ds["name"] == "myds"
        assert ds["description"] == "hello"

    def test_get_nonexistent(self, mgr):
        assert mgr.get_dataset("nope") is None

    def test_delete_dataset(self, mgr):
        mgr.create("to-delete")
        assert mgr.delete_dataset("to-delete") is True
        assert mgr.get_dataset("to-delete") is None

    def test_delete_nonexistent(self, mgr):
        assert mgr.delete_dataset("nope") is False

    def test_create_version(self, mgr, healthy_bag):
        mgr.create("myds")
        vid = mgr.create_version(
            dataset_name="myds",
            version="1.0",
            bag_refs=[BagRef(path=str(healthy_bag))],
            topics=["/imu/data"],
            export_format="parquet",
        )
        assert vid > 0

        ds = mgr.get_dataset("myds")
        assert len(ds["versions"]) == 1
        assert ds["versions"][0]["version"] == "1.0"

    @pytest.mark.parametrize("sync", [None, SyncConfig()])
    def test_a_path_object_with_one_topic(self, mgr, healthy_bag, tmp_dir, sync):
        """The note about syncing a single topic looks the path up by name."""
        mgr.create("ds")
        mgr.create_version("ds", "v1", [BagRef(healthy_bag)], topics=["/imu/data"], sync_config=sync)
        assert mgr.list_datasets()[0]["versions"][0]["bags"] == [str(healthy_bag)]
        assert (mgr.export_version("ds", "v1", tmp_dir) / "imu_data.parquet").is_file()

    def test_two_slices_of_one_recording_have_to_select_the_same_lerobot_topics(self, mgr, healthy_bag):
        mgr.create("ds")
        refs = [BagRef(healthy_bag, topics=["/imu/data"], end_time=1),
                BagRef(healthy_bag, topics=["/joint_states"], start_time=1)]
        with pytest.raises(ValueError, match=r"different topics .*?/imu/data.*?/joint_states"):
            mgr.create_version("ds", "v1", refs, export_format="lerobot")
        assert mgr.get_dataset("ds")["versions"] == []

    def test_a_list_of_versions_says_what_each_holds(self, mgr, healthy_bag):
        # Would catch: versions told apart by name and format only.
        mgr.create("myds")
        bag = str(healthy_bag)
        mgr.create_version("myds", "all", [BagRef(path=bag)])
        mgr.create_version("myds", "per-bag", [BagRef(path=bag, topics=["/joint_states"]), BagRef(path=bag)],
                           topics=["/imu/data"], sync_config=SyncConfig("nearest", 25.0), downsample_hz=50)
        mgr.create_version("myds", "synced", [BagRef(path=bag, topics=["/joint_states"]), BagRef(path=bag)],
                           topics=["/imu/data", "/joint_states"], sync_config=SyncConfig("nearest", 25.0))
        held = {v["version"]: (v["bags"], v["topics"], v["sync"] and v["sync"]["method"], v["downsample_hz"])
                for v in mgr.list_datasets()[0]["versions"]}
        two = ["/imu/data", "/joint_states"]
        assert held == {"all": ([bag], None, None, None),
                        "per-bag": ([bag, bag], two, None, 50),   # one topic of each bag: nothing to align
                        "synced": ([bag, bag], two, "nearest", None)}

    def test_create_version_nonexistent_dataset(self, mgr, healthy_bag):
        with pytest.raises(KeyError):
            mgr.create_version(
                dataset_name="nonexistent",
                version="1.0",
                bag_refs=[BagRef(path=str(healthy_bag))],
            )

    def test_create_version_with_sync(self, mgr, healthy_bag):
        mgr.create("synced-ds")
        vid = mgr.create_version(
            dataset_name="synced-ds",
            version="1.0",
            bag_refs=[BagRef(path=str(healthy_bag))],
            topics=["/imu/data", "/joint_states"],
            sync_config=SyncConfig(method="nearest", tolerance_ms=25.0),
            export_format="parquet",
        )
        assert vid > 0

    def test_create_version_with_metadata(self, mgr, healthy_bag):
        mgr.create("meta-ds")
        vid = mgr.create_version(
            dataset_name="meta-ds",
            version="1.0",
            bag_refs=[BagRef(path=str(healthy_bag))],
            metadata=DatasetMetadata(
                description="Training data for pick and place",
                license="MIT",
                robot_type="6-DOF arm",
                task="pick_and_place",
                tags=["manipulation", "training"],
            ),
        )
        assert vid > 0

    def test_export_version(self, mgr, healthy_bag, tmp_dir):
        mgr.create("export-ds")
        mgr.create_version(
            dataset_name="export-ds",
            version="1.0",
            bag_refs=[BagRef(path=str(healthy_bag))],
            topics=["/imu/data"],
            export_format="parquet",
        )
        output = mgr.export_version("export-ds", "1.0", str(tmp_dir / "output"))
        assert output.exists()
        assert (output / "manifest.json").exists()
        assert (output / "dataset_config.json").exists()
        assert (output / "README.md").exists()
        # Should have a parquet file
        parquet_files = list(output.glob("*.parquet"))
        assert len(parquet_files) > 0

    def test_export_nonexistent_dataset(self, mgr):
        with pytest.raises(KeyError):
            mgr.export_version("nope", "1.0")

    def test_export_nonexistent_version(self, mgr):
        mgr.create("exists")
        with pytest.raises(KeyError):
            mgr.export_version("exists", "99.0")

    def test_multiple_versions(self, mgr, healthy_bag):
        mgr.create("multi")
        mgr.create_version("multi", "1.0", [BagRef(path=str(healthy_bag))])
        mgr.create_version("multi", "2.0", [BagRef(path=str(healthy_bag))])
        ds = mgr.get_dataset("multi")
        assert len(ds["versions"]) == 2


class TestMultiBagExport:
    """Would catch: every bag of a version exporting into one directory
    under the same file names, so only the last bag's data survived (a
    two-bag version kept 400 of 600 IMU rows)."""

    @pytest.fixture
    def two_bags(self, tmp_dir):
        a = generate_bag(tmp_dir / "run.mcap", BagConfig(duration_sec=1.0))
        (tmp_dir / "other").mkdir()
        b = generate_bag(tmp_dir / "other" / "run.mcap", BagConfig(duration_sec=2.0))
        return a, b

    def test_a_recording_folder_keeps_its_whole_name(self):
        """Would catch: 000_run_12 for the recording folder run_12.30."""
        from resurrector.core.dataset import bag_folder_names
        assert bag_folder_names([{"path": "/d/run_12.30"}, {"path": "/d/run_12.mcap"}]) == ["000_run_12.30", "001_run_12"]

    def test_each_bag_gets_its_own_folder(self, mgr, two_bags, tmp_dir):
        import polars as pl
        from resurrector.core.bag_frame import BagFrame

        a, b = two_bags
        mgr.create("mb")
        mgr.create_version("mb", "1.0", [BagRef(path=str(a)), BagRef(path=str(b))],
                           topics=["/imu/data"])
        out = mgr.export_version("mb", "1.0", str(tmp_dir / "ds"))
        # Same file name in both bags: the index keeps them apart.
        for folder, bag in (("000_run", a), ("001_run", b)):
            rows = pl.read_parquet(out / folder / "imu_data.parquet").height
            assert rows == BagFrame(bag)["/imu/data"].message_count
        assert not (out / "imu_data.parquet").exists()
        readme = (out / "README.md").read_text()
        assert "- `000_run/`: `run.mcap`" in readme and "- `001_run/`: `run.mcap`" in readme
        assert str(tmp_dir) not in readme
        import json
        manifest = json.loads((out / "manifest.json").read_text())
        assert "000_run/imu_data.parquet" in manifest and "001_run/imu_data.parquet" in manifest

    def test_single_bag_keeps_the_flat_layout(self, mgr, healthy_bag, tmp_dir):
        mgr.create("one")
        mgr.create_version("one", "1.0", [BagRef(path=str(healthy_bag))], topics=["/imu/data"])
        out = mgr.export_version("one", "1.0", str(tmp_dir / "ds"))
        assert (out / "imu_data.parquet").exists()

    def test_a_bag_with_no_messages_is_skipped(self, mgr, two_bags, tmp_dir, caplog):
        a, b = two_bags
        mgr.create("mb")
        # The first bag's own topic filter is /tf, which has no messages in
        # the synthetic bags; the second bag exports /imu/data.
        mgr.create_version("mb", "1.0", [BagRef(path=str(a), topics=["/tf"]), BagRef(path=str(b))],
                           topics=["/imu/data"])
        out = mgr.export_version("mb", "1.0", str(tmp_dir / "ds"))
        assert not (out / "000_run").exists()
        assert (out / "001_run" / "imu_data.parquet").exists()
        assert "Skipping that bag" in caplog.text
        # The README doesn't point at a folder that wasn't written.
        readme = (out / "README.md").read_text()
        assert "- `run.mcap` (no messages to export, so no `000_run/` folder)" in readme
        # Both bags are called run.mcap, so the folder says which one.
        assert read_listing(out)["skipped_topics"] == [
            {"topic": "/tf", "reason": "no messages", "bag": f"{a.parent.name}/run.mcap"}]

    def test_synced_bag_with_an_empty_slice_is_skipped(self, mgr, two_bags, tmp_dir):
        """Would catch: a synced version writing a header-only
        synced.parquet for a bag whose slice holds no messages."""
        a, b = two_bags
        mgr.create("mb")
        mgr.create_version("mb", "1.0",
                           [BagRef(path=str(a), start_time="5s", end_time="6s"), BagRef(path=str(b))],
                           topics=["/imu/data", "/joint_states"], sync_config=SyncConfig(method="nearest"))
        out = mgr.export_version("mb", "1.0", str(tmp_dir / "ds"))
        assert not (out / "000_run").exists()
        assert (out / "001_run" / "synced.parquet").exists()

    def test_unknown_topic_in_a_later_bag_writes_nothing(self, mgr, two_bags, tmp_dir):
        """Would catch: the first bag's files written before the second
        bag's missing topic failed the export. Versions made before topics
        were checked can still hold one."""
        from resurrector.core.exceptions import TopicNotFoundError

        a, b = two_bags
        mgr.create("mb")
        mgr.create_version("mb", "1.0", [BagRef(path=str(a)), BagRef(path=str(b), topics=["/joint_states"])],
                           topics=["/imu/data"])
        _edit_config(mgr, lambda c: c["bag_refs"][1].update(topics=["/nope"]))
        with pytest.raises(TopicNotFoundError, match="'/nope'"):
            mgr.export_version("mb", "1.0", str(tmp_dir / "ds"))
        assert not (tmp_dir / "ds").exists()

    def test_flat_files_from_an_older_export_stay_out_of_the_manifest(self, mgr, two_bags, tmp_dir, caplog):
        """0.8.6 exported every bag of a version flat, so a re-export finds
        that imu_data.parquet (the last bag's rows only) beside the new
        per-bag folders. Would catch: it landing in manifest.json and in
        the README's loading snippet."""
        import json

        a, b = two_bags
        mgr.create("mb")
        mgr.create_version("mb", "1.0", [BagRef(path=str(a)), BagRef(path=str(b))], topics=["/imu/data"])
        version_dir = tmp_dir / "ds" / "mb" / "1.0"
        version_dir.mkdir(parents=True)
        (version_dir / "imu_data.parquet").write_text("left from 0.8.6")
        out = mgr.export_version("mb", "1.0", str(tmp_dir / "ds"))
        manifest = json.loads((out / "manifest.json").read_text())
        assert sorted(manifest) == ["000_run/imu_data.parquet", "001_run/imu_data.parquet"]
        assert "also holds data this export didn't write: imu_data.parquet" in caplog.text
        assert (version_dir / "imu_data.parquet").read_text() == "left from 0.8.6"


class TestFailedExportCleanup:
    """Would catch: a failed export leaving an empty <output>/<dataset>
    folder behind (the version folder was removed, its parent wasn't)."""

    def _version_of_an_empty_topic(self, mgr, healthy_bag):
        """As versions of before 0.10.0 can be: a new one is refused."""
        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], topics=["/imu/data"])
        mgr.conn.execute("UPDATE dataset_versions SET config_json = replace(config_json, '/imu/data', '/tf')")

    def test_failure_removes_only_folders_it_created(self, mgr, healthy_bag, tmp_dir):
        self._version_of_an_empty_topic(mgr, healthy_bag)
        root = tmp_dir / "exports"
        with pytest.raises(EmptyExportError):
            mgr.export_version("ds", "1.0", str(root / "nested"))
        assert not root.exists()

    def test_existing_version_folder_is_kept(self, mgr, healthy_bag, tmp_dir):
        self._version_of_an_empty_topic(mgr, healthy_bag)
        version_dir = tmp_dir / "exports" / "ds" / "1.0"
        version_dir.mkdir(parents=True)
        (version_dir / "earlier.parquet").write_text("from an earlier export")
        with pytest.raises(EmptyExportError):
            mgr.export_version("ds", "1.0", str(tmp_dir / "exports"))
        assert (version_dir / "earlier.parquet").read_text() == "from an earlier export"

    @pytest.fixture
    def failing_lerobot(self, monkeypatch):
        """A LeRobot writer whose create() makes the root (as LeRobot's
        does) and whose first add_frame() fails."""
        from resurrector.core import export as export_module
        from resurrector.core import lerobot_export

        class _Dataset:
            def add_frame(self, frame):
                raise RuntimeError("encoder died")

            def finalize(self):
                pass

        class _LeRobotDataset:
            @staticmethod
            def create(root, **_kw):
                (root / "meta").mkdir(parents=True)
                return _Dataset()

        monkeypatch.setattr(lerobot_export, "import_lerobot_dataset", lambda: _LeRobotDataset)
        monkeypatch.setattr(export_module, "require_export_dependencies", lambda f: None)

    def test_failed_lerobot_export_leaves_no_empty_dataset_folder(self, mgr, healthy_bag, tmp_dir, failing_lerobot):
        """Would catch: <output>/<dataset> left behind after LeRobot
        removed the version folder (the cleanup stopped at the missing
        leaf instead of walking up)."""
        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], topics=["/imu/data"],
                           export_format="lerobot")
        with pytest.raises(RuntimeError, match="encoder died"):
            mgr.export_version("ds", "1.0", str(tmp_dir / "exports"))
        assert not (tmp_dir / "exports").exists()

    def test_failed_lerobot_export_keeps_an_existing_version_folder(self, mgr, healthy_bag, tmp_dir, failing_lerobot):
        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], topics=["/imu/data"],
                           export_format="lerobot")
        version_dir = tmp_dir / "exports" / "ds" / "1.0"
        version_dir.mkdir(parents=True)
        with pytest.raises(RuntimeError):
            mgr.export_version("ds", "1.0", str(tmp_dir / "exports"))
        assert version_dir.is_dir() and not any(version_dir.iterdir())

    def test_failed_bag_lerobot_export_removes_created_parents(self, healthy_bag, tmp_dir, failing_lerobot):
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.export import Exporter

        with pytest.raises(RuntimeError):
            Exporter().export(bag_frame=BagFrame(healthy_bag), topics=["/imu/data"],
                              format="lerobot", output_dir=str(tmp_dir / "n1" / "n2"))
        assert not (tmp_dir / "n1").exists()

    def test_unknown_topic_names_the_bag(self, mgr, healthy_bag, tmp_dir):
        """Would catch: a typo stored in the version and found only at export."""
        from resurrector.core.exceptions import InvalidDatasetVersionError

        mgr.create("ds")
        with pytest.raises(InvalidDatasetVersionError, match=f"{healthy_bag.name} has no /nope"):
            mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], topics=["/nope"])
        assert mgr.get_dataset("ds")["versions"] == []


class TestDefaultIndex:
    """Would catch: datasets written to ~/.resurrector/index.db while `scan` (BagIndex) follows
    RESURRECTOR_HOME or RESURRECTOR_DB_PATH, leaving two indexes that each miss half the data."""

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        for var in ("RESURRECTOR_HOME", "RESURRECTOR_DB_PATH"):
            monkeypatch.delenv(var, raising=False)

    def test_datasets_and_bags_share_the_index(self, tmp_path, monkeypatch):
        from resurrector.ingest.indexer import BagIndex

        monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
        mgr = DatasetManager()
        idx = BagIndex()
        try:
            assert mgr.db_path == idx.db_path == tmp_path / "state" / "index.db"
        finally:
            idx.close()
            mgr.close()

    def test_bags_join_an_index_a_dataset_made(self, tmp_path):
        # Would catch: "Cannot CHECKPOINT: there are other write transactions active" from
        # BagIndex() after any dataset lookup, which leaves its read open.
        from resurrector.ingest.indexer import BagIndex

        mgr = DatasetManager(tmp_path / "index.db")
        mgr.create("first")
        mgr.conn.execute("SELECT id FROM datasets").fetchone()
        idx = BagIndex(tmp_path / "index.db")
        idx.close()
        mgr.close()
        idx = BagIndex(tmp_path / "index.db", read_only=True)
        assert idx.count() == 0
        idx.close()

    def test_db_path_override_wins(self, tmp_path, monkeypatch):
        monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "custom" / "idx.db"))
        mgr = DatasetManager()
        try:
            assert mgr.db_path == tmp_path / "custom" / "idx.db"
        finally:
            mgr.close()


class TestVersionValidation:
    """create / create_version refuse what used to be stored and fail later:
    a used dataset name or version (duckdb ConstraintException), an unknown
    dataset (KeyError whose str() was quoted), and bags, formats or sync
    methods that only failed at export_version."""

    def test_duplicate_dataset(self, mgr):
        from resurrector.core.dataset import DatasetExistsError

        mgr.create("ds")
        with pytest.raises(DatasetExistsError) as exc:
            mgr.create("ds")
        assert isinstance(exc.value, ValueError)
        assert str(exc.value) == "Dataset 'ds' already exists"
        assert len(mgr.list_datasets()) == 1

    def test_unknown_dataset_is_a_key_error_with_a_plain_message(self, mgr, healthy_bag):
        from resurrector.core.dataset import DatasetNotFoundError

        with pytest.raises(DatasetNotFoundError) as exc:
            mgr.create_version("nosuch", "1.0", [BagRef(path=str(healthy_bag))])
        assert isinstance(exc.value, KeyError)
        assert str(exc.value) == "Dataset 'nosuch' not found"

    def test_duplicate_version(self, mgr, healthy_bag):
        from resurrector.core.dataset import DatasetExistsError

        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], export_format="csv")
        with pytest.raises(DatasetExistsError, match="already has version '1.0'"):
            mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))])
        versions = mgr.get_dataset("ds")["versions"]
        assert [(v["version"], v["export_format"]) for v in versions] == [("1.0", "csv")]

    @pytest.mark.parametrize(("kwargs", "text"), [
        ({"bag": "missing.mcap"}, "Bag not found:"),
        ({"export_format": "bogus"}, "Unknown export format 'bogus'"),
        ({"sync_config": SyncConfig(method="bogus")}, "Unknown sync method 'bogus'"),
        # None meant "fine" inside the check, so a null format or method
        # (a dashboard POST can send one) was stored and failed at export.
        ({"export_format": None}, "Unknown export format 'None'"),
        ({"sync_config": SyncConfig(method=None)}, "Unknown sync method 'None'"),
    ], ids=["missing-bag", "format", "sync", "none-format", "none-sync"])
    def test_invalid_settings_are_refused(self, mgr, healthy_bag, tmp_dir, kwargs, text):
        from resurrector.core.dataset import InvalidDatasetVersionError

        mgr.create("ds")
        kwargs = dict(kwargs)
        bags = [BagRef(path=str(healthy_bag))]
        if "bag" in kwargs:
            bags.append(BagRef(path=str(tmp_dir / kwargs.pop("bag"))))
        with pytest.raises(InvalidDatasetVersionError, match=text) as exc:
            mgr.create_version("ds", "1.0", bags, **kwargs)
        assert isinstance(exc.value, ValueError)
        assert mgr.get_dataset("ds")["versions"] == []

    @pytest.mark.parametrize("body, why", [
        ({"metadata": {"tags": "arm"}}, "tags must be a list of texts, not 'arm'"),
        ({"metadata": {"tags": 5}}, "tags must be a list of texts, not 5"),
        ({"metadata": {"tags": ["arm", 5]}}, "tags must be a list of texts"),
        ({"metadata": {"license": 5}}, "license must be text, not 5"),
        ({"metadata": {"task": ["pick"]}}, "task must be text"),
        ({"topics": "/imu/data"}, "topics must be a list"),
        ({"action_topics": "/imu/data"}, "topics must be a list"),
        ({"bag_refs": [{"topics": "/imu/data"}]}, "topics must be a list"),
        ({"bag_refs": []}, "has no bags"),
        ({"sync_config": {"anchor": "/tf"}, "topics": ["/imu/data", "/joint_states"]}, "syncs to /tf, which isn't one"),
    ], ids=lambda v: str(v)[:50] if isinstance(v, dict) else "")
    @pytest.mark.parametrize("site", ["python", "dashboard"])
    def test_what_no_export_can_use_is_refused(self, healthy_bag, tmp_dir, monkeypatch, site, body, why):
        """Would catch: one tag stored as its letters, or a version stored whose every export fails."""
        body = {"bag_refs": [{}], **body}
        body["bag_refs"] = [{"path": str(healthy_bag), **ref} for ref in body["bag_refs"]]
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_dir / "index.db"))
        mgr = DatasetManager()
        mgr.create("ds")
        if site == "python":
            args = {**body, "bag_refs": [BagRef(**ref) for ref in body["bag_refs"]]}
            for key, kind in (("metadata", DatasetMetadata), ("sync_config", SyncConfig)):
                if key in args:
                    args[key] = kind(**args[key])
            with pytest.raises((TypeError, ValueError)) as e:
                mgr.create_version("ds", "1", **args)
            said = str(e.value)
        else:
            from fastapi.testclient import TestClient

            from resurrector.dashboard.api import app

            mgr.close()
            r = TestClient(app).post("/api/datasets/ds/versions", json={"version": "1", **body})
            assert r.status_code == 400, r.text
            said = r.json()["detail"]
            mgr = DatasetManager()
        assert why in said
        assert mgr.get_dataset("ds")["versions"] == []
        mgr.close()

    def test_a_field_that_is_null_is_one_not_given(self, mgr, healthy_bag, tmp_dir):
        mgr.create("ds")
        mgr.create_version("ds", "1", [BagRef(path=str(healthy_bag))], topics=["/imu/data"],
                           metadata=DatasetMetadata(license=None, tags=None, task=None))
        assert "None" not in (mgr.export_version("ds", "1", tmp_dir) / "README.md").read_text(encoding="utf-8")

    @pytest.mark.parametrize("fmt", ["parquet", "rlds"])
    def test_what_older_versions_hold_still_exports(self, mgr, healthy_bag, tmp_dir, monkeypatch, fmt):
        """Would catch: tags of `a, r, m`, and a crash for a number, in a version made before they were checked."""
        import sys

        from resurrector.core.publish import build_dataset_card
        from tests.fixtures.rlds import fake_tensorflow

        monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
        mgr.create("ds")
        for tags in ("arm", 5):
            version = f"v{tags}"
            mgr.create_version("ds", version, [BagRef(path=str(healthy_bag))], topics=["/imu/data"], export_format=fmt)
            mgr.conn.execute("UPDATE dataset_versions SET metadata_json = ? WHERE version = ?", [
                json.dumps({"tags": tags, "task": 7, "description": 8, "citation": 9, "license": 10}), version])
            out = mgr.export_version("ds", version, tmp_dir)
            assert f"| Tags | {tags} |" in (out / "README.md").read_text(encoding="utf-8")
            assert "- arm" in build_dataset_card(out, "me/ds") or tags == 5
        _edit_config(mgr, lambda c: c.update(bag_refs=[]))
        with pytest.raises(ValueError, match="has no bags"):
            mgr.export_version("ds", version, tmp_dir / "none")
        assert not (tmp_dir / "none").exists()

    def test_choices_come_from_the_exporter_and_sync_engine(self, mgr, healthy_bag):
        from resurrector.core.dataset import InvalidDatasetVersionError
        from resurrector.core.sync import SYNC_METHODS

        mgr.create("ds")
        with pytest.raises(InvalidDatasetVersionError) as exc:
            mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))],
                               export_format="bogus", sync_config=SyncConfig(method="bogus"))
        for choice in (*EXPORT_FORMATS, *SYNC_METHODS):
            assert choice in str(exc.value)

    def test_dataset_errors_live_in_core_exceptions(self):
        """Would catch: the dataset errors defined in core/dataset.py, apart
        from every other typed error (CLAUDE.md), or moved without the
        re-export that keeps ``from resurrector.core.dataset import ...``
        (the CLI's import) working."""
        from resurrector.core import dataset, exceptions

        for name in ("DatasetNotFoundError", "DatasetExistsError",
                     "InvalidDatasetVersionError", "UnreadableBagError"):
            cls = getattr(exceptions, name)
            assert getattr(dataset, name) is cls
            assert cls.__module__ == "resurrector.core.exceptions"
            assert issubclass(cls, exceptions.ResurrectorError)

    @pytest.mark.parametrize("fmt", EXPORT_FORMATS)
    def test_every_export_format_is_accepted(self, mgr, healthy_bag, fmt):
        # Control: dataset export hands the format to Exporter.export,
        # which takes every one of these.
        mgr.create("ds")
        assert mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], export_format=fmt) > 0


class TestUnreadableBag:
    """A bag that isn't an MCAP file is refused when the version is made. One
    in a version from before that check fails at export, naming the bag."""

    @pytest.fixture
    def junk_version(self, mgr, healthy_bag, tmp_dir):
        junk = tmp_dir / "junk.mcap"
        shutil.copy(healthy_bag, junk)
        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag)), BagRef(path=str(junk))])
        _forget_fingerprints(mgr)
        junk.write_text("junk")
        return junk

    def test_refused_when_the_version_is_made(self, mgr, healthy_bag, tmp_dir):
        """Would catch: a version stored that can never be exported."""
        from resurrector.core.dataset import UnreadableBagError

        junk = tmp_dir / "junk.mcap"
        junk.write_text("junk")
        mgr.create("ds")
        with pytest.raises(UnreadableBagError, match="junk.mcap: it isn't an MCAP file"):
            mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag)), BagRef(path=str(junk))])
        assert mgr.get_dataset("ds")["versions"] == []

    def test_export_names_the_bag(self, mgr, junk_version, tmp_dir):
        from resurrector.core.dataset import UnreadableBagError

        with pytest.raises(UnreadableBagError) as exc:
            mgr.export_version("ds", "1.0", str(tmp_dir / "out"))
        assert isinstance(exc.value, ValueError)
        assert exc.value.path == str(junk_version)
        assert str(exc.value) == f"Can't read {junk_version}: it isn't an MCAP file"
        # Raised before the healthy bag was written.
        assert not (tmp_dir / "out").exists()


class TestSyncSettingsApply:
    """A version records its sync tolerance and anchor and its README card prints them; the
    export used to ignore both."""

    @pytest.fixture
    def bag(self, tmp_dir):
        """/a: 100 messages at 100 Hz. /b: the first 20 of them."""
        from tests.test_agent_tools import write_two_joint_topics
        return write_two_joint_topics(tmp_dir / "two.mcap", 100, 0, second_rows=20)

    def _export(self, mgr, tmp_dir, bag, sync, version="1.0"):
        import polars as pl
        if mgr.get_dataset("ds") is None:
            mgr.create("ds")
        mgr.create_version("ds", version, [BagRef(path=str(bag))], topics=["/a", "/b"], sync_config=sync)
        out = mgr.export_version("ds", version, str(tmp_dir / "out"))
        return pl.read_parquet(out / "synced.parquet"), (out / "README.md").read_text()

    def test_tolerance_and_anchor_reach_the_export(self, mgr, tmp_dir, bag):
        df, card = self._export(mgr, tmp_dir, bag, SyncConfig("sample_and_hold", 100.0, "/a"))
        # /b's last sample, at 0.19 s, holds until 0.29 s.
        assert df.height == 100 and df["b__position.0"].is_nan().sum() == 70
        assert "**Sync tolerance**: `100.0ms`" in card
        df, _ = self._export(mgr, tmp_dir, bag, SyncConfig("nearest", anchor="/b"), "2.0")
        assert df.height == 20

    def test_no_tolerance_is_no_limit_for_hold(self, mgr, tmp_dir, bag):
        df, card = self._export(mgr, tmp_dir, bag, SyncConfig("sample_and_hold", anchor="/a"))
        assert df["b__position.0"].is_nan().sum() == 0
        assert "**Sync tolerance**: no limit" in card

    @pytest.mark.parametrize("fmt", ["parquet", "rlds"])
    def test_the_readme_says_why_a_bag_has_no_data(self, mgr, tmp_dir, bag, monkeypatch, fmt):
        """Would catch: "no messages to export" about a bag whose /a has 100, and only the anchor none."""
        import sys
        from tests.fixtures.rlds import fake_tensorflow
        from tests.test_agent_tools import write_two_joint_topics
        from resurrector.core.export import _module_installed
        if fmt == "rlds" and not _module_installed("tensorflow"):
            monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
        no_anchor = write_two_joint_topics(tmp_dir / "no_anchor.mcap", 100, 0, second_rows=0)
        nothing = write_two_joint_topics(tmp_dir / "nothing.mcap", 0, 0, second_rows=0)
        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(b)) for b in (bag, no_anchor, nothing)], topics=["/a", "/b"],
                           sync_config=SyncConfig(anchor="/b"), export_format=fmt)
        out = mgr.export_version("ds", "1.0", str(tmp_dir / "out"))
        two, *none = [line for line in (out / "README.md").read_text().splitlines() if ".mcap`" in line]
        assert "two.mcap" in two and "no messages" not in two
        assert "no_anchor.mcap` (no messages on the anchor /b, so no " in none[0]
        assert "nothing.mcap` (no messages to export, so no " in none[1]
        listed = json.loads((out / ".resurrector-export.json").read_text())["skipped_topics"]
        assert {(s["bag"], s["topic"]): s["reason"] for s in listed} == {
            ("no_anchor.mcap", "/a"): "no messages on the anchor /b", ("no_anchor.mcap", "/b"): "no messages",
            ("nothing.mcap", "/a"): "no messages", ("nothing.mcap", "/b"): "no messages"}

    def test_the_list_has_the_sync_of_the_export(self, mgr, bag):
        """Would catch: a sync listed for LeRobot, whose frames have a grid of their own, or for one topic."""
        mgr.create("ds")
        sync = SyncConfig("nearest", 20, "/a")
        for version, topics, more in (
            ("two", ["/a", "/b"], {}), ("lerobot", ["/a", "/b"], {"export_format": "lerobot"}), ("one", ["/a"], {}),
            ("with an action", ["/a"], {"export_format": "rlds", "action_topics": ["/b"]}),
            ("unused action", ["/a"], {"action_topics": ["/b"]}), ("every topic", None, {}),
        ):
            mgr.create_version("ds", version, [BagRef(path=str(bag))], topics=topics, sync_config=sync, **more)
        used = {"method": "nearest", "tolerance_ms": 20, "anchor": "/a"}
        assert {v["version"]: v["sync"] for v in mgr.list_datasets()[0]["versions"]} == {
            "two": used, "with an action": used, "every topic": used, "lerobot": None, "one": None, "unused action": None}

    def test_an_anchor_the_version_does_not_take_writes_nothing(self, mgr, tmp_dir, bag):
        with pytest.raises(ValueError, match="syncs to /imu, which isn't one of the topics"):
            self._export(mgr, tmp_dir, bag, SyncConfig("nearest", anchor="/imu"))
        assert not (tmp_dir / "out").exists()

    def test_negative_tolerance_is_refused_when_the_version_is_made(self, mgr, bag):
        mgr.create("ds")
        with pytest.raises(ValueError, match='tolerance_ms must be a number, 0 or more, or "no limit", got -5'):
            mgr.create_version("ds", "1.0", [BagRef(path=str(bag))], sync_config=SyncConfig("nearest", -5))
        assert mgr.get_dataset("ds")["versions"] == []


class TestVersionsMadeBefore010:
    """A version from 0.9.0 exports what 0.9.0 exported (compared with the real 0.9.0 when this was
    written), whatever the settings it recorded and didn't apply mean now."""

    @pytest.fixture
    def bag(self, tmp_dir):
        """/a every 10 ms from 0 to 0.99 s, /b the same up to 0.19 s; position.0 counts up from 0."""
        from tests.test_agent_tools import write_two_joint_topics
        return write_two_joint_topics(tmp_dir / "two.mcap", 100, 0, second_rows=20)

    def _export(self, mgr, tmp_dir, bag, fmt="parquet", start=None, end=None, **settings) -> Path:
        """Store a version the way 0.9.0 did, and export it."""
        mgr.create("ds")
        config = {"bag_refs": [{"path": str(bag), "topics": None, "start_time": start, "end_time": end}],
                  "topics": ["/a", "/b"], "sync_config": None, "export_format": fmt, "downsample_hz": None, **settings}
        mgr.conn.execute(
            "INSERT INTO dataset_versions (id, dataset_id, version, config_json) VALUES (1, 1, '1.0', ?)",
            [json.dumps(config)])
        return mgr.export_version("ds", "1.0", str(tmp_dir / "out"))

    def _sync(self, method, tolerance_ms=50.0, anchor=None):
        return {"method": method, "tolerance_ms": tolerance_ms, "anchor": anchor}

    def test_interpolate_holds_the_edges(self, mgr, tmp_dir, bag):
        """Would catch: 80 of 100 rows of /b turned NaN, those outside its time."""
        import polars as pl
        out = self._export(mgr, tmp_dir, bag, sync_config=self._sync("interpolate"))
        held = pl.read_parquet(out / "synced.parquet")["b__position.0"].to_list()
        assert held == [*map(float, range(20)), *[19.0] * 80]

    @pytest.mark.parametrize("method", ["nearest", "interpolate", "sample_and_hold"])
    def test_a_tolerance_and_anchor_it_never_applied(self, mgr, tmp_dir, bag, caplog, method):
        """Would catch: the same version with 20 rows instead of 100, or with emptied columns."""
        import polars as pl
        out = self._export(mgr, tmp_dir, bag, sync_config=self._sync(method, 1.0, "/b"))
        df = pl.read_parquet(out / "synced.parquet")
        assert df.height == 100
        assert df["b__position.0"].is_not_nan().sum() == (25 if method == "nearest" else 100)  # up to 0.24 s
        assert "0.9.0 didn't apply the sync tolerance of 1 ms, the anchor /b" in caplog.text
        # Both files have what made the table, and beside it what was stored and didn't.
        card, config = (out / "README.md").read_text(), json.loads((out / "dataset_config.json").read_text())
        assert "- **Anchor topic**: `/a`" in card and "didn't apply the sync tolerance of 1 ms, the anchor /b" in card
        assert ("**Sync tolerance**: `50.0ms`" if method == "nearest" else "**Sync tolerance**: no limit") in card
        assert config["config"]["sync_config"] == {
            "method": method, "tolerance_ms": 50 if method == "nearest" else "no limit", "anchor": "/a",
            **({"boundary": "hold"} if method == "interpolate" else {})}
        assert config["not_applied"] == {"sync_config": {"tolerance_ms": 1.0, "anchor": "/b"}}
        [listed] = mgr.list_datasets()[0]["versions"]
        assert listed["sync"] == {"method": method, "tolerance_ms": None, "anchor": None}

    @pytest.mark.parametrize("start, end, rows", [
        (0, 0.5, 100), ("0.5s", None, 100), ("0.5s", "0.8s", 30), ("0s", "0.99s", 99), ("0.6s", "5s", 40)])
    def test_time_ranges(self, mgr, tmp_dir, bag, caplog, start, end, rows):
        """0.9.0 used a range with two ends (a start of 0 counted as none) and never the message at its end."""
        import polars as pl
        out = self._export(mgr, tmp_dir, bag, start=start, end=end, topics=["/a"])
        assert pl.read_parquet(out / "a.parquet").height == rows
        assert ("didn't apply the time range of two.mcap" in caplog.text) is (rows == 100)
        # The config has the range that made the file, and beside it one that didn't.
        config = json.loads((out / "dataset_config.json").read_text())
        [used] = config["config"]["bag_refs"]
        asked = {k: v for k, v in (("start_time", start), ("end_time", end)) if v is not None}
        assert {k: used.get(k) for k in asked} == ({k: None for k in asked} if rows == 100 else asked)
        assert config.get("not_applied") == ({"bag_refs": [{"path": str(bag), **asked}]} if rows == 100 else None)

    # What 0.9.0 stored without a word, as JSON; None for a value that means
    # something still, else what the list and the export say.
    @pytest.mark.parametrize("stored, wrong", [
        *[({"sync_config": {"method": "nearest", "tolerance_ms": t, "anchor": a}}, None)
          for t, a in (("50", None), ("fast", None), ("", ""), (float("inf"), None), (float("nan"), None), ([5], "/b"), (-1, 5), (True, None))],
        ({"sync_config": {"tolerance_ms": 5}}, None),
        ({"sync_config": {}}, None),
        ({"sync_config": {"method": "fast"}}, "its sync method is 'fast', not one of nearest, interpolate"),
        ({"sync_config": {"method": ["nearest"]}}, "its sync method is ['nearest'], not one of"),
        ({"sync_config": "nearest"}, "its sync is 'nearest', not a method with its settings"),
        ({"downsample_hz": "5"}, "its downsample rate is '5', not a number of Hz"),
        ({"downsample_hz": float("nan")}, "its downsample rate is 'NaN'"),
        ({"downsample_hz": -5}, "its downsample rate is -5"),
        ({"topics": "/a"}, "its list of topics of two.mcap is '/a', not a list of names"),
        ({"action_topics": 5}, "its list of action topics is 5, not a list of names"),
        ({"allow_any_action": "no"}, "its allow_any_action is 'no', not true or false"),
        ({"export_format": "mat"}, "its format is 'mat', not one of parquet"),
        ({"export_format": ["csv"]}, "its format is ['csv'], not one of parquet"),
        ({"bag_refs": None}, "its bags are None, not a list of paths"),
        ({"bag_refs": [{"path": 5}]}, "its bags are [{'path': 5}], not a list of paths"),
        ({"start_time": [1], "end_time": "5s"}, "its start time of two.mcap is [1], not a time"),
        ({"bag_refs": [{"path": 5}, {"path": "two.mcap"}]}, "its bags are [{'path': 5}, {'path': 'two.mcap'}], not a list of paths"),
        ({"bag_refs": "two.mcap"}, "its bags are 'two.mcap', not a list of paths"),
        ('{"bag_refs": [{"path": "two.mcap"', "its settings can't be read"), ('["two.mcap"]', "its settings can't be read"),
        ("{", "its settings can't be read"), ("[]", "its settings can't be read"), ("null", "its settings can't be read"),
    ], ids=str)
    def test_an_odd_stored_value_stops_only_its_own_export(self, tmp_dir, bag, monkeypatch, stored, wrong):
        """Would catch: one version with a tolerance of "50" locking the list,
        the page and the deletion of every dataset, with "Unknown format code 'g'"."""
        from fastapi.testclient import TestClient
        from typer.testing import CliRunner

        from resurrector.cli.main import app as cli
        from resurrector.dashboard.api import app

        def strict(text):
            def refuse(name):
                raise AssertionError(name)
            return json.loads(text, parse_constant=refuse)

        db_path = tmp_dir / "index.db"
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db_path))
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_dir))
        monkeypatch.setenv("COLUMNS", "400")
        ref = {"path": str(bag), "topics": None, "start_time": None, "end_time": None}
        config = {"bag_refs": [ref], "topics": ["/a", "/b"], "sync_config": None, "export_format": "parquet", "downsample_hz": None}
        if isinstance(stored, dict):
            ref.update({k: v for k, v in stored.items() if k in ref})
            config.update({k: v for k, v in stored.items() if k not in ref})
        with closing(DatasetManager(db_path)) as mgr:
            mgr.create("ds")
            mgr.create_version("ds", "good", [BagRef(path=str(bag))], topics=["/a"])
            mgr.conn.execute("INSERT INTO dataset_versions (id, dataset_id, version, export_format, config_json) VALUES (100, 1, 'old', 'parquet', ?)",
                             [stored if isinstance(stored, str) else json.dumps(config)])

        def run(*args):
            r = CliRunner().invoke(cli, [str(a) for a in args])
            assert r.exception is None or isinstance(r.exception, SystemExit), r.exception
            return r.exit_code, " ".join((r.stdout + r.stderr).split())
        client = TestClient(app, raise_server_exceptions=False)
        assert run("scan", bag.parent)[0] == 0   # it follows a bag that moved
        lists = [strict(run("dataset", "list", "--json", "-")[1])["datasets"], strict(client.get("/api/datasets").text)["datasets"],
                 [strict(client.get("/api/datasets/ds").text)]]
        for [ds] in lists:
            [good, old] = sorted(ds["versions"], key=lambda v: v["version"])
            assert good["problem"] is None
            assert (wrong in old["problem"]) if wrong else old["problem"] is None, old
        assert (f"can't be exported: {wrong or ''}" in run("dataset", "list")[1]) == bool(wrong)

        assert run("dataset", "export", "ds", "good", "-o", tmp_dir / "out")[0] == 0
        code, said = run("dataset", "export", "ds", "old", "-o", tmp_dir / "out")
        r = client.post("/api/datasets/ds/versions/old/export", json={"output_dir": str(tmp_dir / "api")})
        if wrong:
            why = f"Version 'old' of 'ds' can't be exported: {wrong}"
            assert code == 1 and why in said and r.status_code == 400 and why in r.json()["detail"], (said, r.text)
            assert not (tmp_dir / "out/ds/old").exists() and not (tmp_dir / "api").exists()
        else:
            assert code == 0 and r.status_code == 200, (said, r.text)
            for file in (tmp_dir / "out").rglob("*.json"):
                strict(file.read_text())
        assert client.delete("/api/datasets/ds/versions/old").status_code == 200
        assert run("dataset", "delete", "ds", "--yes")[0] == 0
        assert strict(client.get("/api/datasets").text)["datasets"] == []

    def test_the_export_says_the_version_is_old(self, mgr, tmp_dir, bag, caplog):
        self._export(mgr, tmp_dir, bag, downsample_hz=10)
        assert "Version 1.0 of ds was made before 0.10.0" in caplog.text
        assert "keeps each topic's last message" in caplog.text

    def test_a_new_version_says_nothing(self, mgr, tmp_dir, bag, caplog):
        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(bag), start_time="0.5s")], topics=["/a"])
        mgr.export_version("ds", "1.0", str(tmp_dir / "out"))
        assert "0.10.0" not in caplog.text


class TestDashboardDatasetRoutes:
    """The dashboard catches what DatasetManager raised before the typed
    errors; these pin the status codes it still answers with."""

    @pytest.fixture
    def client(self, tmp_dir, monkeypatch):
        from fastapi.testclient import TestClient

        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_dir / "index.db"))
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_dir))
        from resurrector.dashboard.api import app
        return TestClient(app)

    def test_duplicate_dataset_is_409(self, client):
        # Would catch: the route finding a duplicate by the word "duplicate"
        # in the error's text, which a reworded message turns into a 500.
        assert client.post("/api/datasets", json={"name": "dup"}).status_code == 200
        r = client.post("/api/datasets", json={"name": "dup"})
        assert r.status_code == 409, r.text
        assert r.json()["detail"] == "Dataset 'dup' already exists"

    def test_unknown_dataset_is_404_without_quotes(self, client, healthy_bag):
        r = client.post("/api/datasets/ghost/versions",
                        json={"version": "1.0", "bag_refs": [{"path": str(healthy_bag)}]})
        assert r.status_code == 404, r.text
        assert r.json()["detail"] == "Dataset 'ghost' not found"

    def test_duplicate_version_is_not_a_500(self, client, healthy_bag):
        # Would catch: duckdb's ConstraintException, which the route doesn't
        # catch, answering a used version string with a 500.
        client.post("/api/datasets", json={"name": "ds"})
        body = {"version": "1.0", "bag_refs": [{"path": str(healthy_bag)}]}
        assert client.post("/api/datasets/ds/versions", json=body).status_code == 200
        r = client.post("/api/datasets/ds/versions", json=body)
        assert r.status_code == 409, r.text
        assert "already has version '1.0'" in r.json()["detail"]

    @pytest.mark.parametrize("tolerance", [-1, "5O", "", True, [50], "nan"])
    def test_a_tolerance_that_is_no_tolerance_is_a_400(self, client, healthy_bag, tolerance):
        # Would catch: a 409 Conflict, or a 500 for text.
        client.post("/api/datasets", json={"name": "ds"})
        r = client.post("/api/datasets/ds/versions", json={
            "version": "1.0", "bag_refs": [{"path": str(healthy_bag)}],
            "sync_config": {"method": "nearest", "tolerance_ms": tolerance}})
        assert r.status_code == 400 and "0 or more" in r.json()["detail"], r.text

    @pytest.mark.parametrize("given, named", [
        ({"downsample_hz": "5"}, "downsample rate"), ({"topics": 5}, "topics"), ({"action_topics": "/imu/data"}, "action_topics"),
        ({"bag_refs": 5}, "bag_refs"), ({"bag_refs": [{}]}, "path"), ({"bag_refs": [{"pth": "a.mcap"}]}, "pth"),
        ({"sync_config": 5}, "sync_config"), ({"sync_config": {"method": "nearest", "anchor": ""}}, "anchor"),
        ({"metadata": 5}, "metadata"),
    ])
    def test_a_field_of_the_wrong_kind_is_named(self, client, healthy_bag, given, named):
        # Would catch: "'int' object is not iterable", which names nothing the page sent.
        client.post("/api/datasets", json={"name": "ds"})
        r = client.post("/api/datasets/ds/versions", json={"version": "1.0", "bag_refs": [{"path": str(healthy_bag)}], **given})
        assert r.status_code == 400 and named in r.json()["detail"] and "object" not in r.json()["detail"], r.text

    @pytest.mark.parametrize("given, status", [(None, 200), ("None", 400), ("", 400), (5, 400)])
    def test_an_export_format_is_one_that_exists(self, client, healthy_bag, given, status):
        # Would catch: "export_format": null stored as it is, failing only at
        # export, and a wrong one answered with a 409 Conflict (InvalidDatasetVersionError
        # is a ValueError, and the route answered every ValueError with 409).
        client.post("/api/datasets", json={"name": "ds"})
        r = client.post("/api/datasets/ds/versions",
                        json={"version": "1.0", "bag_refs": [{"path": str(healthy_bag)}],
                              "export_format": given})
        assert r.status_code == status, r.text
        if status == 200:
            assert client.get("/api/datasets/ds").json()["versions"][0]["export_format"] == "parquet"
        else:
            assert "Unknown export format" in r.json()["detail"]

    @pytest.mark.parametrize("field, value", [
        ("sync_config", {"method": "nearest", "tolerence_ms": 25}),
        ("metadata", {"licence": "MIT"}),
    ])
    def test_unknown_key_is_a_400(self, client, healthy_bag, field, value):
        # Would catch: a misspelt key in sync_config or metadata reaching
        # SyncConfig(**...) / DatasetMetadata(**...) unguarded: a 500.
        client.post("/api/datasets", json={"name": "ds"})
        r = client.post("/api/datasets/ds/versions",
                        json={"version": "1.0", "bag_refs": [{"path": str(healthy_bag)}], field: value})
        assert r.status_code == 400, r.text
        assert r.json()["detail"].startswith("There's no 'toler" if field == "sync_config" else "There's no 'licence'")
        assert "Did you mean" in r.json()["detail"]
        assert client.get("/api/datasets/ds").json()["versions"] == []

    def test_unknown_sync_method_is_a_400(self, client, healthy_bag):
        # Would catch: a typo in the sync method answered 409 Conflict.
        client.post("/api/datasets", json={"name": "ds"})
        r = client.post("/api/datasets/ds/versions",
                        json={"version": "1.0", "bag_refs": [{"path": str(healthy_bag)}],
                              "sync_config": {"method": "nearset"}})
        assert r.status_code == 400, r.text
        assert "Unknown sync method 'nearset'" in r.json()["detail"]

    def test_export_with_an_unreadable_bag_is_a_400(self, client, tmp_dir, healthy_bag):
        # Would catch: the bare struct.error answered as a 500 "Export
        # failed: unpack requires a buffer of 8 bytes".
        junk = tmp_dir / "junk.mcap"
        shutil.copy(healthy_bag, junk)
        client.post("/api/datasets", json={"name": "ds"})
        body = {"version": "1.0", "bag_refs": [{"path": str(junk)}]}
        assert client.post("/api/datasets/ds/versions", json=body).status_code == 200
        junk.write_text("junk")
        r = client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": str(tmp_dir / "out")})
        assert r.status_code == 400 and "junk.mcap" in r.json()["detail"], r.text
        r = client.post("/api/datasets/ds/versions", json={**body, "version": "2.0"})
        assert r.status_code == 400, r.text
        assert f"Can't read {junk}: it isn't an MCAP file" in r.json()["detail"]

    def test_missing_bag_is_refused(self, client, tmp_dir):
        client.post("/api/datasets", json={"name": "ds"})
        r = client.post("/api/datasets/ds/versions",
                        json={"version": "1.0", "bag_refs": [{"path": str(tmp_dir / "gone.mcap")}]})
        # Would catch: a missing bag answered 409 Conflict.
        assert r.status_code == 400, r.text
        assert "Bag not found" in r.json()["detail"]


class TestNames:
    """A name is a folder of the export and a part of a dashboard address."""

    @pytest.mark.parametrize("bad", ["a/b", "../evil", "..", ".", ".hidden", "a\\b", "", " x", "x ", "a" * 101, "a:b", "a\nb"])
    def test_refused_when_it_is_made(self, mgr, healthy_bag, bad):
        """Would catch: 'a/b' stored for good, since no route could open,
        export or delete it; '../evil' exporting outside the output folder."""
        from resurrector.core.exceptions import InvalidNameError

        with pytest.raises(InvalidNameError, match="letters, digits"):
            mgr.create(bad)
        mgr.create("ok")
        with pytest.raises(InvalidNameError, match="version name"):
            mgr.create_version("ok", bad, [BagRef(path=str(healthy_bag))])
        assert [d["name"] for d in mgr.list_datasets()] == ["ok"]

    @pytest.mark.parametrize("good", ["pick-place", "Pick (v2)", "дані_1.0", "a+b@c, d'e"])
    def test_ordinary_names_are_fine(self, mgr, healthy_bag, tmp_dir, good):
        mgr.create(good)
        mgr.create_version(good, "1.0", [BagRef(path=str(healthy_bag), topics=["/imu/data"])])
        assert (mgr.export_version(good, "1.0", tmp_dir / "out") / "imu_data.parquet").exists()

    def test_one_from_an_older_release_can_be_deleted(self, mgr, healthy_bag, tmp_dir):
        from resurrector.core.exceptions import InvalidNameError

        mgr.create("old")
        mgr.create_version("old", "1.0", [BagRef(path=str(healthy_bag))])
        mgr.conn.execute("UPDATE datasets SET name = '../old'")
        with pytest.raises(InvalidNameError):
            mgr.export_version("../old", "1.0", tmp_dir / "out")
        assert not (tmp_dir / "old").exists()
        assert mgr.delete_dataset("../old")
        assert mgr.list_datasets() == []


class TestTimeRanges:
    @pytest.mark.parametrize("ref, rows", [
        (dict(start_time=1.0), 200), (dict(end_time=0.5), 100), (dict(start_time=0, end_time=0.5), 100),
        (dict(start_time="500ms", end_time="1s"), 100), (dict(), 400),
        (dict(start_time=np.timedelta64(500_000_000, "ns"), end_time=np.timedelta64(1_000_000_000, "ns")), 100),
        (dict(end_time=np.timedelta64(500_000_000, "ns")), 100),
    ])
    def test_either_end_alone_counts(self, mgr, healthy_bag, tmp_dir, ref, rows):
        """Would catch: a BagRef with only a start, only an end, or a start
        of 0 exporting the whole bag."""
        import polars as pl

        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag), topics=["/imu/data"], **ref)])
        out = mgr.export_version("ds", "1.0", tmp_dir / "out")
        assert abs(pl.read_parquet(out / "imu_data.parquet").height - rows) <= 1


class TestChangedBag:
    def test_listing_and_export_agree_after_a_copy_with_the_same_time(self, mgr, tmp_dir):
        import time

        from mcap.writer import CompressionType
        from mcap_ros2.writer import Writer

        from resurrector.core.exceptions import BagChangedError

        bag = tmp_dir / "a.mcap"

        def record(value):
            with Writer(str(bag), compression=CompressionType.NONE) as writer:
                kind = writer.register_msgdef("std_msgs/msg/Float64", "float64 data\n")
                writer.write_message("/a", kind, {"data": value}, log_time=10**9, publish_time=10**9)

        record(1.0)
        mgr.create("ds")
        mgr.create_version("ds", "1", [BagRef(str(bag))])
        before = bag.stat()
        time.sleep(0.02)  # The change time can advance in 10 ms steps.
        # Keep the size and modification time, as a copy with cp -p can.
        for value, changed in ((2.0, True), (1.0, False)):
            record(value)
            os.utime(bag, ns=(before.st_atime_ns, before.st_mtime_ns))
            assert bag.stat().st_size == before.st_size
            assert mgr.list_datasets()[0]["versions"][0]["changed"] == ([str(bag)] if changed else [])
            if changed:
                with pytest.raises(BagChangedError):
                    mgr.export_version("ds", "1", tmp_dir)
            else:
                assert (mgr.export_version("ds", "1", tmp_dir) / "a.parquet").is_file()

    def test_export_refuses_a_bag_that_is_not_the_one_recorded(self, mgr, healthy_bag, tmp_dir):
        """Would catch: version 1.0 exporting other data than it did last
        month, with a README that calls it reproducible."""
        from resurrector.core.exceptions import BagChangedError

        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))])
        generate_bag(healthy_bag, BagConfig(duration_sec=1.0))
        with pytest.raises(BagChangedError, match="healthy.mcap"):
            mgr.export_version("ds", "1.0", tmp_dir / "out")
        assert not (tmp_dir / "out").exists()
        _forget_fingerprints(mgr)  # a version from before 0.10.0 has none
        mgr.export_version("ds", "1.0", tmp_dir / "out")

    def test_a_change_past_the_first_megabyte_is_not_silent(self, mgr, tmp_dir, caplog):
        """Would catch: other values under the same version, "Exported to" and
        nothing else, when the bag that took the place of the recorded one has
        its size and its first megabyte."""
        import os

        bag = generate_bag(tmp_dir / "b.mcap", BagConfig(duration_sec=20.0))
        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(bag), topics=["/imu/data"])])
        mgr.export_version("ds", "1.0", tmp_dir / "out")
        assert "was modified" not in caplog.text
        data = bytearray(bag.read_bytes())
        assert len(data) > 2**20 + 2**16
        data[2**20 + 5000] ^= 0xFF
        bag.write_bytes(data)
        os.utime(bag, (1e9, 1e9))
        try:
            mgr.export_version("ds", "1.0", tmp_dir / "out")
        except Exception:
            pass  # the byte can be one the reader trips on; the warning comes first
        assert "b.mcap was modified after version 1.0 of ds was made" in caplog.text

    @pytest.mark.skipif(os.name == "nt", reason="Windows gives no change time")
    @pytest.mark.parametrize("kind", ["file", "folder"])
    def test_a_replacement_with_the_same_time_is_not_silent(self, mgr, tmp_dir, caplog, kind):
        """Would catch: the same, when it brings the modification time too, as `cp -p` and rsync do."""
        where = tmp_dir / ("run" if kind == "folder" else ".")
        where.mkdir(exist_ok=True)
        bag = generate_bag(where / "run_0.mcap", BagConfig(duration_sec=20.0))
        if kind == "folder":
            (where / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: mcap\n"
                                                 "  relative_file_paths:\n    - run_0.mcap\n")
        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(where if kind == "folder" else bag), topics=["/imu/data"])])
        mgr.export_version("ds", "1.0", tmp_dir / "out")
        assert "after version" not in caplog.text
        data = bytearray(bag.read_bytes())
        data[2**20 + 5000] ^= 0xFF
        was = bag.stat()
        bag.write_bytes(data)
        os.utime(bag, ns=(was.st_atime_ns, was.st_mtime_ns))
        try:
            mgr.export_version("ds", "1.0", tmp_dir / "out")
        except Exception:
            pass
        assert "was copied there, renamed or tagged after version 1.0 of ds was made" in caplog.text


class TestNegativeTime:
    @pytest.mark.parametrize("ref", [{"start_time": "-1s"}, {"start_time": -2, "end_time": -1}])
    def test_is_refused(self, mgr, healthy_bag, ref):
        """Would catch: the whole bag for someone who meant its last second."""
        mgr.create("ds")
        with pytest.raises(ValueError, match="can't be negative. This bag runs from 0 to"):
            mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag), **ref)])
        assert mgr.get_dataset("ds")["versions"] == []


class TestRelativePath:
    def test_exports_from_another_folder(self, mgr, healthy_bag, tmp_dir, monkeypatch):
        """Would catch: "Bag file not found: healthy.mcap" for a version made
        with the README's own BagRef(path="session_001.mcap")."""
        monkeypatch.chdir(healthy_bag.parent)
        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=healthy_bag.name, topics=["/imu/data"])])
        (tmp_dir / "elsewhere").mkdir()
        monkeypatch.chdir(tmp_dir / "elsewhere")
        assert (mgr.export_version("ds", "1.0", tmp_dir / "out") / "imu_data.parquet").exists()


@pytest.mark.parametrize("fmt", ["parquet", "rlds"])
def test_all_that_is_said_about_a_dataset_is_kept(mgr, healthy_bag, tmp_dir, monkeypatch, fmt):
    """Would catch: a field of DatasetMetadata, such as the citation, that no file of the export has."""
    import sys

    from resurrector.core.publish import build_dataset_card
    from tests.fixtures.rlds import fake_tensorflow

    monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
    said = {name: f"the {name} given" for name in vars(DatasetMetadata()) if name != "tags"}
    mgr.create("ds")
    mgr.create_version("ds", "1", [BagRef(path=str(healthy_bag), topics=["/imu/data"])], export_format=fmt,
                       metadata=DatasetMetadata(**said, tags=["arm", "a tag"]))
    out = mgr.export_version("ds", "1", tmp_dir / "out")
    readme, card = (out / "README.md").read_text(encoding="utf-8"), build_dataset_card(out, "me/ds")
    for text in (readme, card):
        assert [v for v in [*said.values(), "arm", "a tag"] if v not in text] == []
    if fmt == "rlds":
        info = json.loads((out / "dataset_info.json").read_text())
        assert info["description"].startswith(said["description"] + "\n\nRecorded in ")
        assert info["citation"] == said["citation"] and info["redistributionInfo"] == {"license": said["license"]}


def test_a_bar_or_a_line_break_does_not_break_the_table(mgr, healthy_bag, tmp_dir):
    """Would catch: `left | right` read as two cells, in the README or the card."""
    from resurrector.core.publish import build_dataset_card

    mgr.create("ds")
    mgr.create_version("ds", "1", [BagRef(path=str(healthy_bag), topics=["/imu/data"])],
                       metadata=DatasetMetadata(task="left | right\nthen stop"))
    out = mgr.export_version("ds", "1", tmp_dir / "out")
    for text in ((out / "README.md").read_text(encoding="utf-8"), build_dataset_card(out, "me/ds")):
        assert "| Task | left \\| right then stop |" in text


class TestDescription:
    def test_the_datasets_own_reaches_the_readme_and_the_card(self, mgr, healthy_bag, tmp_dir):
        """Would catch: `dataset create --desc "..."` going nowhere."""
        from resurrector.core.publish import build_dataset_card

        mgr.create("ds", description="Pick cubes in April.")
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag), topics=["/imu/data"])])
        mgr.create_version("ds", "2.0", [BagRef(path=str(healthy_bag), topics=["/imu/data"])],
                           metadata=DatasetMetadata(description="Without the bad run."))
        out = mgr.export_version("ds", "1.0", tmp_dir / "out")
        assert "Pick cubes in April." in (out / "README.md").read_text(encoding="utf-8")
        assert "Pick cubes in April." in build_dataset_card(out, "me/ds")
        readme = (mgr.export_version("ds", "2.0", tmp_dir / "out") / "README.md").read_text(encoding="utf-8")
        assert "Without the bad run." in readme and "April" not in readme


class TestTaskAndAction:
    def test_stored_and_used(self, mgr, healthy_bag, tmp_dir, monkeypatch):
        """Would catch: frames labelled with the description instead of the
        task, robot_type dropped, and no way to say what the action is."""
        from resurrector.core import lerobot_export

        seen = {}

        def record(episodes, root, **kw):
            seen.update(kw)
            (root / "x.parquet").write_text("x")
            return lerobot_export.LeRobotExportResult(root, 1, 1, 10)

        monkeypatch.setattr(lerobot_export, "write_lerobot", record)
        monkeypatch.setattr("resurrector.core.export.require_export_dependencies", lambda f: None)
        mgr.create("ds")
        mgr.create_version("ds", "1", [BagRef(path=str(healthy_bag))], topics=["/imu/data"],
                           action_topics=["/joint_states"], export_format="lerobot", downsample_hz=10,
                           metadata=DatasetMetadata(description="April", task="pick up the cube", robot_type="ur5"))
        mgr.export_version("ds", "1", tmp_dir / "out")
        assert seen["task"] == "pick up the cube" and seen["robot_type"] == "ur5" and seen["fps"] == 10
        assert seen["action_topics"] == ["/joint_states"]

    @pytest.mark.parametrize("options, said", [
        ("-f csv --action-topic /joint_states", "--action-topic only applies to the lerobot and rlds formats"),
        ("-t /imu/data --sync nearest", "--sync needs two topics or more."),
        ("-f lerobot --sync nearest", "--sync doesn't apply to lerobot"),
        ("-t /imu/data -t /joint_states --sync nearest", None),
        ("-f csv --task pick", None),
        ("-f rlds -t /imu/data --action-topic /joint_states --task pick --sync nearest", None),
        ("-f lerobot -t /imu/data --action-topic /joint_states --task pick", None),
    ])
    def test_what_a_version_does_not_use_is_said(self, mgr, healthy_bag, caplog, options, said):
        """Would catch: a sync, a task or an action that the export leaves out, taken without a word."""
        from typer.testing import CliRunner

        from resurrector.cli.main import app

        mgr.create("ds")
        mgr.close()
        r = CliRunner().invoke(app, ["dataset", "add-version", "ds", "1", "-b", str(healthy_bag),
                                     "--db", str(mgr.db_path), *options.split()])
        assert r.exit_code == 0, r.output
        assert ("Not used in this version: " in caplog.text) == bool(said)
        assert (said or "") in caplog.text
        assert ("The task goes on its README and card: csv files have no place for it." in r.output) == (
            options == "-f csv --task pick")

    def test_a_bag_with_one_topic_beside_others_with_more(self, mgr, healthy_bag, tmp_dir, caplog):
        """Would catch: 'Sync method: nearest' on the README of a table nothing was synced in."""
        one, two = (BagRef(path=str(healthy_bag), topics=t) for t in (["/imu/data"], ["/imu/data", "/joint_states"]))
        mgr.create("ds")
        cards = {}
        for version, refs in {"one": [one], "both": [one, two], "all": [two, two]}.items():
            caplog.clear()
            mgr.create_version("ds", version, refs, sync_config=SyncConfig("nearest"))
            assert (f"there is one from {healthy_bag.name}" in caplog.text) == (version == "both")
            out = mgr.export_version("ds", version, tmp_dir / "out")
            cards[version] = (out / "README.md").read_text(encoding="utf-8")
        assert "**Sync**: none" in cards["one"] and "Sync method" not in cards["one"]
        assert "**Sync method**: `nearest`" in cards["both"]
        assert f"**Not synced**, as there is only one topic from it: `{healthy_bag.name}`" in cards["both"]
        assert "**Sync method**: `nearest`" in cards["all"] and "ot synced" not in cards["all"]

    def test_a_version_from_before_action_topics_exports(self, mgr, healthy_bag, tmp_dir):
        mgr.create("ds")
        mgr.create_version("ds", "1", [BagRef(path=str(healthy_bag), topics=["/imu/data"])])
        _edit_config(mgr, lambda c: c.pop("action_topics", None))
        assert (mgr.export_version("ds", "1", tmp_dir / "out") / "imu_data.parquet").exists()


class TestDelete:
    def _run(self, db, *args, **kw):
        from typer.testing import CliRunner

        from resurrector.cli.main import app

        return CliRunner().invoke(app, ["dataset", *args, "--db", str(db)], env={"COLUMNS": "300"}, **kw)

    @pytest.fixture
    def db(self, tmp_dir, healthy_bag):
        db = tmp_dir / "cli.db"
        assert self._run(db, "create", "ds").exit_code == 0
        for v in ("1.0", "2.0"):
            r = self._run(db, "add-version", "ds", v, "-b", str(healthy_bag), "-t", "/imu/data")
            assert r.exit_code == 0, r.output
        return db

    def _versions(self, db):
        m = DatasetManager(db)
        try:
            return {d["name"]: [v["version"] for v in d["versions"]] for d in m.list_datasets()}
        finally:
            m.close()

    def test_a_version(self, db):
        """Would catch: a bad version that stays in the index for good."""
        r = self._run(db, "delete", "ds", "1.0", "--yes")
        assert r.exit_code == 0 and "Deleted version '1.0' of dataset 'ds'" in r.output, r.output
        assert self._versions(db) == {"ds": ["2.0"]}

    def test_the_whole_dataset(self, db):
        assert self._run(db, "delete", "ds", "-y").exit_code == 0
        assert self._versions(db) == {}

    def test_without_a_terminal_it_needs_yes(self, db):
        r = self._run(db, "delete", "ds")
        assert r.exit_code == 1 and "its 2 versions" in r.output and "--yes" in r.output, r.output
        assert sorted(self._versions(db)["ds"]) == ["1.0", "2.0"]

    @pytest.mark.parametrize("args", [("nope",), ("ds", "9")])
    def test_unknown(self, db, args):
        r = self._run(db, "delete", *args, "--yes")
        assert r.exit_code == 1 and "doesn't exist" in r.output and "dataset list" in r.output

    def test_add_version_refuses_an_unknown_topic(self, db, healthy_bag):
        """Would catch: `add-version -t /nope` stored, and every export of
        that version failing."""
        r = self._run(db, "add-version", "ds", "3.0", "-b", str(healthy_bag), "-t", "/nope")
        assert r.exit_code == 1 and "healthy.mcap has no /nope" in r.output, r.output
        assert "3.0" not in self._versions(db)["ds"]


@pytest.fixture
def index_when_a_bag_opens(monkeypatch):
    """Whether another process could use the index, each time a bag was opened."""
    import subprocess
    import sys

    from resurrector.core.bag_frame import BagFrame

    class Seen(list):
        db = ""

    seen = Seen()
    real = BagFrame.__init__

    def opening(self, *args, **kwargs):
        done = subprocess.run([sys.executable, "-c", "import sys, duckdb; duckdb.connect(sys.argv[1]).close()",
                               seen.db], capture_output=True, text=True)
        seen.append("free" if done.returncode == 0 else done.stderr[-200:])
        real(self, *args, **kwargs)

    monkeypatch.setattr(BagFrame, "__init__", opening)
    return seen


def test_index_is_free_while_a_version_is_made(mgr, healthy_bag, index_when_a_bag_opens):
    """Would catch: "the index is in use" from every other command while
    add-version opens a hundred bags on a slow disk."""
    index_when_a_bag_opens.db = str(mgr.db_path)
    mgr.create("ds")
    mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))] * 2, topics=["/imu/data"])
    assert index_when_a_bag_opens == ["free", "free"]
    assert [v["version"] for v in mgr.get_dataset("ds")["versions"]] == ["1.0"]


def test_a_version_made_meanwhile_by_another_process_is_kept(mgr, healthy_bag, monkeypatch):
    from resurrector.core import dataset
    from resurrector.core.exceptions import DatasetExistsError

    mgr.create("ds")
    real = dataset._check_version_topics

    def slow(config):
        counts = real(config)
        monkeypatch.setattr(dataset, "_check_version_topics", real)
        other = DatasetManager(mgr.db_path)
        other.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], topics=["/joint_states"])
        other.close()
        return counts

    monkeypatch.setattr(dataset, "_check_version_topics", slow)
    with pytest.raises(DatasetExistsError):
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], topics=["/imu/data"])
    [(config,)] = mgr.conn.execute("SELECT config_json FROM dataset_versions").fetchall()
    assert json.loads(config)["topics"] == ["/joint_states"]


def test_index_is_free_during_an_export(mgr, tmp_dir):
    """Would catch: "the index is in use" from every other command for the
    hours a LeRobot export can take. Another process opens the index for
    writing while a bag is being written."""
    import subprocess
    import sys

    bags = [generate_bag(tmp_dir / f"{n}.mcap", BagConfig(duration_sec=0.5)) for n in "ab"]
    mgr.create("ds")
    mgr.create_version("ds", "1.0", [BagRef(path=str(b)) for b in bags], topics=["/imu/data"])
    seen = []

    def other_process(i, n, name):
        code = ("import sys, duckdb; c = duckdb.connect(sys.argv[1]); "
                "c.execute(\"UPDATE datasets SET description = 'from elsewhere'\"); c.close()")
        done = subprocess.run([sys.executable, "-c", code, str(mgr.db_path)], capture_output=True, text=True)
        seen.append((i, n, name, done.returncode, done.stderr[-300:]))

    out = mgr.export_version("ds", "1.0", tmp_dir / "out", on_bag=other_process)
    assert seen == [(1, 2, "a.mcap", 0, ""), (2, 2, "b.mcap", 0, "")]
    ds = mgr.get_dataset("ds")
    assert ds["description"] == "from elsewhere"
    # And the manifest still ends up in the index.
    stored = mgr.conn.execute("SELECT manifest_json FROM dataset_versions").fetchone()[0]
    assert json.loads(stored) == json.loads((out / "manifest.json").read_text())


def test_export_is_whole_when_the_index_is_busy_at_the_end(mgr, healthy_bag, tmp_dir, monkeypatch, caplog):
    import subprocess
    import sys

    from resurrector.core import dataset

    monkeypatch.setattr(dataset, "_REOPEN_WAIT_SEC", 0.2)
    mgr.create("ds")
    mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], topics=["/imu/data"])
    code = "import sys, duckdb; c = duckdb.connect(sys.argv[1]); print('open', flush=True); sys.stdin.read()"
    others = []

    def hold(i, n, name):
        p = subprocess.Popen([sys.executable, "-c", code, str(mgr.db_path)], stdin=subprocess.PIPE,
                             stdout=subprocess.PIPE, text=True)
        assert p.stdout.readline().strip() == "open"
        others.append(p)

    try:
        out = mgr.export_version("ds", "1.0", tmp_dir / "out", on_bag=hold)
    finally:
        for p in others:
            p.communicate("")
    assert (out / "manifest.json").exists() and (out / "imu_data.parquet").exists()
    assert "The export is complete" in caplog.text and "has it open" in caplog.text


def test_export_is_whole_when_the_disk_is_full_at_the_end(mgr, healthy_bag, tmp_dir, monkeypatch, caplog):
    """Would catch: a finished export reported as failed, because the index
    couldn't grow (DuckDB raises a TransactionException for that)."""
    import duckdb

    from resurrector.core.dataset import DatasetManager

    mgr.create("ds")
    mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], topics=["/imu/data"])
    full = duckdb.TransactionException("TransactionContext Error: Failed to commit: No space left on device")

    class Full:
        def __init__(self, conn):
            self.conn = conn

        def execute(self, sql, *args):
            if sql.startswith("UPDATE dataset_versions"):
                raise full
            return self.conn.execute(sql, *args)

        def close(self):
            self.conn.close()

    real = DatasetManager._reopen

    def reopen(self):
        real(self)
        self._conn = Full(self._conn)

    monkeypatch.setattr(DatasetManager, "_reopen", reopen)
    out = mgr.export_version("ds", "1.0", tmp_dir / "out")
    assert (out / "manifest.json").exists() and (out / "imu_data.parquet").exists()
    assert "The export is complete, but the index doesn't hold its manifest: " in caplog.text
    assert "disk" in caplog.text and "has it open" not in caplog.text


class TestNamesThatDifferOnlyInCase:
    """v1 and V1 are one folder on macOS and Windows: exporting the second
    replaced the first one's files."""

    def test_refused_when_they_are_made(self, tmp_path):
        from resurrector.core.dataset import DatasetExistsError
        from resurrector.demo.sample_bag import BagConfig, generate_bag

        bag = generate_bag(tmp_path / "a.mcap", BagConfig(duration_sec=0.5))
        mgr = DatasetManager(tmp_path / "i.db")
        try:
            mgr.create("Pick")
            mgr.create_version("Pick", "v1", [BagRef(str(bag))])
            with pytest.raises(DatasetExistsError, match="There is a dataset 'Pick' already.*'pick' would export"):
                mgr.create("pick")
            with pytest.raises(DatasetExistsError, match="has a version 'v1' already.*'V1' would export"):
                mgr.create_version("Pick", "V1", [BagRef(str(bag))])
            with pytest.raises(DatasetExistsError, match="Dataset 'Pick' already has version 'v1'"):
                mgr.create_version("Pick", "v1", [BagRef(str(bag))])
        finally:
            mgr.close()

    def test_two_from_before_do_not_replace_each_other(self, tmp_path):
        from resurrector.core.exceptions import EarlierExportError
        from resurrector.core.output_folder import output_folder

        def put(version):
            with output_folder(tmp_path / "d", ["a.csv"], about={"dataset": "d", "version": version}) as folder:
                (folder / "a.csv").write_text(version)

        put("v1")
        put("v1")
        with pytest.raises(EarlierExportError, match="holds version v1 of dataset d"):
            put("V1")
        assert (tmp_path / "d" / "a.csv").read_text() == "v1"


class TestDatasetExportRoute:
    @pytest.fixture
    def client(self, tmp_dir, healthy_bag, monkeypatch):
        from fastapi.testclient import TestClient

        root = tmp_dir / "root"
        root.mkdir()
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_dir / "index.db"))
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(root.resolve()))
        monkeypatch.setenv("HOME", str(root.resolve()))
        monkeypatch.setenv("USERPROFILE", str(root.resolve()))
        shutil.copy(healthy_bag, root / "b.mcap")
        from resurrector.dashboard.api import app
        c = TestClient(app)
        assert c.post("/api/datasets", json={"name": "ds"}).status_code == 200
        r = c.post("/api/datasets/ds/versions", json={
            "version": "1.0", "bag_refs": [{"path": str(root / "b.mcap")}], "topics": ["/imu/data", "/tf"]})
        assert r.status_code == 200, r.text
        c.root = root.resolve()
        return c

    def test_tilde_is_the_home_folder(self, client):
        """Would catch: a folder literally named '~' in the server's start
        folder. And a relative path in the answer, which nobody can find."""
        r = client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": "~/ds_out"})
        assert r.status_code == 200, r.text
        assert r.json()["output"] == str(client.root / "ds_out" / "ds" / "1.0")
        assert (client.root / "ds_out" / "ds" / "1.0" / "imu_data.parquet").exists()
        assert not Path("~").exists()
        # The topic that has no messages is in the answer.
        assert r.json()["skipped_topics"] == [{"topic": "/tf", "reason": "no messages"}]
        assert [f["topic"] for f in r.json()["fields_left_out"]] == ["/imu/data"]  # the covariances

    def test_index_is_free_whenever_it_reads_a_bag(self, client, tmp_dir, index_when_a_bag_opens):
        """Would catch: `resurrector scan` told the index is in use by the
        dashboard, which is looking for the fields an export left out."""
        index_when_a_bag_opens.db = str(tmp_dir / "index.db")
        r = client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": str(client.root / "o")})
        assert r.status_code == 200, r.text
        assert len(index_when_a_bag_opens) == 2 and set(index_when_a_bag_opens) == {"free"}

    def test_pixels_no_table_holds(self, client):
        """Would catch: a version with a camera exported as Parquet, with a
        word about the pixels only in the server's log."""
        bag = client.root / "b.mcap"
        r = client.post("/api/datasets/ds/versions", json={
            "version": "2.0", "bag_refs": [{"path": str(bag)}], "topics": ["/imu/data", "/camera/rgb"]})
        assert r.status_code == 200, r.text
        r = client.post("/api/datasets/ds/versions/2.0/export", json={"output_dir": str(client.root / "o")})
        _, left = r.json()["fields_left_out"]
        assert (left["topic"], left["fields"]) == ("/camera/rgb", ["data"])
        assert "(the pixels)" in left["note"] and f"export-frames {bag} -t /camera/rgb" in left["note"]

    def test_a_warning_reaches_the_page(self, client):
        """Would catch: a bag modified since the version was made exported
        with the only word about it in the server's log."""
        r = client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": str(client.root / "o")})
        assert (r.json()["notes"], r.json()["replaced"]) == ([], False)
        os.utime(client.root / "b.mcap", (1e9, 1e9))
        r = client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": str(client.root / "o")})
        [note] = r.json()["notes"]
        assert "b.mcap was modified after version 1.0 of ds was made" in note and r.json()["replaced"] is True

    def test_two_bags_of_one_name(self, client):
        """Would catch: "/tf in run.mcap, run.mcap", and the command for the
        pixels naming one bag of the two."""
        refs = []
        for folder in ("run_a", "run_b"):
            (client.root / folder).mkdir()
            shutil.copy(client.root / "b.mcap", client.root / folder / "run.mcap")
            refs.append({"path": str(client.root / folder / "run.mcap")})
        r = client.post("/api/datasets/ds/versions", json={
            "version": "2.0", "bag_refs": refs, "topics": ["/camera/rgb", "/tf"]})
        assert r.status_code == 200, r.text
        body = client.post("/api/datasets/ds/versions/2.0/export", json={"output_dir": str(client.root / "o")}).json()
        assert [(s["topic"], s["bag"]) for s in body["skipped_topics"]] == [
            ("/tf", "run_a/run.mcap"), ("/tf", "run_b/run.mcap")]
        [left] = body["fields_left_out"]
        assert left["note"].endswith(
            f"export-frames {client.root}/run_a/run.mcap -t /camera/rgb (and the same for run_b/run.mcap)")

    def test_an_allowed_root_itself(self, client):
        """Would catch: 403 "outside the allowed roots" for a folder in the
        list it then prints."""
        r = client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": str(client.root)})
        assert r.status_code == 200, r.text
        r = client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": str(client.root.parent)})
        assert r.status_code == 403, r.text

    @pytest.mark.parametrize("empty", ["", "  "])
    def test_empty_output_folder(self, client, empty):
        r = client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": empty})
        assert r.status_code == 400 and r.json()["detail"].startswith("Enter an output folder"), r.text

    def test_another_versions_files_are_a_409_until_overwrite(self, client):
        out = client.root / "o"
        assert client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": str(out)}).status_code == 200
        client.delete("/api/datasets/ds/versions/1.0")
        r = client.post("/api/datasets/ds/versions", json={
            "version": "1.0", "bag_refs": [{"path": str(client.root / "b.mcap")}], "topics": ["/joint_states"]})
        assert r.status_code == 200, r.text
        r = client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": str(out)})
        assert r.status_code == 409, r.text
        assert r.json()["detail"]["kind"] == "output_in_use" and "imu_data.parquet" in r.json()["detail"]["message"]
        r = client.post("/api/datasets/ds/versions/1.0/export", json={"output_dir": str(out), "overwrite": True})
        assert r.status_code == 200, r.text
        assert [p.name for p in (out / "ds" / "1.0").glob("*.parquet")] == ["joint_states.parquet"]

    def test_names_with_a_slash(self, client):
        """Refused now; ones from an older release can be deleted (405 before)."""
        r = client.post("/api/datasets", json={"name": "a/b"})
        assert r.status_code == 400 and "letters, digits" in r.json()["detail"], r.text
        r = client.post("/api/datasets/ds/versions", json={
            "version": "2/0", "bag_refs": [{"path": str(client.root / "b.mcap")}]})
        assert r.status_code == 400, r.text
        import os
        m = DatasetManager(os.environ["RESURRECTOR_DB_PATH"])
        m.conn.execute("UPDATE datasets SET name = 'a/b'")
        m.conn.execute("UPDATE dataset_versions SET version = '2/0'")
        m.close()
        assert client.delete("/api/datasets/a%2Fb/versions/2%2F0").status_code == 200
        assert client.get("/api/datasets").json()["datasets"][0]["versions"] == []
        assert client.delete("/api/datasets/a%2Fb").status_code == 200
        assert client.get("/api/datasets").json()["datasets"] == []
