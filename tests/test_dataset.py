"""Tests for the Dataset layer."""

import json
import shutil
import tempfile
from pathlib import Path

import pytest

from tests.fixtures.generate_test_bags import generate_bag, BagConfig
from resurrector.core.dataset import (
    DatasetManager, BagRef, SyncConfig, DatasetMetadata,
)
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
            ref.pop("size"), ref.pop("fingerprint")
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
        assert read_listing(out)["skipped_topics"] == [
            {"topic": "/tf", "reason": "no messages", "bag": "run.mcap"}]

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

    def test_failure_removes_only_folders_it_created(self, mgr, healthy_bag, tmp_dir):
        from resurrector.core.exceptions import EmptyExportError

        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], topics=["/tf"])
        root = tmp_dir / "exports"
        with pytest.raises(EmptyExportError):
            mgr.export_version("ds", "1.0", str(root / "nested"))
        assert not root.exists()

    def test_existing_version_folder_is_kept(self, mgr, healthy_bag, tmp_dir):
        from resurrector.core.exceptions import EmptyExportError

        mgr.create("ds")
        mgr.create_version("ds", "1.0", [BagRef(path=str(healthy_bag))], topics=["/tf"])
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

    def test_an_older_version_exports_the_same_rows_as_before(self, mgr, tmp_dir, bag):
        """Would catch: the 50 ms every old version recorded, never applied to a held topic,
        emptying its columns on the next export of the same version."""
        import json

        import polars as pl
        self._export(mgr, tmp_dir, bag, SyncConfig("sample_and_hold", 50.0, "/a"))
        [text] = mgr.conn.execute("SELECT config_json FROM dataset_versions").fetchone()
        config = json.loads(text)
        del config["sync_config"]["tolerance_applies"]
        mgr.conn.execute("UPDATE dataset_versions SET config_json = ?", [json.dumps(config)])
        out = mgr.export_version("ds", "1.0", str(tmp_dir / "again"))
        assert pl.read_parquet(out / "synced.parquet")["b__position.0"].is_nan().sum() == 0
        assert "**Sync tolerance**: no limit" in (out / "README.md").read_text()

    def test_an_anchor_the_version_does_not_take_writes_nothing(self, mgr, tmp_dir, bag):
        with pytest.raises(ValueError, match="syncs to /imu, which isn't one of the topics"):
            self._export(mgr, tmp_dir, bag, SyncConfig("nearest", anchor="/imu"))
        assert not (tmp_dir / "out").exists()

    def test_negative_tolerance_is_refused_when_the_version_is_made(self, mgr, bag):
        mgr.create("ds")
        with pytest.raises(ValueError, match="tolerance_ms must be a number, 0 or more, got -5"):
            mgr.create_version("ds", "1.0", [BagRef(path=str(bag))], sync_config=SyncConfig("nearest", -5))
        assert mgr.get_dataset("ds")["versions"] == []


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

    @pytest.mark.parametrize("tolerance", [-1, "50"])
    def test_a_tolerance_that_is_no_tolerance_is_a_400(self, client, healthy_bag, tolerance):
        # Would catch: a 409 Conflict, or a 500 for text.
        client.post("/api/datasets", json={"name": "ds"})
        r = client.post("/api/datasets/ds/versions", json={
            "version": "1.0", "bag_refs": [{"path": str(healthy_bag)}],
            "sync_config": {"method": "nearest", "tolerance_ms": tolerance}})
        assert r.status_code == 400 and "0 or more" in r.json()["detail"], r.text

    def test_null_export_format_is_refused(self, client, healthy_bag):
        # Would catch: "export_format": null stored, failing only at export,
        # or refused with a 409 Conflict (InvalidDatasetVersionError is a
        # ValueError, and the route answered every ValueError with 409).
        client.post("/api/datasets", json={"name": "ds"})
        r = client.post("/api/datasets/ds/versions",
                        json={"version": "1.0", "bag_refs": [{"path": str(healthy_bag)}],
                              "export_format": None})
        assert r.status_code == 400, r.text
        assert "Unknown export format 'None'" in r.json()["detail"]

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
        assert r.json()["detail"].startswith(f"Invalid {field}:")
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
