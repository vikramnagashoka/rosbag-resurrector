"""Dataset — a named, versioned collection of bag slices for reproducible ML training.

A Dataset is the bridge between raw bag files and ML training pipelines.
It captures:
- Which bags (by path or ID)
- Which topics
- Time slices
- Sync configuration
- Export format and settings
- Metadata for publishing (HuggingFace dataset card, citation, license)
- A manifest of exact file hashes for reproducibility
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import shlex
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb

# Defined in core.exceptions with the other typed errors; imported here so
# ``from resurrector.core.dataset import DatasetExistsError`` keeps working.
from resurrector.core.bag_text import short_names
from resurrector.core.part import naming
from resurrector.core.paths import check_name, default_index_path, is_folder_name, user_path
from resurrector.core.topic_names import anchor_name, topic_list
from resurrector.core.units import NO_LIMIT, called, limit_as_json, number
from resurrector.ingest.indexer import connect_index, index_lock, next_id
from resurrector.ingest.scanner import recording_name
from resurrector.core.exceptions import (  # noqa: F401
    BagChangedError,
    DatasetExistsError,
    DatasetNotFoundError,
    EmptyExportError,
    InvalidDatasetVersionError,
    InvalidNameError,
    UndecodableTopic,
    UndecodableTopicError,
    UnreadableBagError,
    before_an_export,
    went_without,
)

if TYPE_CHECKING:
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.rows_taken import Rows

logger = logging.getLogger("resurrector.core.dataset")


@dataclass
class BagRef:
    """Reference to a bag file or a time-slice of one, used inside a dataset version.

    Attributes:
        path: Filesystem path to the source bag.
        topics: Topics to include from this bag, or ``None`` for all topics.
        start_time: Time-slice start, e.g. ``"10s"`` or ``5.0``. ``None`` = bag start.
        end_time: Time-slice end, same format. ``None`` = bag end.

    Example::

        BagRef(path="session_001.mcap")
        BagRef(path="long_run.mcap", topics=["/imu/data"], start_time="10s", end_time="60s")
    """
    path: str | os.PathLike[str]
    topics: list[str] | None = None  # None = all topics
    start_time: str | float | None = None  # time slice start
    end_time: str | float | None = None  # time slice end


@dataclass
class SyncConfig:
    """Sync configuration for a dataset version. Mirrors :meth:`BagFrame.sync`.

    Attributes:
        method: ``"nearest"`` / ``"interpolate"`` / ``"sample_and_hold"``.
        tolerance_ms: Largest time difference that counts as a match, in
            milliseconds. ``None`` is 50 for ``nearest``, no limit for the
            other two; ``math.inf`` is no limit for any of them.
        anchor: Anchor topic name. ``None`` picks the topic with the most
            messages.

    Example::

        SyncConfig(method="nearest", tolerance_ms=50.0, anchor="/joint_states")
    """
    method: str = "nearest"
    tolerance_ms: float | None = None
    anchor: str | None = None


@dataclass
class DatasetMetadata:
    """Optional dataset-card fields. Surfaced in the auto-generated README.

    Designed to map cleanly onto a HuggingFace Hub dataset card if you
    later publish there.

    Attributes:
        description: Free-text description of the dataset.
        license: SPDX-style license id. Empty (the default) means none was
            given, and the published card says so.
        citation: BibTeX or plain-text citation block.
        tags: Free-form tags for filtering / search.
        robot_type: e.g. ``"digit"``, ``"spot"``, ``"ur5"``.
        environment: e.g. ``"warehouse"``, ``"home"``, ``"lab"``.
        task: What the robot was told to do, e.g. ``"pick up the cube"``.
            LeRobot and RLDS versions store it on every frame.

    Example::

        DatasetMetadata(
            description="Pick-and-place across April",
            license="CC-BY-4.0",
            tags=["manipulation", "real-world"],
            robot_type="digit",
            task="pick up the cube",
        )
    """
    description: str = ""
    license: str = ""
    citation: str = ""
    tags: list[str] = field(default_factory=list)
    robot_type: str = ""
    environment: str = ""
    task: str = ""


@dataclass
class DatasetVersion:
    """A specific version of a dataset."""
    version: str
    created_at: str
    bag_refs: list[BagRef]
    topics: list[str]
    sync_config: SyncConfig | None
    export_format: str
    downsample_hz: float | None
    metadata: DatasetMetadata
    manifest: dict[str, str] = field(default_factory=dict)  # filename -> sha256


class DatasetManager:
    """Create, list, and export reproducible bag-derived datasets, stored in DuckDB.

    A dataset is a named container; each version pins a set of bags +
    sync/export config. On export, every output file is hashed into a
    ``manifest.json`` so the dataset is byte-for-byte reproducible.

    Args:
        db_path: Custom index DB. ``None`` uses ``RESURRECTOR_DB_PATH``, else
            ``<RESURRECTOR_HOME>/index.db`` (``~/.resurrector/index.db`` by default).
        wait_sec: How long to keep trying while another process has the index open.
        read_only: Only look datasets up, in an index that may not be written to.

    Example::

        from resurrector import DatasetManager, BagRef, SyncConfig
        mgr = DatasetManager()
        mgr.create("pick-place", "Pick-and-place runs April 2026")
        mgr.create_version(
            dataset_name="pick-place",
            version="1.0",
            bag_refs=[BagRef(path="session_001.mcap")],
            topics=["/imu/data", "/joint_states"],
            sync_config=SyncConfig(method="nearest", tolerance_ms=50),
            export_format="parquet",
        )
        mgr.export_version("pick-place", "1.0", "./out")
        mgr.close()
    """

    def __init__(self, db_path: str | Path | None = None, wait_sec: float = 0.0, read_only: bool = False):
        # Same rule as BagIndex (RESURRECTOR_DB_PATH, else RESURRECTOR_HOME/index.db),
        # so datasets and scanned bags share one index.
        self.db_path = user_path(db_path) if db_path else default_index_path()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn: duckdb.DuckDBPyConnection | None = connect_index(self.db_path, read_only, wait_sec)
        self._wait_sec = wait_sec
        if read_only:
            if self._conn.execute("SELECT 1 FROM duckdb_tables() WHERE table_name = 'datasets'").fetchone():
                return
            self._conn = connect_index(Path(":memory:"))  # one that scan made, without datasets
        with index_lock:
            self._init_schema()

    @property
    def conn(self) -> duckdb.DuckDBPyConnection:
        """The connection to the index, opened when next needed after
        :meth:`export_version` let go of it."""
        if self._conn is None:
            self._conn = connect_index(self.db_path, wait_sec=self._wait_sec)
        return self._conn

    def _reopen(self) -> None:
        """Open the index again after a :meth:`_release`, waiting a little
        longer for another process that has it open just now: the work done
        in between is worth it."""
        if self._conn is None:
            self._conn = connect_index(self.db_path, wait_sec=max(self._wait_sec, _REOPEN_WAIT_SEC))

    def _release(self) -> None:
        """Let other processes use the index until ``conn`` is next needed:
        an open DuckDB file refuses every other one."""
        if self._conn is not None:
            with index_lock:
                self._conn.close()
            self._conn = None

    def _init_schema(self):
        """Create dataset tables if they don't exist."""
        self.conn.execute("""
            CREATE SEQUENCE IF NOT EXISTS dataset_id_seq START 1
        """)
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS datasets (
                id INTEGER PRIMARY KEY,
                name VARCHAR UNIQUE NOT NULL,
                description VARCHAR DEFAULT '',
                created_at TIMESTAMP DEFAULT current_timestamp,
                updated_at TIMESTAMP DEFAULT current_timestamp
            )
        """)
        self.conn.execute("""
            CREATE SEQUENCE IF NOT EXISTS dataset_version_id_seq START 1
        """)
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS dataset_versions (
                id INTEGER PRIMARY KEY,
                dataset_id INTEGER NOT NULL,
                version VARCHAR NOT NULL,
                created_at TIMESTAMP DEFAULT current_timestamp,
                config_json VARCHAR NOT NULL,
                manifest_json VARCHAR DEFAULT '{}',
                metadata_json VARCHAR DEFAULT '{}',
                export_format VARCHAR DEFAULT 'parquet',
                UNIQUE(dataset_id, version)
            )
        """)

    def create(self, name: str, description: str = "") -> int:
        """Create a new (empty) dataset.

        Args:
            name: Unique dataset name.
            description: Free-text description shown in ``list_datasets``
                and the auto-generated README on export.

        Returns:
            The new dataset's integer id.

        Raises:
            DatasetExistsError: A dataset with this name exists, or one that
                differs only in upper and lower case (also a ``ValueError``).
            InvalidNameError: ``name`` can't be a folder name, such as
                ``a/b`` (also a ``ValueError``).

        Example::

            mgr.create("pick-place", "Pick-and-place runs April 2026")
        """
        check_name("dataset", name)
        # Checked before the INSERT, whose unique-constraint failure is a
        # duckdb.ConstraintException that names neither the fix nor the dataset.
        self._refuse_taken(name, None, "SELECT name FROM datasets")
        did = next_id(self.conn, "dataset_id_seq", "datasets")
        self.conn.execute(
            "INSERT INTO datasets (id, name, description) VALUES (?, ?, ?)",
            [did, name, description],
        )
        logger.info("Created dataset '%s' (id=%d)", name, did)
        return did

    def create_version(
        self,
        dataset_name: str,
        version: str,
        bag_refs: list[BagRef],
        topics: list[str] | None = None,
        sync_config: SyncConfig | None = None,
        export_format: str = "parquet",
        downsample_hz: float | None = None,
        metadata: DatasetMetadata | None = None,
        action_topics: list[str] | None = None,
        allow_any_action: bool = False,
    ) -> int:
        """Pin a set of bags + sync / export settings to a named version.

        The dataset must already exist (call :meth:`create` first). The
        version captures everything needed to re-materialize the same
        data later: bag paths (with each bag's size, time and fingerprint,
        so an export of a bag that changed is refused), topic filter, time
        slices, sync method, export format, downsampling. No data is
        written to disk yet — call :meth:`export_version` for that. The
        index is closed while the bags are looked at.

        Args:
            dataset_name: The dataset's name (must exist).
            version: Version label (``"1.0"``, ``"2026-04-28"``). It names
                the export's folder, so not ``a/b``.
            bag_refs: List of :class:`BagRef` — bags to include, with optional
                per-bag topic filter and time slice.
            topics: Default topic filter applied if a ``BagRef`` doesn't
                specify its own. ``None`` means all topics.
            sync_config: Optional :class:`SyncConfig` to time-align the
                included topics on export.
            export_format: Format used at materialization time. Supports
                anything :class:`Exporter` does — ``parquet``, ``hdf5``,
                ``lerobot``, ``rlds``, etc.
            downsample_hz: Resample rate applied at export time.
            metadata: Optional :class:`DatasetMetadata` published with
                the dataset (auto-README, citation, license, etc.). Its
                ``task`` is the instruction on every LeRobot frame and RLDS
                step.
            action_topics: ``lerobot`` and ``rlds``: topics whose fields are
                the ``action`` instead of the observation.
            allow_any_action: Take an action topic that is refused otherwise
                (``NotAnActionError``), because an action has no place for
                its data: the action is then what else is in the message,
                such as a picture's height and width, or isn't there.

        For ``export_format="lerobot"`` and ``"rlds"`` the version exports as
        one dataset with one episode per bag. LeRobot episodes all have the
        same features, so its bags can't take different topics; it does its
        own time alignment (no ``sync_config``), and ``downsample_hz`` is
        the integer fps (default 30).

        Returns:
            The new version's integer id.

        Raises:
            DatasetNotFoundError: ``dataset_name`` does not exist (also a
                ``KeyError``).
            DatasetExistsError: The dataset already has this version, or one
                that differs only in upper and lower case (also a
                ``ValueError``).
            InvalidDatasetVersionError: A bag path doesn't exist, a bag
                doesn't have a topic, or ``export_format`` or
                ``sync_config.method`` is unknown (also a ``ValueError``).
            InvalidNameError: ``version`` can't be a folder name (also a
                ``ValueError``).
            UnreadableBagError: A bag isn't an MCAP file, or was cut off
                mid-write (also a ``ValueError``).
            TypeError: One text where a list belongs (``topics``, ``tags``),
                or a ``metadata`` field that isn't text.
            EmptyExportError: No bag has a row to export: no messages on the
                topics in its time range, or none on the anchor (also a
                ``ValueError``).
            LargeTopicError: ``numpy``: a table would have over
                ``NUMPY_HARD_CAP`` rows.
            NotAnActionError: One of the ``action_topics`` has data that an
                action has no place for, or none has a value where the
                dataset has rows (also a ``ValueError``).
            ValueError: No bags, an empty list of topics, a negative ``sync_config.tolerance_ms``, an
                anchor that isn't one of a bag's topics, a rate that
                isn't above 0 (for LeRobot, a whole number), a time that
                isn't one or is negative, bags of a LeRobot version that take
                different topics, or episodes with an action and no
                observation (see :func:`~resurrector.core.export.with_action_topics`).

        Nothing is stored when any of these is raised. A warning says what
        would stop the export as things are now: a message type that can't be
        decoded, or an extra that isn't installed.

        Example::

            mgr.create_version(
                dataset_name="pick-place",
                version="1.0",
                bag_refs=[
                    BagRef(path="session_001.mcap"),
                    BagRef(path="session_002.mcap", start_time="10s", end_time="60s"),
                ],
                topics=["/imu/data", "/joint_states"],
                sync_config=SyncConfig(method="nearest", tolerance_ms=50),
                export_format="parquet",
                downsample_hz=50,
            )
        """
        from resurrector.core.export import EXPORT_FORMATS, check_fps, dependency_error, warn_unused
        from resurrector.core.sync import SYNC_METHODS, effective_tolerance_ms
        from resurrector.core.transforms import check_rate

        check_name("version", version)
        self._check_new_version(dataset_name, version)
        _check_given(bag_refs, sync_config, metadata)
        topics = topic_list(topics)
        action_topics = topic_list(action_topics, "action_topics", may_be_empty=True) or []
        bag_refs = [replace(br, path=os.fspath(br.path), topics=topic_list(br.topics)) for br in bag_refs]
        # Each of these would otherwise be stored and fail only at export.
        missing = [br.path for br in bag_refs if not user_path(br.path).exists()]
        format_ok = export_format in EXPORT_FORMATS
        sync_ok = sync_config is None or sync_config.method in SYNC_METHODS
        if missing or not format_ok or not sync_ok:
            # As text: a None format or method (a dashboard POST with
            # null) is as unknown as a typo, and None means "fine" here.
            raise InvalidDatasetVersionError(
                missing,
                None if format_ok else str(export_format),
                None if sync_ok else str(sync_config.method),
            )
        if sync_config is not None and sync_config.tolerance_ms is not None:
            tolerance_ms = effective_tolerance_ms(sync_config.method, sync_config.tolerance_ms)
            sync_config = replace(sync_config, tolerance_ms=limit_as_json(tolerance_ms))
        if downsample_hz is not None:
            check_rate(downsample_hz, "The downsample rate")
            if export_format == "lerobot":
                check_fps(downsample_hz, called("downsample_hz"))

        self._release()  # opening the bags can take a while
        config = {
            "bag_refs": [
                {
                    # Absolute, so the version exports from any folder.
                    "path": str(user_path(br.path).absolute()),
                    "topics": br.topics,
                    "start_time": br.start_time,
                    "end_time": None if br.end_time == math.inf else br.end_time,
                    **bag_stamp(user_path(br.path)),
                    **_missing_part(user_path(br.path)),
                }
                for br in bag_refs
            ],
            "topics": topics,
            # Also says that 0.10 or later made this version: see _settings_used.
            "action_topics": action_topics,
            "allow_any_action": allow_any_action,
            "sync_config": {
                "method": sync_config.method,
                "tolerance_ms": sync_config.tolerance_ms,
                "anchor": sync_config.anchor,
            } if sync_config else None,
            "export_format": export_format,
            "downsample_hz": downsample_hz,
        }
        counts, undecodable = _check_version_topics(config)
        names = short_names(br.path for br in bag_refs)
        warn_unused(
            export_format, max(counts), sync=sync_config is not None, action_topics=action_topics,
            allow_any_action=allow_any_action,
            version_bags=[names[br.path] for br, n in zip(bag_refs, counts) if n == 1],
        )
        if undecodable:
            anchor = sync_config.anchor if sync_config else None
            logger.warning(
                "An export of this version will stop at messages that can't be decoded: %s. %s a version %s.",
                "; ".join(f"{t.topic} ({t.message_type}: {t.reason})" for t in undecodable.values()),
                before_an_export(undecodable.values()), "with another anchor" if anchor in undecodable else "without them")
        if error := dependency_error(export_format):
            logger.warning("An export of this version will stop as things are now: %s", error)
        self._reopen()
        dataset_id = self._check_new_version(dataset_name, version)  # as it is now

        vid = next_id(self.conn, "dataset_version_id_seq", "dataset_versions")
        self.conn.execute("""
            INSERT INTO dataset_versions (id, dataset_id, version, config_json, metadata_json, export_format)
            VALUES (?, ?, ?, ?, ?, ?)
        """, [vid, dataset_id, version, json.dumps(config, default=_plain), json.dumps(vars(metadata) if metadata else {}), export_format])

        self.conn.execute(
            "UPDATE datasets SET updated_at = current_timestamp WHERE id = ?",
            [dataset_id],
        )

        logger.info("Created version '%s' for dataset '%s'", version, dataset_name)
        return vid

    def _check_new_version(self, dataset_name: str, version: str) -> int:
        """The dataset's id, or an error if it doesn't exist or has ``version``."""
        ds = self._get_dataset_by_name(dataset_name)
        if ds is None:
            raise DatasetNotFoundError(dataset_name)
        self._refuse_taken(
            dataset_name, version, "SELECT version FROM dataset_versions WHERE dataset_id = ?", [ds["id"]])
        return ds["id"]

    def _refuse_taken(self, name: str, version: str | None, known: str, params: list = []) -> None:
        """Raise if the query ``known`` finds the new name, or one that is
        the same folder on a disk that doesn't tell upper from lower case."""
        new = name if version is None else version
        same = [n for (n,) in self.conn.execute(known, params).fetchall() if n.casefold() == new.casefold()]
        if same:
            raise DatasetExistsError(name, version, taken=new if new in same else same[0])

    def export_version(
        self,
        dataset_name: str,
        version: str,
        output_dir: str = "./datasets",
        *,
        overwrite: bool = False,
        skip_undecodable: bool = False,
        on_bag: Callable[[int, int, str], None] | None = None,
    ) -> Path:
        """Materialize a dataset version to disk with manifest, README, and config.

        Reads each bag listed in the version (applying per-bag time slice
        if any), runs the recorded sync / downsample / format settings,
        and writes the result to ``<output_dir>/<dataset_name>/<version>/``.
        ``lerobot`` and ``rlds`` versions write one dataset with an episode
        per bag. Any other version with several bags gets one subdirectory
        per bag, named by :func:`bag_folder_names`, each holding what a
        single-bag export writes. A bag with no messages in its selected
        topics and range is skipped with a warning, in every format.

        The index is only open while the version is read and while the
        manifest is stored, so other commands and the dashboard keep working
        during a long export.

        A version made before 0.10.0 exports the rows and values it did
        then, so a setting it recorded and 0.9.0 didn't apply (a sync
        tolerance or anchor, a time range with one end) still isn't
        applied; a warning names it.

        The files appear in the version's folder once all are written, and
        replace those its earlier export wrote; if the export fails or is
        stopped, the folder is as it was.

        Side effects:
          - Writes data files in the requested format
          - Writes ``manifest.json`` (SHA256 of every data file) for
            reproducibility
          - Writes ``dataset_config.json`` (the settings used, with the sync's
            tolerance and anchor also when the version left them open, and as
            ``not_applied`` those it recorded and didn't use)
          - Writes ``README.md`` (auto-generated, HuggingFace-card-friendly)

        Args:
            dataset_name: Existing dataset's name.
            version: Existing version label.
            output_dir: Parent directory for the export.
            overwrite: Replace files there that were changed since the
                earlier export or that no export wrote, and remove those of
                an earlier export that this one doesn't write, instead of
                raising.
            skip_undecodable: Leave out topics whose message type can't be
                decoded, with a warning, instead of raising.
            on_bag: Called before each bag is written, with its number (from
                1), how many there are, and its file name.

        Returns:
            ``Path`` to the version's output directory. Its
            ``.resurrector-export.json`` lists the files written and, as
            ``skipped_topics``, the topics a bag has nothing to write of.

        Raises:
            DatasetNotFoundError: The dataset or version doesn't exist
                (also a ``KeyError``).
            BagChangedError: A bag isn't the file it was when the version
                was made: its size or first megabyte differs (also a
                ``ValueError``). If only its modification time does, a
                warning says so and the export goes ahead.
            EarlierExportError: The folder holds files that were changed
                since the earlier export or that no export wrote, or an
                export with files this one doesn't write (also a
                ``FileExistsError``).
            ImportError: The export format's optional dependency is
                missing.
            InvalidNameError: The dataset or version was made before names
                were checked, and has one that can't be a folder.
            TopicNotFoundError: A bag lacks one of the version's topics.
            UndecodableTopicError: A topic's message type can't be decoded
                and ``skip_undecodable`` is False.
            UnreadableBagError: A bag isn't an MCAP file, or was cut off
                mid-write (also a ``ValueError``).
            EmptyExportError: No bag has any messages to export.
            EpisodeMismatchError: ``lerobot``: the bags don't have the same
                fields and image sizes (also a ``ValueError``).
            ValueError: The version's sync anchor isn't one of the topics
                taken from a bag.

        Nothing is written when any of these is raised.

        Example::

            out = mgr.export_version("pick-place", "1.0", "./datasets")
            print(out)            # ./datasets/pick-place/1.0
        """
        from resurrector.core.dataset_readme import generate_dataset_readme, read_metadata
        from resurrector.core.export import (
            check_actions,
            export_about,
            export_names,
            export_tables,
            left_out_of,
            require_export_dependencies,
        )
        from resurrector.core.output_folder import output_folder
        from resurrector.core.topic_names import each_clash_once
        from resurrector.core.units import settings_of_a_new_version

        ds = self._get_dataset_by_name(dataset_name)
        if ds is None:
            raise DatasetNotFoundError(dataset_name)

        ver = self._get_version(ds["id"], version)
        if ver is None:
            raise DatasetNotFoundError(dataset_name, version)
        for kind, name in (("dataset", dataset_name), ("version", version)):
            if not is_folder_name(name):
                raise InvalidNameError(kind, name)

        recorded, wrong = _usable(_read_config(ver["config_json"]))
        if wrong:
            raise ValueError(f"Version {version!r} of {dataset_name!r} can't be exported: {'; '.join(wrong)}. Versions "
                             f"from before 0.10.0 weren't checked. Make a new one with a value that works.")
        config, notes = _settings_used(recorded)
        metadata = read_metadata(_read_config(ver["metadata_json"] or "{}"))
        if not metadata.get("description") and ds["description"]:
            metadata["description"] = ds["description"]
        export_format = config.get("export_format", "parquet")
        self._release()
        if "action_topics" not in recorded:
            logger.warning(
                "Version %s of %s was made before 0.10.0, so it exports with 0.9.0's rules, and any "
                "fields and topics 0.9.0 left out.%s", version, dataset_name, "".join(f" {n}" for n in notes))

        require_export_dependencies(export_format)
        for ref in config["bag_refs"]:
            _check_unchanged(ref, dataset_name, version)
            ref.pop("missing_part", None)  # as it is now
            ref |= _missing_part(Path(ref["path"]))
        with settings_of_a_new_version():
            episodes = _open_episodes(config, skip_undecodable)
            topics = list(dict.fromkeys(t for _, chosen in episodes for t in chosen))
            if skip_undecodable and export_format in ("lerobot", "rlds") and config.get("action_topics"):
                # Keep the original version intact. Only the surviving actions
                # go to the writer, its checks and the dataset card.
                config = {**config, "action_topics": [t for t in config["action_topics"] if t in topics]}
            check_actions(episodes, config.get("action_topics"), _rows(config, episodes),
                          config.get("allow_any_action") or False)

        synced = config.get("sync_config") is not None
        folders = None if export_format in ("lerobot", "rlds") else bag_folder_names(config["bag_refs"])
        if folders:
            writes = [f"{folder}/{name}" for folder, (_, chosen) in zip(folders, episodes)
                      for name in export_names(chosen, export_format, synced)]
        else:
            writes = export_names(topics, export_format, synced)
        output_path = user_path(output_dir) / dataset_name / version
        about = {**export_about(export_format, topics, [bf for bf, _ in episodes]),
                 "dataset": dataset_name, "version": version}
        with settings_of_a_new_version(), each_clash_once(), output_folder(
            output_path, [*writes, *_RECORD_FILES], overwrite=overwrite, alone=export_format == "lerobot",
            earlier=_files_of_an_older_export(output_path, recorded), about=about,
        ) as folder:
            about["skipped_topics"], no_data = self._write_version_data(
                config, metadata, dataset_name, version, episodes, folders, folder, on_bag, about,
            )
            about["tables"] = {
                f: t for name, (_, chosen) in zip(folders, episodes)
                for f, t in export_tables(chosen, export_format, synced, name).items()
            } if folders else export_tables(topics, export_format, synced)
            about["fields_left_out"] = left_out_of(episodes, export_format, about)
            manifest = {
                f.relative_to(folder).as_posix(): _file_sha256(f)
                for f in sorted(folder.rglob("*")) if f.is_file()
            }
            (folder / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
            record = _settings_record(recorded, config, about.get("sync"), episodes)
            (folder / "dataset_config.json").write_text(json.dumps({
                "name": dataset_name,
                "version": version,
                **record,
                "metadata": metadata,
                "created_at": ver["created_at"],
            }, indent=2, default=str), encoding="utf-8")
            generate_dataset_readme(
                output_path=folder,
                dataset_name=dataset_name,
                version=version,
                config=config,
                metadata=metadata,
                manifest=manifest,
                listing={**about, "sync": record["config"]["sync_config"]},
                no_data=no_data,
                not_synced=[i for i, (_, chosen) in enumerate(episodes) if len(chosen) < 2],
                notes=notes,
            )

        self._store_manifest(ver["id"], manifest)
        logger.info("Exported dataset '%s' v%s to %s", dataset_name, version, output_path)
        return output_path

    def _write_version_data(
        self,
        config: dict[str, Any],
        metadata: dict[str, Any],
        dataset_name: str,
        version: str,
        episodes: list[tuple["BagFrame", list[str]]],
        folders: list[str] | None,
        output_path: Path,
        on_bag: Callable[[int, int, str], None] | None,
        about: dict[str, Any],
    ) -> tuple[list[dict[str, str]], dict[int, dict[str, str]]]:
        """Write a version's data files into the empty folder ``output_path``
        (see :meth:`export_version` for the layout). Returns the topics with
        no data, bag by bag, and for each bag skipped, by its number, its
        topics with the reasons. ``about`` as in :meth:`Exporter._write`."""
        from resurrector.core.export import (
            Exporter, SyncUsed, bags_without_rows, episode_names, no_rows, shared_anchor, skipped_by_bag,
            topics_without_messages, why_empty,
        )

        export_format = config.get("export_format", "parquet")
        action_topics = config.get("action_topics") or []
        task = metadata.get("task") or ""
        sync_cfg = config.get("sync_config")
        settings = {
            "sync_method": sync_cfg["method"] if sync_cfg else "nearest",
            "sync_tolerance_ms": sync_cfg.get("tolerance_ms") if sync_cfg else None,
            "sync_anchor": sync_cfg.get("anchor") if sync_cfg else None,
            "downsample_hz": config.get("downsample_hz"),
        }
        synced = sync_cfg is not None
        used = SyncUsed(settings["sync_method"], settings["sync_tolerance_ms"])
        bags_without_rows(episodes, settings["sync_anchor"] if synced and export_format != "lerobot" else None)
        if synced and export_format != "lerobot" and settings["sync_anchor"] is None:
            settings["sync_anchor"] = shared_anchor(episodes, "bag")
        names = episode_names(episodes)

        # One dataset, one episode per bag; per-bag directories would make
        # N separate datasets.
        if export_format == "lerobot":
            from resurrector.core.lerobot_export import DEFAULT_FPS, write_lerobot

            written = write_lerobot(
                episodes, output_path,
                name=dataset_name,
                fps=int(config.get("downsample_hz") or DEFAULT_FPS),
                task=task or metadata.get("description") or dataset_name,
                action_topics=action_topics,
                allow_any_action=config.get("allow_any_action") or False,
                robot_type=metadata.get("robot_type") or None,
                on_bag=on_bag,
            )
            written.list_in(about)
            return skipped_by_bag(episodes, written.no_numbers), {
                i: topics_without_messages(*episodes[i]) for i in written.skipped}
        if export_format == "rlds":
            from resurrector.core.rlds_export import export_rlds

            skipped = export_rlds(
                episodes, output_path, sync=synced, task=task, action_topics=action_topics,
                allow_any_action=config.get("allow_any_action") or False, metadata=metadata, on_bag=on_bag,
                sync_boundary=_boundary(sync_cfg, episodes),
                on_anchor=lambda anchor, bag: used.anchors.update({bag: anchor}), **settings)
            about.update(used.as_listed())
            no_data = {i: why_empty(no_rows(*episodes[i], settings["sync_anchor"] if synced else None), *episodes[i])
                       for i in skipped}
            return skipped_by_bag(episodes, no_data), no_data

        # One directory per bag: exported into one directory, every bag
        # wrote the same file names and only the last bag's data survived.
        empty: dict[int, EmptyExportError] = {}
        left_out: dict[int, dict[str, str]] = {}
        for i, (bf, topics) in enumerate(episodes):
            if on_bag:
                on_bag(i + 1, len(episodes), names[i])
            folder = output_path / folders[i] if folders else output_path
            folder.mkdir(exist_ok=True)
            try:
                with naming(bag=names[i] if len(episodes) > 1 else ""):
                    left_out[i] = Exporter()._write(bf, topics, export_format, folder, name=version, sync=synced,
                                                    used=used, part=names[i],
                                                    sync_boundary=_boundary(sync_cfg, [(bf, topics)]), **settings)
            except EmptyExportError as e:
                if len(episodes) == 1:
                    raise
                folder.rmdir()
                logger.warning("%s Skipping that bag.", e)
                empty[i] = e
                left_out[i] = why_empty(e, bf, topics)
        if empty and len(empty) == len(episodes):
            topics = sorted({t for e in empty.values() for t in e.topics})
            anchor = next((e.anchor for e in empty.values() if e.anchor), None)
            raise EmptyExportError(topics, f"any of the {len(episodes)} bags", anchor)
        about.update(used.as_listed())
        return skipped_by_bag(episodes, left_out), {i: left_out[i] for i in empty}

    def _store_manifest(self, version_id: int, manifest: dict[str, str]) -> None:
        """Keep the manifest in the index too. The index may be open in
        another process just now, or its disk full; the export is whole
        without this."""
        from resurrector.ingest.indexer import index_problem

        try:
            self._reopen()
            self.conn.execute(
                "UPDATE dataset_versions SET manifest_json = ? WHERE id = ?", [json.dumps(manifest), version_id],
            )
        except duckdb.Error as e:
            why = (index_problem(self.db_path, e) or [str(e).partition("\n")[0]])[0]
            logger.warning("The export is complete, but the index doesn't hold its manifest: %s. The export's "
                           "manifest.json does.", why)

    def list_datasets(self) -> list[dict[str, Any]]:
        """Return every dataset in the index, with versions pre-populated.

        Returns:
            List of dicts with keys ``id``, ``name``, ``description``,
            ``created_at``, ``updated_at``, and ``versions`` (list of
            per-version dicts). Sorted by most-recently-updated first.

        Example::

            for ds in mgr.list_datasets():
                print(f"{ds['name']}: {len(ds['versions'])} version(s)")
        """
        rows = self.conn.execute(
            "SELECT * FROM datasets ORDER BY updated_at DESC"
        ).fetchall()
        cols = [desc[0] for desc in self.conn.description]
        results = []
        for row in rows:
            ds = dict(zip(cols, row))
            ds["versions"] = self._list_versions(ds["id"])
            results.append(ds)
        return results

    def get_dataset(self, name: str) -> dict[str, Any] | None:
        """Look up one dataset by name and return its versions.

        Returns:
            The dataset dict (with ``versions`` list) or ``None`` if not found.
        """
        ds = self._get_dataset_by_name(name)
        if ds is None:
            return None
        ds["versions"] = self._list_versions(ds["id"])
        return ds

    def delete_dataset(self, name: str) -> bool:
        """Remove a dataset and every version under it from the index.

        Does NOT touch any already-exported files on disk. Idempotent:
        deleting a non-existent dataset returns False rather than raising.

        Returns:
            True if the dataset was removed, False if it didn't exist.
        """
        ds = self._get_dataset_by_name(name)
        if ds is None:
            return False
        self.conn.execute("DELETE FROM dataset_versions WHERE dataset_id = ?", [ds["id"]])
        self.conn.execute("DELETE FROM datasets WHERE id = ?", [ds["id"]])
        return True

    def delete_version(self, name: str, version: str) -> bool:
        """Remove one version from a dataset (the dataset itself stays).

        Does NOT touch already-exported files on disk.

        Returns:
            True if the version was removed, False if dataset/version not found.
        """
        ds = self._get_dataset_by_name(name)
        if ds is None:
            return False
        v = self._get_version(ds["id"], version)
        if v is None:
            return False
        self.conn.execute(
            "DELETE FROM dataset_versions WHERE dataset_id = ? AND version = ?",
            [ds["id"], version],
        )
        return True

    def _get_dataset_by_name(self, name: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM datasets WHERE name = ?", [name]
        ).fetchone()
        if row is None:
            return None
        cols = [desc[0] for desc in self.conn.description]
        return dict(zip(cols, row))

    def _get_version(self, dataset_id: int, version: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM dataset_versions WHERE dataset_id = ? AND version = ?",
            [dataset_id, version],
        ).fetchone()
        if row is None:
            return None
        cols = [desc[0] for desc in self.conn.description]
        return dict(zip(cols, row))

    def _list_versions(self, dataset_id: int) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT version, created_at, export_format, config_json FROM dataset_versions "
            "WHERE dataset_id = ? ORDER BY created_at DESC",
            [dataset_id],
        ).fetchall()
        versions = []
        for version, created_at, export_format, text in rows:
            recorded, wrong = _usable(_read_config(text))
            versions.append({"version": version, "created_at": created_at, "export_format": export_format,
                             **_contents(_settings_used(recorded)[0]), "problem": "; ".join(wrong) or None})
        return versions

    def close(self):
        """Close the underlying DuckDB connection.

        Safe to call multiple times. Recommended at the end of a script.
        """
        if self._conn is not None:
            with index_lock:
                self._conn.close()


def _read_config(text: str) -> Any:
    """A version's stored config or metadata, as strict JSON has it: 0.9.0
    also stored ``Infinity`` (here ``"no limit"``) and ``NaN`` (as text)."""
    try:
        return json.loads(text, parse_constant=lambda name: NO_LIMIT if name == "Infinity" else name)
    except ValueError:
        return None


def _usable(recorded: Any) -> tuple[dict[str, Any], list[str]]:
    """A version's stored settings without those that no export can use, and
    what is wrong with each of these. Before 0.10.0, any value was stored."""
    from resurrector.core.export import EXPORT_FORMATS
    from resurrector.core.sync import SYNC_METHODS

    config, wrong = dict(recorded) if isinstance(recorded, dict) else {}, []

    def keep(settings: dict[str, Any], key: str, name: str, what: str, is_one: Callable[[Any], bool]) -> None:
        if settings.get(key) is not None and not is_one(settings[key]):
            wrong.append(f"its {name} is {settings[key]!r}, not {what}")
            settings[key] = None

    def names(value: Any) -> bool:
        return isinstance(value, list) and all(isinstance(t, str) for t in value)

    def rate(value: Any) -> bool:
        try:
            return number("rate", value, finite=True) >= 0  # 0.9.0 took 0 for none
        except ValueError:
            return False

    refs = config.get("bag_refs")
    if not isinstance(refs, list) or not all(isinstance(r, dict) and isinstance(r.get("path"), str) for r in refs):
        wrong.append(f"its bags are {refs!r}, not a list of paths" if config else "its settings can't be read")
        refs = [r for r in refs if isinstance(r, dict) and isinstance(r.get("path"), str)] if isinstance(refs, list) else []
    config["bag_refs"] = refs = [dict(r) for r in refs]
    for ref in refs:
        for key, name in (("start_time", "start time"), ("end_time", "end time")):
            keep(ref, key, f"{name} of {Path(ref['path']).name}", "a time", _is_time)
        keep(ref, "topics", f"list of topics of {Path(ref['path']).name}", "a list of names", names)
    keep(config, "topics", "list of topics", "a list of names", names)
    keep(config, "action_topics", "list of action topics", "a list of names", names)
    keep(config, "allow_any_action", "allow_any_action", "true or false", lambda v: isinstance(v, bool))
    keep(config, "downsample_hz", "downsample rate", "a number of Hz", rate)
    keep(config, "export_format", "format", f"one of {', '.join(EXPORT_FORMATS)}", lambda f: f in EXPORT_FORMATS)
    keep(config, "sync_config", "sync", "a method with its settings", lambda s: isinstance(s, dict))
    if config.get("sync_config"):
        config["sync_config"] = sync = {"method": "nearest", **config["sync_config"]}
        keep(sync, "method", "sync method", f"one of {', '.join(SYNC_METHODS)}", lambda m: m in SYNC_METHODS)
    if not (config.get("sync_config") or {}).get("method"):
        config["sync_config"] = None  # 0.9.0 took an empty one for none
    return config, wrong


def _is_time(value: Any) -> bool:
    from resurrector.core.bag_frame import _parse_time

    try:
        return value in ("", NO_LIMIT) or not isinstance(value, bool) and _parse_time(value) is not None
    except ValueError:
        return False


def _contents(config: dict[str, Any]) -> dict[str, Any]:
    """What a version holds, for lists of versions, from the settings its
    export uses. ``topics`` is every topic it names, for all bags or for one;
    None when a bag gives all it has. ``sync`` is None when nothing is
    aligned: LeRobot's frames have a grid of their own."""
    refs = config["bag_refs"]
    per_bag = [ref.get("topics") or config.get("topics") for ref in refs]
    states = {ref["path"]: _file_state(ref) for ref in refs}
    sync = config.get("sync_config")
    actions = (config.get("action_topics") or []) if config.get("export_format") == "rlds" else []
    if config.get("export_format") == "lerobot" or all(t and len({*t, *actions}) < 2 for t in per_bag):
        sync = None
    return {
        "bags": [ref["path"] for ref in refs],
        # Those the version can't be exported with: moved or deleted, and another recording in its place.
        **{state: [path for path, s in states.items() if s == state] for state in ("missing", "changed")},
        # Those that are part of a split recording with a file missing, each with what is.
        "incomplete": {ref["path"]: here["missing_part"] for ref in refs if (here := _missing_part(Path(ref["path"])))},
        "topics": sorted(set().union(*per_bag)) if all(per_bag) else None,
        "sync": sync and {k: sync.get(k) for k in ("method", "tolerance_ms", "anchor")},
        "downsample_hz": config.get("downsample_hz"),
    }


_REOPEN_WAIT_SEC = 5.0

# What an export writes beside a version's data.
_RECORD_FILES = ("manifest.json", "dataset_config.json", "README.md")


def bag_stamp(path: Path) -> dict[str, Any]:
    """A bag's size, times and change-detection fingerprint, as the index
    computes them (:mod:`resurrector.ingest.scanner`): enough to tell that
    another recording took its place, or may have. ``ctime_ns`` is when the
    file was written here, which no copy brings along (None on Windows)."""
    from resurrector.ingest.scanner import ROS2_BAG_MARKER, _fingerprint_fast, recording_ctime_ns

    if path.is_dir():
        # A rosbag2 folder: metadata.yaml changes with every recording. The
        # .mcap a .db3 was converted to may appear later, so it isn't counted.
        parts = sorted(path.rglob("*.db3")) or sorted(path.rglob("*.mcap"))
        marker = path / ROS2_BAG_MARKER
        size = sum(p.stat().st_size for p in parts)
        named = marker if marker.is_file() else parts[0] if parts else None
        return {"size": size, "fingerprint": f"{size}-{_fingerprint_fast(named) if named else ''}",
                "mtime_ns": max((p.stat().st_mtime_ns for p in parts), default=0),
                "ctime_ns": max((t for p in parts if (t := recording_ctime_ns(p))), default=None)}
    return {"size": path.stat().st_size, "fingerprint": _fingerprint_fast(path), "mtime_ns": path.stat().st_mtime_ns,
            "ctime_ns": recording_ctime_ns(path)}


def _missing_part(path: Path) -> dict[str, str]:
    """What a version and its export's ``dataset_config.json`` say of a bag
    that is part of a split recording with a file missing."""
    from resurrector.ingest.scanner import missing_note

    note = missing_note(path)
    return {"missing_part": note} if note else {}


def changed_since(ref: dict[str, Any], now: dict[str, Any] | None = None) -> str | None:
    """How a version's bag differs from what it was when the version was
    made: ``"gone"``, ``"replaced"`` (another size or first megabyte),
    ``"modified"`` (a new modification time), ``"touched"`` (the same time,
    but the file was put there, renamed, tagged or written since), or None."""
    path = Path(ref["path"])
    if not path.exists():
        return "gone"
    if "fingerprint" not in ref:
        return None  # made before 0.10.0, or written by hand
    now = now or bag_stamp(path)
    if now["fingerprint"] != ref["fingerprint"]:
        return "replaced"
    for time, how in (("mtime_ns", "modified"), ("ctime_ns", "touched")):
        if None not in (ref.get(time), now[time]) and ref[time] != now[time]:
            return how
    return None


def _file_state(ref: dict[str, Any]) -> str | None:
    """``"missing"``, ``"changed"`` (:func:`_check_unchanged` refuses it) or
    None, for lists. A copy can preserve the size and modification time.
    Skip the fingerprint only when the system's change time agrees too."""
    from resurrector.ingest.indexer import is_missing

    path = Path(ref["path"])
    if is_missing(path):
        return "missing"
    try:
        now = path.stat()
        if (path.is_file() and now.st_ctime_ns == ref.get("ctime_ns")
                and (now.st_size, now.st_mtime_ns) == (ref.get("size"), ref.get("mtime_ns"))):
            return None
        return "changed" if changed_since(ref) == "replaced" else None
    except OSError:  # one this user may not read
        return None


def _check_unchanged(ref: dict[str, Any], dataset: str, version: str) -> None:
    """Raise if a version's bag isn't the file it was when the version was
    made. The fingerprint covers its size and first megabyte: hashing all of
    it costs 2 to 3 s per GB, for each bag, both when the version is made and
    when it is exported. So a bag that only has a new time, by a copy or by
    an edit further in, gets a warning."""
    how = changed_since(ref)
    if how == "replaced":
        raise BagChangedError(ref["path"], dataset, version)
    if how in ("modified", "touched"):
        logger.warning(
            "%s was %s after version %s of %s was made. Its size and first megabyte are the same, and the "
            "rest wasn't compared, so unless it is %sthe same recording, this export can differ from "
            "earlier ones.", ref["path"], "modified" if how == "modified" else "copied there, renamed or tagged",
            version, dataset, "a copy of " if how == "modified" else "",
        )


def _ref_topics(config: dict[str, Any], ref: dict[str, Any], bf) -> list[str]:
    return list(ref.get("topics") or config.get("topics") or bf.topic_names)


def _open_bag(ref: dict[str, Any]) -> "BagFrame":
    """The bag of a version, cut to its time range."""
    from resurrector.core.bag_frame import BagFrame, TimeslicedBagFrame, _parse_time

    bf = BagFrame(ref["path"])
    try:
        bf.metadata  # reads the MCAP summary, where a file that isn't one fails
    except UnreadableBagError as e:  # name it as the version does
        raise UnreadableBagError(ref["path"], e.reason, e.why) from e
    # Either end may be open; 0 is a time, an empty text isn't one.
    start, end = (None if ref.get(k) in ("", NO_LIMIT) else ref.get(k) for k in ("start_time", "end_time"))
    if ref.get("end_excluded"):
        return TimeslicedBagFrame(bf, _parse_time(start), _parse_time(end))
    return bf.time_slice(start, end) if start is not None or end is not None else bf


def _check_lerobot_topics(config: dict[str, Any]) -> None:
    """Raise ValueError if a LeRobot version's bags take different topics."""
    if config.get("export_format") != "lerobot":
        return
    # Two slices of the same path are separate episodes.
    chosen = [(ref["path"], ref.get("topics") or config.get("topics")) for ref in config["bag_refs"]]
    if len({frozenset(t) if t else None for _, t in chosen}) > 1:
        names = short_names(p for p, _ in chosen)
        shown = "; ".join(f"{names[p]}: {', '.join(t) if t else 'all'}" for p, t in chosen)
        raise ValueError(
            f"Every episode of a LeRobot dataset has the same features, so its bags can't take different "
            f"topics ({shown}). Give one list for the whole version: topics=[...] (--topic)."
        )


def _plain(value: Any) -> Any:
    """A NumPy number or a ``timedelta`` as JSON has it."""
    import numpy as np

    from resurrector.core.bag_frame import _parse_time

    if isinstance(value, np.timedelta64):
        # At nanosecond resolution .item() gives a count of ns, read back as seconds.
        return _parse_time(value)
    return value.item() if hasattr(value, "item") else _parse_time(value)


def _check_given(bag_refs: list[BagRef], sync_config: SyncConfig | None, metadata: DatasetMetadata | None) -> None:
    """Raise for no bags, and for a value of the wrong type: it would fail
    the export, or an error in Python's words would name nothing the caller gave."""
    if not isinstance(bag_refs, (list, tuple)) or not all(isinstance(br, BagRef) for br in bag_refs):
        raise TypeError(f"bag_refs must be a list of BagRef(...), not {bag_refs!r}.")
    if not bag_refs:
        raise ValueError(NO_BAGS)
    for br in bag_refs:
        if not isinstance(br.path, (str, os.PathLike)):
            raise TypeError(f"The path of a bag must be text, not {br.path!r}.")
    for name, value, kind in (("sync_config", sync_config, SyncConfig), ("metadata", metadata, DatasetMetadata)):
        if value is not None and not isinstance(value, kind):
            raise TypeError(f"{name} must be a {kind.__name__}(...), not {value!r}.")
    if sync_config is not None:
        anchor_name(sync_config.anchor)
    for name, value in (vars(metadata) if metadata else {}).items():
        if value is None:
            continue
        if name == "tags":
            if not isinstance(value, (list, tuple)) or not all(isinstance(t, str) for t in value):
                raise TypeError(f"The metadata's tags must be a list of texts, not {value!r}.")
        elif not isinstance(value, str):
            raise TypeError(f"The metadata's {name} must be text, not {value!r}.")


NO_BAGS = "The version has no bags. Give it at least one: bag_refs=[BagRef(...)] (--bag)."


def _check_anchor(config: dict[str, Any], ref: dict[str, Any], bf, topics: list[str]) -> None:
    """Raise if the topic a bag's others are synced to isn't one of ``topics``."""
    anchor = (config.get("sync_config") or {}).get("anchor")
    if anchor and config.get("export_format") != "lerobot" and len(set(topics)) > 1 and anchor not in topics:
        why, way_out = "", "that topic in it, or another anchor"
        if odd := bf.undecodable_topics([anchor]):
            why, way_out = f" and can't be decoded ({odd[0].message_type}: {odd[0].reason})", "another anchor"
        raise ValueError(
            f"The version syncs to {anchor}, which isn't one of the topics it takes from "
            f"{ref['path']} ({', '.join(topics)}){why}. Create a version with {way_out}."
        )


def _check_version_topics(config: dict[str, Any]) -> tuple[list[int], dict[str, UndecodableTopic]]:
    """How many topics a new version takes from each bag, and which of them
    can't be decoded. Raises if a bag can't be read,
    has no such time range, or lacks a topic or the anchor, if the episodes
    would have no observation beside the action, or if the export would have
    no rows or, for NumPy, too many."""
    from resurrector.core.export import bags_without_rows, check_actions, check_numpy_cap, check_times, with_action_topics
    from resurrector.core.lerobot_export import cameras, check_video_rate

    _check_lerobot_topics(config)
    anchor = (config["sync_config"] or {}).get("anchor")
    synced = config["sync_config"] is not None and config["export_format"] != "lerobot"
    unknown, episodes, undecodable, anchor_in = [], [], {}, {}
    for ref in config["bag_refs"]:
        bf = _open_bag(ref)
        # Its own times and length: a slice's are shorter.
        check_times(ref["start_time"] or None, ref["end_time"] or None, bf._recorded.duration_sec)
        known = set(bf.topic_names)
        anchor_in[ref["path"]] = anchor is None or anchor in known
        chosen = _ref_topics(config, ref, bf)
        missing = [t for t in dict.fromkeys([*chosen, *config["action_topics"]]) if t not in known]
        if missing:
            unknown.append((ref["path"], missing, bf.topic_names))
        else:
            chosen = with_action_topics(list(dict.fromkeys(chosen)), config["action_topics"], config["export_format"],
                                        config["sync_config"] is not None)
            _check_anchor(config, ref, bf, chosen)
            if config["export_format"] == "lerobot":
                check_video_rate(cameras(bf, chosen, config["action_topics"]), config["downsample_hz"] or 0)
            undecodable |= {t.topic: t for t in bf.undecodable_topics(chosen)}
            episodes.append((bf, chosen))
    if not unknown and not any(anchor_in.values()):  # LeRobot has no use for it, but it is a typo
        unknown = [(ref["path"], [anchor], _open_bag(ref).topic_names) for ref in config["bag_refs"][:1]]
    if unknown:
        raise InvalidDatasetVersionError(unknown_topics=unknown)
    try:
        bags_without_rows(episodes, anchor if synced else None)
    except EmptyExportError as e:
        raise EmptyExportError(e.topics, e.bag, e.anchor, outcome="the version wasn't made") from None
    check_actions(episodes, config["action_topics"], _rows(config, episodes), config["allow_any_action"])
    if config["export_format"] == "numpy":
        for bf, chosen in episodes:
            check_numpy_cap(bf, [anchor] if anchor and synced and len(chosen) > 1 else chosen, config["downsample_hz"])
    return [len(chosen) for _, chosen in episodes], undecodable


def _open_episodes(config: dict[str, Any], skip_undecodable: bool) -> list[tuple["BagFrame", list[str]]]:
    """Each bag of a version with the topics to export from it.

    Every bag is checked here, before any is written, so a topic missing
    from the last one doesn't fail an export that is nearly done.
    """
    from resurrector.core.export import check_anchor, check_export

    if not config["bag_refs"]:  # one from before that was checked
        raise ValueError(NO_BAGS)
    _check_lerobot_topics(config)
    export_format = config.get("export_format", "parquet")
    sync_cfg = config.get("sync_config")
    anchor = sync_cfg.get("anchor") if sync_cfg else None
    episodes = []
    names = short_names(ref["path"] for ref in config["bag_refs"])
    for ref in config["bag_refs"]:
        bf = _open_bag(ref)
        topics = _ref_topics(config, ref, bf)
        actions = list(config.get("action_topics") or []) if export_format in ("lerobot", "rlds") else []
        _check_anchor(config, ref, bf, [*topics, *actions])
        check_anchor(bf, anchor, [*topics, *actions], export_format, sync_cfg is not None)
        if skip_undecodable and (undecodable := bf.undecodable_topics([*topics, *actions])):
            gone = {t.topic for t in undecodable}
            topics = [t for t in topics if t not in gone]
            actions = [t for t in actions if t not in gone]
            if not topics:
                raise UndecodableTopicError(undecodable)
            logger.warning("%s", went_without(undecodable, names[ref["path"]]))
        episodes.append((bf, check_export(bf, topics, export_format, config.get("downsample_hz"),
                                          sync=sync_cfg is not None, anchor=anchor, action_topics=actions,
                                          allow_any_action=True)))  # checked together once the selection is known
    return episodes


def _files_of_an_older_export(folder: Path, config: dict[str, Any]) -> list[str]:
    """What an export of this version from before 0.10.0, which kept no
    listing, wrote into its folder: the files that still have the hash its
    ``manifest.json`` gives, and the three it wrote after them unless
    someone changed those later."""
    from resurrector.core.output_folder import read_listing

    if read_listing(folder):
        return []
    try:
        bags = json.loads((folder / "dataset_config.json").read_text(encoding="utf-8"))["config"]["bag_refs"]
        if [b["path"] for b in bags] != [b["path"] for b in config["bag_refs"]]:
            return []  # a dataset of this name with other bags
        manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
        ours = [
            name for name, sha in manifest.items()
            if (folder / name).is_file() and _file_sha256(folder / name) == sha
        ]
        written = (folder / "manifest.json").stat().st_mtime
        return ours + [n for n in _RECORD_FILES
                       if (folder / n).is_file() and abs((folder / n).stat().st_mtime - written) < 60]
    except (OSError, ValueError, AttributeError, TypeError, KeyError):
        return []


def _settings_used(recorded: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """The settings a version's export uses, from those it was made with, and
    what to tell the user about them.

    They are the same, but for a version made before 0.10.0. That one exports
    what 0.9.0 exported from it, which

    - matched ``nearest`` within 50 ms and to the topic with the most
      messages, whatever tolerance and anchor were recorded,
    - gave ``interpolate`` the first or last value outside a topic's time,
      except in a topic of over a million messages (:func:`_boundary`),
    - used a time range only if it had both ends and didn't start at 0, and
      left out a message at its very end,
    - gave every bag of a LeRobot version the version's topics, and rounded
      its rate to a whole number.
    """
    from resurrector.core.sync import tolerance_used

    if "action_topics" in recorded:  # 0.10.0 or later made it
        return recorded, []
    config = json.loads(json.dumps(recorded))
    config["downsample_hz"] = config.get("downsample_hz") or None
    lerobot = config.get("export_format") == "lerobot"
    ignored, notes = [], []
    if (sync := config.get("sync_config")) and not lerobot:
        if (tolerance := sync.get("tolerance_ms")) not in (None, 50, tolerance_used(sync["method"], None)):
            ignored.append("the sync tolerance of " + (
                f"{tolerance:g} ms" if isinstance(tolerance, (int, float)) else
                NO_LIMIT if tolerance == NO_LIMIT else repr(tolerance)))
        if sync.get("anchor"):
            ignored.append(f"the anchor {sync['anchor']}")
        sync.update(tolerance_ms=None, anchor=None)
        sync["boundary"] = "hold"
    names = short_names(ref["path"] for ref in config["bag_refs"])
    for ref in config["bag_refs"]:
        name = names[ref["path"]]
        if ref.get("start_time") and ref.get("end_time"):
            ref["end_excluded"] = True
        elif any(ref.get(k) not in (None, "") for k in ("start_time", "end_time")):
            ignored.append(f"the time range of {name}")
            ref.update(start_time=None, end_time=None)
        if lerobot and ref.get("topics") and ref["topics"] != config.get("topics"):
            ignored.append(f"the topics given for {name}")
            ref["topics"] = None
    if ignored:
        notes.append(f"0.9.0 didn't apply {', '.join(ignored)}, so this export doesn't either: make a new version "
                     f"for that.")
    if config.get("downsample_hz") and lerobot:
        config["downsample_hz"] = round(config["downsample_hz"]) or config["downsample_hz"]
    elif config.get("downsample_hz"):
        notes.append("Downsampling now keeps each topic's last message, so there can be a row more.")
    return config, notes


def _settings_record(
    recorded: dict[str, Any], used: dict[str, Any], sync: dict[str, Any] | None, episodes: list,
) -> dict[str, Any]:
    """What ``dataset_config.json`` says of an export's settings: ``config``,
    those that made its files, and ``not_applied``, those of the version that
    didn't. ``sync`` is what the listing says of the synced tables."""
    if sync and used["sync_config"]["method"] == "interpolate":
        from resurrector.core.export import episode_names

        edges = {name: _boundary(used["sync_config"], [episode]) for name, episode in zip(episode_names(episodes), episodes)}
        sync = {**sync, "boundary": edges if len(set(edges.values())) > 1 else next(iter(edges.values()))}
    made = {**used, "sync_config": sync}

    def dropped(stored: dict[str, Any], kept: dict[str, Any], keys: tuple[str, ...]) -> dict[str, Any]:
        return {k: stored[k] for k in keys if stored.get(k) not in (None, "", [], kept.get(k))}

    left = dropped(recorded, made, ("downsample_hz", "action_topics"))
    if stored := recorded.get("sync_config"):
        if not sync:
            left["sync_config"] = stored
        elif gone := dropped(stored, sync, ("tolerance_ms", "anchor")):
            left["sync_config"] = gone
    if refs := [{"path": r["path"], **gone} for r, u in zip(recorded["bag_refs"], used["bag_refs"])
                if (gone := dropped(r, u, ("start_time", "end_time", "topics")))]:
        left["bag_refs"] = refs
    return {"config": made, **({"not_applied": left} if left else {})}


def _boundary(sync_cfg: dict[str, Any] | None, episodes: list[tuple["BagFrame", list[str]]]) -> str:
    """What ``interpolate`` does outside a topic's time (see :func:`_settings_used`)."""
    from resurrector.core.bag_frame import LARGE_TOPIC_THRESHOLD

    if not sync_cfg or sync_cfg["method"] != "interpolate" or "boundary" not in sync_cfg:
        return "null"
    # 0.9.0 held the edges in its eager engine only.
    large = any(t.message_count > LARGE_TOPIC_THRESHOLD and t.name in topics
                for bf, topics in episodes for t in bf._recorded.topics)
    return "null" if large else sync_cfg["boundary"]


def _rows(config: dict[str, Any], episodes: list[tuple["BagFrame", list[str]]]) -> "Rows":
    """The settings of a version that decide the rows of its dataset."""
    from resurrector.core.rows_taken import Rows

    sync = config.get("sync_config") or {}
    return Rows(config.get("export_format", "parquet"), config.get("downsample_hz"), sync.get("method", "nearest"),
                sync.get("tolerance_ms"), sync.get("anchor"), _boundary(config.get("sync_config"), episodes))


def bag_folder_names(bag_refs: list[dict[str, Any]]) -> list[str] | None:
    """The subdirectory each bag of a multi-bag version exports into:
    ``000_<its name>``, ``001_<its name>``, ... in ``bag_refs`` order
    (the index keeps two bags with the same file name apart). None for a
    single bag, which exports straight into the version directory."""
    if len(bag_refs) < 2:
        return None
    return [
        f"{i:03d}_" + (re.sub(r"[^A-Za-z0-9_.-]+", "_", recording_name(Path(ref["path"]))) or "bag")
        for i, ref in enumerate(bag_refs)
    ]


def _file_sha256(path: Path) -> str:
    """Compute SHA256 hash of a file."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return h.hexdigest()


_FORMAT_LABELS = {"parquet": "Parquet", "hdf5": "HDF5", "zarr": "Zarr"}


def version_format_hint(
    name: str,
    formats: list[str],
    *,
    program: str = "resurrector",
    quote: Callable[[str], str] = shlex.quote,
) -> str:
    """What to do when exporting a version of dataset ``name`` failed with
    an :class:`~resurrector.core.export.ExportError` that suggests
    ``formats`` (its ``suggested_formats``, e.g. ``["parquet"]`` or
    ``["hdf5", "zarr"]``).

    ``resurrector dataset export`` and the dashboard's dataset-version
    export both show it. Neither can change the format: it is fixed when
    the version is added, so the way to another format is a new version.

    ``program`` starts the command and ``quote`` quotes the dataset name.
    The defaults suit the CLI, run from the user's own terminal; the
    dashboard passes the full path of this install and its shell's
    quoting, since a bare ``resurrector`` may not be on that PATH.
    """
    label = " or ".join(_FORMAT_LABELS.get(f, f) for f in formats)
    flags = " or ".join(f"-f {f}" for f in formats)
    if name.startswith("-"):
        # Quoting doesn't stop a leading dash reading as an option; "--"
        # does, so the positionals go after it.
        command = (f"{program} dataset add-version -b <bag> ... -f {formats[0]} "
                   f"-- {quote(name)} <new-version>")
    else:
        command = (f"{program} dataset add-version {quote(name)} "
                   f"<new-version> -b <bag> ... -f {formats[0]}")
    return (
        f"A dataset version's format is set when the version is added. To get "
        f"{label}, add a version with the same bags and settings and {flags}, "
        f"then export that version: {command}"
    )


def parquet_version_hint(name: str) -> str:
    """:func:`version_format_hint` for Parquet."""
    return version_format_hint(name, ["parquet"])
