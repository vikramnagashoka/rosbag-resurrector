"""Export bag data to ML-friendly formats.

Supports: Parquet, HDF5, CSV, NumPy, Zarr, LeRobot, RLDS.

Per the v0.4.0 performance contract, exports to the streaming-friendly
formats (Parquet, HDF5, CSV, Zarr, RLDS) write chunk-by-chunk so peak
memory is bounded by ``CHUNK_SIZE``. RLDS (:mod:`resurrector.core.rlds_export`)
goes through temporary files, because it keeps an episode in one record. With ``sync=True`` the synced
table streams too (:func:`resurrector.core.sync.iter_synchronize`); its
downsample grid carries across chunks, so the rows written match
downsampling the whole table. LeRobot goes through LeRobot's own writer
(:mod:`resurrector.core.lerobot_export`): input is streamed, but one
episode's frame grid is held in memory until LeRobot saves the episode. NumPy ``.npz`` is the
exception: the format can't be incrementally appended, so writing
requires materializing every column. We hard-cap NumPy export at
``NUMPY_HARD_CAP`` rows and raise :class:`LargeTopicError` past that
— users on bigger topics should use Parquet (which streams).

HDF5, Zarr and NumPy have no missing value for integers or Booleans,
and their arrays can't change dtype after the first chunk, so those
columns are written as float64 with NaN for a missing value (see
:class:`_NumpyColumns`); ``timestamp_ns`` stays int64. String columns
are written as text (variable-length UTF-8 in HDF5 and Zarr,
fixed-width unicode in ``.npz``) and a missing string as ``""``;
Parquet keeps nulls.

A topic's columns can change between chunks (a driver that starts
publishing JointState velocity late). Every writer keeps each row
aligned with its ``timestamp_ns``. HDF5, Zarr and NumPy write a column's
rows outside the chunks that carry it as its missing value, and fail a
column whose dtype has none (``timestamp_ns``, datetimes). CSV and
Parquet fix their columns from the first chunk: a column a later chunk
lacks is written empty / null there, a column that first appears later
is reported and left out. A Parquet column whose later values its type
can't hold gets one that holds all of them, or is reported and written as
null from that chunk on. No writer turns text into numbers or numbers
into text. RLDS keeps one feature type per column (see
:mod:`resurrector.core.rlds_export`). Reported columns raise :class:`ExportError` once
the file is written; HDF5, Zarr and NumPy leave them out of the file.
"""

from __future__ import annotations

import errno
import importlib.util
import itertools
import os
import platform
import re
import shutil
import sys
import zipfile
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Callable, Iterable, Iterator, Mapping, Sequence

import numpy as np
import polars as pl

from resurrector.core.bag_text import sec_text
from resurrector.core.capabilities import load_extra
from resurrector.core.invocation import command_prefix, quote_arg
from resurrector.core.part import naming, part_logger
from resurrector.core.paths import user_path
from resurrector.core.rows_taken import EpisodeRows, Rows, between, command_numbers
from resurrector.core.streaming import below_0, quietly, type_of_both
from resurrector.ingest.images import to_display, to_png, value_range
from resurrector.ingest.parser import described, parse_bag
from resurrector.core.exceptions import (
    AnchorNotSyncedError,
    DecodeFailedError,
    EmptyExportError,
    LargeTopicError,
    MissingExtraError,
    NotAnActionError,
    ResurrectorError,
    TopicNotFoundError,
    UndecodableTopicError,
    UnreadableBagError,
)
from resurrector.core.export_listing import some
from resurrector.core.stopping import HeldSignals
from resurrector.core.topic_names import (
    anchor_name, free_name, renamed, said_before, said_here, safe_names, say_once, topic_list,
)
from resurrector.core.transforms import check_rate
from resurrector.core.units import called, calling, number, whole_number

if TYPE_CHECKING:
    from resurrector.core.bag_frame import BagFrame

logger = part_logger("resurrector.core.export")

CHUNK_SIZE = 50_000

# NumPy .npz can't append; we have to hold every column in memory until
# the end. Past ~1 M rows the materialized arrays plus
# compression buffers easily exceed 1 GB. Refuse early with a clear
# error pointing to Parquet, which streams.
NUMPY_HARD_CAP = 1_000_000

# .npz text is fixed width, so one long value widens every row of its
# column (1 M rows x 300 characters is 1.2 GB). Past this size the
# writer warns and points to Parquet / Zarr; it still writes the column.
_NPZ_TEXT_WARN_BYTES = 256 * 2**20


def __getattr__(name: str):
    # ALL_EXPORTS_INSTALL was a constant pip command; the command now
    # depends on how this copy was installed, so it's computed on access.
    if name == "ALL_EXPORTS_INSTALL":
        from resurrector.core.invocation import extra_install_command
        return extra_install_command("all-exports")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

# Where tensorflow (the RLDS writer's dependency) publishes stable wheels,
# as (system, machine) -> newest Python with one. pyproject.toml's
# [all-exports] extra carries the same table as environment markers on its
# tensorflow lines, so pip never tries to build tensorflow where no wheel
# exists; tests/test_rlds_capability.py fails if the two drift. Python 3.14
# stays out until a stable cp314 wheel ships, because pip would otherwise
# fall back to a release candidate.
TENSORFLOW_PLATFORMS: Mapping[tuple[str, str], tuple[int, int]] = MappingProxyType({
    # tensorflow 2.21 ships cp310-cp313 here.
    ("Linux", "x86_64"): (3, 13),
    ("Linux", "aarch64"): (3, 13),
    ("Darwin", "arm64"): (3, 13),
    # CPython on Windows reports AMD64; uv's cross-platform resolver uses x86_64.
    ("Windows", "AMD64"): (3, 13),
    ("Windows", "x86_64"): (3, 13),
    # Intel macOS stopped at 2.16 (cp310-cp312), which pins numpy<2; the
    # extra caps tensorflow at <2.17 there.
    ("Darwin", "x86_64"): (3, 12),
})
# Low end of every range above: the package's own floor (requires-python),
# which every tensorflow release in the table also covers.
TENSORFLOW_MIN_PYTHON = (3, 10)

_MACOS_NAMES = {"x86_64": "Intel macOS", "arm64": "Apple-silicon macOS"}


def _platform_names(keys: Sequence[tuple[str, str]]) -> list[str]:
    """Readable names for platform-table keys, in order, without repeats.

    Linux machines share one name ("x86_64/aarch64 Linux"), and Windows'
    two spellings of x64 collapse into "x64 Windows".
    """
    linux = "/".join(machine for system, machine in keys if system == "Linux")
    names: list[str] = []
    for system, machine in keys:
        if system == "Linux":
            name = f"{linux} Linux"
        elif system == "Darwin":
            name = _MACOS_NAMES.get(machine, f"macOS {machine}")
        elif system == "Windows" and machine in ("AMD64", "x86_64"):
            name = "x64 Windows"
        else:
            name = f"{system} {machine}"
        if name not in names:
            names.append(name)
    return names


def describe_tensorflow_platforms(
    table: Mapping[tuple[str, str], tuple[int, int]],
) -> str:
    """Prose for where ``[all-exports]`` installs tensorflow, built from a
    platform table such as :data:`TENSORFLOW_PLATFORMS`. Platforms that
    share a newest Python share a clause, newest Python first."""
    by_max: dict[tuple[int, int], list[tuple[str, str]]] = {}
    for key, max_python in table.items():
        by_max.setdefault(max_python, []).append(key)
    low = "%d.%d" % TENSORFLOW_MIN_PYTHON
    clauses = []
    for (major, minor), keys in sorted(by_max.items(), reverse=True):
        *rest, last = _platform_names(keys)
        where = f"{', '.join(rest)} or {last}" if rest else last
        clauses.append(f"Python {low}-{major}.{minor} on {where}")
    return ", or ".join(clauses)


TENSORFLOW_WHERE = describe_tensorflow_platforms(TENSORFLOW_PLATFORMS)


def _running_platform() -> tuple[tuple[int, int], str, str]:
    """``(python, system, machine)`` for this interpreter, as pip's
    environment markers see it. Tests pin it to check other platforms."""
    return (sys.version_info[0], sys.version_info[1]), platform.system(), platform.machine()


def tensorflow_wheels_available(
    python: tuple[int, int] | None = None,
    system: str | None = None,
    machine: str | None = None,
) -> bool:
    """True when ``[all-exports]`` installs tensorflow on this interpreter.

    Each argument defaults to the running interpreter (``platform.system()``
    / ``platform.machine()``, the same values pip's markers read).
    """
    here_python, here_system, here_machine = _running_platform()
    python = tuple(python or here_python)
    max_python = TENSORFLOW_PLATFORMS.get((system or here_system, machine or here_machine))
    return max_python is not None and python[:2] <= max_python


def tensorflow_install_hint() -> str:
    """How to get tensorflow: the command that adds the extra to this
    install, or, where the extra can't install tensorflow on this
    interpreter, "Use <where>, then: <command>" (unless this install's
    installer can switch Python itself, e.g. ``uv tool install --python``).
    That second form is prose, so it belongs in messages and `doctor`'s
    fix lines, never in a capability's ``install_command``."""
    return _tensorflow_error().fix


def _tensorflow_error() -> MissingExtraError:
    needs = f"tensorflow, which {_tensorflow_gap()}"
    if tensorflow_wheels_available():
        return MissingExtraError("all-exports", "RLDS export", needs)
    _, system, machine = _running_platform()
    newest = TENSORFLOW_PLATFORMS.get((system, machine))
    return MissingExtraError("all-exports", "RLDS export", needs,
                             python="%d.%d" % newest if newest else None,
                             python_where=TENSORFLOW_WHERE)


def _zarr_error() -> MissingExtraError:
    return MissingExtraError("all-exports", "Zarr export", "the zarr package")


def _tensorflow_gap() -> str:
    # Phrased to follow "tensorflow, which ..." / "tensorflow ...".
    if tensorflow_wheels_available():
        return "isn't installed"
    (major, minor), system, machine = _running_platform()
    if system == "Darwin":
        where = _MACOS_NAMES.get(machine, f"macOS {machine}")
    else:
        where = f"{system} {machine}"
    return f"publishes no stable wheel for Python {major}.{minor} on {where}"


def tensorflow_missing_detail() -> str:
    """Why tensorflow is absent: not installed, or no wheel for this platform."""
    return f"tensorflow {_tensorflow_gap()}"


def _module_installed(name: str) -> bool:
    # find_spec locates the package without executing it; importing
    # tensorflow just to answer "is it there?" costs seconds.
    try:
        return importlib.util.find_spec(name) is not None
    except (ImportError, ValueError):
        return False


def export_dependency_problem(format: str) -> str | None:
    """Why ``format`` can't be exported with this install, or ``None``.

    Covers every format with an optional dependency: ``zarr`` and ``rlds``
    (``[all-exports]``) and ``lerobot`` (``[lerobot]``, which also needs
    Python 3.12+). Presence-only (``find_spec``), so it is cheap enough for
    every dashboard request and never imports tensorflow or LeRobot (and
    with it torch). A package that is present but fails to import passes
    here; :func:`require_export_dependencies` catches that for LeRobot.
    """
    error = dependency_error(format)
    return None if error is None else str(error)


def dependency_error(format: str) -> MissingExtraError | None:
    """The :class:`MissingExtraError` behind :func:`export_dependency_problem`
    (same presence-only check), for callers that raise it."""
    if format == "zarr" and not _module_installed("zarr"):
        return _zarr_error()
    if format == "rlds" and not _module_installed("tensorflow"):
        return _tensorflow_error()
    if format == "lerobot":
        from resurrector.core.lerobot_export import LEROBOT_MIN_PYTHON, missing_lerobot_error
        python, _, _ = _running_platform()
        if python < LEROBOT_MIN_PYTHON or not _module_installed("lerobot"):
            return missing_lerobot_error(python)
    return None


def require_export_dependencies(format: str) -> None:
    """Raise ``ImportError`` before any output is written if ``format``'s
    optional dependency is missing, so a failed export leaves no empty
    directory behind.

    For ``lerobot`` this also imports LeRobot's writer: the export is about
    to anyway, and a LeRobot that is installed but won't import (e.g.
    without its ``[dataset]`` extra) would otherwise fail only after a
    split or dataset export had created its directories.
    """
    error = dependency_error(format)
    if error is not None:
        raise error
    if format == "lerobot":
        from resurrector.core.lerobot_export import import_lerobot_dataset
        import_lerobot_dataset()


@dataclass(frozen=True)
class ExportPreset:
    """A named bundle of export settings for common workflows.

    Presets are convention-over-configuration shortcuts. User-supplied
    flags always override preset values, so a preset is a baseline,
    not a constraint.

    Attributes:
        name: Short identifier (used as the ``--preset`` flag value).
        format: Default export format (``parquet``, ``hdf5``, etc.).
        sync: Whether to time-align selected topics before export.
        sync_method: ``nearest`` / ``interpolate`` / ``sample_and_hold``.
        downsample_hz: Resample rate applied per chunk. ``None`` = native.
        topic_filter: Selector applied to ``bf.topic_names`` when the
            user doesn't pass ``--topics``. ``"images"`` / ``"non-images"``
            / ``None`` (no filter).
        description: One-line human-readable description (used in
            ``--help`` output and the dashboard preset dropdown).
        extras_required: Optional list of pip extras the format needs
            at runtime (e.g. ``["all-exports"]`` for zarr/rlds).
    """
    name: str
    format: str
    sync: bool
    sync_method: str
    downsample_hz: float | None
    topic_filter: str | None
    description: str
    extras_required: tuple[str, ...] = ()


# The ROS image message types we use to identify "image topics" for
# preset filtering. Kept in sync with resurrector.core.bag_frame.
_IMAGE_MESSAGE_TYPES = {
    "sensor_msgs/msg/Image",
    "sensor_msgs/msg/CompressedImage",
}


PRESETS: dict[str, ExportPreset] = {
    "lerobot": ExportPreset(
        name="lerobot",
        format="lerobot",
        sync=True,
        sync_method="nearest",
        downsample_hz=30.0,
        topic_filter=None,  # LeRobot wants images + state, all selected topics
        description=(
            "LeRobot-format dataset for robot-learning training. "
            "Resampled onto a uniform 30 fps grid, camera topics as video."
        ),
        extras_required=("lerobot",),
    ),
    "rlds": ExportPreset(
        name="rlds",
        format="rlds",
        sync=True,
        sync_method="nearest",
        downsample_hz=10.0,
        topic_filter=None,
        description=(
            "RLDS dataset for RT-2 / OpenX-style training, opened with "
            "tensorflow_datasets. Time-synced, 10 Hz, numbers and text only "
            "(no pixels)."
        ),
        extras_required=("all-exports",),
    ),
    "training-tabular": ExportPreset(
        name="training-tabular",
        format="parquet",
        sync=True,
        sync_method="nearest",
        downsample_hz=50.0,
        topic_filter="non-images",
        description=(
            "Numerical sensor data for classical ML. Parquet, time-synced "
            "at 50 Hz, image topics excluded."
        ),
    ),
    "camera-only": ExportPreset(
        name="camera-only",
        format="hdf5",
        sync=False,
        sync_method="nearest",
        downsample_hz=None,
        topic_filter="images",
        description=(
            "Image topics only: each frame's time, size and encoding at "
            "native rate, in HDF5. No pixels: `export-frames` writes those."
        ),
    ),
    "multimodal": ExportPreset(
        name="multimodal",
        format="zarr",
        sync=True,
        sync_method="nearest",
        downsample_hz=None,
        topic_filter=None,
        description=(
            "All topics, time-synced, in chunked Zarr. Numbers and text only "
            "(no pixels)."
        ),
        extras_required=("all-exports",),
    ),
}


def list_presets() -> list[ExportPreset]:
    """Return every named preset as a list (useful for the dashboard API)."""
    return list(PRESETS.values())


def resolve_preset(
    preset_name: str | None,
    *,
    format: str | None = None,
    sync: bool | None = None,
    sync_method: str | None = None,
    downsample_hz: float | None = None,
    topics: list[str] | None = None,
) -> dict:
    """Merge a named preset with user-supplied overrides.

    User-supplied values always win; the preset only fills holes. This
    is the "preset is a baseline, not a constraint" rule. Returns a
    dict with the resolved settings ready to pass to ``Exporter.export``.

    Args:
        preset_name: Name of a preset in ``PRESETS``, or ``None`` for
            no preset (returns the user's values verbatim, with sensible
            defaults for any missing).
        format / sync / sync_method / downsample_hz / topics: User-supplied
            values. ``None`` for any field means "use the preset's value
            if there is one, else the default".

    Returns:
        ``dict`` with keys: ``format``, ``sync``, ``sync_method``,
        ``downsample_hz``, ``topics`` (may be None — caller resolves to
        all-topics later), and ``topic_filter`` (the preset's filter, or
        None). Caller applies the topic_filter to bag_frame.topics if
        the user didn't pass explicit topics.

    Raises:
        ValueError: If ``preset_name`` is not in ``PRESETS``.
    """
    if preset_name is None:
        return {
            "format": format if format is not None else "parquet",
            "sync": sync if sync is not None else False,
            "sync_method": sync_method if sync_method is not None else "nearest",
            "downsample_hz": downsample_hz,
            "topics": topics,
            "topic_filter": None,
        }

    if preset_name not in PRESETS:
        available = ", ".join(sorted(PRESETS.keys()))
        raise ValueError(
            f"Unknown preset {preset_name!r}. Available: {available}"
        )

    preset = PRESETS[preset_name]
    return {
        "format": format if format is not None else preset.format,
        "sync": sync if sync is not None else preset.sync,
        "sync_method": sync_method if sync_method is not None else preset.sync_method,
        "downsample_hz": downsample_hz if downsample_hz is not None else preset.downsample_hz,
        "topics": topics,  # User's explicit topic list always wins
        "topic_filter": preset.topic_filter if topics is None else None,
    }


def chosen_topics(bag_frame: "BagFrame", resolved: Mapping[str, Any], preset: str | None) -> list[str]:
    """The topics of an export with the settings ``resolved`` (:func:`resolve_preset`):
    the ones given, else those the preset takes. ValueError when it takes none."""
    if resolved["topics"] is not None:
        return list(resolved["topics"])
    topic_filter = resolved["topic_filter"]
    topics = apply_topic_filter(bag_frame, topic_filter)
    if not topics and topic_filter:
        kind = {"images": "image", "non-images": "non-image"}.get(topic_filter, topic_filter)
        raise ValueError(
            f"The {preset!r} preset exports {kind} topics, and {bag_frame.path.name} has none "
            f"(topics: {', '.join(bag_frame.topic_names) or 'none'})."
        )
    return topics


def apply_topic_filter(
    bag_frame: "BagFrame",
    topic_filter: str | None,
) -> list[str]:
    """Apply a preset's ``topic_filter`` to a BagFrame's topic list.

    Args:
        bag_frame: The :class:`BagFrame` to filter.
        topic_filter: ``"images"`` (only image topics) / ``"non-images"``
            (only non-image topics) / ``None`` (all topics).

    Returns:
        Filtered list of topic names.
    """
    if topic_filter is None:
        return bag_frame.topic_names
    image_topic_names = {
        t.name for t in bag_frame.topics
        if t.message_type in _IMAGE_MESSAGE_TYPES
    }
    if topic_filter == "images":
        return [n for n in bag_frame.topic_names if n in image_topic_names]
    if topic_filter == "non-images":
        return [n for n in bag_frame.topic_names if n not in image_topic_names]
    raise ValueError(
        f"Unknown topic_filter {topic_filter!r}. "
        f"Expected 'images', 'non-images', or None."
    )


# ExportColumnFailure.kind: what went wrong, which decides what
# ExportError says about the column (see ExportError).
FAILURE_UNSTORABLE = "unstorable"
FAILURE_LATE_COLUMN = "late_column"
FAILURE_TYPE_CHANGE = "type_change"
FAILURE_NO_MISSING_VALUE = "no_missing_value"
FAILURE_OTHER = "other"

_SUFFIXES = {"parquet": ".parquet", "csv": ".csv", "hdf5": ".h5", "zarr": ".zarr", "numpy": ".npz"}
_FORMAT_BY_SUFFIX = {suffix: format for format, suffix in _SUFFIXES.items()}
# What an export writes at the top of its folder, .tfrecord from before 0.10.0.
EXPORT_SUFFIXES = (*_FORMAT_BY_SUFFIX, ".tfrecord")


@dataclass
class ExportColumnFailure:
    """One column that failed to serialize during export.

    ``kind`` is one of the ``FAILURE_*`` constants (see
    :class:`ExportError` for what each means per format); ``"other"``
    when nothing more specific applies. ``array_storable`` is False for a
    ``late_column`` failure whose type HDF5 and Zarr can't hold either
    (lists, structs, binary, datetimes), so the message doesn't send the
    user there.
    """
    column: str
    error_type: str
    message: str
    kind: str = FAILURE_OTHER
    array_storable: bool = True


class _ColumnError(Exception):
    """A column conversion failure that knows its reported error type
    and :class:`ExportColumnFailure` kind."""

    def __init__(self, error_type: str, kind: str, message: str):
        super().__init__(message)
        self.error_type = error_type
        self.kind = kind


def _column_failure(col: str, e: Exception, kind: str = FAILURE_OTHER) -> ExportColumnFailure:
    """The failure record for ``e``; ``kind`` unless ``e`` carries its own."""
    if isinstance(e, _ColumnError):
        return ExportColumnFailure(col, e.error_type, str(e), e.kind)
    return ExportColumnFailure(col, type(e).__name__, str(e), kind)


class ExportError(ResurrectorError):
    """Raised once a file is written when the chosen format couldn't
    write some columns. Every column not in ``failures`` is complete.

    What happened to a failed column depends on the format and on the
    failure's ``kind``:

    - HDF5, Zarr, ``.npz``: the column is removed from the file.
      ``unstorable``: no numeric or string array holds it (lists,
      structs, binary; datetimes in HDF5), and Parquet would store it.
      ``type_change``: a later chunk's values don't fit the dtype an
      earlier chunk set. ``no_missing_value``: rows where it is absent or
      null need a filler its dtype doesn't have (``timestamp_ns``,
      datetimes).
    - CSV: ``late_column``, first seen after the header was written from
      the first chunk; it is not in the file. HDF5 and Zarr add such
      columns when they can hold its type (``array_storable``).
    - Parquet: ``late_column`` as for CSV. ``type_change``: it stays in
      the file, null from the failing chunk on.
    - RLDS: ``type_change`` (text in one place, numbers in another) and
      ``unstorable`` (integers no 64-bit type holds): the column is not in
      the dataset. ``output`` is the dataset's folder.

    The message lists each column with its reason, says which columns
    are not in the file and which are in it without some values, that
    the export stopped at this file, and which format would keep the
    columns where one would: Parquet for ``unstorable``, HDF5 or Zarr for
    ``late_column``. It never suggests the format the file already is. The CLI and the dashboard show
    ``str(error)`` as it is.

    Where the file would have replaced an earlier export, which may have
    been whole, nothing is written and the message says so (:meth:`withhold`).
    The agent tools remove the files (:meth:`removed`).
    """

    def __init__(
        self, failures: list[ExportColumnFailure], output: Path, format: str | None = None, *, withheld: bool | str = False,
    ):
        self.failures = failures
        self.output = output
        self._format = format
        reasons = "\n".join(
            f"  - {f.column}: {f.error_type}: {f.message}" for f in failures
        )
        # Every caller (Exporter.export, splits, dataset versions, trim)
        # lets this propagate, so nothing after this file gets written.
        message = (
            f"{len(failures)} column(s) could not be written to {output}:\n"
            f"{reasons}\n"
            f"{self._file_sentence()} The export stopped there, so any later "
            "topics, splits or bags were not exported."
        ) if not withheld else (
            f"{len(failures)} column(s) could not be written:\n{reasons}\n" + (
                "The files were removed." if withheld == "removed" else
                f"Nothing was written, so the earlier export in {output} is as it was.")
        )
        for advice in self._advice():
            message += " " + advice
        super().__init__(message)

    def move(self, src: Path, dst: Path) -> None:
        """Name the file by where it is now: it was written in ``src``, which was moved to ``dst``."""
        self.__init__(self.failures, dst / Path(self.output).relative_to(src), self._format)

    def withhold(self, kept: Path) -> None:
        """Say that the file isn't there, because ``kept`` holds an earlier export."""
        self.__init__(self.failures, kept, self.format, withheld=True)

    def removed(self) -> None:
        """Say that there is no file, for a caller that keeps none that isn't whole."""
        self.__init__(self.failures, self.output, self.format, withheld="removed")

    @property
    def format(self) -> str | None:
        """The failed file's export format (``"parquet"``, ``"hdf5"``,
        ...), from its suffix; None if the suffix isn't an export's."""
        return self._format or _FORMAT_BY_SUFFIX.get(Path(self.output).suffix)

    def _kept(self, failure: ExportColumnFailure) -> bool:
        """True if the failed column is still in the file, without some
        of its values."""
        return self.format == "parquet" and failure.kind == FAILURE_TYPE_CHANGE

    def _file_sentence(self) -> str:
        kept = [f.column for f in self.failures if self._kept(f)]
        absent = [f.column for f in self.failures if not self._kept(f)]
        if not kept:
            where = "dataset" if self.format == "rlds" else "file"
            return f"These columns are not in that {where}; every other column is complete."
        if not absent:
            return (
                "These columns are in that file, but null from the row named "
                "above on; every other column is complete."
            )
        return (
            f"{_names(absent)} not in that file, and {_names(kept)} in it, but "
            "null from the row named above on; every other column is complete."
        )

    def _late(self) -> bool:
        """Whether HDF5 or Zarr would keep one of the columns that come late."""
        return any(f.kind == FAILURE_LATE_COLUMN and f.array_storable for f in self.failures)

    def _advice(self) -> list[str]:
        advice = []
        if self.suggests_parquet:
            advice.append(
                "To keep a column this format can't store, export to "
                "Parquet, which stores every column type."
            )
        if "hdf5" in self.suggested_formats:
            advice.append(
                "To keep a column that first appears after the first chunk, "
                "export to HDF5 or Zarr, which fill the rows before it with "
                "missing values."
            )
        return advice

    @property
    def suggested_formats(self) -> list[str]:
        """The formats the message suggests, in its order: ``"parquet"``
        when some column's type is one this format can't store
        (``unstorable``) and the file isn't Parquet; ``"hdf5"`` and
        ``"zarr"`` when some CSV or Parquet column first appears after the
        first chunk and its type is one they hold.
        Empty when no other format would keep the columns: Parquet can't
        add a late column either and fails the same type changes."""
        formats = []
        if self.format != "parquet" and any(
            f.kind == FAILURE_UNSTORABLE for f in self.failures
        ):
            formats.append("parquet")
        if self._late() and self.format not in ("hdf5", "zarr"):
            formats.extend(["hdf5", "zarr"])
        return formats

    @property
    def suggests_parquet(self) -> bool:
        """True when the message suggests Parquet (see
        :attr:`suggested_formats`)."""
        return "parquet" in self.suggested_formats


def _names(columns: list[str]) -> str:
    """``"a is"`` / ``"a and b are"`` / ``"a, b and c are"``."""
    if len(columns) == 1:
        return f"{columns[0]} is"
    return f"{', '.join(columns[:-1])} and {columns[-1]} are"


@dataclass
class ExportResult:
    path: Path
    rows_written: int
    failures: list[ExportColumnFailure] = field(default_factory=list)


class Exporter:
    """Lower-level export engine. Most users should call :meth:`BagFrame.export` instead.

    Use this directly if you want fine-grained control: per-topic
    streaming via :meth:`export_frames` / :meth:`export_video`, or
    custom orchestration where ``BagFrame.export`` doesn't quite fit.

    Chunk-streaming export paths keep peak memory near one chunk
    (``CHUNK_SIZE`` rows), regardless of total topic size, synced or not
    (below ``LARGE_TOPIC_THRESHOLD`` the eager sync engine loads the
    topics it aligns). Exceptions:
    ``numpy`` materializes per-topic and refuses topics over
    ``NUMPY_HARD_CAP`` (1 M rows); ``lerobot`` streams its input but holds
    one episode's frame grid in memory (LeRobot's writer buffers episodes).

    Example::

        from resurrector import BagFrame
        from resurrector.core.export import Exporter

        bf = BagFrame("experiment.mcap")
        Exporter().export(
            bag_frame=bf,
            topics=["/imu/data", "/joint_states"],
            format="parquet",
            output_dir="./out",
        )
    """

    @calling(tolerance_ms="sync_tolerance_ms", anchor="sync_anchor")
    def export(
        self,
        bag_frame: "BagFrame",
        topics: list[str],
        format: str = "parquet",
        output_dir: str = "./export",
        sync: bool = False,
        sync_method: str = "nearest",
        downsample_hz: float | None = None,
        task: str | None = None,
        action_topics: Sequence[str] = (),
        sync_tolerance_ms: float | None = None,
        sync_anchor: str | None = None,
        overwrite: bool = False,
        allow_any_action: bool = False,
    ) -> Path:
        """Stream-export selected topics to the given format.

        The files appear in ``output_dir`` once all of them are written:
        an export that fails or is stopped leaves the folder as it was.
        Exporting again into the same folder replaces the files the
        earlier export wrote (see :mod:`resurrector.core.output_folder`).

        Args:
            bag_frame: The :class:`BagFrame` to read from.
            topics: List of topic names. Every one must be in the bag
                (else :class:`TopicNotFoundError`, before anything is
                written). A topic with no messages in the exported range
                gets no file and a logged warning; if none of them has
                any, :class:`EmptyExportError` is raised.
            format: ``parquet`` (default), ``hdf5``, ``csv``, ``numpy``,
                ``zarr`` (needs ``[all-exports]``), ``lerobot`` (needs
                ``[lerobot]``, Python 3.12+), or ``rlds`` (needs
                ``[all-exports]``, which installs tensorflow where it
                ships wheels; see :data:`TENSORFLOW_PLATFORMS`).
                ``hdf5``, ``zarr`` and ``numpy``
                write integer and Boolean columns as float64, NaN for a
                missing value (``timestamp_ns`` stays int64); Parquet
                keeps every dtype and nulls as they are.
            output_dir: Directory to write into. Created if missing.
            sync: When True (and 2+ topics), time-align with
                :func:`~resurrector.core.sync.iter_synchronize` (same rows
                as :meth:`BagFrame.sync`) and stream the result, chunk by
                chunk, into a single ``synced.<ext>`` file.
            sync_method: ``nearest`` / ``interpolate`` / ``sample_and_hold``.
                Only used when ``sync`` is True.
            downsample_hz: Resampling rate before writing. ``None``
                preserves the native rate. A topic (or the synced table) is
                downsampled as one stream: the same rows as downsampling
                the whole table. For ``lerobot`` this is
                the integer fps of the uniform frame grid (default 30).
            task: ``lerobot`` and ``rlds``: what the robot was told to do,
                on every frame (``task``) or step (``language_instruction``).
                LeRobot needs one, so it defaults to the bag's name there.
            action_topics: ``lerobot`` and ``rlds``: topics whose fields
                are the ``action`` instead of the observation.
            sync_tolerance_ms / sync_anchor: ``tolerance_ms`` and ``anchor``
                of :meth:`BagFrame.sync`, for ``sync=True``.
            overwrite: Replace what is in the way (another recording's
                export, a file no export wrote or that was changed since)
                and remove an earlier export's files that can't stay
                beside this one's, instead of raising
                ``EarlierExportError``. Files under other names that no
                export wrote are never removed.
            allow_any_action: Take an action topic that is refused otherwise
                (:class:`NotAnActionError`), because an action has no place
                for its data: the action is then what else is in the
                message, such as a picture's height and width, or isn't there.

        Exports of the same recording add up: one topic at a time, or
        Parquet and then CSV, can go to one folder, also at the same time.
        An ``rlds`` or ``lerobot`` dataset needs a folder of its own.

        Each unsynced topic's file is named after it (``/imu/data`` ->
        ``imu_data.<ext>``). Topics that would share a file (``/a/b`` and
        ``/a_b``) get different names, with a warning.

        ``rlds`` writes a dataset ``tfds.builder_from_directory`` opens, with
        the bag as one episode: ``output_dir`` itself for one topic or a
        synced table, else one folder per topic, since each has its own times.

        Returns:
            ``Path`` to ``output_dir``. Its ``.resurrector-export.json``
            (:func:`~resurrector.core.output_folder.read_listing`) lists the
            files written and, as ``skipped_topics``, the topics with
            nothing to write and why.

        Raises:
            EarlierExportError: ``output_dir`` holds an export of another
                recording, a file this one would write that isn't the
                earlier export's own, a synced table with a topic that this
                one's doesn't have, an export made with other settings that
                this one would replace in part, or arrays that someone added
                to a Zarr store for other rows than it would have, and
                ``overwrite`` is False (a ``FileExistsError``). Raised
                before anything is written.
            NotAnActionError: One of the ``action_topics`` has data that an
                action has no place for, or none has a value where the
                dataset has rows (also a ``ValueError``). Raised
                before anything is written.
            EpisodeTooLargeError: ``rlds``: the bag's rows don't fit in one
                2 GB record. Nothing is written.
            LargeTopicError: If ``format == "numpy"`` and a table would have
                more than ``NUMPY_HARD_CAP`` rows. Raised before anything
                is written.
            ImportError: The format's optional dependency is missing.
                Raised before ``output_dir`` is created.
            ValueError: For unknown format strings, a negative
                ``sync_tolerance_ms``, or a ``sync_anchor`` that isn't one of
                the synced topics.
            TopicNotFoundError: A topic isn't in the bag (also a
                ``KeyError`` and a ``ValueError``). Raised before anything
                is written.
            EmptyExportError: None of the topics has a message in the
                exported range (with ``sync=True``: the synced table has
                no rows), so nothing was written (also a ``ValueError``).
            SyncOutOfOrderError, SyncBufferExceededError,
                SyncSchemaDriftError: ``sync=True`` on the streaming
                engine (topics over ``LARGE_TOPIC_THRESHOLD``). Raised
                mid-stream; nothing is left in ``output_dir``.
            ExportError: The chosen format couldn't write some columns
                (list, struct or binary columns in HDF5, Zarr or NumPy; a
                column that first appears after a CSV or Parquet file's
                columns were set by its first chunk; a column that
                turns from numbers into text, or that no type of the format
                holds whole). Raised once that file is written; its
                other columns are complete, and later topics are not
                written. See :class:`ExportError` for what each format
                does with the failed columns.
        """
        return self._export(
            bag_frame, topics, format, output_dir, overwrite=overwrite, sync=sync, sync_method=sync_method,
            downsample_hz=downsample_hz, task=task, action_topics=action_topics,
            sync_tolerance_ms=sync_tolerance_ms, sync_anchor=sync_anchor, allow_any_action=allow_any_action,
        )

    def _export(
        self, bag_frame, topics, format, output_dir, *, overwrite=False, allow_any_action=False, **settings,
    ) -> Path:
        from resurrector.core.output_folder import output_folder

        topics = check_export(bag_frame, topics, format, settings["downsample_hz"], sync=settings["sync"],
                              anchor=settings.get("sync_anchor"), action_topics=settings.get("action_topics"),
                              allow_any_action=allow_any_action, sync_method=settings.get("sync_method", "nearest"),
                              sync_tolerance_ms=settings.get("sync_tolerance_ms"))
        output_path = user_path(output_dir)
        about = {**export_about(format, topics, [bag_frame]), "tables": export_tables(topics, format, settings["sync"])}
        if format not in ("lerobot", "rlds"):  # each file is one table, whatever is beside it
            about["settings"] = table_settings(topics, **settings)
        used = SyncUsed(settings["sync_method"], settings.get("sync_tolerance_ms")) if settings["sync"] else None
        with output_folder(
            output_path, export_names(topics, format, settings["sync"]), overwrite=overwrite,
            about=about, alone=format == "lerobot",
        ) as folder:
            empty = self._write(bag_frame, topics, format, folder, name=output_path.name, about=about, used=used,
                                **settings)
            if used:
                about.update(used.as_listed())
            about["skipped_topics"] = skipped_topics(empty)
            about["fields_left_out"] = left_out_of([(bag_frame, topics)], format, about)
        return output_path

    def _write(
        self,
        bag_frame: "BagFrame",
        topics: list[str],
        format: str,
        folder: Path,
        *,
        name: str,
        sync: bool = False,
        sync_method: str = "nearest",
        downsample_hz: float | None = None,
        task: str | None = None,
        action_topics: Sequence[str] = (),
        sync_tolerance_ms: float | None = None,
        sync_anchor: str | None = None,
        sync_boundary: str = "null",
        split: str = "train",
        about: dict | None = None,
        used: SyncUsed | None = None,
        part: str = "",
        unfinished: dict | None = None,
    ) -> dict[str, str]:
        """Write one export's files into ``folder``, which exists and is
        empty. The caller has checked the arguments (:func:`check_export`)
        and moves the files to the folder called ``name``. Returns the
        topics left out, each with the reason. ``about``, the export's
        listing, gets the fields the format has no place for, and ``used``
        the anchor of the synced table, as that of ``part``. ``unfinished``,
        for one split of several, gets each dataset of episodes, whose files
        :func:`~resurrector.core.splits.finish_splits` completes."""
        if format == "lerobot":
            # LeRobot needs every topic in one uniform-grid episode and
            # writes through its own API, so it can't use the per-topic
            # chunk dispatch below. ``sync`` is implied by the grid.
            from resurrector.core.lerobot_export import DEFAULT_FPS, LeRobotWriter
            writer = LeRobotWriter(
                [(bag_frame, topics)], folder, name=name,
                fps=check_fps(downsample_hz or DEFAULT_FPS),
                task=task or bag_frame.path.stem,
                action_topics=action_topics, split=part,
            )
            if unfinished is None:
                writer.write()
            else:
                unfinished.setdefault("", []).append((writer, writer.write))
            if about is not None:
                writer.result.list_in(about)
            return {**topics_without_messages(bag_frame, topics), **writer.result.no_numbers.get(0, {})}
        sync = sync and len(topics) > 1
        if error := why_no_rows(bag_frame, topics, sync_anchor if sync else None):
            raise error

        def on_anchor(anchor: str, _bag: str = "") -> None:
            if used is not None:
                used.anchors[part] = anchor

        if format == "rlds":
            from resurrector.core.rlds_export import export_rlds
            export_rlds(
                [(bag_frame, topics)], folder, sync=sync, sync_method=sync_method, downsample_hz=downsample_hz,
                sync_tolerance_ms=sync_tolerance_ms, sync_anchor=sync_anchor, sync_boundary=sync_boundary,
                task=task, action_topics=action_topics, split=split, on_anchor=on_anchor, unfinished=unfinished,
                checked=True,
            )
            return topics_without_messages(bag_frame, topics)
        if sync:
            chunks = nonempty_chunks(synced_chunks(
                bag_frame, topics, sync_method, downsample_hz, sync_tolerance_ms, sync_anchor, sync_boundary, on_anchor,
            ))
            if chunks is None:
                raise no_rows(bag_frame, topics, sync_anchor)
            self._stream_dataframe_chunks(chunks, format, folder, "synced")
            return topics_without_messages(bag_frame, topics)

        from resurrector.core.sync import views_of

        empty = {}
        names = safe_names(topics, files=True)
        for topic, view in views_of(bag_frame, topics).items():
            chunks = nonempty_chunks(topic_chunks(view, downsample_hz))
            if chunks is None:
                # Every format writes nothing for it: a header-less
                # CSV or an empty HDF5 file says nothing a reader can use.
                logger.warning("Topic '%s' has no messages in the exported range; no file written for it", topic)
                empty[topic] = NO_MESSAGES
                continue
            self._stream_dataframe_chunks(chunks, format, folder, names[topic])
        if len(empty) == len(topics):
            raise EmptyExportError(topics, bag_label(bag_frame))
        return empty

    def _stream_dataframe_chunks(
        self,
        chunks: Iterable,
        format: str,
        output_path: Path,
        name: str,
    ) -> ExportResult:
        """Dispatch streaming chunks to the right format writer."""
        if format == "parquet":
            return _stream_parquet(chunks, output_path, name)
        elif format == "csv":
            return _stream_csv(chunks, output_path, name)
        elif format == "hdf5":
            return _stream_hdf5(chunks, output_path, name)
        elif format == "numpy":
            return _stream_numpy(chunks, output_path, name)
        elif format == "zarr":
            return _stream_zarr(chunks, output_path, name)
        elif format in ("lerobot", "rlds"):
            raise ValueError(
                f"{format} export writes a dataset of episodes, not a file per chunk stream; "
                f"use Exporter.export(format={format!r})"
            )
        else:
            raise ValueError(
                f"Unknown export format: {format}. "
                f"Supported: parquet, hdf5, csv, numpy, zarr, lerobot, rlds"
            )

    def export_frames(
        self,
        topic_view,
        output_dir: str | Path,
        format: str = "png",
        max_frames: int | None = None,
        every_n: int = 1,
        overwrite: bool = False,
    ) -> Path:
        """Write every frame of an image topic as a numbered image file.

        ``timestamps.csv`` beside them pairs each file with its
        ``timestamp_ns``. PNG keeps 16-bit gray and depth as recorded, and
        saves float depth (``32FC1``, metres) as 16-bit millimetres. JPEG
        holds 8 bits, and so does a colour PNG here: depth and 16-bit colour
        are scaled over the range of all the frames, which reads the topic
        twice. The files appear once all are written, in place of the frames
        an earlier export of this recording wrote there.

        Args:
            topic_view: A :class:`~resurrector.core.bag_frame.TopicView`
                for an image topic.
            output_dir: Parent directory; a sub-directory named after
                the topic is created beneath it.
            format: ``png`` (lossless) or ``jpeg`` (smaller, lossy).
            max_frames: Stop after this many frames. ``None`` for no limit.
            every_n: Sample every Nth frame (1 = every frame, 5 = thin a
                30 Hz stream to 6 Hz).
            overwrite: Replace another recording's frames, or files no
                export wrote, instead of raising.

        Returns:
            ``Path`` to the topic's frames directory.

        Raises:
            EarlierExportError: The topic's folder holds frames of another
                recording, or files that aren't an earlier export's (a
                ``FileExistsError``; nothing is written).
            ImportError: If Pillow, a base dependency, is missing (a
                partial install).
            ValueError: An unknown ``format``, ``every_n`` or
                ``max_frames`` below 1, or a topic with no frame that
                decodes.

        Example::

            Exporter().export_frames(bf["/camera/rgb"], "./frames", every_n=5)
        """
        try:
            from PIL import Image as PILImage
        except ImportError:
            raise ImportError(
                "Frame export requires Pillow, which this install is "
                "missing. Install with: pip install Pillow"
            )

        ext = {"png": "png", "jpeg": "jpg", "jpg": "jpg"}.get(format)
        if ext is None:
            raise ValueError(f"Unknown image format {format!r}. Use 'png' or 'jpeg'.")
        frames = _pick_frames(topic_view, every_n, max_frames)
        first = next(frames, None)
        if first is None:
            raise ValueError(_no_frames(topic_view))

        from resurrector.core.output_folder import output_folder

        frames_dir = user_path(output_dir) / frames_name(topic_view)
        count, limits = 0, None
        with output_folder(
            frames_dir, ["timestamps.csv", "frame_*"], overwrite=overwrite,
            # Frames from before 0.10.0: nothing says which recording they are of.
            earlier=_listed_frames(frames_dir / "timestamps.csv") if overwrite else (),
            about=_about(ext, [topic_view.name],
                         [(topic_view._bag_path, topic_view._start_time_ns, topic_view._end_time_ns)]),
        ) as folder, open(folder / "timestamps.csv", "w", newline="", encoding="utf-8") as f:
            f.write("file,timestamp_ns\n")
            for ts, arr in itertools.chain([first], frames):
                name = f"frame_{count:06d}.{ext}"
                f.write(f"{name},{ts}\n")
                as_it_is = arr.dtype in (np.uint8, np.bool_) or ext == "png" and arr.ndim == 2 and arr.dtype.kind in "uf"
                if limits is None and not as_it_is:
                    limits = _range_of_all(topic_view, every_n, max_frames)
                PILImage.fromarray((to_png if ext == "png" else to_display)(arr, limits)).save(folder / name)
                count += 1

        logger.info("Exported %d frames to %s", count, frames_dir)
        return frames_dir

    def export_video(
        self,
        topic_view,
        output_path: str | Path,
        fps: float | None = None,
        codec: str = "mp4v",
        max_frames: int | None = None,
        every_n: int = 1,
        overwrite: bool = False,
    ) -> Path:
        """Encode an image topic as a single MP4 video file (via OpenCV).

        Useful for quick visual review of a long camera recording without
        materializing thousands of PNGs.

        Args:
            topic_view: A :class:`TopicView` for an image topic.
            output_path: MP4 file to write. Parent directory is created.
            fps: Output frame rate. Default: the rate the frames were
                recorded at (divided by ``every_n``), so the video plays
                in real time. A video can't have a frame every 10 minutes,
                or one every 10 microseconds: it gets the nearest rate it
                can, with a warning.
            codec: FourCC string for the encoder. Default ``"mp4v"``;
                use ``"avc1"`` for broader compatibility on some players.
            max_frames: Stop after this many frames. ``None`` for no limit.
            every_n: Use every Nth frame.
            overwrite: Replace a file that is at ``output_path`` already,
                instead of raising.

        Depth and 16-bit frames are scaled to 8 bits over the range of the
        whole topic, which reads it twice.

        Returns:
            ``Path`` to the written MP4.

        Raises:
            ImportError: If OpenCV isn't installed (in ``[vision-lite]``).
            EarlierExportError: ``output_path`` is there already (a
                ``FileExistsError``).
            ValueError: ``fps`` isn't positive, OpenCV can't write this
                file type or codec, or the topic has no frame that decodes.

        Example::

            Exporter().export_video(bf["/camera/rgb"], "preview.mp4", fps=10)
        """
        cv2 = load_extra("cv2", "vision-lite", "Video export", "OpenCV")
        from resurrector.core.output_folder import output_file, refuse_to_replace_file

        if fps is not None and not fps > 0:
            raise ValueError(f"fps must be more than 0, not {fps}")
        frames = _pick_frames(topic_view, every_n, max_frames)
        first = next(frames, None)
        if first is None:
            raise ValueError(_no_frames(topic_view))
        output = user_path(output_path)
        refuse_to_overwrite_source(output, topic_view._bag_path)
        refuse_to_replace_file(output, overwrite)
        if fps is None:
            recorded = (_recorded_rate(topic_view) or 30.0) / every_n
            fps = min(max(recorded, VIDEO_RATES[0]), VIDEO_RATES[1])
            if fps != recorded:
                logger.warning("%s was recorded at %.3g frames per second, which no video can have, so this one plays "
                               "at %g. To choose the rate: export-frames --video --fps, or export_video(fps=...).",
                               topic_view.name, recorded, fps)

        limits = None
        h, w = first[1].shape[:2]
        count = 0
        with output_file(output, overwrite, suffix=True) as partial:
            partial.touch()  # a folder that can't be written to is an error that says so; OpenCV's doesn't
            writer = cv2.VideoWriter(str(partial), cv2.VideoWriter_fourcc(*codec), fps, (w, h))
            try:
                if not writer.isOpened():
                    raise ValueError(_no_video(output, codec, fps, w, h))
                for ts, arr in itertools.chain([first], frames):
                    if limits is None and arr.dtype not in (np.uint8, np.bool_):
                        limits = _range_of_all(topic_view, every_n, max_frames)
                    arr = to_display(arr, limits)
                    bgr = cv2.cvtColor(arr, cv2.COLOR_GRAY2BGR if arr.ndim == 2 else cv2.COLOR_RGB2BGR)
                    if bgr.shape[:2] != (h, w):
                        bgr = cv2.resize(bgr, (w, h))  # the camera's resolution changed; a video has one size
                    writer.write(bgr)
                    count += 1
            finally:
                writer.release()
            _check_video(partial, count)

        logger.info("Exported %d frames as video to %s", count, output)
        return output


# What the default codec, mp4v, takes: frames per second, and pixels on a side.
VIDEO_RATES = (0.002, 65_535.0)
VIDEO_SIDES = (2, 8190)


def _no_video(output: Path, codec: str, fps: float, w: int, h: int) -> str:
    """Why OpenCV, which doesn't say, wouldn't start a video."""
    if not VIDEO_RATES[0] <= fps <= VIDEO_RATES[1]:
        why = "Set a rate from {:g} to {:g} with --fps (fps=...).".format(*VIDEO_RATES)
    elif not (VIDEO_SIDES[0] <= min(w, h) and max(w, h) <= VIDEO_SIDES[1]):
        why = "A side can have {} to {} pixels. Write the frames as images instead.".format(*VIDEO_SIDES)
    else:
        why = "Choose another codec." if output.suffix.lower() == ".mp4" else "Give the file an .mp4 name."
    return f"OpenCV can't write {output.name!r}, {w}x{h} pixels at {fps:g} frames per second, with codec {codec!r}. {why}"


def _check_video(path: Path, count: int) -> None:
    """Raise unless ``path`` is a video of ``count`` frames. OpenCV's writer
    returns nothing, on a full disk either, and what it leaves then doesn't
    open."""
    import cv2

    video = cv2.VideoCapture(str(path))
    try:
        found = int(video.get(cv2.CAP_PROP_FRAME_COUNT)) if video.isOpened() else 0
        if found and found != count:  # some containers only have an estimate
            found = sum(1 for _ in iter(video.grab, False))
    finally:
        video.release()
    if found == count:
        return
    try:
        full = shutil.disk_usage(path.parent).free < 16 * 1024 * 1024  # it may have room again for a last block
    except OSError:
        full = False
    if full:
        raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC), str(path))
    raise OSError(errno.EIO, f"OpenCV wrote {found} of {count} frames", str(path))


def frames_name(view) -> str:
    """The folder or video name for an image topic. Named among all of its
    bag's image topics, so ``/cam/left`` and ``/cam_left``, exported one
    after the other into one folder, don't replace each other."""
    from resurrector.core.bag_frame import _IMAGE_TYPES

    path = getattr(view, "_bag_path", None)
    cameras = [
        t.name for t in parse_bag(path).get_metadata().topics if t.message_type in _IMAGE_TYPES
    ] if path is not None else []
    return safe_names([*cameras, view.name], files=True)[view.name]


def _pick_frames(view, every_n: int, max_frames: int | None):
    every_n = whole_number("every_n", every_n)
    stop = None if max_frames is None else whole_number("max_frames", max_frames) * every_n
    return itertools.islice(view.iter_images(), 0, stop, every_n)


def _range_of_all(view, every_n: int, max_frames: int | None) -> tuple[float, float]:
    """The lowest and highest reading in all the frames an export writes: with
    each frame's own, one with a lamp in it would make the room dark."""
    ranges = [r for _, a in _pick_frames(view, every_n, max_frames) if (r := value_range(a))]
    return (min(r[0] for r in ranges), max(r[1] for r in ranges)) if ranges else (0.0, 0.0)


def _no_frames(view) -> str:
    where = "in this time range" if view._start_time_ns is not None else "in the bag"
    return f"{view.name} has no frame that decodes {where}, so nothing was written."


def _recorded_rate(view) -> float | None:
    """Frames per second between the first and last frame of the view."""
    n, first, last = 0, None, None
    for _, ts, _ in parse_bag(view._bag_path).iter_sizes([view.name], view._start_time_ns, view._end_time_ns):
        n, first, last = n + 1, ts if first is None else first, ts
    return (n - 1) / ((last - first) / 1e9) if n > 1 and last > first else None


def _listed_frames(listing: Path) -> list[str]:
    """The frames a ``timestamps.csv`` names: what an export from before
    0.10.0, which kept no other record, wrote beside it."""
    try:
        names = [line.split(",")[0] for line in listing.read_text(encoding="utf-8").splitlines()[1:]]
    except (OSError, UnicodeDecodeError):
        return []
    return [n for n in names if re.fullmatch(r"frame_\d+\.(png|jpg)", n)]


def refuse_to_overwrite_source(output: str | Path, *sources: str | Path) -> None:
    """Raise ValueError if ``output`` is one of the bags being read, or a
    file of one that is a rosbag2 folder: opening it for writing would empty
    the recording before it was read.

    For any file a command or function writes. ``output`` is compared as it
    will be opened, once the folders it names are made: ``new/../run.mcap``
    is ``run.mcap`` though ``new`` isn't there yet.
    """
    from resurrector.ingest.scanner import ROS2_BAG_MARKER, ros2_mcap_files, ros2_shards

    opened = os.path.realpath(user_path(output))
    for source in map(user_path, sources):
        files = [source]
        if source.is_dir():
            files += [source / ROS2_BAG_MARKER, *ros2_mcap_files(source), *ros2_shards(source)]
        for file in files:
            try:
                same = os.path.samefile(opened, file)
            except OSError:  # one of them isn't there
                continue
            if same:
                raise ValueError(
                    f"{user_path(output)} is the recording being read, and writing there would destroy it. "
                    f"Choose another file name."
                )


EXPORT_FORMATS = ("parquet", "hdf5", "csv", "numpy", "zarr", "lerobot", "rlds")


def check_format(format: str) -> None:
    """Raise ValueError for a format no exporter writes."""
    if format not in EXPORT_FORMATS:
        raise ValueError(
            f"Unknown export format: {format}. Supported: {', '.join(EXPORT_FORMATS)}"
        )


def check_export(
    bag_frame, topics: Sequence[str] | None, format: str, downsample_hz: float | None,
    parts: Sequence[tuple[str, "BagFrame"]] = (), sync: bool = False, anchor: str | None = None,
    action_topics: Sequence[str] | None = (), allow_any_action: bool | None = False,
    sync_method: str = "nearest", sync_tolerance_ms: float | None = None,
) -> list[str]:
    """Raise what an export would fail on, before anything is written.
    Returns the topics to export: each once, every one if ``topics`` is None,
    and the ``action_topics`` where the format has actions.
    ``parts`` are the slices of the bag that each get files of their own, with their names.
    ``anchor`` is the topic whose messages are the rows of a synced table.
    With ``allow_any_action`` None the caller checks the action, of several bags together."""
    check_format(format)
    if format == "lerobot":
        check_one_bag(bag_frame, "LeRobot export", LEROBOT_BAGS)
    require_export_dependencies(format)
    topics = topic_list(topics, may_be_empty=True)
    if topics is None:
        topics = bag_topic_names(bag_frame)
    if not topics:
        what = "No topics selected" if bag_topic_names(bag_frame) else f"{Path(bag_label(bag_frame)).name} has no messages"
        raise ValueError(f"{what}, so nothing was exported.")
    check_known(bag_frame, [*topics, *(action_topics or ())])
    topics = with_action_topics(list(dict.fromkeys(topics)), action_topics, format, sync)
    check_anchor(bag_frame, anchor, topics, format, sync)
    check_topics(bag_frame, topics)
    if downsample_hz is not None:
        check_rate(downsample_hz, "The downsample rate")
        if format == "lerobot":
            check_fps(downsample_hz, called("downsample_hz"))
    slices = [part for _, part in parts] or [bag_frame]
    if allow_any_action is not None:
        check_actions([(part, topics) for part in slices], action_topics, Rows(
            format, downsample_hz, sync_method, sync_tolerance_ms, anchor), allow_any_action, [name for name, _ in parts])
    if format == "numpy":
        for part in slices:
            check_numpy_cap(part, [anchor] if anchor and sync and len(topics) > 1 else topics, downsample_hz)
    return topics


def check_anchor(bag_frame: "BagFrame", anchor: Any, topics: Sequence[str], format: str, sync: bool) -> None:
    """Raise for an ``anchor`` that a synced table of ``topics`` can't have.
    Called before undecodable topics are left out of ``topics``, because an
    anchor can't be left out."""
    if anchor_name(anchor) is None or not sync or format == "lerobot" or len(set(topics)) < 2:
        return
    check_known(bag_frame, [anchor])
    if undecodable := bag_frame.undecodable_topics([anchor]):
        raise UndecodableTopicError(undecodable, anchor=anchor)
    if anchor not in topics:
        raise AnchorNotSyncedError(anchor, topics)


LEROBOT_BAGS = ("export_lerobot([bag, ...], topics, output_dir) in resurrector.core.lerobot_export makes one dataset of "
                "the bags, with an episode of each.")


def check_one_bag(bag_frame, what: str, instead: str) -> None:
    """Raise ValueError for concatenated bags given to ``what``, which takes
    a recording."""
    if hasattr(bag_frame, "bag_paths"):
        raise ValueError(f"{what} doesn't take concatenated bags. {instead}")


def why_no_rows(bag_frame: "BagFrame", topics: Sequence[str], anchor: str | None = None) -> EmptyExportError | None:
    """The error for an export that can't have a row: no topic has a message,
    or the ``anchor`` of its synced table has none. None when it can."""
    empty = topics_without_messages(bag_frame, topics)
    return no_rows(bag_frame, topics, anchor) if len(empty) == len(topics) or anchor in empty else None


def bags_without_rows(
    bags: Sequence[tuple["BagFrame", Sequence[str]]], anchor: str | None = None,
) -> dict[int, EmptyExportError]:
    """The places in ``bags``, ``(bag, topics)`` pairs, of those without a
    row to export, each with the error that says why
    (:func:`why_no_rows`). Raises when that is all of them."""
    empty = {i: e for i, (bag, topics) in enumerate(bags) if (e := why_no_rows(bag, topics, anchor))}
    if len(empty) < len(bags):
        return empty
    if len(bags) == 1:
        raise empty[0]
    raise EmptyExportError(sorted({t for e in empty.values() for t in e.topics}), f"any of the {len(bags)} bags",
                           next((e.anchor for e in empty.values() if e.anchor), None))


def shared_anchor(parts: Sequence[tuple["BagFrame", Sequence[str]]], what: str = "") -> str | None:
    """The anchor for the synced tables of one dataset, a table for each of
    ``parts``: ``(bag or slice of one, topics)``. Each row is a message on it
    and its columns come first, with their own types, so tables with different
    anchors don't fit together.

    Of the topics with messages in every part that has any, the one with the
    most in all of them. None when there is no such topic, with a warning
    that calls the parts ``what`` if that is given: then each table has its own.
    """
    counts = [n for bag, topics in parts if len(topics) > 1
              and (n := {t: c for t in topics if (c := bag[t].message_count)})]
    shared = [t for t in (counts[0] if counts else ()) if all(t in n for n in counts)]
    if counts and not shared and what:
        in_all = set.intersection(*(set(topics) for _, topics in parts if len(topics) > 1))
        logger.warning("No topic has messages in every %s, so each is synced to its own topic with the most messages, "
                       "and their rows and columns differ. To sync all to one topic, %s.", what,
                       f"name it with {called('sync_anchor')}. A {what} without messages on it is left out" if in_all else
                       f"use only {what}s that have it")
    return max(shared, key=lambda t: sum(n[t] for n in counts), default=None)


def check_times(start, end, duration_sec: float) -> None:
    """Refuse a negative ``time_slice`` time, as the reports and the agent
    tools do: ``-1`` for "the last second" would export the whole bag."""
    from resurrector.core.bag_frame import _parse_time

    if any((_parse_time(t) or 0) < 0 for t in (start, end)):
        raise ValueError(f"start and end are seconds from the bag's first message and can't be negative. "
                         f"This bag runs from 0 to {sec_text(duration_sec, 3)} s.")


def check_fps(fps: float, name: str = "fps") -> int:
    """``fps`` as the whole number LeRobot needs, or ValueError. ``name`` is
    what the user set it with."""
    if number(name, fps, None, finite=True) != int(fps) or fps < 1:
        raise ValueError(
            f"{name} sets a LeRobot dataset's frames per second, which is a whole number of 1 or more, not {fps:g}."
        )
    return int(fps)


def with_action_topics(
    topics: Sequence[str], action_topics: Sequence[str] | None, format: str, synced: bool,
) -> list[str]:
    """The topics of an export, with the action topics of a LeRobot or RLDS
    one, which need not be listed twice. Raises ValueError when no frame or
    step would hold both an observation and an action."""
    if not action_topics or format not in ("lerobot", "rlds"):
        return list(topics)
    topics = list(dict.fromkeys([*topics, *action_topics]))
    label = {"lerobot": "a LeRobot", "rlds": "an RLDS"}[format]
    if set(topics) <= set(action_topics):
        raise ValueError(
            f"Every selected topic is an action ({', '.join(topics)}), and {label} dataset needs an observation "
            f"too. Add the topics to observe (-t, topics=[...])."
        )
    if format == "rlds" and not synced:
        raise ValueError(
            f"Without sync each topic becomes a dataset of its own, so no step would hold both an observation and "
            f"the action ({', '.join(dict.fromkeys(action_topics))}). Sync the topics (--sync nearest, sync=True)."
        )
    return topics


def check_actions(
    bags: Sequence[tuple["BagFrame", Sequence[str]]], action_topics: Sequence[str] | None, rows: Rows,
    allow_any_action: bool = False, splits: Sequence[str] = (),
) -> None:
    """Raise :class:`NotAnActionError` for a LeRobot or RLDS dataset whose
    action isn't the command the robot was given. A training run on one
    doesn't fail. That is when, in this order:

    - an action topic has data that an action has no place for, in a message
      from the first to the last that ``rows`` take: pixels, points, the list
      of points of a trajectory, the bytes of a CAN frame. The action would be
      what is beside it, such as a picture's height and width, or nothing;
    - no message of an action topic has any data;
    - no row of the dataset has a value of any action topic.

    When some of its episodes have an action, a warning names those of an
    RLDS dataset without one. LeRobot's writer names its own.

    ``bags`` are ``(bag, topics)`` pairs, an episode each, and one without a
    row to export (:func:`why_no_rows`) isn't looked at: the export says so.
    ``splits`` are their names, for slices of one bag that each get a dataset.

    Which field is the command can't be known. So a topic that has it as
    numbers, beside a list that is left out, is one of these too. Text
    beside numbers isn't, nor is what :meth:`LeftOut.data` leaves out: the
    export names those."""
    from resurrector.core.bag_text import short_names

    if not isinstance(allow_any_action, bool):
        raise ValueError(f"{called('allow_any_action')} is True or False, got {allow_any_action!r}")
    lerobot = rows.format == "lerobot"
    if rows.format not in ("lerobot", "rlds") or not action_topics or allow_any_action and lerobot:
        return
    topics = list(dict.fromkeys(action_topics))
    names = short_names(one.path for bag, _ in bags for one in _bags_of(bag))
    if lerobot:
        rows = rows.with_anchor(None)  # it has a grid of its own
    elif rows.anchor is None and len(bags) > 1:
        rows = rows.with_anchor(shared_anchor(bags))
    episodes = []  # its rows, and for each bag in it: (its name, the bag, {topic: _Action})
    for (bag, chosen), split in itertools.zip_longest(bags, splits):
        if not why_no_rows(bag, chosen, rows.anchor):
            these = EpisodeRows(rows, bag, chosen, topics)
            episodes.append((these, [(split or names[os.fspath(one.path)], one, {
                t: _action_in_rows(one, t, these) for t in topics if t in one}) for one in _bags_of(bag)]))
    per_bag = [entry for _, parts in episodes for entry in parts]
    said = _Refused(topics, several=len(names) > 1, splits=len(splits))

    if not allow_any_action:
        bare = {t for t in topics if (with_messages := [a for *_, found in per_bag if (a := found.get(t)) and a.messages])
                and all(a.bare for a in with_messages)}
        for name, bag, found in per_bag:
            for topic, action in found.items():
                if action.messages and (topic in bare if action.bare else action.lacks is not None):
                    said.add(name, bag[topic], action.why if action.lacks is None else action.lacks,
                             {t: a.left for t, a in found.items()})
        said.stop()

    missing = []  # (its rows, its bags, topic, the columns without a value) of what no row of an episode has a value of
    acts = False
    for these, parts in episodes:
        for topic in topics:
            actions = [found[topic] for *_, found in parts if topic in found]
            with_messages = [a for a in actions if a.messages]
            if any(a.left is None for a in actions):  # it can't be read: the export says why
                value, columns = True, []
            elif all(a.why or a.bare for a in with_messages):
                value, columns = False, []
            else:
                value, columns = these.value_of(topic)
            if value and lerobot:
                return
            acts |= value
            if actions and not value:
                missing.append((these, parts, topic, columns))
    if not acts and not allow_any_action:
        # A step has the columns of each topic, also where another bag has the only messages.
        whole = {t: next((found[t].left for *_, found in per_bag if t in found and found[t].left), []) for t in topics}
        left = {(id(parts), t): columns if lerobot else whole[t] for _, parts, t, columns in missing}
        ways: dict[str, None] = {}
        for these, parts, topic, _ in missing:
            reason = None
            for name, bag, found in parts:
                if topic not in found:
                    continue
                why = found[topic].said
                if not why:
                    if reason is None:
                        reason, within = these.why_no_value(topic)
                        ways.update(dict.fromkeys(these.ways_out(topic, within) if within is not None else ()))
                    why = reason
                said.add(name, bag[topic], why, {t: left.get((id(parts), t), []) for t in found}, value=False)
        said.stop(f"The command has to be in the dataset's {rows.name}s: {' or '.join(ways)}." if ways else None)
    for these, parts, topic, _ in missing:
        actions = [found[topic] for *_, found in parts if topic in found and found[topic].messages]
        if actions and not (allow_any_action and all(a.bare or a.lacks is not None and not a.left for a in actions)):
            split = parts[0][0] if splits else ""
            with naming(split=split, bag="" if split or len(names) == 1 else some([name for name, *_ in parts], 3)):
                logger.warning("No %s has a value of the action topic %s: %s.", rows.name, topic,
                               actions[0].said or these.why_no_value(topic)[0])


def _bags_of(bag) -> list:
    return getattr(bag, "_bag_frames", [bag])  # of concatenated bags


class _Refused:
    """What is said of the action topics that aren't taken as the action."""

    def __init__(self, topics: Sequence[str], several: bool, splits: int):
        self.topics, self.several, self.splits = topics, several, splits
        self.alike: dict[str, dict[tuple, tuple[str, str, list[str]]]] = {t: {} for t in topics}  # (text, shorter, bags)
        self.something_left = False

    def add(self, where: str, view, lacks: "dict[str, str] | str", left: Mapping[str, list[str] | None],
            value: bool = True) -> None:
        """``view`` lacks this in the bag or split ``where``, in which each
        action topic would have the columns ``left``, with a ``value`` or
        without."""
        columns = left[view.name]
        if columns:
            then = (f"{'of it ' if len(self.topics) > 1 else ''}the action would have only {some(columns, 6)}"
                    f"{'' if value else ', without a value'}")
        else:
            then = ("it would add nothing to the action" if any(c is None or c for c in left.values())
                    else "there would be no action")
        self.something_left |= value and bool(columns)
        text, shorter = (f"{_lacks_text(lacks, sizes)}, and {then}." for sizes in (True, False))
        alike, key = self.alike[view.name], (view.message_type, shorter)
        first, _, wheres = alike.setdefault(key, (text, shorter, []))
        if text != first:  # as many bytes in one bag, and more in the next
            alike[key] = (shorter, shorter, wheres)
        if where not in wheres:
            wheres.append(where)

    def stop(self, advice: str | None = None) -> None:
        """Raise when there is anything to say, with ``advice`` on what to do."""
        wrong = {}
        for topic, alike in self.alike.items():
            lines = [f"{topic} ({kind}) isn't taken as the action"
                     f"{f' in {some(where, 3)}' if self.several or len(where) < self.splits else ''}: {text}"
                     for (kind, _), (text, _, where) in alike.items()]
            if len(lines) > 3:
                lines[3:] = [f"Nor in {sum(len(w) for _, _, w in list(alike.values())[3:])} more bags."]
            if lines:
                wrong[topic] = " ".join(lines)
        if not wrong:
            return
        option = called("allow_any_action")
        if not option.startswith("--"):
            option = option.replace("allow_any_action", "allow_any_action=True")
        raise NotAnActionError(wrong, option, nothing_left=not self.something_left, **({"advice": advice} if advice else {}))


@dataclass
class _Action:
    """What the messages of an action topic give the action. With neither
    ``lacks`` nor ``why`` they have data for it. When they are ``bare``,
    ``lacks`` is no command either, such as the names of joints without a
    position."""

    left: list[str] | None = None  # the columns it would have; None when it can't be read: the export says why
    lacks: "dict[str, str] | str | None" = None  # the data it has no place for: {field: what it holds}, or a sentence
    why: str = ""  # why no row can have a value
    messages: bool = True  # whether it has any
    bare: bool = False  # whether they have no data at all

    @property
    def said(self) -> str:
        """Why no row can have a value, or "" when one can."""
        return self.why or (_lacks_text(self.lacks, sizes=True) if self.bare and self.lacks is not None else "")


def _action_in_rows(bag, topic: str, rows: EpisodeRows) -> _Action:
    """:func:`_action_of` for ``topic`` of ``bag``, one of the bags that
    ``rows`` are of. Data with no place counts from the first message in a
    row to the last: the others aren't exported."""
    format = rows.rows.format
    action = _action_of(bag[topic], format)
    if action.bare or not isinstance(action.lacks, dict) or (taken := rows.taken(topic)) is None:
        return action
    inside = _action_of(between(bag, *taken)[topic], format)
    if inside.left is None:
        return action
    if inside.bare and inside.lacks is None:
        inside = replace(inside, why=f"it has no data where the dataset has {rows.rows.name}s", bare=False)
    return replace(inside, left=inside.left if format == "lerobot" else action.left)  # a table has the whole topic's columns


def _action_of(view, format: str) -> _Action:
    """What ``view``, a topic or a range of it, gives an action.

    Reads the topic's first messages, or all when a list in it can change
    length: one that is empty at first is still the command."""
    from resurrector.core.lerobot_export import gives_pictures, numeric_columns, other_columns
    from resurrector.core.sync import columns_elsewhere

    if view.undecodable_reason:
        return _Action(messages=bool(view.message_count))
    schema: dict[str, Any] = {}
    all_of_it = False
    try:
        if not view.message_count:  # a synced table has the columns of a topic that is silent in the range
            schema = columns_elsewhere(view) or {} if format == "rlds" else {}
            return _Action([c for c in schema if c != "timestamp_ns"], why="it has no messages in the exported range", messages=False)
        for chunk in quietly(view.iter_chunks(1000)):
            schema |= {c: dtype for c, dtype in chunk.schema.items() if schema.get(c, pl.Null) == pl.Null}
            all_of_it = all_of_it or view._find_left_out(scan=False).may_change()
            if not all_of_it and len(schema) > 1:
                break
        left_out = view._find_left_out(scan=True)
    except (DecodeFailedError, UnreadableBagError):
        return _Action()
    numbers, text = numeric_columns(pl.Schema(schema)), other_columns(pl.Schema(schema))
    left = numbers if format == "lerobot" else [c for c in schema if c != "timestamp_ns"]
    alone = described(view).alone
    if alone and format == "lerobot" and gives_pictures(view):
        return _Action(left, "its pictures would be an observation")
    lists = {name: what for name, what in text.items() if what != "text" and format == "lerobot"}  # of a decoder of one's own
    if lacks := _not_decoded(view) if alone else {**lists, **left_out.data()}:
        return _Action(left, lacks)
    if command_numbers(pl.Schema(schema)) or text and format == "rlds":
        return _Action(left)
    if lacks := {**text, **{name: what for name, what in left_out.for_all().items() if not name.endswith("layout.dim")}}:
        return _Action(left, lacks, bare=True)
    stamped = any(not c.endswith("data_offset") for c in left)
    return _Action(left, why="it has no data but a time stamp" if stamped else "it has no data", bare=True)


def _lacks_text(lacks: "dict[str, str] | str", sizes: bool) -> str:
    if isinstance(lacks, str):
        return lacks
    return f"its {some([f'{name} ({what})' if sizes else name for name, what in lacks.items()], 3)} would be left out"


def warn_unused(
    format: str, n_topics: int, *, sync: bool, synced: bool = True, sync_settings: Sequence[str] = (),
    split_strategy: str = "time", task: str | None = None, action_topics: Sequence[str] | None = None,
    allow_any_action: bool = False, version_bags: Sequence[str] | None = None,
) -> None:
    """One warning for the export options given that an export of ``n_topics``
    topics doesn't use. ``sync_settings`` names the settings of a sync that
    were given. For a dataset version, ``version_bags`` are its bags
    with fewer than two topics, and ``n_topics`` is the most a bag has."""
    unused = []
    if format not in ("lerobot", "rlds"):
        unused += [f"{called(name)} only applies to the lerobot and rlds formats"
                   for name, value in (("task", task), ("action_topics", action_topics),
                                       ("allow_any_action", allow_any_action)) if value]
    elif allow_any_action and not action_topics:
        unused.append(f"{called('allow_any_action')} only applies with {called('action_topics')}")
    sync = sync or bool(sync_settings)
    if sync and format == "lerobot":
        unused.append(f"{called('sync')} doesn't apply to lerobot, which aligns every topic to its own frame grid")
    elif sync and not synced:
        unused += [f"{called(name)} only applies with {called('sync')}" for name in sync_settings]
    elif sync and n_topics == 1:  # with none, the export fails and says that
        unused.append(f"{called('sync')} needs two topics or more")
    elif sync and version_bags:
        unused.append(f"{called('sync')} needs two topics or more, and there is one from {some(version_bags)}")
    if split_strategy != "time":
        unused.append(f"{called('split_strategy')} only applies with "
                      f"{'a split' if called('split') == 'split' else called('split')}")
    if unused:
        logger.warning("Not used in this %s: %s.", "export" if version_bags is None else "version",
                       "; ".join(unused))


def export_names(topics: Sequence[str], format: str, sync: bool) -> list[str]:
    """What an export may write at the top of its folder, as
    :func:`~resurrector.core.output_folder.output_folder` takes it."""
    if format == "lerobot":
        return ["data", "meta", "videos", "images"]
    if format == "rlds":
        if len(topics) == 1 or sync:
            return ["dataset_info.json", "features.json", "rosbag-*"]
        return list(safe_names(topics, files=True, quiet=True).values())
    names = ["synced"] if sync and len(topics) > 1 else safe_names(topics, files=True, quiet=True).values()
    return [name + _SUFFIXES[format] for name in names]


def export_tables(topics: Sequence[str], format: str, sync: bool, folder: str = "") -> dict[str, str]:
    """``{file or folder: topic}`` for each one an export writes for a single
    topic, under ``folder``: kept in its listing, because ``a_b_2.parquet``
    can be ``/a_b``. Empty when the topics share a table or a dataset."""
    if format == "lerobot" or len(topics) > 1 and sync or format == "rlds" and len(topics) == 1:
        return {}
    names = export_names(topics, format, sync)
    return {f"{folder}/{name}" if folder else name: topic for name, topic in zip(names, topics)}


def topic_of_file(listing: dict, name: str) -> str | None:
    """The one topic a file of an export holds, from its listing. None for a
    file about several, or about none."""
    tables = listing.get("tables") or {}
    parts = name.split("/")
    return next((tables[t] for n in range(len(parts), 0, -1) if (t := "/".join(parts[:n])) in tables), None)


def listed_files(listing: dict) -> list[dict]:
    """The files an export wrote, as its results name them: each with its
    size and, when it holds only one, its topic."""
    return [
        {"file": name, **({"topic": topic} if (topic := topic_of_file(listing, name)) else {}), "bytes": size}
        for name, (size, *_) in sorted(listing.get("files", {}).items())
    ]


def listed_prefixes(listing: dict) -> dict[str, str]:
    """``{topic: the start of its columns}`` for an export whose topics share
    a table, if two of them would have had the same."""
    if listing.get("tables") or listing.get("format") == "lerobot":
        return listing.get("prefixes", {})
    return {t: f"{name}__" for t, name in renamed(listing.get("topics", [])).items()}


def left_out_of(bags: Iterable[tuple], format: str, about: dict) -> dict[str, dict[str, str]]:
    """``{topic: its fields_left_out}`` over ``(bag, topics)`` pairs, for an
    export's listing, and those the format's own writer put into ``about``."""
    found: dict[str, dict[str, str]] = about.get("fields_left_out", {})
    for bf, topics in bags:
        for topic in topics:
            if fields := fields_left_out(bf[topic], format):
                found[topic] = {**fields, **found.get(topic, {})}
    return found


def table_settings(topics: Sequence[str], sync=False, downsample_hz=None, split=None, **settings) -> dict:
    """What decides the rows of a table export's files, for its listing.
    Exports that differ in it don't replace part of each other, and those
    that differ in ``split`` (the strategy and the ratios) don't share a
    folder."""
    made = {"downsample_hz": downsample_hz}
    if sync and len(topics) > 1:
        from resurrector.core.sync import tolerance_used

        method = settings["sync_method"]
        made["sync"] = [sorted(topics), method, tolerance_used(method, settings.get("sync_tolerance_ms")),
                        settings.get("sync_anchor"), settings.get("sync_boundary")]
    return made if split is None else {**made, "split": split}


class SyncUsed:
    """The settings an export's synced tables were made with, for its
    listing (``sync``) and what is said of it. ``anchors`` gets the anchor of
    each table, also when it was picked, by the name of the bag or split:
    they can differ in which topic has the most messages."""

    def __init__(self, method: str, tolerance_ms: Any):
        from resurrector.core.sync import tolerance_used

        self.method, self.tolerance_ms = method, tolerance_used(method, tolerance_ms)
        self.anchors: dict[str, str] = {}

    def as_listed(self) -> dict[str, Any]:
        """``{"sync": {"method", "tolerance_ms", "anchor"}}``, with ``anchor``
        None and an ``anchors`` when they differ. Empty when no table is synced."""
        if not self.anchors:
            return {}
        used = {"method": self.method, "tolerance_ms": self.tolerance_ms, "anchor": None}
        if len(set(self.anchors.values())) == 1:
            return {"sync": {**used, "anchor": next(iter(self.anchors.values()))}}
        return {"sync": {**used, "anchors": self.anchors}}


def sync_text(sync: Mapping[str, Any]) -> str:
    """The ``sync`` of an export's listing in words."""
    tolerance = sync["tolerance_ms"]
    limit = f"a tolerance of {tolerance:g} ms" if isinstance(tolerance, (int, float)) else "no limit on the tolerance"
    anchors = f"to {sync['anchor']}" if sync["anchor"] else "to " + ", ".join(
        f"{anchor} ({some([name for name, a in sync['anchors'].items() if a == anchor])})"
        for anchor in dict.fromkeys(sync["anchors"].values()))
    return f"{sync['method']} {anchors}, with {limit}"


def export_about(format: str, topics: Sequence[str], bags: Iterable) -> dict:
    """What an export's listing says about it. Bag names without folders:
    the listing can end up on another machine. ``fingerprints`` tells apart
    two bags of one name (``run_a/run.mcap``, ``run_b/run.mcap``), and
    ``windows``, there when any bag is a slice, the parts of one:
    ``[start_ns, end_ns]`` each, None where it's open."""
    parts = []
    for bf in bags:
        # Of concatenated bags, each is a source.
        for path in getattr(bf, "bag_paths", None) or [bf.path]:
            parts.append((path, getattr(bf, "_start_ns", None), getattr(bf, "_end_ns", None)))
    return _about(format, topics, parts)


def _about(format: str, topics: Sequence[str], parts: list[tuple[str | Path, int | None, int | None]]) -> dict:
    """:func:`export_about`, of ``(bag path, start_ns, end_ns)`` parts.
    ``missing_parts`` is there when a split recording lacks one of its files."""
    from resurrector.ingest.scanner import missing_note
    from resurrector.core.dataset import bag_stamp

    about = {
        "format": format, "topics": list(topics), "bags": [Path(p).name for p, *_ in parts],
        "fingerprints": [bag_stamp(user_path(p))["fingerprint"] for p, *_ in parts],
        **({"missing_parts": missing} if (missing := list(dict.fromkeys(
            note for p, *_ in parts if (note := missing_note(user_path(p)))))) else {}),
    }
    if any(window != [None, None] for _, *window in parts):
        about["windows"] = [window for _, *window in parts]
    return about


NO_MESSAGES = "no messages"


def topics_without_messages(bag_frame, topics: Sequence[str]) -> dict[str, str]:
    return {t: NO_MESSAGES for t in topics if not bag_frame[t].message_count}


def no_rows(bag_frame, topics: Sequence[str], anchor: str | None = None) -> EmptyExportError:
    """The error for an export without a row, which names the ``anchor`` of
    a synced table when only that has no messages."""
    empty = topics_without_messages(bag_frame, topics)
    only_anchor = anchor in empty and len(empty) < len(topics)
    return EmptyExportError(topics, bag_label(bag_frame), anchor if only_anchor else None)


def why_empty(e: EmptyExportError, bag_frame, topics: Sequence[str]) -> dict[str, str]:
    """The topics that part of an export (a bag, a split) left out when it
    raised ``e``, each with the reason."""
    if e.anchor is None:
        return dict.fromkeys(topics, NO_MESSAGES)
    return {**dict.fromkeys(topics, f"{NO_MESSAGES} on the anchor {e.anchor}"), **topics_without_messages(bag_frame, topics)}


def skipped_topics(empty: Iterable[str] | Mapping[str, str], **where) -> list[dict[str, str]]:
    """How an export's listing and results name the topics it has no data
    for, given with the reasons or as those without messages; ``where`` is the
    bag or split of an export with several."""
    reasons = empty if isinstance(empty, Mapping) else dict.fromkeys(empty, NO_MESSAGES)
    return [{"topic": t, "reason": reason, **where} for t, reason in reasons.items()]


def episode_names(episodes: Sequence[tuple]) -> list[str]:
    """What to call the bag of each ``(bag, topics)`` pair: no two the same,
    as robots reuse file names (``run_a/run.mcap``, ``run_b/run.mcap``)."""
    from resurrector.core.cross_bag import unique_labels

    return unique_labels([bag_label(bf) for bf, _ in episodes], extension=True)


def skipped_by_bag(episodes: Sequence[tuple], others: Mapping[int, Mapping[str, str]] = {}) -> list[dict[str, str]]:
    """:func:`skipped_topics` of an export of ``(bag, topics)`` pairs.
    ``others`` are topics left out though they have messages, by the pair's place."""
    names = episode_names(episodes)
    return [
        entry for i, (bf, topics) in enumerate(episodes)
        for entry in skipped_topics({**topics_without_messages(bf, topics), **others.get(i, {})},
                                    **({"bag": names[i]} if len(episodes) > 1 else {}))
    ]


def bag_topic_names(bag_frame) -> list[str]:
    """Topic names of a :class:`BagFrame`, a time slice of one, or a
    :class:`~resurrector.core.concatenated.ConcatenatedBagFrame` (whose
    ``topics`` are already names)."""
    names = getattr(bag_frame, "topic_names", None)
    if names is None:
        names = [t if isinstance(t, str) else t.name for t in bag_frame.topics]
    return list(names)


def bag_label(bag_frame) -> str | Path:
    """What error messages call the bag: its path, or for concatenated
    bags, how many there are."""
    path = getattr(bag_frame, "path", None)
    if path:
        return path
    return f"the {getattr(bag_frame, 'n_bags', 'several')} concatenated bags"


def check_known(bag_frame: "BagFrame", topics: Sequence[str]) -> None:
    """Raise :class:`TopicNotFoundError` if any of ``topics`` isn't in the bag."""
    topic_list(topics, may_be_empty=True)
    available = bag_topic_names(bag_frame)
    known = set(available)
    missing = [t for t in topics if t not in known]
    if missing:
        raise TopicNotFoundError(missing, available, bag_label(bag_frame))


def check_topics(bag_frame: "BagFrame", topics: Sequence[str]) -> None:
    """:func:`check_known`, and raise :class:`UndecodableTopicError` if the
    fields of one of ``topics`` can't be read."""
    check_known(bag_frame, topics)
    finder = getattr(bag_frame, "undecodable_topics", None)
    undecodable = finder(list(topics)) if finder is not None and topics else []
    if undecodable:
        raise UndecodableTopicError(undecodable)


def check_numpy_cap(
    bag_frame: "BagFrame", topics: Sequence[str], downsample_hz: float | None,
) -> None:
    """Raise :class:`LargeTopicError` for a topic of more than
    ``NUMPY_HARD_CAP`` rows, before anything is written.

    ``.npz`` can't be appended to, so all rows of a file are in memory at
    once. A synced table has as many rows as its largest topic, or as its
    anchor if it was given one, so the same check covers it.
    """
    for topic in topics:
        view = bag_frame[topic]
        rows = view.message_count
        if downsample_hz:
            rows = min(rows, bag_frame.duration_sec * downsample_hz)
        if rows > NUMPY_HARD_CAP:
            raise LargeTopicError(
                topic_name=view.name,
                message_count=view.message_count,
                threshold=NUMPY_HARD_CAP,
                export_format="numpy",
            )


def topic_chunks(view, downsample_hz: float | None, others: Mapping[str, str] = {}) -> Iterator:
    """One topic's export rows in chunks of up to ``CHUNK_SIZE``,
    downsampled as one stream when ``downsample_hz`` is set. ``others`` are
    the table's columns that the format has no place for, as the caller finds
    them, for the warning about what is left out."""
    from resurrector.core.transforms import iter_downsample_temporal

    chunks = _then_warn(view.iter_chunks(CHUNK_SIZE), [view], others)
    return iter_downsample_temporal(chunks, downsample_hz) if downsample_hz else chunks


def _then_warn(chunks: Iterable, views: Iterable, others: Mapping[str, str] = {}) -> Iterator:
    """``chunks``, then :func:`warn_left_out_of_export`: any message can hold
    a list too long for the table, so it's known once they are read."""
    from resurrector.core.bag_frame import _WARNED_LEFT_OUT

    said = said_here()  # an export that fails can close this once it is over
    views = [v for v in views if hasattr(v, "left_out_fields")]
    # The table's own warning names fewer fields, so it adds nothing.
    _WARNED_LEFT_OUT.update((str(v._bag_path), v.name) for view in views for v in _of_each_bag(view))
    try:
        yield from chunks
    finally:
        with say_once(said):
            warn_left_out_of_export(views, others)


def _of_each_bag(view) -> list:
    """``view``, or a view of each bag for a topic of joined bags."""
    return getattr(view, "_views", [view])


def fields_left_out(view, format: str | None = None, *, scan: bool = True) -> dict[str, str]:
    """``{field: what it holds}`` for the data an exported table of ``view``
    leaves out, pixels and points included. ``scan`` as in
    :meth:`TopicView.left_out_fields`."""
    from resurrector.core.bag_frame import left_out_together
    from resurrector.core.lerobot_export import gives_pictures

    bags = [v for v in _of_each_bag(view) if hasattr(v, "left_out_fields") and not (format == "lerobot" and gives_pictures(v))]
    fields = {name: what for name, (_, what) in left_out_together(bags, scan).fields().items()}
    for bag in bags:
        for name, what in _not_decoded(bag).items() if bag.message_count else ():
            fields.setdefault(name, what)
    return fields


def _not_decoded(view) -> dict[str, str]:
    """The pixels or points that the messages describe, as :func:`fields_left_out` has it."""
    if not any(described(view)):
        return {}
    return {"data": "the pixels" if view.is_image_topic else "the points"}


def warn_left_out_of_export(views: Iterable, others: Mapping[str, str] = {}) -> None:
    """Log one warning per topic naming its :func:`fields_left_out`, and
    ``others``, and what gets them. Once an export for all the bags that
    leave out the same fields, or 100 bags would say it 100 times."""
    for view in views:
        fields = {**others, **fields_left_out(view, scan=False)}
        if not fields or said_before((view.name, view.message_type, *fields)):
            continue
        bags = _of_each_bag(view)
        like = next((v for v in bags if fields_left_out(v, scan=False)), bags[0])  # what gets them depends on its type
        with naming():  # neither: it's said of every split and bag
            logger.warning("%s: %s", view.name, left_out_text(like, fields))


def left_out_text(view, fields: dict[str, str], others: Sequence[str] = ()) -> str:
    """What an export of ``view`` leaves out (its :func:`fields_left_out`)
    and what gets it, in one or two sentences. ``others`` are the export's
    other bags with the topic: a command names one bag."""
    count = "1 field is" if len(fields) == 1 else f"{len(fields)} fields are"
    named = "; ".join(f"{name} ({what})" for name, what in fields.items())
    text = f"{count} not in the export: {named}. {_how_to_get(view)}"
    if others and view.is_image_topic and described(view).located:
        more = f" and {len(others) - 3} more" if len(others) > 3 else ""
        text += f" (and the same for {', '.join(others[:3])}{more})"
    return text


def _how_to_get(view) -> str:
    if not described(view).located:  # also a decoder of one's own for pictures or points
        return "To get them, use iter_messages() in Python."
    if view.is_image_topic:
        return (f"The lerobot format stores the pictures as video; to write them as image files: "
                f"{command_prefix()} export-frames {quote_arg(str(view._bag_path))} -t {quote_arg(view.name)}")
    return "To get the points, use decode_pointcloud2_xyz in resurrector.core.scene."


def synced_chunks(
    bag_frame: "BagFrame", topics: Sequence[str], sync_method: str,
    downsample_hz: float | None, tolerance_ms: float | None = None, anchor: str | None = None,
    boundary: str = "null", on_anchor: Callable[[str], None] | None = None, said: Iterable[str] = (),
) -> Iterator:
    """The synced table of ``topics`` (the rows :meth:`BagFrame.sync`
    gives), streamed in ``SYNC_CHUNK_SIZE`` chunks (see
    :mod:`resurrector.core.sync`) and downsampled as one stream when
    ``downsample_hz`` is set. A column that starts too late for the
    table's fixed columns is added to the later chunks, so each format's
    writer treats it as it does without sync: HDF5, Zarr and ``.npz`` keep
    it, CSV and Parquet report it. No chunks, and no warning, for a table
    without rows: the callers say so, and also when no row has a value of the
    topics ``said``."""
    from resurrector.core import sync as sync_module

    if why_no_rows(bag_frame, topics, anchor):
        return iter(())
    views = sync_module.views_of(bag_frame, topics)
    chunks, _ = sync_module.start_sync(
        views, method=sync_method, tolerance_ms=tolerance_ms, anchor=anchor, boundary=boundary,
        chunk_size=sync_module.SYNC_CHUNK_SIZE,
        late_columns="add", on_anchor=on_anchor, downsample_hz=downsample_hz, said=said, says_left_out=True,
    )
    return _then_warn(chunks, views.values())


def nonempty_chunks(chunks: Iterable) -> Iterator | None:
    """``chunks`` from its first chunk with rows on, or None if no chunk
    has any. Reads ahead one chunk."""
    it = iter(chunks)
    for chunk in it:
        if chunk.height:
            return itertools.chain([chunk], it)
    return None


def first_missing_dir(path: Path) -> Path | None:
    """The outermost directory ``path.mkdir(parents=True)`` would create,
    or None if ``path`` already exists.

    Works on the resolved path, so ``x/../out`` names ``out`` (and never
    ``x``'s parent) and a symlinked parent is followed the way the OS
    follows it."""
    path = Path(path).resolve()
    top = None
    while not path.exists():
        top = path
        if path.parent == path:
            break
        path = path.parent
    return top


def remove_empty_dirs(path: Path, top: Path | None) -> None:
    """Remove ``path`` and its parents up to ``top`` while each is empty:
    what a failed export created and never filled. Nothing is removed
    when ``top`` is None (``path`` existed before the export)."""
    if top is None:
        return
    d = Path(path).resolve()
    if d != top and top not in d.parents:  # someone put a link there since
        return
    while True:
        try:
            d.rmdir()  # fails unless d is empty
        except FileNotFoundError:
            pass  # already gone (LeRobot removes its own root): go on up
        except OSError:
            return
        if d == top or d.parent == d:
            return
        d = d.parent


def _in_chunks_of(chunks: Iterable, rows: int) -> Iterator:
    """The same rows re-cut into frames of ``rows`` rows.

    A frame is shorter only at the end or where the columns change, since
    frames with different columns are never joined. Holds less than one
    full frame plus the chunk being read.
    """
    held: list = []
    n = 0
    for chunk in chunks:
        if held and held[0].schema != chunk.schema:
            yield pl.concat(held)
            held, n = [], 0
        held.append(chunk)
        n += chunk.height
        while n >= rows:
            whole = pl.concat(held)
            yield whole[:rows]
            n -= rows
            held = [whole[rows:]] if n else []
    if held:
        yield pl.concat(held)


# ---------------------------------------------------------------------------
# Streaming writers — one per format. Each consumes an iterable of
# pl.DataFrame chunks, writes them, and returns an ExportResult with any
# per-column failures collected.
# ---------------------------------------------------------------------------


# float64 represents every integer up to this magnitude exactly.
_FLOAT64_EXACT_INT = 2**53


class _NumpyColumns:
    """Column -> NumPy conversion for the HDF5, Zarr and ``.npz`` writers.

    HDF5 and Zarr append each chunk to an array whose dtype is fixed by
    the first chunk written (``.npz`` follows the same rule so the three
    agree), so a column's NumPy dtype is chosen once, from its polars
    dtype, assuming any chunk may hold nulls. (A chunk's own conversion
    won't do: Int64 converts to int64 or float64, Boolean to bool or
    object, depending on whether that chunk has a null.)

    - Float32 / Float64 keep their width; null -> NaN.
    - Integer and Boolean columns -> float64 (Booleans as 1.0 / 0.0);
      null -> NaN. Integers beyond +/-2**53 are rounded, with a warning.
    - ``timestamp_ns`` stays int64: every row has one, and float64 would
      round nanosecond timestamps.
    - String, Categorical and Enum columns -> text (an object array of
      ``str``; each writer stores it as its own string type); null ->
      ``""``. None of the three formats has a missing string, so a null
      and an empty string read back the same; Parquet keeps them apart.
    - A chunk where the column is all null (polars dtype Null) says
      nothing about its dtype, so those rows are held back until a chunk
      does, then written first as that dtype's missing value. Rows where
      the column is absent (a chunk without it, or the rows before the
      chunk it first appears in) are treated the same way. A column that
      is null or absent in every chunk is written as float64 NaN.
    - Anything else converts as polars does, and the writer decides
      whether it can store it. A column that converts to an object array
      (lists, structs, binary, ...) fails rather than being written as
      Python reprs or pickled objects.

    A later chunk whose column can't be cast to the chosen dtype fails
    that column instead of being stored wrong, and so does a column with
    rows to fill whose dtype has no missing value (``timestamp_ns``,
    datetimes).
    """

    def __init__(self, table: str) -> None:
        self._table = table
        self._targets: dict[str, "pl.DataType | None"] = {}
        self._first_dtypes: dict[str, pl.DataType] = {}
        self._held: dict[str, int] = {}
        self._warned: set[str] = set()

    def is_text(self, col: str) -> bool:
        """True if ``col`` is written as strings."""
        return self._targets.get(col) == pl.String

    def knows(self, col: str) -> bool:
        return col in self._targets or col in self._held

    def known(self) -> list[str]:
        """Every column seen so far, typed or still held."""
        return list(self._targets) + [c for c in self._held if c not in self._targets]

    def hold(self, col: str, rows: int) -> None:
        """Hold ``rows`` missing rows for ``col`` ahead of its next values."""
        self._held[col] = self._held.get(col, 0) + rows

    def pad(
        self, col: str, rows: int, start: int,
    ) -> tuple[Iterator[np.ndarray], ExportColumnFailure | None]:
        """Missing values for the ``rows`` rows from row ``start`` of a
        chunk that lacks known column ``col``, or a failure record."""
        if col not in self._targets:
            self.hold(col, rows)
            return iter(()), None
        missing = _missing_value(self._targets[col])
        if missing is None:
            return iter(()), ExportColumnFailure(
                column=col, error_type="ValueError",
                message=(
                    f"absent from rows {start} to {start + rows - 1}, and "
                    f"{self._first_dtypes[col]} has no missing value in this "
                    f"format to fill them with"
                ),
                kind=FAILURE_NO_MISSING_VALUE,
            )
        return _repeat_rows(*missing, rows), None

    def convert(
        self, chunk, col: str,
    ) -> tuple[Iterator[np.ndarray], ExportColumnFailure | None]:
        """Arrays to append for one column of ``chunk``, rows held back
        for it first, or a failure record."""
        series = chunk[col]
        if col not in self._targets:
            if series.dtype == pl.Null:
                self.hold(col, len(series))
                return iter(()), None
            self._targets[col] = _numpy_target(col, series.dtype)
            self._first_dtypes[col] = series.dtype
        target = self._targets[col]
        held = self._held.pop(col, 0)
        try:
            arr = self._to_numpy(series, col, target)
            if not held:
                return iter((arr,)), None
            missing = _missing_value(target)
            if missing is None:
                raise _ColumnError("ValueError", FAILURE_NO_MISSING_VALUE, (
                    f"absent or null in its first {held} rows, and "
                    f"{self._first_dtypes[col]} has no missing value in this "
                    f"format to fill them with"
                ))
            return _held_then(_repeat_rows(*missing, held), arr), None
        except Exception as e:
            return iter(()), _column_failure(col, e)

    def never_typed(self) -> Iterator[tuple[str, Iterator[np.ndarray]]]:
        """Columns that were null or absent in every chunk, as float64 NaN
        (an empty array for a column seen only in 0-row chunks)."""
        for col, held in self._held.items():
            if held:
                yield col, _repeat_rows(np.nan, np.dtype(np.float64), held)
            else:
                yield col, iter((np.empty(0, dtype=np.float64),))

    def _to_numpy(self, series: "pl.Series", col: str, target) -> np.ndarray:
        dtype = series.dtype
        if target is None:
            first = self._first_dtypes[col]
            if dtype != first:
                raise _ColumnError("TypeError", FAILURE_TYPE_CHANGE, (
                    f"column is {dtype} in this chunk but was {first} in an "
                    f"earlier one"
                ))
            # A struct or fixed-size array of numbers converts to a 2-D
            # float array, which would lose its field names or shape.
            arr = None if dtype.is_nested() else series.to_numpy()
            if arr is None or arr.dtype == object or arr.ndim != 1:
                raise _ColumnError("TypeError", FAILURE_UNSTORABLE, (
                    f"{dtype} columns can't be written as a numeric or string "
                    f"array"
                ))
            return arr
        if target == pl.String:
            if not (_is_text(dtype) or dtype == pl.Null):
                raise _ColumnError("TypeError", FAILURE_TYPE_CHANGE, (
                    f"column is {dtype} in this chunk but was written as "
                    f"{target} from an earlier one"
                ))
            return series.cast(pl.String).fill_null("").to_numpy()
        if not (dtype.is_numeric() or dtype == pl.Boolean or dtype == pl.Null):
            raise _ColumnError("TypeError", FAILURE_TYPE_CHANGE, (
                f"column is {dtype} in this chunk but was written as "
                f"{target} from an earlier one"
            ))
        if target == pl.Int64 and series.null_count():
            raise _ColumnError(
                "ValueError", FAILURE_NO_MISSING_VALUE, f"{col} has missing values",
            )
        if (
            dtype.is_integer() and target == pl.Float64
            and col not in self._warned
            and _beyond_float64_exact(series)
        ):
            logger.warning(
                "%s: column %r has integers beyond +/-2**53; they are written "
                "as float64 and rounded. Export to Parquet to keep them "
                "exact.", self._table, col,
            )
            self._warned.add(col)
        return series.cast(target, strict=True).to_numpy()


def _write_numpy_columns(
    chunks: Iterable,
    append: Callable[[str, np.ndarray, bool], None],
    table: str,
) -> tuple[int, list[ExportColumnFailure]]:
    """Convert every column of every chunk with :class:`_NumpyColumns` and
    pass it to ``append(col, array, is_text)``, which creates the
    column's array on its first call and appends to it after that.

    Rows stay aligned when the column set changes between chunks: a
    known column that a chunk lacks gets that chunk's rows as missing
    values, and a column first seen after rows were written gets those
    rows first (held, so they're written in ``CHUNK_SIZE`` pieces).
    ``append`` is never called with a 0-row array, except once at the end
    for a column seen only in 0-row chunks, so its (empty) array exists.

    A column that fails to convert or append is recorded once and skipped
    from then on (an ``OSError`` ends the export instead); so is any column that doesn't end with exactly
    ``rows_written`` rows. The caller removes failed columns from its
    output. ``table`` is what its warnings call the output. Returns
    ``(rows_written, failures)``.
    """
    columns = _NumpyColumns(table)
    failures: list[ExportColumnFailure] = []
    failed: set[str] = set()
    lengths: dict[str, int] = {}
    empty: dict[str, np.ndarray] = {}
    rows_written = 0

    def fail(failure: ExportColumnFailure) -> None:
        failures.append(failure)
        failed.add(failure.column)

    def write(col: str, arrays: Iterator[np.ndarray]) -> None:
        try:
            for arr in arrays:
                if len(arr) == 0:
                    empty.setdefault(col, arr)
                    continue
                append(col, arr, columns.is_text(col))
                lengths[col] = lengths.get(col, 0) + len(arr)
        except OSError:
            raise  # a full disk isn't this column's fault: no file, rather than one without it
        except Exception as e:
            fail(_append_failure(col, e))

    for chunk in chunks:
        present = set(chunk.columns)
        for col in columns.known():
            if col in present or col in failed or chunk.height == 0:
                continue
            arrays, failure = columns.pad(col, chunk.height, rows_written)
            if failure is not None:
                fail(failure)
                continue
            write(col, arrays)
        for col in chunk.columns:
            if col in failed:
                continue
            if rows_written and not columns.knows(col):
                columns.hold(col, rows_written)
            arrays, failure = columns.convert(chunk, col)
            if failure is not None:
                fail(failure)
                continue
            write(col, arrays)
        rows_written += chunk.height
    for col, arrays in columns.never_typed():
        write(col, arrays)
    for col, arr in empty.items():
        if col not in lengths and col not in failed:
            try:
                append(col, arr, columns.is_text(col))
                lengths[col] = 0
            except OSError:
                raise
            except Exception as e:
                fail(_append_failure(col, e))
    for col, rows in lengths.items():
        if col not in failed and rows != rows_written:
            fail(ExportColumnFailure(
                column=col, error_type="ValueError",
                message=f"{rows} rows written where the export has {rows_written}",
            ))
    return rows_written, failures


def _append_failure(col: str, e: Exception) -> ExportColumnFailure:
    # The array library refusing an array's dtype (h5py has no datetime
    # type) raises TypeError; anything else isn't the column type's fault.
    return _column_failure(
        col, e, FAILURE_UNSTORABLE if isinstance(e, TypeError) else FAILURE_OTHER,
    )


def _is_text(dtype) -> bool:
    return dtype == pl.String or isinstance(dtype, (pl.Categorical, pl.Enum))


def _missing_value(target) -> tuple[object, np.dtype] | None:
    """What a missing value is written as for ``target``, and as which
    NumPy dtype, or None if it has none."""
    if target == pl.String:
        return "", np.dtype(object)
    if target == pl.Float32:
        return np.nan, np.dtype(np.float32)
    if target == pl.Float64:
        return np.nan, np.dtype(np.float64)
    return None


def _repeat_rows(value, dtype: np.dtype, rows: int) -> Iterator[np.ndarray]:
    """``rows`` copies of ``value``, at most ``CHUNK_SIZE`` at a time, so
    a long all-null run doesn't become one big array."""
    while rows > 0:
        size = min(rows, CHUNK_SIZE)
        yield np.full(size, value, dtype=dtype)
        rows -= size


def _held_then(held: Iterator[np.ndarray], arr: np.ndarray) -> Iterator[np.ndarray]:
    yield from held
    yield arr


def _beyond_float64_exact(series: "pl.Series") -> bool:
    """True if an integer series holds a value beyond +/-2**53, where
    float64 stops representing every integer. Checked on the integers
    themselves: after the cast, 2**53 + 1 has already become 2**53."""
    lo, hi = series.min(), series.max()
    return (hi is not None and hi > _FLOAT64_EXACT_INT) or (
        lo is not None and lo < -_FLOAT64_EXACT_INT
    )


def _numpy_target(col: str, dtype) -> "pl.DataType | None":
    """The polars dtype a column is cast to before NumPy conversion, or
    None to convert it as is. See :class:`_NumpyColumns`."""
    if col == "timestamp_ns" and dtype.is_integer():
        return pl.Int64
    if dtype == pl.Float32:
        return pl.Float32
    if dtype.is_integer() or dtype.is_float() or dtype == pl.Boolean:
        return pl.Float64
    if _is_text(dtype):
        return pl.String
    return None


class _FixedColumns:
    """The columns a CSV or Parquet file took from its first chunk.

    Both formats fix their columns when the first chunk is written (the
    CSV header, the Parquet schema). A later chunk's own columns are
    never written as they are: a chunk without one of the columns, or
    with them in another order, would otherwise shift values under the
    wrong header or fail the Parquet writer. Each later chunk is laid out
    as the file's columns instead: a column it lacks is null (empty in
    CSV), and a column that first appears in it is reported once and
    left out, since the file can't add it.
    """

    def __init__(self, columns: Sequence[str], file_kind: str) -> None:
        self.columns = list(columns)
        self._names = set(self.columns)
        self._file_kind = file_kind
        self.failures: list[ExportColumnFailure] = []
        self.failed: set[str] = set()

    def fail(
        self, col: str, error_type: str, kind: str, message: str,
        array_storable: bool = True,
    ) -> None:
        self.failures.append(ExportColumnFailure(
            column=col, error_type=error_type, message=message, kind=kind,
            array_storable=array_storable,
        ))
        self.failed.add(col)

    def report_new(
        self, chunk_columns: Sequence[str], start: int, rows: int,
        array_storable: Callable[[str], bool] = lambda col: True,
        first_value: Callable[[str], int | None] = lambda col: 0,
    ) -> None:
        """Report columns first seen in a chunk of ``rows`` rows that
        starts at row ``start``. ``array_storable(col)`` says whether HDF5
        and Zarr could hold the column's type in this chunk.
        ``first_value(col)`` is the offset of the column's first non-null
        value in the chunk: a chunk holds every column any of its rows
        has, so the column can start partway through it. A column with no
        values here (None, or a 0-row chunk) loses nothing by being left
        out, so it is reported from the chunk where it has one."""
        if rows == 0:
            return
        for col in chunk_columns:
            if col not in self._names and col not in self.failed:
                offset = first_value(col)
                if offset is None:
                    continue
                row = start + offset
                self.fail(
                    col, "ValueError", FAILURE_LATE_COLUMN,
                    f"first appears at row {row}, after the {self._file_kind} "
                    f"took its columns from the first chunk, so it is not in "
                    f"the file",
                    array_storable=array_storable(col),
                )


def _stream_parquet(chunks: Iterable, output_path: Path, name: str) -> ExportResult:
    """Stream chunks to one :class:`ParquetFile`, a row group per chunk."""
    file = ParquetFile(output_path / f"{name}.parquet")
    try:
        for chunk in chunks:
            file.write(chunk)
    finally:
        file.close()

    logger.info("Streamed %d rows to %s", file.rows, file.path)
    if file.failures:
        raise ExportError(file.failures, file.path)
    return ExportResult(path=file.path, rows_written=file.rows)


class ParquetFile:
    """A Parquet file written a chunk at a time.

    The columns come from the first chunk (see :class:`_FixedColumns`). A
    later chunk whose column has another type is cast to the file's type
    when every value survives that. Otherwise the column gets the type that
    holds both, and the rows written so far are rewritten: a field can be a
    whole number in one bag and a fraction in the next, one of uint64 is
    Int64 until a value reaches 2**63, and one that is null has no type until
    it has a value. A column without such a type is
    reported in ``failures`` and null from that chunk on: text and non-text
    never convert into each other (the rule of the HDF5, Zarr and ``.npz``
    writers), and Float64 can't hold every integer beyond +/-2**53.
    """

    def __init__(self, path: Path) -> None:
        self.path, self.rows = path, 0
        self._written = path
        self._writer = self._schema = self._fixed = None
        self._types: dict[str, Any] = {}  # polars' types of the file's columns
        self._negative: set[str] = set()  # integer columns that had a value below 0
        self._inexact: set[str] = set()  # and those with one that Float64 can't hold

    @property
    def columns(self) -> list[str]:
        """The file's columns. None before the first chunk."""
        return list(self._types)

    @property
    def failures(self) -> list[ExportColumnFailure]:
        return self._fixed.failures if self._fixed else []

    def write(self, chunk: pl.DataFrame) -> None:
        import pyarrow.parquet as pq

        from resurrector.core.bag_frame import to_arrow

        table = to_arrow(chunk)
        self._negative.update(c for c in chunk.columns if below_0(chunk[c]))
        self._inexact.update(c for c, dtype in chunk.schema.items() if dtype.is_integer() and _beyond_float64_exact(chunk[c]))
        if self._writer is None:
            self._types, self._schema = dict(chunk.schema), table.schema
            self._writer = pq.ParquetWriter(str(self.path), self._schema)
            self._fixed = _FixedColumns(self._schema.names, "Parquet schema")
        else:
            if wider := self._wider(chunk, table):
                self._types.update(wider)
                schema = self._schema
                for spec in to_arrow(pl.DataFrame(schema=wider)).schema:
                    schema = schema.set(schema.get_field_index(spec.name), spec)
                self._rewrite(schema)
            table = _fit_arrow_table(table, self._schema, self._fixed, self.rows)
        self._writer.write_table(table)
        self.rows += chunk.height

    def _wider(self, chunk: pl.DataFrame, table) -> dict[str, Any]:
        """The columns that need another type to hold ``chunk`` too, and which."""
        wider = {}
        for col, dtype in chunk.schema.items():
            had = self._types.get(col, dtype)
            both = type_of_both(had, dtype, col in self._negative)
            if (
                both not in (None, had) and col not in self._fixed.failed
                and not (both == pl.Float64 and col in self._inexact)
                and _lossless_cast(table.column(col), self._schema.field(col).type) is None
            ):
                wider[col] = both
        return wider

    def _rewrite(self, schema) -> None:
        self._writer.close()
        self._writer, self._schema = None, schema
        old, names = self._written, (self.path.with_name(f"rewrite-{n}.parquet") for n in itertools.count(1))
        self._written = next(path for path in names if not os.path.lexists(path))
        self._writer = _rewrite_parquet(old, self._written, schema)
        old.unlink()

    def close(self) -> None:
        if self._writer is not None:
            self._writer.close()
            self._writer = None
            if self._written != self.path:
                os.replace(self._written, self.path)
                self._written = self.path


def _rewrite_parquet(src: Path, dst: Path, schema):
    """Copy ``src`` to ``dst`` as ``schema``, one row group in memory at a
    time. Returns the open writer, to go on with."""
    import pyarrow.parquet as pq

    writer = pq.ParquetWriter(str(dst), schema)
    try:
        with pq.ParquetFile(str(src)) as source:
            for i in range(source.num_row_groups):
                writer.write_table(source.read_row_group(i).cast(schema))
    except BaseException:
        writer.close()
        raise
    return writer


def _fit_arrow_table(table, schema, fixed: _FixedColumns, start: int):
    """``table`` laid out as ``schema``: missing or failed columns null,
    other types cast losslessly or the column reported."""
    import pyarrow as pa

    fixed.report_new(
        table.column_names, start, table.num_rows,
        lambda col: _arrow_array_storable(table.schema.field(col).type),
        lambda col: _arrow_first_valid(table.column(col)),
    )
    present = set(table.column_names)
    arrays = []
    for spec in schema:
        column = None
        if spec.name in present and spec.name not in fixed.failed:
            column = table.column(spec.name)
            if not column.type.equals(spec.type):
                text_mismatch = (
                    not pa.types.is_null(column.type)
                    and _arrow_is_text(spec.type) != _arrow_is_text(column.type)
                )
                cast = None if text_mismatch else _lossless_cast(column, spec.type)
                if text_mismatch:
                    fixed.fail(spec.name, "TypeError", FAILURE_TYPE_CHANGE, (
                        f"{column.type} values from row {start} on can't go "
                        f"in the file's {spec.type} column (its type comes "
                        f"from the rows before, and text and non-text values "
                        f"are never converted into each other)"
                    ))
                elif cast is None:
                    fixed.fail(spec.name, "TypeError", FAILURE_TYPE_CHANGE, (
                        f"{column.type} values from row {start} on can't be "
                        f"stored losslessly as the file's {spec.type} column "
                        f"(its type comes from the rows before)"
                    ))
                column = cast
        arrays.append(column if column is not None else pa.nulls(table.num_rows, spec.type))
    return pa.Table.from_arrays(arrays, schema=schema)


def _arrow_first_valid(column) -> int | None:
    """Index of the first non-null value in an Arrow column, or None."""
    import pyarrow.compute as pc

    index = pc.index(pc.is_valid(column), True).as_py()
    return None if index < 0 else index


def _arrow_array_storable(arrow_type) -> bool:
    """True if HDF5 and Zarr can hold a column of this Arrow type when it
    first appears in a later chunk: numbers and booleans (as float64 with
    NaN for the rows before), text (empty string) and all-null columns."""
    import pyarrow as pa

    return (
        pa.types.is_integer(arrow_type) or pa.types.is_floating(arrow_type)
        or pa.types.is_boolean(arrow_type) or pa.types.is_null(arrow_type)
        or _arrow_is_text(arrow_type)
    )


def _polars_array_storable(dtype) -> bool:
    """:func:`_arrow_array_storable` for a polars dtype."""
    return (
        dtype.is_numeric() and not dtype.is_decimal()
        or dtype in (pl.Boolean, pl.Null) or _is_text(dtype)
    )


def _polars_first_valid(series) -> int | None:
    """:func:`_arrow_first_valid` for a polars Series."""
    if series.null_count() == series.len():
        return None
    return int(series.is_not_null().arg_max())


def _arrow_is_text(arrow_type) -> bool:
    """True for Arrow string types, and dictionaries of them (polars
    Categorical / Enum)."""
    import pyarrow as pa

    if pa.types.is_dictionary(arrow_type):
        arrow_type = arrow_type.value_type
    is_view = getattr(pa.types, "is_string_view", lambda t: False)
    return (
        pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)
        or is_view(arrow_type)
    )


def _lossless_cast(column, target):
    """``column`` cast to the Arrow type ``target``, or None if any value
    wouldn't survive it. Arrow's safe cast still lets some lossy casts
    through (float64 to float32, int to bool, "01" to 1), so the result
    must also cast back to the original values."""
    import pyarrow as pa
    import pyarrow.compute as pc

    try:
        cast = pc.cast(column, target, safe=True)
        if pa.types.is_null(column.type):
            return cast
        back = pc.cast(cast, column.type, safe=True)
        # polars' equals counts null == null and NaN == NaN as equal.
        if pl.from_arrow(back).equals(pl.from_arrow(column)):
            return cast
    except Exception:
        pass
    return None


def _stream_csv(chunks: Iterable, output_path: Path, name: str) -> ExportResult:
    """Stream chunks to one CSV file. The header comes from the first
    chunk (see :class:`_FixedColumns`); a null is an empty field."""
    filepath = output_path / f"{name}.csv"
    rows_written = 0
    fixed: _FixedColumns | None = None
    with open(filepath, "wb") as f:
        for chunk in chunks:
            first = fixed is None
            if first:
                fixed = _FixedColumns(chunk.columns, "CSV header")
            else:
                fixed.report_new(
                    chunk.columns, rows_written, chunk.height,
                    lambda col: _polars_array_storable(chunk.schema[col]),
                    lambda col: _polars_first_valid(chunk[col]),
                )
                chunk = chunk.with_columns([
                    pl.lit(None).alias(c) for c in fixed.columns if c not in chunk.columns
                ]).select(fixed.columns)
            csv_bytes = chunk.write_csv(file=None, include_header=first).encode("utf-8")
            f.write(csv_bytes)
            rows_written += chunk.height
    logger.info("Streamed %d rows to %s", rows_written, filepath)
    if fixed is not None and fixed.failures:
        raise ExportError(fixed.failures, filepath)
    return ExportResult(path=filepath, rows_written=rows_written)


# HDF5 caches chunks per dataset: 8 MiB, indexed by an 8191-slot (64 KiB)
# table, by default since HDF5 2.0, which h5py 3.16 bundles. This writer
# only appends, so a written chunk is never read again and the cache just
# holds it: peak RSS grew by up to 8 MiB per column with the row count.
# With a fixed chunk length (h5py's own guess for these datasets) a cache
# of a few chunks still keeps each column's trailing partial chunk between
# appends. The widest element is a 16-byte variable-length string reference.
_HDF5_CHUNK_ROWS = 1024
_HDF5_CHUNK_CACHE = {"rdcc_nbytes": 4 * 16 * _HDF5_CHUNK_ROWS, "rdcc_nslots": 521}


# What HDF5 still has to write when a file is closed: each column's trailing
# chunk and the index of the chunks.
_HDF5_CLOSING_BYTES = 4 * 1024 * 1024


def _hdf5_room(folder: Path, needs: int) -> None:
    """Raise ``ENOSPC`` unless ``folder``'s disk has ``needs`` bytes free.

    HDF5 can't recover from a write that fails: closing the file fails too,
    and the process then crashes. So stop while the file can still be closed.
    """
    try:
        usage = shutil.disk_usage(folder)
    except OSError:
        return
    if usage.total and usage.free < needs + _HDF5_CLOSING_BYTES:
        raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC), str(folder))


def _stream_hdf5(chunks: Iterable, output_path: Path, name: str) -> ExportResult:
    """Stream chunks to HDF5 using resizable datasets (append mode).

    Each column becomes a resizable dataset; each chunk extends it.
    Dataset dtypes come from the polars schema (see
    :class:`_NumpyColumns`: integers and Booleans as float64 with NaN for
    a missing value). String columns are variable-length UTF-8, with a
    missing string written as ``""`` (h5py reads them back as ``bytes``;
    ``dataset.asstr()[:]`` gives ``str``). Every dataset has one row per
    ``timestamp_ns`` (see :func:`_write_numpy_columns`). Columns that fail
    to serialize are removed from the file and reported.
    """
    with HeldSignals() as signals:
        # A call of its own, so h5py's objects are gone before signals run again.
        rows_written, failures = _write_hdf5(chunks, output_path, name, signals)
    filepath = output_path / f"{name}.h5"
    logger.info("Streamed %d rows to %s", rows_written, filepath)
    if failures:
        raise ExportError(failures, filepath)
    return ExportResult(path=filepath, rows_written=rows_written, failures=failures)


def _write_hdf5(
    chunks: Iterable, output_path: Path, name: str, signals: HeldSignals,
) -> tuple[int, list[ExportColumnFailure]]:
    """:func:`_stream_hdf5`'s file. A stop waits for a column at most."""
    import h5py

    with h5py.File(output_path / f"{name}.h5", "w", **_HDF5_CHUNK_CACHE) as f:
        group = f.create_group(name)
        datasets: dict[str, h5py.Dataset] = {}

        def append(col: str, arr: np.ndarray, text: bool) -> None:
            signals.check()
            if col not in datasets:
                if text:
                    datasets[col] = group.create_dataset(
                        col, shape=(0,), maxshape=(None,),
                        chunks=(_HDF5_CHUNK_ROWS,),
                        dtype=h5py.string_dtype(),
                    )
                else:
                    datasets[col] = group.create_dataset(
                        col, shape=(0,), maxshape=(None,),
                        chunks=(_HDF5_CHUNK_ROWS,),
                        dtype=arr.dtype, compression="gzip",
                    )
            if len(arr) == 0:
                return
            # Text by its reference and characters, numbers uncompressed.
            _hdf5_room(output_path, sum(map(len, arr)) * 4 + 16 * len(arr) if text else arr.nbytes)
            ds = datasets[col]
            start = ds.shape[0]
            ds.resize((start + len(arr),))
            ds[start:] = arr

        rows_written, failures = _write_numpy_columns(signals.between(chunks), append, name)
        for failure in failures:
            if failure.column in datasets:
                del group[failure.column]
    return rows_written, failures


def _stream_numpy(chunks: Iterable, output_path: Path, name: str) -> ExportResult:
    """Write chunks into an .npz archive.

    NumPy's .npz format can't be incrementally appended, so this writer
    accumulates column arrays in memory and writes them at the end. Memory scales with total topic size, NOT chunk size —
    the v0.4.0 ``Exporter.export`` pre-flight refuses topics larger
    than ``NUMPY_HARD_CAP`` (1 M rows) before reaching here, raising
    :class:`LargeTopicError` with a pointer to Parquet (which streams).
    The cap exists because past ~1 M rows the materialized arrays
    plus compression buffers easily exceed 1 GB. Column dtypes
    follow :class:`_NumpyColumns`, as for HDF5 and Zarr.

    String columns are fixed-width unicode (``<U``, every row as wide as
    the longest value, 4 bytes per character), a missing string written
    as ``""``. Unlike an object array, that loads with ``np.load``'s
    default ``allow_pickle=False``. One long value widens every row, so
    a column whose fixed-width array would pass
    ``_NPZ_TEXT_WARN_BYTES`` logs a warning pointing to Parquet and Zarr,
    which store each string at its own length.
    """
    filepath = output_path / f"{name}.npz"
    col_chunks: dict[str, list[np.ndarray]] = {}
    text_cols: set[str] = set()

    def append(col: str, arr: np.ndarray, text: bool) -> None:
        if text:
            text_cols.add(col)
        col_chunks.setdefault(col, []).append(arr)

    rows_written, failures = _write_numpy_columns(chunks, append, name)
    failed_cols = {failure.column for failure in failures}

    # Written here and not by np.savez_compressed, which takes the arrays as
    # keyword arguments: a field called `file` (/rosout has one) clashed with
    # its own. Joined one column at a time, its parts released as it goes, so
    # the parts and the joined arrays are never all held at once.
    with zipfile.ZipFile(filepath, "w", zipfile.ZIP_DEFLATED) as archive:
        for col in list(col_chunks):
            parts = col_chunks.pop(col)
            if col in failed_cols:
                continue
            if col in text_cols:
                array = _fixed_width_text(col, parts, name)
            else:
                array = np.concatenate(parts) if len(parts) > 1 else parts[0]
            del parts
            with archive.open(f"{col}.npy", "w", force_zip64=True) as f:
                np.lib.format.write_array(f, array, allow_pickle=False)

    logger.info("Streamed %d rows to %s", rows_written, filepath)
    if failures:
        raise ExportError(failures, filepath)
    return ExportResult(path=filepath, rows_written=rows_written, failures=failures)


def _fixed_width_text(col: str, parts: list[np.ndarray], table: str) -> np.ndarray:
    """One ``<U`` array from a text column's object-array parts.

    Filled part by part, each part dropped once copied, so only one
    fixed-width copy of the column is ever built (``np.concatenate`` of
    per-part ``<U`` arrays holds two).
    """
    total = sum(len(part) for part in parts)
    width = max(1, max((max(map(len, part), default=0) for part in parts), default=0))
    nbytes = total * width * 4
    if nbytes > _NPZ_TEXT_WARN_BYTES:
        logger.warning(
            "%s: column %r is written to .npz as fixed-width text: %d rows, each "
            "as wide as its longest value (%d characters), %.0f MB before "
            "compression and in memory while writing. Export to Parquet or "
            "Zarr to store each string at its own length.",
            table, col, total, width, nbytes / 2**20,
        )
    out = np.empty(total, dtype=f"<U{width}")
    start = 0
    for i, part in enumerate(parts):
        out[start:start + len(part)] = part
        start += len(part)
        parts[i] = None
    return out


def _stream_zarr(chunks: Iterable, output_path: Path, name: str) -> ExportResult:
    """Stream chunks to Zarr using appendable chunked arrays.

    Compatible with both zarr 2.x (DirectoryStore + create_dataset) and
    zarr 3.x (LocalStore + create_array). Detected at import time.
    Either way: peak memory bounded by chunk size, not topic size.
    Array dtypes follow :class:`_NumpyColumns`, as for HDF5. String
    columns are variable-length UTF-8 arrays (zarr 3's string dtype, or
    zarr 2's ``VLenUTF8`` object codec), with a missing string written as
    ``""``; ``zarr.open(path)[col][:]`` reads them back as text. Every
    array has one row per ``timestamp_ns`` (see
    :func:`_write_numpy_columns`) and ``CHUNK_SIZE``-row Zarr chunks,
    whatever the size of the chunk that created it. Smaller chunks (synced
    or downsampled exports) are gathered up to that size first: Zarr
    rewrites the last chunk file on every append that doesn't fill it.
    Columns that fail to serialize are removed from the store and reported.
    An array is called what its column is, unless another differs only in
    case (``T`` and ``t`` in a ROS 1 message): it is a folder, and macOS and
    Windows have one for both. The second is ``t_2`` then, with a warning and
    the column's name in its ``column`` attribute.
    A store that takes the place of one that people added arrays to is
    written in that one's Zarr format, or theirs couldn't be read in it.
    """
    zarr = load_extra("zarr", "all-exports", "Zarr export", "the zarr package")
    filepath = output_path / f"{name}.zarr"
    filepath.parent.mkdir(parents=True, exist_ok=True)
    # Zarr 3 writes from a thread of its own. After a Ctrl-C it would go on
    # with that, in a folder that is being removed.
    with HeldSignals() as signals:
        rows_written, failures = _write_zarr(zarr, _in_chunks_of(chunks, CHUNK_SIZE), filepath, signals)
    logger.info("Streamed %d rows to %s", rows_written, filepath)
    if failures:
        raise ExportError(failures, filepath)
    return ExportResult(path=filepath, rows_written=rows_written, failures=failures)


def _write_zarr(
    zarr, chunks: Iterable, filepath: Path, signals: HeldSignals,
) -> tuple[int, list[ExportColumnFailure]]:
    """:func:`_stream_zarr`'s store. A stop waits for a column at most."""
    from resurrector.core.output_folder import zarr_format_for

    # Zarr 2.x → 3.x renamed DirectoryStore → LocalStore and create_dataset →
    # create_array. Detect via attribute presence to support both.
    zarr_v3 = not hasattr(zarr, "DirectoryStore")
    zarr_format = zarr_format_for(filepath, 3 if zarr_v3 else 2)
    if zarr_v3:
        store = zarr.storage.LocalStore(str(filepath))
        root = zarr.create_group(store=store, overwrite=True, zarr_format=zarr_format)
    elif zarr_format == 3:
        raise ValueError(
            f"{filepath.name} in the output folder has arrays that no export is known to have written, in Zarr format 3, "
            f"and Zarr {zarr.__version__} here can't write that. Choose another output folder, delete that store, or "
            f"install Zarr 3 (Python 3.11 and newer)."
        )
    else:
        store = zarr.DirectoryStore(str(filepath))  # type: ignore[attr-defined]
        root = zarr.group(store, overwrite=True)

    arrays: dict = {}
    names: dict[str, str] = {}

    def append(col: str, arr: np.ndarray, text: bool) -> None:
        signals.check()
        if col not in arrays:
            name = names[col] = free_name(col, {n.casefold() for n in names.values()})
            # Not the size of the chunk that types the column: a 3-row tail
            # typing a column held through 100k null rows would otherwise
            # store those rows as 33k 3-row chunk files.
            chunk_shape = (CHUNK_SIZE,)
            if zarr_v3:
                # For dtype=str, zarr 3.0 to 3.1.0 warn that the string
                # dtype isn't in the v3 spec yet. Left visible: other v3
                # readers of that era may not open these arrays.
                arrays[col] = root.create_array(
                    name=name, shape=(0,), chunks=chunk_shape,
                    dtype=str if text else arr.dtype,
                )
            elif text:
                import numcodecs
                arrays[col] = root.create_dataset(  # type: ignore[attr-defined]
                    name, shape=(0,), chunks=chunk_shape,
                    dtype=object, object_codec=numcodecs.VLenUTF8(),
                )
            else:
                arrays[col] = root.create_dataset(  # type: ignore[attr-defined]
                    name, shape=(0,), chunks=chunk_shape, dtype=arr.dtype,
                )
            if name != col:
                arrays[col].attrs["column"] = col
                logger.warning("%s: %s is in the array %s: names that differ only in case are one folder on macOS "
                               "and Windows.", filepath.name, col, name)
        if len(arr):
            arrays[col].append(arr)

    rows_written, failures = _write_numpy_columns(signals.between(chunks), append, filepath.stem)
    for failure in failures:
        if failure.column in arrays:
            del root[names[failure.column]]
    return rows_written, failures
