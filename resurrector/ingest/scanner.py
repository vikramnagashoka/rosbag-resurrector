"""Recursively scan directories for rosbag/MCAP files.

Two discovery modes:

1. **File-extension scan.** Any file ending in ``.mcap``, ``.bag``, or
   ``.db3`` is a bag candidate.

2. **ROS 2 directory-format scan.** Real ROS 2 bags are commonly
   *directories* containing a ``metadata.yaml`` plus one or more
   ``.db3`` shards. The directory itself is the bag — recursing into it
   and treating each shard as a standalone bag would index a single
   recording N times. We detect a ROS 2 bag directory by the presence
   of ``metadata.yaml`` and treat the directory as the canonical path.
"""

from __future__ import annotations

import contextvars
import errno
import functools
import hashlib
import itertools
import logging
import os
import re
import shlex
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from resurrector.core.exceptions import BagEndingError
from resurrector.core.paths import user_path

logger = logging.getLogger(__name__)

BAG_EXTENSIONS = {".mcap", ".bag", ".db3"}

# Marker filename inside a ROS 2 directory bag. Per the rosbag2 spec,
# the metadata.yaml at the bag-directory root describes the storage
# plugin and the .db3 shards.
ROS2_BAG_MARKER = "metadata.yaml"

# The folder resurrector.ingest.convert writes in until its copy is complete.
CONVERTING_PREFIX = ".resurrector-convert-"


@dataclass
class ScannedFile:
    """Metadata about a discovered bag file.

    The ``fingerprint`` field is a fast change-detection hash computed
    from the first 1 MB plus the file size — NOT a real cryptographic
    digest of the file's full contents. Two copies with identical
    fingerprints can have different frames beyond that prefix.
    Users who need a real SHA256 (reproducibility, supply-chain audit)
    must opt in via ``resurrector scan --full-hash``, which populates
    ``sha256_full`` in the index.
    """
    path: Path
    extension: str
    size_bytes: int
    fingerprint: str
    mtime: float
    sha256_full: str | None = None
    ctime_ns: int | None = None  # recording_ctime_ns()

    @property
    def format(self) -> str:
        if self.extension == ".mcap":
            return "mcap"
        elif self.extension == ".bag":
            return "ros1bag"
        elif self.extension == ".db3":
            return "ros2db3"
        return "unknown"


FINGERPRINT_BYTES = 1024 * 1024


def _fingerprint_fast(path: Path, chunk_size: int = 8192) -> str:
    """Compute a fast change-detection fingerprint.

    Hashes the first 1 MB of the file plus the total file size. This is
    NOT a cryptographic digest — it cannot detect changes past the first
    megabyte if the size is unchanged. Use ``_compute_sha256_full()``
    when you need a real hash (e.g. for reproducibility manifests).

    The fingerprint is named honestly so the index doesn't claim to have
    a property it doesn't.
    """
    h = hashlib.sha256()
    bytes_read = 0
    with open(path, "rb") as f:
        while bytes_read < FINGERPRINT_BYTES:
            chunk = f.read(min(chunk_size, FINGERPRINT_BYTES - bytes_read))
            if not chunk:
                break
            h.update(chunk)
            bytes_read += len(chunk)
    h.update(str(path.stat().st_size).encode())
    return h.hexdigest()


def fingerprint_of(path: Path) -> str:
    """The fingerprint a scan gives the bag file or ROS 2 folder ``path``."""
    return _fingerprint_fast(path / ROS2_BAG_MARKER if path.is_dir() else path)


def _compute_sha256_full(*files: Path, chunk_size: int = 1024 * 1024) -> str:
    """Compute a real SHA256 over every byte of the file, or of several one
    after another (``cat a b | shasum -a 256``).

    Used when the user passes ``--full-hash`` to ``resurrector scan``,
    or when computing dataset manifests where reproducibility matters.
    """
    h = hashlib.sha256()
    for path in files:
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(chunk_size), b""):
                h.update(chunk)
    return h.hexdigest()


def is_ros2_bag_directory(path: Path) -> bool:
    """True if ``path`` is a directory containing a rosbag2 metadata.yaml."""
    return path.is_dir() and (path / ROS2_BAG_MARKER).is_file()


def _recording_info(folder: Path) -> dict:
    """Read rosbag2 metadata, including quoted keys and multiline YAML lists."""
    import yaml

    try:
        text = (folder / ROS2_BAG_MARKER).read_text(encoding="utf-8", errors="replace")
        # Only strings and lists are needed. Never construct types (e.g.
        # dates) or interpret tags from the recorder's custom_data.
        data = yaml.load(text, Loader=yaml.BaseLoader)
    except (OSError, yaml.YAMLError, RecursionError):
        return {}
    if not isinstance(data, dict):
        return {}
    info = data.get("rosbag2_bagfile_information", data)
    return info if isinstance(info, dict) else {}


def ros2_mcap_files(path: Path) -> list[Path]:
    """The ``.mcap`` files of a rosbag2 directory recorded with MCAP storage.

    Empty for anything else, including a ``.db3`` bag directory that holds
    an ``.mcap`` converted from it. MCAP is rosbag2's default storage since
    Iron; such a directory is opened through its MCAP files directly.
    """
    if not is_ros2_bag_directory(path) or _recording_info(path).get("storage_identifier") != "mcap":
        return []
    return sorted(p for p in path.glob("*.mcap") if p.is_file())


def ros2_shards(path: Path) -> list[Path]:
    """The recording files of a rosbag2 directory: ``.db3``, and anything
    ``ros2 bag record --compression-mode file`` compressed. An ``.mcap``
    beside them was converted from them, so it isn't listed."""
    return sorted(p for pattern in ("*.db3", "*.db3.zstd", "*.mcap.zstd") for p in path.glob(pattern)
                  if p.is_file())


def _bare(name: str) -> str:
    """The name a file was recorded under: without ``.zstd``, and for the MCAP copy of a ``.db3``, the ``.db3``'s."""
    name = name.removesuffix(".zstd")
    source = name.removesuffix(".mcap")
    return source if source.endswith(".db3") else name


def _files(path: Path) -> tuple[list[str], set[str]]:
    """The names that the ``metadata.yaml`` of the rosbag2 recording at ``path`` (its folder, or
    one of its files) lists, in order, and those in its folder, as :func:`_bare` has them: a listed
    file may have been compressed, decompressed or converted since."""
    folder = path if path.is_dir() else path.parent
    names = _recording_info(folder).get("relative_file_paths")
    if not isinstance(names, list):
        return [], set()
    # Foxy and earlier list trip/trip_0.db3, with the folder's name at the time.
    listed = [Path(p).name for p in names if isinstance(p, str) and p]
    wanted = {_bare(name) for name in listed}
    if path != folder and _bare(path.name) not in wanted:
        return [], set()  # beside the recording, not of it
    try:
        # A directory or a dangling symlink doesn't supply a recording.
        with os.scandir(folder) as entries:
            there = {name for entry in entries if (name := _bare(entry.name)) in wanted and entry.is_file()}
    except OSError:
        return [], set()
    return listed, there


def missing_files(path: Path) -> list[str]:
    """The files that the ``metadata.yaml`` of a rosbag2 recording lists and
    that aren't in its folder. ``path`` is the folder, or one of the
    recording's files."""
    listed, there = _files(path)
    return [name for name in listed if _bare(name) not in there]


def files_around(path: Path) -> tuple[list[Path], list[Path]]:
    """The MCAP files of the same split recording before ``path`` and after it, the nearest
    first, each up to the first one that isn't there."""
    listed, _ = _files(path)
    if len(listed) < 2 or path.name not in listed:
        return [], []
    at = listed.index(path.name)
    return tuple([path.parent / name for name in itertools.takewhile(
        lambda name: name.endswith(".mcap") and (path.parent / name).is_file(), names)]
        for names in (reversed(listed[:at]), listed[at + 1:]))


def missing_note(path: Path) -> str | None:
    """A sentence that names :func:`missing_files`, or None when all are there."""
    missing = missing_files(path)
    if not missing:
        return None
    folder = path if path.is_dir() else path.parent
    shown = ", ".join(missing[:3]) + (f" and {len(missing) - 3} more" if len(missing) > 3 else "")
    return (f"Part of this recording is missing: the {ROS2_BAG_MARKER} in {folder.resolve().name} lists "
            f"{shown}, which {'is' if len(missing) == 1 else 'are'}n't in the folder.")


# trip_0.mcap, as rosbag2 numbers the files of a split recording: from 0, without zeros in front.
_NUMBERED = re.compile(r"(.+)_(0|[1-9]\d{0,4})(\.mcap|\.db3)")


def numbering_note(path: Path) -> str | None:
    """A sentence on the numbers that the files in the folder of ``path`` skip, or None.

    For a split recording that was copied without its ``metadata.yaml``. Unlike
    :func:`missing_note` it's a guess, because people number their takes too. So
    every recording in the folder has to be one of the files, there has to be a
    number 0, and no more may be gone than are there, unless the files are named
    after the folder, as rosbag2 does.
    """
    if not _NUMBERED.fullmatch(_bare(path.name)):
        return None
    try:
        return _numbering_note(path.parent, os.stat(path.parent).st_mtime_ns)
    except OSError:
        return None


@functools.lru_cache(maxsize=256)
def _numbering_note(folder: Path, _changed_ns: int) -> str | None:
    """For all the files of ``folder`` at once: each one that is opened asks."""
    names = os.listdir(folder)
    if ROS2_BAG_MARKER in names:
        return None
    files = {_bare(n) for n in names if not n.startswith(".")}
    found = [_NUMBERED.fullmatch(n) for n in files if Path(n).suffix.lower() in BAG_EXTENSIONS]
    if not all(found) or len(kinds := {(m[1], m[3]) for m in found}) != 1:
        return None
    [(prefix, ending)] = kinds
    there = {int(m[2]) for m in found}
    gone = [n for n in range(max(there)) if n not in there]
    if not gone or gone[0] == 0 or (len(gone) > len(there) and prefix != folder.resolve().name):
        return None
    shown = ", ".join(f"{prefix}_{n}{ending}" for n in gone[:3]) + (f" and {len(gone) - 3} more" if len(gone) > 3 else "")
    return (f"Part of this recording may be missing: the files in {folder.resolve().name} are numbered as those of a "
            f"split recording, {prefix}_0{ending} to {prefix}_{max(there)}{ending}, and {shown} "
            f"{'is' if len(gone) == 1 else 'are'}n't there. There is no {ROS2_BAG_MARKER} to say which files belong to it.")


# What say_missing has said: once a process, and once in each agent tool call.
SAID: contextvars.ContextVar[set[str]] = contextvars.ContextVar("resurrector_said", default=set())


def say_missing(path: Path, log: bool = True) -> str | None:
    """:func:`missing_note` of a bag that's being opened, logged the first time.
    Without ``log`` it counts as said: whoever asks has another place for it.
    The guess of :func:`numbering_note` is only logged."""
    note = missing_note(path)
    said = note or numbering_note(path)
    if said and said not in SAID.get():
        SAID.get().add(said)
        if log or not note:
            logger.warning(said)
    return note


def recording_size(path: Path) -> int:
    """A bag's size on disk: the file's, or a rosbag2 directory's recording
    files together."""
    if path.is_dir():
        return sum(p.stat().st_size for p in (*ros2_shards(path), path / ROS2_BAG_MARKER))
    return path.stat().st_size


def recording_name(path: Path) -> str:
    """What to call a recording in the name of a file made from it: without
    ``.mcap``, ``.bag`` or ``.db3``. A recording folder has no such ending,
    and what follows the last dot in ``run_12.30`` tells it from ``run_12.00``."""
    return path.stem if path.suffix.lower() in BAG_EXTENSIONS else path.name


def is_compressed_bag(path: Path) -> bool:
    """``run.mcap.zstd`` or ``run.db3.zstd``: a recording that ``ros2 bag
    record --compression-mode file`` compressed as a whole file."""
    return path.suffix.lower() == ".zstd" and Path(path.stem).suffix.lower() in BAG_EXTENSIONS


def check_mcap_name(path: Path) -> None:
    """Raise :class:`BagEndingError` unless a bag written to ``path`` opens
    again. A bag's format is told from its name."""
    if path.suffix.lower() != ".mcap":
        stem = path.with_name(recording_name(path))
        raise BagEndingError(path, stem.with_name(stem.name + ".mcap"))


# The first bytes of an MCAP file, a ROS 1 bag and a .db3.
_FIRST_BYTES = (b"\x89MCAP0\r\n", b"#ROSBAG V", b"SQLite format 3\0")


def is_recording(path: Path) -> bool:
    """Whether ``path`` is a bag, one of a rosbag2 folder's files, or has a
    bag's name with nothing there yet. For a file about to be written: a bag
    is known by its first bytes too, so a link to one under another name
    counts."""
    real = Path(os.path.realpath(path))
    if any(p.suffix.lower() in BAG_EXTENSIONS or is_compressed_bag(p) for p in (path, real)):
        return True
    if is_ros2_bag_directory(real) or real.name == ROS2_BAG_MARKER and is_ros2_bag_directory(real.parent):
        return True
    try:
        if not real.is_file():  # not a pipe, which reading would drain
            return False
        with open(real, "rb") as f:
            return f.read(16).startswith(_FIRST_BYTES)
    except OSError:
        return False


def recording_mtime_ns(path: Path) -> int:
    """When a bag last changed: the file, or the newest of a rosbag2
    directory's files."""
    if path.is_dir():
        return max(p.stat().st_mtime_ns for p in (path / ROS2_BAG_MARKER, *ros2_shards(path)))
    return path.stat().st_mtime_ns


def recording_ctime_ns(path: Path) -> int | None:
    """When a bag was last written here, or its name or rights changed. The
    system keeps this time itself, so it tells a bag from another file put in
    its place, also one that brings the same size and modification time along
    (``cp -p``, ``scp -p``, Finder). None on Windows, which doesn't give it."""
    if os.name == "nt":
        return None
    files = (path / ROS2_BAG_MARKER, *ros2_shards(path)) if path.is_dir() else (path,)
    return max(p.stat().st_ctime_ns for p in files)


OnError = Callable[[Path, OSError], None]


def is_bag_path(path: Path) -> bool:
    """Whether a path :func:`scan_path` couldn't read stands for a bag (a bag
    file, or a file inside a ROS 2 bag folder) rather than a folder, which
    may hold no bags at all: every ext4 mount root has a locked
    ``lost+found``. Callers count only bags as failed."""
    path = Path(path)
    return path.suffix.lower() in BAG_EXTENSIONS or not path.is_dir()


def _log_unreadable(path: Path, error: OSError) -> None:
    logger.warning("Skipped %s, can't read it: %s", path, error.strerror or error)


def _walk(path: Path, on_error: OnError) -> tuple[list[Path], set[Path]]:
    """Every file and folder under ``path``, sorted like ``sorted(path.rglob("*"))``,
    and the folders that couldn't be listed (already passed to ``on_error``).

    rglob drops a subfolder it can't list without a word (3.13+) or
    raises later on its contents (3.10-3.12); os.walk reports each one.
    """
    unlisted: set[Path] = set()

    def report(e: OSError) -> None:
        folder = Path(e.filename) if e.filename else path
        unlisted.add(folder)
        on_error(folder, e)

    entries: list[Path] = []
    for folder, dirs, files in os.walk(path, onerror=report):
        if not os.access(folder, os.X_OK):
            # Listable but not enterable (read without execute, e.g. after
            # `chmod -R 644`): its entries can't be opened or even stat'ed,
            # so report the folder once rather than each name in it.
            report(PermissionError(errno.EACCES, os.strerror(errno.EACCES), folder))
            dirs[:] = []
            continue
        # A conversion being written, or one that was killed.
        dirs[:] = [d for d in dirs if not d.startswith(CONVERTING_PREFIX)]
        entries.extend(Path(folder, name) for name in (*dirs, *files))
    return sorted(entries), unlisted


def scan_path(path: str | Path, full_hash: bool = False, on_error: OnError | None = None,
              keep: Callable[[Path], bool] | None = None) -> list[ScannedFile]:
    """Scan a file or directory for bag files.

    Args:
        path: A file path or directory to scan recursively. ``~`` is expanded.
        full_hash: If True, also compute a real SHA256 over every byte
            of each file and populate ``ScannedFile.sha256_full``. Slow
            on large bags — only enable when the index needs to be
            cryptographically reproducible.
        on_error: Called with ``(path, error)`` for each bag or folder
            that can't be read (e.g. permission denied); the scan skips
            it and goes on. Default: log a warning.
        keep: Called with each bag found, by the path it was found at,
            before it's read. False leaves the bag out.

    Returns:
        List of ScannedFile objects for each discovered bag file. A ROS 2
        bag directory recorded with MCAP storage gives one entry per
        ``.mcap`` file in it; a ``.db3`` one is a single entry pointing to
        the directory itself (not the .db3 shards inside).

    Raises:
        FileNotFoundError: If ``path`` does not exist.
    """
    path = user_path(path)
    if not path.exists():
        raise FileNotFoundError(f"Path does not exist: {path}")
    report = on_error or _log_unreadable

    results: list[ScannedFile] = []

    def add(entry: Path, scan_one: Callable[..., ScannedFile]) -> None:
        try:
            if keep is not None and not keep(entry):
                return
            results.append(scan_one(entry, full_hash=full_hash))
        except OSError as e:
            report(entry, e)

    _find(path, add, report)
    results.sort(key=lambda f: f.path)
    return results


def bags_at(path: Path, on_error: OnError | None = None) -> list[Path]:
    """The bags :func:`scan_path` finds at ``path``, without reading any of them."""
    found: list[Path] = []
    _find(path, lambda entry, scan_one: found.append(entry), on_error or _log_unreadable)
    return sorted(found)


def _find(path: Path, add: Callable, report: OnError) -> None:
    try:
        if path.is_file():
            add_bag_file(path, add, report)
        elif ros2_mcap_files(path):
            for m in ros2_mcap_files(path):
                add(m, _scan_file)
        elif is_ros2_bag_directory(path):
            # The argument itself is a ROS 2 bag directory.
            add(path, _scan_ros2_directory)
        elif path.is_dir():
            _scan_folder(path, add, report)
    except OSError as e:  # 3.10-3.12: is_file() raises on a folder this user can't enter
        report(path, e)


def add_bag_file(path: Path, add: Callable, report: OnError) -> None:
    """Hand the file to ``add`` if it's a bag, and to ``report`` if it's one compressed as a whole."""
    if path.suffix.lower() in BAG_EXTENSIONS:
        add(path, _scan_file)
    elif is_compressed_bag(path) and not path.with_suffix("").exists():
        # In brackets: the callers end the sentence with a full stop, which would
        # read as part of the path.
        report(path, OSError("it's compressed as a whole file. Decompress it first "
                             f"(zstd -d {shlex.quote(str(path))})"))


def _scan_folder(path: Path, add: Callable, report: OnError) -> None:
    """Every bag under the folder ``path``, handed to ``add``.

    Treats any ROS 2 bag directory as a single unit: doesn't recurse into
    one looking for its own .db3 shards. The MCAP copy that opening a .bag
    or .db3 recording leaves beside it isn't a second bag.
    """
    from resurrector.ingest.convert import is_converted_copy

    seen_ros2_roots: set[Path] = set()
    entries, unlisted = _walk(path, report)
    for entry in entries:
        try:
            if entry.is_dir() and is_ros2_bag_directory(entry):
                if ros2_mcap_files(entry):
                    continue  # its .mcap files are indexed as files below
                resolved = entry.resolve()
                if resolved in seen_ros2_roots:
                    continue
                seen_ros2_roots.add(resolved)
                add(entry, _scan_ros2_directory)
                continue
            if not entry.is_file():
                continue
            # Skip any file that lives inside a ROS 2 bag directory we
            # already indexed, a link to a shard kept elsewhere included.
            if any(root in (entry.parent.resolve() / entry.name).parents for root in seen_ros2_roots):
                continue
            if is_converted_copy(entry):
                continue
            add_bag_file(entry, add, report)
        except OSError as e:
            # 3.10-3.12: is_file() raises on a folder this user can't
            # enter, which the walk already reported.
            if entry not in unlisted:
                report(entry, e)


def _scan_file(path: Path, full_hash: bool = False) -> ScannedFile:
    """Create a ScannedFile for a single bag file (.mcap, .bag, or .db3)."""
    stat = path.stat()
    return ScannedFile(
        path=path.resolve(),
        extension=path.suffix.lower(),
        size_bytes=stat.st_size,
        fingerprint=_fingerprint_fast(path),
        mtime=stat.st_mtime,
        sha256_full=_compute_sha256_full(path) if full_hash else None,
        ctime_ns=recording_ctime_ns(path),
    )


def _scan_ros2_directory(path: Path, full_hash: bool = False) -> ScannedFile:
    """Create a ScannedFile for a ROS 2 directory bag.

    Aggregates size across the metadata.yaml + every shard.
    The fingerprint is of the metadata.yaml only — bag contents live in
    the .db3 shards but metadata.yaml changes whenever the bag is
    re-recorded, which is the change-detection signal we need. The
    (optional) full hash is of metadata.yaml and then every shard by name.
    """
    metadata = path / ROS2_BAG_MARKER
    return ScannedFile(
        path=path.resolve(),
        extension=".db3",  # canonical ROS 2 bag marker for downstream code
        size_bytes=recording_size(path),
        fingerprint=_fingerprint_fast(metadata),
        mtime=max(p.stat().st_mtime for p in (metadata, *ros2_shards(path))),
        sha256_full=_compute_sha256_full(metadata, *ros2_shards(path)) if full_hash else None,
        ctime_ns=recording_ctime_ns(path),
    )


def scan(path: str | Path, full_hash: bool = False,
         on_error: OnError | None = None) -> list[ScannedFile]:
    """Discover bag files at a path. Returns a :class:`ScannedFile` per bag.

    Public API; an alias for :func:`scan_path`. Walks ``path`` recursively
    if it's a directory, identifies every supported bag (``.mcap``,
    ``.bag``, ROS 2 directory format), and builds a :class:`ScannedFile`
    record for each one. Does NOT touch the index database — pair with
    :class:`BagIndex.upsert_bag` if you want indexing.

    A ROS 2 directory bag (a directory containing ``metadata.yaml`` plus
    one or more ``.db3`` shards) is returned as a single entry, not one
    entry per shard.

    Args:
        path: File or directory to scan.
        full_hash: When True, also compute a real SHA256 over every byte
            and populate ``ScannedFile.sha256_full``. Slow for large bags
            — only set this when the index needs cryptographic
            reproducibility (matches ``resurrector scan --full-hash`` from
            the CLI). Default uses a fast first-1MB-plus-size fingerprint
            that's sufficient for change detection.
        on_error: Called with ``(path, error)`` for each bag or folder
            that can't be read; the scan skips it and goes on. Default:
            log a warning.

    Returns:
        List of :class:`ScannedFile` records, sorted by path. Empty list
        if no bags were found.

    Raises:
        FileNotFoundError: If ``path`` does not exist.

    Example::

        from resurrector import scan

        for found in scan("~/recordings"):
            print(f"{found.path}  ({found.size_bytes:,} bytes)")
    """
    return scan_path(path, full_hash=full_hash, on_error=on_error)
