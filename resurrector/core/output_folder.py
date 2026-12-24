"""Put an export in its folder whole, and never beside an older one.

Every exporter writes into a hidden folder inside the output folder. When
all of it is written, the files move to their names in one go; when the
export fails, is stopped with Ctrl-C or runs out of disk, the hidden folder
is removed and the output folder is as it was. So a file under its final
name is always complete.

``.resurrector-export.json`` in the output folder lists the files an export
wrote, with their sizes and times, and the recordings they are from. The next
export there replaces exactly those, and only when it is of the same part of
the same recordings. It stops before writing anything, with
:class:`~resurrector.core.exceptions.EarlierExportError`, when

- the folder holds an export of another recording,
- a file it would write is there already and isn't in the list, or changed
  since: someone put it there, or edited it,
- files of the earlier export would be left over, because old and new files
  side by side read as one dataset (an old ``val`` split inside the new
  ``train``).

``overwrite`` replaces what is in the way and removes what would be left
over. A file under any other name that isn't in the list, or that changed
since, is never touched.

A single file the caller names (a trimmed MCAP, a video) has no list beside
it, so one that is there already always needs ``overwrite``
(:func:`refuse_to_replace_file`).
"""

from __future__ import annotations

import contextlib
import errno
import json
import logging
import os
import shutil
import time
import uuid
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any

from resurrector.core.exceptions import EarlierExportError
from resurrector.core.paths import user_path

logger = logging.getLogger("resurrector.core.output_folder")

LISTING = ".resurrector-export.json"
_PARTIAL = ".resurrector-partial-"
# A kill -9 leaves its hidden folder behind. A running export writes to
# its own all the time, so one untouched for a day is dead.
_STALE_SECONDS = 24 * 3600
# What a file browser puts in a folder by itself.
_NOT_FILES = {".DS_Store", "Thumbs.db", "desktop.ini"}
# `resurrector publish` writes the dataset card beside an export. It describes
# that export, so a new one takes it away, and doesn't stop for it.
_CARD = "README.md"


@contextlib.contextmanager
def output_folder(
    output: str | Path,
    writes: Iterable[str],
    *,
    overwrite: bool = False,
    about: dict[str, Any] | None = None,
    earlier: Iterable[str] = (),
    alone: bool = False,
) -> Iterator[Path]:
    """Yield an empty folder to write an export into, then move what it
    holds to ``output``.

    Args:
        output: The export's folder. Created if missing.
        writes: Paths under ``output`` this export may write: a file, a
            folder (everything in it), or a name ending in ``*``. An earlier
            export's files outside these would be left over.
        overwrite: Replace what is in the way and remove the earlier
            export's left-over files, instead of raising
            :class:`EarlierExportError`.
        about: Stored in the listing beside the files: format, topics, bags
            and which part of them (``export.export_about``).
        earlier: Files another record says an earlier export of the same
            recordings wrote (from before 0.10.0, which kept no listing).
        alone: The export only works in a folder of its own (LeRobot):
            raise ``FileExistsError`` if ``output`` holds anything else.

    An :class:`~resurrector.core.export.ExportError` (some columns couldn't
    be written; the file is otherwise complete) still puts the files in
    place, and its ``output`` then names the final one.
    """
    from resurrector.core.export import ExportError, first_missing_dir, remove_empty_dirs

    output = user_path(output)
    if output.exists() and not output.is_dir():
        raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), str(output))
    writes, about = list(writes), about if about is not None else {}
    # Once now, before the work, and once before the files go in: another
    # export may have finished there in between.
    _check(output, writes, about, earlier, overwrite, alone)

    def place() -> None:
        ours, changed = _check(output, writes, about, earlier, overwrite, alone)
        kept = sorted(changed - set(_files(stage)))
        if alone and kept:
            raise FileExistsError(
                f"{output} holds a dataset with files that changed since it was exported ({_some(kept)}), and "
                f"this export would leave them in the new one. Choose another output folder."
            )
        _place(stage, output, ours, kept, about)

    created = first_missing_dir(output)
    output.mkdir(parents=True, exist_ok=True)
    _sweep(output)
    stage = output / f"{_PARTIAL}{uuid.uuid4().hex[:12]}"
    try:
        stage.mkdir()
        try:
            yield stage
        except ExportError as e:
            place()
            e.move(stage, output)
            raise
        place()
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        remove_empty_dirs(output, created)


def read_listing(output: str | Path) -> dict[str, Any]:
    """What the last export into ``output`` recorded: ``files`` (path ->
    ``[size, mtime_ns]``), what it passed as ``about``, and ``replaced`` if it
    took the place of an earlier one. ``{}`` if none did."""
    try:
        data = json.loads((user_path(output) / LISTING).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) and isinstance(data.get("files"), dict) else {}


def note_written(path: Path) -> None:
    """Add a file written later beside an export's (the dataset card) to its
    listing, so the next export replaces it instead of stopping for it. The
    listing is in the file's folder, or one up for one split of an export."""
    for folder in (path.parent, path.parent.parent):
        listing = read_listing(folder)
        name = path.relative_to(folder).as_posix()
        if any(f == name or f.startswith(name[:-len(path.name)]) for f in listing.get("files", {})):
            listing["files"][name] = _stamp(path)
            _write_listing(folder, listing)
            return


def _check(
    output: Path, writes: list[str], about: dict, earlier: Iterable[str], overwrite: bool, alone: bool,
) -> tuple[set[str], set[str]]:
    """Raise if this export may not go into ``output`` (see the module's
    docstring). Returns :func:`_earlier_files`."""
    ours, changed = _earlier_files(output, earlier)
    if not overwrite and (ours or changed):
        if other := _other_recording(read_listing(output), about):
            raise EarlierExportError(output, f"{output} holds {other}, so nothing was written.",
                                     sorted(ours | changed), other_recording=True)
    if alone:
        others = [f for f in _files(output) if f not in ours | changed and not Path(f).name.startswith(".")]
        if others:
            raise FileExistsError(
                f"{output} already exists and is not empty (it holds {_some(others)}). "
                f"A LeRobot dataset needs a folder of its own: choose another output folder."
            )
    if overwrite:
        return ours, changed
    there = [f for f in _there(output, writes) if f not in ours]
    if there:
        edited = set(there) & changed
        which = ("changed since an earlier export wrote " + ("it" if len(there) == 1 else "them")
                 if edited == set(there) else "no earlier export wrote" + (", or which changed since" if edited else ""))
        raise EarlierExportError(
            output, f"{output} already holds {_some(there)}, which {which}, so nothing was written.", there)
    if left := [f for f in sorted(ours | changed) if not _covered(f, writes) and f != _CARD]:
        raise EarlierExportError(
            output, f"{output} holds an earlier export with files this one doesn't write ({_some(left)}), "
                    f"and old and new data would be mixed, so nothing was written.", left, remove=True)
    return ours, changed


def _other_recording(listing: dict[str, Any], about: dict[str, Any]) -> str | None:
    """What a folder's earlier export is of, unless that's the same part of
    the same recordings this one is of. One that didn't say isn't known to be."""
    if not about.get("fingerprints"):
        return None
    names = ", ".join(listing.get("bags", [])[:3])
    if listing.get("fingerprints") == about["fingerprints"]:
        return None if listing.get("windows") == about.get("windows") else f"an export of another part of {names}"
    if not names:
        return "an earlier export that doesn't say which recording it is of"
    if listing.get("bags") == about.get("bags"):
        return f"an export of another {names}, or of this one before it changed"
    return f"an export of {names}"


def _there(output: Path, writes: Sequence[str]) -> list[str]:
    """The files under ``output`` at the paths ``writes`` names. Looks only
    there: the folder may be a home folder."""
    found = []
    for w in writes:
        at = output / w
        if w.endswith("*"):
            entries = sorted(at.parent.glob("*")) if at.parent.is_dir() else []
            at_these = [p for p in entries if p.name.startswith(at.name[:-1])]
        else:
            at_these = [at] if os.path.lexists(at) else []
        for p in at_these:
            files = [p / f for f in _files(p)] if p.is_dir() and not p.is_symlink() else [p]
            found += [f.relative_to(output).as_posix() for f in files if f.name not in _NOT_FILES]
    return found


def refuse_to_replace_file(output: Path, overwrite: bool) -> None:
    """Raise :class:`EarlierExportError` if the file ``output`` is there and
    ``overwrite`` isn't given: nothing says what wrote it."""
    if not overwrite and os.path.lexists(output):
        raise EarlierExportError(output, f"{output} is there already, so nothing was written.", [output.name],
                                 choose="another name")


def _earlier_files(output: Path, earlier: Iterable[str]) -> tuple[set[str], set[str]]:
    """The earlier export's files that are still there: as it wrote them,
    and changed since."""
    ours, changed = set(), set()
    for name, stamp in read_listing(output).get("files", {}).items():
        now = _stamp(output / name)
        if now is not None and _inside(name):
            (ours if now == stamp else changed).add(name)
    ours |= {f for f in earlier if f not in changed and _inside(f) and (output / f).is_file()}
    return ours, changed


def _inside(name: str) -> bool:
    # The listing is a file anyone can edit; it must not point elsewhere.
    p = Path(name)
    return not p.is_absolute() and ".." not in p.parts


def _stamp(path: Path) -> list[int] | None:
    try:
        st = os.lstat(path)
    except OSError:
        return None
    return [st.st_size, st.st_mtime_ns]


def _covered(name: str, writes: list[str]) -> bool:
    return any(
        name.startswith(w[:-1]) if w.endswith("*") else name == w or name.startswith(w + "/")
        for w in writes
    )


def _files(root: Path) -> list[str]:
    """Every file under ``root``, relative, except in our own hidden folders."""
    found = []
    for folder, dirs, files in os.walk(root):
        dirs[:] = sorted(d for d in dirs if not d.startswith(_PARTIAL))
        found += [(Path(folder) / f).relative_to(root).as_posix() for f in sorted(files)]
    return found


def _place(stage: Path, output: Path, ours: set[str], kept: list[str], about: dict | None) -> None:
    new = _files(stage)
    if not new:
        return
    stamps = {name: _stamp(stage / name) for name in new}
    listing = {**(about or {}), "files": stamps}
    if ours - {_CARD}:
        listing["replaced"] = True
    # Until the moves are done the listing names both sets, so a machine
    # that stops halfway still knows which files are ours.
    _write_listing(output, {**listing, "files": {**{f: _stamp(output / f) for f in ours}, **stamps}})
    first = not ours and not kept
    strangers = _strangers(output, new) if first else []

    # A Zarr store is one thing made of many files: replace it whole, or an
    # older store's extra arrays would show up in the new one.
    stores = {name.split(".zarr/")[0] + ".zarr" for name in new if ".zarr/" in name}
    _check_kinds(output, new, stores)
    removed = []
    for name in sorted(ours - set(new)):
        (output / name).unlink(missing_ok=True)
        if not _covered(name, list(stores)):
            removed.append(name)
        remove_empty_parents(output / name, output)
    for store in sorted(stores):
        shutil.rmtree(output / store, ignore_errors=True)
        (output / store).parent.mkdir(parents=True, exist_ok=True)
        os.replace(stage / store, output / store)
    for name in new:
        if not _covered(name, list(stores)):
            (output / name).parent.mkdir(parents=True, exist_ok=True)
            os.replace(stage / name, output / name)
    _write_listing(output, listing)

    if removed:
        logger.warning("Removed from %s, left from the export this one replaces: %s.", output, _some(removed))
    if kept:
        logger.warning(
            "%s still holds %s. An earlier export wrote %s, but %s changed since, so %s left alone.",
            output, _some(kept), *(("it", "it", "it was") if len(kept) == 1 else ("them", "they", "they were")),
        )
    if strangers:
        logger.warning("%s also holds data this export didn't write: %s.", output, _some(strangers))


def _check_kinds(output: Path, new: list[str], stores: set[str]) -> None:
    """Raise if a folder is where a file goes, or a file where a folder does:
    found out half-way, some of the old files would be gone already."""
    for name in {n for n in new if not _covered(n, list(stores))} | stores:
        path = output / name
        for folder in [*(output / p for p in Path(name).parents if p.name), *([path] if name in stores else [])]:
            if os.path.lexists(folder) and not folder.is_dir():
                raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), str(folder))
        if name not in stores and path.is_dir():
            raise IsADirectoryError(errno.EISDIR, os.strerror(errno.EISDIR), str(path))


def _write_listing(output: Path, listing: dict[str, Any]) -> None:
    tmp = output / f"{_PARTIAL}{uuid.uuid4().hex[:12]}.json"
    try:
        tmp.write_text(json.dumps(listing), encoding="utf-8")
        os.replace(tmp, output / LISTING)
    finally:
        tmp.unlink(missing_ok=True)


def _strangers(output: Path, new: list[str]) -> list[str]:
    """Data files beside the new ones, and in an older split's folders:
    what an export from before 0.10.0, which kept no listing, left there."""
    from resurrector.core.export import EXPORT_SUFFIXES

    folders = [output]
    try:
        folders += [output / s for s in json.loads((output / "split_manifest.json").read_text())["splits"]]
    except (OSError, ValueError, KeyError, TypeError):
        pass
    mine = {n.split(".zarr/")[0] + ".zarr" if ".zarr/" in n else n for n in new}
    found = []
    for folder in folders:
        try:
            names = [p.relative_to(output).as_posix() for p in folder.iterdir() if p.suffix in EXPORT_SUFFIXES]
        except (OSError, ValueError):
            continue
        found += [n for n in names if n not in mine]
    return sorted(found)


def remove_empty_parents(path: Path, top: Path) -> None:
    """Remove the folders between ``path`` and ``top`` that are now empty."""
    d = path.parent
    while d != top and top in d.parents:
        try:
            d.rmdir()
        except OSError:
            return
        d = d.parent


def _sweep(output: Path) -> None:
    for p in output.glob(f"{_PARTIAL}*"):
        try:
            newest = max([p.stat().st_mtime, *(f.stat().st_mtime for f in p.rglob("*"))])
        except OSError:
            continue
        if time.time() - newest > _STALE_SECONDS:
            shutil.rmtree(p, ignore_errors=True) if p.is_dir() else p.unlink(missing_ok=True)


def _some(names: list[str], n: int = 5) -> str:
    more = len(names) - n
    return ", ".join(names[:n]) + (f" and {more} more" if more > 0 else "")
