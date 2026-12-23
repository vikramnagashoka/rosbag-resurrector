"""Put an export in its folder whole, and never beside an older one.

Every exporter writes into a hidden folder inside the output folder. When
all of it is written, the files move to their names in one go; when the
export fails, is stopped with Ctrl-C or runs out of disk, the hidden folder
is removed and the output folder is as it was. So a file under its final
name is always complete.

``.resurrector-export.json`` in the output folder lists the files an export
wrote, with their sizes and times. The next export there replaces exactly
those: it overwrites the ones it writes again, and stops before writing if
others would be left over, because old and new files side by side read as
one dataset (an old ``val`` split inside the new ``train``). ``overwrite``
removes the left-over ones. A file that isn't in the list, or that changed
since, isn't ours and is never deleted.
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
from collections.abc import Iterable, Iterator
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


@contextlib.contextmanager
def output_folder(
    output: str | Path,
    writes: Iterable[str],
    *,
    overwrite: bool = False,
    about: dict[str, Any] | None = None,
    earlier: Iterable[str] = (),
    alone: bool = False,
    tracked: bool = True,
) -> Iterator[Path]:
    """Yield an empty folder to write an export into, then move what it
    holds to ``output``.

    Args:
        output: The export's folder. Created if missing.
        writes: Paths under ``output`` this export may write: a file, a
            folder (everything in it), or a name ending in ``*``. An earlier
            export's files outside these would be left over.
        overwrite: Remove the earlier export's left-over files instead of
            raising :class:`EarlierExportError`.
        about: Stored in the listing beside the files (format, topics, bags).
        earlier: Files another record says an earlier export wrote (from
            before 0.10.0, which kept no listing).
        alone: The export only works in a folder of its own (LeRobot):
            raise ``FileExistsError`` if ``output`` holds anything else.
        tracked: False for a folder that isn't the export's own (a trim to
            ``~/Downloads/clip.csv``): same-named files are overwritten,
            nothing else there is looked at and no listing is kept.

    An :class:`~resurrector.core.export.ExportError` (some columns couldn't
    be written; the file is otherwise complete) still puts the files in
    place, and its ``output`` then names the final one.
    """
    from resurrector.core.export import ExportError, first_missing_dir, remove_empty_dirs

    output = user_path(output)
    if output.exists() and not output.is_dir():
        raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), str(output))
    ours, changed = _earlier_files(output, earlier) if tracked else (set(), set())
    writes = list(writes)
    left = [f for f in sorted(ours | changed) if not _covered(f, writes)]
    if left and not overwrite:
        raise EarlierExportError(output, left)
    if alone:
        # Not .DS_Store and the like, which a file browser adds by itself.
        others = [f for f in _files(output) if f not in ours | changed and not Path(f).name.startswith(".")]
        if others:
            raise FileExistsError(
                f"{output} already exists and is not empty (it holds {_some(others)}). "
                f"A LeRobot dataset needs a folder of its own: choose another output folder."
            )

    def place() -> None:
        kept = sorted(changed - set(_files(stage)))
        if alone and kept:
            raise FileExistsError(
                f"{output} holds a dataset with files that changed since it was exported ({_some(kept)}), and "
                f"this export would leave them in the new one. Choose another output folder."
            )
        _place(stage, output, ours, kept, about, tracked)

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
    ``[size, mtime_ns]``) and what it passed as ``about``. ``{}`` if none did."""
    try:
        data = json.loads((user_path(output) / LISTING).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) and isinstance(data.get("files"), dict) else {}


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


def _place(
    stage: Path, output: Path, ours: set[str], kept: list[str], about: dict | None, tracked: bool,
) -> None:
    new = _files(stage)
    if not new:
        return
    stamps = {name: _stamp(stage / name) for name in new}
    listing = {**(about or {}), "files": stamps}
    # Until the moves are done the listing names both sets, so a machine
    # that stops halfway still knows which files are ours.
    if tracked:
        _write_listing(output, {**listing, "files": {**{f: _stamp(output / f) for f in ours}, **stamps}})
    first = tracked and not ours and not kept
    strangers = _strangers(output, new) if first else []

    # A Zarr store is one thing made of many files: replace it whole, or an
    # older store's extra arrays would show up in the new one.
    stores = {name.split(".zarr/")[0] + ".zarr" for name in new if ".zarr/" in name}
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
    if tracked:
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
