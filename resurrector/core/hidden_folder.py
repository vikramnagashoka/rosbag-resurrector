"""The hidden folder an export writes in, and the moves that put its files in
place.

    .resurrector-partial-3f2a.../
        new/          what the export writes
        old/          what it replaces, until all of the moves are made
        moves.json    [[from, to], ...], while they are under way

The moves are written down before the first one, so whatever stops them they
are taken back: by the export itself when one fails, by the next export into
the folder after a ``kill -9`` or a power cut. Any other signal to stop waits
until they are done and the hidden folder is gone.

The folder is locked for as long as its export runs. The next export into the
same place removes one that isn't: a ``kill -9`` left it.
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
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from resurrector.core.export_listing import (
    HIDDEN,
    LISTING,
    NOT_FILES,
    Inside,
    files_in,
    is_listing,
    read_json,
    same_file,
    some,
)
from resurrector.core.folder_lock import InUse, locked
from resurrector.core.stopping import HeldSignals
from resurrector.core.zarr_stores import ABOUT_THE_STORE

logger = logging.getLogger("resurrector.core.hidden_folder")

_MOVES = "moves.json"
# Where a disk has no locks: a running export writes to its hidden folder all
# the time, so one untouched for a day is dead.
_STALE_SECONDS = 24 * 3600
# Records whose files couldn't all go back: said once.
_TOLD: set[Path] = set()


@dataclass
class Hidden:
    """An export's hidden folder. It writes in ``new``; what it replaces goes
    to ``old``; ``moves.json`` is there while files are on their way."""
    folder: Path  # the one the files go into
    path: Path
    signals: HeldSignals
    placed: bool = False

    @property
    def new(self) -> Path:
        return self.path / "new"

    def new_name(self, name: str) -> str:
        return f"{self.path.name}/new/{name}"

    def old_name(self, name: str) -> str:
        return f"{self.path.name}/old/{name}"

    def is_there(self) -> bool:
        """False once the output folder was renamed or deleted. ``new`` alone
        doesn't tell: Zarr makes its folders again, for what is left to write."""
        return (self.path / "old").is_dir()

    def lost(self) -> OSError:
        return OSError(errno.ESTALE, "it was moved or deleted while the export ran", str(self.folder))

    def move(self, moves: list[tuple[str, str]]) -> None:
        """Rename each first path to the second, both in ``folder``: all or none."""
        _write_down(self.path, moves)
        try:
            for at, to in moves:
                (self.folder / to).parent.mkdir(parents=True, exist_ok=True)
                os.rename(self.folder / at, self.folder / to)
            (self.path / _MOVES).unlink()  # from here on they are made
        except BaseException:
            _take_back(self.folder, self.path)
            raise


@contextlib.contextmanager
def hidden_folder(folder: Path, final: Path) -> Iterator[Hidden]:
    """A hidden folder in ``folder``, gone at the end whatever happens. Stops
    are held until it is gone, but where the caller lets them pass: a second
    Ctrl-C can't leave it there, or make what the first one says untrue."""
    from resurrector.core.export import first_missing_dir, remove_empty_dirs

    hidden = Hidden(folder, folder / f"{HIDDEN}{uuid.uuid4().hex[:12]}", HeldSignals())
    in_use = None
    try:
        with hidden.signals:
            created = first_missing_dir(folder)
            try:
                folder.mkdir(parents=True, exist_ok=True)
                with locked(folder, hidden.signals.check):  # so that no other export sweeps it before it is in use
                    _sweep(folder)
                    hidden.new.mkdir(parents=True)
                    (hidden.path / "old").mkdir()
                    in_use = InUse(hidden.path)
                try:
                    yield hidden
                except Exception as e:
                    if hidden.is_there():
                        raise
                    raise hidden.lost() from e
            finally:
                if in_use:
                    if not hidden.is_there():
                        created = created or folder.resolve()  # one that Zarr made again
                        moved = in_use.where()
                        if moved and moved.name == hidden.path.name:
                            _discard(moved)
                    in_use.end()
                _discard(hidden.path)
                remove_empty_dirs(folder, created)
    except KeyboardInterrupt as e:
        if hidden.placed:
            e.finished = final
        raise


@contextlib.contextmanager
def settled(folder: Path, check: Callable[[], None] = lambda: None) -> Iterator[None]:
    """Hold ``folder``'s lock, with the moves of an export that was cut off
    taken back. Raises OSError if some of its files can't leave: what is
    there then is half of two exports."""
    with locked(folder, check) as held:
        for hidden in sorted(folder.glob(f"{HIDDEN}*")):
            record = hidden / _MOVES
            # Whoever writes one has the lock, so its export is dead. On a
            # disk without locks it may be making the moves just now.
            if record.is_file() and (held or time.time() - record.stat().st_mtime > 600):
                back = _take_back(folder, hidden)
                if back.failed:
                    raise back.failed
                if back.moves and not back.left:
                    logger.warning("An export into %s was cut off while its files moved in. The folder is back as it was "
                                   "before that export%s.", folder,
                                   f", but for {some(back.kept)}, which changed since" if back.kept else "")
                _discard(hidden)
        yield


@dataclass
class _Back:
    """What came of taking moves back."""
    moves: list[tuple[str, str]]  # those the record had
    kept: list[str]  # new files that stay at their names: someone changed them, and there was no earlier one
    left: list[Path]  # in the hidden folder, and only there: earlier files, or someone's own
    failed: OSError | None


def _take_back(folder: Path, hidden: Path) -> _Back:
    """Undo the moves that ``hidden`` has a record of, the last one first.

    One was made if its goal is there and its start isn't, once those after
    it are undone. So this is right wherever they stopped, and can be stopped
    and started again itself. But people put things right by hand too: a file
    whose predecessor isn't in ``old`` any more is that predecessor, back at
    its name, and one that isn't as the export wrote it is someone's own.

    What can't go back, because something else is at its name now, stays in
    the hidden folder, and so does the record, with nothing left to undo:
    nothing deletes the folder then."""
    inside = Inside(folder)
    read = read_json(hidden / _MOVES)  # one that is damaged says nothing
    moves = [(m[0], m[1]) for m in (read if isinstance(read, list) else [])
             if isinstance(m, list) and list(map(type, m)) == [str, str] and inside(m[0]) and inside(m[1])]
    aside = {at: folder / to for at, to in moves if to.startswith(f"{hidden.name}/old/")}
    kept, failed = [], None
    for at, to in reversed(moves):
        arrived = not to.startswith(f"{hidden.name}/")
        try:
            if os.path.lexists(folder / to) and not os.path.lexists(folder / at):
                if arrived and to in aside and not os.path.lexists(aside[to]):
                    continue
                if arrived and to not in aside and to != LISTING and not _as_written(folder / to, to, _files_of(hidden)):
                    kept.append(to)
                    continue
                with contextlib.suppress(FileExistsError, NotADirectoryError):  # someone's file, where its folder was
                    (folder / at).parent.mkdir(parents=True, exist_ok=True)
                    os.rename(folder / to, folder / at)
            # What was made for it, whether it got there or not.
            remove_empty_parents(folder / to, folder if arrived else hidden / to.split("/")[1])
        except OSError as e:
            logger.error("Couldn't %s: %s.", f"move {folder / to} out again" if arrived else f"put {folder / at} back",
                         e.strerror)
            failed = failed or OSError(e.errno, e.strerror, str(folder / (to if arrived else at)))
    listed = _files_of(hidden)
    left = [hidden / "old" / f for f in files_in(hidden / "old")]
    if listed:  # what someone added to the new files, or changed in them, before the next export
        left += [hidden / "new" / f for f in files_in(hidden / "new")
                 if Path(f).name not in ABOUT_THE_STORE | NOT_FILES and not _as_written(hidden / "new" / f, f, listed)]
    if left and (hidden / _MOVES) not in _TOLD:
        _TOLD.add(hidden / _MOVES)
        logger.error("These files couldn't go back to their names in %s, and stay until you move or delete them: %s.",
                     folder, some([str(p) for p in left]))
    if not failed:
        if left:
            _write_down(hidden, [])
        else:
            (hidden / _MOVES).unlink(missing_ok=True)
    return _Back(moves, kept, left, failed)


def _write_down(hidden: Path, moves: list[tuple[str, str]]) -> None:
    """The record is there whole or not at all, on a full disk too."""
    tmp = hidden / f"{_MOVES}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(moves, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, hidden / _MOVES)


def _files_of(hidden: Path) -> dict[str, Any]:
    """The files its export wrote, with what they were like."""
    listing = read_json(hidden / LISTING)
    return listing["files"] if is_listing(listing) else {}


def _as_written(path: Path, name: str, listed: dict[str, Any]) -> bool:
    """Whether the file or Zarr store ``path`` is what the export wrote as ``name``."""
    if not path.is_dir() or path.is_symlink():
        return name in listed and same_file(path, listed[name]) is not None
    return all(Path(f).name in NOT_FILES or _as_written(path / f, f"{name}/{f}", listed) for f in files_in(path))


def _discard(hidden: Path) -> None:
    if not (hidden / _MOVES).exists():
        shutil.rmtree(hidden, ignore_errors=True)


def _sweep(folder: Path) -> None:
    """Remove what a `kill -9` left behind while it was writing."""
    for hidden in folder.glob(f"{HIDDEN}*"):
        in_use = InUse.asked(hidden) if hidden.is_dir() else None
        try:
            newest = max([hidden.stat().st_mtime, *(f.stat().st_mtime for f in hidden.rglob("*"))])
        except OSError:
            continue
        if in_use is False or in_use is None and time.time() - newest > _STALE_SECONDS:
            _discard(hidden) if hidden.is_dir() else hidden.unlink(missing_ok=True)


def remove_empty_parents(path: Path, top: Path) -> None:
    """Remove the folders between ``path`` and ``top`` that are now empty."""
    d = path.parent
    while d != top and top in d.parents:
        try:
            d.rmdir()
        except OSError:
            return
        d = d.parent
