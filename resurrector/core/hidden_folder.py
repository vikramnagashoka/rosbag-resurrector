"""The hidden folder an export writes in, and the moves that put its files in
place.

    .resurrector-partial-5d41c23f2a.../    the machine, and a name of its own
        new/          what the export writes
        old/          what it replaces, until all of the moves are made
        moves.json    the moves, and what the new files are like, while they
                      are under way

The moves are written down before the first one, so whatever stops them they
are taken back: by the export itself when one fails, by the next export into
the folder after a ``kill -9`` or a power cut. Any other signal to stop waits
until they are done and the hidden folder is gone.

The folder is locked for as long as its export runs. The next export into the
same place removes one that isn't: a ``kill -9`` left it. On some shared
disks a lock only counts on the machine that has it, so one from another
machine goes by its age. (So does one from another container: each has a
name of its own.) With moves on record there, nobody goes on before it is
known which half of the files is in place.
"""

from __future__ import annotations

import contextlib
import errno
import hashlib
import json
import logging
import math
import os
import shutil
import socket
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

from resurrector.core.exceptions import FolderInUseError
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
# How the hidden folders made on this machine start.
_HERE = f"{HIDDEN}{hashlib.sha256(socket.gethostname().encode()).hexdigest()[:6]}"
# Where no lock tells: a running export writes to its hidden folder all the
# time, so one untouched for a day is dead. The moves take less than a second.
_STALE_SECONDS = 24 * 3600
_STALE_MOVES_SECONDS = 600
_MOVES_TAKE_SECONDS = 10
# What another export that failed can cause, by removing the folder it made at
# the moment this one starts in it.
_GONE_AGAIN = {errno.ENOENT, errno.EEXIST, errno.ENOTDIR, errno.EINVAL}
# Records whose files couldn't all go back: said once.
_TOLD: set[tuple[Path, bool]] = set()


@dataclass
class Hidden:
    """An export's hidden folder. It writes in ``new``; what it replaces goes
    to ``old``; ``moves.json`` is there while files are on their way."""
    folder: Path  # the one the files go into
    path: Path
    signals: HeldSignals
    in_use: InUse | None = None
    placed: bool = False

    @property
    def new(self) -> Path:
        return self.path / "new"

    def new_name(self, name: str) -> str:
        return f"{self.path.name}/new/{name}"

    def old_name(self, name: str) -> str:
        return f"{self.path.name}/old/{name}"

    def is_there(self) -> bool:
        """False once the output folder was renamed or deleted, with a copy of
        it at its name too: what was written since isn't in that. ``new``
        doesn't tell: Zarr makes its folders again, for what is left to write."""
        return (self.path / "old").is_dir() and self.in_use is not None and self.in_use.is_at(self.path)

    def lost(self) -> OSError:
        return OSError(errno.ESTALE, "it was moved or deleted while the export ran", str(self.folder))

    def check(self) -> None:
        if not self.is_there():
            raise self.lost()

    def move(self, moves: list[tuple[str, str]], wrote: dict[str, list]) -> None:
        """Rename each first path to the second, both in ``folder``: all or
        none. ``wrote`` has the stamp of each file the export wrote, by its
        path in ``new``."""
        _write_down(self.path, _Record(moves, wrote))
        try:
            for at, to in moves:
                (self.folder / to).parent.mkdir(parents=True, exist_ok=True)
                os.rename(self.folder / at, self.folder / to)
            self.check()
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

    hidden = Hidden(folder, folder / f"{_HERE}{uuid.uuid4().hex[:12]}", HeldSignals())
    try:
        with hidden.signals:
            created = first_missing_dir(folder)
            try:
                _make(hidden)
                try:
                    yield hidden
                except Exception as e:
                    if hidden.is_there():
                        raise
                    raise hidden.lost() from e
            finally:
                if hidden.in_use:
                    if not hidden.is_there():
                        if hidden.new.exists() and not (hidden.path / "old").exists():  # Zarr made it again
                            created = created or folder.resolve()
                        elif folder.exists():  # someone else did
                            created = None
                        _leave_moved(hidden)
                    hidden.in_use.end()
                _discard(hidden.path)
                remove_empty_dirs(folder, created)
    except KeyboardInterrupt as e:
        if hidden.placed:
            e.finished = final
        raise


def _make(hidden: Hidden) -> None:
    for tries_left in reversed(range(20)):
        try:
            hidden.folder.mkdir(parents=True, exist_ok=True)
            # Locked, so that no other export sweeps it before it is in use.
            with locked(hidden.folder, hidden.signals.check):
                _sweep(hidden.folder)
                hidden.new.mkdir(parents=True, exist_ok=True)
                (hidden.path / "old").mkdir(exist_ok=True)
                hidden.in_use = InUse(hidden.path)
            return
        except OSError as e:
            if not tries_left or e.errno not in _GONE_AGAIN:
                raise
            time.sleep(0.01)


def _leave_moved(hidden: Hidden) -> None:
    """Clear up in the output folder where it is now. If it was renamed during
    the moves, its files go back to their names there."""
    moved = hidden.in_use.where()
    if moved and moved.name == hidden.path.name:
        with contextlib.suppress(OSError), settled(moved.parent):
            pass
        _discard(moved)


@contextlib.contextmanager
def settled(folder: Path, check: Callable[[], None] = lambda: None) -> Iterator[None]:
    """Hold ``folder``'s lock, with the moves of an export that was cut off
    taken back. Raises OSError if some of its files can't leave, or while
    another export may be making its moves: what is there then is half of
    two exports."""
    with locked(folder, check) as held:
        for hidden in sorted(folder.glob(f"{HIDDEN}*")):
            # Whoever writes a record has the lock, so its export is dead.
            if not (held and _from_here(hidden)):
                _wait_for_moves(folder, hidden, check)
            if (hidden / _MOVES).is_file():
                back = _take_back(folder, hidden)
                if back.failed:
                    raise back.failed
                if back.moves and not back.left:
                    logger.warning("An export into %s was cut off while its files moved in. The folder is back as it was "
                                   "before that export%s.", folder,
                                   f", but for {some(back.kept)} (changed or deleted since)" if back.kept else "")
                _discard(hidden)
        yield


def _wait_for_moves(folder: Path, hidden: Path, check: Callable[[], None]) -> None:
    """Where the lock doesn't tell, an export may be making its moves just now."""
    asked = time.monotonic()
    while _read_record(hidden, Inside(folder)).moves:
        try:
            left = (hidden / _MOVES).stat().st_mtime + _STALE_MOVES_SECONDS - time.time()
        except FileNotFoundError:
            return
        if left <= 0:
            return
        if time.monotonic() - asked >= _MOVES_TAKE_SECONDS:
            raise FolderInUseError(folder, max(1, math.ceil(left / 60)))
        check()
        time.sleep(0.05)


def _from_here(hidden: Path) -> bool:
    return hidden.name.startswith(_HERE)


@dataclass
class _Record:
    """``moves.json``."""
    moves: list[tuple[str, str]] = field(default_factory=list)
    wrote: dict[str, list] = field(default_factory=dict)


@dataclass
class _Back:
    """What came of taking moves back."""
    moves: list[tuple[str, str]]  # those the record had
    # New files that stay at their names: someone changed them and there was
    # no earlier one, or there is none any more.
    kept: list[str]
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
    record = _read_record(hidden, Inside(folder))
    # By size and time alone: the same export again writes the same content.
    by_time = {name: [*stamp[:2], ""] for name, stamp in record.wrote.items()}
    aside = {at: folder / to for at, to in record.moves if to.startswith(f"{hidden.name}/old/")}
    kept, failed = [], None
    for at, to in reversed(record.moves):
        arrived = not to.startswith(f"{hidden.name}/")
        try:
            if os.path.lexists(folder / to) and not os.path.lexists(folder / at):
                written_as = at.removeprefix(f"{hidden.name}/new/")
                if arrived and to in aside and not os.path.lexists(aside[to]):
                    if _as_written(folder / to, written_as, by_time):
                        kept.append(to)
                    continue
                if arrived and to not in aside and to != LISTING and not _as_written(folder / to, written_as, record.wrote):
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
    left = [hidden / "old" / f for f in files_in(hidden / "old") if Path(f).name not in NOT_FILES]
    if record.wrote:  # what someone added to the new files, or changed in them, before the next export
        left += [hidden / "new" / f for f in files_in(hidden / "new") if Path(f).name not in ABOUT_THE_STORE | NOT_FILES
                 and not _as_written(hidden / "new" / f, f, record.wrote)]
    if left and (hidden, bool(failed)) not in _TOLD:
        _TOLD.add((hidden, bool(failed)))
        logger.error("These files of %s are in its hidden folder, and go back once it can be written to: %s." if failed else
                     "These files couldn't go back to their names in %s, and stay until you move or delete them: %s.",
                     folder, some([str(p) for p in left]))
    if not failed:
        if left:
            _write_down(hidden, _Record([], record.wrote))
        else:
            (hidden / _MOVES).unlink(missing_ok=True)
    return _Back(record.moves, kept, left, failed)


def _write_down(hidden: Path, record: _Record) -> None:
    """The record is there whole or not at all, on a full disk too."""
    tmp = hidden / f"{_MOVES}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"moves": record.moves, "wrote": record.wrote}, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, hidden / _MOVES)


def _read_record(hidden: Path, inside: Inside) -> _Record:
    """One that is damaged says nothing."""
    read = read_json(hidden / _MOVES)
    if not isinstance(read, dict) or not isinstance(read.get("moves"), list):
        return _Record()
    moves = [(m[0], m[1]) for m in read["moves"]
             if isinstance(m, list) and list(map(type, m)) == [str, str] and inside(m[0]) and inside(m[1])]
    return _Record(moves, read["wrote"] if is_listing({"files": read.get("wrote")}) else {})


def _as_written(path: Path, name: str, wrote: dict[str, list]) -> bool:
    """Whether the file or Zarr store ``path`` is what the export wrote as ``name``."""
    if not path.is_dir() or path.is_symlink():
        return name in wrote and same_file(path, wrote[name], verify=bool(wrote[name][2])) is not None
    return all(Path(f).name in NOT_FILES or _as_written(path / f, f"{name}/{f}", wrote) for f in files_in(path))


def _discard(hidden: Path) -> None:
    if not (hidden / _MOVES).exists():
        shutil.rmtree(hidden, ignore_errors=True)


def _sweep(folder: Path) -> None:
    """Remove what a `kill -9` left behind while it was writing."""
    for hidden in folder.glob(f"{HIDDEN}*"):
        in_use = InUse.asked(hidden) if hidden.is_dir() else None
        if in_use is False and not _from_here(hidden):
            in_use = None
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
