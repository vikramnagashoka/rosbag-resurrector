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
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import shutil
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

from resurrector.core.export_listing import HIDDEN, LISTING, Inside, files_in, is_listing, read_json, same_file, some
from resurrector.core.folder_lock import locked
from resurrector.core.stopping import HeldSignals
from resurrector.core.zarr_stores import ABOUT_THE_STORE

logger = logging.getLogger("resurrector.core.hidden_folder")

_MOVES = "moves.json"
# A kill -9 leaves its hidden folder behind. A running export writes to
# its own all the time, so one untouched for a day is dead.
_STALE_SECONDS = 24 * 3600
# Records whose files couldn't all go back: each export tries again, and says so once.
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

    def move(self, moves: list[tuple[str, str]]) -> None:
        """Rename each first path to the second, both in ``folder``: all or none."""
        with open(self.path / _MOVES, "w", encoding="utf-8") as f:
            json.dump(moves, f)
            f.flush()
            os.fsync(f.fileno())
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
    _sweep(folder)
    try:
        with hidden.signals:
            created = first_missing_dir(folder)
            try:
                hidden.new.mkdir(parents=True)
                yield hidden
            finally:
                _discard(hidden.path)
                remove_empty_dirs(folder, created)
    except KeyboardInterrupt as e:
        if hidden.placed:
            e.finished = final
        raise


@contextlib.contextmanager
def settled(folder: Path, check: Callable[[], None] = lambda: None) -> Iterator[None]:
    """Hold ``folder``'s lock, with the moves of an export that was cut off
    taken back."""
    with locked(folder, check) as held:
        for hidden in sorted(folder.glob(f"{HIDDEN}*")):
            record = hidden / _MOVES
            # Whoever writes one has the lock, so its export is dead. On a
            # disk without locks it may be making the moves just now.
            if record.is_file() and (held or time.time() - record.stat().st_mtime > 600) and _take_back(folder, hidden):
                logger.warning("An export into %s was cut off while its files moved in. The folder is back as it was "
                               "before that export.", folder)
                _discard(hidden)
        yield


def _take_back(folder: Path, hidden: Path) -> bool:
    """Undo the moves that ``hidden`` has a record of, the last one first.
    True if that worked for all of them.

    One was made if its goal is there and its start isn't, once those after
    it are undone. So this is right wherever they stopped, and can be stopped
    and started again itself. The record stays while the hidden folder has
    files of an earlier export, or of someone's own, that couldn't go back:
    nothing deletes it then."""
    record, inside = hidden / _MOVES, Inside(folder)
    moves = read_json(record)  # one that was cut off while it was written: there was no move yet
    for move in reversed(moves if isinstance(moves, list) else []):
        at, to = move if isinstance(move, list) and list(map(type, move)) == [str, str] else ("..", "..")
        if not (inside(at) and inside(to)):
            continue
        try:
            if os.path.lexists(folder / to) and not os.path.lexists(folder / at):
                (folder / at).parent.mkdir(parents=True, exist_ok=True)
                os.rename(folder / to, folder / at)
            remove_empty_parents(folder / to, folder)  # made for it, whether it got there or not
        except OSError as e:
            logger.error("Couldn't put %s back: %s.", folder / at, e.strerror)
    left = [hidden / "old" / f for f in files_in(hidden / "old")]
    listing = read_json(hidden / LISTING)
    if is_listing(listing):  # what someone added to the new files, or changed in them, before the next export
        left += [hidden / "new" / f for f in files_in(hidden / "new") if Path(f).name not in ABOUT_THE_STORE
                 and not (f in listing["files"] and same_file(hidden / "new" / f, listing["files"][f]))]
    if not left:
        record.unlink(missing_ok=True)
    elif record not in _TOLD:
        _TOLD.add(record)
        logger.error("These files couldn't go back to their names in %s, and stay until you move or delete them: %s.",
                     folder, some([str(p) for p in left]))
    return not left


def _discard(hidden: Path) -> None:
    if not (hidden / _MOVES).exists():
        shutil.rmtree(hidden, ignore_errors=True)


def _sweep(folder: Path) -> None:
    """Remove what a `kill -9` left behind while it was writing."""
    for hidden in folder.glob(f"{HIDDEN}*"):
        try:
            newest = max([hidden.stat().st_mtime, *(f.stat().st_mtime for f in hidden.rglob("*"))])
        except OSError:
            continue
        if time.time() - newest > _STALE_SECONDS:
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
