"""One export at a time looks at what a folder holds and moves its files in.

Without that, each of several exports started at once (``for t in ...; do
resurrector export ... &``) writes the list of the folder's files from what
it saw before the others were there.

The lock is the system's own (``flock``, on Windows ``locking``), so it is
gone when the process that has it ends, however it ends. On macOS and Linux
it is on the folder itself and needs no file. Windows can't lock a folder;
there it is on an empty file in the temp folder, one per export folder.

Some disks have no locks (network shares, mostly). An export there goes on
without one: right as long as it is the only one in its folder, and two at
the same moment can miss each other's files, or stop with an error.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import os
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from pathlib import Path

try:
    import fcntl
except ImportError:  # Windows
    fcntl = None
    import msvcrt

logger = logging.getLogger("resurrector.core.folder_lock")

# The lock is held for as long as renaming some files takes.
_SAY_SO_AFTER_SEC = 3.0


@contextlib.contextmanager
def locked(folder: Path, check: Callable[[], None] = lambda: None) -> Iterator[bool]:
    """Hold ``folder``'s lock; wait for it first if someone else does. Threads
    of one program wait for each other too. ``check`` is called while it
    waits, and may raise. Yields False where there is no lock to be had: the
    folder isn't there yet, or its disk has none."""
    with contextlib.ExitStack() as opened:
        held = False
        # A disk without locks, or no such folder. A `check` that raises goes on up.
        with contextlib.suppress(OSError):
            fd = _open(folder)
            opened.callback(os.close, fd)
            held = _take(fd)
        asked, said = time.monotonic(), False
        while held is None:
            if not said and time.monotonic() - asked > _SAY_SO_AFTER_SEC:
                logger.warning("Another export is moving its files into %s. This one waits for it to finish.", folder)
                said = True
            check()
            time.sleep(0.05)
            held = _take(fd)
        if held:
            opened.callback(_give_back, fd)
        yield held


class InUse:
    """Says that a running program works in ``folder``, until :meth:`end` or
    the end of the program. Other programs can ask; none waits for it."""

    def __init__(self, folder: Path):
        self._fd = None
        if fcntl is not None:  # Windows: an open folder can't be deleted
            with contextlib.suppress(OSError):
                self._fd = os.open(folder, os.O_RDONLY)
                _take(self._fd)

    @staticmethod
    def asked(folder: Path) -> bool | None:
        """None where there is no telling: Windows, and disks without locks."""
        if fcntl is None:
            return None
        try:
            fd = os.open(folder, os.O_RDONLY)
        except OSError:
            return None
        try:
            return _take(fd) is None  # closing it gives it back
        except OSError:
            return None
        finally:
            os.close(fd)

    def is_at(self, folder: Path) -> bool:
        """Whether the folder is the one at the path ``folder`` still, and not
        a copy of it. True where there is no telling."""
        if self._fd is None:
            return True
        try:
            return os.path.samestat(os.fstat(self._fd), os.stat(folder))
        except OSError:
            return False

    def where(self) -> Path | None:
        """The folder's path now: it, or one above it, may have been renamed."""
        with contextlib.suppress(OSError, TypeError):  # TypeError: it was never open
            if sys.platform == "darwin":
                return Path(os.fsdecode(fcntl.fcntl(self._fd, fcntl.F_GETPATH, bytes(1024)).rstrip(b"\0")))
            return Path(os.readlink(f"/proc/self/fd/{self._fd}"))
        return None

    def end(self) -> None:
        if self._fd is not None:
            with contextlib.suppress(OSError):
                _give_back(self._fd)
            os.close(self._fd)
            self._fd = None


def _open(folder: Path) -> int:
    if fcntl is not None:
        return os.open(folder, os.O_RDONLY)
    os.stat(folder)
    name = hashlib.sha256(os.fsencode(os.path.normcase(os.path.realpath(folder)))).hexdigest()[:24]
    return os.open(Path(tempfile.gettempdir()) / f"resurrector-{name}.lock", os.O_RDWR | os.O_CREAT, 0o600)


def _take(fd: int) -> bool | None:
    """None if someone else has it. An OSError where the disk has no locks."""
    if fcntl is not None:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return None
    else:
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        except PermissionError:
            return None
    return True


def _give_back(fd: int) -> None:
    # Closing it isn't enough: a process forked in the meantime has it open too.
    if fcntl is not None:
        fcntl.flock(fd, fcntl.LOCK_UN)
    else:
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
