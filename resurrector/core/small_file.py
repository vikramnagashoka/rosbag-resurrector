"""One small file a command or function writes: a report, a log, a contract.

An export has its folder's listing to tell what it may replace
(:mod:`~resurrector.core.output_folder`). A file that ``--json`` or ``-o``
names has nothing, and the shell can put any name there: ``--json *.mcap``.
:func:`why_not_replace` keeps such a file from taking the place of data, and
:func:`write_whole` keeps a full disk from leaving half of it.
"""

from __future__ import annotations

import os
import re
import tempfile
from pathlib import Path

from resurrector.core.paths import user_path

# Text, but never a report or a log: message definitions, code, tables.
_NEVER_WRITTEN = {".msg", ".srv", ".action", ".idl", ".py", ".csv", ".tsv"}
# What the shell opened for the command, a file that others write to as well.
_OPEN_ALREADY = re.compile(r"/dev/(?:stdout|stderr|fd/\d+)|/proc/(?:self|\d+)/fd/\d+")


def is_open_already(path: str | Path) -> bool:
    """Whether ``path`` is ``/dev/stdout`` or another name for it, or for a pipe the shell opened."""
    return _OPEN_ALREADY.fullmatch(str(path)) is not None


def why_not_replace(path: str | Path) -> str | None:
    """What writing a small text file at ``path`` would destroy, to follow
    its name in a sentence. None if it's free, or holds text as such a file does."""
    from resurrector.core.export_listing import LISTING, read_listing
    from resurrector.ingest.scanner import is_recording

    path = user_path(path)
    if is_open_already(path):
        return None
    if is_recording(path):
        return ("is a recording, and writing there would destroy it" if path.exists()
                else "is the name of a recording")
    real = Path(os.path.realpath(path))
    if not real.is_file():  # nothing there, or a pipe, which reading would drain
        return None
    if real.name == LISTING:
        return "is the list of what an export wrote"
    for folder in list(real.parents)[:4]:  # frames and split exports have folders of their own
        listing = read_listing(folder)
        name = real.relative_to(folder).as_posix()
        if any(name in part["files"] for part in (listing, *listing.get("beside", [])) if part):
            return "is a file of an export, and writing there would replace it"
    if real.suffix.lower() in _NEVER_WRITTEN:
        return f"is there already, and a {real.suffix.lower()} file isn't one this writes"
    try:
        with open(real, "rb") as f:
            if b"\0" in f.read(8192):
                return "is there already and holds data, not text; writing there would destroy it"
    except OSError:
        pass  # writing it says why
    return None


def why_not_write(path: str | Path) -> str | None:
    """Why no file can be put at ``path``, to follow its name in a sentence;
    None if nothing tells before trying. A folder that isn't there is no
    reason: :func:`write_whole` makes it."""
    real = Path(os.path.realpath(user_path(path)))
    if real.is_dir():
        return "is a folder"
    if os.path.exists(real):
        return None if os.access(real, os.W_OK) else "can't be written: permission denied"
    folder = next(p for p in real.parents if os.path.exists(p))
    if not folder.is_dir():
        return f"can't be written: {folder} is a file, not a folder"
    return None if os.access(folder, os.W_OK | os.X_OK) else f"can't be written: permission denied in {folder}"


def same_file(a: str | Path, b: str | Path) -> bool:
    """Whether two names are one file, there yet or not: through links, and
    where the file system doesn't tell ``A.json`` from ``a.json``."""
    a, b = (os.path.realpath(user_path(p)) for p in (a, b))
    try:
        return os.path.samefile(a, b)
    except OSError:
        return a == b or os.path.normcase(a).casefold() == os.path.normcase(b).casefold()


def write_whole(path: str | Path, text: str) -> Path:
    """Write ``text`` to ``path``, all of it or none: what was there stays
    until the new text is on the disk. Makes the folder if it isn't there,
    follows a link and keeps the file's rights. A pipe is written to as it is,
    and so is ``/dev/stdout``, after what is there: ``>> log.txt`` adds to the log.

    Raises:
        ValueError: ``path`` is a recording or other data (:func:`why_not_replace`).
    """
    path = user_path(path)
    if why := why_not_replace(path):
        raise ValueError(f"{path} {why}. Choose another file name.")
    if is_open_already(path):
        with open(path, "a", encoding="utf-8") as f:
            f.write(text)
        return path
    dest = Path(os.path.realpath(path))
    if dest.exists() and not dest.is_file():
        path.write_text(text, encoding="utf-8")  # a folder says so itself
        return path
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=dest.parent)
    except PermissionError:  # a file one may write in a folder one may not
        dest.write_text(text, encoding="utf-8")
        return path
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        try:
            mode = dest.stat().st_mode & 0o7777
        except FileNotFoundError:
            os.umask(umask := os.umask(0o077))
            mode = 0o666 & ~umask
        if dest.exists() and not os.access(dest, os.W_OK):
            raise PermissionError(13, os.strerror(13), str(path))
        os.chmod(tmp, mode)
        os.replace(tmp, dest)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    return path
