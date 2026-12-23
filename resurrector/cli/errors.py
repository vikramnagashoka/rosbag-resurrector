"""What a command says when something goes wrong.

``App.command`` (cli/app.py) hands every exception a command lets out to
:func:`explain`, so a missing file, a full disk, a damaged bag or index and a
bad value are one or two plain sentences and a non-zero exit in every
command, not a Python traceback. A command catches an error itself only when
it can say more than this, or can go on without the thing that failed.

``RESURRECTOR_DEBUG=1`` brings the traceback back.
"""

from __future__ import annotations

import errno
import os
import re
import shlex
import struct
from pathlib import Path
from typing import Any

DEBUG_ENV = "RESURRECTOR_DEBUG"
ISSUES_URL = "https://github.com/vikramnagashoka/rosbag-resurrector/issues"

# What to do next, by what the operating system said.
_NEXT = {
    errno.EROFS: "Use a folder you can write to.",
    errno.EACCES: "Check its permissions, or use another path.",
    errno.EPERM: "Check its permissions, or use another path.",
    errno.ENOSPC: "Free some space, or write to another disk.",
    errno.EDQUOT: "Free some space, or write to another disk.",
    errno.EMFILE: "Raise the limit with ulimit -n, or do less at once.",
}
_ONLY_WHEN_WRITING = (errno.EROFS, errno.ENOSPC, errno.EDQUOT, errno.EEXIST)


def debug() -> bool:
    return os.environ.get(DEBUG_ENV, "").strip().lower() not in ("", "0", "false", "no")


def os_reason(e: OSError) -> str:
    """An OSError's cause in words: "permission denied", not
    "[Errno 13] Permission denied: '/abs/path'" (the caller names the path)."""
    if isinstance(e, IsADirectoryError):
        return "it's a folder"
    if isinstance(e, (FileExistsError, NotADirectoryError)):
        # mkdir(parents=True) met a file where a folder should be.
        return "part of that path is a file, not a folder"
    if isinstance(e, FileNotFoundError):
        return "no such file or folder"
    return e.strerror.lower() if e.strerror else str(e)


def not_mcap_reason(e: BaseException) -> str:
    """Why a bag's bytes didn't parse, for the struct / MCAP errors the
    reader raises on a file that isn't an MCAP or was cut off mid-write."""
    from resurrector.core.exceptions import UnreadableBagError

    if isinstance(e, UnreadableBagError):
        return e.why
    return f"it isn't an MCAP file, or it was cut off mid-write ({str(e) or type(e).__name__})"


def damaged_index(path: Path, e: Exception, db_flag: str = "") -> tuple[str, str] | None:
    """What's wrong with an index DuckDB can't read and what to do about it,
    or None when ``e`` isn't about the file's bytes (a lock, a folder). Tags,
    notes and datasets live only in the index, so the advice keeps the file."""
    import duckdb

    msg = str(e)
    if "version number" in msg:
        return "a newer version wrote it", "Upgrade this install, or pass another index with --db."
    if not (isinstance(e, (duckdb.FatalException, duckdb.InternalException, duckdb.SerializationException))
            or re.search(r"(?i)corrupt|checksum|enough bytes|attempted to read|not a valid DuckDB|WAL file", msg)):
        return None
    files = [path, *(p for p in (Path(f"{path}.wal"),) if p.exists())]
    rebuild = " && ".join([*(f"mv {shlex.quote(str(p))} {shlex.quote(str(p) + '.damaged')}" for p in files),
                           f"resurrector scan FOLDER{db_flag}"])
    if "not a valid DuckDB" in msg:
        return "it isn't a resurrector index", f"Pass another path with --db, or start a new one: {rebuild}"
    return "it's damaged", f"Build it again, without its tags, notes and datasets: {rebuild}"


def explain(e: Exception, values: dict[str, Any] | None = None) -> str:
    """One or two sentences for ``e``: what's wrong, then what to do.

    ``values`` are the command's own arguments, to name a bag or an index the
    exception doesn't.
    """
    import duckdb
    from mcap.exceptions import McapError

    from resurrector.core.exceptions import ResurrectorError

    values = values or {}
    if isinstance(e, ResurrectorError):
        return _text(e)
    if isinstance(e, duckdb.Error):
        from resurrector.core.paths import default_index_path

        db = values.get("db")
        path = Path(db) if db else default_index_path()
        flag = f" --db {shlex.quote(str(db))}" if db else ""
        damage = damaged_index(path, e, flag) or ((_text(e).splitlines() or ["DuckDB failed"])[0].rstrip("."), "")
        return f"Can't read the index {path}: {'. '.join(damage)}".rstrip()
    if isinstance(e, (McapError, struct.error)):
        bag = next((v for k in ("path", "bag") if isinstance(v := values.get(k), Path)), None)
        return f"Can't read {bag or 'the bag'}: {not_mcap_reason(e)}."
    if isinstance(e, OSError):
        return _os_error(e)
    if isinstance(e, (ValueError, NotImplementedError, ImportError)) or _is_sentence(e):
        return f"{_text(e)}\n{DEBUG_ENV}=1 shows where this came from."
    return (f"Something went wrong inside resurrector: {type(e).__name__}: {_text(e)}\n"
            f"Run it again with {DEBUG_ENV}=1 for the details, and please report them at {ISSUES_URL}.")


def _text(e: Exception) -> str:
    # str(KeyError("...")) puts the message in quotes.
    return str(e.args[0] if isinstance(e, KeyError) and e.args and not hasattr(e, "message") else e)


def _is_sentence(e: Exception) -> bool:
    """A KeyError or RuntimeError someone wrote a message for, not ``KeyError: 'name'``."""
    return isinstance(e, (KeyError, RuntimeError)) and " " in _text(e)


def _os_error(e: OSError) -> str:
    if e.filename is None and e.errno != errno.ENOSPC:
        # Python code raised it with its own words ("Bag file not found: ..."),
        # or the network did.
        return _text(e) if e.strerror is None else f"{e.strerror}."
    if e.filename is None:
        return f"The disk is full. {_NEXT[errno.ENOSPC]}"
    verb = "write to" if e.errno in _ONLY_WHEN_WRITING else "open"
    after = _NEXT.get(e.errno or 0, "")
    return f"Can't {verb} {os.fsdecode(e.filename)}: {os_reason(e)}.{' ' + after if after else ''}"
