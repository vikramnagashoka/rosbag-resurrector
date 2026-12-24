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
import shlex
import struct
import traceback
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


def show_traceback(e: BaseException) -> None:
    """Where ``e`` came from, on stderr, when RESURRECTOR_DEBUG asks for it."""
    if debug():
        traceback.print_exception(type(e), e, e.__traceback__)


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


def about_the_index(e: Exception) -> bool:
    """Whether ``e`` came from an index nothing can be written to, not from
    one bag that didn't fit in."""
    import duckdb

    from resurrector.ingest.indexer import index_problem

    return isinstance(e, duckdb.IOException) or (
        isinstance(e, duckdb.Error) and index_problem(Path("index.db"), e) is not None)


def index_trouble(db: Path | None, e: Exception) -> str:
    """Why the index at ``db`` (None: the default one) can't be used, and what to do."""
    from resurrector.core.paths import default_index_path
    from resurrector.ingest.indexer import index_problem

    path = Path(db) if db else default_index_path()
    flag = f" --db {shlex.quote(str(db))}" if db else ""
    if problem := index_problem(path, e, flag):
        return ". ".join(problem)
    if isinstance(e, OSError):  # its folder couldn't be made
        return f"{os_reason(e)}. Pass an index in a folder you can write to with --db."
    return _text(e).removeprefix("IO Error: ").partition("\n")[0]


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
        return f"Can't read the index {db or default_index_path()}: {index_trouble(db, e)}"
    if isinstance(e, (McapError, struct.error)):
        bag = next((v for k in ("path", "bag") if isinstance(v := values.get(k), Path)), None)
        return (f"Can't read {bag or 'the bag'}: it isn't an MCAP file, or it was cut off mid-write "
                f"({_text(e) or type(e).__name__}).")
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
