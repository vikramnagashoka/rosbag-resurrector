"""Where Resurrector keeps its state, and which paths callers may touch.

One implementation of the path rules, shared by the dashboard and the
agent tools (``resurrector mcp`` / ``resurrector tool``). Before this
module the rules lived in ``dashboard/api.py`` and raised FastAPI
``HTTPException``s, which core code can't use; now they raise
:class:`~resurrector.core.exceptions.PathNotAllowedError` and each
surface maps it (the dashboard to 400/403, MCP to ``path_not_allowed``).

State locations:

- ``RESURRECTOR_HOME`` (default ``~/.resurrector``): the agent cache,
  the agent call log, loaded decoder definitions, and the index.
- ``RESURRECTOR_DB_PATH`` still wins for the index, so existing
  dashboard and CLI setups keep their index where it was.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

from resurrector.core import invocation
from resurrector.core.exceptions import InvalidNameError, PathNotAllowedError

HOME_ENV = "RESURRECTOR_HOME"
DB_PATH_ENV = "RESURRECTOR_DB_PATH"
ALLOWED_ROOTS_ENV = "RESURRECTOR_ALLOWED_ROOTS"

# Where ROS's own packages keep their .msg files on Linux.
ROS_INSTALL_ROOT = Path("/opt/ros")


def user_path(path: str | os.PathLike) -> Path:
    """``path`` as a :class:`~pathlib.Path`, with a leading ``~`` as the home folder.

    Every public function and CLI option that takes a path goes through
    this. Only a shell expands ``~``, and not in ``--output=~/out``: a
    notebook or a config passes it on, and opening it as is fails or, for
    an output, writes into a new folder named ``~``. A name that only
    starts with the character (``~$draft.mcap``) is left alone.

    Raises:
        ValueError: ``path`` is empty text, which Python reads as the
            working folder: ``scan("")`` scanned it.
    """
    if not os.fspath(path):
        raise ValueError("The path is empty.")
    return Path(os.path.expanduser(path))


def check_name(kind: str, name: object) -> None:
    """Raise :class:`InvalidNameError` unless ``name`` can be a ``kind``
    ("dataset", "version", "split") name: a folder on any system, and one
    part of a dashboard address."""
    ok = isinstance(name, str) and 0 < len(name) <= 100 and all(c.isalnum() or c in _NAME_MARKS for c in name)
    if not ok or name.strip(". ") != name:
        raise InvalidNameError(kind, name)


_NAME_MARKS = " ._-+@()',"


def is_folder_name(name: str) -> bool:
    """True unless ``name`` would put a folder somewhere else (``a/b``, ``..``)."""
    return name not in ("", ".", "..") and not any(sep in name for sep in "/\\")


def resurrector_home() -> Path:
    """The folder Resurrector keeps its state in (``RESURRECTOR_HOME``, default ``~/.resurrector``)."""
    raw = os.environ.get(HOME_ENV, "").strip()
    return Path(raw).expanduser() if raw else Path.home() / ".resurrector"


def default_index_path() -> Path:
    """The index file: ``RESURRECTOR_DB_PATH``, else ``<RESURRECTOR_HOME>/index.db``."""
    raw = os.environ.get(DB_PATH_ENV, "").strip()
    return Path(raw).expanduser() if raw else resurrector_home() / "index.db"


def _is_filesystem_root(p: Path) -> bool:
    return p == Path(p.anchor)


def home_root() -> Path | None:
    """The home folder as an allowed root, or None when it is a filesystem root.

    Containers run with ``docker run --user`` often have ``HOME=/``, which
    would allow every path.
    """
    home = Path.home().resolve()
    return None if _is_filesystem_root(home) else home


def working_folder() -> Path | None:
    """The working folder, or None when it is a filesystem root (``/``, ``C:\\``) or gone.

    Agent hosts and MCP registry installs often start servers in ``/``. As a
    default allowed root that would allow every path, and as the parent of
    the default output folder it is read-only on macOS.
    """
    try:
        cwd = Path.cwd().resolve()
    except OSError:
        return None
    return None if _is_filesystem_root(cwd) else cwd


def lands_on_filesystem_root(entry: str) -> bool:
    """True for a relative allowed-roots entry that names no usable folder here.

    ``agent install --user`` writes ``.``, the folder the host starts the
    server in. When that is ``/`` (or was deleted), the entry is dropped for
    the reason :func:`working_folder` gives. An absolute ``/`` is the user's
    own choice and stays.
    """
    p = Path(entry).expanduser()
    if p.root:
        return False
    try:
        resolved = p.resolve()
    except OSError:
        return True
    return _is_filesystem_root(resolved)


def temp_root() -> Path | None:
    """The OS temp folder as an allowed root, or None when there is none.

    ``tempfile.gettempdir()`` looks for a folder it can *write*, and raises
    when a sandbox allows no writes (``codex exec`` runs shell commands that
    way). Bags already in the temp folder can still be read there, so it is
    named the way ``gettempdir`` would name it.
    """
    try:
        return Path(tempfile.gettempdir()).resolve()
    except FileNotFoundError:
        pass
    for raw in (os.environ.get("TMPDIR"), os.environ.get("TEMP"), os.environ.get("TMP"), "/tmp"):
        if raw and os.path.isabs(raw) and os.path.isdir(raw):
            found = Path(raw).resolve()
            return None if _is_filesystem_root(found) else found
    return None


# Read the env var on every call rather than at import time so tests (and
# users) can override it after the module is loaded.
def resolve_allowed_roots() -> list[Path]:
    """Folders inputs may live under.

    ``RESURRECTOR_ALLOWED_ROOTS`` (os.pathsep-separated, ``~`` expanded)
    replaces the defaults: the home folder (unless it is ``/``, see
    :func:`home_root`), the working folder (unless it is ``/``, see
    :func:`working_folder`), ``RESURRECTOR_HOME`` and the OS temp folder
    (see :func:`temp_root`). A relative entry follows the working folder and is dropped when
    that lands on ``/`` (see :func:`lands_on_filesystem_root`); if nothing
    is left, nothing is allowed.
    """
    raw = os.environ.get(ALLOWED_ROOTS_ENV, "")
    parts = [r.strip() for r in raw.split(os.pathsep) if r.strip()]
    if parts:
        return [Path(r).expanduser().resolve() for r in parts if not lands_on_filesystem_root(r)]
    defaults = home_root(), working_folder(), resurrector_home().resolve(), temp_root()
    return list(dict.fromkeys(p for p in defaults if p is not None))


def cannot_be_listed(path: str | os.PathLike, variable: str = ALLOWED_ROOTS_ENV) -> str | None:
    """Why ``path`` can't be in a variable that lists paths, or None: they are
    split at each ``:`` (``;`` on Windows), and a name can have one."""
    if os.pathsep not in str(path):
        return None
    above = next((p for p in Path(path).parents if os.pathsep not in str(p)), None)
    instead = "" if above is None or _is_filesystem_root(above) else f", or give the folder above it, {above}"
    return f"{path} has {os.pathsep!r} in it, which separates the paths in {variable}. Rename it{instead}."


def folder_of(path: str | os.PathLike) -> Path:
    """The folder to allow for ``path``: itself, or the one a file is in."""
    target = Path(path).resolve()
    if not target.is_dir() and (target.exists() or target.suffix) and not _is_filesystem_root(target.parent):
        target = target.parent
    return target


def how_to_allow(path: str | os.PathLike, start: str) -> str:
    """The end of every text about a folder that isn't allowed: ``start`` ("Start
    again with") and :func:`allowed_roots_with`, or why no setting can allow it."""
    return cannot_be_listed(folder_of(path)) or f"{start} {allowed_roots_with(path)}"


def allowed_roots_with(path: str | os.PathLike) -> str:
    """``RESURRECTOR_ALLOWED_ROOTS`` with the folders allowed now and the one
    ``path`` is in, as this machine's shell sets it.

    The variable replaces the list, so "add the folder to it" took the home
    folder away from whoever had not set it before.
    """
    roots = dict.fromkeys(r for r in [*resolve_allowed_roots(), folder_of(path)] if not cannot_be_listed(r))
    outer = [r for r in roots if not any(r != other and is_within(r, other) for other in roots)]
    return invocation.env_setting(ALLOWED_ROOTS_ENV, os.pathsep.join(map(str, outer)))


def output_base() -> Path | None:
    """The folder a page's suggested outputs go in: the working folder, or the
    first allowed one that can be written when that isn't allowed (the
    variable names others, or the desktop app started in ``/``)."""
    roots = resolve_allowed_roots()
    cwd = working_folder()
    allowed = [cwd] if cwd is not None and any(is_within(cwd, r) for r in roots) else []
    return next((p for p in [*allowed, *roots] if p.is_dir() and os.access(p, os.W_OK)), None)


def is_within(child: Path, parent: Path) -> bool:
    """True if ``child`` resolves under ``parent`` (no symlink escape)."""
    try:
        child.resolve().relative_to(parent.resolve())
        return True
    except ValueError:
        return False


def validate_path(path_str: str | os.PathLike) -> Path:
    """Resolve ``path_str`` and check it is safe to operate on.

    Rejects paths containing ``..`` components and paths that resolve
    outside the allowed roots (see :func:`resolve_allowed_roots`). ``~`` is
    not expanded here (the dashboard never did); callers that accept it
    expand it first.

    Raises:
        PathNotAllowedError: ``reason`` is ``"traversal"``, ``"invalid"`` or
            ``"outside_roots"``.
    """
    if "\0" in os.fsdecode(path_str):
        raise PathNotAllowedError(os.fsdecode(path_str), reason="invalid")
    p = Path(path_str)
    if ".." in p.parts:
        raise PathNotAllowedError(str(path_str), reason="traversal")
    resolved = p.resolve()
    roots = resolve_allowed_roots()
    if not any(is_within(resolved, root) for root in roots):
        raise PathNotAllowedError(
            str(resolved), reason="outside_roots", allowed_roots=roots,
            how=how_to_allow(resolved, "To allow it as well, start again with"))
    return resolved


def validate_definitions_path(path_str: str | os.PathLike) -> Path:
    """:func:`validate_path` for a folder of ``.msg`` files, which may also be under ``/opt/ros``.

    ROS's own message packages live there, outside every default root.
    Callers load ``.msg`` text from the path and nothing else, so this
    opens no bag, writes nothing and runs no code.
    """
    try:
        return validate_path(path_str)
    except PathNotAllowedError as e:
        if e.reason == "outside_roots" and is_within(Path(path_str), ROS_INSTALL_ROOT):
            return Path(path_str).resolve()
        raise
