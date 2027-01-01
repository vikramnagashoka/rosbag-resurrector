"""Decoders the user supplies, for message types a bag can't be decoded from by itself.

rosbag2 embeds each type's ``ros2msg`` definition and
:mod:`resurrector.ingest.ros2msg` compiles it. Some bags carry no usable
one: the definition is IDL only (``ros2idl``), there is none, or it uses
something the compiler can't read. :func:`load_decoders` fills the gap
from a path on the user's machine:

- a folder of ``.msg`` files (a ROS workspace, or an installed ``share/``
  folder): each ``<pkg>/msg/<Type>.msg`` becomes a definition, compiled
  like an embedded one. Types it uses that the folder doesn't have come from
  the definitions the bag embeds for its other topics, then from
  :mod:`resurrector.ingest.standard_msgs` (``std_msgs/Header``, say).
- a Python file that calls :func:`~resurrector.ingest.parser.register_decoder`.

Loaded definitions are process-wide, like registered decoders. Of the paths in
``RESURRECTOR_DECODERS`` (``os.pathsep``-separated), Python files load before
the first decoder is chosen, since they can replace any, and ``.msg`` folders,
which take a search, the first time a type has no other decoder. When the
variable changes, the next read goes by its new value. A file isn't loaded
again because it was edited: :func:`load_decoders` does that.

A decoder from Python comes before any ``.msg`` file, which is only for a type
that has no other. Between two from Python, or two ``.msg`` files, what the
program itself loads or registers comes before what the variable names,
whenever it does so, and then the later path before the earlier.

``.msg`` text is data: it goes through the same compiler as embedded
definitions, which treats it as untrusted. A Python file runs as code, so
only the CLI, the Python API and the environment variable load one; the
dashboard accepts ``.msg`` folders only.
"""

from __future__ import annotations

import contextlib
import importlib.util
import logging
import os
import sys
import threading
from contextvars import ContextVar
from pathlib import Path
from typing import Callable

from resurrector.core.exceptions import DecodersStillLoadingError
from resurrector.core.paths import user_path
from resurrector.ingest.ros2msg import (
    UnsupportedSchema, has_fields, normalize_type_name, referenced_types, split_definitions,
)
from resurrector.ingest.standard_msgs import STANDARD_TYPES

logger = logging.getLogger("resurrector.ingest.custom_decoders")

ENV_VAR = "RESURRECTOR_DECODERS"

# Folders a .msg search never needs to enter.
_SKIP_DIRS = {"node_modules", "__pycache__", "build", "log", "venv", "site-packages"}
_MAX_DIRS = 50_000          # a search of a whole home folder stops here
_MAX_MSG_BYTES = 1 << 20    # a .msg file is a few KB; anything this big isn't one

_lock = threading.Lock()
_msg_files: dict[str, Path] = {}    # "pkg/Type" -> its .msg file
_loaded: list[Path] = []
_python_modules = 0
# What the variable gave, apart: the above is asked first. Held while it loads,
# so another thread waits for it instead of reading a bag without it.
_env_lock = threading.RLock()
_env_msg_files: dict[str, Path] = {}
_env_paths: list[Path] = []
_env_decoders: dict[str, Callable | None] = {}    # the types its Python files registered, and the built-in decoder of each
_env_done: dict[bool, str] = {}    # the value of which the Python files (True) or the other paths (False) are loaded
_env_busy: set[bool] = set()       # which of the two are loading now
_WAIT_SEC = 60.0    # longer than a file takes that imports torch
_env_late = False   # a thread has waited that long for the files loading now
# The types that the Python file running now has registered.
_registered: ContextVar[set[str] | None] = ContextVar("resurrector_decoder_file", default=None)


def load_decoders(path: str | os.PathLike) -> list[str]:
    """Make message types decodable from a path on this machine.

    Args:
        path: A folder of ``.msg`` files (searched recursively for
            ``<package>/msg/<Type>.msg``, e.g. ``~/ros2_ws/src`` or
            ``/opt/ros/humble/share``), a single ``.msg`` file in such a
            ``msg/`` folder, or a Python file that calls
            :func:`~resurrector.ingest.parser.register_decoder`.

    Returns:
        The message types it provides, as ``"pkg/msg/Type"``, sorted.

    Raises:
        FileNotFoundError: ``path`` doesn't exist.
        ValueError: It holds no ``.msg`` files, is some other kind of
            file, or the Python file failed or registered nothing.

    Example::

        import resurrector
        resurrector.load_decoders("~/ros2_ws/src")
        df = resurrector.BagFrame("run.mcap")["/gizmo"].to_polars()
    """
    load_env_python()  # what it registers isn't this path's
    return _load(path, _msg_files, _loaded)


def _load(path: str | os.PathLike, files: dict[str, Path], loaded: list[Path]) -> list[str]:
    """:func:`load_decoders` into ``files``, and the path into ``loaded``."""
    p = user_path(path)
    if not p.exists():
        raise FileNotFoundError(f"No such file or folder: {p}")
    p = p.resolve()
    if p.is_file() and p.suffix == ".py":
        types = _load_python(p)
        _remember(p, loaded)
        return types
    if p.is_file() and p.suffix == ".msg":
        name = _type_name(p)
        if name is None:
            raise ValueError(
                f"{p.name} isn't in a <package>/msg/ folder, so its package is unknown"
            )
        found = {name: p}
    elif p.is_dir():
        found = _find_msg_files(p)
        if not found:
            raise ValueError(f"No .msg files under {p} (looked for <package>/msg/<Type>.msg)")
    else:
        raise ValueError(
            f"{p.name}: expected a folder of .msg files, a .msg file, or a Python "
            f"file that calls register_decoder"
        )
    with _lock:
        files.update(found)
    _remember(p, loaded)
    return sorted(_public_name(n) for n in found)


def loaded_paths() -> list[Path]:
    """Every path loaded in this process. Loading them in this order gives
    another process the same decoders: a later one replaces an earlier one's,
    so the variable's come first."""
    with _lock:
        return list(dict.fromkeys(reversed([*_env_paths, *_loaded])))[::-1]


def load_env_decoders() -> None:
    """Load the ``RESURRECTOR_DECODERS`` paths now instead of on first need.

    Long-running processes (the agent tools, the MCP server) call this at
    start so the set of loaded definitions doesn't change halfway through
    a session, which would change what a cached result means.
    """
    load_env_python()
    _load_env(python=False)


def load_env_python() -> None:
    """Load the Python files in ``RESURRECTOR_DECODERS``, each once. Whatever
    looks up a registered decoder calls this first."""
    _load_env(python=True)


def definitions_fingerprint() -> str:
    """A short hash of every definition file and decoder module loaded in this process.

    Covers ``.msg`` files from :func:`load_decoders`, ``RESURRECTOR_DECODERS``
    and Python decoder files, by path, size and times, so
    editing a loaded ``.msg`` file changes the hash. Two processes with
    different decoder sets get different fingerprints for the same bag.
    """
    import hashlib

    load_env_python()
    with _lock:
        files = sorted({str(p) for p in (*_env_msg_files.values(), *_msg_files.values())}
                       | {str(p) for p in (*_env_paths, *_loaded) if p.is_file()})
    h = hashlib.sha256()
    for name in files:
        try:
            st = os.stat(name)
            h.update(f"{name}\0{st.st_size}\0{st.st_mtime_ns}\0{st.st_ctime_ns}\n".encode())
        except OSError:
            h.update(f"{name}\0missing\n".encode())
    return h.hexdigest()[:16]


def definition_for(msg_type: str, bag_bodies: Callable[[], dict[str, str]]) -> str | None:
    """A full ``ros2msg`` definition of ``msg_type`` built from loaded
    ``.msg`` files and :data:`STANDARD_TYPES`, or None when they add nothing
    for it.

    ``bag_bodies()`` returns ``{"pkg/Type": fields}`` from the definitions
    the bag embeds; those take priority (they match what was recorded),
    loaded files fill in what the bag lacks, and the standard types what
    neither has. The main type may come from the bag too, when its embedded
    definition failed only because a type it uses was left out. Types found
    nowhere stay missing, and compiling the result says which.
    """
    _load_env(python=False)
    with _lock:
        files = {**_env_msg_files, **_msg_files}
    main = normalize_type_name(msg_type)
    bodies = bag_bodies()
    if main not in files and main not in bodies and main not in STANDARD_TYPES:
        return None

    texts: dict[str, str] = {}
    order: list[str] = []
    filled_in = False
    stack = [main]
    while stack:
        name = stack.pop()
        if name in texts:
            continue
        body = bodies.get(name)
        if (name in files or name in STANDARD_TYPES) and (body is None or not has_fields(name, body)):
            body = _read_msg(files[name]) if name in files else STANDARD_TYPES[name]
            filled_in = filled_in or body is not None
        if body is None:
            continue
        texts[name] = body
        order.append(name)
        try:
            stack.extend(referenced_types(name, body))
        except UnsupportedSchema:
            pass  # compiling the whole definition reports it
    if not filled_in:
        return None  # the bag's own text, unchanged: it already failed
    parts = [texts[main].rstrip("\n") + "\n"]
    for name in order[1:]:
        parts.append("=" * 80 + f"\nMSG: {name}\n" + texts[name].rstrip("\n") + "\n")
    return "".join(parts)


def bodies_from_schemas(schemas) -> dict[str, str]:
    """``{"pkg/Type": fields}`` for every type in a bag's ``ros2msg`` schemas."""
    out: dict[str, str] = {}
    for schema in schemas:
        if schema.encoding != "ros2msg":
            continue
        try:
            blocks = split_definitions(schema.name, schema.data.decode("utf-8", "replace"))
        except UnsupportedSchema:
            continue
        for name, body in blocks.items():
            out.setdefault(name, body)
    return out


def registered(msg_type: str) -> None:
    """Note that ``msg_type`` got a decoder, or lost it: by the file that runs, or by the program itself."""
    if (types := _registered.get()) is not None:
        types.add(msg_type)
    _env_decoders.pop(msg_type, None)


def _entries(value: str, python: bool) -> list[str]:
    """The variable's Python files, or its other paths. Of two alike, the later."""
    paths = dict.fromkeys(map(str.strip, reversed(value.split(os.pathsep))))
    return [p for p in reversed(paths) if p and p.endswith(".py") == python]


def _forget_env(python: bool) -> None:
    """Take back what the variable's former value gave."""
    from resurrector.ingest.parser import _DECODER_REGISTRY

    with _lock:
        _env_paths[:] = [p for p in _env_paths if (p.suffix == ".py") != python]
        if not python:
            _env_msg_files.clear()
            return
    for t, builtin in list(_env_decoders.items()):
        if builtin is None:
            _DECODER_REGISTRY.pop(t, None)
        else:
            _DECODER_REGISTRY[t] = builtin
    _env_decoders.clear()


def _load_env(python: bool) -> None:
    """Load the variable's Python files, or its other paths: those that aren't loaded yet."""
    from resurrector.ingest.parser import _BUILTIN_DECODERS, _DECODER_REGISTRY

    global _env_late
    if _env_done.get(python) == os.environ.get(ENV_VAR, ""):
        return
    if not _env_lock.acquire(timeout=0 if _env_late else _WAIT_SEC):
        _env_late = True
        raise DecodersStillLoadingError(ENV_VAR, _WAIT_SEC)
    try:
        value = os.environ.get(ENV_VAR, "")
        if _env_done.get(python) == value or python in _env_busy:  # busy: a decoder file that reads a bag as it loads
            return
        _env_busy.add(python)
        try:
            entries, before = _entries(value, python), _entries(_env_done.get(python, ""), python)
            if entries[:len(before)] == before:
                entries = entries[len(before):]  # the rest is loaded, and comes first
            else:
                _forget_env(python)
            builtin = {t: fn for t, fn in _DECODER_REGISTRY.items() if fn in _BUILTIN_DECODERS} | _env_decoders
            own = {t: fn for t, fn in _DECODER_REGISTRY.items() if t not in builtin}
            for entry in entries:
                try:
                    if user_path(entry).resolve() not in (*_env_paths, *_loaded):
                        types = _load(entry, _env_msg_files, _env_paths)
                        if python:
                            _env_decoders.update({t: builtin.get(t) for t in types if t not in own})
                except (OSError, ValueError) as exc:
                    logger.warning("%s: can't load %s: %s", ENV_VAR, entry, exc)
            _DECODER_REGISTRY.update(own)
            _env_done[python] = value
        finally:
            _env_busy.discard(python)
            _env_late = False
    finally:
        _env_lock.release()


def _load_python(p: Path) -> list[str]:
    """Run the file, and return the types it registered. One that fails leaves no decoder behind."""
    global _python_modules
    from resurrector.ingest.parser import _DECODER_REGISTRY

    before, env = dict(_DECODER_REGISTRY), dict(_env_decoders)
    with _lock:
        _python_modules += 1
        module_name = f"resurrector_user_decoders_{_python_modules}"
    spec = importlib.util.spec_from_file_location(module_name, p)
    if spec is None or spec.loader is None:
        raise ValueError(f"{p} can't be loaded as a Python module")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module  # dataclasses and pickling look modules up here
    token = _registered.set(types := set())
    try:
        with contextlib.redirect_stdout(sys.stderr):  # a command's stdout can be JSON
            spec.loader.exec_module(module)
    except (Exception, SystemExit) as exc:  # a script's exit would end the command, with success
        sys.modules.pop(module_name, None)
        for t in {t for t, fn in _DECODER_REGISTRY.items() if before.get(t) is not fn} | (before.keys() - _DECODER_REGISTRY.keys()):
            if t in before:
                _DECODER_REGISTRY[t] = before[t]
            else:
                del _DECODER_REGISTRY[t]
        _env_decoders.clear()
        _env_decoders.update(env)
        raise ValueError(f"{p.name} raised {type(exc).__name__} while loading: {exc}") from exc
    finally:
        _registered.reset(token)
    # By call, since the same function can be registered again; by what changed, for a call in a thread of the file's.
    added = sorted(t for t, fn in _DECODER_REGISTRY.items() if t in types or before.get(t) is not fn)
    if not added:
        raise ValueError(
            f"{p.name} ran but registered no decoder. Call "
            f"resurrector.register_decoder('pkg/msg/Type', decode_fn) in it."
        )
    return added


def _remember(p: Path, loaded: list[Path]) -> None:
    with _lock:
        if p in loaded:
            loaded.remove(p)  # it replaces what came after it
        loaded.append(p)


def _find_msg_files(root: Path) -> dict[str, Path]:
    found: dict[str, Path] = {}
    visited = 0
    for dirpath, dirnames, filenames in os.walk(root):
        visited += 1
        if visited > _MAX_DIRS:
            raise ValueError(
                f"{root} has more than {_MAX_DIRS:,} folders; point at your "
                f"workspace's src/ or an installed share/ folder instead"
            )
        dirnames[:] = [d for d in dirnames if not d.startswith(".") and d not in _SKIP_DIRS]
        if os.path.basename(dirpath) != "msg":
            continue
        for fname in filenames:
            if fname.endswith(".msg"):
                p = Path(dirpath) / fname
                name = _type_name(p)
                if name is not None:
                    found.setdefault(name, p)
    return found


def _type_name(p: Path) -> str | None:
    """``"pkg/Type"`` for ``.../pkg/msg/Type.msg``."""
    if p.parent.name != "msg" or not p.parent.parent.name:
        return None
    return f"{p.parent.parent.name}/{p.stem}"


def _public_name(name: str) -> str:
    pkg, _, typ = name.partition("/")
    return f"{pkg}/msg/{typ}"


def _read_msg(p: Path) -> str | None:
    try:
        if p.stat().st_size > _MAX_MSG_BYTES:
            return None
        return p.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None


def _reset_for_tests() -> None:
    with _env_lock, _lock:
        for kept in (_msg_files, _env_msg_files, _loaded, _env_paths, _env_decoders, _env_done):
            kept.clear()
