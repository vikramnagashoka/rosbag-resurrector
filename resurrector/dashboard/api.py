"""FastAPI backend for the RosBag Resurrector web dashboard."""

from __future__ import annotations

import dataclasses
import logging
import math
import os
import re
import shlex
import shutil
import threading
import time
from collections import OrderedDict
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import asyncio
import errno
import json

logger = logging.getLogger("resurrector.dashboard.api")

import duckdb
import numpy as np
import polars as pl
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.requests import Request
from starlette.responses import Response, StreamingResponse

from resurrector import __version__
from resurrector.core import invocation
from resurrector.core.bag_text import sec_text
from resurrector.core.topic_names import not_synced, topic_list
from resurrector.core.exceptions import (
    COPY_AGAIN,
    BagNotFoundError,
    ClipModelError,
    DamagedBagError,
    DatasetExistsError,
    DecodeFailedError,
    DecodersStillLoadingError,
    EarlierExportError,
    InvalidDatasetVersionError,
    InvalidTimeWindowError,
    LargeTopicError,
    LeRobotFrameShapeError,
    NotAnActionError,
    PathNotAllowedError,
    ResurrectorError,
    UnsupportedImageEncodingError,
    UndecodableTopicError,
    UnreadableBagError,
    anchor_problem,
)
from resurrector.core.paths import (
    DB_PATH_ENV, HOME_ENV, default_index_path, how_to_allow, is_within, output_base,
    resolve_allowed_roots, resurrector_home, user_path, validate_definitions_path, validate_path,
    working_folder,
)
from resurrector.core.export import ExportError
from resurrector.core.streaming import concat_chunks
from resurrector.core.units import sec_to_ns
from resurrector.dashboard.docs_page import add_docs
from resurrector.dashboard.known_names import fields, only_known_names, only_these, text as text_field, unknown_name
from resurrector.dashboard.origin_check import OriginCheck
from resurrector.dashboard.same_index import SameIndex, check_index
from resurrector.dashboard.series import (
    JS_SAFE_INTEGER, bag_seconds, exact_integers, joined_series, json_floats, series_json,
)

app = FastAPI(
    title="RosBag Resurrector",
    description="Interactive dashboard for rosbag analysis",
    version=__version__,
    docs_url=None, redoc_url=None,
    dependencies=[Depends(only_known_names)],
)
add_docs(app)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:8080",
        "http://127.0.0.1:8080",
        "http://localhost:3000",
        "http://127.0.0.1:3000",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(SameIndex)
app.add_middleware(OriginCheck)


# Configurable allowed roots for path operations (scan, export). When the
# RESURRECTOR_ALLOWED_ROOTS env var is unset we default to a SAFE set: the
# user's home directory, the OS temp dir, RESURRECTOR_HOME
# AND the cwd of the dashboard process. The cwd is
# included because if the user launched
# `resurrector dashboard` from inside their data folder (e.g. on WSL where
# bags often live under /mnt/c/...), they clearly trust that location and
# refusing to write there is just user-hostile.
#
# We never want a curl-able endpoint to expose arbitrary paths like
# /etc/passwd, so unset never means "allow everything."
#
# Read the env var on every call rather than at import time so tests (and
# users) can override it after the module is loaded.
# The rules themselves live in resurrector.core.paths, shared with the
# agent tools; these names stay for the routes and tests that use them.
_resolve_allowed_roots = resolve_allowed_roots
_is_within = is_within


def _resolved_export_paths() -> dict[str, str]:
    """Concrete absolute paths the dashboard can write to.

    Used by the frontend to construct outputs without hardcoding
    things like ``~/.resurrector`` (which the browser can't expand
    and the path validator then rejects).

    ``resurrector_cache`` is ``RESURRECTOR_HOME`` (default
    ``~/.resurrector``), the state folder this process uses, and
    ``jupyter_folder`` where the Jupyter button writes its exports.
    ``output_base`` is where the pages suggest other outputs: ``.``, the
    folder the dashboard runs in, or another one when that isn't allowed.
    """
    import tempfile
    home = Path.home().resolve()
    base = output_base()
    return {
        "home": str(home),
        "tmp": str(Path(tempfile.gettempdir()).resolve()),
        "cwd": str(Path.cwd().resolve()),
        "resurrector_cache": str(resurrector_home().resolve()),
        "jupyter_folder": str(_jupyter_folder()),
        "output_base": "." if base is None or base == working_folder() else str(base),
        "allowed_roots": [str(r) for r in _resolve_allowed_roots()],
    }


def _jupyter_folder() -> Path:
    """Where "Open in Jupyter" writes. The dashboard's own, like its uploads,
    so it can be written whatever folders are allowed."""
    return resurrector_home().resolve() / "jupyter"


def _cli_env() -> dict[str, str]:
    """The settings that decide which index a terminal command uses, as absolute paths.

    ``dashboard --db`` sets RESURRECTOR_DB_PATH for this process only;
    without it a copied ``index-frames`` would fill an index this
    dashboard never reads. A relative value (``--db my.db``) names a file
    in this process's folder, and the user runs the copied command from
    another one, so each value is made absolute here. ``~`` is expanded
    first: inside an absolute path it would be a literal folder name.
    """
    env = {}
    if os.environ.get(HOME_ENV, "").strip():
        env[HOME_ENV] = os.path.abspath(resurrector_home())
    if os.environ.get(DB_PATH_ENV, "").strip():
        env[DB_PATH_ENV] = os.path.abspath(default_index_path())
    return env


def _shell_arg(arg: str) -> str:
    """One argument after ``_cli_command()``, quoted for the same shell."""
    return invocation.quote_arg(arg)


def _cli_command(*args: str) -> str:
    """A terminal command that runs this install, quoted for the local shell.

    The console script's full path, the frozen app's binary, or
    ``<python> -P -m resurrector`` (see ``resurrector.core.invocation``),
    after the ``_cli_env()`` settings this process has, then ``args``.
    A bare ``resurrector`` fails when the dashboard came from the macOS
    app before Install Command, or from a venv the user's terminal hasn't
    activated. Placeholders such as ``<bag-path>`` go after the result,
    unquoted.
    """
    return " ".join([invocation.command_prefix(_cli_env()), *map(_shell_arg, args)])


def _vision_install() -> dict[str, str]:
    """The vision capability's ``install_command`` and ``install_note``, so
    Search errors match the install banner (the note says, e.g., that a
    uvx copy keeps the extra only while it runs)."""
    from resurrector.core.capabilities import get_capabilities
    cap = get_capabilities()["vision"]
    return {"install_command": cap.install_command, "install_note": cap.install_note}


def _typed_path(raw: Any) -> str:
    """A path as typed or pasted into a page's field, the way a shell reads it.

    ``~`` and ``$HOME`` are the home folder, and spaces or one pair of quotes
    around it (Finder and Explorer paste them) aren't part of it. Without this
    ``~/out`` named a folder called ``~`` beside the dashboard. Other
    variables stay as they are: the text comes back in error messages.
    """
    text = str(raw).strip()
    if len(text) > 1 and text[0] == text[-1] and text[0] in "'\"":
        text = text[1:-1].strip()
    return os.path.expanduser(re.sub(r"^\$(HOME|\{HOME\})(?=[/\\]|$)", "~", text))


def _validate_path(path_str: str, validate=validate_path) -> Path:
    """Validate a path is safe to operate on (:func:`_typed_path` reads it).

    Rejects:
      - paths containing ``..`` traversal components, and
      - paths that resolve outside the configured allowed roots.

    See :func:`~resurrector.core.paths.resolve_allowed_roots` for the roots.
    """
    path = _typed_path(path_str)
    if not path:
        raise HTTPException(400, "Enter a path.")  # it would be the folder the dashboard runs in
    try:
        return validate(path)
    except PathNotAllowedError as e:
        # The message echoes the allowed roots so users don't have to
        # reverse-engineer them from the env var name.
        raise HTTPException(403 if e.reason == "outside_roots" else 400, str(e)) from e


_INT64_MAX = 2**63 - 1  # what the index and the tables hold
_MAX_IMAGE_SIDE = 4096  # pixels a frame is served at, at most
_NAME_BYTES = 255  # the longest file name on every system


def _whole(value: Any, name: str, least: int = -_INT64_MAX, most: int = _INT64_MAX) -> int:
    """A whole number from a request's body, or a 400 that names the field."""
    try:
        number = int(value)
        if isinstance(value, bool) or number != float(value) or not least <= number <= most:
            raise ValueError
    except (TypeError, ValueError, OverflowError):
        limits = f" from {least:,} to {most:,}" if most < _INT64_MAX else ""
        raise HTTPException(400, f"'{name}' must be a whole number{limits}.") from None
    return number


def _file_name(name: str, what: str) -> str:
    """``name`` for a file this makes, or a 400 where no file can have it."""
    if "\0" in name or len(os.fsencode(name)) > _NAME_BYTES:
        raise HTTPException(400, f"{what} is too long, or has a character no file name can have.")
    return name


def _output_path(raw: Any, what: str, own: Path | None = None) -> Path:
    """Where a route writes ``what``, absolute. ``~`` is the home folder, and
    it doesn't have to exist yet. ``own``: a folder of the dashboard's that
    is always allowed."""
    typed = _typed_path(raw or "")
    if not typed:
        raise HTTPException(400, f"Enter {what}.")
    if own is not None and "\0" not in typed and is_within(Path(typed), own):
        return Path(typed).resolve()
    return _validate_path(raw)


def _output_folder(raw: Any) -> Path:
    folder = _output_path(raw, "an output folder")
    if folder.is_file():  # often the bag itself
        raise HTTPException(400, f"{folder} is a file. Choose a folder to write into.")
    return folder


def _flag(payload: dict[str, Any], name: str) -> bool:
    """A yes or no from a request's body. Python takes the text "false" for a
    yes, and ``overwrite`` then replaced a file."""
    value = payload.get(name)
    if value is not None and not isinstance(value, bool):
        raise HTTPException(400, f"'{name}' must be true or false.")
    return bool(value)


def _made_from(kind: type, value: Any, name: str) -> Any:
    """An object of a request's body as the dataclass ``kind``, or a 400 that names what's wrong with it."""
    takes = [f.name for f in dataclasses.fields(kind)]
    if not isinstance(value, dict):
        raise HTTPException(400, f"'{name}' takes {', '.join(takes)}, not {value!r}.")
    if problem := unknown_name(value, takes, f"request's '{name}'"):
        raise HTTPException(400, problem)
    try:
        return kind(**value)
    except TypeError:  # the path, the only one without a default
        raise HTTPException(400, f"Each bag in '{name}' needs a 'path'.") from None


def _folder_setting(variable: str, default: Path) -> Path:
    """The folder an environment variable names, ``~`` and all, or ``default``."""
    return user_path(os.environ.get(variable, "").strip() or default)


def _export_problem(e: OSError, output: Path, bag: str | None = None) -> Exception:
    """The answer for a file system error an export stopped on. One about
    the bag, not the output, is _file_problem_handler's."""
    if isinstance(e, BagNotFoundError) or (bag and e.filename and os.fsdecode(e.filename) == bag):
        return e
    if isinstance(e, EarlierExportError):
        return _output_in_use(f"{e.problem} Choose {e.choose}, or overwrite {'the export and keep what you added' if e.stays else 'it' if len(e.files) == 1 else 'the old files'}.")
    if isinstance(e, FileExistsError) and e.errno is None:
        return HTTPException(409, str(e))  # LeRobot needs an empty folder
    if e.errno == errno.ENOSPC:
        return HTTPException(507, f"Can't write to {output}: the disk is full. Nothing was exported.")
    return HTTPException(400, f"Can't write to {output}: {e.strerror or e}. Choose another output folder.")


def _output_in_use(message: str) -> HTTPException:
    """409 for files an export would replace. The same request with
    ``overwrite`` goes ahead; the pages offer that as a button."""
    return HTTPException(409, {"kind": "output_in_use", "message": message})


def _core_notes():
    """Collects what the core warns about in the block (rounded numbers, a
    bag modified since its version was made): ``notes(result)`` has what
    ``result`` doesn't say already. The page can't see the server's log."""
    from resurrector.agent.tools import CoreNotes

    return CoreNotes()


def _export_leftovers(
    output: Path, topics_of: dict[str, Any], others: dict[str, list[str]] | None = None,
) -> dict[str, Any]:
    """What an export into ``output`` has no data for: whole topics, and the
    fields a table can't hold, with a ``note`` on what gets them. And whether
    it ``replaced`` an earlier export there, the files of earlier ones
    still ``beside`` it, and the settings of its ``sync``. ``topics_of`` maps a topic to its
    view, ``others`` to the names of the other bags that have it."""
    from resurrector.core.export import left_out_text
    from resurrector.core.output_folder import files_beside, read_listing

    listing = read_listing(output)
    return {
        "skipped_topics": listing.get("skipped_topics", []),
        "fields_left_out": [
            {"topic": t, "fields": list(fields), "note": left_out_text(topics_of[t], fields, (others or {}).get(t, []))}
            for t, fields in listing.get("fields_left_out", {}).items() if t in topics_of
        ],
        "replaced": listing.get("replaced", False),
        "beside": files_beside(listing),
        "sync": listing.get("sync"),
    }


def _trim_leftovers(
    bag: str, output: Path, topics: list[str], format: str, start_sec: float, end_sec: float,
) -> dict[str, Any]:
    """:func:`_export_leftovers` for a trim, whose file has no listing beside it."""
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.export import fields_left_out, left_out_text, skipped_topics, topics_without_messages
    from resurrector.ingest.parser import parse_bag

    if format == "mcap":
        # Asks the file: a latched topic's message can be from before the window.
        held = {t.name for t in parse_bag(output).get_metadata().topics if t.message_count}
        return {"skipped_topics": skipped_topics(t for t in topics if t not in held), "fields_left_out": []}
    window = BagFrame(bag).time_slice(start_sec, end_sec)
    empty = topics_without_messages(window, topics)
    return {
        "skipped_topics": skipped_topics(empty),
        "fields_left_out": [
            {"topic": t, "fields": list(fields), "note": left_out_text(window[t], fields)} for t in topics
            if format != "mp4" and t not in empty and (fields := fields_left_out(window[t], format))
        ],
    }


# How long a request waits while another process has the index open. The wait
# holds up the other requests, so after one that failed the next ones don't
# wait for a while.
_INDEX_WAIT_SEC = 2.0
_index_no_wait_until = 0.0


def _open_index_db(cls):
    """``cls`` (BagIndex, DatasetManager) on this dashboard's index, to read
    only where it may not be written to. A 409 when the page that asks was
    opened on another one."""
    from resurrector.ingest.indexer import index_holder, open_to_read

    global _index_no_wait_until
    db_path = os.environ.get("RESURRECTOR_DB_PATH")
    wait_sec = _INDEX_WAIT_SEC if time.monotonic() >= _index_no_wait_until else 0.0
    try:
        index = open_to_read(cls, Path(db_path) if db_path else None, wait_sec=wait_sec)
    except duckdb.Error as e:
        if index_holder(e):
            _index_no_wait_until = time.monotonic() + 5.0
        raise
    check_index(index)
    return index


def _get_index():
    from resurrector.ingest.indexer import BagIndex
    return _open_index_db(BagIndex)


def _indexed_bag(bag_id: int) -> dict[str, Any]:
    """One bag's record from the index; 404 when it holds none by that ID.

    The index is closed again before the caller reads the bag: no other
    process can use it while it's open."""
    index = _get_index()
    try:
        bag = index.get_bag(bag_id)
    finally:
        index.close()
    if bag is None:
        raise _no_such_bag(bag_id)
    return bag


def _no_such_bag(bag_id: int) -> HTTPException:
    return HTTPException(404, f"Bag {bag_id} isn't in the index. The Library lists the bags that are.")


def _index_problem(exc: duckdb.Error) -> str:
    """Why the index can't be opened, naming the process that has it."""
    from resurrector.ingest.indexer import index_holder, index_problem

    if holder := index_holder(exc):
        return (f"The index is open in {holder}, such as a Python session or a dataset export. "
                f"Close that, or try again when it's done.")
    path = default_index_path()
    flag = f" --db {shlex.quote(str(path))}" if os.environ.get(DB_PATH_ENV) else ""  # `dashboard --db` sets it
    use = "write to" if "attached in read-only mode" in str(exc) else "open"  # it was opened to be read
    return f"Can't {use} the index {path}: " + ". ".join(index_problem(path, exc, flag) or [str(exc).splitlines()[0]])


@app.exception_handler(duckdb.Error)
async def _index_busy_handler(request: Request, exc: duckdb.Error) -> JSONResponse:
    """503 naming the process that has the index open, or what's wrong with
    the file. Without it every page got "Internal Server Error" and looked
    like an empty library. Any other DuckDB error is a bug, and stays a 500."""
    from resurrector.ingest.indexer import index_problem

    if not isinstance(exc, duckdb.IOException) and index_problem(default_index_path(), exc) is None:
        raise exc
    return JSONResponse(status_code=503, content={"detail": {"kind": "index_busy", "message": _index_problem(exc)}})


def _file_problem(exc: OSError) -> str:
    """What's wrong with a file, and what to do about it."""
    if isinstance(exc, BagNotFoundError):
        return (f"This bag's file is gone: {exc.path}. Put it back, or remove the bag in the Library. "
                f"If you moved it, scan the folder it's in now.")
    if not exc.strerror:
        return str(exc)  # raised by our own code, in words
    after = " Check its permissions." if isinstance(exc, PermissionError) else ""
    return f"Can't open {os.fsdecode(exc.filename or 'a file')}: {exc.strerror.lower()}.{after}"


@app.exception_handler(OSError)
async def _file_problem_handler(request: Request, exc: OSError) -> JSONResponse:
    """A bag that was moved or deleted, or a file this user can't open. Every
    page said "Internal Server Error", and only the server's log why."""
    status = {FileNotFoundError: 404, PermissionError: 403}
    code = next((status[t] for t in type(exc).__mro__ if t in status), 500)
    if code == 500:
        logger.error("%s %s failed", request.method, request.url.path, exc_info=exc)
    return JSONResponse(status_code=code, content={"detail": _file_problem(exc)})


@app.exception_handler(Exception)
async def _unexpected_handler(request: Request, exc: Exception) -> JSONResponse:
    """A bug: the traceback is in the server's log, and the page says so."""
    return JSONResponse(status_code=500, content={"detail": (
        f"Something went wrong in the dashboard ({type(exc).__name__}). "
        f"The terminal it runs in shows the details.")})


# --- API Routes ---


@app.get("/api/system/paths")
async def get_system_paths() -> dict[str, Any]:
    """Return absolute paths the frontend can use to construct outputs.

    Lets the browser ask the server "where can I write?" instead of
    guessing with ``~/...`` strings the browser can't expand.

    Also ``cli_command``, the shell-ready start of a command that runs
    this install (see ``_cli_command``), and ``cli_shell`` (``posix`` or
    ``powershell``), how to quote the arguments the page appends to it.
    """
    return {
        **_resolved_export_paths(),
        "cli_command": _cli_command(),
        "cli_shell": "powershell" if invocation.WINDOWS else "posix",
    }


@app.get("/api/system/capabilities")
def get_system_capabilities() -> dict[str, Any]:
    """Report the runtime state of every optional capability.

    The dashboard's Search / Bridge / Library / Export surfaces each
    pre-check the relevant capability on mount and render an install
    banner (with copy-to-clipboard command) when one is missing,
    instead of leaving the user to discover the gap by hitting a 500.

    Response shape: ``{<name>: {available: bool, install_command, description, name}}``.
    See ``resurrector.core.capabilities`` for the source of truth.
    """
    from resurrector.core.capabilities import get_capabilities
    return {name: c.to_dict() for name, c in get_capabilities().items()}


@app.post("/api/system/generate-demo-bag")
def generate_demo_bag_api(payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """Generate a synthetic demo bag and index it.

    Mirrors the ``resurrector demo`` CLI but works for users running
    from source who don't have the ``resurrector`` shell command on
    PATH. Particularly useful from the Library and CompareRuns pages
    where users hit the "I have one bag, can't compare" wall.

    Body (all optional):
      {"name": "demo_2", "duration_sec": 5.0}

    Returns the indexed bag's id + path.
    """
    payload = fields(payload, "name", "duration_sec")
    name = text_field(payload, "name", f"demo_{int(time.time())}").strip()
    try:
        duration_sec = float(payload.get("duration_sec", 5.0))
    except (TypeError, ValueError):
        duration_sec = math.nan
    if not 0.5 <= duration_sec <= 60:
        raise HTTPException(400, "duration_sec must be a number between 0.5 and 60")
    if not name or any(c in name for c in r'\/:*?"<>|'):
        raise HTTPException(400, "name must be a simple filename without separators")

    output = (resurrector_home() / _file_name(f"{name}.mcap", "The name")).resolve()
    output.parent.mkdir(parents=True, exist_ok=True)

    # Inline-import so the heavy mcap.writer dep doesn't load eagerly
    # for users who never call this endpoint.
    try:
        from resurrector.demo.sample_bag import demo_config, generate_bag
    except ImportError as e:
        raise HTTPException(
            500,
            f"Demo bag generator not available: {e}",
        )

    try:
        generate_bag(output, demo_config(duration_sec))
    except Exception as e:
        raise HTTPException(500, f"Failed to generate demo bag: {e}")

    # Index the new bag so it shows up in the Library + CompareRuns
    # without requiring a separate scan.
    from resurrector.ingest.indexer import index_bag
    from resurrector.ingest.scanner import scan_path

    scanned_files = scan_path(output)
    if not scanned_files:
        raise HTTPException(500, "Generated bag was not scannable")
    # With frame offsets, so the image viewer and the frame endpoint
    # are O(1) when the user explores this bag.
    bag_id, _ = index_bag(_get_index, scanned_files[0], frame_offsets=True)

    return {
        "bag_id": bag_id,
        "path": str(output),
        "duration_sec": duration_sec,
    }


def _search_or_400(index, query: str) -> list[dict[str, Any]]:
    try:
        return index.search(query, limit=None)
    except ValueError as e:  # names the term it can't read and how to write it
        raise HTTPException(400, str(e))


def _for_page(index, bags: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Bag records with what a list of them shows besides: ``label``, a name no
    other indexed bag has, ``missing``, whether the file is gone, ``changed``, whether
    it isn't the one that was scanned, ``missing_part``, which files of its recording
    aren't there, and ``file``, its version now."""
    from resurrector.core.cross_bag import unique_labels
    from resurrector.dashboard.cache import file_version
    from resurrector.ingest.indexer import has_changed, is_missing
    from resurrector.ingest.scanner import missing_note

    paths = index.bag_paths()
    labels = dict(zip(paths, unique_labels(list(paths.values()), extension=True)))
    return [{**bag, "label": labels[bag["id"]], "missing": is_missing(bag["path"]),
             "changed": has_changed(bag), "missing_part": missing_note(Path(bag["path"])),
             "file": file_version(bag["path"])} for bag in bags]


@app.get("/api/bags")
def list_bags(
    response: Response,
    search: str | None = None,
    after: str | None = None,
    before: str | None = None,
    has_topic: str | None = None,
    min_health: int | None = Query(default=None, ge=0, le=100),
    limit: int | None = Query(
        default=None, ge=1, le=10**9, description="Return at most this many. Default: every match."),
    offset: int = Query(default=0, ge=0, le=10**9),
) -> list[dict[str, Any]]:
    """List indexed bags, newest first. The Library page's primary data source.

    Filters compose with AND. ``search`` (when set) overrides the others
    and runs the full DSL described in ``GET /api/search``. ``limit`` and
    ``offset`` page through the matches; the ``X-Total-Count`` header says
    how many there are.

    Returns a list of bag records; each has ``id``, ``path``,
    ``health_score``, ``damage`` (what can't be read, for a bag that has no
    score because of it), ``duration_sec``, ``recorded_at``, topic count,
    and tags, plus ``label`` (the file's name, with its folder when another
    bag has the same one), ``missing`` (the file was moved or deleted) and
    ``missing_part`` (which other files of a split recording aren't there).
    400 when a filter can't be read.
    """
    index = _get_index()
    try:
        if search:
            found = _search_or_400(index, search)
            total, bags = len(found), found[offset:offset + limit if limit else None]
        else:
            filters = {"after": after, "before": before, "has_topic": has_topic, "min_health": min_health}
            try:
                total = index.count_bags(**filters)
                bags = index.list_bags(**filters, limit=limit, offset=offset)
            except ValueError as e:  # a date it can't read
                raise HTTPException(400, str(e))
        response.headers["X-Total-Count"] = str(total)
        return _for_page(index, bags)
    finally:
        index.close()


@app.delete("/api/bags/{bag_id}")
def remove_bag_api(bag_id: int) -> dict[str, Any]:
    """Take a bag out of the index, with its tags and notes. Its file is not touched.

    For a bag whose file is gone; scanning the folder of one that's still
    there adds it again.
    """
    index = _get_index()
    try:
        bag = index.get_bag(bag_id)
        if bag is None:
            raise _no_such_bag(bag_id)
        index.remove_bag(bag_id)
    finally:
        index.close()
    return {"removed": bag["path"]}


@app.get("/api/bags/{bag_id}")
def get_bag(bag_id: int) -> dict[str, Any]:
    """Return one indexed bag's metadata + topic list. 404 if no such bag.

    Used by the Explorer and Library pages to populate the bag's
    sidebar (topics, message counts, health, tags). Cheap — reads from
    the index, doesn't open the bag file.
    """
    index = _get_index()
    try:
        bag = index.get_bag(bag_id)
        if bag is None:
            raise _no_such_bag(bag_id)
        return _for_page(index, [bag])[0]
    finally:
        index.close()


def _aggregate_checks(report: Any) -> list[dict[str, Any]]:
    """Collapse per-topic-per-check HealthResults into one row per check
    dimension. Score = worst (min) across topics so the failing dimension
    is visible, or the bag's when it failed for the whole bag (its clock was
    set, all topics were silent); issue_count = total across topics. Order is
    preserved by first appearance (matches the configured check order)."""
    from resurrector.ingest.health_check import Severity

    agg: dict[str, dict[str, Any]] = {}
    for r in report.results:
        e = agg.get(r.check_name)
        if e is None:
            e = {"check": r.check_name, "score": r.score,
                 "passed": r.passed, "issue_count": 0}
            agg[r.check_name] = e
        else:
            e["score"] = min(e["score"], r.score)
            e["passed"] = e["passed"] and r.passed
        e["issue_count"] += len(r.issues)
    for i in report.issues:
        if i.topic is None and i.severity is not Severity.INFO:
            e = agg.setdefault(i.check_name, {"check": i.check_name, "score": 100, "passed": True, "issue_count": 0})
            e["score"], e["passed"] = min(e["score"], report.score, 99), False
            e["issue_count"] += 1
    return list(agg.values())


@app.get("/api/bags/{bag_id}/health")
def get_bag_health(bag_id: int) -> dict[str, Any]:
    """Run the full health report for one bag — score, issues, recommendations.

    Streams the bag once and returns the same data the CLI's
    ``resurrector health`` would print. Backs the dashboard's Health
    page. Not cached server-side; the BagFrame in-instance cache makes
    the second call within a session free.
    """
    bag = _indexed_bag(bag_id)

    from resurrector.core.bag_frame import BagFrame
    from resurrector.ingest.health_check import Severity
    bf = BagFrame(bag["path"])
    report = bf.health_report()
    rank = list(Severity)  # mildest first
    bag_start = (bf.metadata.start_time_ns or 0) / 1e9

    def into_bag(recorded: float | None) -> float | None:
        # Six decimals: an epoch time in a float is good to about a microsecond.
        return None if recorded is None else round(recorded - bag_start, 6)

    return {
        "score": report.score,
        "issues": [
            {
                "check": i.check_name,
                "severity": i.severity.value,
                "message": i.message,
                "topic": i.topic,
                # Seconds from the bag's start, as everywhere else in the
                # dashboard, and the recorded time (epoch seconds).
                "start_sec": into_bag(i.start_time_sec),
                "end_sec": into_bag(i.end_time_sec),
                "start_time": i.start_time_sec,
                "end_time": i.end_time_sec,
                "details": i.details,
            }
            # Most severe first: the health cell shows the first few.
            for i in sorted(report.issues, key=lambda i: -rank.index(i.severity))
        ],
        "recommendations": report.recommendations,
        "topic_scores": {
            k: {"score": v.score, "issue_count": len(v.issues), "empty": v.empty}
            for k, v in report.topic_scores.items()
        },
        # Per-check breakdown: the 5 health dimensions, and what else failed.
        "checks": _aggregate_checks(report),
        # Cheap aggregate counts so the UI doesn't recompute them.
        "summary": {
            "errors": len(report.errors),
            "warnings": len(report.warnings),
            "topics_checked": len(report.topic_scores),
        },
    }


@app.get("/api/diff")
def diff_bags_api(
    bag_a_id: int = Query(description="Baseline bag id"),
    bag_b_id: int = Query(description="Candidate bag id"),
) -> dict[str, Any]:
    """Semantic diff between two indexed bags (A = baseline, B = candidate).

    Backs a future Compare-page "what changed" panel. Reads both bags to
    their end, about a second per GB; a bag with a damaged part or a missing
    file is an error that names it. Returns the same shape as ``BagDiff.to_dict()``.
    """
    index = _get_index()
    try:
        bag_a = index.get_bag(bag_a_id)
        bag_b = index.get_bag(bag_b_id)
        if bag_a is None:
            raise _no_such_bag(bag_a_id)
        if bag_b is None:
            raise _no_such_bag(bag_b_id)

        from resurrector.core.bag_diff import diff_bags
        result = diff_bags(bag_a["path"], bag_b["path"])
        return result.to_dict()
    finally:
        index.close()


@app.get("/api/bags/{bag_id}/explain")
def explain_time_range_api(
    bag_id: int,
    start_sec: float = Query(description="Window start, seconds from bag start"),
    end_sec: float = Query(description="Window end, seconds from bag start"),
    use_llm: bool | None = Query(default=None, description=(
        "Leave out to use the AI narrative when it's set up; true to be told what's missing; false for the rule-based one")),
) -> dict[str, Any]:
    """Grounded 'explain this time range' for the Scene/Plot brush selection.

    Gathers real per-topic activity + overlapping health findings for the
    window and returns a narrative grounded in that evidence (LLM when the
    [copilot] extra + ANTHROPIC_API_KEY are present, otherwise a deterministic
    rule-based summary, with ``note`` saying why if the LLM failed). The raw
    evidence is included for citation display. Not ``async``: waiting for the
    LLM must not hold up the other pages.
    A window that ends before it starts, or lies outside the bag, is a 400.
    """
    bag = _indexed_bag(bag_id)
    from resurrector.core.copilot import explain_time_range
    try:
        result = explain_time_range(
            bag["path"], start_sec, end_sec, use_llm=use_llm,
        )
    except InvalidTimeWindowError as e:
        raise HTTPException(400, str(e))
    return result.to_dict()


@app.get("/api/bags/{bag_id}/report")
def incident_report_api(
    bag_id: int,
    start_sec: float = Query(description="Window start, seconds from bag start"),
    end_sec: float = Query(description="Window end, seconds from bag start"),
    fmt: str = Query(default="html", description="html | md"),
    use_llm: bool | None = Query(default=None, description=(
        "Leave out to use the AI narrative when it's set up; true to be told what's missing; false for the rule-based one")),
) -> Any:
    """Generate a shareable incident report for the brushed window.

    Returns the self-contained report as a downloadable attachment (HTML by
    default, or Markdown). Backs the Explain panel's 'Download report' button.
    A window that ends before it starts, or lies outside the bag, is a 400.
    """
    from starlette.responses import Response
    if fmt not in ("html", "md"):
        raise HTTPException(400, "fmt must be 'html' or 'md'")
    bag = _indexed_bag(bag_id)
    from resurrector.core.report import generate_incident_report
    try:
        result = generate_incident_report(
            bag["path"], start_sec, end_sec, fmt=fmt, use_llm=use_llm,
        )
    except InvalidTimeWindowError as e:
        raise HTTPException(400, str(e))
    media = "text/html" if fmt == "html" else "text/markdown"
    window = result.sections["window"]
    fname = (f"{Path(bag['path']).stem}_incident_"
             f"{window['start_sec']:g}-{window['end_sec']:g}s.{fmt}")
    return Response(
        content=result.content,
        media_type=media,
        headers={"Content-Disposition": _attachment(fname)},
    )


def _attachment(filename: str) -> str:
    """Content-Disposition for a download. Headers are Latin-1 and quoted, so a
    bag named ``fahrt "ü".mcap`` goes in the RFC 5987 form, with an ASCII
    fallback."""
    from urllib.parse import quote
    plain = re.sub(r'[^ -~]|["\\\\]', "_", filename)
    return f"attachment; filename=\"{plain}\"; filename*=UTF-8''{quote(filename, safe='')}"


_FRAME_SUBROUTE = __import__("re").compile(r"^(?P<topic>.+)/frame/(?P<idx>\d+)$")
_THUMB_SUBROUTE = "/thumbnail"


def _topic_called(bag: dict[str, Any], name: str) -> str:
    """The topic that ``/topics/{name}`` asks for: the one with this name, else the one with a / before it."""
    return name if name.startswith("/") or any(t["name"] == name for t in bag["topics"]) else "/" + name


def _topics_asked(bag: dict[str, Any], names: str | None, exact: list[str] | None) -> list[str]:
    """Prefer repeated exact names. Accept a legacy comma list if it has only one reading."""
    if exact is not None:
        if names is not None:
            raise HTTPException(400, "Use either topic or topics, not both.")
        if not exact or not all(exact):
            raise HTTPException(400, "Give a name for each topic.")
        return exact
    if names is None:
        raise HTTPException(422, "Name at least one topic.")
    parts = names.split(",")
    known = {t["name"] for t in bag["topics"]}
    widths = {1} | {name.count(",") + 1 for name in known if "," in name}
    if len(parts) > 1 and len(widths) > 1:
        # Count ways to read each suffix, stopping at two. Greedy matching
        # could silently substitute one unselected topic for two selected ones.
        ways = [0] * len(parts) + [1]
        after = [0] * len(parts)
        for i in reversed(range(len(parts))):
            for width in widths:
                end = i + width
                if end > len(parts) or not ways[end]:
                    continue
                name = ",".join(parts[i:end]).strip()
                if name in known or not name:  # legacy lists skip empty entries
                    after[i] = end
                    ways[i] += ways[end]
                    if ways[i] > 1:
                        break
        if ways[0] > 1:
            raise HTTPException(400, "Ambiguous topic list. Repeat the topic parameter for each exact name.")
        if ways[0]:
            found = []
            i = 0
            while i < len(parts):
                if name := ",".join(parts[i:after[i]]).strip():
                    found.append(name)
                i = after[i]
            if found:
                return found
    found = [part.strip() for part in parts if part.strip()]
    if not found:
        raise HTTPException(400, "Name at least one topic, separated by commas.")
    return found


@app.get("/api/bags/{bag_id}/topics/{topic_name:path}")
def get_topic_data(
    request: Request,
    bag_id: int,
    topic_name: str,
    start_sec: float | None = None,
    end_sec: float | None = None,
    limit: int = Query(default=1000, ge=0, le=10000),
    offset: int = Query(default=0, ge=0),
    max_points: int | None = Query(
        default=None, ge=3, le=10000,
        description="If set, return the whole window as at most this many "
                    "points for plotting: each time bucket's lowest and "
                    "highest value. Overrides pagination.",
    ),
    layout: str = Query(
        default="rows", pattern="^(rows|series)$",
        description="rows: a table, one dict per row. series: one line per "
                    "numeric column, each with its own times in seconds from "
                    "the bag's start; for plotting.",
    ),
    width: int | None = Query(default=None, ge=1, le=_MAX_IMAGE_SIDE, description="Image resize width (sub-routes only)"),
) -> Any:
    """Get topic data as JSON.

    ``start_sec`` / ``end_sec`` are seconds from the bag's start; either can
    be left out. ``total`` counts the messages in that window.

    Three modes:
      1. Paginated (default): returns up to ``limit`` raw rows starting
         at ``offset``, and each one's ``t_sec``. For table views.
      2. ``max_points`` set: at most that many rows across the window: the
         messages as recorded when they fit, else each time bucket's lowest
         and highest values. Cached in memory keyed on (bag, topic, window,
         max_points, bag mtime) so panning the plot hits RAM.
      3. ``layout=series``: what the dashboard's plots draw. ``series`` has,
         per numeric column, ``t`` (seconds from the bag's start) and ``v``
         (``null`` where there's no value). Every point is a recorded value
         at the time it was recorded, except for one ``null`` in the middle
         of each silence, where a line should break. ``downsampled`` says whether points
         were left out, ``first_sec`` and ``last_sec`` when the topic runs,
         and ``left_out`` which message fields have no column (a laser
         scan's ranges), and ``text`` those that hold text. ``reach_sec`` is how far from
         a message its value still holds, as in ``/value``. ``damaged`` lists the parts of the window that can't
         be read, ``{"start_sec", "end_sec"}`` each: the lines break there, and
         the counts leave them out. ``max_points`` defaults to 1000, for each
         part between two damaged ones.

    With rows, ``exact`` has the integer columns a JavaScript number can't
    hold, as text.

    The leading / of a topic can be left out, unless the bag has a topic
    without one too. The ``{topic_name:path}`` wildcard is greedy, so it also matches
    sub-routes like ``.../frame/N`` and ``.../thumbnail``. We dispatch
    those inline here so FastAPI doesn't need two separate handlers to
    disambiguate. A topic of the bag that is called ``/camera/thumbnail``
    itself comes first.
    """
    bag = _indexed_bag(bag_id)
    asked, topic_name = topic_name, _topic_called(bag, topic_name)
    if all(t["name"] != topic_name for t in bag["topics"]):
        if m := _FRAME_SUBROUTE.match(asked):
            only_these(request, "width")
            return get_frame_image(
                bag_id=bag_id,
                topic_name=m.group("topic"),
                frame_index=int(m.group("idx")),
                width=width,
            )
        if asked.endswith(_THUMB_SUBROUTE):
            only_these(request)
            return get_topic_thumbnail(
                bag_id=bag_id,
                topic_name=asked.removesuffix(_THUMB_SUBROUTE),
            )
    only_these(request, "start_sec", "end_sec", "limit", "offset", "max_points", "layout")

    from resurrector.dashboard.cache import (
        file_version, get_topic_cache, set_topic_cache, topic_cache_key,
    )

    file = file_version(bag["path"])  # before the read: a file replaced during it counts as another

    from resurrector.core.bag_frame import BagFrame

    if layout == "series" and max_points is None:
        max_points = 1000
    # Downsampled path: consult cache first.
    if max_points is not None:
        cache_key = topic_cache_key(
            bag_id, topic_name, start_sec, end_sec, max_points, bag["path"], layout,
        )
        cached = get_topic_cache(cache_key)
        if cached is not None:
            # As a response: a plot is long lists of numbers, which
            # FastAPI's encoder would walk one by one.
            return JSONResponse(cached) if layout == "series" else cached

    bf = BagFrame(bag["path"])
    bag_range = {
        "bag_start_ns": int(bf.metadata.start_time_ns or 0),
        "bag_end_ns": int(bf.metadata.end_time_ns or 0),
    }
    if layout == "series":
        from resurrector.core.streaming import series_of_view

        def read(start: float | None, end: float | None) -> tuple[int, dict, dict, list[str], Any]:
            view = _topic_view(bf, topic_name, start, end)
            with _core_notes() as said:
                lines = series_json(
                    series_of_view(view, max_points=max_points, **bag_range), bag_range["bag_start_ns"])
            left_out = view.left_out_fields()  # after the read that finds them
            return view.message_count, lines, left_out, _text_fields(view, scan=bool(said.failures)), said

        parts, damaged = _around_damage(read, start_sec, end_sec)
        whole, *others = [said for *_, said in parts]
        response = {
            "topic": topic_name,
            "total": sum(n for n, *_ in parts),
            "downsampled": any(n > max_points for n, *_ in parts),
            "max_points": max_points,
            **_topic_extent(bf, topic_name),
            "reach_sec": _reach_ns(bf[topic_name]) / 1e9,
            "series": joined_series([lines for _, lines, *_ in parts]),
            "left_out": {name: holds for _, _, fields, *_ in parts for name, holds in fields.items()},
            "text": next((text for *_, text, _ in parts if text), []),
            "damaged": damaged,
            "file": file,
        }
        response["notes"] = whole.and_of(others).notes(response)
        set_topic_cache(cache_key, response)
        return JSONResponse(response)

    view = _topic_view(bf, topic_name, start_sec, end_sec)
    # message_count counts headers at most (for a window), instead of
    # materializing the topic just to count rows. This is the
    # streaming hot path — never call view.to_polars() here.
    total = view.message_count
    if max_points is not None and total > max_points:
        # Stream-aggregate to ~max_points via bucketed min/max. Memory
        # bounded by num_buckets, NOT by topic size. Replaces the
        # v0.3.x `view.to_polars(); downsample_dataframe(...)` path.
        from resurrector.core.streaming import (
            stream_bucketed_minmax_from_view,
        )
        with _core_notes() as said:
            df = stream_bucketed_minmax_from_view(
                view, max_points=max_points, **bag_range,
            )
        response = {
            "topic": topic_name,
            "total": total,
            "downsampled": True,
            "max_points": max_points,
            "columns": df.columns,
            "data": df.to_dicts(),
            "exact": exact_integers(df),
            "notes": said.notes({}),
        }
        set_topic_cache(cache_key, response)
        return response
    else:
        # Paginated mode: never more than the page in memory. A plot whose
        # messages all fit in max_points is one page.
        if max_points is not None:
            offset, limit = 0, max_points
        with _core_notes() as said:
            df = view._page(offset, limit)  # noqa: SLF001
        # The same columns on every page, also on one where nothing decodes.
        columns = {**_first_columns(view, scan=bool(said.failures)), **df.schema}
        df = pl.DataFrame([df[c] if c in df.columns else pl.Series(c, [None] * df.height, kind)
                           for c, kind in columns.items()])
        return {
            "topic": topic_name,
            "total": total,
            "offset": offset,
            "limit": limit,
            "downsampled": False,
            "columns": df.columns,
            "data": df.to_dicts(),
            "exact": exact_integers(df),
            "t_sec": bag_seconds(df["timestamp_ns"], bag_range["bag_start_ns"]).tolist(),
            "notes": said.notes({}),
        }


# A plot around more damaged parts than this says so instead of drawing.
_MAX_DAMAGED_PARTS = 50


def _around_damage(
    read, start_sec: float | None, end_sec: float | None,
) -> tuple[list[Any], list[dict[str, float]]]:
    """``read(start, end)`` of the window, or of each part of it between the
    damaged ones, with where those are. The read's own error when no part of
    the window reads."""
    todo, parts, damaged = [(start_sec, end_sec)], [], []
    while todo:
        start, end = todo.pop()
        try:
            parts.append(read(start, end))
        except DamagedBagError as e:
            before = start is None and e.start_sec > 0 or start is not None and start < e.start_sec
            after = end is None or e.end_sec < end
            if len(damaged) == _MAX_DAMAGED_PARTS or not (before or after or parts):
                raise
            damaged.append({"start_sec": e.start_sec, "end_sec": e.end_sec})
            if after:
                todo.append((e.end_sec, end))
            if before:
                todo.append((start, e.start_sec))
    return parts, damaged


def _first_columns(view, scan: bool = True) -> dict[str, pl.DataType]:
    """The columns of the topic's first message, or with ``scan`` of its
    first that decodes: ``timestamp_ns`` alone when none does."""
    from resurrector.core.streaming import quietly

    schema: dict[str, pl.DataType] = {"timestamp_ns": pl.Int64}
    try:
        for rows in (1, 1000) if scan else (1,):
            for chunk in quietly(view.iter_chunks(chunk_size=rows)):
                schema = dict(chunk.schema)
                if len(schema) > 1 or rows == 1:
                    break
            if len(schema) > 1:
                break
    except (DecodeFailedError, DamagedBagError):
        pass  # what was read already said so
    return schema


def _text_fields(view, scan: bool) -> list[str]:
    """The topic's fields that hold text. Not the frame names, which nearly
    every topic has."""
    return [name for name, kind in _first_columns(view, scan).items()
            if kind == pl.String and not name.endswith("frame_id")]


def _topic_view(bf, topic: str, start_sec: float | None = None, end_sec: float | None = None):
    """The topic, or a time window of it; 404 and 400 where that can't be."""
    try:
        if start_sec is None and end_sec is None:
            return bf[topic]
        return bf.time_slice(start_sec, end_sec)[topic]
    except KeyError:
        raise HTTPException(404, f"Topic '{topic}' not found")
    except ValueError as e:  # a window that ends before it starts
        raise HTTPException(400, str(e))


def _topic_extent(bf, topic: str) -> dict[str, float | None]:
    """When the topic's first and last messages were recorded, in seconds from
    the bag's start. None where the bag's summary doesn't say."""
    info = next(t for t in bf.topics if t.name == topic)
    start = bf.metadata.start_time_ns
    return {
        "first_sec": None if info.first_time_ns is None else bag_seconds(info.first_time_ns, start),
        "last_sec": None if info.last_time_ns is None else bag_seconds(info.last_time_ns, start),
    }


def _reach_ns(view) -> int:
    """How far from a message its value still holds: half the longest silence
    a line is drawn across. Every time on an unbroken line then has a value,
    and the middle of a silence has none."""
    from resurrector.core.streaming import silence_ns

    return math.ceil((silence_ns(view) or 0) / 2)


@app.get("/api/bags/{bag_id}/value")
def get_value_at(
    bag_id: int,
    topic: str = Query(description="Topic name"),
    t_sec: float = Query(description="Seconds from the bag's start", allow_inf_nan=False),
) -> dict[str, Any]:
    """What a topic recorded at one time: its message nearest to ``t_sec``.

    ``t_sec`` in the answer is that message's own time, and ``values`` its
    numbers by column (booleans as 0 and 1, ``null`` for NaN). Where the topic
    was silent they are ``null`` and empty: the nearest message is further
    away than half the longest silence a plot draws a line across.

    For the plot of a long topic, which has only its lows and highs to show
    at a time in between. Reads the messages around ``t_sec``, not the topic.
    ``file`` is the plot's own when both were read from the same file; another
    one means the bag was replaced since.
    """
    from resurrector.core.bag_frame import BagFrame, TopicView
    from resurrector.core.streaming import stream_series
    from resurrector.dashboard.cache import file_version

    bag = _indexed_bag(bag_id)
    bf = BagFrame(bag["path"])
    view = _topic_view(bf, topic)
    start_ns, reach = int(bf.metadata.start_time_ns or 0), _reach_ns(view)
    # Cut to just outside the bag, where nothing is found: a time has to fit an int64.
    at = start_ns + round(min(max(t_sec, -1.0), bf.metadata.duration_sec + 1.0) * 1e9)

    def nearest(times: Iterator[int]) -> int | None:
        return min(times, key=lambda ts: (abs(ts - at), -ts), default=None)

    def read(start: float, end: float) -> int | None:
        window = start_ns + round(start * 1e9), start_ns + round(end * 1e9)
        return nearest(ts for _, ts, _ in bf._parser.iter_sizes([topic], *window))  # noqa: SLF001

    try:
        parts, _ = _around_damage(read, (at - reach - start_ns) / 1e9, (at + reach + 1 - start_ns) / 1e9)
    except DamagedBagError:
        parts = []
    ts = nearest(t for t in parts if t is not None)
    if ts is None:
        return {"topic": topic, "t_sec": None, "values": {}, "file": file_version(bag["path"])}
    message = TopicView(bf.path, topic, view._topic_info, ts, ts + 1)  # noqa: SLF001
    try:
        lines = stream_series(message.iter_chunks(), max_points=1, time_range=(ts, ts), message_count=1)
    except DecodeFailedError:  # one bad message; the plot has a gap there
        lines = {}
    return {
        "topic": topic,
        "t_sec": bag_seconds(ts, start_ns),
        "values": {col: json_floats(v[-1:])[0] for col, (_, v) in lines.items()},
        "file": file_version(bag["path"]),
    }


@app.get("/api/bags/{bag_id}/stats")
def get_topic_stats(
    bag_id: int,
    topic: str = Query(description="Topic name"),
    start_sec: float | None = Query(default=None, description="Window start, seconds from bag start"),
    end_sec: float | None = Query(default=None, description="Window end, seconds from bag start"),
) -> dict[str, Any]:
    """Count, min, mean, max and sigma of every numeric column, over every message.

    One pass over the window with bounded memory; never computed from plot
    points. Per field: ``count`` finite values, ``missing`` messages without
    one (absent or NaN), ``infinite`` values, which the statistics leave
    out, and ``min`` / ``mean`` / ``max`` / ``std`` (population sigma),
    ``null`` when nothing was counted. ``exact`` has a ``min`` or ``max``
    too long for a JavaScript number, as text. Cached until the bag file changes.

    Not ``async``: a pass over a long topic runs in a worker thread, so
    other requests don't wait for it.
    """
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.streaming import stream_field_stats
    from resurrector.dashboard.cache import (
        get_topic_cache, set_topic_cache, topic_cache_key,
    )

    bag = _indexed_bag(bag_id)
    cache_key = topic_cache_key(bag_id, topic, start_sec, end_sec, 0, bag["path"], "stats")
    cached = get_topic_cache(cache_key)
    if cached is not None:
        return cached

    bf = BagFrame(bag["path"])
    view = _topic_view(bf, topic, start_sec, end_sec)
    with _core_notes() as said:
        messages, stats = stream_field_stats(view.iter_chunks())
    response = {
        "topic": topic,
        "messages": messages,
        **_topic_extent(bf, topic),
        "left_out": view.left_out_fields(),
        "fields": [
            {
                "name": name,
                "count": s.count,
                "missing": messages - s.count - s.infinite,
                "infinite": s.infinite,
                "min": s.min if s.count else None,
                "mean": s.mean if s.count else None,
                "max": s.max if s.count else None,
                "std": s.std if s.count else None,
                # What JSON.parse would round, as text.
                "exact": {end: str(v) for end, v in (("min", s.min), ("max", s.max))
                          if isinstance(v, int) and abs(v) > JS_SAFE_INTEGER},
            }
            for name, s in stats.items()
        ],
        "notes": said.notes({}),
    }
    set_topic_cache(cache_key, response)
    return response


@app.get("/api/bags/{bag_id}/sync")
def get_synced_data(
    request: Request,
    bag_id: int,
    topics: str | None = Query(default=None, description="Comma-separated topic names"),
    topic: list[str] | None = Query(default=None, description="An exact topic name. Repeat for more topics."),
    method: str = Query(default="nearest"),
    tolerance_ms: str | None = Query(default=None, description='Milliseconds, or "no limit"'),
    limit: int = Query(default=1000, ge=1, le=10000),
    around_sec: float | None = Query(default=None, allow_inf_nan=False),
    anchor: str | None = Query(default=None, description="Selected topic whose messages define the rows"),
) -> dict[str, Any]:
    """Time-align multiple topics and return up to ``limit`` synced rows.

    Wraps :meth:`BagFrame.sync` over the given topics.
    Backs the Sync tab on the Explorer page. ``method`` is one of
    ``nearest`` / ``interpolate`` / ``sample_and_hold``; ``tolerance_ms``
    is the largest time difference that counts as a match, in milliseconds or
    ``no limit`` (left out: 50 for ``nearest``, no limit for the other two). Returns ``total`` (full sync
    size) + the first ``limit`` rows for inspection, or with ``around_sec``
    (seconds from the bag's start) the ``limit`` rows around that time;
    ``first_row`` is the place of the first one, from 0. ``t_sec`` has each
    row's time in seconds from the bag's start, ``anchor`` and ``tolerance_ms``
    what the sync used, also when they were left out, and ``exact`` the integer
    columns too long for a JavaScript number (nanosecond timestamps), as
    text. ``notes`` says which rows show a topic's first or last value from
    outside the time it was recorded, which topics have no messages, and
    where the table rounds a topic's numbers. ``left_out`` names each topic's
    message fields that have no column, and what they hold. An unknown method
    or negative tolerance is a 400, an unknown topic a 404. Each message
    on ``anchor`` supplies one row. It must be one of the selected topics
    (400 otherwise) and defaults to the topic with the most messages.

    The first request for a table syncs the topics, and stops if the page
    closes the connection. Later ones, for other rows of the same table, read
    them from the file it left.
    """
    bag = _indexed_bag(bag_id)

    from resurrector.core.sync import check_method, effective_tolerance_ms, tolerance_used, views_of

    topic_list = _topics_asked(bag, topics, topic)
    try:
        check_method(method)
        most_ms = effective_tolerance_ms(method, tolerance_ms)
    except ValueError as e:
        raise HTTPException(400, str(e)) from None
    if anchor is not None and anchor not in topic_list:
        raise HTTPException(400, not_synced(anchor, topic_list))

    from resurrector.dashboard.synced_table import SyncedTable, WatchedBag, sync_to_file, synced_tables, table_key

    bf = WatchedBag(bag["path"], request)

    def page(table: SyncedTable) -> dict[str, Any]:
        first_row = 0
        if around_sec is not None:
            into_bag = min(max(around_sec, 0.0), bf.metadata.duration_sec)
            row = table.row_at(bf.metadata.start_time_ns + round(into_bag * 1e9))
            first_row = max(0, min(row - limit // 2, table.total - limit))
        rows = table.rows(first_row, limit)
        return {
            "topics": topic_list,
            "method": method,
            "total": table.total,
            "first_row": first_row,
            "columns": rows.columns,
            "data": rows.to_dicts(),
            "t_sec": bag_seconds(rows["timestamp_ns"], bf.metadata.start_time_ns).tolist(),
            "exact": exact_integers(rows),
            **table.about,
        }

    key = table_key(bag["path"], topic_list, method, most_ms, anchor)
    if key is not None and (kept := synced_tables.get(key)) is not None:
        return page(kept)
    used: list[str] = []
    try:
        with _core_notes() as said:
            table = sync_to_file(
                views_of(bf, topic_list), method=method, tolerance_ms=most_ms, anchor=anchor, on_anchor=used.append)
    except (UndecodableTopicError, UnreadableBagError):
        raise  # their own handlers name the topics, or the bag and what's wrong with it
    except KeyError as e:
        raise HTTPException(404, str(e.args[0]))
    except ValueError as e:
        raise HTTPException(400, str(e))

    left_out = {t: fields for t in dict.fromkeys(topic_list) if (fields := bf[t].left_out_fields())}
    table.about = {
        "anchor": used[0] if used else anchor,
        "tolerance_ms": tolerance_used(method, most_ms),
        # The core logs what it left out once per process: that's no answer to the second request.
        "notes": said.notes({}),
        "left_out": left_out,
    }
    if table.stored and key is not None:
        synced_tables.set(key, table)
    return page(table)


# The capability (GET /api/system/capabilities) behind each extra an export
# format needs.
_EXTRA_CAPABILITY = {"lerobot": "lerobot", "all-exports": "all_exports"}


@app.get("/api/export-presets")
async def list_export_presets() -> list[dict[str, Any]]:
    """Return the registered export presets for the dashboard's preset picker.

    Each entry has the same shape as ``ExportPreset`` plus ``available``
    (the preset's format can run on this install) and
    ``unavailable_reason`` (``None``, or why not). Availability is per
    format, not per extra: ``[all-exports]`` installs zarr everywhere but
    tensorflow only where it ships wheels, so ``multimodal`` (Zarr) can be
    available while ``rlds`` is not. The check is presence-only, so this
    never imports tensorflow or LeRobot (torch).

    ``install_fixes`` is True when the preset is unavailable and running
    the ``install_command`` that ``GET /api/system/capabilities`` gives the
    capability gating it (``all_exports`` for ``[all-exports]``) is the
    whole fix; the dialogs offer that command only then. It is False for
    an available preset, when a step must come first ("Use Python 3.12+,
    then: ...", or pipx's ``reinstall --python``), and when the command
    keeps a Python the extra can't work on. Which installs that is
    depends on the command: LeRobot's names Python 3.12 itself for a uv
    tool, uvx, ``uv run --with``, ``pipx run`` and the desktop app, so
    below 3.12 it is still the whole fix there. The ``[all-exports]``
    one names a Python with tensorflow wheels only for the desktop app;
    elsewhere, where tensorflow has no wheel, it installs Zarr only and
    RLDS stays unavailable. This agrees with the reason-text rule the
    dialogs used before the field existed (``installWontFix`` in
    ``src/exportOptions.ts``, still their fallback).

    Used by ExportDialog to populate the preset dropdown and disable
    presets whose dependencies are missing on this install.
    """
    from resurrector.core.export import dependency_error, list_presets

    out: list[dict[str, Any]] = []
    for p in list_presets():
        error = dependency_error(p.format)
        install_fixes = (
            error is not None
            # Set when the fix starts with switching Python or platform.
            and not error.python_where
            # The reason's command can switch Python where the capability's
            # doesn't (a uv tool's RLDS fix on Python 3.14); then the
            # capability's command, the one the dialogs offer, doesn't fix it.
            and any(_capability_install_command(x) == error.install_command
                    for x in p.extras_required if x in _EXTRA_CAPABILITY)
        )
        out.append({
            "name": p.name,
            "format": p.format,
            "sync": p.sync,
            "sync_method": p.sync_method,
            "downsample_hz": p.downsample_hz,
            "topic_filter": p.topic_filter,
            "description": p.description,
            "extras_required": list(p.extras_required),
            "available": error is None,
            "unavailable_reason": None if error is None else str(error),
            "install_fixes": install_fixes,
        })
    return out


def _capability_install_command(extra: str) -> str:
    """The ``install_command`` of the capability behind ``extra`` (a key of
    ``_EXTRA_CAPABILITY``), built the way
    :func:`resurrector.core.capabilities.get_capabilities` builds it. Not
    that function itself: its vision check imports torch, seconds on the
    first call, and the preset list must stay cheap."""
    if extra == "lerobot":
        from resurrector.core.lerobot_export import missing_lerobot_error
        return missing_lerobot_error().install_command
    return invocation.extra_install(extra).command


def _export_error_detail(exc: ExportError, message: str | None = None) -> dict[str, Any]:
    """The 422 ``detail`` for an :class:`ExportError`. ``message``
    defaults to the exception's own text."""
    return {
        "kind": "export_column_failures",
        "message": str(exc) if message is None else message,
        "output": str(exc.output),
        "failures": [
            {"column": f.column, "error_type": f.error_type, "message": f.message}
            for f in exc.failures
        ],
    }


def _capability_unavailable(e: ImportError) -> HTTPException:
    """A missing optional extra as a structured 503 whose message names the
    install command, instead of a bare 500. Every export route uses it.

    ``capability``, ``install_command``, ``install_note`` and
    ``description`` are added only when the error is about a known
    capability: LeRobot, or Zarr / tensorflow from ``[all-exports]``.
    OpenCV for MP4 (``[vision-lite]``) isn't one, so that 503 carries the
    message alone rather than the wrong extra.

    A :class:`MissingExtraError` names its extra; only that decides. Its
    message can't: the install command in it restates the extras this
    install already has (a uv tool with ``[lerobot]`` gets
    ``[lerobot,vision-lite]`` for OpenCV). A plain ImportError is matched
    by its text.
    """
    from resurrector.core.capabilities import get_capabilities
    message = str(e)
    extra = getattr(e, "extra", None)
    if extra is not None:
        cap_name = _EXTRA_CAPABILITY.get(extra)
    elif "lerobot" in message:
        cap_name = "lerobot"
    elif any(k in message for k in ("all-exports", "zarr", "tensorflow")):
        cap_name = "all_exports"
    else:
        cap_name = None
    detail = {"kind": "capability_unavailable", "message": message}
    if cap_name:
        cap = get_capabilities()[cap_name]
        detail.update(
            capability=cap_name,
            install_command=cap.install_command,
            install_note=cap.install_note,
            description=cap.description,
        )
    return HTTPException(status_code=503, detail=detail)


def _frame_shape_message(e: LeRobotFrameShapeError) -> str:
    """``e``'s message with its ``demo`` command naming this install
    (``_cli_command``), not a bare ``resurrector``."""
    return str(e.for_program(_cli_command(), quote=_shell_arg))


@app.exception_handler(ExportError)
async def _export_error_handler(request: Request, exc: ExportError) -> JSONResponse:
    """The chosen format couldn't store some columns: 422 with the
    reasons, not a bare 500.

    Bag export and trim raise it; dataset-version export adds a hint of
    its own (see ``export_dataset_version_api``). The dashboard's
    ApiError shows ``detail.message`` (the exception's own message: each
    column with its reason, which of them are or aren't in the file, and
    what to do); ``output`` and ``failures`` are for API callers.
    """
    return JSONResponse(status_code=422, content={"detail": _export_error_detail(exc)})


@app.exception_handler(ResurrectorError)
async def _core_error_handler(request: Request, exc: ResurrectorError) -> JSONResponse:
    """What the core refuses or can't read, and says in words: a damaged or
    missing recording, one that needs a converter this machine doesn't have, a
    topic too long for a format or that changes its type. A page got "Something
    went wrong in the dashboard" for each kind no route had thought of."""
    if isinstance(exc, OSError):
        return await _file_problem_handler(request, exc)
    if isinstance(exc, ImportError):
        missing = _capability_unavailable(exc)
        return JSONResponse(status_code=missing.status_code, content={"detail": missing.detail})
    status = 413 if isinstance(exc, LargeTopicError) else 503 if isinstance(exc, DecodersStillLoadingError) else 422
    return JSONResponse(status_code=status, content={"detail": _bag_error_text(exc)})


def _bag_error_text(exc: Exception) -> str:
    """What's wrong with a bag, with the way out a page has: the exception's
    own names flags and Python calls."""
    if isinstance(exc, UnreadableBagError) and exc.also:
        return " ".join(map(_one_bag_error, (exc, *exc.also)))
    return _one_bag_error(exc) if isinstance(exc, DamagedBagError) else str(exc)


def _one_bag_error(exc: UnreadableBagError) -> str:
    if not isinstance(exc, DamagedBagError) or exc.anywhere:  # neither names flags or Python calls
        return exc.message
    return (
        f"Can't read {exc.path}: {exc.what} {COPY_AGAIN}"
        + (" To save the rest as a bag of its own, plot a topic in the Explorer and use Trim manually."
           if exc.before or exc.after else "")
    )


def _undecodable_detail(topics: list, anchor: str | None = None) -> dict[str, Any]:
    """The ``detail`` of a 422 for topics the dashboard can't decode, or for
    the ``anchor`` of a sync when that is the topic."""
    n = len(topics)
    listed = "; ".join(f"{t.topic} ({t.message_type}: {t.reason})" for t in topics)
    it = "it" if n == 1 else "them"
    damaged = any(t.damaged for t in topics)
    ways_out = [
        *([COPY_AGAIN[:-1]] if damaged else []),
        *(["Load a folder of .msg definitions in the notice at the top of the bag's notebook"]
          if any(t.loadable for t in topics) else []),
    ]
    last = "choose another anchor" if anchor is not None else f"leave {it} out{'' if damaged else f'; health still covers {it}'}"
    way_out = f"{'. '.join(ways_out)}, or {last}." if ways_out else f"No definitions can help with that: {last}."
    return {
        "code": "undecodable_topics",
        "message": (
            f"{n} topic{'' if n == 1 else 's'} use{'s' if n == 1 else ''} a message type "
            f"Resurrector can't decode, so {'its' if n == 1 else 'their'} fields can't be "
            f"read: {listed}. {way_out}"
        ) if anchor is None else f"{anchor_problem(topics[0])} {way_out}",
        "topics": [
            {"topic": t.topic, "message_type": t.message_type, "reason": t.reason,
             "loadable": t.loadable, "damaged": t.damaged}
            for t in topics
        ],
    }


@app.exception_handler(UndecodableTopicError)
async def _undecodable_handler(request: Request, exc: UndecodableTopicError) -> JSONResponse:
    """A plot, sync, query, export or comparison asked for topics whose
    message type has no decoder: 422 naming each with the reason, and
    ``topics`` for the notebook's decoder notice."""
    return JSONResponse(status_code=422, content={"detail": _undecodable_detail(exc.topics, exc.anchor)})


@app.get("/api/bags/{bag_id}/decoders")
def bag_decoders(bag_id: int) -> dict[str, Any]:
    """Which of a bag's topics can't be decoded, and the decoder paths loaded.

    Opens the bag's summary (cheap, no messages). ``undecodable`` lists
    each topic with its type and the reason; the notebook shows them in a
    notice with a field for a folder of ``.msg`` definitions
    (``POST /api/decoders``). ``loaded_paths`` are the paths loaded in this
    dashboard process (``--decoders``, ``RESURRECTOR_DECODERS``, or the
    notice).
    """
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.exceptions import bag_problem
    from resurrector.ingest.custom_decoders import loaded_paths

    bag = _indexed_bag(bag_id)
    try:
        bf = BagFrame(bag["path"])
        found = bf.undecodable_topics()
    except (NotImplementedError, ValueError) as e:
        # A .db3 without `ros2` to convert it, or a file cut off mid-write.
        raise HTTPException(422, f"Can't read {bag['path']}: {bag_problem(e)}")
    return {
        "undecodable": _undecodable_detail(found)["topics"],
        "loaded_paths": [str(p) for p in loaded_paths()],
    }


@app.post("/api/decoders")
def load_decoders_api(payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """Load message definitions from a folder of ``.msg`` files on this machine.

    Body: ``{"path": "~/ros2_ws/src"}``. The path must be inside the
    allowed roots (``RESURRECTOR_ALLOWED_ROOTS``) or ``/opt/ros``. The folder is searched
    for ``<package>/msg/<Type>.msg``; the definitions apply to every bag
    this dashboard opens until it stops.

    Python decoder files are refused (400): loading one runs it, and this
    endpoint is reachable by any web page the user has open, so only
    ``resurrector dashboard --decoders`` or ``RESURRECTOR_DECODERS`` load
    them. 404 when the path doesn't exist; 400 when it holds no ``.msg``
    files.
    """
    from resurrector.ingest.custom_decoders import load_decoders, loaded_paths

    raw = text_field(fields(payload, "path"), "path").strip()
    if not raw:
        raise HTTPException(400, "'path' is required: a folder of .msg files")
    target = _validate_path(raw, validate_definitions_path)
    if target.suffix == ".py":
        raise HTTPException(
            400,
            "The dashboard loads .msg folders only. To use a Python decoder, start "
            f"it with `{_cli_command('dashboard', '--decoders', str(target))}` or set "
            "RESURRECTOR_DECODERS.",
        )
    try:
        types = load_decoders(target)
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    except ValueError as e:
        raise HTTPException(400, str(e))
    return {
        "path": str(target),
        "message_types": types,
        "loaded_paths": [str(p) for p in loaded_paths()],
    }


@app.post("/api/bags/{bag_id}/export")
def export_bag(
    bag_id: int,
    topics: str | None = Query(default=None, description="Comma-separated topics"),
    topic: list[str] | None = Query(default=None, description="An exact topic name. Repeat for more topics."),
    format: str | None = Query(default=None, description="Output format; overrides preset"),
    sync: bool | None = Query(default=None, description="Time-align before export; overrides preset"),
    sync_method: str | None = Query(
        default=None, description="nearest, interpolate or sample_and_hold, with sync; overrides preset"),
    sync_tolerance_ms: str | None = Query(
        default=None, description="With sync, the largest time difference that counts as a match, in milliseconds or "
                                  "'no limit' (left out: 50 for nearest, no limit for the other two)"),
    sync_anchor: str | None = Query(
        default=None, description="With sync, the exported topic whose messages define the rows "
                                  "(left out: the one with the most messages)"),
    output_dir: str = Query(default="./export", description="Output directory"),
    preset: str | None = Query(default=None, description="Named export preset (lerobot, rlds, etc.)"),
    downsample_hz: float | None = Query(default=None, description="Downsample rate; overrides preset"),
    skip_undecodable: bool = Query(
        default=False,
        description="Leave out topics whose message type can't be decoded instead of answering 422",
    ),
    overwrite: bool = Query(
        default=False,
        description="Replace another bag's export or files that no export wrote, and remove files an earlier "
                    "one left there that this one doesn't write, instead of answering 409 (kind output_in_use)",
    ),
) -> dict[str, Any]:
    """Run a synchronous bag export. Returns the output path on completion,
    with ``skipped_topics`` (nothing to write, with the reason), ``fields_left_out``
    (pixels, points and long arrays, which a table doesn't hold), ``replaced``
    (an earlier export there is gone), ``sync`` (the method, tolerance and
    anchor of a synced table, also those that were picked) and ``notes``
    (anything else to know, such as numbers that were rounded).

    The dashboard's ExportDialog hits this. Writes the chosen format
    (parquet / hdf5 / csv / numpy / zarr / lerobot / rlds); chunk-streaming
    formats stay bounded by chunk size, while lerobot holds one episode's
    frame grid and ignores ``sync``. ``sync_method``, ``sync_tolerance_ms`` and
    ``sync_anchor`` are those of :meth:`BagFrame.sync`, as
    ``GET /api/bags/{bag_id}/sync`` takes them: a negative tolerance, an
    unknown method, or an anchor that isn't exported or has no messages is a
    400. Returns 503 (``capability_unavailable``) when an export's extra is
    missing, 413 for a topic with more messages than the format takes, 409
    when the folder holds files this export may not replace or would mix with (see
    ``resurrector.core.output_folder``), and 422 (``export_column_failures``, see
    ``_export_error_handler``) when the chosen format can't store some
    columns. ``output_dir`` is validated against
    ``RESURRECTOR_ALLOWED_ROOTS`` to prevent writing outside trusted
    locations.

    Pass ``preset`` to use a named bundle (LeRobot, RLDS, etc.); any
    other query params override the preset's values. See
    ``GET /api/export-presets`` for the available preset list.

    No async / job system: large exports block the request. A user
    cancel hangs up the connection but the server continues writing.
    """
    output = _output_folder(output_dir)
    bag = _indexed_bag(bag_id)

    from resurrector.core.bag_frame import BagFrame
    bf = BagFrame(bag["path"])
    topic_list = None if topics is None and topic is None else _topics_asked(bag, topics, topic)
    try:
        with _core_notes() as said:
            output_path = bf.export(
                topics=topic_list,
                format=format,
                output=str(output),
                sync=sync,
                sync_method=sync_method,
                sync_tolerance_ms=sync_tolerance_ms,
                sync_anchor=sync_anchor,
                downsample_hz=downsample_hz,
                preset=preset,
                skip_undecodable=skip_undecodable,
                overwrite=overwrite,
            )
    except UndecodableTopicError:
        raise  # 422, see _undecodable_handler
    except LeRobotFrameShapeError as e:
        raise HTTPException(400, _frame_shape_message(e))
    except ValueError as e:
        # Unknown preset, etc. — surface as 400 not 500.
        raise HTTPException(400, str(e))
    except OSError as e:
        raise _export_problem(e, output, bag["path"])
    except ImportError as e:
        raise _capability_unavailable(e)
    left = _export_leftovers(output_path, {t: bf[t] for t in bf.topic_names})
    return {"status": "completed", "output_path": str(output_path), **left, "notes": said.notes(left)}


@app.get("/api/search")
def search_bags(q: str = Query(description="Search query")) -> list[dict[str, Any]]:
    """Filter the index with the search DSL — ``topic:``, ``health:>N``, etc.

    Same query syntax as the Python ``resurrector.search()`` API:
    space-separated terms, ANDed together. Supported terms include
    ``topic:/imu/data``, ``health:>=80``, ``tag:robot:digit``,
    ``after:2026-04-01``, free text against the file path.

    Returns a list of bag records, as ``GET /api/bags``. 400 when a term
    can't be read.
    """
    index = _get_index()
    try:
        return _for_page(index, _search_or_400(index, q))
    finally:
        index.close()


@app.post("/api/scan")
def trigger_scan(
    path: str = Query(description="Directory path to scan"),
    stream: bool = Query(default=False, description="Stream progress via SSE"),
) -> Any:
    """Scan a directory for bag files and index them. Synchronous unless ``stream=true``.

    With ``stream=false`` (default), runs the full scan and returns a
    summary on completion. With ``stream=true``, returns a Server-Sent
    Events stream where each event is a per-bag progress record — used
    by the dashboard's "Scan folder" button to render a live progress
    bar.

    ``path`` is validated against ``RESURRECTOR_ALLOWED_ROOTS`` so the
    UI can't trigger scans outside trusted locations.
    """
    scan_path_obj = _scan_root(path)
    if stream:
        # Starlette runs a plain generator in a worker thread.
        return StreamingResponse(
            _scan_stream(scan_path_obj),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    return _scan_blocking(scan_path_obj)


def _scan_root(path: str) -> Path:
    """The file or folder to scan. Refused before the scan starts when it
    isn't there, or when another process has the index open."""
    root = _validate_path(path)
    if not root.exists():
        raise HTTPException(400, f"There's no file or folder {root}. Check the path.")
    _get_index().close()
    return root


def _classify_scan_error(file_path: Path, exc: Exception) -> dict[str, Any]:
    """The error dict the scan endpoint surfaces: what's wrong in the CLI's
    words, and a ``kind`` so the frontend can route the right install banner.

    Recognized kinds: ``ros1_convert_unavailable`` (nothing here converts a
    .bag), ``ros2_convert_unavailable`` (no ROS 2 on PATH, or one that can't
    write MCAP, for a .db3 file or folder), ``unknown`` (everything else).
    """
    from resurrector.core.exceptions import ConversionError, bag_problem

    missing = exc.missing if isinstance(exc, ConversionError) else None
    kind = {None: "unknown", "mcap": "ros1_convert_unavailable"}.get(missing, "ros2_convert_unavailable")
    problem = _index_problem(exc) if isinstance(exc, duckdb.Error) else bag_problem(exc)
    return {"file": str(file_path), "error": problem, "kind": kind}


def _scan_files(scan_path_obj: Path) -> tuple[list[Any], list[dict[str, Any]]]:
    """``scan_path`` results, plus a scan error for each bag it couldn't
    read. The scanner skips those and goes on; without this they would
    show only in the server log, and a folder of unreadable bags would look
    empty. A folder it can't open only goes to the log: it may hold no bags
    (a drive's locked ``lost+found``), so it isn't a failed bag."""
    from resurrector.ingest.scanner import is_bag_path, scan_path

    skipped: list[dict[str, Any]] = []

    def on_error(path: Path, exc: OSError) -> None:
        if is_bag_path(path):
            skipped.append(_classify_scan_error(Path(path), exc))
        else:
            logger.warning("Scan skipped %s, can't read it: %s", path, exc.strerror or exc)

    def keep(bag: Path) -> bool:
        if outside := _leads_outside(bag):
            skipped.append(_classify_scan_error(bag, OSError(outside)))
        return not outside

    return scan_path(scan_path_obj, on_error=on_error, keep=keep), skipped


def _leads_outside(bag: Path) -> str | None:
    """Why a found bag can't be scanned when its data is outside the allowed
    folders, or None. A link in a folder the scan may read can lead anywhere."""
    from resurrector.ingest.convert import files_opened

    roots = resolve_allowed_roots()
    for file in files_opened(bag):
        if not any(is_within(file, root) for root in roots):
            what = "it's a link" if file == bag else f"{file.name} is a link"
            return (f"{what} to {file.resolve()}, outside the folders the dashboard may read. Scan that folder "
                    f"in a terminal. {how_to_allow(file, 'Or start the dashboard again with')}")
    return None


def _scan_events(root: Path) -> Iterator[dict[str, Any]]:
    """Index every bag under ``root``, one by one, telling what happens:
    ``start``, ``reading`` before and ``indexed`` or ``error`` after each bag,
    ``complete`` with the counts, every error and the bags indexed for the
    part of them that isn't ``damaged``. A bag's ``name`` is its file name, with
    the folders before it that tell it from another one. A bag that hasn't changed
    since its last scan isn't read again, only counted as ``unchanged``. Stop
    asking and it stops after the bag it's on.

    Blocking, so it runs in a worker thread. The index is open only while a
    bag is written, not while it's read.
    """
    from resurrector.ingest.indexer import index_bag

    from resurrector.core.bag_text import short_names

    files, errors = _scan_files(root)
    total = len(files) + len(errors)
    names = short_names([*(str(f.path) for f in files), *(e["file"] for e in errors)])
    errors = [{**e, "name": names[e["file"]]} for e in errors]
    index = _get_index()
    try:
        new = index.to_read(files)
    finally:
        index.close()
    unchanged = len(files) - len(new)
    indexed = 0
    damaged: list[dict[str, str]] = []
    yield {"event": "start", "total": total, "unchanged": unchanged}
    for i, err in enumerate(list(errors), start=unchanged + 1):
        yield {"event": "error", **err, "progress": i, "total": total}
    for i, scanned in enumerate(new, start=unchanged + len(errors) + 1):
        bag = {"file": str(scanned.path), "name": names[str(scanned.path)]}
        at = {**bag, "progress": i, "total": total}
        yield {"event": "reading", **at}
        try:
            _, report = index_bag(_get_index, scanned)
        except Exception as e:  # noqa: BLE001 - one bad bag doesn't end the scan
            errors.append({**_classify_scan_error(scanned.path, e), **bag})
            yield {"event": "error", **errors[-1], "progress": i, "total": total}
        else:
            indexed += 1
            hurt = isinstance(report, DamagedBagError)
            if hurt:
                damaged.append({**bag, "damage": report.what})
            yield {"event": "indexed", "health": None if hurt else report.score, "damage": report.what if hurt else None, **at}
    yield {"event": "complete", "scanned": total, "indexed": indexed, "unchanged": unchanged, "damaged": damaged, "errors": errors}


def _scan_blocking(root: Path) -> dict[str, Any]:
    """The whole scan: its counts and errors."""
    *_, done = _scan_events(root)
    return {k: done[k] for k in ("scanned", "indexed", "unchanged", "damaged", "errors")}


def _scan_stream(root: Path) -> Iterator[str]:
    """The scan's events as Server-Sent Events, with each bag's name, not its path."""
    for event in _scan_events(root):
        if event["event"] == "reading":
            continue
        if "file" in event:
            event = {**event, "file": event["name"]}
            del event["name"]
        yield f"data: {json.dumps(event)}\n\n"


@app.post("/api/bags/upload")
async def upload_bag(request: Request, filename: str = Query(description="Original bag filename")) -> dict[str, Any]:
    """Upload a single bag file and index it, returning the indexed bag.

    For the notebook "Import a new bag" flow: a browser can't hand the
    server a filesystem path, so it POSTs the raw file bytes (not
    multipart — avoids the python-multipart dependency). We stream the
    body to ``<RESURRECTOR_HOME>/uploads/<uuid>/<name>`` (an allowed root,
    so later frame/export path validation passes) in bounded-memory chunks,
    then scan + index that one file.

    ``filename`` (query) carries the original name + extension so we can
    reject non-bag files up front and keep a human-readable path.
    """
    from resurrector.ingest.scanner import BAG_EXTENSIONS
    import uuid

    name = Path(filename).name
    if not name:
        raise HTTPException(400, "No filename provided")
    if Path(name).suffix.lower() not in BAG_EXTENSIONS:
        raise HTTPException(
            400, f"{name} isn't a bag. Pick a file that ends in {', '.join(sorted(BAG_EXTENSIONS))}.")
    _file_name(name, "The file's name")

    # Unique subdir per upload avoids clobbering same-named files and lets
    # scan_path target exactly this one bag. Base defaults to the home cache
    # (always inside the allowed roots so later frame/export path validation
    # passes); override with RESURRECTOR_UPLOADS_DIR.
    uploads_base = _folder_setting("RESURRECTOR_UPLOADS_DIR", resurrector_home() / "uploads")
    dest_dir = (uploads_base / uuid.uuid4().hex).resolve()
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / name

    # Stream the raw body to disk. request.stream() yields chunks as they
    # arrive — never materializes the whole (possibly multi-GB) bag in RAM.
    wrote = 0
    try:
        with dest.open("wb") as out:
            async for chunk in request.stream():
                out.write(chunk)
                wrote += len(chunk)
    except Exception as e:
        shutil.rmtree(dest_dir, ignore_errors=True)
        raise HTTPException(500, f"Couldn't save {name}: {e}")

    if wrote == 0:
        shutil.rmtree(dest_dir, ignore_errors=True)
        raise HTTPException(400, f"{name} is empty (0 bytes).")

    try:
        return await asyncio.to_thread(_index_upload, dest)
    except Exception:
        shutil.rmtree(dest_dir, ignore_errors=True)
        raise


def _index_upload(path: Path) -> dict[str, Any]:
    from resurrector.ingest.indexer import index_bag
    from resurrector.ingest.scanner import scan_path

    scanned = scan_path(path)
    if not scanned:
        raise HTTPException(400, f"{path.name} isn't a readable bag.")
    try:
        bag_id, _ = index_bag(_get_index, scanned[0])
    except duckdb.Error:
        raise  # another process has the index: nothing wrong with the bag
    except Exception as e:
        raise HTTPException(422, _upload_problem(path, e))
    return _indexed_bag(bag_id)


def _upload_problem(path: Path, exc: Exception) -> str:
    """What's wrong with an uploaded file, by the name it has on the user's
    side: the copy at ``path`` is deleted, so a command can't use it."""
    problem = _classify_scan_error(path, exc)["error"]
    for ours, theirs in ((shlex.quote(str(path)), shlex.quote(path.name)), (str(path), path.name)):
        problem = problem.replace(ours, theirs)
    if problem.startswith("it "):
        problem = f"{path.name} {problem[3:]}"
    elif path.name not in problem:
        problem = f"{path.name}: {problem}"
    return problem if problem.endswith((".", "fixed.mcap")) else f"{problem}."


# ============================================================================
# Async job system (v0.7 — Feature E)
# ============================================================================


def _scan_job_worker(root: Path):
    """The scan as a job for the job manager: ``worker(progress)``, which
    stops between two bags once the job is cancelled."""
    def worker(progress) -> dict[str, Any]:
        progress(0.0, "Looking for bags…")
        # ``scanned`` is how many it got to, of ``total`` in the folder.
        done = {"scanned": 0, "indexed": 0, "unchanged": 0, "damaged": [], "errors": [], "total": 0}
        for event in _scan_events(root):
            kind = event["event"]
            if kind == "start":
                done.update(total=event["total"], unchanged=event["unchanged"], scanned=event["unchanged"])
            if kind == "complete":
                return {**{k: event[k] for k in ("scanned", "indexed", "unchanged", "damaged", "errors")}, "total": done["total"]}
            if kind == "reading":
                i, total = event["progress"], event["total"]
                if not progress((i - 1) / total, f"Reading {i} of {total}: {event['name']}"):
                    break
            elif kind != "start":
                done["scanned"] = event["progress"]
                if kind == "indexed":
                    done["indexed"] += 1
                    if event["damage"]:
                        done["damaged"].append({k: event[k] for k in ("file", "name", "damage")})
                else:
                    done["errors"].append({k: event[k] for k in ("file", "name", "error", "kind")})
        return done

    return worker


@app.post("/api/jobs/scan")
def submit_scan_job(payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """Submit a directory scan as a background job. Returns ``{job_id}``.

    The alternative to ``POST /api/scan`` for folders that take minutes, and
    what the Library pages use. Poll ``GET /api/jobs/{id}``
    for progress; ``POST /api/jobs/{id}/cancel`` stops it after the bag it's
    on, and its ``result`` then counts what was done until there.
    """
    from resurrector.core.jobs import get_job_manager

    path = text_field(fields(payload, "path"), "path")
    if not path:
        raise HTTPException(400, "'path' is required")
    # Checked up front so a bad path fails the request, not silently the job.
    return {"job_id": get_job_manager().submit("scan", _scan_job_worker(_scan_root(path)))}


@app.get("/api/jobs")
async def list_jobs_api(kind: str | None = Query(default=None)) -> dict[str, Any]:
    """List background jobs, newest first. Optional ``?kind=scan`` filter."""
    from resurrector.core.jobs import get_job_manager
    jobs = get_job_manager().list_jobs(kind=kind)
    return {"jobs": [j.to_dict() for j in jobs]}


@app.get("/api/jobs/{job_id}")
async def get_job_api(job_id: str) -> dict[str, Any]:
    """Poll one job's status / progress / result. 404 if unknown id."""
    from resurrector.core.jobs import get_job_manager
    job = get_job_manager().get(job_id)
    if job is None:
        raise HTTPException(404, "Job not found")
    return job.to_dict()


@app.post("/api/jobs/{job_id}/cancel")
async def cancel_job_api(job_id: str) -> dict[str, Any]:
    """Ask a job to stop. A scan stops after the bag it's on; poll the job to see when."""
    from resurrector.core.jobs import get_job_manager
    ok = get_job_manager().cancel(job_id)
    if not ok:
        raise HTTPException(409, "That job isn't running. It may have finished already.")
    return {"cancelled": True, "job_id": job_id}


@app.get("/api/bags/{bag_id}/timeline")
def get_timeline(bag_id: int) -> dict[str, Any]:
    """Per-topic message density across the bag's duration. Backs the timeline strip.

    Returns one entry per topic with a binned count vector + start/end
    timestamps. Memory bounded by num_topics × num_bins, regardless of
    bag size — uses the streaming density compute, not message lists.
    """
    bag = _indexed_bag(bag_id)

    from resurrector.core.bag_frame import BagFrame
    bf = BagFrame(bag["path"])
    meta = bf.metadata

    timeline_data = {
        "start_time_ns": meta.start_time_ns,
        "end_time_ns": meta.end_time_ns,
        "duration_sec": meta.duration_sec,
        "topics": [],
    }

    for topic in meta.topics:
        timeline_data["topics"].append({
            "name": topic.name,
            "type": topic.types,
            "count": topic.message_count,
            "frequency_hz": topic.frequency_hz,
        })

    return timeline_data


# --- Frame / Vision endpoints ---

@app.get("/api/bags/{bag_id}/topics/{topic_name:path}/frame/{frame_index}")
def get_frame_image(
    bag_id: int,
    topic_name: str,
    frame_index: int,
    width: int | None = Query(default=None, ge=1, le=_MAX_IMAGE_SIDE, description="Resize width"),
) -> Any:
    """Serve a single frame as JPEG, ``width`` pixels wide if given.

    Uses a DuckDB-cached (frame_index -> timestamp_ns) lookup so the
    second request for the same bag/topic is O(1) instead of
    re-scanning the MCAP. Build is serialized per (bag, topic) to avoid
    thundering-herd on semantic-search thumbnail bursts.
    """
    from resurrector.dashboard.cache import get_frame_build_lock
    from resurrector.ingest.frame_index import (
        get_frame_timestamp, read_single_frame,
    )
    from resurrector.ingest.indexer import has_changed

    index = _get_index()
    try:
        bag = index.get_bag(bag_id)
        if bag is None:
            raise _no_such_bag(bag_id)

        topic_name = _topic_called(bag, topic_name)

        # Confirm topic exists and is image-typed before we try to build offsets.
        topic_info = next(
            (t for t in bag.get("topics", []) if t["name"] == topic_name),
            None,
        )
        if topic_info is None:
            raise HTTPException(404, f"Topic '{topic_name}' not found")
        from resurrector.ingest.frame_index import IMAGE_TOPIC_TYPES
        if topic_info["message_type"] not in IMAGE_TOPIC_TYPES:
            raise HTTPException(
                400, f"Topic '{topic_name}' is not an image topic "
                     f"(type: {topic_info['message_type']})",
            )

        # Build offsets under a per-(bag, topic) lock so concurrent
        # requests for the same topic deduplicate the scan cost.
        with get_frame_build_lock(bag_id, topic_name):
            ts = get_frame_timestamp(
                index, bag_id, bag["path"], topic_name, frame_index,
            )
        if ts is None:
            raise HTTPException(404, _no_such_frame(
                topic_name, frame_index, index.count_frames(bag_id, topic_name), topic_info["message_count"]))

        try:
            arr, at = read_single_frame(bag["path"], topic_name, ts)
        except UnsupportedImageEncodingError as e:
            raise HTTPException(422, str(e)) from e
        if at != ts and has_changed(bag):
            raise HTTPException(409, f"This file changed since its last scan, and frame {frame_index} of the old one isn't "
                                     f"in it. Scan it again.")
        if arr is None:
            raise HTTPException(
                422, f"Frame {frame_index} on '{topic_name}' is damaged and doesn't decode. The frames next to it may.",
            )

        from PIL import Image as PILImage
        import io

        from resurrector.ingest.images import to_display
        img = PILImage.fromarray(to_display(arr))
        if width:
            # A narrow, tall image would grow past any screen, or memory, at that width.
            ratio = min(width / img.width, _MAX_IMAGE_SIDE / img.height)
            img = img.resize((max(1, round(img.width * ratio)), max(1, int(img.height * ratio))))
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=85)
        from starlette.responses import Response
        return Response(content=buf.getvalue(), media_type="image/jpeg")
    finally:
        index.close()


def _no_such_frame(topic: str, frame: int, frames: int, recorded: int) -> str:
    """Why a camera has no frame of that number: ``frames`` of the
    ``recorded`` ones read."""
    said = f"{topic} has no frame {frame}: "
    if frames >= recorded:
        return said + f"it has {frames:,}, counted from 0."
    return said + f"{frames:,} of its {recorded:,} frames can be read. The others are in damaged parts of the bag."


@app.get("/api/bags/{bag_id}/topics/{topic_name:path}/thumbnail")
def get_topic_thumbnail(bag_id: int, topic_name: str) -> Any:
    """Return the topic's first frame as a 320 px wide JPEG. For Library cards.

    Same as ``/frame/0?width=320``. No image is cached: each request
    decodes and resizes the frame again. Only the frame number to
    timestamp lookup is stored, in the index (see ``get_frame_image``).
    """
    return get_frame_image(bag_id, topic_name, frame_index=0, width=320)


def _vision_missing(e: ImportError) -> HTTPException:
    return HTTPException(503, {"kind": "vision_not_installed", "message": str(e), **_vision_install()})


# A plain def, so it runs in a worker thread: loading CLIP takes seconds, and
# in an async handler every other request waited for it.
@app.get("/api/search/frames")
def search_frames_api(
    q: str = Query(min_length=1, description="Natural language search query"),
    top_k: int = Query(default=20, ge=1, le=100),
    bag_id: int | None = Query(default=None),
    min_similarity: float = Query(default=0.15),
    clips: bool = Query(default=False),
    clip_duration: float = Query(default=2.0, ge=0),
) -> dict[str, Any]:
    """CLIP-powered natural-language search across indexed frame embeddings.

    Backs the Search page. ``q`` is plain English; results are ranked
    by cosine similarity. ``clips=true`` groups consecutive matches
    into temporal segments, with pauses of at most ``clip_duration``
    seconds, instead of returning isolated frames.

    ``total`` is how many frames (or clips) matched; ``results`` holds the
    ``top_k`` best. Times: ``*offset_sec`` is seconds from the start of the
    bag, ``*timestamp_ns`` the exact recorded time.

    Preconditions: bags must be ``index-frames``-d first; the
    ``[vision]`` extra must be installed.
    """
    from resurrector.core.vision import FrameSearchEngine, shared_embedder
    from resurrector.ingest.indexer import OnDemandIndex

    index = OnDemandIndex(_get_index)
    # If no bag has indexed frames yet, return early with a clear hint
    # so the frontend can render an actionable empty state (which bags
    # need indexing) instead of an opaque "no results" message.
    if index.count_frame_embeddings() == 0:
        raise HTTPException(
            status_code=409,
            detail={
                "kind": "no_indexed_frames",
                "message": (
                    "No bags have CLIP frame embeddings yet. Index a bag with "
                    f"`{_cli_command()} index-frames <bag-path>`."
                ),
            },
        )

    try:
        with shared_embedder() as embedder:
            engine = FrameSearchEngine(index, embedder)
            if clips:
                results = engine.search_temporal(
                    q, clip_duration_sec=clip_duration,
                    top_k=top_k, bag_id=bag_id, min_similarity=min_similarity,
                )
            else:
                results = engine.search(
                    q, top_k=top_k, bag_id=bag_id, min_similarity=min_similarity,
                )
    except ImportError as e:
        raise _vision_missing(e)
    except ClipModelError as e:
        raise HTTPException(503, {"kind": "clip_model_unavailable", "message": str(e)})

    opened = _get_index()  # once, not for each bag
    try:
        bags = filter(None, map(opened.get_bag, {r.bag_id for r in results}))
        listed = {bag["id"]: bag for bag in _for_page(opened, list(bags))}
    finally:
        opened.close()

    def where(r: Any, frame_index: int) -> dict[str, Any]:
        from urllib.parse import quote
        bag = listed.get(r.bag_id, {})
        return {
            "bag_id": r.bag_id,
            "bag_path": r.bag_path,
            "bag_name": bag.get("label", Path(r.bag_path).name),
            "missing": bag.get("missing", True),
            "changed": bag.get("changed", False),
            "topic": r.topic,
            "thumbnail_url": f"/api/bags/{r.bag_id}/topics/{quote(r.topic)}/frame/{frame_index}?width=320",
        }

    if clips:
        found = [
            {
                **where(r, r.peak_frame_index),
                "start_offset_sec": round(r.start_offset_sec, 3),
                "end_offset_sec": round(r.end_offset_sec, 3),
                "start_timestamp_ns": r.start_timestamp_ns,
                "end_timestamp_ns": r.end_timestamp_ns,
                "start_timestamp_sec": round(r.start_sec, 2),
                "end_timestamp_sec": round(r.end_sec, 2),
                "duration_sec": round(r.duration_sec, 2),
                "avg_similarity": round(r.avg_similarity, 4),
                "peak_similarity": round(r.peak_similarity, 4),
                "peak_frame_index": r.peak_frame_index,
                "peak_timestamp_ns": r.peak_timestamp_ns,
                "frame_count": r.frame_count,
            }
            for r in results
        ]
    else:
        found = [
            {
                **where(r, r.frame_index),
                "offset_sec": round(r.offset_sec, 3),
                "timestamp_ns": r.timestamp_ns,
                "timestamp_sec": round(r.timestamp_sec, 2),
                "frame_index": r.frame_index,
                "similarity": round(r.similarity, 4),
            }
            for r in results
        ]
    return {"query": q, "mode": "clips" if clips else "frames", "total": results.total, "results": found}


def _camera_topics(topics: list[dict[str, Any]]) -> list[str]:
    """The image topics of an indexed bag that recorded something."""
    from resurrector.ingest.frame_index import IMAGE_TOPIC_TYPES
    return [t["name"] for t in topics if t["message_type"] in IMAGE_TOPIC_TYPES and t["message_count"]]


@app.get("/api/search/index-status")
def get_search_index_status() -> dict[str, Any]:
    """Cross-bag summary used by the Search page to render a useful empty
    state: which bags have CLIP embeddings, and which have image topics that
    ``index-frames`` hasn't covered. A bag with some cameras indexed and some
    not is in both lists; its entry's ``missing_topics`` names the rest.

    Also reports whether the optional vision deps are importable so the
    UI can suggest the right install command up front.
    """
    from resurrector.core.capabilities import get_capabilities

    index = _get_index()
    try:
        counts = index.frame_embedding_counts()
        indexed: list[dict[str, Any]] = []
        unindexed: list[dict[str, Any]] = []
        for bag in sorted(_for_page(index, index.list_bags(limit=None)), key=lambda b: b["path"]):
            done = counts.get(bag["id"], {})
            cameras = _camera_topics(bag["topics"])
            missing = [t for t in cameras if t not in done]
            entry = {
                "bag_id": bag["id"],
                "name": bag["label"],
                "path": bag["path"],
                "image_topics": cameras,
                "missing_topics": missing,
                "frame_count": sum(done.values()),
            }
            if done:
                indexed.append(entry)
            if missing and not bag["missing"]:  # index-frames needs the file
                unindexed.append(entry)
            # Bags with no image topics aren't surfaced — nothing to index.

        vision = get_capabilities()["vision"]
        return {
            "vision_available": vision.available,
            "install_command": vision.install_command,
            "install_note": vision.install_note,
            "indexed_bags": indexed,
            "unindexed_bags": unindexed,
        }
    finally:
        index.close()


@app.get("/api/bags/{bag_id}/frame-index-status")
def get_frame_index_status(bag_id: int) -> dict[str, Any]:
    """Report whether a bag has CLIP frame embeddings, and how many.

    Used by the notebook's search cell to decide whether to show "index this
    bag first" vs querying directly. Returns ``{indexed: bool, frame_count: int,
    topics_indexed: [...], topics_missing: [...]}``.
    """
    index = _get_index()
    try:
        bag = index.get_bag(bag_id)
        if bag is None:
            raise _no_such_bag(bag_id)

        done = index.frame_embedding_counts().get(bag_id, {})
        return {
            "bag_id": bag_id,
            "indexed": bool(done),
            "frame_count": sum(done.values()),
            "topics_indexed": list(done),
            "topics_missing": [t for t in _camera_topics(bag["topics"]) if t not in done],
        }
    finally:
        index.close()


# ============================================================================
# Annotations — persistent user notes on plot timestamps (v0.3.0)
# ============================================================================


def _recorded(bag: dict[str, Any]) -> tuple[int, int]:
    """The log times a bag starts and ends at, as the pages show it: of the
    file that is there, also before a scan knows it."""
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.exceptions import ResurrectorError
    from resurrector.ingest.indexer import has_changed

    start, end = bag["start_time_ns"], bag["end_time_ns"]
    if has_changed(bag):
        try:
            meta = BagFrame(bag["path"]).metadata
            start, end = meta.start_time_ns, meta.end_time_ns
        except (ResurrectorError, OSError):
            pass  # nothing of it is shown
    return int(start or 0), int(end or 0)


_ROUNDED_NS = 1_000_000  # a page writes the last second to 1 ms, so it can be past the end


def _note_time(ns: int, start: int, end: int) -> dict[str, Any]:
    return {"t_sec": bag_seconds(ns, start), "in_recording": start <= ns <= end + _ROUNDED_NS}


@app.get("/api/bags/{bag_id}/annotations")
def list_annotations_api(
    bag_id: int,
    topic: str | None = Query(default=None),
) -> dict[str, Any]:
    """List annotations for a bag, optionally scoped to a topic.

    Topic-scoped queries include bag-global annotations (topic IS NULL)
    so users see their general notes alongside per-topic notes. ``t_sec`` is
    each note's time in seconds from the bag's start. ``in_recording`` is
    false for one outside it, such as a note on what the file held before it
    was recorded again.
    """
    index = _get_index()
    try:
        bag = index.get_bag(bag_id)
        if bag is None:
            raise _no_such_bag(bag_id)
        recorded = _recorded(bag)
        return {"annotations": [
            {**a, **_note_time(a["timestamp_ns"], *recorded)}
            for a in index.list_annotations(bag_id, topic=topic)
        ]}
    finally:
        index.close()


@app.post("/api/bags/{bag_id}/annotations")
def create_annotation_api(
    bag_id: int,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """Pin a text annotation at a specific time on a bag.

    Body: ``{t_sec: float, text: str, topic: Optional[str]}``, with the time
    in seconds from the bag's start, or ``timestamp_ns: int`` instead of
    ``t_sec``. Annotations show up as Plotly markers on the Explorer page
    and persist across reloads.
    """
    payload = fields(payload, "text", "t_sec", "timestamp_ns", "topic")
    if "text" not in payload or not ("timestamp_ns" in payload or "t_sec" in payload):
        raise HTTPException(400, "Body must include 'text' and 't_sec' (or 'timestamp_ns')")
    text, topic = text_field(payload, "text").strip(), text_field(payload, "topic") or None
    if not text:
        raise HTTPException(400, "Annotation text cannot be empty")
    field = "timestamp_ns" if "timestamp_ns" in payload else "t_sec"
    try:
        # round() refuses NaN and infinity, which int() of a float would too.
        ts = int(payload[field]) if field == "timestamp_ns" else round(float(payload[field]) * 1e9)
    except (TypeError, ValueError, OverflowError):
        raise HTTPException(
            400, f"'{field}' must be {'an integer' if field == 'timestamp_ns' else 'a number of seconds'}")

    index = _get_index()
    try:
        bag = index.get_bag(bag_id)
        if bag is None:
            raise _no_such_bag(bag_id)
        start, end = _recorded(bag)
        if field == "t_sec":
            ts += start
            if ts > end + _ROUNDED_NS:
                raise HTTPException(400, f"This recording ends at {sec_text(bag_seconds(end, start), 3)} s.")
        if not 0 <= ts <= _INT64_MAX:
            raise HTTPException(400, f"'{field}' is outside any time a recording can have.")
        aid = index.add_annotation(
            bag_id, ts, text, topic=topic,
        )
        return {"id": aid, "bag_id": bag_id, "timestamp_ns": ts,
                **_note_time(ts, start, end), "text": text,
                "topic": topic}
    finally:
        index.close()


@app.patch("/api/annotations/{annotation_id}")
def update_annotation_api(
    annotation_id: int, payload: dict[str, Any],
) -> dict[str, Any]:
    """Edit an existing annotation's text. Body: ``{text: str}``.

    Returns 404 if the annotation id doesn't exist.
    """
    text = text_field(fields(payload, "text"), "text").strip()
    if not text:
        raise HTTPException(400, "Annotation text cannot be empty")
    index = _get_index()
    try:
        if not index.update_annotation(annotation_id, text):
            raise HTTPException(404, "Annotation not found")
        return {"id": annotation_id, "text": text}
    finally:
        index.close()


@app.delete("/api/annotations/{annotation_id}")
def delete_annotation_api(annotation_id: int) -> dict[str, Any]:
    """Permanently remove one annotation by id. 404 if not found."""
    index = _get_index()
    try:
        if not index.delete_annotation(annotation_id):
            raise HTTPException(404, "Annotation not found")
        return {"deleted": annotation_id}
    finally:
        index.close()


# ============================================================================
# Datasets — full CRUD for versioned dataset collections (v0.3.0)
# ============================================================================


def _get_dataset_manager():
    from resurrector.core.dataset import DatasetManager
    return _open_index_db(DatasetManager)


@app.get("/api/datasets")
def list_datasets_api() -> dict[str, Any]:
    """List every dataset in the index, with version metadata. Backs the Datasets page.

    Returns a list of dicts: id, name, description, version count,
    timestamps. Sorted by most-recently-updated first.
    """
    mgr = _get_dataset_manager()
    try:
        items = mgr.list_datasets()
        return {"datasets": items}
    finally:
        mgr.close()


@app.post("/api/datasets")
def create_dataset_api(payload: dict[str, Any]) -> dict[str, Any]:
    """Create an empty dataset container. Body: ``{name: str, description?: str}``.

    The dataset starts empty — add versions via the
    ``POST /api/datasets/{name}/versions`` endpoint. Names must be
    unique; collisions return 409, and a name that can't be a folder
    (``a/b``) 400.
    """
    payload = fields(payload, "name", "description")
    name, description = text_field(payload, "name").strip(), text_field(payload, "description")
    if not name:
        raise HTTPException(400, "'name' is required")
    mgr = _get_dataset_manager()
    try:
        try:
            ds_id = mgr.create(name, description=description)
        except DatasetExistsError as e:
            raise HTTPException(409, str(e))
        except ValueError as e:  # InvalidNameError
            raise HTTPException(400, str(e))
        return {"name": name, "description": description, "id": ds_id}
    finally:
        mgr.close()


# :path in these routes: an index from before names were checked can hold a/b,
# which must still open and be deleted.
@app.get("/api/datasets/{name:path}")
def get_dataset_api(name: str) -> dict[str, Any]:
    """Return a single dataset by name with its full version list. 404 if not found."""
    mgr = _get_dataset_manager()
    try:
        ds = mgr.get_dataset(name)
        if ds is None:
            raise HTTPException(404, f"Dataset '{name}' not found")
        return ds
    finally:
        mgr.close()


# Before the dataset's own route, whose name would take in /versions/...
@app.delete("/api/datasets/{name:path}/versions/{version:path}")
def delete_dataset_version_api(
    name: str, version: str,
) -> dict[str, Any]:
    """Drop one version from a dataset (the dataset itself stays). Files on disk are untouched."""
    mgr = _get_dataset_manager()
    try:
        if not mgr.delete_version(name, version):
            raise HTTPException(404, f"Dataset '{name}' version '{version}' not found")
        return {"deleted": {"name": name, "version": version}}
    finally:
        mgr.close()


@app.delete("/api/datasets/{name:path}")
def delete_dataset_api(name: str) -> dict[str, Any]:
    """Remove a dataset and every version from the index. Doesn't touch exported files.

    Idempotent — deleting a non-existent dataset returns 404.
    """
    mgr = _get_dataset_manager()
    try:
        if not mgr.delete_dataset(name):
            raise HTTPException(404, f"Dataset '{name}' not found")
        return {"deleted": name}
    finally:
        mgr.close()


@app.post("/api/datasets/{name:path}/versions")
def create_dataset_version_api(
    name: str, payload: dict[str, Any],
) -> dict[str, Any]:
    """Create a version of a dataset.

    Body:
      {
        "version": "1.0",
        "bag_refs": [{"path": "...", "topics": [...], "start_time": "...", "end_time": "..."}, ...],
        "topics": ["/imu/data", ...],
        "action_topics": ["/cmd_vel"],
        "allow_any_action": false,
        "sync_config": {"method": "nearest", "tolerance_ms": 25, "anchor": "/imu/data"},
        "export_format": "parquet",
        "downsample_hz": 50,
        "metadata": {"description": "...", "license": "MIT", "task": "...", ...}
      }

    ``topics`` applies to every bag that gives none of its own;
    ``action_topics`` and ``metadata.task`` are for lerobot and rlds. An
    action topic with data that an action has no place for (a camera, a
    trajectory) is a 400 of kind ``not_an_action``, with a ``message`` and the
    same as ``why`` in the words of the form; ``allow_any_action`` takes it.
    ``tolerance_ms`` can be ``"no limit"``. ``sync_config`` needs none of its
    fields: ``{}`` is a sync with the defaults.

    Returns the ``name``, the ``version`` and ``notes``: settings the version
    has no use for, and what will stop its export as things are now. 404 for an unknown dataset, 400 for no bags, a bag that isn't
    there or can't be read, a topic a bag lacks, an anchor that isn't one of
    the topics, a value of the wrong type, an unknown format or sync method,
    a negative tolerance, nothing to export in any bag or a version name that can't be a folder, and 409
    for a version the dataset already has.
    """
    from resurrector.core.dataset import BagRef, SyncConfig, DatasetMetadata

    payload = fields(payload, "version", "bag_refs", "topics", "action_topics", "allow_any_action", "sync_config",
                     "export_format", "downsample_hz", "metadata")
    version = text_field(payload, "version").strip()
    if not version:
        raise HTTPException(400, "'version' is required")
    if "bag_refs" not in payload:
        raise HTTPException(400, "'bag_refs' is required")
    if not isinstance(payload["bag_refs"], list):
        raise HTTPException(400, "'bag_refs' must be a list, with a 'path' for each bag.")
    bag_refs = [_made_from(BagRef, b, "bag_refs") for b in payload["bag_refs"]]
    sync_cfg = _made_from(SyncConfig, payload["sync_config"], "sync_config") if "sync_config" in payload else None
    metadata = _made_from(DatasetMetadata, payload.get("metadata", {}), "metadata")
    export_format = text_field(payload, "export_format", "parquet")

    mgr = _get_dataset_manager()
    try:
        try:
            with _core_notes() as said:
                mgr.create_version(
                    dataset_name=name,
                    version=version,
                    bag_refs=bag_refs,
                    topics=payload.get("topics"),
                    action_topics=payload.get("action_topics"),
                    allow_any_action=_flag(payload, "allow_any_action"),
                    sync_config=sync_cfg,
                    export_format=export_format,
                    downsample_hz=payload.get("downsample_hz"),
                    metadata=metadata,
                )
        except KeyError as e:
            raise HTTPException(404, str(e))
        except InvalidDatasetVersionError as e:
            # A missing bag, or an unknown format or sync method: a bad
            # request, not a conflict.
            raise HTTPException(400, str(e))
        except DatasetExistsError as e:
            raise HTTPException(409, str(e))
        except NotAnActionError as e:  # the form offers to send it again with allow_any_action
            labels = {"tolerance_ms": "Tolerance (ms)", "anchor": "Anchor",
                      "downsample_hz": "Frame rate (fps)" if export_format == "lerobot" else "Downsample (Hz)"}
            advice = re.sub(rf"(?<![\w/])({'|'.join(labels)})(?![\w/])", lambda name: f'"{labels[name[0]]}"', e.advice)
            why = " ".join([*e.topics.values(), advice, e.way_out('choose "Add it anyway"')])
            raise HTTPException(400, {"kind": "not_an_action", "message": str(e), "why": why})
        except (TypeError, ValueError) as e:  # a tolerance below 0, a bag that can't be read
            raise HTTPException(400, str(e))
        return {"name": name, "version": version, "notes": said.notes({})}
    finally:
        mgr.close()


def _version_leftovers(output: Path) -> dict[str, Any]:
    """:func:`_export_leftovers` of the dataset version exported to ``output``."""
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.cross_bag import unique_labels
    from resurrector.core.output_folder import read_listing

    wanted = set(read_listing(output).get("fields_left_out", {}))
    refs = json.loads((output / "dataset_config.json").read_text(encoding="utf-8"))["config"]["bag_refs"]
    paths = list(dict.fromkeys(ref["path"] for ref in refs))
    found: dict[str, Any] = {}
    others: dict[str, list[str]] = {}
    for path, name in zip(paths, unique_labels(paths, extension=True)):
        if not wanted:
            break
        bf = BagFrame(path)
        for t in wanted & set(bf.topic_names):
            if t in found:
                others.setdefault(t, []).append(name)
            else:
                found[t] = bf[t]
    return _export_leftovers(output, found, others)


@app.post("/api/datasets/{name:path}/versions/{version:path}/export")
def export_dataset_version_api(
    name: str, version: str, payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Materialize a dataset version. Body: ``{"output_dir": str, "overwrite": bool}``.

    Reads each bag in the version, applies the recorded sync /
    downsample / format settings, and writes data + manifest +
    auto-README + reproducibility config under
    ``<output_dir>/<dataset>/<version>/``. Returns that folder's full path
    as ``output``, with ``skipped_topics`` (nothing to write, with the reason),
    ``fields_left_out``, ``replaced``, ``sync`` and ``notes`` as the single-bag export
    route gives them. Synchronous; large datasets block the request. Returns 404 for an unknown dataset or version; 400
    when LeRobot can't store a camera's frames; 409 when the folder holds
    files that were changed since the last export or that no export wrote, or
    an export this one would mix with (``overwrite`` goes ahead);
    503 (``capability_unavailable``) when the version's format needs an
    extra that isn't installed; and 422 (``export_column_failures``, see
    ``_export_error_handler``) when the format can't store some columns,
    with a hint naming the format that would keep them
    (``ExportError.suggested_formats``), since a version's format is fixed.
    """
    payload = fields(payload, "output_dir", "overwrite")
    output_dir = _output_folder(text_field(payload, "output_dir", "./datasets"))
    overwrite = _flag(payload, "overwrite")
    mgr = _get_dataset_manager()
    try:
        # Checked up front: export_version raises KeyError for these, and
        # every ValueError below is then about the bags' contents.
        ds = mgr.get_dataset(name)
        if ds is None:
            raise HTTPException(404, f"Dataset '{name}' not found")
        if not any(v["version"] == version for v in ds["versions"]):
            raise HTTPException(404, f"Version '{version}' not found for dataset '{name}'")
        try:
            with _core_notes() as said:
                path = mgr.export_version(name, version, output_dir=str(output_dir), overwrite=overwrite)
        except UndecodableTopicError:
            raise  # 422, see _undecodable_handler
        except LeRobotFrameShapeError as e:
            raise HTTPException(400, _frame_shape_message(e))
        except NotAnActionError as e:  # a version from before that was checked
            raise HTTPException(400, f"""{e.why} {e.way_out('add it as a new version and choose "Add it anyway"')}""")
        except ValueError as e:
            # The dataset and version were checked above, so a ValueError
            # here is about the bags' contents (a LeRobot frame error, a
            # topic a bag lacks, nothing to export): 400, as the single-bag
            # export route returns.
            raise HTTPException(400, str(e))
        except OSError as e:
            raise _export_problem(e, output_dir / name / version)
        except ImportError as e:
            raise _capability_unavailable(e)
        except ExportError as e:
            message = str(e)
            if e.suggested_formats:
                # The version pins the format; this route can't change it.
                from resurrector.core.dataset import version_format_hint
                message += "\n" + version_format_hint(
                    name, e.suggested_formats, program=_cli_command(), quote=_shell_arg,
                )
            raise HTTPException(422, _export_error_detail(e, message))
        except ResurrectorError:
            raise  # says what's wrong itself, see _core_error_handler
        except Exception as e:
            logger.exception("Export of dataset %s %s failed", name, version)
            raise HTTPException(500, f"Export failed: {e}. Nothing was written to {output_dir / name / version}.")
    finally:
        mgr.close()
    # The index is closed: this looks into the bags again.
    left = _version_leftovers(path)
    return {"name": name, "version": version, "output": str(path), **left, "notes": said.notes(left)}


# ============================================================================
# Bridge subprocess lifecycle (v0.3.0) — spawn, proxy, stop.
# ============================================================================


_BRIDGE_DEFAULT_PORT = 9090
# How long Stop waits after SIGTERM before escalating to SIGKILL.
_BRIDGE_STOP_GRACE_S = 5.0
# Upper bound on one proxied request. Bridge REST calls answer in
# milliseconds, so running into this means the bridge is hung.
_BRIDGE_PROXY_TIMEOUT_S = 30.0
# Starting takes a second or two, but a busy computer needs longer to load Python.
_BRIDGE_START_WAIT_S = 30


def _get_bridge_state():
    """Singleton dict tracking the bridge subprocess."""
    if not hasattr(app.state, "bridge"):
        app.state.bridge = {"process": None, "port": None, "mode": None}
    return app.state.bridge


def _bridge_log_path(port: int) -> Path:
    """File that receives a dashboard-launched bridge's stderr.

    ``logs/bridge-<port>.log`` in Resurrector's folder, unless
    ``RESURRECTOR_BRIDGE_LOG_DIR`` points elsewhere. One file per port,
    truncated on every start, so it holds a single session's startup
    errors, tracebacks and warnings.
    """
    return _folder_setting("RESURRECTOR_BRIDGE_LOG_DIR", resurrector_home() / "logs") / f"bridge-{port}.log"


def _open_bridge_log(port: int) -> tuple[Path, Any]:
    """Open the bridge stderr log for writing; return ``(path, file)``.

    Falls back to a fresh file in the system temp dir when the configured
    log dir can't be created or written (read-only home, bad
    ``RESURRECTOR_BRIDGE_LOG_DIR``), so a log location problem never
    stops the bridge from starting. ``mkstemp`` gives a unique name
    created with O_EXCL, which is safe in a shared /tmp.
    """
    import tempfile
    path = _bridge_log_path(port)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        return path, open(path, "wb")
    except OSError as e:
        fd, fallback = tempfile.mkstemp(
            prefix=f"resurrector-bridge-{port}-", suffix=".log",
        )
        logger.warning(
            "Cannot write bridge log %s (%s); logging to %s instead",
            path, e, fallback,
        )
        return Path(fallback), os.fdopen(fd, "wb")


def _crashed(log: Path) -> bool:
    text = log.read_text(encoding="utf-8", errors="replace")
    return "Traceback (most recent call last):" in text or "\nERROR:" in "\n" + text


def _startup_error(path: Path, max_bytes: int = 8192) -> str:
    """Why the bridge that logged to ``path`` exited, as it said it.

    A crash's exception without its traceback, else uvicorn's last ERROR
    line, else what the command line's error box holds, else everything the command printed: its messages can have several
    lines, and the last one alone can be about something else. uvicorn's
    INFO and DEBUG lines are left out. Returns "" if nothing is left.
    """
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            f.seek(max(0, f.tell() - max_bytes))
            tail = f.read().decode(errors="replace")
    except OSError:
        return ""
    lines = [line.rstrip() for line in tail.splitlines()
             if line.strip() and not line.startswith(("INFO:", "DEBUG:"))]
    if "Traceback (most recent call last):" in lines:
        after = len(lines) - lines[::-1].index("Traceback (most recent call last):")
        lines = lines[next((i for i in range(after, len(lines)) if not lines[i].startswith(" ")), after):]
    elif errors := [line for line in lines if line.startswith("ERROR:")]:
        lines = errors[-1:]
    elif boxed := [m[1] for line in lines if (m := re.fullmatch(r"[│|] (.*?)\s*[│|]", line))]:
        lines = boxed  # its border alone is as long as the text below can be
    return "\n".join(lines).strip()[:1000]


async def _stop_bridge_process(proc: Any, grace_s: float) -> None:
    """SIGTERM ``proc``; SIGKILL it if it is still alive after ``grace_s``.

    Both waits run in a worker thread. ``proc.wait()`` called directly
    inside an ``async def`` stalls every other dashboard request for the
    whole grace period. Raises ``subprocess.TimeoutExpired`` if even
    SIGKILL doesn't reap it within ``grace_s``.
    """
    import subprocess
    proc.terminate()
    try:
        await asyncio.to_thread(proc.wait, grace_s)
    except subprocess.TimeoutExpired:
        proc.kill()
        await asyncio.to_thread(proc.wait, grace_s)


def _bridge_command(mode: str) -> list[str]:
    """Argv prefix that launches ``resurrector bridge <mode>``.

    In a PyInstaller build (the DMG/DEB) ``sys.executable`` is the frozen
    resurrector CLI itself, not a Python interpreter, so ``-m module`` would
    reach Typer as an unknown option ("No such option: -m") and the Bridge
    page's Start failed.
    """
    import sys
    if getattr(sys, "frozen", False):
        return [sys.executable, "bridge", mode]
    return [sys.executable, "-m", "resurrector.cli.main", "bridge", mode]


@app.post("/api/bridge/start")
async def start_bridge_api(payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """Start a bridge subprocess.

    Body:
      {
        "mode": "playback" | "live",
        "bag_path": "..."          # required for playback
        "topics": ["/imu/data"]    # required for live; for playback, every topic if left out
        "speed": 1.0               # optional for playback, 0.1 to 20
        "loop": false              # optional for playback
        "port": 9090               # optional, 1024 to 65535
      }

    The bridge listens on 127.0.0.1: like the dashboard it has no password.
    To let another machine connect, run ``resurrector bridge ... --host
    0.0.0.0`` in a terminal.
    """
    import subprocess
    from resurrector.bridge.playback import check_speed
    from resurrector.bridge.server import port_problem
    payload = fields(payload, "mode", "bag_path", "topics", "speed", "loop", "port")
    mode = payload.get("mode")
    if mode not in ("playback", "live"):
        raise HTTPException(400, "mode must be 'playback' or 'live'")

    # Live mode needs rclpy; fail fast with a structured detail the
    # frontend can render as an install banner instead of letting the
    # subprocess die silently after spawn.
    if mode == "live":
        from resurrector.core.capabilities import get_capabilities
        cap = get_capabilities()["bridge_live"]
        if not cap.available:
            from resurrector.bridge.live import rclpy_problem
            raise HTTPException(
                status_code=503,
                detail={
                    "kind": "capability_unavailable",
                    "capability": "bridge_live",
                    "install_command": cap.install_command,
                    "description": cap.description,
                    "message": rclpy_problem() or "Live mode requires rclpy, the ROS 2 Python client.",
                },
            )

    port = payload.get("port", _BRIDGE_DEFAULT_PORT)
    if type(port) is not int or not 1024 <= port <= 65535:
        raise HTTPException(400, "Give the bridge a port from 1024 to 65535, e.g. 9090.")
    try:
        speed = float(payload.get("speed", 1.0))
        if check_speed(speed) != speed:  # it would play at the nearest one, without a word
            raise ValueError
    except (TypeError, ValueError):
        raise HTTPException(400, "Give a playback speed from 0.1 to 20, e.g. 2.")

    try:
        topics = topic_list(payload.get("topics")) or []
    except (TypeError, ValueError) as e:
        raise HTTPException(400, str(e))
    loop = _flag(payload, "loop")

    state = _get_bridge_state()
    if state["process"] and state["process"].poll() is None:
        raise HTTPException(409, (
            f"A bridge is starting on port {state['port']} already. Wait for it, or stop it first."
            if state.get("starting") is state["process"] else
            f"Bridge already running in mode '{state['mode']}' on port {state['port']}. Stop it first."))

    cmd = _bridge_command(mode)
    if mode == "playback":
        bag_path = text_field(payload, "bag_path")
        if not bag_path:
            raise HTTPException(400, "'bag_path' is required for playback mode")
        bag_file = _validate_path(bag_path)
        if not bag_file.exists():
            raise HTTPException(404, f"There's no bag at {bag_file}. Check the path, or pick a bag from the Library.")
        if not os.access(bag_file, os.R_OK):
            raise HTTPException(403, _file_problem(
                PermissionError(errno.EACCES, os.strerror(errno.EACCES), str(bag_file))))
        cmd.append(str(bag_file))
        cmd.extend(["--speed", str(speed)])
        if loop:
            cmd.append("--loop")
        # No terminal to ask in: stream what can be decoded, with the
        # definitions this dashboard has loaded.
        from resurrector.ingest.custom_decoders import loaded_paths
        for p in loaded_paths():
            cmd.extend(["--decoders", str(p)])
        cmd.append("--skip-undecodable")
    elif not topics:
        raise HTTPException(400, "'topics' is required for live mode")
    for t in topics:
        cmd.append(f"--topic={t}")

    if problem := port_problem("127.0.0.1", port):  # after what's wrong with the request
        raise HTTPException(409, problem)
    cmd.extend(["--host", "127.0.0.1", "--port", str(port)])
    cmd.append("--no-browser")  # don't open a viewer; the dashboard IS the viewer

    # Plain traceback instead of typer's Rich box, and no line breaks in the
    # middle of a message, so the log can be quoted as it is.
    env = {**os.environ, "_TYPER_STANDARD_TRACEBACK": "1", "COLUMNS": "1000"}
    # Nothing in the dashboard reads the bridge's output, so it must never
    # go to a PIPE: once ~64 KB sat undrained there, the bridge's next
    # write() blocked its event loop for good. stdout (the banner) is
    # discarded; stderr (startup errors, tracebacks, warnings) goes to a
    # file, which can't back up.
    try:
        log_path, log_file = _open_bridge_log(port)
        with log_file:
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.DEVNULL,
                stderr=log_file,
                env=env,
            )
    except OSError as e:
        raise HTTPException(500, f"Failed to start bridge: {e}")

    # From here on, so that another Start is refused and Stop, or the end of
    # the dashboard, finds this one while it loads.
    state.update(process=proc, port=port, mode=mode, starting=proc,
                 bag=str(bag_file) if mode == "playback" else None)
    try:
        await _wait_for_bridge(proc, port, log_path)
    except BaseException:
        if state["process"] is proc:
            state.update(process=None, port=None, mode=None)
        raise
    state["starting"] = None
    return {"mode": mode, "port": port, "pid": proc.pid}


async def _wait_for_bridge(proc: Any, port: int, log_path: Path) -> None:
    """Return once ``proc`` accepts connections on ``port``; an HTTPException
    says why it doesn't."""
    import socket

    state = _get_bridge_state()
    deadline = time.monotonic() + _BRIDGE_START_WAIT_S
    ready = False
    while time.monotonic() < deadline:
        rc = proc.poll()
        if state.get("stopped") is proc:
            raise HTTPException(409, "The bridge was stopped while it was starting.")
        if rc is not None:
            cause = _startup_error(log_path)
            raise HTTPException(
                # A message of the command, about the bag or the port, or a crash.
                400 if cause and not _crashed(log_path) else 500,
                f"Bridge exited during startup (exit code {rc}): {cause or 'no error output'}\n"
                f"Full log: {log_path}",
            )
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                ready = True
                break
        except OSError:
            await asyncio.sleep(0.2)

    if not ready:
        proc.terminate()
        raise HTTPException(
            504,
            f"Bridge did not start listening on port {port} within {_BRIDGE_START_WAIT_S} s. "
            f"Log: {log_path}",
        )


@app.post("/api/bridge/stop")
async def stop_bridge_api() -> dict[str, Any]:
    """Terminate the WebSocket bridge subprocess. No-op if none is running.

    Always returns 200 with the new state. Used by the Bridge page's
    Stop button.
    """
    state = _get_bridge_state()
    proc = state["process"]
    if proc is None or proc.poll() is not None:
        state["process"] = None
        return {"stopped": False, "reason": "no running bridge"}
    state["stopped"] = proc
    await _stop_bridge_process(proc, _BRIDGE_STOP_GRACE_S)
    # Other requests run while we wait, so a Start may already have
    # registered a new bridge; only clear the state if it is still ours.
    if state["process"] is proc:
        state["process"] = None
        state["port"] = None
        state["mode"] = None
    return {"stopped": True}


@app.get("/api/bridge/status")
async def bridge_status_api() -> dict[str, Any]:
    """Return current state of the WebSocket bridge subprocess.

    Polled every few seconds by the Bridge page. Reports ``running``,
    ``pid``, mode (``playback`` / ``live``), bound port, and ``bag``, the
    path being replayed (null for a live bridge). A bridge that doesn't
    accept connections yet isn't running but ``starting``.
    """
    state = _get_bridge_state()
    proc = state["process"]
    if proc is None:
        return {"running": False}
    rc = proc.poll()
    if state.get("starting") is proc:
        return {"running": False, "starting": True, "mode": state["mode"], "port": state["port"]}
    if rc is not None:
        # Process died; clean up state so future polls don't report a ghost.
        state["process"] = None
        state["port"] = None
        state["mode"] = None
        return {"running": False, "exited": True, "return_code": rc}
    return {
        "running": True, "mode": state["mode"], "port": state["port"], "pid": proc.pid,
        "bag": state.get("bag"),
    }


@app.api_route(
    "/api/bridge/proxy/{rest_path:path}",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
)
async def bridge_proxy(rest_path: str, request: Request) -> Any:
    """Forward requests to the running bridge's REST API.

    Frontend calls `POST /api/bridge/proxy/api/playback/play` and we
    relay it to `http://127.0.0.1:9090/api/playback/play` so the user
    never needs to know about the bridge's real port.
    """
    import httpx
    from starlette.responses import Response

    state = _get_bridge_state()
    proc = state["process"]
    if proc is None or proc.poll() is not None:
        raise HTTPException(503, "Bridge not running — start it first.")

    port = state["port"]
    url = f"http://127.0.0.1:{port}/{rest_path}"
    method = request.method
    body = await request.body()
    params = dict(request.query_params)

    async with httpx.AsyncClient(timeout=_BRIDGE_PROXY_TIMEOUT_S) as client:
        try:
            resp = await client.request(
                method, url, content=body, params=params,
                headers={"Accept": "application/json", **{
                    h: request.headers[h] for h in ["Content-Type"] if h in request.headers}},
            )
        except httpx.TimeoutException:
            raise HTTPException(
                504,
                f"Bridge on port {port} did not respond within "
                f"{_BRIDGE_PROXY_TIMEOUT_S:g}s. It may be hung: stop and "
                f"restart it from the Bridge page.",
            )
        except httpx.TransportError as e:
            # Refused, reset, or closed without a response (bridge died
            # mid-request).
            raise HTTPException(502, f"Cannot reach bridge at {url}: {e}")

    # Log non-2xx so we can diagnose proxied failures without having to
    # sniff WebSocket frames. The bridge subprocess otherwise hides
    # behind the proxy.
    if not (200 <= resp.status_code < 300):
        logger.warning(
            "bridge proxy %s %s -> %s body=%s",
            method, url, resp.status_code, resp.content[:300],
        )

    return Response(
        content=resp.content,
        status_code=resp.status_code,
        media_type=resp.headers.get("content-type"),
    )


@app.on_event("shutdown")
def _stop_jobs_on_shutdown() -> None:
    """End a running scan after the bag it's on. Python waits for the job
    threads when it exits, so Ctrl+C waited for the whole folder."""
    from resurrector.core.jobs import get_job_manager
    get_job_manager().cancel_all()


@app.on_event("shutdown")
async def _cleanup_bridge_on_shutdown() -> None:
    """Kill the bridge subprocess when the dashboard shuts down.

    Without this, Ctrl+C on the dashboard leaves the bridge orphaned
    on port 9090 and a subsequent dashboard restart can't reclaim it.
    """
    import subprocess
    state = _get_bridge_state()
    proc = state["process"]
    if proc is None or proc.poll() is not None:
        return
    try:
        await _stop_bridge_process(proc, grace_s=3.0)
    except subprocess.TimeoutExpired:
        logger.warning("Bridge pid %s did not exit after SIGKILL", proc.pid)


# ============================================================================
# v0.4.0 power features — density, trim, transform preview, cross-bag overlay
# ============================================================================


@app.get("/api/bags/{bag_id}/density")
def get_bag_density_api(
    bag_id: int,
    bins: int = Query(default=200, ge=10, le=1000),
    topic: str | None = Query(default=None, description="Single topic; defaults to all"),
) -> dict[str, Any]:
    """Per-topic message-count histograms for the timeline ribbon.
    ``damaged`` lists the parts of the bag that can't be read, in seconds
    from its start: the counts are of the rest.

    Reuse the histogram while the recording version stays the same.
    """
    from resurrector.dashboard.cache import density_cache, file_version
    from resurrector.ingest.density import compute_density
    from resurrector.ingest.parser import parse_bag

    bag = _indexed_bag(bag_id)
    if topic is not None and topic not in {t["name"] for t in bag["topics"]}:
        raise HTTPException(404, f"Topic '{topic}' not found")

    version = file_version(bag["path"], require_change_time=True)
    cache_key = (bag_id, bag["path"], bins, topic, version) if version else None
    cached = density_cache.get(cache_key)
    if cached is not None:
        return cached

    topics = None if topic is None else [topic]

    def read(start: float | None, end: float | None) -> dict[str, dict]:
        window = [None if sec is None else parse_bag(bag["path"]).get_metadata().start_time_ns + sec_to_ns(sec)
                  for sec in (start, end)]
        return compute_density(bag["path"], topics, bins, *window)

    (result, *others), damaged = _around_damage(read, None, None)
    for part in others:
        for name, counted in part.items():
            result[name]["bins"] = [a + b for a, b in zip(result[name]["bins"], counted["bins"])]
            result[name]["total"] += counted["total"]
    response = {"bag_id": bag_id, "bins": bins, "density": result, "damaged": damaged}
    density_cache.set(cache_key, response)
    return response


@app.post("/api/bags/{bag_id}/trim")
def trim_bag_api(bag_id: int, payload: dict[str, Any]) -> dict[str, Any]:
    """Trim a time range from a bag and export to MCAP / Parquet / CSV / etc.

    Body:
      {
        "start_sec": 1.0,
        "end_sec": 3.0,
        "topics": ["/imu/data", "/joint_states"],
        "format": "mcap" | "parquet" | "csv" | "hdf5" | "numpy" | "zarr" | "mp4",
        "output_path": "/path/to/output",
        "overwrite": false
      }

    ``output_path`` is the file for mcap, mp4 and one topic of a table
    format (``clip.csv``), else a folder that gets one file per topic (see
    ``trim_target``). The answer's ``output`` is what was written, with
    ``skipped_topics`` and ``fields_left_out`` as the export route gives them.

    409 (``output_in_use``) when that file is there, or the folder holds an
    export of anything but this part of this bag; ``overwrite`` goes ahead. Columns that fail to serialize return
    422 (see ``_export_error_handler``).
    """
    from resurrector.core.trim import trim_to_format

    required = "start_sec", "end_sec", "topics", "format", "output_path"
    payload = fields(payload, *required, "overwrite")
    if missing := sorted(set(required) - set(payload)):
        raise HTTPException(400, f"Missing required fields: {missing}")

    try:
        start_sec = float(payload["start_sec"])
        end_sec = float(payload["end_sec"])
    except (TypeError, ValueError):
        raise HTTPException(400, "start_sec and end_sec must be numbers")

    topics_in = payload["topics"]
    if not isinstance(topics_in, list) or not all(isinstance(t, str) for t in topics_in):
        raise HTTPException(400, "'topics' must be a list of strings")
    if not topics_in:
        raise HTTPException(400, "'topics' must contain at least one topic")

    format_str = text_field(payload, "format")
    one_file = format_str in ("mcap", "mp4")
    output_path = _output_path(text_field(payload, "output_path"), "a file name" if one_file else "an output folder",
                               own=_jupyter_folder())
    if one_file and output_path.is_dir():
        raise HTTPException(400, f"{output_path} is a folder. Add a file name.")

    bag = _indexed_bag(bag_id)
    overwrite = _flag(payload, "overwrite")

    try:
        with _core_notes() as said:
            result_path = trim_to_format(
                source_path=bag["path"],
                output_path=output_path,
                start_sec=start_sec,
                end_sec=end_sec,
                topics=topics_in,
                format=format_str,
                overwrite=overwrite,
            )
    except UndecodableTopicError:
        raise  # 422, see _undecodable_handler
    except DamagedBagError as e:
        raise HTTPException(400, (
            f"The bag's data from {sec_text(e.start_sec, 3)} s to {sec_text(e.end_sec, 3)} s is damaged. "
            f"Choose a start and end that leave it out." if e.before or e.after else _bag_error_text(e)))
    except ValueError as e:
        raise HTTPException(400, str(e))
    except OSError as e:
        raise _export_problem(e, output_path, bag["path"])
    except ImportError as e:
        raise _capability_unavailable(e)
    left = _trim_leftovers(bag["path"], result_path, topics_in, format_str, start_sec, end_sec)
    return {
        "bag_id": bag_id,
        "format": format_str,
        "start_sec": start_sec,
        "end_sec": end_sec,
        "output": str(result_path),
        **left,
        "notes": said.notes(left),
    }


@app.post("/api/transforms/preview")
def preview_transform_api(payload: dict[str, Any]) -> dict[str, Any]:
    """Apply a transform to one topic column and return downsampled values.

    Body shape — two modes:

      Common menu:
      {"bag_id": 1, "topic": "/imu/data", "column": "linear_acceleration.x",
       "op": "derivative", "params": {}, "max_points": 1000}

      Expression:
      {"bag_id": 1, "topic": "/imu/data", "expression": "pl.col(\\"x\\")*2",
       "max_points": 1000}

    ``data`` has the result as rows and ``t_sec`` each row's time in seconds
    from the bag's start; past ``max_points`` messages they are the lowest
    and highest values of each time bucket. ``start_sec`` and ``end_sec``
    (seconds from the bag's start, either can be left out) return that part
    of the result; it is still computed from the topic's first message on, so
    an integral or a filter has the value it has on the whole. ``head`` is
    the first 8 messages' results. An aggregate returns ``scalar`` and no rows.
    ``exact`` has either one as text where they are integers a JavaScript
    number can't hold, ``{label: [...]}``.
    ``recorded`` is true when the result is one of the topic's columns as it is.
    Whatever is wrong with the expression comes back as a 400 that says what to
    change.
    """
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.streaming import silence_ns, stream_series
    from resurrector.core.transforms import (
        apply_polars_expression,
        apply_transform,
    )

    payload = fields(payload, "bag_id", "topic", "op", "column", "params", "expression", "max_points", "start_sec",
                     "end_sec")
    if "op" in payload and "expression" in payload:
        raise HTTPException(400, "Provide either 'op' (menu) or 'expression', not both.")
    bag_id = payload.get("bag_id")
    topic = text_field(payload, "topic")
    if bag_id is None or not topic:
        raise HTTPException(400, "'bag_id' and 'topic' are required")
    max_points = _whole(payload.get("max_points", 1000), "max_points", 3, 1_000_000)
    params = payload.get("params") or {}
    if not isinstance(params, dict):
        raise HTTPException(400, "'params' must be an object, such as {\"window\": 5}")

    bag = _indexed_bag(_whole(bag_id, "bag_id"))
    bf = BagFrame(bag["path"])
    view = _topic_view(bf, topic)
    if not view.message_count:
        raise HTTPException(400, f"{topic} has no messages in this bag.")
    start_sec, end_sec = payload.get("start_sec"), payload.get("end_sec")
    try:
        window = None if start_sec is None and end_sec is None else bf.time_slice(start_sec, end_sec)
    except ValueError as e:
        raise HTTPException(400, str(e))
    # Stateful transforms (derivative, integral, rolling) and free
    # expressions need the whole column, so this can't stream; big topics
    # are refused with what to do instead.
    try:
        with _core_notes() as said:
            df = view.to_polars()
    except LargeTopicError as e:
        raise HTTPException(
            413,
            f"Transform preview is only supported for topics under "
            f"{e.threshold:,} messages. {e.topic_name!r} has "
            f"{e.message_count:,}. In Python, "
            f"apply_transform(bf[{e.topic_name!r}].to_polars(force=True), ...) gives the whole "
            f"result, with all of the topic in memory. Chunk by chunk it would start again in each.",
        )

    label = "result"
    try:
        if "op" in payload:
            column = text_field(payload, "column")
            if not column:
                raise HTTPException(400, "'column' is required for menu transforms")
            result = apply_transform(df, column, text_field(payload, "op"), **params)
            label = result.name
        elif "expression" in payload:
            result = apply_polars_expression(df, text_field(payload, "expression"), alias=label)
        else:
            raise HTTPException(400, "Provide either 'op' (menu) or 'expression'")
    except (ValueError, TypeError) as e:  # TypeError: a parameter the op doesn't take
        raise HTTPException(400, str(e))

    response: dict[str, Any] = {
        "topic": topic, "label": label, "total": df.height,
        "recorded": any(df[c].equals(result) for c in df.columns
                        if df[c].dtype == result.dtype or df[c].dtype.is_integer() and result.dtype.is_integer()),
        "notes": said.notes({}),
    }
    start_ns = int(bf.metadata.start_time_ns or 0)
    # An aggregate (a mean, a count) is one value for the topic, not a line.
    if len(result) == 1 and df.height != 1:
        return {
            **response, "downsampled": False, "scalar": _plain_value(result[0]), "data": [],
            "exact": exact_integers(pl.DataFrame({label: result})),
        }
    if len(result) != df.height:
        raise HTTPException(
            400,
            f"This expression gives {len(result):,} values for the topic's {df.height:,} messages, so "
            f"they have no times to be drawn at. To keep only some values, blank the others: "
            f'pl.when(pl.col("a") > 0).then(pl.col("a")). Or reduce it to one value, with .mean() or .len().',
        )
    if not (result.dtype.is_numeric() or result.dtype in (pl.Boolean, pl.Null)):
        raise HTTPException(
            400,
            f"This expression gives {_dtype_words(result.dtype)}, not numbers, so it can't be drawn. "
            f"Compare or convert it, for example .is_not_null() or .str.len_chars().",
        )
    table = pl.DataFrame({"timestamp_ns": df["timestamp_ns"], label: result})
    if window is not None:
        after = pl.lit(True) if window._start_ns is None else pl.col("timestamp_ns") >= window._start_ns
        before = pl.lit(True) if window._end_ns is None else pl.col("timestamp_ns") < window._end_ns
        table = table.filter(after & before)
        response["total"] = table.height
    head = table.head(8)
    exact = exact_integers(head.select(label))
    table = table.cast({label: pl.Float64})
    t, v = stream_series(
        [table], max_points=max_points, message_count=table.height,
        time_range=(table["timestamp_ns"].min() or 0, table["timestamp_ns"].max() or 0),
        gap_ns=silence_ns(view),
    ).get(label, (np.array([], dtype=np.int64), np.array([])))
    line = series_json({label: (t, v)}, start_ns)[label]
    return {
        **response,
        "downsampled": table.height > max_points,
        "t_sec": line["t"],
        # The first messages as they are, for a table under the chart.
        "head": [
            {"t_sec": s, label: value} for s, value in zip(
                bag_seconds(head["timestamp_ns"], start_ns).tolist(),
                json_floats(table[label][:8].to_numpy()),
            )
        ],
        "exact": exact,
        "data": [{"timestamp_ns": ts, label: value} for ts, value in zip(t.tolist(), line["v"])],
    }


def _plain_value(value: Any) -> Any:
    """One polars value for JSON: a number, text, bool or None as it is, the rest as text."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value if value is None or isinstance(value, (bool, int, float, str)) else str(value)


def _dtype_words(dtype: pl.DataType) -> str:
    if dtype == pl.String:
        return "text"
    if dtype.is_nested():
        return "lists or groups of values"
    return f"{str(dtype).lower()} values"


_MAX_OFFSET_SEC = 1e9  # 30 years: a clock time typed as an offset


@app.post("/api/compare/topics")
def compare_topics_api(payload: dict[str, Any]) -> dict[str, Any]:
    """Cross-bag overlay: same topic on N bags, aligned by relative time.

    Body:
      {
        "bag_ids": [1, 2, 3],
        "topic": "/imu/data",
        "offsets_sec": [0.0, 1.5, 0.0],   // optional, defaults to zeros
        "labels": ["a", "b", "c"],         // optional, defaults to each bag's "label"
        "max_points_per_bag": 2000,         // optional
        "layout": "rows",                   // optional: "rows" | "series"
        "diff": "linear_acceleration.x"     // optional, with two bags and "series"
      }

    Returns rows in long format with bag_label + relative_t_sec columns,
    ready for one Plotly trace per bag. ``layout: "series"`` returns
    ``series`` instead: per bag, in the order asked for, each numeric
    column's ``t`` (seconds from that bag's start, plus its offset) and
    ``v``, with every point at the time it was recorded. ``diff`` adds
    ``diff``: the second bag minus the first in that column, ``null`` where
    either has no data.
    """
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.cross_bag import (
        align_bags_by_offset, difference_of_bags, series_of_bags, unique_labels,
    )
    from resurrector.ingest.parser import peeking

    payload = fields(payload, "bag_ids", "topic", "offsets_sec", "labels", "max_points_per_bag", "layout", "diff")
    bag_ids = payload.get("bag_ids")
    topic = text_field(payload, "topic")
    if not isinstance(bag_ids, list) or not bag_ids:
        raise HTTPException(400, "'bag_ids' must be a non-empty list of bag IDs")
    bag_ids = [_whole(i, "bag_ids") for i in bag_ids]
    if not topic:
        raise HTTPException(400, "'topic' is required")
    offsets_sec = payload.get("offsets_sec")
    if offsets_sec is not None and not (
        isinstance(offsets_sec, list) and len(offsets_sec) == len(bag_ids)
        and all(type(s) in (int, float) and abs(s) <= _MAX_OFFSET_SEC for s in offsets_sec)
    ):
        raise HTTPException(400, "'offsets_sec' must be a list with a number of seconds for each bag")
    labels = payload.get("labels")
    if labels and not (
        isinstance(labels, list) and len(labels) == len(bag_ids) and all(isinstance(s, str) for s in labels)
    ):
        raise HTTPException(400, "'labels' must be a list with a name for each bag")
    max_points_per_bag = _whole(payload.get("max_points_per_bag", 2000), "max_points_per_bag", 1, 1_000_000)
    layout = payload.get("layout", "rows")
    if layout not in ("rows", "series"):
        raise HTTPException(400, "'layout' must be 'rows' or 'series'")
    diff = text_field(payload, "diff")
    if diff and (len(bag_ids) != 2 or layout != "series"):
        raise HTTPException(400, "'diff' compares two bags, with layout 'series'")

    index = _get_index()
    try:
        indexed = index.bag_paths()
    finally:
        index.close()
    for bid in bag_ids:
        if bid not in indexed:
            raise _no_such_bag(bid)
    paths = [indexed[bid] for bid in bag_ids]
    # The names the pages list the bags under, unless one was picked twice.
    names = dict(zip(indexed, unique_labels(list(indexed.values()), extension=True)))
    picked = [names[bid] for bid in bag_ids]
    if labels:
        resolved_labels = list(labels)
    elif len(set(picked)) == len(picked):
        resolved_labels = picked
    else:
        resolved_labels = unique_labels(paths, extension=True)

    notes = []

    def of_each_bag(read, without) -> list[Any]:
        """``read([path], [offset], [label])`` of each, its notes under its name.
        ``without(path, offset)`` for one where no message decodes, if another has some."""
        got, failed = [], []
        for path, offset, label in zip(paths, offsets_sec or [0.0] * len(paths), resolved_labels):
            with _core_notes() as said:
                try:
                    got.append(read([path], [offset], [label]))
                    said_here = said.notes({})
                except DecodeFailedError as e:
                    failed.append(e)
                    if len(failed) == len(paths):
                        raise
                    got.append(without(path, offset))
                    said_here = [str(e)]
            notes.extend(n if n.startswith(label) else f"{label}: {n}" for n in said_here)
        return got

    try:
        if layout == "series":
            bags = [line for [line] in of_each_bag(
                lambda path, offset, _: series_of_bags(path, topic, offset, max_points_per_bag),
                lambda path, offset: [({}, 0, offset, BagFrame(path)[topic].message_count)])]
            extra = {}
            if diff:
                with peeking():  # the same messages again
                    t, v = difference_of_bags(
                        *paths, topic, diff, tuple(offsets_sec or (0.0, 0.0)), max_points_per_bag)
                extra["diff"] = {"column": diff, "t": t.tolist(), "v": json_floats(v)}
            return JSONResponse({
                **extra,
                "topic": topic,
                "bag_ids": bag_ids,
                "labels": resolved_labels,
                "series": [
                    series_json(lines, start_ns, shift_sec=offset) for lines, start_ns, offset, _ in bags
                ],
                "totals": [n for *_, n in bags],
                "downsampled": [n > max_points_per_bag for *_, n in bags],
                "notes": notes,
            })
        tables = of_each_bag(lambda path, offset, label: align_bags_by_offset(
            path, topic, offset, label, max_points_per_bag), lambda *_: pl.DataFrame())
        df = concat_chunks([t for t in tables if t.height] or [t for t in tables if t.width][:1])
    except (UndecodableTopicError, UnreadableBagError):
        raise  # their own handlers say which topic or bag, and why
    except ValueError as e:
        raise HTTPException(400, str(e))
    return {
        "topic": topic,
        "bag_ids": bag_ids,
        "labels": resolved_labels,
        "columns": df.columns,
        "data": df.to_dicts(),
        "notes": notes,
    }


# Serve static frontend files
# ---------------------------------------------------------------------------
# 3D scene endpoints (Option 3 / v0.5.0)
# ---------------------------------------------------------------------------


_MARKER_TYPES = ("/Marker", "/MarkerArray")
_SCENE_SEC = Query(
    default=None, ge=-_MAX_OFFSET_SEC, le=_MAX_OFFSET_SEC,
    description="Target time in seconds from the bag's start, instead of time_ns")


def _scene_time(start_ns: int, time_ns: int | None, t_sec: float | None) -> int | None:
    """The time a scene is asked for, or None. The page has seconds from the
    bag's start: a browser's numbers round a recorded time in nanoseconds,
    half of them to one before the bag began, where no transform is known."""
    if t_sec is None:
        return time_ns
    if time_ns is not None:
        raise HTTPException(422, "Give the time to look for as t_sec or time_ns, not both")
    return start_ns + round(t_sec * 1e9)


def _nearest_message(bf, topic: str, at: int | None):
    """The topic's message nearest to ``at``, its first without a time, or None."""
    nearest = None
    # Times only: decoding every cloud on the way takes seconds.
    for _, ts, _ in bf._parser.iter_sizes([topic]):  # noqa: SLF001
        if nearest is not None and (at is None or abs(ts - at) > abs(nearest - at)):
            break  # they are in time order: the ones after it are further away
        nearest = ts
    if nearest is None:
        return None
    found = bf._parser.read_messages(topics=[topic], start_time_ns=nearest, end_time_ns=nearest + 1)  # noqa: SLF001
    return next((msg for msg in found if msg.raw_data is not None), None)


_TRANSFORM_LOGS: "OrderedDict[tuple, Any]" = OrderedDict()  # of the last few files
_TRANSFORM_LOGS_LOCK = threading.Lock()


def _transforms_at(bf, time_ns: int) -> dict[str, Any]:
    """The bag's transforms at a time, for the page."""
    from resurrector.core.scene import TransformLog
    from resurrector.ingest.parser import _file_key

    with open(bf._parser.path, "rb") as f:  # noqa: SLF001
        key = _file_key(f)
    with _TRANSFORM_LOGS_LOCK:
        log = _TRANSFORM_LOGS[key] = _TRANSFORM_LOGS.pop(key, None) or TransformLog(bf._parser)  # noqa: SLF001
        while len(_TRANSFORM_LOGS) > 4:
            _TRANSFORM_LOGS.popitem(last=False)
    try:
        return {**log.at(time_ns).to_dict(time_ns), "left_out": log.left_out}
    except ValueError as e:
        raise HTTPException(422, str(e)) from e


def _transforms_then(bf, msg) -> dict[str, Any]:
    """What a cloud or marker is placed with: ``t_sec``, when it was recorded, and
    the ``transforms`` of that time, None when they can't be read (/scene/tf-tree says why)."""
    try:
        transforms = _transforms_at(bf, msg.timestamp_ns)
    except (HTTPException, ResurrectorError):
        transforms = None
    return {"t_sec": bag_seconds(msg.timestamp_ns, bf.metadata.start_time_ns), "transforms": transforms}


@app.get("/api/bags/{bag_id}/scene/tf-tree")
def get_scene_tf_tree(
    bag_id: int, time_ns: int | None = None, t_sec: float | None = _SCENE_SEC,
) -> dict[str, Any]:
    """Resolve the TF tree at a given timestamp.

    Returns frames, root frames, and one resolved transform per known
    edge: the latest recorded by then. A static frame's first valid calibration
    applies from the start of the recording and subsequent changes from
    their recording times. ``ignored`` counts, for each child
    frame, the ones left out for NaN or infinite numbers, ``failed`` the
    messages that didn't decode (what is there of one that was cut short is
    used), and ``left_out``
    names the topics that aren't read, like ``/robot1/tf``. The time defaults
    to the bag's end. Pass ``t_sec`` (seconds from the bag's start) or
    ``time_ns`` for time-anchored scrubbing. Unknown bag → 404; bag with no /tf or /tf_static →
    empty tree (200 OK).
    """
    bag = _indexed_bag(bag_id)
    from resurrector.core.bag_frame import BagFrame

    bf = BagFrame(bag["path"])
    time_ns = _scene_time(bf.metadata.start_time_ns, time_ns, t_sec)
    return _transforms_at(bf, bf.metadata.end_time_ns if time_ns is None else int(time_ns))


@app.get("/api/bags/{bag_id}/scene/pointcloud")
def get_scene_pointcloud(
    bag_id: int,
    topic: str = Query(..., description="PointCloud2 topic name, e.g. /lidar/points"),
    time_ns: int | None = None,
    t_sec: float | None = _SCENE_SEC,
    max_points: int = Query(default=20_000, ge=10, le=200_000),
) -> dict[str, Any]:
    """Return the decoded (x, y, z) points of one PointCloud2 message.

    Picks the message nearest to ``t_sec`` (seconds from the bag's start) or
    ``time_ns``, or the first message if unspecified. Decimates to at most ``max_points`` to keep wire size
    bounded — a 200k-point sweep at ~12 bytes/point is already 2.4 MB.

    Returns ``{frame_id, time_ns, t_sec, transforms, n_points, n_recorded, points: [[x,y,z],...]}``;
    ``n_recorded`` counts complete points, including NaN and infinite returns.
    ``n_points`` counts the finite points sent after thinning.
    ``transforms`` is what ``/scene/tf-tree`` gives for the message's own time.
    """
    bag = _indexed_bag(bag_id)
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.scene import decode_pointcloud2_xyz, pointcloud2_meta_from_fields, thinned

    bf = BagFrame(bag["path"])
    kind = next((ti.message_type for ti in bf.metadata.topics if ti.name == topic), None)
    if kind is None:
        raise HTTPException(404, f"Topic {topic!r} not found")
    if not kind.endswith("/PointCloud2"):
        raise HTTPException(400, f"Topic {topic!r} isn't a point cloud (type: {kind})")

    msg = _nearest_message(bf, topic, _scene_time(bf.metadata.start_time_ns, time_ns, t_sec))
    if msg is None:
        raise HTTPException(404, f"No PointCloud2 messages on {topic!r}")
    try:
        meta = pointcloud2_meta_from_fields(msg.data)
    except KeyError:
        raise HTTPException(422, f"The message on {topic!r} at this time is damaged: "
                                 f"{msg.data.get('_error') or 'it has no points'}")
    recorded = meta.recorded_points(msg.raw_data)
    there = max(0, len(msg.raw_data) - meta.data_offset)
    cut = {} if there >= meta.data_length else {
        "warning": f"This message was cut short: {there:,} of its {meta.data_length:,} bytes of points are there"}
    cloud = decode_pointcloud2_xyz(msg.raw_data, meta)
    if cloud is None:
        return {
            "frame_id": meta.frame_id,
            "time_ns": msg.timestamp_ns,
            **_transforms_then(bf, msg),
            "n_points": 0,
            "n_recorded": recorded,
            "points": [],
            **(cut or {"warning": "No xyz float32 fields found — non-standard layout"}),
        }
    pts = thinned(cloud, max_points)
    return {
        "frame_id": meta.frame_id,
        "time_ns": msg.timestamp_ns,
        **_transforms_then(bf, msg),
        "n_points": len(pts),
        "n_recorded": recorded,
        "points": pts.tolist(),
        **cut,
    }


@app.get("/api/bags/{bag_id}/scene/topics")
def list_scene_topics(bag_id: int) -> dict[str, Any]:
    """Categorize bag topics by their relevance to the 3D scene viewer.

    Returns ``{tf, tf_static, pointclouds, images, markers}`` lists so
    the frontend can show only the topics the viewer can actually
    consume, and ``silent``, those of them without a message.
    """
    from resurrector.ingest.frame_index import IMAGE_TOPIC_TYPES

    bag = _indexed_bag(bag_id)
    topics = bag.get("topics") or []
    out: dict[str, list[str]] = {
        "tf": [], "tf_static": [], "pointclouds": [],
        "images": [], "markers": [],
    }
    for t in topics:
        name = t["name"]
        mtype = t.get("message_type", "")
        if name == "/tf":
            out["tf"].append(name)
        elif name == "/tf_static":
            out["tf_static"].append(name)
        elif mtype.endswith("/PointCloud2"):
            out["pointclouds"].append(name)
        elif mtype in IMAGE_TOPIC_TYPES:
            out["images"].append(name)
        elif mtype.endswith(_MARKER_TYPES):
            out["markers"].append(name)
    listed = {name for names in out.values() for name in names}
    out["silent"] = [t["name"] for t in topics if t["name"] in listed and not t["message_count"]]
    return out


@app.get("/api/bags/{bag_id}/scene/camera-frame-at")
def get_camera_frame_at(
    bag_id: int,
    topic: str = Query(..., description="Image topic name"),
    time_ns: int | None = Query(default=None, description="Target timestamp ns"),
    t_sec: float | None = _SCENE_SEC,
    frame: int | None = Query(
        default=None, ge=0, description="A frame's number, counted from 0, to get its time instead"),
) -> dict[str, Any]:
    """Return the frame_index nearest to ``time_ns`` (or ``t_sec``) for an image
    topic, or the time of frame number ``frame``.

    Used by the SceneViewer's camera-image overlay to keep the displayed
    frame synced to the time slider. Frontend then fetches the actual
    image bytes via the existing ``/topics/{name}/frame/{idx}`` endpoint
    so we don't double-pay the JPEG-encode cost when the frame is cached.

    Returns ``{frame_index, frame_time_ns, t_sec, dt_ns, frames}`` (t_sec =
    the frame's time in seconds from the bag's start, dt_ns = signed
    difference frame_time - target_time, useful for "frame is N ms old"
    UI hints, frames = how many the topic has, without those in damaged
    parts of the bag).
    """
    if sum(given is not None for given in (time_ns, t_sec, frame)) != 1:
        raise HTTPException(422, "Give the time to look for as t_sec or time_ns, or a frame number as frame")
    from resurrector.dashboard.cache import get_frame_build_lock
    from resurrector.ingest.frame_index import (
        IMAGE_TOPIC_TYPES, build_frame_offsets,
    )

    index = _get_index()
    try:
        bag = index.get_bag(int(bag_id))
        if bag is None:
            raise _no_such_bag(bag_id)
        topic_info = next(
            (t for t in bag.get("topics", []) if t["name"] == topic), None,
        )
        if topic_info is None:
            raise HTTPException(404, f"Topic {topic!r} not found")
        if topic_info["message_type"] not in IMAGE_TOPIC_TYPES:
            raise HTTPException(
                400, f"Topic {topic!r} is not an image topic "
                     f"(type: {topic_info['message_type']})",
            )

        # Lazy-build the frame offsets if not already indexed
        with get_frame_build_lock(int(bag_id), topic):
            if not index.has_frame_offsets(int(bag_id), topic):
                build_frame_offsets(index, int(bag_id), bag["path"], topics=[topic])

        bag_start = int(bag["start_time_ns"] or 0)
        frames = index.count_frames(int(bag_id), topic)
        if frame is not None:
            time_ns = index.get_frame_timestamp(int(bag_id), topic, frame)
            if time_ns is None:
                raise HTTPException(404, _no_such_frame(topic, frame, frames, topic_info["message_count"]))
            return {"frame_index": frame, "frame_time_ns": time_ns, "t_sec": bag_seconds(time_ns, bag_start),
                    "dt_ns": 0, "frames": frames}
        time_ns = _scene_time(bag_start, time_ns, t_sec)

        # Direct DuckDB query: pick the row with smallest |timestamp - target|
        with index._lock:
            row = index.conn.execute(
                """
                SELECT frame_index, timestamp_ns
                FROM frame_offsets
                WHERE bag_id = ? AND topic = ?
                ORDER BY ABS(timestamp_ns - ?) ASC
                LIMIT 1
                """,
                [int(bag_id), topic, int(time_ns)],
            ).fetchone()
        if row is None:
            raise HTTPException(404, f"No frames indexed for topic {topic!r}")
        frame_index, frame_ts = row
        return {
            "frame_index": int(frame_index),
            "frame_time_ns": int(frame_ts),
            "t_sec": bag_seconds(int(frame_ts), bag_start),
            "dt_ns": int(frame_ts - int(time_ns)),
            "frames": frames,
        }
    finally:
        index.close()


@app.get("/api/bags/{bag_id}/scene/markers")
def get_scene_markers(
    bag_id: int,
    topic: str = Query(..., description="Marker or MarkerArray topic name"),
    time_ns: int | None = None,
    t_sec: float | None = _SCENE_SEC,
    max_points: int = Query(default=20_000, ge=10, le=200_000),
) -> dict[str, Any]:
    """Return the decoded markers from one Marker / MarkerArray message.

    Picks the message nearest to ``t_sec`` (seconds from the bag's start) or
    ``time_ns``, or the first message if unspecified. Auto-detects whether the topic is `Marker` (returns
    a single-element list) or `MarkerArray` (returns the full list). When their
    points are more than ``max_points``, whole lines, triangles or cubes are
    left out evenly; ``n_points`` is what each marker had. Of a message that was
    cut short, the markers before that, with a ``warning``.

    Returns ``{topic, time_ns, t_sec, transforms, n_messages, n_markers, markers: [...]}``;
    ``transforms`` is what ``/scene/tf-tree`` gives for the message's own time
    and ``n_messages`` how many the topic has.
    """
    bag = _indexed_bag(bag_id)
    from resurrector.core.bag_frame import BagFrame

    bf = BagFrame(bag["path"])
    topic_info = next(
        (ti for ti in bf.metadata.topics if ti.name == topic), None,
    )
    if topic_info is None:
        raise HTTPException(404, f"Topic {topic!r} not found")
    if not topic_info.message_type.endswith(_MARKER_TYPES):
        raise HTTPException(400, f"Topic {topic!r} has no markers (type: {topic_info.message_type})")

    msg = _nearest_message(bf, topic, _scene_time(bf.metadata.start_time_ns, time_ns, t_sec))
    if msg is None:
        raise HTTPException(404, f"No marker messages on {topic!r}")

    from resurrector.core.scene import markers_for_page, parse_marker, parse_marker_array

    markers, cut = [msg.data["marker"]] if "marker" in msg.data else msg.data.get("markers"), {}
    if "_cut_short" in msg.data:
        array = topic_info.message_type.endswith("Array")
        there = parse_marker_array(msg.raw_data) if array else [parse_marker(msg.raw_data)]
        markers = [m.to_dict() for m in there if m is not None] or None
        cut = {"warning": "This message was cut short: only what is there of its markers is drawn"}
    if markers is None:
        raise HTTPException(422, f"The message on {topic!r} at this time is damaged: "
                                 f"{msg.data.get('_error') or 'it has no markers'}")
    if not all("type_name" in m for m in markers):
        raise HTTPException(422, f"The markers on {topic!r} can't be drawn: the bag's own definition of them lacks a "
                                 "field that a ROS 2 marker has")
    return {
        "topic": topic,
        "time_ns": msg.timestamp_ns,
        **_transforms_then(bf, msg),
        "n_messages": topic_info.message_count,
        "n_markers": len(markers),
        "markers": markers_for_page(markers, max_points),
        **cut,
    }


@app.get("/api/scene/urdf")
def get_urdf_file(path: str) -> Any:
    """Serve a URDF file from a sandboxed location for the SceneViewer.

    Path validation: must resolve under one of the allowed roots
    (RESURRECTOR_ALLOWED_ROOTS or the safe default set). Refuses
    symlinks pointing outside the sandbox. URDF files are typically
    small (< 1 MB), so we read into memory and return as text.

    Returns the raw URDF XML with Content-Type ``application/xml``.
    The frontend's urdf-loader parses the string client-side and walks
    relative `<mesh filename="…">` references via the loader's package://
    resolver — those mesh files would need a separate endpoint or to be
    inlined; v0.6.0 supports primitive-shape URDFs (box / cylinder /
    sphere) without external mesh assets.
    """
    try:
        resolved = _validate_path(path)
    except HTTPException:
        raise
    if not resolved.exists() or not resolved.is_file():
        raise HTTPException(404, f"URDF file not found: {path}")
    if resolved.suffix.lower() not in (".urdf", ".xml"):
        raise HTTPException(400, "Only .urdf or .xml files are accepted")
    if resolved.stat().st_size > 5 * 1024 * 1024:  # 5 MB cap
        raise HTTPException(413, "URDF file exceeds 5 MB cap")
    try:
        text = resolved.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        raise HTTPException(400, "URDF file is not valid UTF-8")
    return {"urdf": text, "path": str(resolved)}


@app.get("/api/bags/{bag_id}/scene/urdf-from-bag")
def get_urdf_from_bag(bag_id: int, topic: str = "/robot_description") -> Any:
    """Try to extract a URDF string from a bag's `/robot_description` topic.

    Many ROS 2 bags include the URDF as a string published to a latched
    topic (commonly ``/robot_description``). If found, we return it the
    same way as ``/api/scene/urdf`` so the frontend treats both sources
    interchangeably.

    Returns 404 if the topic isn't present or no message has the URDF
    payload (we look for ``<robot`` in the decoded string field).
    """
    bag = _indexed_bag(bag_id)
    from resurrector.core.bag_frame import BagFrame
    from resurrector.ingest.parser import _decode_with
    from resurrector.ingest.ros2msg import compile_decoder

    bf = BagFrame(bag["path"])
    kind = next((ti.message_type for ti in bf.metadata.topics if ti.name == topic), None)
    if kind is None:
        raise HTTPException(
            404,
            f"Topic {topic!r} not found in bag (typical robot_description "
            f"location is /robot_description)",
        )
    string = compile_decoder("std_msgs/msg/String", "string data")
    for msg in bf._parser.read_messages(topics=[topic]):
        fields = msg.data
        if "_unparsed" in fields and kind == "std_msgs/msg/String":  # no definition in the bag
            fields = _decode_with(string, kind, msg.raw_data)
        urdf = fields.get("data")
        if isinstance(urdf, str) and "<robot" in urdf:
            return {"urdf": urdf, "topic": topic}
    raise HTTPException(
        404,
        f"No URDF-like message found on {topic!r} (no <robot tag in payloads)",
    )


_static_dir = Path(__file__).parent / "static"
if _static_dir.exists():
    # SPA fallback: any path that isn't a real file in /static gets
    # index.html so React Router can resolve it client-side. Without
    # this, /help / /search / /datasets etc. all 404 on direct
    # navigation or page reload — they only work via in-app Link clicks.
    # /api/* routes are registered above this mount, so they keep
    # their normal handlers.
    from starlette.exceptions import HTTPException as _StarletteHTTPException

    class _SPAStaticFiles(StaticFiles):
        async def get_response(self, path, scope):
            try:
                return await super().get_response(path, scope)
            except _StarletteHTTPException as exc:
                # A page for the browser's router. Not for a mistyped API path, or
                # a script from before an upgrade: those need their error.
                if exc.status_code == 404 and not scope["path"].startswith(("/api/", "/assets/")):
                    return await super().get_response("index.html", scope)
                raise

    app.mount("/", _SPAStaticFiles(directory=str(_static_dir), html=True), name="static")
else:
    @app.get("/")
    async def root():
        """Fallback root response when the React frontend bundle isn't built.

        In a normal install (pip wheel) the React SPA is mounted at /
        by StaticFiles; this handler runs only for source checkouts that
        haven't run ``npm run build``.
        """
        return {
            "message": "RosBag Resurrector API",
            "docs": "/docs",
            "note": "Frontend not built. Run from the dashboard/app directory: npm run build",
        }
