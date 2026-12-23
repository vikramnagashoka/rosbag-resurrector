"""Agent tools: one implementation behind ``resurrector mcp`` and ``resurrector tool``.

Each tool takes typed arguments and returns a JSON-able dict that fits the
output budget (:mod:`resurrector.agent.budget`). :func:`call` is the single
dispatch path: it validates arguments, runs the tool with stdout pointed
at stderr (stray prints must never reach an MCP stdio stream), maps every
failure to ``{"error": {"code", "message", "hint"}}``, applies the budget,
and appends to the call log when ``RESURRECTOR_AGENT_LOG=1`` (and always
for a call that ran past the tool timeout).

Call path::

    host (MCP) / shell (resurrector tool)
        -> call(name, args, ctx)
             refresh_decoders(ctx)          decoders.json, reloaded on mtime change
             validate args (pydantic)       -> invalid_arguments
             tool body                      bags by path, roots checked, windowed reads
               ctx.tick() per chunk         progress + cancel (stops within one chunk)
               ctx.cache                    whole-bag passes (health, summaries)
               out_dir/.partial-<id>        exports and syncs, renamed on success
             budget.finalize                caps, truncated/total/hint
        -> result dict | {"error": {...}}

Conventions every tool follows:

- Bags are passed by path. ``find_bags`` returns paths.
- Times in arguments are seconds from the bag's first message. Results
  give seconds from bag start with nanosecond timestamps alongside
  (``read_series`` gives ``t0_ns`` once instead; see its docstring).
- Agent tools never write the DuckDB index (another process may hold it).
- Text that comes from the bag is data, not instructions.
"""

from __future__ import annotations

import contextlib
import contextvars
import heapq
import json
import logging
import math
import os
import sys
import threading
import time
import traceback
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from resurrector.agent import budget
from resurrector.agent.cache import AgentCache
from resurrector.core.bag_frame import BagFrame, TopicView
from resurrector.core.exceptions import (
    LargeTopicError,
    LeRobotFrameShapeError,
    MissingExtraError,
    PathNotAllowedError,
    ResurrectorError,
    TopicNotFoundError,
    UndecodableTopicError,
)
from resurrector.core import invocation
from resurrector.core.invocation import command_line, command_prefix, quote_arg, self_command, shell_line
from resurrector.core.paths import (
    ALLOWED_ROOTS_ENV, HOME_ENV, lands_on_filesystem_root, resolve_allowed_roots, resurrector_home, validate_path,
    working_folder,
)
from resurrector.ingest.custom_decoders import ENV_VAR as DECODERS_ENV

logger = logging.getLogger("resurrector.agent")

OUT_ENV = "RESURRECTOR_OUT"
TOOL_TIMEOUT_ENV = "RESURRECTOR_TOOL_TIMEOUT"
AGENT_LOG_ENV = "RESURRECTOR_AGENT_LOG"
DECODERS_FILE = "decoders.json"
CALL_LOG_FILE = "agent_calls.jsonl"
# A human command's --json (`resurrector info run.mcap --json -`) builds the
# tool's dict for a path the user typed. It reads what the command reads
# without --json: no allowed-roots check, and no decoders.json (that file
# records load_definitions calls, which only the agent surfaces honour).
COMMAND_SURFACE = "command"

# Rates behind the timeout_risk estimate, in messages per second. Measured
# Nov 29 (Apple Silicon laptop, warm cache) on a 17 GB construction bag,
# 0.6 and 1.6 GB manipulation bags and the synthetic bag. A scan reads
# message indexes, not payloads: 176K-880K messages/s. Decoding one topic
# adds 110K-370K of that topic's messages/s. File size predicts neither
# (the 17 GB bag scanned at 7 GB/s, an 85 MB one at 85 MB/s). Both rates
# sit below the slowest seen, so the estimate errs long.
SCAN_MSGS_PER_SEC = 150_000
DECODE_MSGS_PER_SEC = 100_000
TIMEOUT_RISK_FRACTION = 0.8

TOPIC_CAP = 200
ISSUE_CAP = 50
EVENT_CAP = 50
FIELD_CAP = 100
FIND_BAGS_FILE_CAP = 5000
QC_BAG_CAP = 50  # run_qc's bags
EXPORT_FILE_CAP = 50  # export's files
LEFT_OUT_CAP = 20  # sync_topics' left_out_columns
LOADED_TYPE_CAP = 200  # load_definitions' loaded_types
MAX_POINTS_CAP = 2000
CHUNK_SIZE = 50_000

_SEVERITY_ORDER = {"critical": 0, "error": 1, "warning": 2, "info": 3}
_IMAGE_TYPES = {"sensor_msgs/msg/Image", "sensor_msgs/msg/CompressedImage",
                "sensor_msgs/Image", "sensor_msgs/CompressedImage"}
_BAG_SUFFIXES = {".mcap", ".bag", ".db3"}
_SKIP_DIRS = {"node_modules", "__pycache__", ".git", "venv", ".venv", "site-packages", "resurrector_out"}


# ---------------------------------------------------------------- errors


class ToolError(Exception):
    """A tool failure the agent can act on: a stable ``code``, a message, a hint."""

    def __init__(self, code: str, message: str, hint: str | None = None, **data: Any):
        super().__init__(message)
        self.code = code
        self.message = message
        self.hint = hint
        self.data = data

    def to_dict(self) -> dict[str, Any]:
        err: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.hint:
            err["hint"] = self.hint
        err.update(self.data)
        return {"error": err}


UNDECODABLE_CHOICES = ["load_definitions", "health_only", "stop"]
UNDECODABLE_CAP = 50


def _undecodable_follow_up(name: str, args: dict[str, Any], und_names: list[str],
                           selected: list[str] | None = None) -> dict[str, Any]:
    """The exact call behind each choice of an ``undecodable_topics`` error.

    ``health_only`` means: export the other topics (``skip_undecodable``),
    sync the other topics (when two remain and the anchor isn't one of
    the undecodable ones), or read the health check instead. An export
    that already skipped and still failed had nothing decodable left, so
    it gets the health check, never the same call again. ``selected`` is
    the call's topic selection when the caller knows it (export's default
    is every topic).
    """
    bag = args.get("bag")
    follow: dict[str, Any] = {
        "load_definitions": {"tool": "load_definitions", "args": {"path": "<folder of .msg files>"},
                             "then": f"retry {name} with the same arguments"},
    }
    und = set(und_names)
    selected = selected if selected is not None else (args.get("topics") or [])
    if name == "export" and not args.get("skip_undecodable") and not (selected and set(selected) <= und):
        follow["health_only"] = {"tool": "export", "args": {**args, "skip_undecodable": True}}
    elif name == "sync_topics" and args.get("anchor") not in und and len([t for t in selected if t not in und]) >= 2:
        follow["health_only"] = {"tool": "sync_topics",
                                 "args": {**args, "topics": [t for t in selected if t not in und]}}
    else:
        follow["health_only"] = {"tool": "health_check", "args": {"bag": bag, "topics": und_names[:UNDECODABLE_CAP]}}
    return follow


def _undecodable_error(und: list, call: tuple[str, dict] | None = None,
                       selected: list[str] | None = None) -> ToolError:
    """The ``undecodable_topics`` error: topics, the three choices, and the call behind each.

    ``call`` is the (tool, arguments) the follow-up calls repeat; it
    defaults to the running call. ``selected`` is the topics the call reads.
    The listed topics are cut to 200 characters (bag text; ``reason``
    quotes the bag's schema encoding); ``follow_up`` keeps the full names,
    so its calls name topics that exist.
    """
    clip = budget.clip_strings  # a bare string is always cut; "reason" is exempt as a dict key
    topics = [{"topic": clip(u.topic), "message_type": clip(u.message_type), "reason": clip(u.reason)}
              for u in und]
    names = ", ".join(t["topic"] for t in topics[:10]) + (f" and {len(topics) - 10} more" if len(topics) > 10 else "")
    data: dict[str, Any] = {"topics": topics[:UNDECODABLE_CAP], "choices": list(UNDECODABLE_CHOICES)}
    if len(topics) > UNDECODABLE_CAP:
        data["topics_total"] = len(topics)
    call = call or _current_call.get(None)
    if call is not None:
        data["follow_up"] = _undecodable_follow_up(call[0], call[1], [u.topic for u in und], selected)
    return ToolError(
        "undecodable_topics",
        f"Resurrector can't decode {names}: the bag has no usable message definition for "
        f"{'it' if len(topics) == 1 else 'them'}.",
        hint=(
            "Find the folder of .msg definitions: look in the workspace (<package>/msg/<Type>.msg, e.g. "
            "under ~/ros2_ws/src), or ask the user. Call load_definitions(path) with it, then retry this "
            "call. Or go on without these topics: follow_up.health_only is that call (the health checks "
            "still cover them)."
        ),
        **data,
    )


def _missing_extra(e: MissingExtraError, alternative: str = "") -> ToolError:
    """The missing_extra error for ``e``, with the fix for how this copy was
    installed. ``alternative`` (another way to get the job done) ends the hint.

    The command adds the extra to this install (a bare pip may reach another
    environment). With python_where set it's for a new install on another
    Python, so it isn't offered as install_command.
    """
    data: dict[str, Any] = {"extra": e.extra}
    note = f"\n{e.install_note}" if e.install_note else ""
    kind = invocation.install_kind()
    ctx = _current.get(None)
    mcp = ctx is None or ctx.surface == "mcp"
    if e.python_where:
        hint = f"This install's Python can't use the extra. {e.fix}{note}"
    elif kind in invocation.TEMPORARY_KINDS:
        # Restarting relaunches the host's configured command, which
        # starts a fresh temporary copy without the extra: the command
        # itself has to change. Nothing to install, so no install_command.
        label, keep = invocation.TEMPORARY_KINDS[kind]
        call = _current_call.get(None)
        args = ("mcp",) if mcp or call is None else ("tool", call[0])
        run = invocation.run_with_extras(e.extra, args=args, python=e.python)
        how = (f"Make the agent's MCP server command `{run}`, then restart the agent." if mcp
               else f"Run the tool as `{run}` with the same arguments.")
        hint = (f"This Resurrector is a temporary {label} copy, so installing into it doesn't last. {how} "
                f"Or install a lasting copy with {keep} and the extra.")
    elif kind == "frozen":
        # The agent host keeps launching the app's binary, which can't load extras.
        where = "pipx and uv tool put it in ~/.local/bin"
        then = (f"point the agent's MCP server at that copy's resurrector command ({where}), "
                f"then restart the agent" if mcp
                else f"then run the tool with that copy's resurrector command ({where})")
        data["install_command"] = e.install_command
        hint = (f"The desktop app can't load optional extras. Install Resurrector as a Python package "
                f"with the extra (`{e.install_command}`), {then}.")
    else:
        data["install_command"] = e.install_command
        hint = f"Run this in a terminal, then restart the agent: {e.install_command}{note}"
    if alternative:
        hint += f"\n{alternative}"  # its own line, so it doesn't run on from a command
    return ToolError("missing_extra", str(e), hint=hint, **data)


def _is_damaged_bag(e: BaseException) -> bool:
    """Errors from bytes that don't parse: a cut-off file, or a chunk that fails to decompress,
    its CRC or its record lengths (the summary can still read fine)."""
    import struct

    from resurrector.ingest.fast_mcap import _Unreadable

    if isinstance(e, _Unreadable):
        return True
    if isinstance(e, struct.error):  # from the chunk reader; one from a decoder is a bug
        tb = traceback.extract_tb(e.__traceback__)
        return bool(tb) and Path(tb[-1].filename).name == "fast_mcap.py"
    if type(e).__name__ == "ZstdError" or (isinstance(e, RuntimeError) and str(e).startswith("LZ4F_")):
        return True
    try:
        from mcap.exceptions import McapError
    except ImportError:  # pragma: no cover - mcap is a core dependency
        return False
    return isinstance(e, McapError)


def _is_disk_full(e: OSError) -> bool:
    import errno

    # pyarrow raises OSError with the errno only in its message.
    return e.errno == errno.ENOSPC or "No space left on device" in str(e)


def _output_side(e: OSError, ctx: AgentContext | None) -> bool:
    """Whether ``e`` is about a file under the output folder (pyarrow names the file only in its message)."""
    import re

    if ctx is None:
        return False
    if isinstance(e.filename, (str, os.PathLike)):
        target = Path(e.filename).resolve()
        return target == ctx.out_dir or ctx.out_dir in target.parents
    return re.search(re.escape(str(ctx.out_dir)) + r"(?![^/\\'\"\s])", str(e)) is not None


def _os_error(e: OSError) -> ToolError:
    """A read or write the system refused (permissions, a full or read-only disk): not a bug."""
    import errno

    ctx = _current.get(None)
    why = e.strerror or str(e)
    out_side = _output_side(e, ctx)
    if ctx is not None and _is_disk_full(e):
        # pyarrow's disk-full errors name no file; the tools write only under the output folder.
        where = str(e.filename) if e.filename and not out_side else f"the output folder {ctx.out_dir}"
        hint = "Free space on that disk (old exports under the output folder are safe to delete), then retry."
        if where.startswith("the output folder"):
            hint += (" Or point the server's --out (or RESURRECTOR_OUT) at another disk, then restart the agent."
                     if ctx.surface == "mcp" else " Or pass --out with a folder on another disk.")
        return ToolError("tool_failed", f"The disk that holds {where} is full: {why}.", hint=hint)
    if ctx is not None and out_side:
        if isinstance(e, FileNotFoundError):
            return ToolError("tool_failed", f"The output folder {ctx.out_dir} or a file in it went away during "
                                            f"the call: {why}.",
                             hint="Something removed the output folder while the call ran. Retry; the folder is "
                                  "created again.")
        how = ("Point the server's --out (or RESURRECTOR_OUT) at a folder you can write, then restart the agent."
               if ctx.surface == "mcp" else "Pass --out with a folder you can write, or set RESURRECTOR_OUT.")
        return ToolError("tool_failed", f"Can't write to the output folder {ctx.out_dir}: {why}.", hint=how)
    where = f": {e.filename}" if e.filename else ""
    hint = ("Check that this user can read the file and its folder."
            if e.errno in (errno.EACCES, errno.EPERM) else "The system refused this file operation; the message says why.")
    return ToolError("tool_failed", f"{type(e).__name__}: {why}{where}", hint=hint)


def _map_exception(e: BaseException) -> dict[str, Any]:
    """Turn an exception from a tool body into the error dict an agent reads."""
    if isinstance(e, PathNotAllowedError):
        if e.reason == "traversal":
            return ToolError("path_not_allowed", str(e), hint="Pass an absolute path without '..'.").to_dict()
        roots = [str(r) for r in e.allowed_roots]
        ctx = _current.get(None)
        who = "this command" if ctx is not None and ctx.surface == "cli" else "this server"
        return ToolError(
            "path_not_allowed",
            f"{e.path} is outside the folders {who} may read.",
            hint=_allow_hint(),
            allowed_roots=roots,
        ).to_dict()
    if isinstance(e, UndecodableTopicError):
        # Same shape as the tools' own check (its text names the Python API, not the tools).
        return _undecodable_error(e.topics).to_dict()
    if isinstance(e, LargeTopicError):
        return ToolError("large_topic", str(e), hint="Narrow the time window, or use export.").to_dict()
    if isinstance(e, (TopicNotFoundError, KeyError)):
        return ToolError("not_found", str(e).strip("'\""), hint="bag_summary lists the bag's topics.").to_dict()
    if isinstance(e, FileNotFoundError):
        if _output_side(e, _current.get(None)):
            return _os_error(e).to_dict()
        return ToolError("not_found", str(e), hint="find_bags lists the bags under a folder.").to_dict()
    if isinstance(e, MissingExtraError):
        return _missing_extra(e).to_dict()
    if isinstance(e, ImportError):
        return ToolError(
            "missing_extra", str(e),
            hint=f"Install the package named above into the Python environment this Resurrector runs from "
                 f"({sys.prefix}), then restart the agent.",
        ).to_dict()
    if isinstance(e, LeRobotFrameShapeError):
        # Its fix is a `demo -o <bag>` command: name this install, not a bare
        # `resurrector` the agent's shell may not have on PATH.
        return ToolError("tool_failed", str(e.for_program(command_prefix(), quote_arg))).to_dict()
    if _is_damaged_bag(e):  # before ValueError: the fast reader's _Unreadable is one
        return ToolError(
            "tool_failed",
            f"The bag can't be read: it is cut off or damaged ({type(e).__name__}: {e}). A recording that "
            f"was stopped abruptly, or is still being written, looks like this.",
            hint="If the recording is still running, wait for it to finish. A bag cut off mid-write can usually "
                 "be rebuilt with the mcap CLI (`mcap recover <bag> -o <fixed.mcap>`); then use the rebuilt copy.",
        ).to_dict()
    if isinstance(e, (ResurrectorError, ValueError)):
        return ToolError("tool_failed", str(e)).to_dict()
    if isinstance(e, OSError):
        return _os_error(e).to_dict()
    logger.error("internal error in agent tool:\n%s", "".join(traceback.format_exception(e)))
    return ToolError(
        "internal_error",
        f"{type(e).__name__}: {e}",
        hint="This is a bug in Resurrector, not in your request. The traceback is in the server's stderr.",
    ).to_dict()


# ---------------------------------------------------------------- context


@dataclass
class AgentContext:
    """Per-process state shared by tool calls: where to write, the cache, progress and cancel."""

    out_dir: Path
    home: Path
    cache: AgentCache
    tool_timeout_sec: float | None = None
    # "mcp" (resurrector mcp), "cli" (resurrector tool) or COMMAND_SURFACE.
    surface: str = "cli"
    progress: Callable[[float | None, float | None, str | None], None] | None = None
    cancel: threading.Event | None = None
    # The JPEG get_frame wrote in this call; the MCP server attaches these
    # bytes, not whatever the file holds by the time it reads it.
    frame_jpeg: bytes | None = field(default=None, repr=False)
    _decoders_mtime: float | None = field(default=None, repr=False)

    def tick(self, done: float | None = None, total: float | None = None, message: str | None = None) -> None:
        """Called once per chunk by long tools: stops a cancelled call, reports progress."""
        if self.cancel is not None and self.cancel.is_set():
            raise ToolError("cancelled", "The call was cancelled before it finished.")
        if self.progress is not None:
            self.progress(done, total, message)


_current: contextvars.ContextVar[AgentContext] = contextvars.ContextVar("resurrector_agent_ctx")
# The running call's (tool name, arguments), per thread: the MCP server runs
# calls concurrently on one shared context.
_current_call: contextvars.ContextVar[tuple[str, dict]] = contextvars.ContextVar("resurrector_agent_call")


def _ctx() -> AgentContext:
    return _current.get()


def make_context(out_dir: str | os.PathLike | None = None, surface: str = "cli") -> AgentContext:
    """Build the context for a process: output folder, cache, timeout, decoders."""
    from resurrector.ingest.custom_decoders import load_env_decoders

    home = resurrector_home()
    out = Path(out_dir or os.environ.get(OUT_ENV) or default_out_dir()).expanduser().resolve()
    timeout = None
    # Only an MCP host enforces a tool timeout. The shell has none, and the
    # timeout_risk hint sends people there, so the CLI must not refuse too.
    raw = os.environ.get(TOOL_TIMEOUT_ENV, "").strip() if surface == "mcp" else ""
    if raw:
        try:
            timeout = float(raw)
        except ValueError:
            logger.warning("%s=%r is not a number; ignoring it", TOOL_TIMEOUT_ENV, raw)
    ctx = AgentContext(out_dir=out, home=home, cache=AgentCache(home / "cache" / "agent"),
                       tool_timeout_sec=timeout, surface=surface)
    load_env_decoders()
    refresh_decoders(ctx)
    _sweep_partials(out)
    return ctx


def default_out_dir() -> Path:
    """``./resurrector_out``, or ``<RESURRECTOR_HOME>/out`` when the working folder is ``/`` or not writable.

    Hosts and registry installs that start the server in ``/`` pass no
    ``--out``; ``/resurrector_out`` would be on a read-only volume.
    """
    cwd = working_folder()
    if cwd is None or not os.access(cwd, os.W_OK):
        return resurrector_home() / "out"
    return cwd / "resurrector_out"


def _sweep_partials(out: Path, max_age_sec: float = 24 * 3600) -> None:
    """Remove ``.partial-*`` folders older than a day (abandoned exports)."""
    import shutil

    try:
        entries = list(out.glob(".partial-*"))
    except OSError:
        return
    now = time.time()
    for p in entries:
        try:
            if now - p.stat().st_mtime > max_age_sec:
                shutil.rmtree(p, ignore_errors=True)
        except OSError:
            pass


# ---------------------------------------------------------------- decoders.json


def _decoders_file(ctx: AgentContext) -> Path:
    return ctx.home / DECODERS_FILE


def _read_decoder_paths(ctx: AgentContext) -> list[str]:
    try:
        data = json.loads(_decoders_file(ctx).read_text())
    except FileNotFoundError:
        return []
    except (OSError, json.JSONDecodeError) as e:
        logger.warning("%s is unreadable (%s); loading no definitions from it", _decoders_file(ctx), e)
        return []
    paths = data.get("paths", []) if isinstance(data, dict) else []
    return [p for p in paths if isinstance(p, str)]


def refresh_decoders(ctx: AgentContext) -> None:
    """Load entries added to ``decoders.json`` since the last load (load-only, never unload).

    Only ``.msg`` folders and ``.msg`` files inside the allowed roots load;
    anything else is skipped with a warning, and a ``.py`` entry never runs.
    """
    from resurrector.ingest.custom_decoders import load_decoders, loaded_paths

    if ctx.surface == COMMAND_SURFACE:
        return
    f = _decoders_file(ctx)
    try:
        mtime = f.stat().st_mtime_ns
    except OSError:
        return
    if mtime == ctx._decoders_mtime:
        return
    ctx._decoders_mtime = mtime
    already = {str(p) for p in loaded_paths()}
    for entry in _read_decoder_paths(ctx):
        try:
            p = validate_path(os.path.expanduser(entry))
        except PathNotAllowedError:
            # decoders.json is shared by every workspace; another project's
            # folder is outside this one's roots. Not worth a line per call.
            logger.debug("decoders.json: skipping %s (outside the allowed roots)", entry)
            continue
        if str(p) in already:
            continue
        if p.suffix == ".py" or not (p.is_dir() or p.suffix == ".msg"):
            logger.warning("decoders.json: skipping %s (only .msg folders and files load here)", entry)
            continue
        try:
            load_decoders(p)
        except (OSError, ValueError) as e:
            logger.warning("decoders.json: can't load %s: %s", entry, e)


def _record_decoder_path(ctx: AgentContext, p: Path) -> None:
    import tempfile

    paths = _read_decoder_paths(ctx)
    if str(p) not in paths:
        paths.append(str(p))
    ctx.home.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=ctx.home, prefix=".decoders-", suffix=".json")
    with os.fdopen(fd, "w") as fh:
        json.dump({"paths": paths}, fh, indent=2)
    os.replace(tmp, _decoders_file(ctx))
    ctx._decoders_mtime = _decoders_file(ctx).stat().st_mtime_ns


# ---------------------------------------------------------------- registry


@dataclass
class ToolSpec:
    name: str
    fn: Callable[..., dict[str, Any]]
    read_only: bool
    long_running: bool

    @property
    def description(self) -> str:
        return (self.fn.__doc__ or "").strip()

    @property
    def summary(self) -> str:
        return self.description.split("\n\n", 1)[0].replace("\n", " ")


REGISTRY: dict[str, ToolSpec] = {}


def _tool(read_only: bool = True, long_running: bool = False):
    def deco(fn):
        REGISTRY[fn.__name__] = ToolSpec(fn.__name__, fn, read_only, long_running)
        return fn
    return deco


def _validation_message(e) -> str:
    parts = []
    for err in e.errors():
        loc = ".".join(str(x) for x in err.get("loc", ()) if x != "__root__")
        parts.append(f"{loc}: {err.get('msg')}" if loc else str(err.get("msg")))
    return "; ".join(parts) or str(e)


def call(name: str, args: dict[str, Any] | None = None, ctx: AgentContext | None = None) -> dict[str, Any]:
    """Run tool ``name`` with ``args``; always returns a dict (a result or ``{"error": ...}``)."""
    import pydantic

    started = time.monotonic()
    ctx = ctx or make_context()
    args = dict(args or {})
    hits0, misses0 = ctx.cache.hits, ctx.cache.misses
    spec = REGISTRY.get(name)
    if spec is None:
        result = ToolError("not_found", f"Unknown tool {name!r}.",
                           hint="Tools: " + ", ".join(sorted(REGISTRY))).to_dict()
    else:
        token = _current.set(ctx)
        call_token = _current_call.set((name, args))
        try:
            refresh_decoders(ctx)
            with contextlib.redirect_stdout(sys.stderr):
                result = pydantic.validate_call(spec.fn)(**args)
            result = budget.finalize(result)
        except ToolError as e:
            result = e.to_dict()
        except pydantic.ValidationError as e:
            result = ToolError("invalid_arguments", _validation_message(e),
                               hint=f"`{command_line('tool', name, '--describe')}` lists the arguments.").to_dict()
        except Exception as e:  # noqa: BLE001 - every failure becomes a coded error
            result = _map_exception(e)
        finally:
            _current_call.reset(call_token)
            _current.reset(token)
    if "error" in result:
        result = budget.finalize_error(result)  # errors carry bag text too (topic lists, follow-up calls)
    seconds = time.monotonic() - started
    over = bool(ctx.tool_timeout_sec) and seconds > ctx.tool_timeout_sec
    fix = None
    if over:
        fix = suggest_timeout(seconds)
        result["timeout_overrun"] = {"seconds": round(seconds, 1), "timeout_sec": ctx.tool_timeout_sec,
                                     "suggested_timeout_sec": fix}
        logger.warning(
            "%s took %.0f s, past the %.0f s tool timeout, so the agent host may have cut it off before "
            "the agent saw the result. %s", name, seconds, ctx.tool_timeout_sec, _raise_timeout_hint(fix),
        )
    # Set only by the MCP server when the host cancels the call (R10). The
    # call may still have finished between two ticks; the host never saw it.
    cancelled = ctx.cancel is not None and ctx.cancel.is_set()
    if cancelled:
        text, fix = cancel_note(name, seconds, ctx.tool_timeout_sec)
        logger.warning("%s", text)
    _log_call(ctx, name, args, result, seconds, ctx.cache.hits - hits0, ctx.cache.misses - misses0,
              over_timeout=over, cancelled=cancelled, fix_timeout_sec=fix)
    return result


def cancel_fix(seconds: float, timeout_sec: float | None) -> int | None:
    """The tool timeout to suggest after a host cancel at ``seconds``, or None.

    Only a cancel at :data:`TIMEOUT_RISK_FRACTION` of the configured timeout
    or later looks like the host's timeout; an earlier one is the user or
    the agent stopping the call. With no configured timeout (Claude Code's
    entries carry none; its own default is hours) there is no way to tell,
    so nothing is suggested. A suggestion is never below the configured
    timeout.
    """
    if not timeout_sec or seconds < TIMEOUT_RISK_FRACTION * timeout_sec:
        return None
    return suggest_timeout(max(seconds, timeout_sec))


def cancel_note(name: str, seconds: float, timeout_sec: float | None, while_: str = "") -> tuple[str, int | None]:
    """The stderr line for a host cancel and the timeout it suggests (see :func:`cancel_fix`)."""
    head = f"{name} was cancelled by the agent host after {seconds:.0f} s{while_}."
    fix = cancel_fix(seconds, timeout_sec)
    if fix is not None:
        return (f"{head} That is at the {timeout_sec:.0f} s tool timeout ({TOOL_TIMEOUT_ENV}), so the host "
                f"likely cut it off. {_raise_timeout_hint(fix)}"), fix
    if timeout_sec:
        return (f"{head} That is well before the {timeout_sec:.0f} s tool timeout, so the user or the agent "
                f"stopped it; no setting to change."), None
    return (f"{head} No tool timeout is set for this server ({TOOL_TIMEOUT_ENV}), so it can't tell a timeout "
            f"from a stop by the user. If the host has a tool timeout of its own, raise it above "
            f"{seconds:.0f} s."), None


def _log_call(ctx: AgentContext, name: str, args: dict, result: dict, seconds: float,
              cache_hits: int, cache_misses: int, over_timeout: bool = False, cancelled: bool = False,
              fix_timeout_sec: int | None = None) -> None:
    # Overruns and host cancels are always logged, so a cut-off call leaves a trace with the fix.
    if not over_timeout and not cancelled and os.environ.get(AGENT_LOG_ENV, "").strip() != "1":
        return
    err = result.get("error") if isinstance(result, dict) else None
    line = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "surface": ctx.surface,
        "tool": name,
        "args": args,
        "ok": err is None,
        "code": err.get("code") if err else None,
        "truncated": bool(result.get("truncated")) if isinstance(result, dict) else False,
        "bytes": len(json.dumps(result, default=str)),
        "ms": round(seconds * 1000, 1),
        "cache_hits": cache_hits,
        "cache_misses": cache_misses,
        "over_timeout": over_timeout,
        "cancelled": cancelled,
        "timeout_sec": ctx.tool_timeout_sec,
        # The timeout to raise to: set for an overrun or a cancel near the
        # timeout, null for a stop by the user (`agent status` lists only set ones).
        "fix_timeout_sec": fix_timeout_sec,
    }
    try:
        ctx.home.mkdir(parents=True, exist_ok=True)
        with open(ctx.home / CALL_LOG_FILE, "a") as fh:
            fh.write(json.dumps(line, default=str) + "\n")
    except OSError as e:
        logger.warning("can't write the agent call log: %s", e)


def tool_list() -> list[dict[str, Any]]:
    """Names, one-line summaries and annotations of every registered tool."""
    return [
        {"name": s.name, "summary": s.summary, "read_only": s.read_only, "long_running": s.long_running}
        for s in sorted(REGISTRY.values(), key=lambda s: s.name)
    ]


# ---------------------------------------------------------------- helpers


class _TickingTopicView(TopicView):
    """A TopicView that calls ``ctx.tick()`` per chunk, so cancels stop exports and syncs too."""

    def iter_chunks(self, chunk_size: int = CHUNK_SIZE):
        source = super().iter_chunks(chunk_size)
        for chunk in source:
            _ctx().tick(message=self.name)
            yield chunk

    def iter_messages(self):
        # Camera frames (LeRobot's frame grid, image exports) come one message
        # at a time; a tick per message is a flag check, and the MCP server
        # throttles the progress it sends.
        ctx = _ctx()
        for msg in super().iter_messages():
            ctx.tick(message=self.name)
            yield msg


class _AgentBagFrame(BagFrame):
    def __getitem__(self, topic_name: str) -> TopicView:
        v = super().__getitem__(topic_name)
        return _TickingTopicView(v._bag_path, v._topic_name, v._topic_info, v._start_time_ns, v._end_time_ns)


def _resolve(path: str) -> Path:
    p = os.path.expanduser(path)
    ctx = _current.get(None)
    if ctx is not None and ctx.surface == COMMAND_SURFACE:
        return Path(p).resolve()
    return validate_path(p)


def _open_bag(bag: str) -> BagFrame:
    p = _resolve(bag)
    if not p.exists():
        raise ToolError("not_found", f"No bag at {p}.", hint="find_bags lists the bags under a folder.")
    return _AgentBagFrame(p)


def _iso(ns: int) -> str:
    return datetime.fromtimestamp(ns / 1e9, tz=timezone.utc).isoformat()


def _rel(abs_sec: float | None, t0_ns: int) -> float | None:
    if abs_sec is None:
        return None
    return round(abs_sec - t0_ns / 1e9, 6)


def _window(bf: BagFrame, start: float | None, end: float | None) -> tuple[float, float, int, int]:
    """Clamp a seconds-from-start window to the bag; returns (start_s, end_s, start_ns, end_ns)."""
    meta = bf.metadata
    dur = meta.duration_sec
    s = 0.0 if start is None else float(start)
    e = dur if end is None else float(end)
    if not (math.isfinite(s) and math.isfinite(e)):
        raise ToolError("invalid_arguments", "start and end must be finite numbers of seconds.",
                        hint=f"This bag runs from 0 to {dur:.3f} s.")
    if s < 0 or e < 0:
        raise ToolError("invalid_arguments",
                        "start and end are seconds from the bag's first message and can't be negative.",
                        hint=f"This bag runs from 0 to {dur:.3f} s.")
    if s > dur:
        raise ToolError("invalid_arguments", f"start ({s} s) is after the bag ends ({dur:.3f} s).",
                        hint="Times are seconds from the bag's first message, not wall-clock time.")
    if e < s:
        raise ToolError("invalid_arguments", f"end ({e}) is before start ({s}).")
    e = min(e, dur)
    t0 = meta.start_time_ns
    return s, e, t0 + int(round(s * 1e9)), t0 + int(round(e * 1e9))


def _topic_info(bf: BagFrame, topic: str):
    for t in bf.topics:
        if t.name == topic:
            return t
    raise ToolError("not_found", f"Topic {topic!r} isn't in this bag.",
                    hint="bag_summary lists the topics.", topics=bf.topic_names[:50])


def _check_decodable(bf: BagFrame, topics: list[str]) -> None:
    und = bf.undecodable_topics(topics)
    if und:
        raise _undecodable_error(und, selected=topics)


def _view(bf: BagFrame, topic: str, start_ns: int | None, end_ns: int | None) -> TopicView:
    return _TickingTopicView(bf.path, topic, _topic_info(bf, topic), start_ns, end_ns)


def _preflight(bf: BagFrame, kind: str, fraction: float = 1.0, topics: list[str] | None = None,
               windowed: bool = False) -> None:
    """Refuse up front when the estimate says the call can't finish within the host's timeout.

    ``kind`` is ``"scan"`` (message indexes only) or ``"decode"`` (a scan plus
    decoding ``topics``). ``fraction`` is the share of the bag's time span the
    call covers; rates are assumed even across the bag. ``windowed`` means
    the call's start/end set ``fraction``, so the refusal can suggest a
    shorter window. The refusal names a timeout to set, how to set it, and
    the terminal command that makes the same call with no tool timeout.
    """
    ctx = _ctx()
    if not ctx.tool_timeout_sec:
        return
    fraction = max(0.0, min(1.0, fraction))
    meta = bf.metadata
    estimate = (meta.message_count or 0) * fraction / SCAN_MSGS_PER_SEC
    if kind == "decode":
        wanted = set(topics if topics is not None else bf.topic_names)
        decoded = sum(t.message_count for t in meta.topics if t.name in wanted)
        estimate += decoded * fraction / DECODE_MSGS_PER_SEC
    if estimate <= TIMEOUT_RISK_FRACTION * ctx.tool_timeout_sec:
        return
    need = suggest_timeout(estimate)
    hint = _raise_timeout_hint(need)
    if windowed:
        hint += " Or pass a shorter start/end."
    command = None
    name, args = _current_call.get((None, {}))
    if kind == "scan":
        # A terminal run fills the shared health cache; this call then returns at once.
        command = _shell_command("health_check", {"bag": str(bf.path)})
        hint += (f" Or run `{command}` in a terminal, where no tool timeout applies; the result is "
                 f"cached, so this call then returns at once.")
    elif name:
        # The terminal runs from another folder: name the bag as this call resolved it.
        command = _shell_command(name, {**args, "bag": str(bf.path)} if "bag" in args else args)
        hint += f" Or run `{command}` in a terminal, where no tool timeout applies."
    data: dict[str, Any] = {"estimate_sec": round(estimate, 1), "timeout_sec": ctx.tool_timeout_sec,
                            "suggested_timeout_sec": need}
    if command:
        data["shell_command"] = command
    raise ToolError(
        "timeout_risk",
        f"This call is estimated to take about {estimate:.0f} s, more than "
        f"{int(TIMEOUT_RISK_FRACTION * 100)}% of the {ctx.tool_timeout_sec:.0f} s tool timeout, "
        f"so the agent host would likely cut it off.",
        hint=hint,
        **data,
    )


def suggest_timeout(seconds: float) -> int:
    """A tool timeout for a call of about ``seconds``: twice it, in whole minutes, at least 60 s."""
    return max(60, int(math.ceil(seconds * 2 / 60.0) * 60))


def agent_install_available() -> bool:
    """Whether this build has ``resurrector agent install``: hints name only commands that exist."""
    try:
        from resurrector.cli.main import app
    except Exception:  # noqa: BLE001 - no CLI, no command to name
        return False
    names = {g.name for g in app.registered_groups}
    names |= {c.name or getattr(c.callback, "__name__", "") for c in app.registered_commands}
    return "agent" in names


def _install_again(*flags: str) -> str:
    """The ``agent install`` command that changes the entry this server was started from.

    Only a ``--user`` entry has ``.`` among its roots. Without ``--user``
    the command would add a second, project-only entry and leave this
    server's as it was.
    """
    from resurrector.agent.install import SERVER_CWD_ROOT

    user = SERVER_CWD_ROOT in os.environ.get(ALLOWED_ROOTS_ENV, "").split(os.pathsep)
    return command_line("agent", "install", *(["--user"] if user and _agent_installed() else []), *flags)


def _agent_installed() -> bool:
    """Whether ``agent install`` wrote this server's entry (the plugin's, the registry's and hand-written ones lack the mark)."""
    from resurrector.agent.install import INSTALLED_BY, INSTALLED_BY_ENV

    return os.environ.get(INSTALLED_BY_ENV, "").startswith(INSTALLED_BY)


def _raise_timeout_hint(need: int) -> str:
    by_hand = (f"raise the host's MCP tool timeout to {need} s and set {TOOL_TIMEOUT_ENV}={need} for the "
               f"server, then restart the agent; raising only {TOOL_TIMEOUT_ENV} lets the host cut the call off.")
    if agent_install_available():
        return (f"Raise the tool timeout to {need} s with "
                f"`{_install_again('--tool-timeout', str(need))}`, then restart the agent. "
                f"If the server was set up by hand, {by_hand}")
    return by_hand[0].upper() + by_hand[1:]


def _allow_hint() -> str:
    ctx = _current.get(None)
    if ctx is not None and ctx.surface == "cli":
        # `agent install --allow` changes host configs, not this command's roots.
        return (f"`resurrector tool` reads under your home folder, the temp folder, RESURRECTOR_HOME and the "
                f"folder it runs from. Run it from that folder (cd there first), or set "
                f"RESURRECTOR_ALLOWED_ROOTS=<dir> for the command; that replaces those defaults, so list every "
                f"folder it needs, separated by '{os.pathsep}'.")
    if _agent_installed() and agent_install_available():
        return f"Allow the folder with `{_install_again('--allow')} <dir>`, then restart the agent."
    # `agent install` would add a second server next to a plugin's or hand-written one.
    return (f"Set RESURRECTOR_ALLOWED_ROOTS in this server's environment to every folder it needs, separated "
            f"by '{os.pathsep}' (it replaces the folders in allowed_roots), then restart the agent.")


# Settings a terminal run needs to see the bags, cache and decoders this server sees.
_SHELL_ENV = (HOME_ENV, ALLOWED_ROOTS_ENV, DECODERS_ENV)


def _shell_env() -> dict[str, str]:
    """The :data:`_SHELL_ENV` settings this process has, with every path absolute.

    A relative value names a folder under this server's working folder,
    and the terminal command runs from another one. ``~`` is expanded
    first: inside an absolute path it would be a literal folder name. The
    roots and decoders are os.pathsep-separated lists. A ``.`` root this
    server drops (it runs in ``/``) is left out, not written as ``/``.
    """
    env = {}
    for var in _SHELL_ENV:
        parts = os.environ.get(var, "").split(os.pathsep) if var != HOME_ENV else [os.environ.get(var, "")]
        if var == ALLOWED_ROOTS_ENV:
            parts = [p for p in parts if p.strip() and not lands_on_filesystem_root(p.strip())]
        value = os.pathsep.join(os.path.abspath(os.path.expanduser(p.strip())) for p in parts if p.strip())
        if value:
            env[var] = value
    return env


def _shell_command(name: str, args: dict[str, Any]) -> str:
    """The terminal command that makes this call through this same install.

    Names the install by full path (see :mod:`resurrector.core.invocation`),
    so it runs whether or not ``resurrector`` is on the terminal's PATH.
    """
    argv = [*self_command(), "tool", name, "--args", json.dumps(args, default=str)]
    spec = REGISTRY.get(name)
    if spec is not None and not spec.read_only:
        argv += ["--out", str(_ctx().out_dir)]
    return shell_line(argv, _shell_env())


def _numeric_columns(df) -> list[str]:
    import polars as pl

    skip = {"timestamp_ns", "header.stamp_sec", "header.stamp_nsec"}
    return [c for c, t in zip(df.columns, df.dtypes) if c not in skip and t.is_numeric() and t != pl.Boolean]


def _numeric_chunks(view, fields: list[str], skipped: list[str]):
    """Resolve requested fields over the whole window: a JointState array can start late."""
    missing = set(fields)
    numeric: set[str] = set()
    examples: list[str] | None = None
    for chunk in view.iter_chunks(CHUNK_SIZE):
        if not chunk.height:
            continue
        available = _numeric_columns(chunk)
        if not fields:
            yield chunk, available
            continue
        if examples is None:
            examples = available[:30]
        missing.difference_update(chunk.columns)
        present = set(available).intersection(fields)
        numeric.update(present)
        yield chunk, [f for f in fields if f in present]
    if missing and examples is not None:
        raise ToolError("not_found", f"No field(s) {sorted(missing)} on {view.name}.",
                        hint="Numeric fields include: " + ", ".join(examples) if examples else
                             "No numeric fields available in the first chunk. Try a wider window.")
    skipped.extend(f for f in fields if f not in numeric and f not in missing)


def _health(bf: BagFrame) -> dict[str, Any]:
    """The bag's health report, from the cache or one streaming pass (then cached)."""
    ctx = _ctx()
    key = ctx.cache.key("health", bf.path)
    cached = ctx.cache.get(key)
    if cached is not None:
        return cached
    _preflight(bf, "scan")
    total = bf.metadata.message_count or None
    ctx.tick(0, total, "health")  # the pass ticks every 100,000 messages; say it started
    rep = bf.health_report(progress=lambda n: ctx.tick(n, total, "health"))
    t0 = bf.metadata.start_time_ns
    issues = []
    for i in rep.issues:
        sev = i.severity.value if hasattr(i.severity, "value") else str(i.severity)
        item = {"severity": sev, "topic": i.topic, "check": i.check_name, "message": i.message,
                "start_sec": _rel(i.start_time_sec, t0), "end_sec": _rel(i.end_time_sec, t0)}
        if i.start_time_sec is not None:
            item["start_ns"] = int(round(i.start_time_sec * 1e9))
        if i.end_time_sec is not None:
            item["end_ns"] = int(round(i.end_time_sec * 1e9))
        issues.append(item)
    issues.sort(key=lambda x: (_SEVERITY_ORDER.get(x["severity"], 9), x["start_sec"] if x["start_sec"] is not None else -1))
    value = {
        "score": rep.score,
        "topic_scores": {t: th.score for t, th in rep.topic_scores.items()},
        "issues": issues,
        "recommendations": list(rep.recommendations),
    }
    ctx.cache.put(key, value)
    return value


def _summary(bf: BagFrame) -> dict[str, Any]:
    """Bag summary from metadata (no payload reads), cached by bag identity."""
    ctx = _ctx()
    key = ctx.cache.key("summary", bf.path)
    cached = ctx.cache.get(key)
    if cached is not None:
        return cached
    meta = bf.metadata
    und = {u.topic: u.reason for u in bf.undecodable_topics()}
    topics = [{
        "topic": t.name, "type": t.message_type, "count": t.message_count,
        "rate_hz": round(t.frequency_hz, 3) if t.frequency_hz else None,
        "decodable": t.name not in und,
    } for t in meta.topics]
    value = {
        "format": meta.format,
        "start_ns": meta.start_time_ns, "end_ns": meta.end_time_ns,
        "start_utc": _iso(meta.start_time_ns), "end_utc": _iso(meta.end_time_ns),
        "duration_sec": round(meta.duration_sec, 6),
        "message_count": meta.message_count,
        "size_bytes": bf.path.stat().st_size,
        "topics": topics,
        "undecodable": [{"topic": t, "reason": r} for t, r in und.items()],
    }
    ctx.cache.put(key, value)
    return value


def _cached_health_score(bf_path: Path) -> int | None:
    ctx = _ctx()
    try:
        entry = ctx.cache.peek(ctx.cache.key("health", bf_path))
    except OSError:
        return None
    return entry.get("score") if entry else None


def _partial_dir() -> Path:
    ctx = _ctx()
    p = ctx.out_dir / f".partial-{uuid.uuid4().hex[:12]}"
    p.mkdir(parents=True, exist_ok=False)
    return p


def _finish_partial(partial: Path, final_name: str) -> Path:
    """Rename a finished ``.partial-*`` folder to its final name (never over an existing one)."""
    out = partial.parent
    final = out / final_name
    n = 2
    while final.exists():
        final = out / f"{final_name}-{n}"
        n += 1
    os.replace(partial, final)
    return final


def _drop_partial(partial: Path, e: BaseException) -> None:
    """Remove a failed call's ``.partial-*`` folder; a full disk needs that space for the retry.

    A cancelled call leaves its folder for the R6 sweep (R10): the host has
    stopped listening, and the next server start removes it after 24 h.
    """
    import shutil

    if isinstance(e, ToolError) and e.code == "cancelled":
        return
    shutil.rmtree(partial, ignore_errors=True)


def _payload_note(bf: BagFrame, topics: list[str] | None, format: str, preset: str | None) -> dict[str, Any]:
    """Name the exported topics whose pixels or points the files leave out.

    The built-in Image, CompressedImage and PointCloud2 decoders keep each
    message's header and sizes (``data_length``), so Parquet, CSV, HDF5,
    NumPy, Zarr and RLDS get no image or point data. LeRobot writes images
    as one video per camera, but no format writes points.
    """
    from resurrector.core.export import apply_topic_filter, resolve_preset
    from resurrector.ingest import parser

    if topics is None:
        try:
            chosen = apply_topic_filter(bf, resolve_preset(preset)["topic_filter"])
        except ValueError:
            chosen = bf.topic_names
    else:
        chosen = topics
    types = {t.name: t.message_type for t in bf.metadata.topics}
    left = []
    for t in chosen:
        mt = types.get(t, "")
        if mt not in parser._METADATA_ONLY or parser._DECODER_REGISTRY.get(mt) not in parser._METADATA_DECODERS:
            continue  # a .msg override decodes the whole message
        if format == "lerobot" and mt != "sensor_msgs/msg/PointCloud2":
            continue
        left.append({"topic": t, "type": mt})
    if not left:
        return {}
    kept, meta = budget.cap_list(left, TOPIC_CAP, hint="")
    images = format != "lerobot" and any(x["type"] != "sensor_msgs/msg/PointCloud2" for x in left)
    clouds = any(x["type"] == "sensor_msgs/msg/PointCloud2" for x in left)
    parts = [f"The {format} files hold each message's header and sizes for these topics, not the "
             f"{'pixels' if images and not clouds else 'points' if clouds and not images else 'pixels or points'}."]
    if images:
        parts.append(f"For training images, export with format=lerobot (one video per camera), or write image "
                     f"files with `{command_prefix()} export-frames {quote_arg(str(bf.path))} -t <topic>`.")
    if clouds:
        parts.append("No export format writes point cloud points; decode them in Python with "
                     "resurrector.core.scene.decode_pointcloud2_xyz.")
    return {"payload_left_out": kept, "payload_left_out_total": meta["total"], "payload_note": " ".join(parts)}


def _stamp() -> str:
    return datetime.now().strftime("%Y%m%d-%H%M%S")


def _slug(text: str) -> str:
    return "".join(c if c.isalnum() else "_" for c in text).strip("_") or "topic"


# ---------------------------------------------------------------- tools


@_tool(read_only=True, long_running=True)
def find_bags(path: str | None = None, query: str = "", limit: int = 20) -> dict[str, Any]:
    """List bag files under a folder, with duration, start time, size and topic count.

    Start here when you don't know which bag to look at. ``path`` defaults to
    the working folder. ``query`` filters with the index's terms
    (``topic:/imu/data``, ``health:>80``, ``tag:task:pick``, ``after:2026-01-01``,
    plain text matches the path); ``topic:`` and plain text always work, the
    rest need the index and are skipped (and reported) when another process
    holds it. Walks at most 5,000 files per call. Returns bag paths to pass
    to the other tools. Health scores appear once health_check has run on a bag.
    """
    ctx = _ctx()
    limit = max(1, min(int(limit), 200))
    if not path and working_folder() is None:
        # path_not_allowed here would suggest allowing "/".
        raise ToolError("invalid_arguments", "This process runs in / or a deleted folder, so there is no "
                        "working folder to search.", hint="Pass path: a folder under one of allowed_roots.",
                        allowed_roots=[str(r) for r in resolve_allowed_roots()])
    root = _resolve(path or os.getcwd())
    if not root.exists():
        raise ToolError("not_found", f"No such folder: {root}")
    files: list[Path] = []
    scanned_all = True
    walked = 0  # files and folders under root seen (R11's cap), so a walk of / or $HOME stops
    if root.is_file():
        files = [root]
    else:
        for i, (dirpath, dirnames, filenames) in enumerate(os.walk(root)):
            if i and walked >= FIND_BAGS_FILE_CAP:
                scanned_all = False
                break
            ctx.tick(walked, None, "find_bags")  # cancel and progress during the walk, once per folder
            walked += 1 if i else 0  # the folder itself; root is not counted
            dirnames[:] = sorted(d for d in dirnames if not d.startswith(".") and d not in _SKIP_DIRS)
            for fn in sorted(filenames):
                if walked >= FIND_BAGS_FILE_CAP:
                    scanned_all = False
                    break
                walked += 1
                if Path(fn).suffix in _BAG_SUFFIXES:
                    files.append(Path(dirpath) / fn)
            if not scanned_all:
                break

    terms = query.split()
    topic_terms = [t[len("topic:"):] for t in terms if t.startswith("topic:")]
    text_terms = [t for t in terms if ":" not in t]
    index_terms = [t for t in terms if ":" in t and not t.startswith("topic:")]
    index_paths: set[str] | None = None
    skipped: list[str] = []
    if index_terms:
        try:
            from resurrector.ingest.indexer import BagIndex

            idx = BagIndex(read_only=True)
            try:
                index_paths = {str(Path(r["path"]).resolve()) for r in idx.search(" ".join(index_terms))}
            finally:
                idx.close()
        except Exception as e:  # noqa: BLE001 - locked, missing or old index
            skipped = index_terms
            logger.info("find_bags: index filters skipped: %s", e)

    bags = []
    for i, f in enumerate(files):
        ctx.tick(walked + i, walked + len(files), "find_bags")  # progress goes on from the walk's count
        if text_terms and not all(t.lower() in str(f).lower() for t in text_terms):
            continue
        if index_paths is not None and str(f.resolve()) not in index_paths:
            continue
        entry: dict[str, Any] = {"path": str(f), "format": f.suffix.lstrip(".")}
        try:
            entry["size_bytes"] = f.stat().st_size
        except OSError:
            continue
        if f.suffix == ".mcap":
            try:
                s = _summary(_AgentBagFrame(f))
            except Exception as e:  # noqa: BLE001 - one bad file mustn't sink the listing
                entry["error"] = f"{type(e).__name__}: {e}"
                bags.append(entry)
                continue
            names = {t["topic"] for t in s["topics"]}
            if topic_terms and not all(t in names for t in topic_terms):
                continue
            entry.update({
                "start_utc": s["start_utc"], "duration_sec": s["duration_sec"],
                "topic_count": len(s["topics"]), "message_count": s["message_count"],
                "undecodable_topics": len(s["undecodable"]),
                "health_score": _cached_health_score(f),
            })
        else:
            if topic_terms:
                continue
            entry["note"] = "Not MCAP: open it with BagFrame or the dashboard to convert it first."
        bags.append(entry)

    kept, meta = budget.cap_list(bags, limit, hint="Raise limit (max 200), or narrow path or query.")
    result: dict[str, Any] = {"root": str(root), "bags": kept, **meta}
    if not scanned_all:
        result["scan_truncated"] = True
        result["scanned_entries"] = walked
        result["scan_hint"] = (f"Stopped after {FIND_BAGS_FILE_CAP} files and folders, so bags further down "
                               f"may be missing; pass a narrower path.")
    if skipped:
        result["filters_skipped"] = skipped
        result["filters_note"] = "These filters need the bag index, which is missing or held by another process."
    return result


def _every_topic_hint(bag: Path) -> str:
    """How to get past :data:`TOPIC_CAP` topics: no tool takes more, a file does."""
    return (f"`{command_line('health', str(bag), '--json', 'health.json')}` in a terminal writes every topic "
            f"and recommendation to a file.")


@_tool(read_only=True)
def bag_summary(bag: str) -> dict[str, Any]:
    """Summarize one bag: topics (type, count, rate, decodable), duration, start and end, size.

    Reads only the bag's summary, not message payloads, so it is fast on any
    size. Lists topics that can't be decoded and why. Includes the health
    score if health_check has already run on this bag. Times: start_utc and
    end_utc are wall-clock; every other time in these tools is seconds from
    the first message.
    """
    bf = _open_bag(bag)
    s = _summary(bf)
    topics, meta = budget.cap_list(s["topics"], TOPIC_CAP, hint=_every_topic_hint(bf.path))
    out = {"bag": str(bf.path), **{k: v for k, v in s.items() if k != "topics"}, "topics": topics,
           "topics_total": meta["total"]}
    if meta.get("truncated"):
        out["topics_truncated"], out["topics_hint"] = True, meta["hint"]
    score = _cached_health_score(bf.path)
    out["health_score"] = score
    if score is None:
        out["health_hint"] = "Run health_check for the 0-100 score and issues."
    return out


@_tool(read_only=True, long_running=True)
def health_check(bag: str, topics: list[str] | None = None) -> dict[str, Any]:
    """Score a bag 0-100 and list problems: dropped messages, gaps, rate drops, out-of-order times.

    One streaming pass over message headers (no decoding), cached per bag, so
    repeat calls are instant. Works on topics that can't be decoded. Issues
    come most severe first, with start_sec/end_sec from the bag's first
    message; pass ``topics`` to keep only those topics.
    """
    bf = _open_bag(bag)
    for t in topics or []:
        _topic_info(bf, t)
    h = _health(bf)
    issues = h["issues"]
    scores = h["topic_scores"]
    if topics:
        wanted = set(topics)
        issues = [i for i in issues if i["topic"] in wanted]
        scores = {t: s for t, s in scores.items() if t in wanted}
    kept, meta = budget.cap_list(issues, ISSUE_CAP,
                                 hint="Pass topics=[...] for one topic's issues, or explain_window for a time range.")
    # A robot stack can have 1,000 topics; scores come in bag order, like bag_summary's topics.
    score_items, smeta = budget.cap_list(list(scores.items()), TOPIC_CAP, hint="")
    recs, rmeta = budget.cap_list(h["recommendations"], 10, hint=_every_topic_hint(bf.path))
    out = {"bag": str(bf.path), "score": h["score"], "topic_scores": dict(score_items),
           "topic_scores_total": smeta["total"],
           "issues": kept, "issues_total": meta["total"],
           **({"issues_truncated": True, "hint": meta["hint"]} if meta.get("truncated") else {}),
           "recommendations": recs, "recommendations_total": rmeta["total"]}
    if rmeta.get("truncated"):
        out["recommendations_truncated"], out["recommendations_hint"] = True, rmeta["hint"]
    if smeta.get("truncated"):
        out["topic_scores_truncated"] = True
        out["topic_scores_hint"] = (f"Scores for the first {TOPIC_CAP} topics. Pass topics=[...] for others; "
                                    f"issues covers every topic, worst first.")
    return out


@_tool(read_only=True, long_running=True)
def topic_stats(bag: str, topic: str, fields: list[str] | None = None,
                start: float | None = None, end: float | None = None) -> dict[str, Any]:
    """Per-field count, min, max, mean, std and nulls for one topic, plus its rate and gaps.

    Streams the topic in chunks, so memory stays flat on any bag size. A gap
    is an interval longer than twice the topic's expected period; the five
    largest are listed. ``start``/``end`` are seconds from the bag's first
    message, both inclusive. ``fields`` defaults to every numeric field (up to 100).
    ``rate_hz`` is count divided by window duration. ``sample_rate_hz`` is
    (count - 1) divided by the time from the first to the last message
    on this topic in the window. Each is null under 2 messages or zero span.
    Use dotted array indices such as ``velocity.0`` for the first joint.
    """
    import numpy as np

    ctx = _ctx()
    bf = _open_bag(bag)
    info = _topic_info(bf, topic)
    _check_decodable(bf, [topic])
    s, e, s_ns, e_ns = _window(bf, start, end)
    dur = bf.metadata.duration_sec or 1.0
    _preflight(bf, "decode", (e - s) / dur if dur else 1.0, topics=[topic], windowed=True)
    t0 = bf.metadata.start_time_ns
    expected = (1.0 / info.frequency_hz) if info.frequency_hz else None
    gap_ns = int(expected * 2.0 * 1e9) if expected else None

    count = 0
    first_ts: int | None = None
    prev_ts: int | None = None
    gap_count = 0
    largest: list[tuple[int, int, int]] = []  # (duration_ns, start_ns, end_ns) min-heap of size 5
    stats: dict[str, list[float]] = {}         # field -> [n, mean, M2, min, max]
    fields = list(dict.fromkeys(fields or []))
    if len(fields) > FIELD_CAP:
        raise ToolError("invalid_arguments", f"Pass at most {FIELD_CAP} distinct fields per call.")
    skipped: list[str] = []
    truncated = False
    view = _view(bf, topic, s_ns, e_ns + 1)
    for chunk, cols in _numeric_chunks(view, fields, skipped):
        ctx.tick(count, info.message_count, "topic_stats")
        ts = chunk["timestamp_ns"].to_numpy()
        if first_ts is None:
            first_ts = int(ts[0])
        count += len(ts)
        if gap_ns:
            seq = ts if prev_ts is None else np.concatenate([[prev_ts], ts])
            d = np.diff(seq)
            big = np.nonzero(d > gap_ns)[0]
            gap_count += len(big)
            for k in big:
                item = (int(d[k]), int(seq[k]), int(seq[k + 1]))
                if len(largest) < 5:
                    heapq.heappush(largest, item)
                elif item > largest[0]:
                    heapq.heapreplace(largest, item)
        prev_ts = int(ts[-1])
        for c in cols:
            if c not in stats and len(stats) >= FIELD_CAP:
                truncated = True
                continue
            series = chunk[c].cast(float, strict=False)
            vals = series.drop_nulls().drop_nans().to_numpy()
            st = stats.setdefault(c, [0, 0.0, 0.0, math.inf, -math.inf])
            if len(vals) == 0:
                continue
            n_b, mean_b = len(vals), float(vals.mean())
            m2_b = float(((vals - mean_b) ** 2).sum())
            n_a, mean_a, m2_a = st[0], st[1], st[2]
            n = n_a + n_b
            delta = mean_b - mean_a
            st[1] = mean_a + delta * n_b / n
            st[2] = m2_a + m2_b + delta * delta * n_a * n_b / n
            st[0] = n
            st[3] = min(st[3], float(vals.min()))
            st[4] = max(st[4], float(vals.max()))
    field_stats = {
        c: {"count": int(st[0]), "min": budget.round_sig(st[3]) if st[0] else None,
            "max": budget.round_sig(st[4]) if st[0] else None,
            "mean": budget.round_sig(st[1]) if st[0] else None,
            "std": budget.round_sig(math.sqrt(st[2] / st[0])) if st[0] else None,
            "nulls": count - int(st[0])}  # includes entire chunks without this field
        for c, st in stats.items()
    }
    return {
        "bag": str(bf.path), "topic": topic,
        "window": {"start_sec": s, "end_sec": e},
        # No rate from under 2 messages or a 0 s window (a one-message bag
        # gave 1e9 Hz), the same rule as the bag's own frequency_hz.
        "count": count, "rate_hz": round(count / (e - s), 3) if count >= 2 and e > s else None,
        "sample_rate_hz": (budget.round_sig((count - 1) * 1e9 / (prev_ts - first_ts))
                           if count >= 2 and prev_ts > first_ts else None),
        "expected_rate_hz": round(info.frequency_hz, 3) if info.frequency_hz else None,
        "gaps": {
            "count": gap_count,
            "threshold_sec": round(expected * 2.0, 6) if expected else None,
            "largest": [{"start_sec": round((a - t0) / 1e9, 6), "end_sec": round((b - t0) / 1e9, 6),
                         "duration_sec": round(d / 1e9, 6), "start_ns": a, "end_ns": b}
                        for d, a, b in sorted(largest, reverse=True)],
        },
        "fields": field_stats,
        **({"skipped_fields": skipped} if skipped else {}),
        **({"fields_truncated": True, "hint": f"Pass fields=[...] for up to {FIELD_CAP} named fields."}
           if truncated else {}),
    }


def _envelope(chunks, cols: list[str], start_ns: int, end_ns: int, buckets: int, ctx, t0_ns: int) -> dict[str, list]:
    """Per-bucket count, start, end, and per-field min and max, in one streaming pass."""
    import numpy as np

    width = max((end_ns - start_ns) / buckets, 1.0)
    counts = np.zeros(buckets, dtype=np.int64)
    mins = {c: np.full(buckets, np.inf) for c in cols}
    maxs = {c: np.full(buckets, -np.inf) for c in cols}
    for chunk, present in chunks:
        ctx.tick(message="read_series")
        ts = chunk["timestamp_ns"].to_numpy()
        idx = np.clip(((ts - start_ns) / width).astype(np.int64), 0, buckets - 1)
        np.add.at(counts, idx, 1)
        for c in present:
            v = chunk[c].cast(float, strict=False).fill_null(np.nan).to_numpy()
            ok = ~np.isnan(v)
            np.minimum.at(mins[c], idx[ok], v[ok])
            np.maximum.at(maxs[c], idx[ok], v[ok])
    keep = np.nonzero(counts > 0)[0]
    out: dict[str, list] = {
        "t_start_sec": [round((start_ns + k * width - t0_ns) / 1e9, 6) for k in keep],
        "t_end_sec": [round((start_ns + (k + 1) * width - t0_ns) / 1e9, 6) for k in keep],
        "count": [int(counts[k]) for k in keep],
    }
    for c in cols:
        out[f"{c}.min"] = [budget.round_sig(float(mins[c][k])) if np.isfinite(mins[c][k]) else None for k in keep]
        out[f"{c}.max"] = [budget.round_sig(float(maxs[c][k])) if np.isfinite(maxs[c][k]) else None for k in keep]
    return out


@_tool(read_only=True, long_running=True)
def read_series(bag: str, topic: str, fields: list[str], start: float | None = None,
                end: float | None = None, max_points: int = 500) -> dict[str, Any]:
    """Read fields of one topic over a time window, as columns ready to inspect or plot.

    When the window holds at most ``max_points`` messages (default 500, max
    2000, lowered to fit the output budget) you get every raw sample
    (``kind: "samples"``). Above that you get a labelled min/max envelope
    (``kind: "minmax_envelope"``): per time bucket its start, end, message
    count and each field's min and max. Narrow start/end to get raw samples.
    Times: ``t0_ns`` once in the header, ``t_sec`` per row from the bag's
    first message; ``t_ns = t0_ns + t_sec * 1e9`` to the microsecond.
    Windows include both endpoints. String fields are skipped. Missing
    samples in numeric fields are null, even for a field that starts late.
    Use dotted indices such as ``velocity.0``. If the payload also has a
    ``t_sec`` field, ``field_aliases`` gives its raw sample column name.
    Floating values are rounded to six significant digits. Use export for
    full precision. A message's own ``timestamp_ns`` appears as ``@timestamp_ns``.
    """
    ctx = _ctx()
    bf = _open_bag(bag)
    info = _topic_info(bf, topic)
    _check_decodable(bf, [topic])
    if not fields:
        raise ToolError("invalid_arguments", "Pass at least one field.", hint="topic_stats lists numeric fields.")
    fields = list(dict.fromkeys(fields))
    s, e, s_ns, e_ns = _window(bf, start, end)
    dur = bf.metadata.duration_sec or 1.0
    _preflight(bf, "decode", (e - s) / dur if dur else 1.0, topics=[topic], windowed=True)
    t0 = bf.metadata.start_time_ns
    max_points = max(1, min(int(max_points), MAX_POINTS_CAP))
    avail_budget = budget.max_bytes() - 2048
    row_cap = max(1, min(max_points, avail_budget // (11 + 10 * len(fields))))

    if start is None and end is None:
        n = info.message_count
    else:
        n = sum(1 for _ in bf._parser.iter_sizes(topics=[topic], start_time_ns=s_ns, end_time_ns=e_ns + 1))

    view = _view(bf, topic, s_ns, e_ns + 1)
    skipped: list[str] = []
    chunks = _numeric_chunks(view, fields, skipped)
    header = {"bag": str(bf.path), "topic": topic, "window": {"start_sec": s, "end_sec": e},
              "t0_ns": t0, "time_note": "t_ns = t0_ns + t_sec * 1e9 (microsecond precision)",
              "value_note": "Floating values use six significant digits. Use export for full precision.",
              "messages_in_window": n}
    if n <= row_cap:
        # Keep the time axis separate from payload data with the same name.
        times = []
        out: dict[str, list] = {c: [] for c in fields}
        for chunk, present in chunks:
            ctx.tick(message="read_series")
            times.extend(round((t - t0) / 1e9, 6) for t in chunk["timestamp_ns"].to_list())
            for c in fields:
                vals = chunk[c].to_list() if c in present else [None] * chunk.height
                out[c].extend(budget.round_sig(v) if v is not None else None for v in vals)
        for c in skipped:
            del out[c]
        if "t_sec" in out:
            alias = "message.t_sec"
            while alias in out:
                alias = "message." + alias
            out[alias] = out.pop("t_sec")
            header["field_aliases"] = {"t_sec": alias}
        result = {**header, "kind": "samples", "columns": {"t_sec": times, **out}}
    else:
        buckets = max(1, min(max_points // 2, avail_budget // (33 + 20 * len(fields))))
        env = _envelope(chunks, fields, s_ns, e_ns + 1, buckets, ctx, t0)
        for c in skipped:
            del env[f"{c}.min"], env[f"{c}.max"]
        result = {**header, "kind": "minmax_envelope",
                  "bucket_sec": round((e - s) / buckets, 6), "buckets": len(env["count"]),
                  "columns": env,
                  "hint": f"{n} messages in the window, more than {row_cap}: narrow start/end for raw samples."}
    if len(skipped) == len(fields):
        raise ToolError("invalid_arguments", f"None of {fields} are numeric.",
                        hint="Series carry numbers only; bag text is data. topic_stats lists numeric fields.")
    if skipped:
        result["skipped_fields"] = skipped
    return result


# Row-wise building blocks for find_events. Anything that looks across rows
# (rolling, shift, diff, cum_*, aggregations, over, sort) is rejected: the
# expression runs per chunk, so those would be wrong at every chunk edge.
_ROW_WISE_PL = {"col", "lit", "when", "min_horizontal", "max_horizontal", "sum_horizontal",
                "mean_horizontal", "any_horizontal", "all_horizontal"}
_PL_DTYPES = {"Float32", "Float64", "Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16",
              "UInt32", "UInt64", "Boolean", "Utf8", "String"}
_ROW_WISE_METHODS = {
    "abs", "sqrt", "pow", "exp", "log", "log10", "sin", "cos", "tan", "sign", "round", "floor",
    "ceil", "clip", "cast", "alias", "is_null", "is_not_null", "is_nan", "is_not_nan",
    "is_finite", "is_infinite", "is_between", "is_in", "fill_nan", "not_", "and_", "or_",
    "xor", "eq", "ne", "lt", "le", "gt", "ge", "add", "sub", "mul", "truediv", "floordiv",
    "mod", "neg", "then", "otherwise", "when",
}


def _compile_row_wise(where: str):
    import ast

    import polars as pl

    from resurrector.core.transforms import validate_polars_expression

    try:
        tree = validate_polars_expression(where)
    except ValueError as e:
        raise ToolError("bad_expression", str(e), hint='Example: pl.col("speed") > 2.0') from e
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            if isinstance(node.value, ast.Name) and node.value.id == "pl":
                if node.attr not in _ROW_WISE_PL and node.attr not in _PL_DTYPES:
                    raise ToolError("bad_expression", f"pl.{node.attr} isn't allowed in find_events.",
                                    hint=f"Allowed: pl.{', pl.'.join(sorted(_ROW_WISE_PL))} and dtype names.")
            elif node.attr not in _ROW_WISE_METHODS:
                raise ToolError(
                    "bad_expression",
                    f".{node.attr}() isn't allowed in find_events: it looks across rows, and the "
                    f"expression runs one chunk at a time, so its answer would be wrong at chunk edges.",
                    hint="Use row-wise comparisons and math, or export the topic and compute it there.",
                )
    try:
        return eval(compile(tree, "<where>", "eval"), {"__builtins__": {}, "pl": pl}, {})  # noqa: S307 - sandboxed AST
    except Exception as e:  # noqa: BLE001
        raise ToolError("bad_expression", f"{type(e).__name__}: {e}") from e


def _event_chunks(view, expr):
    """Pad absent fields with typed nulls so predicates work across chunk boundaries."""
    import polars as pl

    required = set(expr.meta.root_names())
    types = {}
    for chunk in view.iter_chunks(CHUNK_SIZE):
        if not chunk.height:
            continue
        if not types:
            # A missing field is ambiguous only in the first chunk. Look ahead
            # for the real dtype then, without buffering the intervening rows.
            # Numeric predicates such as .abs() fail on a bare Null column.
            types.update({c: chunk.schema[c] for c in required if c in chunk.columns})
            if required - types.keys():
                for later in view.iter_chunks(CHUNK_SIZE):
                    for c in required - types.keys():
                        if c in later.columns:
                            types[c] = later.schema[c]
                    if not required - types.keys():
                        break
                if missing := required - types.keys():
                    raise ToolError("bad_expression", f"No field(s) {sorted(missing)} on {view.name}.",
                                    hint="Check field names with topic_stats.")
        if absent := required.difference(chunk.columns):
            chunk = chunk.with_columns([pl.lit(None, dtype=types[c]).alias(c) for c in absent])
        yield chunk


@_tool(read_only=True, long_running=True)
def find_events(bag: str, topic: str, where: str, start: float | None = None, end: float | None = None,
                min_duration_ms: float = 0.0, limit: int = 50) -> dict[str, Any]:
    """Find the time intervals where a condition on one topic holds.

    ``where`` is a row-wise Polars expression over the topic's fields, e.g.
    ``pl.col("twist.linear.x") > 2.0`` or
    ``(pl.col("orientation.z").abs() > 0.5) & pl.col("status").is_not_null()``.
    Methods that look across rows (rolling, shift, diff, cum_*, mean, over)
    are rejected. Consecutive matching messages form one interval, also across
    chunk boundaries; intervals shorter than ``min_duration_ms`` are dropped.
    Windows include both endpoints. Absent values are null and only a true
    condition matches. Returns start/end seconds from the bag's first message
    and message counts.
    """
    import numpy as np
    import polars as pl

    ctx = _ctx()
    bf = _open_bag(bag)
    info = _topic_info(bf, topic)
    _check_decodable(bf, [topic])
    expr = _compile_row_wise(where)
    if not isinstance(expr, pl.Expr):
        raise ToolError("bad_expression", "Pass a row-wise Polars expression.",
                        hint='Compare against a value, e.g. pl.col("x") > 1.0')
    if not math.isfinite(min_duration_ms) or min_duration_ms < 0:
        raise ToolError("invalid_arguments", "min_duration_ms must be finite and nonnegative.")
    s, e, s_ns, e_ns = _window(bf, start, end)
    dur = bf.metadata.duration_sec or 1.0
    _preflight(bf, "decode", (e - s) / dur if dur else 1.0, topics=[topic], windowed=True)
    t0 = bf.metadata.start_time_ns
    limit = max(1, min(int(limit), 200))
    min_ns = float(min_duration_ms) * 1e6

    events: list[dict[str, Any]] = []
    total = 0
    open_start: int | None = None
    open_last: int | None = None
    open_count = 0

    def close():
        nonlocal total, open_start, open_last, open_count
        if open_start is not None and (open_last - open_start) >= min_ns:
            total += 1
            if len(events) < limit:
                events.append({
                    "start_sec": round((open_start - t0) / 1e9, 6), "end_sec": round((open_last - t0) / 1e9, 6),
                    "duration_sec": round((open_last - open_start) / 1e9, 6), "messages": open_count,
                    "start_ns": open_start, "end_ns": open_last,
                })
        open_start = open_last = None
        open_count = 0

    seen = 0
    for chunk in _event_chunks(_view(bf, topic, s_ns, e_ns + 1), expr):
        ctx.tick(seen, info.message_count, "find_events")
        seen += chunk.height
        try:
            # Include a full-height column to broadcast a scalar expression.
            mask_s = chunk.select("timestamp_ns", expr.alias("_m"))["_m"]
        except Exception as ex:  # noqa: BLE001
            raise ToolError("bad_expression", f"{type(ex).__name__}: {ex}",
                            hint="Check field names with topic_stats.") from ex
        if mask_s.dtype != pl.Boolean:
            raise ToolError("bad_expression", f"`where` must be true/false per row, got {mask_s.dtype}.",
                            hint='Compare against a value, e.g. pl.col("x") > 1.0')
        m = mask_s.fill_null(False).to_numpy().astype(np.int8)
        ts = chunk["timestamp_ns"].to_numpy()
        edges = np.diff(np.concatenate([[0], m, [0]]))
        starts = np.nonzero(edges == 1)[0]
        ends = np.nonzero(edges == -1)[0] - 1
        if open_start is not None and (len(starts) == 0 or starts[0] != 0):
            close()  # the open interval ended at the previous chunk's last row
        for a, b in zip(starts, ends):
            if a == 0 and open_start is not None:
                open_last = int(ts[b])
                open_count += int(b - a + 1)
            else:
                close()
                open_start, open_last, open_count = int(ts[a]), int(ts[b]), int(b - a + 1)
            if b != len(m) - 1:
                close()
    close()
    out = {"bag": str(bf.path), "topic": topic, "where": where, "window": {"start_sec": s, "end_sec": e},
           "events": events, "total": total}
    if total > len(events):
        out["events_truncated"] = True
        out["hint"] = "Raise limit (max 200), narrow start/end, or raise min_duration_ms."
    return out


@_tool(read_only=True, long_running=True)
def explain_window(bag: str, start: float, end: float) -> dict[str, Any]:
    """Explain a time window: which topics were active, which went silent, and overlapping health issues.

    Use it around an event ("why did the robot stop at 222 s?"): pass a
    window a few seconds either side. Counts messages per topic in the window
    without decoding, including both endpoints, and lists health issues
    whose time range overlaps it.
    Uses the cached health report (one full pass per bag, then instant).
    Lists the 30 busiest topics, 50 silent ones and 30 issues; a cut list
    has its full count in ``*_total`` and says how to get the rest.
    """
    from resurrector.core.copilot import window_activity

    bf = _open_bag(bag)
    s, e, _, _ = _window(bf, start, end)
    if e <= s:  # clamped to the bag's end: a 0 s window has no rates
        raise ToolError("invalid_arguments", f"The window {start}-{end} s holds no time inside the bag.",
                        hint=f"This bag runs from 0 to {bf.metadata.duration_sec:.3f} s.")
    s, e, win_dur, active, total = window_activity(bf, s, e)
    active_names = {t["topic"] for t in active}
    silent = [t.name for t in bf.metadata.topics if t.message_count > 0 and t.name not in active_names]
    h = _health(bf)
    overlapping = []
    for i in h["issues"]:
        a, b = i.get("start_sec"), i.get("end_sec")
        if a is None and b is None:
            overlapping.append(i)
            continue
        a = a if a is not None else s
        b = b if b is not None else e
        if not (b < s or a > e):
            overlapping.append(i)
    # No counts in these hints: budget.finalize can cut a list further.
    # Narrowing the window can't shorten the topic lists when every topic runs throughout.
    one_topic = "bag_summary names the topics; topic_stats with this start and end covers any one that decodes."
    topics_kept, tmeta = budget.cap_list(active, 30, hint=f"Busiest first. {one_topic}")
    silent_kept, smeta = budget.cap_list(silent, 50, hint=f"In bag order. {one_topic}")
    # health_check can't stand in here: its own cap may stop before this window.
    issues_kept, imeta = budget.cap_list(
        overlapping, 30, hint="Most severe first, then earliest. Narrow start/end to see the rest.")
    out = {
        "bag": str(bf.path), "window": {"start_sec": round(s, 9), "end_sec": round(e, 9),
                                         "duration_sec": round(win_dur, 9)},
        "messages_in_window": total,
        "active_topics": topics_kept, "active_topics_total": tmeta["total"],
        "silent_topics": silent_kept, "silent_topics_total": smeta["total"],
        "health_issues": issues_kept, "health_issues_total": imeta["total"],
        "health_score": h["score"],
    }
    if tmeta.get("truncated"):
        out["active_topics_truncated"], out["active_topics_hint"] = True, tmeta["hint"]
    if smeta.get("truncated"):
        out["silent_topics_truncated"], out["silent_topics_hint"] = True, smeta["hint"]
    if imeta.get("truncated"):
        out["health_issues_truncated"], out["health_issues_hint"] = True, imeta["hint"]
    return out


@_tool(read_only=False)
def get_frame(bag: str, topic: str, time_sec: float, max_width: int = 640,
              window_sec: float = 2.0) -> dict[str, Any]:
    """Save the camera frame nearest to a time as a JPEG and return its path.

    Looks ``window_sec`` (default 2) either side of ``time_sec`` (seconds from
    the bag's first message), so a time inside a short camera gap still finds
    the frame just before it. ``offset_ms`` is frame time minus requested
    time. Open the returned file to look at the image. Writes under the
    output folder.
    """
    import numpy as np
    from PIL import Image

    from resurrector.ingest.frame_index import read_nearest_frame

    ctx = _ctx()
    bf = _open_bag(bag)
    info = _topic_info(bf, topic)
    if info.message_type not in _IMAGE_TYPES:
        raise ToolError("invalid_arguments", f"{topic} is {info.message_type}, not an image topic.",
                        hint="bag_summary shows each topic's type; image topics are sensor_msgs/Image or CompressedImage.")
    s, _, t_ns, _ = _window(bf, time_sec, time_sec)
    w_ns = int(max(0.0, float(window_sec)) * 1e9)
    arr, frame_ns = read_nearest_frame(bf.path, topic, t_ns, w_ns)
    if arr is None:
        raise ToolError("not_found", f"No frame on {topic} within {window_sec} s of {time_sec} s.",
                        hint="Pass a larger window_sec, or check the topic's gaps with topic_stats.",
                        searched={"start_sec": round(s - window_sec, 3), "end_sec": round(s + window_sec, 3)})
    a = np.asarray(arr)
    if a.dtype != np.uint8:
        a = a.astype(np.float64)
        lo, hi = float(np.nanmin(a)), float(np.nanmax(a))
        a = ((a - lo) / (hi - lo) * 255.0 if hi > lo else np.zeros_like(a)).astype(np.uint8)
    if a.ndim == 3 and a.shape[2] == 1:
        a = a[:, :, 0]
    img = Image.fromarray(a)
    if img.mode not in ("RGB", "L"):
        img = img.convert("RGB")
    mw = max(16, min(int(max_width), 4096))
    if img.width > mw:
        img = img.resize((mw, max(1, round(img.height * mw / img.width))))
    import hashlib
    import io

    t0 = bf.metadata.start_time_ns
    frames = ctx.out_dir / "frames"
    frames.mkdir(parents=True, exist_ok=True)
    # Same bag, topic, frame and width give the same name and bytes; the path
    # hash keeps run.mcap in two folders apart. Long bag and topic names are
    # cut (a hash keeps cut topics apart) so the name stays under the 255-byte
    # limit. Written whole, then renamed, so a reader never sees half a file.
    bag_id = hashlib.sha1(str(bf.path).encode()).hexdigest()[:8]
    slug = _slug(topic)
    if len(slug) > 60:
        slug = slug[:51] + "_" + hashlib.sha1(topic.encode()).hexdigest()[:8]
    path = frames / f"{bf.path.stem[:60]}_{bag_id}_{slug}_{(frame_ns - t0) / 1e6:.0f}ms_{img.width}px.jpg"
    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=85)
    tmp = frames / f".{path.name}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        tmp.write_bytes(buf.getvalue())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    ctx.frame_jpeg = buf.getvalue()
    return {
        "bag": str(bf.path), "topic": topic, "requested_sec": float(time_sec),
        "frame_sec": round((frame_ns - t0) / 1e9, 6), "frame_ns": int(frame_ns),
        "offset_ms": round((frame_ns - t_ns) / 1e6, 3),
        "path": str(path), "width": img.width, "height": img.height,
    }


@_tool(read_only=False, long_running=True)
def sync_topics(bag: str, topics: list[str], method: str = "nearest", tolerance_ms: float = 50.0,
                anchor: str | None = None, start: float | None = None,
                end: float | None = None) -> dict[str, Any]:
    """Time-align two or more topics into one table and write it as Parquet.

    ``method``: ``nearest`` (default), ``interpolate`` or ``sample_and_hold``.
    ``anchor`` is the topic whose timestamps define the rows (default: the
    highest-rate topic). Windows include both endpoints. Only ``nearest``
    limits the time difference to ``tolerance_ms`` (inclusive, later wins
    ties). Holds and interpolation can span long gaps. Writes in chunks.
    Returns the Parquet path, row count, ``match_rate`` (the share of rows
    where each topic has a value), and a preview of up to five rows and
    twelve columns. Unmatched anchors stay in the table. Missing numbers
    may be NaN in Parquet and appear as null in the JSON preview.
    Columns are ``<topic>__<field>``.
    ``left_out_columns`` lists fields that started too late in a large
    topic for the table to hold.
    """
    import polars as pl
    import pyarrow.parquet as pq

    from resurrector.core import sync as sync_module

    ctx = _ctx()
    bf = _open_bag(bag)
    if len(topics) < 2:
        raise ToolError("invalid_arguments", "Pass at least two distinct topics to sync, without duplicates.")
    # Even disjoint fields can't share a key in the per-topic match rates.
    prefixes = {}
    for name in topics:
        prefix = name.lstrip("/").replace("/", "_")
        if prefix in prefixes:
            raise ToolError("invalid_arguments", f"Topics {prefixes[prefix]!r} and {name!r} share the "
                            f"sync prefix {prefix!r}.", hint="Use distinct topics or export separately.")
        prefixes[prefix] = name
    if not math.isfinite(tolerance_ms) or tolerance_ms < 0:
        raise ToolError("invalid_arguments", "tolerance_ms must be finite and nonnegative.")
    if method not in ("nearest", "interpolate", "sample_and_hold"):
        raise ToolError("invalid_arguments", f"Unknown method {method!r}.",
                        hint="Use nearest, interpolate or sample_and_hold.")
    for t in topics:
        _topic_info(bf, t)
    if anchor is not None and anchor not in topics:
        raise ToolError("invalid_arguments", f"anchor {anchor!r} must be one of the topics.")
    _check_decodable(bf, topics)
    s, e, s_ns, e_ns = _window(bf, start, end)
    dur = bf.metadata.duration_sec or 1.0
    _preflight(bf, "decode", (e - s) / dur if dur else 1.0, topics=topics, windowed=True)
    windowed = start is not None or end is not None
    views = {t: (_view(bf, t, s_ns, e_ns + 1) if windowed else bf[t]) for t in topics}
    # The sync leaves a topic with no messages out of the table; say which.
    if windowed:
        empty = [t for t in topics if next(iter(bf._parser.iter_sizes(
            topics=[t], start_time_ns=s_ns, end_time_ns=e_ns + 1)), None) is None]
    else:
        empty = [t for t in topics if _topic_info(bf, t).message_count == 0]
    if anchor in empty:
        raise ToolError("invalid_arguments", f"The anchor {anchor} has no messages in the window, so there are "
                                             f"no rows to align to.",
                        hint="Pass another anchor, or none (the fastest topic), or a window where it publishes.",
                        no_messages=empty)

    partial = _partial_dir()
    out_file = partial / "synced.parquet"
    writer = None
    rows = 0
    matched: dict[str, int] = {}
    # Rows where a topic has any value. Not its first column's non-nulls:
    # an unmatched number is NaN, and any one field can be missing.
    has_value: dict[str, pl.Expr] = {}
    left_out: dict[str, dict[str, Any]] = {}
    preview: list[dict[str, Any]] = []
    try:
        try:
            for chunk in sync_module.iter_synchronize(views, method=method, tolerance_ms=float(tolerance_ms),
                                                      anchor=anchor, chunk_size=sync_module.SYNC_CHUNK_SIZE,
                                                      late_columns="add"):
                ctx.tick(rows, None, "sync_topics")
                if writer is not None and len(chunk.columns) > len(writer.schema.names):
                    # Parquet can't gain a column: keep the file's, name the rest.
                    for c in chunk.columns:
                        if c in writer.schema.names or c in left_out:
                            continue
                        first = chunk[c].is_not_null().arg_max()
                        if first is not None and chunk[c][first] is not None:
                            left_out[c] = {"column": c, "starts_sec": round(
                                (chunk["timestamp_ns"][first] - bf.metadata.start_time_ns) / 1e9, 3)}
                    chunk = chunk.select(writer.schema.names)
                if not has_value:
                    for t in topics:
                        pfx = t.lstrip("/").replace("/", "_")
                        cols = [c for c in chunk.columns if c.startswith(f"{pfx}__")]
                        if cols:
                            has_value[pfx] = pl.any_horizontal([
                                pl.col(c).is_not_null() & pl.col(c).is_not_nan()
                                if chunk.schema[c].is_float() else pl.col(c).is_not_null()
                                for c in cols
                            ]).sum().alias(pfx)
                # As a list: a topic can be called /self. Empty for topics with no plain field (/tf).
                counts = chunk.select(list(has_value.values())).row(0, named=True) if has_value else {}
                for pfx, n in counts.items():
                    matched[pfx] = matched.get(pfx, 0) + int(n)
                if not preview:
                    show = chunk.columns[:12]
                    # Alignment promotes nullable ROS clock fields to floats. Rounding
                    # epoch seconds to six significant digits can shift time by minutes.
                    preview = [{k: None if isinstance(v, float) and not math.isfinite(v) else v
                                for k, v in row.items()}
                               for row in chunk.select(show).head(5).to_dicts()]
                table = chunk.to_arrow()
                if writer is None:
                    writer = pq.ParquetWriter(out_file, table.schema)
                writer.write_table(table)
                rows += chunk.height
        finally:
            if writer is not None:
                writer.close()
        if rows == 0:
            raise ToolError("tool_failed", "The sync produced no rows.",
                            hint="Check the window and the anchor topic, or raise tolerance_ms.",
                            **({"no_messages": empty} if empty else {}))
        final = _finish_partial(partial, f"sync-{bf.path.stem}-{_stamp()}")
    except BaseException as e:
        _drop_partial(partial, e)
        raise
    out = {
        "bag": str(bf.path), "topics": topics, "method": method, "tolerance_ms": float(tolerance_ms),
        "anchor": anchor, "window": {"start_sec": s, "end_sec": e},
        "path": str(final / "synced.parquet"), "rows": rows,
        "match_rate": {p: round(n / rows, 4) for p, n in matched.items()},
        "preview": preview,
        "columns_total": len(writer.schema.names),
        "preview_columns_truncated": len(writer.schema.names) > len(preview[0]),
    }
    if method != "nearest":
        out["tolerance_note"] = (
            f"{method} ignores tolerance_ms and can span long gaps. Use nearest for a maximum time difference."
        )
    if empty:
        out["no_messages"] = empty
        out["no_messages_note"] = "These topics have no messages in the window, so the table has no columns for them."
    if left_out:
        out["left_out_columns"], meta = budget.cap_list(
            sorted(left_out.values(), key=lambda c: c["starts_sec"]), LEFT_OUT_CAP,
            hint=f"The {LEFT_OUT_CAP} that start first are listed. A sync from the last starts_sec has the "
                 f"rest as columns, or lists them here.")
        out["left_out_total"] = meta["total"]
        if meta.get("truncated"):
            out["left_out_truncated"] = True
            out["left_out_hint"] = meta["hint"]
        out["left_out_note"] = (
            f"The table does not have these fields. Its columns are set from each topic's first "
            f"{sync_module.SCHEMA_ROWS:,} messages, and these start later. To get them, sync a window that "
            f"starts near starts_sec."
        )
    return out


@_tool(read_only=False, long_running=True)
def export(bag: str, topics: list[str] | None = None, format: str = "parquet",
           preset: str | None = None, skip_undecodable: bool = False) -> dict[str, Any]:
    """Export topics to ML-ready files: parquet, csv, hdf5, numpy, zarr, lerobot or rlds.

    Streams in chunks (memory stays flat). The output folder appears only
    when the export finishes, so a folder under its final name is always
    complete. ``topics`` defaults to every topic. ``preset`` applies a named
    export preset. Topics that can't be decoded stop the export unless
    ``skip_undecodable`` is true. Returns the folder, the files written and
    their sizes.
    """
    from resurrector.core.export import EXPORT_FORMATS, check_format, dependency_error

    ctx = _ctx()
    bf = _open_bag(bag)
    try:
        check_format(format)
    except ValueError as e:
        raise ToolError("invalid_arguments", str(e)) from e
    missing = dependency_error(format)
    if missing is not None:
        plain = ", ".join(f for f in EXPORT_FORMATS if dependency_error(f) is None)
        raise _missing_extra(missing, f"Or pick a format this install can write: {plain}.")
    for t in topics or []:
        _topic_info(bf, t)
    if not skip_undecodable:
        _check_decodable(bf, topics or bf.topic_names)
    _preflight(bf, "decode", topics=topics)
    partial = _partial_dir()
    try:
        bf.export(topics=topics, format=format, output=str(partial), preset=preset,
                  skip_undecodable=skip_undecodable)
        ctx.tick(message="export written")  # a cancel here still leaves only the .partial folder
        final = _finish_partial(partial, f"export-{bf.path.stem}-{format}-{_stamp()}")
    except BaseException as e:
        _drop_partial(partial, e)
        raise
    files = []
    total_bytes = 0
    for p in sorted(final.rglob("*")):
        if p.is_file():
            size = p.stat().st_size
            total_bytes += size
            files.append({"file": str(p.relative_to(final)), "bytes": size})
    kept, meta = budget.cap_list(files, EXPORT_FILE_CAP, hint="The folder holds the rest.")
    return {"bag": str(bf.path), "format": format, "path": str(final), "files": kept,
            "files_total": meta["total"], "bytes": total_bytes, **_payload_note(bf, topics, format, preset)}


@_tool(read_only=True)
def compare_bags(a: str, b: str) -> dict[str, Any]:
    """Compare two bags: topics added or removed, and count, rate and duration changes.

    Use it for "what changed between the good run and the bad run". Reads
    summaries only, so it is fast on any size.
    """
    from resurrector.core.bag_diff import diff_bags

    pa, pb = _resolve(a), _resolve(b)
    for p in (pa, pb):
        if not p.exists():
            raise ToolError("not_found", f"No bag at {p}.")
    d = diff_bags(pa, pb).to_dict()
    for k, v in list(d.items()):
        if isinstance(v, list) and len(v) > 100:
            d[k], meta = budget.cap_list(v, 100, hint=(
                f"For the full list, run `{command_line('diff', str(pa), str(pb), '--json', 'diff.json')}` "
                f"in a terminal."))
            d[f"{k}_total"] = meta["total"]
    return {"a": str(pa), "b": str(pb), **d}


@_tool(read_only=True, long_running=True)
def run_qc(path: str, contract: str | None = None) -> dict[str, Any]:
    """Quality-check one bag or every .mcap under a folder, optionally against a contract.

    ``passed`` requires at least one bag, no QC errors and no contract
    violations. ``summary`` covers every bag. Details show up to 50 bags
    and up to 50 contract results. Both previews put errors first
    independently. Match them by path.
    ``resurrector contract init`` writes a contract from a good bag.
    """
    from resurrector.core.qc import run_qc as _run_qc

    ctx = _ctx()
    p = _resolve(path)
    if not p.exists():
        raise ToolError("not_found", f"No such file or folder: {p}")
    ctx.tick(message="run_qc")
    report = _run_qc([p]).to_dict()
    bags = report.get("bags") or report.get("results") or []
    bags.sort(key=lambda b: not any(i["severity"] == "error" for i in b["issues"]))
    kept, meta = budget.cap_list(bags, QC_BAG_CAP, hint="Pass a narrower folder.")
    out = {"path": str(p), **{k: v for k, v in report.items() if k not in ("bags", "results")},
           "bags": kept, "bags_total": meta["total"],
           "passed": bool(bags) and report["summary"]["n_errors"] == 0}
    if not bags:
        out["hint"] = "No bags found. Pass a recording or a folder containing .mcap files."
    if meta.get("truncated"):
        out["bags_truncated"] = True
        out["truncated"] = True
        out["hint"] = meta["hint"]
    if contract:
        from resurrector.core.contract import check_contract, load_contract
        from resurrector.core.exceptions import ContractError

        try:
            c = load_contract(_resolve(contract))
        except (ContractError, RuntimeError) as e:  # RuntimeError: a .yaml contract without pyyaml
            raise ToolError("invalid_arguments", str(e),
                            hint="Fix the contract file; `resurrector contract init` writes a valid one.") from None
        # The preview cap must never limit the gate. Keep bounded detail
        # with failures first, even if the byte budget trims it again.
        failed, passed = [], []
        n_failed = 0
        for entry in bags:
            bag_path = entry["bag_path"]
            ctx.tick(message="contract")
            result = check_contract(bag_path, c)
            if not result.passed:
                n_failed += 1
            details = passed if result.passed else failed
            if len(details) < QC_BAG_CAP:
                details.append({"bag": bag_path, **result.to_dict()})
        out["summary"].update(n_contract_checked=len(bags), n_contract_failed=n_failed)
        out["passed"] = out["passed"] and not n_failed
        out["contract"] = str(_resolve(contract))
        out["contract_results"] = (failed + passed)[:QC_BAG_CAP]
        if meta.get("truncated"):
            out["contract_results_truncated"] = True
    return out


@_tool(read_only=False)
def load_definitions(path: str) -> dict[str, Any]:
    """Load .msg message definitions so topics that couldn't be decoded can be read.

    ``path`` is a folder of ``.msg`` files (a ROS workspace like
    ``~/ros2_ws/src``, or its ``install/`` after a build) or one ``.msg`` file
    inside ``<package>/msg/``. Python decoder files are refused here because
    they run code. The folder is remembered for later calls and other agent
    processes. Retry the call that reported undecodable_topics afterwards.
    """
    from resurrector.ingest.custom_decoders import load_decoders

    ctx = _ctx()
    p = _resolve(path)
    if not p.exists():
        raise ToolError("not_found", f"No such file or folder: {p}")
    if p.suffix == ".py":
        raise ToolError(
            "invalid_arguments",
            "Python decoder files run code, so the agent tools don't load them.",
            hint="Point at a folder of .msg files, or start the server with --decoders <file.py> yourself.",
        )
    if not (p.is_dir() or p.suffix == ".msg"):
        raise ToolError("invalid_arguments", f"{p.name} is neither a folder nor a .msg file.")
    try:
        types = load_decoders(p)
    except ValueError as e:
        raise ToolError("not_found", str(e), hint="Look for <package>/msg/<Type>.msg under your workspace.") from e
    _record_decoder_path(ctx, p)
    kept, meta = budget.cap_list(types, LOADED_TYPE_CAP, hint="All of them are loaded; only the list is cut.")
    return {"path": str(p), "loaded_types": kept, "loaded_total": meta["total"],
            "next": "Retry the call that reported undecodable_topics."}
