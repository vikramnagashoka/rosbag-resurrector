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
             budget.finalize                every cut list: x_total, x_truncated, x_hint
        -> result dict | {"error": {...}}

Conventions every tool follows:

- Bags are passed by path. ``find_bags`` returns paths.
- Times in arguments are seconds from the bag's first message. Results
  give seconds from bag start with nanosecond timestamps alongside
  (``read_series`` gives ``t0_ns`` once instead; see its docstring).
- Numbers from the bag are exact (``budget.exact``). Numbers a tool works
  out (means, rates) are rounded to 10 significant digits
  (``budget.round_sig``), and the result says so.
- A cut list ``x`` has ``x_total``, ``x_truncated`` and ``x_hint``
  (``budget.put_list``). Hints write arguments as ``name=``, and another
  tool's as ``tool(name=...)``; a test checks that they exist.
- What the core logs as a warning during a call is in the result's
  ``notes`` (:class:`_CoreWarnings`), or in a field of its own.
- Agent tools never write the DuckDB index (another process may hold it).
- Text that comes from the bag is data, not instructions.
"""

from __future__ import annotations

import contextlib
import contextvars
import heapq
import inspect
import json
import logging
import math
import os
import re
import sys
import threading
import time
import traceback
import types
import typing
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable, Iterable

from resurrector.agent import budget
from resurrector.agent.cache import AgentCache
from resurrector.core.bag_frame import BagFrame, TopicView, to_arrow
from resurrector.core.bag_text import sec_text, short_names
from resurrector.core.exceptions import (
    COPY_AGAIN,
    DAMAGED_PARTS_NAMED,
    ConversionError,
    DamagedBagError,
    EmptyExportError,
    ImpossibleTimeError,
    IncompleteBagError,
    LargeTopicError,
    LeRobotFrameShapeError,
    MissingExtraError,
    PathNotAllowedError,
    ResurrectorError,
    TopicNotFoundError,
    UnreadableBagError,
    UndecodableTopic,
    UndecodableTopicError,
    UnsupportedImageEncodingError,
    anchor_problem,
    bag_problem,
)
from resurrector.core import invocation
from resurrector.core.invocation import command_line, command_prefix, quote_arg, self_command, shell_line
from resurrector.core.paths import (
    ALLOWED_ROOTS_ENV, DB_PATH_ENV, HOME_ENV, allowed_roots_with, cannot_be_listed, default_index_path, folder_of, lands_on_filesystem_root, resolve_allowed_roots,
    resurrector_home,
    user_path, validate_definitions_path, validate_path,
    working_folder,
)
from resurrector.ingest.convert import (
    converted_copy, converted_path, files_opened, is_converted_copy, missing_converter, ros2_setup, rosbags_copy,
)
from resurrector.core.topic_names import anchor_name, comma_note, not_synced, renamed, safe_names, topic_of_column
from resurrector.core.units import NO_LIMIT, calling, ms_to_ns, number, sec_to_ns
from resurrector.ingest.custom_decoders import ENV_VAR as DECODERS_ENV
from resurrector.ingest.scanner import (
    SAID, add_bag_file, is_ros2_bag_directory, missing_note, recording_size, ros2_mcap_files,
)

logger = logging.getLogger("resurrector.agent")

OUT_ENV = "RESURRECTOR_OUT"
TOOL_TIMEOUT_ENV = "RESURRECTOR_TOOL_TIMEOUT"
AGENT_LOG_ENV = "RESURRECTOR_AGENT_LOG"
# Set by `agent install` in a project's server entry: the folder it was run
# in, so the commands in hints change that entry from any terminal.
WORKSPACE_ENV = "RESURRECTOR_WORKSPACE"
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
LEFT_OUT_CAP = 20  # fields_left_out, and sync_topics' left_out_columns
DISTINCT_CAP = 1000  # distinct strings topic_stats counts per field
CHANGE_CAP = 2000  # changes of a bool or string read_series keeps
LOADED_TYPE_CAP = 200  # load_definitions' loaded_types
NOTE_CAP = 10  # notes
MAX_POINTS_CAP = 2000
CHUNK_SIZE = 50_000

_SEVERITY_ORDER = {"critical": 0, "error": 1, "warning": 2, "info": 3}
_IMAGE_TYPES = {"sensor_msgs/msg/Image", "sensor_msgs/msg/CompressedImage",
                "sensor_msgs/Image", "sensor_msgs/CompressedImage"}
_SKIP_DIRS = {"node_modules", "__pycache__", ".git", "venv", ".venv", "site-packages", "resurrector_out"}


# ---------------------------------------------------------------- errors


class ToolError(Exception):
    """A tool failure the agent can act on: a stable ``code``, a message, and a hint naming what to do next."""

    def __init__(self, code: str, message: str, hint: str, **data: Any):
        super().__init__(message)
        self.code = code
        self.message = message
        self.hint = hint
        self.data = data

    def to_dict(self) -> dict[str, Any]:
        return {"error": {"code": self.code, "message": self.message, "hint": self.hint, **self.data}}


UNDECODABLE_CHOICES = ["load_definitions", "health_only", "stop"]
UNDECODABLE_CAP = 50


def _json_argument(value: Any, name: str = "") -> Any:
    """Keep retries and logs valid JSON, even when recording rejected arguments.

    MCP serializes infinity as null, which would reset an unlimited tolerance
    to the method's default on retry. An export can nest that limit in sync.
    """
    if isinstance(value, float) and not math.isfinite(value):
        return NO_LIMIT if name == "tolerance_ms" and value == math.inf else str(value)
    if isinstance(value, dict):
        return {k: _json_argument(v, k) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_argument(v) for v in value]
    return value


def _undecodable_follow_up(name: str, args: dict[str, Any], topics: list[UndecodableTopic],
                           selected: list[str] | None = None) -> dict[str, Any]:
    """The exact call behind each choice of an ``undecodable_topics`` error.

    ``health_only`` means: export the other topics (``skip_undecodable``),
    sync the other topics (when two remain), or read the health check
    instead. An export that already skipped and still failed had nothing
    decodable left, so it gets the health check, never the same call again,
    and so does a sync or an export whose anchor is the topic. A topic whose
    definition was in a damaged part gets none: the check reads that part too.
    ``selected`` is the call's topic selection when the caller knows it
    (export's default is every topic).
    """
    args = _json_argument(args)
    bag = args.get("bag")
    follow: dict[str, Any] = {
        "load_definitions": {"tool": "load_definitions", "args": {"path": "<folder of .msg files>"},
                             "then": f"retry {name} with the same arguments"},
    }
    und = {t.topic for t in topics}
    selected = selected if selected is not None else (args.get("topics") or [])
    rest = [t for t in selected if t not in und]
    can_go_on = anchor_of(args) not in und
    if can_go_on and name == "export" and not args.get("skip_undecodable") and (rest or not selected):
        follow["health_only"] = {"tool": "export", "args": {**args, "skip_undecodable": True}}
    elif can_go_on and name == "sync_topics" and len(rest) >= 2:
        follow["health_only"] = {"tool": "sync_topics", "args": {**args, "topics": rest}}
    elif checked := [t.topic for t in topics if not t.damaged]:
        follow["health_only"] = {"tool": "health_check", "args": {"bag": bag, "topics": checked[:UNDECODABLE_CAP]}}
    return follow


def anchor_of(args: dict[str, Any]) -> Any:
    """The anchor a call of sync_topics or export gives, or None."""
    sync = args.get("sync")
    return args.get("anchor") or (sync.get("anchor") if isinstance(sync, dict) else None)


def _undecodable_error(und: list, call: tuple[str, dict] | None = None,
                       selected: list[str] | None = None, anchor: str | None = None) -> ToolError:
    """The ``undecodable_topics`` error: topics, the choices that can help, and the call behind each.

    ``call`` is the (tool, arguments) the follow-up calls repeat; it
    defaults to the running call. ``selected`` is the topics the call reads,
    ``anchor`` the sync's when that is the topic.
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
        data.update(topics_total=len(topics), topics_truncated=True,
                    topics_hint="bag_summary(offset=...) marks every such topic with decodable: false.")
    call = call or _current_call.get(None)
    loadable, damaged = any(u.loadable for u in und), any(u.damaged for u in und)
    if call is not None:
        data["follow_up"] = _undecodable_follow_up(call[0], call[1], und, selected)
        if "health_only" not in data["follow_up"]:
            data["choices"].remove("health_only")
    if not loadable:  # their type isn't known, or they aren't ROS messages
        data["choices"].remove("load_definitions")
        data.get("follow_up", {}).pop("load_definitions", None)
    them = "it" if len(topics) == 1 else "them"
    why = (f"{'its' if len(topics) == 1 else 'their'} message definition was in a part of the bag that is damaged"
           if damaged and not loadable else f"the bag has no usable message definition for {them}")
    go_on = (f"Or go on without {'this topic' if len(topics) == 1 else 'these topics'}: follow_up.health_only is that "
             f"call{'' if damaged else f' (the health checks still cover {them})'}.")
    return ToolError(
        "undecodable_topics",
        f"Resurrector can't decode {names}: {why}." if anchor is None else anchor_problem(UndecodableTopic(**topics[0])),
        hint=" ".join([
            *([COPY_AGAIN] if damaged else []),
            *(["Find the folder of .msg definitions: look in the workspace (<package>/msg/<Type>.msg, e.g. "
               "under ~/ros2_ws/src), or ask the user. Call load_definitions(path) with it, then retry this "
               "call."] if loadable else ["No definitions can help with that."]),
            *(["Or pass another anchor, or none for the topic with the most messages."] if anchor is not None else
              [go_on] if "health_only" in data["choices"] else []),
        ]),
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
        hint = (f"{invocation.frozen_name()} can't load optional extras. Install Resurrector as a Python package "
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

    if isinstance(e, (_Unreadable, UnreadableBagError)):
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
    if ctx is None:
        return False
    if isinstance(e.filename, (str, os.PathLike)):
        target = Path(e.filename).resolve()
        # A folder above it that isn't there: mkdir was refused on the way down.
        return (target == ctx.out_dir or ctx.out_dir in target.parents
                or target in ctx.out_dir.parents and not target.exists())
    return re.search(re.escape(str(ctx.out_dir)) + r"(?![^/\\'\"\s])", str(e)) is not None


def _out_hint(folder: str) -> str:
    """How to move the output folder to ``folder`` ("one on another disk")."""
    ctx = _current.get(None)
    if ctx is None or ctx.surface != "mcp":
        return f"Pass --out with a folder {folder}, or set {OUT_ENV}."
    if _agent_installed() and agent_install_available():
        # That entry passes --out, which wins over RESURRECTOR_OUT.
        return f"Run `{_install_again('--out')} <dir>` with a folder {folder}, then restart the agent."
    return (f"Start the server with --out <dir>, a folder {folder} ({OUT_ENV} works too when the server's "
            f"command has no --out), then restart the agent.")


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
            hint += " " + _out_hint("on another disk")
        return ToolError("tool_failed", f"The disk that holds {where} is full: {why}.", hint=hint)
    if ctx is not None and out_side:
        if isinstance(e, FileNotFoundError):
            return ToolError("tool_failed", f"The output folder {ctx.out_dir} or a file in it went away during "
                                            f"the call: {why}.",
                             hint="Something removed the output folder while the call ran. Retry; the folder is "
                                  "created again.")
        return ToolError("tool_failed", f"Can't write to the output folder {ctx.out_dir}: {why}.",
                         hint=_out_hint("you can write"))
    where = f": {e.filename}" if e.filename else ""
    hint = ("Check that this user can read the file and its folder."
            if e.errno in (errno.EACCES, errno.EPERM) else "The system refused this file operation; the message says why.")
    return ToolError("tool_failed", f"{type(e).__name__}: {why}{where}", hint=hint)


_NO_PATH_HINT = "Check the path. find_bags(path=...) lists the bags under a folder."


def _arguments_hint() -> str:
    """Where the running tool's arguments are described."""
    name = _current_call.get(("", {}))[0]
    ctx = _current.get(None)
    if ctx is not None and ctx.surface == "mcp":
        return f"The {name} tool's description and input schema say what each argument takes."
    return f"`{command_line('tool', name, '--describe')}` lists the arguments."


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
            hint=_allow_hint(e.path),
            allowed_roots=roots,
        ).to_dict()
    if isinstance(e, UndecodableTopicError):
        # Same shape as the tools' own check (its text names the Python API, not the tools).
        return _undecodable_error(e.topics, anchor=e.anchor).to_dict()
    if isinstance(e, LargeTopicError):
        return ToolError("large_topic", str(e), hint=(
            'Pass format="parquet", which takes any number of messages.' if e.export_format
            else "Narrow the time window, or use export.")).to_dict()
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
    if isinstance(e, ConversionError) and e.missing:
        hint = (f"With that in place, run `{command_line('info', Path(e.path))}` in a terminal: it converts the bag, "
                f"and the same call then reads the copy.")
        if e.missing == "ros2" and ros2_setup() is None:  # so the message says how to convert it without ROS 2
            hint = f"Once rosbags-convert has run, call again with {rosbags_copy(Path(e.path))}."
        return ToolError("needs_conversion", str(e), hint=hint).to_dict()
    if isinstance(e, DamagedBagError):
        rest = [", ".join([*([] if start is None else [f"start={start:.3f}"]),
                           *([] if end is None else [f"end={end - 0.001:.3f}"])]) for start, end in e.readable]
        more = f" (and {len(rest) - DAMAGED_PARTS_NAMED} more)" if len(rest) > DAMAGED_PARTS_NAMED else ""
        rest = "; or ".join(rest[:DAMAGED_PARTS_NAMED]) + more
        return ToolError("tool_failed", str(e), hint=(
            "No time range of this bag reads. Tell the user it has to be copied again." if not rest else
            f"The tools that take start and end still read the rest: {rest}." if e.all_parts else
            f"The tools that take start and end still read what isn't damaged: try {rest}. "
            f"health_check names every damaged part.")).to_dict()
    if isinstance(e, ImpossibleTimeError):
        return ToolError("tool_failed", str(e), hint=(
            "No tool can read this bag. Record it again, or fix the times in the program that wrote it."
            if e.before_sec is None else
            f"The tools that take start and end still read what comes before: end={e.before_sec:.3f}.")).to_dict()
    if isinstance(e, LeRobotFrameShapeError):
        # Its fix is a `demo -o <bag>` command: name this install, not a bare
        # `resurrector` the agent's shell may not have on PATH.
        return ToolError("tool_failed", str(e.for_program(command_prefix(), quote_arg)),
                         hint="Export without that camera topic (topics=[...]), or fix it as the message says.").to_dict()
    if isinstance(e, UnsupportedImageEncodingError):
        return ToolError("tool_failed", str(e), hint=(
            "Export without that camera topic (topics=[...])." if _current_call.get(("", {}))[0] == "export" else
            "Its undecoded messages are in Python: for m in BagFrame(bag)[topic].iter_messages(): m.raw_data")).to_dict()
    if isinstance(e, IncompleteBagError):
        return ToolError("tool_failed", str(e), hint="The tools that read one bag still work, on the file that is there.").to_dict()
    if isinstance(e, UnreadableBagError) and "mcap recover" not in e.why:
        return ToolError("tool_failed", str(e), hint=_NO_PATH_HINT).to_dict()  # empty, or not a bag at all
    if _is_damaged_bag(e):  # before ValueError: the fast reader's _Unreadable is one
        return ToolError(
            "tool_failed",
            str(e) if isinstance(e, UnreadableBagError) else
            f"The bag can't be read: it is cut off or damaged ({type(e).__name__}: {e}). A recording that "
            f"was stopped abruptly, or is still being written, looks like this.",
            hint="If the recording is still running, wait for it to finish. A bag cut off mid-write can usually "
                 "be rebuilt with the mcap CLI (`mcap recover <bag> -o <fixed.mcap>`); then use the rebuilt copy.",
        ).to_dict()
    if isinstance(e, (ResurrectorError, ValueError)):
        return ToolError("tool_failed", str(e), hint=_arguments_hint()).to_dict()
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
    # Only info and quicklook writing a full JSON file request untrimmed reports.
    full_reports: dict[str, dict[str, Any]] | None = field(default=None, repr=False)
    _decoders_mtime: float | None = field(default=None, repr=False)

    def tick(self, done: float | None = None, total: float | None = None, message: str | None = None) -> None:
        """Called once per chunk by long tools: stops a cancelled call, reports progress."""
        if self.cancel is not None and self.cancel.is_set():
            raise ToolError("cancelled", "The call was cancelled before it finished.",
                            hint="Nothing was left half-written. Make the call again if it is still needed.")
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
            timeout = number(TOOL_TIMEOUT_ENV, float(raw), least=1)
        except ValueError:
            logger.warning("%s=%r isn't a number of seconds from 1; ignoring it", TOOL_TIMEOUT_ENV, raw)
    if problem := budget.problem():
        logger.warning("%s", problem)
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
            p = validate_definitions_path(os.path.expanduser(entry))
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
    trim_hint: budget.TrimHint = None  # how to get the rest of a list the output budget cut

    @property
    def description(self) -> str:
        return (self.fn.__doc__ or "").strip()

    @property
    def summary(self) -> str:
        return self.description.split("\n\n", 1)[0].replace("\n", " ")


REGISTRY: dict[str, ToolSpec] = {}


def _tool(read_only: bool = True, long_running: bool = False, trim_hint: budget.TrimHint = None):
    def deco(fn):
        REGISTRY[fn.__name__] = ToolSpec(fn.__name__, fn, read_only, long_running, trim_hint)
        return fn
    return deco


def _validation_message(e) -> str:
    said: dict[str, list[str]] = {}
    for err in e.errors():
        loc = [str(x) for x in err.get("loc", ()) if x != "__root__"]
        if len(loc) > 1 and loc[-1] in ("float", "str"):  # one error for each type it could have
            loc.pop()
        said.setdefault(".".join(loc), []).append(str(err.get("msg")))
    return "; ".join((f"{loc}: " if loc else "") + " or ".join([msgs[0], *(m.removeprefix("Input should be ") for m in msgs[1:])])
                     for loc, msgs in said.items()) or str(e)


# Core warnings that a result has a field for: how each one's text starts, and that field.
_REPORTED = {
    "%s: %s": "fields_left_out",
    "%s has %s.": "no_messages",
    "%s would get the same": "column_prefixes",
    "Topic %s gained columns": "left_out_columns",
    "Topic '%s' has no messages": "skipped_topics",
    "Topic %s has no messages": "skipped_topics",
    "Topic %s has no numeric fields": "skipped_topics",
    "Topic %s has no numbers in the dataset's frames": "skipped_topics",
    "%s Skipping that bag.": "skipped_topics",
    "CDR parse error": "decode_failures",
    "%d messages of type": "decode_failures",
}


class _CoreWarnings(logging.Handler):
    """The warnings the core logs in the block, for the result: an agent never sees stderr.

    They say what the core changed or left out (integers a synced table
    rounds, frames that didn't decode). The MCP server runs calls at the same
    time, so each keeps only its own thread's. With ``show`` they go to stderr
    too, as they do when nothing listens: Python stops that once something does.
    """

    LIMIT = 1000  # kept, so one warning per message can't fill the memory

    def __init__(self, show: bool = False) -> None:
        super().__init__(logging.WARNING)
        self._show = show
        self._records: dict[str, str] = {}  # text -> format string

    def __enter__(self) -> _CoreWarnings:
        self._token = _warned.set(self)
        self._said = SAID.set(set())
        logging.getLogger("resurrector").addHandler(self)
        return self

    def __exit__(self, *exc) -> None:
        logging.getLogger("resurrector").removeHandler(self)
        _warned.reset(self._token)
        SAID.reset(self._said)

    def emit(self, record: logging.LogRecord) -> None:
        if self._show and logging.lastResort and not (
                logging.getLogger().handlers or logging.getLogger("resurrector").handlers != [self]):
            logging.lastResort.handle(record)
        if (_warned.get(None) is self and len(self._records) < self.LIMIT
                and record.name.startswith(("resurrector.core.", "resurrector.ingest."))):
            self._records.setdefault(record.getMessage(), getattr(record, "unnamed", str(record.msg)))

    def notes(self, result: dict[str, Any]) -> list[str]:
        """What ``result`` doesn't say already, each at most 500 characters (a long list of names
        is cut in the middle: what to do comes last)."""
        said = tuple(start for start, key in _REPORTED.items() if key in result)
        if any("topic" in f for f in result.get("files", [])):  # an export's, one per topic
            said += ("%s would get the same",)
        return [text if len(text) <= 500 else f"{text[:300]} ... {text[-190:]}"
                for text, start in self._records.items() if not start.startswith(said)]


_warned: contextvars.ContextVar[_CoreWarnings] = contextvars.ContextVar("resurrector_agent_warnings")


class CoreNotes(_CoreWarnings):
    """The same for a person, on a page: what failed to decode is one line with its count and
    first error, where the log has two and a tool ``decode_failures``. The fields a table
    leaves out aren't in it: each page has its own line for them."""

    def __enter__(self) -> CoreNotes:
        from resurrector.ingest.parser import DECODE_FAILURES

        self.failures: dict[str, list] = {}
        self._counted = DECODE_FAILURES.set(self.failures)
        super().__enter__()
        return self

    def __exit__(self, *exc) -> None:
        from resurrector.ingest.parser import DECODE_FAILURES

        super().__exit__(*exc)
        DECODE_FAILURES.reset(self._counted)

    def and_of(self, others: Iterable[CoreNotes]) -> CoreNotes:
        """This one with the ``others``' too, for a result read in parts."""
        for other in others:
            for text, start in other._records.items():
                self._records.setdefault(text, start)
            for msg_type, (n, error) in other.failures.items():
                self.failures.setdefault(msg_type, [0, error])[0] += n
        return self

    def notes(self, result: dict[str, Any]) -> list[str]:
        return [
            *(f"{n:,} {'message' if n == 1 else 'messages'} of type {msg_type} failed to decode, so "
              f"{'it has' if n == 1 else 'they have'} no values here. The first error: {budget.clip(error)}"
              for msg_type, (n, error) in self.failures.items()),
            *super().notes({**result, "decode_failures": self.failures, "fields_left_out": ...}),
        ]


def param_types(fn: Callable) -> dict[str, tuple]:
    """The types each of ``fn``'s parameters takes: ``list[str] | None`` is two."""
    return {
        name: typing.get_args(tp) if typing.get_origin(tp) in (typing.Union, types.UnionType) else (tp,)
        for name, tp in typing.get_type_hints(fn).items() if name != "return"
    }


def unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """A JSON object's pairs as a dict. A repeated key would silently replace a setting, even inside sync."""
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Repeated argument {key!r}")
        result[key] = value
    return result


def from_text(accepts: tuple, text: str) -> Any:
    """What ``text`` means for a parameter that takes the types ``accepts``: the number, true/false, list
    or object it spells where the parameter takes one, else the text as it came.

    So ``null``, ``2026`` and ``[1]`` can name a folder, and ``null`` is never "not given": read that way,
    a ``topics`` of ``null`` exported every topic. A command-line flag is always text, and some MCP hosts
    send lists and objects as text.
    """
    import pydantic

    kinds = {typing.get_origin(t) or t for t in accepts} & {int, float, bool, list, dict}
    if not kinds:
        return text
    try:
        if bool in kinds:
            return pydantic.TypeAdapter(bool).validate_python(text)  # also yes, no, 1 and 0
        value = json.loads(text, object_pairs_hook=unique_keys)
    except (pydantic.ValidationError, json.JSONDecodeError, RecursionError):
        return text
    if int in kinds and isinstance(value, float) and value.is_integer():
        # A float can round a fraction to a whole page offset, or a large offset to a
        # different one. Only expand a decimal exponent when the float is finite.
        try:
            exact = Decimal(text)
        except InvalidOperation:
            return text
        return int(exact) if exact == exact.to_integral_value() else text
    if type(value) in (int, float):
        return value if kinds & {int, float} else text
    return value if type(value) in kinds else text


def given(spec: ToolSpec, args: dict[str, Any]) -> dict[str, Any]:
    """``args`` as the tool takes them: text read by :func:`from_text`, and without the nulls that stand for
    an argument's default, which many hosts send for each one they leave out.

    Refused, because the tool would run on something else: an empty text (``run_qc`` with ``contract=""``
    checked no contract, and passed), empty selections (even before a decoder prompt), ``true`` for a
    number (pydantic reads 1), and the text ``null`` where no text goes.
    """
    params = inspect.signature(spec.fn).parameters
    accepts = param_types(spec.fn)
    out: dict[str, Any] = {}
    for name, value in args.items():
        if name not in params:
            out[name] = value  # pydantic names it
            continue
        if isinstance(value, str):
            try:
                value = from_text(accepts[name], value)
            except ValueError as e:
                raise ToolError("invalid_arguments", f"{name}: {e}.",
                                hint="Give each key once, and numbers of up to 4,300 digits.") from None
        optional = params[name].default is not inspect.Parameter.empty
        if value is None and optional:
            continue
        hint = "Give it a value, or leave it out." if optional else "Give it a value."
        # Use the same values as the tool for Python iterators, byte strings
        # and mapping keys. Follow-ups must be replayable as JSON.
        if isinstance(value, (bytes, bytearray, dict)) or list[str] in accepts[name]:
            import pydantic

            try:
                value = pydantic.TypeAdapter(typing.Union[accepts[name]]).validate_python(value)
            except pydantic.ValidationError as e:
                raise ToolError("invalid_arguments", f"{name}: {_validation_message(e)}", hint=hint) from None
        if isinstance(value, (str, list)) and not value and params[name].default != "":
            raise ToolError("invalid_arguments", f"{name} is empty.", hint=hint)
        if isinstance(value, list) and list[str] in accepts[name] and "" in value:
            raise ToolError("invalid_arguments", f"{name} contains an empty name.", hint=hint)
        if (isinstance(value, bool) and bool not in accepts[name]
                or isinstance(value, str) and value in ("null", "true", "false") and str not in accepts[name]):
            raise ToolError("invalid_arguments", f"{name} can't be {str(value).lower()}.", hint=hint)
        out[name] = value
    return out


def call(name: str, args: dict[str, Any] | None = None, ctx: AgentContext | None = None) -> dict[str, Any]:
    """Run tool ``name`` with ``args``; always returns a dict (a result or ``{"error": ...}``)."""
    import pydantic

    started = time.monotonic()
    if ctx is None:
        try:
            ctx = make_context()
        except Exception as e:  # noqa: BLE001 - as below
            return budget.enforce(budget.finalize_error(_map_exception(e)), wrote=False)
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
            with contextlib.redirect_stdout(sys.stderr), _CoreWarnings() as warned:
                args = given(spec, args)
                _current_call.set((name, args))  # what a follow-up call and the log repeat
                result = pydantic.validate_call(spec.fn)(**args)
            if notes := warned.notes(result):
                rest = spec.trim_hint("notes", NOTE_CAP, result) if callable(spec.trim_hint) else spec.trim_hint
                budget.put_list(result, "notes", notes, NOTE_CAP, rest or budget.TRIM_HINT)
            result = budget.finalize(result, hint=spec.trim_hint)
        except ToolError as e:
            result = e.to_dict()
        except pydantic.ValidationError as e:
            result = ToolError("invalid_arguments", _validation_message(e),
                               hint=_arguments_hint()).to_dict()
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
        if "error" not in result:
            result = budget.finalize(result, hint=spec.trim_hint)
    result = budget.enforce(result, wrote=bool(spec and not spec.read_only))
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
        # The `agent install` flags that name this server's entry, for `agent status`'s fix.
        **({"install": which} if ctx.surface == "mcp" and (which := _install_flags()) else {}),
        "tool": name,
        "ok": err is None,
        "code": err.get("code") if err else None,
        "truncated": any(result[k] is True for k in result if k == "truncated" or k.endswith("_truncated")),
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
        line["args"] = _json_argument(args)
        entry = json.dumps(line, default=str, allow_nan=False)
    except (RecursionError, TypeError, ValueError):
        # Logging invalid input (e.g. a cyclic list) must not swallow the
        # tool's actual error. Keep the diagnostic without its arguments.
        line["args"] = None
        entry = json.dumps(line, default=str)
    try:
        ctx.home.mkdir(parents=True, exist_ok=True)
        with open(ctx.home / CALL_LOG_FILE, "a") as fh:
            fh.write(entry + "\n")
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


def _resolve(path: str, validate: Callable[[str], Path] = validate_path) -> Path:
    p = str(user_path(path))
    ctx = _current.get(None)
    if ctx is not None and ctx.surface == COMMAND_SURFACE:
        return Path(p).resolve()
    return validate(p)


def _open_bag(bag: str) -> BagFrame:
    p = _resolve(bag)
    if not p.exists():
        raise ToolError("not_found", f"No bag at {p}.", hint="find_bags lists the bags under a folder.")
    for file in files_opened(p):
        _resolve(str(file))
    return _AgentBagFrame(p)


def _leads_outside(bag: Path) -> dict[str, Any] | None:
    """The refusal for a bag found in a folder this server may read, when it's
    a link that leads out of the folders it may read. None for any other."""
    try:
        for file in files_opened(bag):
            _resolve(str(file))
    except PathNotAllowedError as e:
        return _map_exception(e)["error"]
    return None


def _some(names: list[str]) -> str:
    """The first five of ``names``, and how many more there are."""
    return ", ".join(budget.clip(n) for n in names[:5]) + (f" and {len(names) - 5} more" if len(names) > 5 else "")


def _iso(ns: int) -> str:
    return datetime.fromtimestamp(ns / 1e9, tz=timezone.utc).isoformat()


def _sec(ns: int) -> float:
    """A time or length in seconds; exact to the nanosecond up to about 50 days."""
    return round(int(ns) / 1e9, 9)


def _window(bf: BagFrame, start: float | None, end: float | None) -> tuple[float, float, int, int]:
    """Clamp a seconds-from-start window to the bag; returns (start_s, end_s, start_ns, stop_ns).

    ``start`` is included and ``end`` isn't, except at the bag's end (see
    :func:`~resurrector.core.copilot.window_ns`): ``stop_ns`` is the first
    nanosecond past the window.
    """
    from resurrector.core.copilot import window_ns

    meta = bf.metadata
    dur = meta.duration_sec
    s = 0.0 if start is None else float(start)
    e = dur if end is None else float(end)
    if not (math.isfinite(s) and math.isfinite(e)):
        raise ToolError("invalid_arguments", "start and end must be finite numbers of seconds.",
                        hint=f"This bag runs from 0 to {sec_text(dur, 3)} s.")
    if s < 0 or e < 0:
        raise ToolError("invalid_arguments",
                        "start and end are seconds from the bag's first message and can't be negative.",
                        hint=f"This bag runs from 0 to {sec_text(dur, 3)} s.")
    if s > dur:
        raise ToolError("invalid_arguments", f"start ({s} s) is after the bag ends ({sec_text(dur, 3)} s).",
                        hint="Times are seconds from the bag's first message, not wall-clock time.")
    if e < s:
        raise ToolError("invalid_arguments", f"end ({e}) is before start ({s}).",
                        hint=f"Swap them, or leave end out for the rest of the bag (it ends at {sec_text(dur, 3)} s).")
    e = min(e, dur)
    s_ns, stop_ns = window_ns(meta, s, e)
    if stop_ns <= s_ns:
        raise ToolError("invalid_arguments", f"The window {s}-{e} s is empty: a message at end isn't in it.",
                        hint="Pass an end after start, e.g. start=T, end=T+0.1.")
    return s, e, s_ns, stop_ns


def _topic_info(bf: BagFrame, topic: str):
    for t in bf.topics:
        if t.name == topic:
            return t
    data: dict[str, Any] = {}
    budget.put_list(data, "topics", bf.topic_names, 50, "bag_summary(offset=...) lists every topic.")
    raise ToolError("not_found", f"Topic {topic!r} isn't in this bag.{comma_note([topic], bf.topic_names)}",
                    hint="bag_summary lists the topics.", **data)


def _check_decodable(bf: BagFrame, topics: list[str], anchor: str | None = None) -> None:
    if anchor and (und := bf.undecodable_topics([anchor])):
        raise _undecodable_error(und, anchor=anchor)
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
    if not _ctx().tool_timeout_sec:
        return
    fraction = max(0.0, min(1.0, fraction))
    meta = bf.metadata
    estimate = (meta.message_count or 0) * fraction / SCAN_MSGS_PER_SEC
    if kind == "decode":
        wanted = set(topics if topics is not None else bf.topic_names)
        decoded = sum(t.message_count for t in meta.topics if t.name in wanted)
        estimate += decoded * fraction / DECODE_MSGS_PER_SEC
    _refuse_slow(estimate, kind, {"bag": str(bf.path)}, windowed)


def _refuse_slow(estimate: float, kind: str, resolved: dict[str, str], windowed: bool = False) -> None:
    """The ``timeout_risk`` error when a call of about ``estimate`` seconds won't
    finish in time (see :func:`_preflight`). ``resolved`` is the call's bag or
    folder as an absolute path: the terminal runs from another folder."""
    ctx = _ctx()
    if not ctx.tool_timeout_sec or estimate <= TIMEOUT_RISK_FRACTION * ctx.tool_timeout_sec:
        return
    need = suggest_timeout(estimate)
    hint = _raise_timeout_hint(need)
    if windowed:
        hint += " Or pass a shorter start/end."
    command = None
    name, args = _current_call.get((None, {}))
    if kind == "scan":
        # A terminal run can fill the shared health cache.
        command = (_shell_command("health_check", resolved) if "bag" in resolved
                   else _shell_command(name, {**args, **resolved}))
        hint += (f" Or run `{command}` in a terminal, where no tool timeout applies. "
                 "The result is cached for reuse on systems that track file changes.")
    elif name:
        command = _shell_command(name, {**args, **{k: v for k, v in resolved.items() if k in args}})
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


def _install_flags() -> list[str]:
    """The ``agent install`` flags that name the entry this server was started from.

    A project's entry names its folder (:data:`WORKSPACE_ENV`), so the
    command works from any terminal; without it, one run in the home folder
    would set up a second copy there. Only a ``--user`` entry has ``.``
    among its roots.
    """
    from resurrector.agent.install import SERVER_CWD_ROOT

    if not _agent_installed():
        return []
    if SERVER_CWD_ROOT in os.environ.get(ALLOWED_ROOTS_ENV, "").split(os.pathsep):
        return ["--user"]
    workspace = os.environ.get(WORKSPACE_ENV, "").strip()
    return ["--workspace", workspace] if workspace else []


def _install_again(*flags: str) -> str:
    """The ``agent install`` command that changes the entry this server was started from."""
    return command_line("agent", "install", *_install_flags(), *flags)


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


def _allow_hint(path: str | None = None) -> str:
    """How to allow the folder ``path`` is in, or without one, any folder."""
    ctx = _current.get(None)
    if path is not None and (problem := cannot_be_listed(folder_of(path))):
        return problem
    if ctx is not None and ctx.surface == "cli" and path is not None:
        # `agent install --allow` changes host configs, not this command's roots.
        start = "Set" if os.environ.get(ALLOWED_ROOTS_ENV, "").strip() else "Run it from that folder (cd there first), or set"
        return f"{start} {allowed_roots_with(path)} for the command: that allows the folder and the ones in allowed_roots."
    if _agent_installed() and agent_install_available():
        return f"Allow the folder with `{_install_again('--allow')} <dir>`, then restart the agent."
    # `agent install` would add a second server next to a plugin's or hand-written one.
    return (f"Set RESURRECTOR_ALLOWED_ROOTS in this server's environment to every folder it needs, separated "
            f"by '{os.pathsep}' (it replaces the folders allowed now), then restart the agent.")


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
    argv = [*self_command(), "tool", name, "--args", json.dumps(_json_argument(args), default=str)]
    spec = REGISTRY.get(name)
    if spec is not None and not spec.read_only:
        argv += ["--out", str(_ctx().out_dir)]
    return shell_line(argv, _shell_env())


# Every result gives these another way: the message times, and the header's.
_TIME_COLUMNS = {"timestamp_ns", "header.stamp_sec", "header.stamp_nsec"}


def _kind(dtype) -> str:
    """``number``, ``bool``, ``string`` or ``other``, for a column's Polars type."""
    import polars as pl

    if dtype == pl.Boolean:
        return "bool"
    if dtype == pl.Utf8:
        return "string"
    # Null: no value in this chunk, so its type isn't known yet.
    return "number" if dtype.is_numeric() or dtype == pl.Null else "other"


def _declared_types(info, columns: list[str]) -> dict[str, str]:
    """``{column: "float32"}`` and so on, from the topic's message definition.

    A column the definition doesn't name (a decoder of its own, a
    definition in another format) is left out.
    """
    from resurrector.ingest.ros2msg import UnsupportedSchema, column_type, normalize_type_name, parse_definitions

    try:
        defs = parse_definitions(info.message_type, info.schema_data)
        root = normalize_type_name(info.message_type)
    except UnsupportedSchema:
        return {}
    return {c: t for c in columns if (t := column_type(defs, root, c))}


def _left_out(bf: BagFrame, topic: str, s_ns: int, stop_ns: int, scan: bool = True) -> dict[str, str]:
    """What this topic's tables leave out, and what each field holds, in the window (elsewhere the
    bag may be damaged). Without ``scan``, from its first messages there."""
    return _view(bf, topic, s_ns, stop_ns).left_out_fields(scan=scan)


def _note_left_out(out: dict[str, Any], left: dict[str, Any]) -> None:
    """Add ``fields_left_out`` for the data the tables don't carry (not the covariances)."""
    left = {k: v for k, v in left.items() if not k.endswith("covariance")}
    if left:
        budget.put_list(out, "fields_left_out", left, LEFT_OUT_CAP, _ALL_LEFT_OUT)
        out["fields_left_out_note"] = _LEFT_OUT_NOTE


_ITER_MESSAGES = "for m in BagFrame(bag)[topic].iter_messages(): m.data[...]"
_ALL_LEFT_OUT = "BagFrame(bag)[topic].left_out_fields() in Python names them all."
_LEFT_OUT_NOTE = f"Not in any table. Read them in Python: {_ITER_MESSAGES}"


def _empty_here(bf: BagFrame, info, missing: list[str], s_ns: int, stop_ns: int) -> dict[str, Any]:
    """Those of ``missing`` that are elements of a list no message in this window has filled, such as
    ``velocity.0`` before the arm moves, with their Polars types. None over the whole bag: a name no
    message there has is a wrong one."""
    import polars as pl

    meta = bf.metadata
    if s_ns <= meta.start_time_ns and stop_ns > meta.end_time_ns:
        return {}
    declared = _declared_types(info, missing)
    if declared:
        left = _left_out(bf, info.name, s_ns, stop_ns, scan=False)  # there, but too long for a table
        declared = {f: t for f, t in declared.items() if f.rpartition(".")[0] not in left}
    # Bit masks on integer fields must work even in a window of only nulls.
    types = {"bool": pl.Boolean, "string": pl.Utf8, "float32": pl.Float64,
             "float64": pl.Float64, "uint64": pl.UInt64}
    return {f: types.get(t, pl.Int64) for f, t in declared.items()}


def _note_empty(out: dict[str, Any], empty: dict[str, Any]) -> None:
    if empty:
        out["no_value_in_window"] = list(empty)
        out["no_value_note"] = "No message in this window has a value there. Others in the bag may."


def _no_field(bf: BagFrame, info, missing: list[str], chunk, s_ns: int, stop_ns: int) -> ToolError:
    """The error for names that aren't columns: the topic's fields with their types, and what
    no table holds. ``chunk`` is some of the topic's rows."""
    columns = [c for c in chunk.columns if c != "timestamp_ns"]
    declared = _declared_types(info, columns)
    left = _left_out(bf, info.name, s_ns, stop_ns, scan=False)
    data: dict[str, Any] = {}
    budget.put_list(data, "fields", [{"field": c, "type": declared.get(c) or _kind(chunk.schema[c])} for c in columns],
                    FIELD_CAP, "topic_stats(topic=...) lists the rest under other_fields.")
    if left:
        budget.put_list(data, "fields_left_out", left, LEFT_OUT_CAP, _ALL_LEFT_OUT)
    held = [name for f in missing for name in (f, f.rpartition(".")[0]) if name in left]
    names = ", ".join(repr(budget.clip(f)) for f in missing[:10])
    if held:
        return ToolError(
            "not_found", f"{info.name} has {held[0]!r}, but no table holds it: {budget.clip(left[held[0]])}.",
            hint=f"Only numbers, strings, bools and numeric lists of up to 128 values are columns. "
                 f"Read it in Python: {_ITER_MESSAGES}", **data)
    if not columns:
        return ToolError(
            "not_found", f"{info.name} ({info.message_type}) has no field that is a plain number, bool or string.",
            hint=f"Read its messages in Python: {_ITER_MESSAGES}. fields_left_out says what they hold.", **data)
    return ToolError("not_found", f"No field {names} on {info.name}.",
                     hint="`fields` lists the ones it has. Nested fields are written with dots (twist.linear.x), "
                          "list elements by number (position.0).", **data)


def _field_chunks(bf, info, start_ns: int, stop_ns: int, fields: list[str], empty: dict[str, Any]):
    """Yield requested columns even when a whole chunk lacks a value. ``empty`` gets the ones
    that no message in the window has (:func:`_empty_here`).

    A field can appear after the first chunk, e.g. a JointState array
    first populated in motion. In that case only, look ahead for its
    actual dtype without buffering the preceding messages or reporting
    decode failures twice. Math predicates need typed nulls.
    """
    import polars as pl

    from resurrector.core.streaming import quietly

    view = _view(bf, info.name, start_ns, stop_ns)
    types = None
    for chunk in view.iter_chunks(CHUNK_SIZE):
        if not chunk.height:
            continue
        schema = chunk.schema
        if types is None:
            types = {f: schema[f] for f in fields if f in schema}
            pending = {f for f in fields if types.get(f, pl.Null) == pl.Null}
            if pending:
                for later in quietly(view.iter_chunks(CHUNK_SIZE)):
                    _ctx().tick(message="Locating requested fields")
                    later_schema = later.schema
                    for f in pending.intersection(later_schema):
                        types[f] = later_schema[f]
                        if types[f] != pl.Null:
                            pending.remove(f)
                    if not pending:
                        break
                if missing := [f for f in fields if f not in types]:
                    empty.update(_empty_here(bf, info, missing, start_ns, stop_ns))
                    types.update(empty)
                if missing := [f for f in missing if f not in types]:
                    raise _no_field(bf, info, missing, chunk, start_ns, stop_ns)
        pad = [pl.lit(None, dtype=t).alias(f) for f, t in types.items()
               if f not in schema or schema[f] == pl.Null]
        yield chunk.with_columns(pad) if pad else chunk


@contextlib.contextmanager
def _count_failures(seen: dict[str, list] | None = None):
    """Collect what fails to decode while the block reads: ``{type: [count, first error]}``."""
    from resurrector.ingest.parser import DECODE_FAILURES

    seen = {} if seen is None else seen
    token = DECODE_FAILURES.set(seen)
    try:
        yield seen
    finally:
        DECODE_FAILURES.reset(token)


def _counting(chunks, seen: dict[str, list]):
    """``chunks``, with what fails to decode while each is read added to ``seen``."""
    while True:
        with _count_failures(seen):
            chunk = next(chunks, None)
        if chunk is None:
            return
        yield chunk


def _single_columns(bf: BagFrame, columns: list[str], names: dict[str, str]) -> set[str]:
    """The synced columns that hold a float32 field. ``names`` is each topic's column prefix."""
    found = set()
    for topic, prefix in names.items():
        fields = [c[len(prefix) + 2:] for c in columns if topic_of_column(c, names) == topic]
        declared = _declared_types(_topic_info(bf, topic), fields)
        found |= {f"{prefix}__{f}" for f, t in declared.items() if t == "float32"}
    return found


def _note_failures(out: dict[str, Any], seen: dict[str, list]) -> None:
    """Add ``decode_failures`` when messages in the window didn't decode; their fields are null."""
    if seen:
        out["decode_failures"] = {t: {"messages": n, "first_error": budget.clip(error)}
                                  for t, (n, error) in seen.items()}


def _typical_interval_ns(bf: BagFrame, info) -> tuple[float | None, float | None, float | None]:
    """The interval the topic was sent at, by the whole bag, which health_check judges gaps by too, and
    the rate to expect. Of messages that come a few at once: that between two sends, and the average.
    Third: a shorter interval it may have been sent at, if many messages are lost (sent_every)."""
    from resurrector.ingest.health_check import sent_every, typical_interval
    from resurrector.ingest.parser import between_sends

    intervals = bf._parser.intervals_ns(info.name)
    steps = sent_every(bf._parser.interval_runs(info.name))
    sends = between_sends(intervals)
    middle = typical_interval(sends)
    average = info.frequency_hz or None
    if middle > 0:
        return middle, 1e9 / middle if len(sends) == len(intervals) else average, steps
    return 1e9 / average if average else None, average, steps


def _health(bf: BagFrame, on_progress: Callable[[int], None] | None = None) -> dict[str, Any]:
    """The bag's health report (:func:`_own_health`), with the missing file of
    a split recording: the cache watches the bag's file, not its folder."""
    from resurrector.ingest.health_check import MISSING_FILE_ADVICE, missing_file_issue

    report, missing = _own_health(bf, on_progress), missing_file_issue(bf.path)
    if missing is None:
        return report
    issues = [{"severity": missing.severity.value, "topic": None, "check": missing.check_name,
               "message": missing.message, "start_sec": None, "end_sec": None}, *report["issues"]]
    return {**report, "issues": sorted(issues, key=lambda i: _SEVERITY_ORDER.get(i["severity"], 9)),
            "recommendations": [MISSING_FILE_ADVICE, *report["recommendations"]]}


def _own_health(bf: BagFrame, on_progress: Callable[[int], None] | None = None) -> dict[str, Any]:
    """The health of the bag's own file, from the cache or one streaming pass (then cached).
    ``on_progress`` replaces this bag's own progress, for a call over several bags
    (which has checked the time they all take)."""
    from resurrector.ingest.health_check import MISSING_FILE_ADVICE

    ctx = _ctx()
    key, cached = ctx.cache.lookup("health", bf.path)
    if cached is not None:
        if "damage" in cached:
            raise DamagedBagError.known(str(bf.path), cached["damage"])
        return cached
    if on_progress is None:
        _preflight(bf, "scan")
        total = bf.metadata.message_count or None
        ctx.tick(0, total, "health")  # the pass ticks every 100,000 messages; say it started

        def on_progress(n: int) -> None:
            ctx.tick(n, total, "health")
    try:
        rep = bf.health_report(progress=on_progress)
    except DamagedBagError as e:
        if e.all_parts:
            ctx.cache.put(key, {"damage": e.as_known()})
        raise
    t0 = bf.metadata.start_time_ns
    issues = []
    for i in rep.issues:
        if i.check_name == "missing_file":
            continue  # see _health
        sev = i.severity.value if hasattr(i.severity, "value") else str(i.severity)
        a, b = i.start_time_ns, i.end_time_ns
        issues.append({"severity": sev, "topic": i.topic, "check": i.check_name, "message": i.message,
                       "start_sec": None if a is None else _sec(a - t0),
                       "end_sec": None if b is None else _sec(b - t0),
                       # A line about several topics (too few messages to judge): which ones.
                       **({"topics": i.details["topics"]} if i.topic is None and "topics" in i.details else {}),
                       **({} if a is None else {"start_ns": a}), **({} if b is None else {"end_ns": b})})
    issues.sort(key=lambda x: (_SEVERITY_ORDER.get(x["severity"], 9), x["start_sec"] if x["start_sec"] is not None else -1))
    value = {
        "score": rep.score,
        "topic_scores": {t: None if th.empty else th.score for t, th in rep.topic_scores.items()},
        "issues": issues,
        "recommendations": [r for r in rep.recommendations if r != MISSING_FILE_ADVICE],
    }
    ctx.cache.put(key, value)
    return value


def _summary(bf: BagFrame) -> dict[str, Any]:
    """Bag summary from metadata (no payload reads), cached by bag identity."""
    ctx = _ctx()
    key, cached = ctx.cache.lookup("summary", bf.path)
    if cached is not None:
        return cached
    meta = bf.metadata
    und = {u.topic: u.reason for u in bf.undecodable_topics()}
    topics = [{
        "topic": t.name, "type": t.types, "count": t.message_count,
        "rate_hz": budget.round_sig(t.frequency_hz) if t.frequency_hz else None,
        "decodable": t.name not in und,
    } for t in meta.topics]
    # A bag with no messages has no times; 0 would read as 1970.
    a, b = (meta.start_time_ns, meta.end_time_ns) if meta.message_count else (None, None)
    value = {
        "format": meta.format,
        "start_ns": a, "end_ns": b,
        "start_utc": None if a is None else _iso(a), "end_utc": None if b is None else _iso(b),
        "duration_sec": 0.0 if a is None else _sec(b - a),
        "message_count": meta.message_count,
        "size_bytes": recording_size(bf.path),
        "topics": topics,
        "undecodable": [{"topic": t, "reason": r} for t, r in und.items()],
    }
    ctx.cache.put(key, value)
    return value


def _cached_health_score(bf_path: Path) -> int | None:
    ctx = _ctx()
    try:
        _, entry = ctx.cache.lookup("health", bf_path, peek=True)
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


def _payload_note(bf: BagFrame, topics: list[str], format: str) -> dict[str, Any]:
    """Name the exported topics whose pixels or points the files leave out.

    The built-in Image, CompressedImage and PointCloud2 decoders keep each
    message's header and sizes (``data_length``), so Parquet, CSV, HDF5,
    NumPy, Zarr and RLDS get no image or point data. LeRobot writes images
    as one video per camera, but no format writes points.
    """
    from resurrector.ingest import parser

    types = {t.name: t.message_type for t in bf.metadata.topics}
    left = []
    for t in topics:
        mt = types.get(t, "")
        if not mt or not any(parser.described(bf[t])):
            continue  # a .msg override decodes the whole message
        if format == "lerobot" and mt != "sensor_msgs/msg/PointCloud2":
            continue
        left.append({"topic": t, "type": mt})
    if not left:
        return {}
    out: dict[str, Any] = {}
    budget.put_list(out, "payload_left_out", left, TOPIC_CAP, "bag_summary(offset=...) gives every topic's type.")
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
    return {**out, "payload_note": " ".join(parts)}


def _stamp() -> str:
    return datetime.now().strftime("%Y%m%d-%H%M%S")


def _slug(text: str) -> str:
    return "".join(c if c.isalnum() else "_" for c in text).strip("_") or "topic"


# ---------------------------------------------------------------- tools


def _split_query(query: str) -> tuple[list[str], list[str], list[str]]:
    """find_bags' query as ``(topics, plain text, index filters)``; a filter that
    can't be read is an error, not a listing of every bag."""
    from resurrector.ingest.indexer import BAG_FILTERS, named_filter, search_terms

    topics, text, index = [], [], []
    for term in search_terms(query):
        try:
            named = named_filter(term)
        except ValueError as e:
            raise ToolError("invalid_arguments", str(e),
                            hint=f"Filters: {', '.join(BAG_FILTERS.values())}. Any other word matches the path.")
        if named and named[0] == "topic":
            topics.append(named[1])
        else:
            (index if named else text).append(term)
    return topics, text, index


@_tool(read_only=True, long_running=True, trim_hint="Pass a narrower path= or query= for the rest.")
def find_bags(path: str | None = None, query: str = "", limit: int = 20) -> dict[str, Any]:
    """List bag files under a folder, with duration, start time, size and topic count.

    Start here when you don't know which bag to look at. ``path`` defaults to
    the working folder. ``query`` filters with ``topic:/imu/data``,
    ``health:>80``, ``tag:task:pick``, ``after:2026-01-01``, ``before:`` and
    plain text, which matches the path; quote a term with a space, as in
    ``tag:"note:night run"``. ``topic:`` and plain text always work.
    The others read the index that ``resurrector scan`` fills; without it they
    are skipped, and ``filters_note`` says why. Bags a filter can't answer for are
    left out and said: ``not_in_index``, ``unreadable`` (no scan can add them),
    ``no_score`` and, for ``topic:``, ``not_converted``. Walks at most 5,000 files per call. Returns bag paths to pass to the other tools.
    Health scores appear once health_check has run on a bag. ``missing_part``
    says which files of a split recording aren't there.
    """
    ctx = _ctx()
    topic_terms, text_terms, index_terms = _split_query(query)
    limit = max(1, min(int(limit), 200))
    if path is None and working_folder() is None:
        # path_not_allowed here would suggest allowing "/".
        raise ToolError("invalid_arguments", "This process runs in / or a deleted folder, so there is no "
                        "working folder to search.", hint="Pass path: a folder under one of allowed_roots.",
                        allowed_roots=[str(r) for r in resolve_allowed_roots()])
    root = _resolve(os.getcwd() if path is None else path)
    if not root.exists():
        raise ToolError("not_found", f"No such folder: {root}", hint=_NO_PATH_HINT)
    files: list[Path] = []
    compressed: dict[Path, str] = {}  # of those, the ones to decompress first

    def bag_found(f: Path, _scan) -> None:
        if not is_converted_copy(f):
            files.append(f)

    def bag_compressed(f: Path, e: OSError) -> None:
        files.append(f)
        compressed[f] = str(e)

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
            if _is_db3_folder(Path(dirpath)):  # one bag, however many files it is split over
                files.append(Path(dirpath))
                walked += len(filenames)
                dirnames[:] = []
                continue
            for fn in sorted(filenames):
                if walked >= FIND_BAGS_FILE_CAP:
                    scanned_all = False
                    break
                walked += 1
                add_bag_file(Path(dirpath) / fn, bag_found, bag_compressed)
            if not scanned_all:
                break

    index_paths: set[str] | None = None  # the bags that match the index filters
    indexed: set[str] = set()
    unscored: set[str] = set()  # bags that only their missing score keeps out
    not_in_index = not_converted = 0
    unreadable: list[dict[str, Any]] = []  # of those, the ones no scan can add
    no_score: list[str] = []
    skipped = ""  # why the index filters can't be used
    if index_terms:
        from resurrector.ingest.indexer import BagIndex, index_problem

        others = [t for t in index_terms if not t.startswith("health:")]
        try:
            idx = BagIndex(read_only=True, wait_sec=1.0)
            try:
                index_paths = {str(Path(r["path"]).resolve())
                               for r in idx.search(index_terms, limit=None)}
                if len(others) < len(index_terms):
                    unscored = {str(Path(r["path"]).resolve()) for r in idx.search(others, limit=None)
                                if r["health_score"] is None}
                indexed = {str(Path(p).resolve()) for p in idx.bag_paths().values()}
            finally:
                idx.close()
        except Exception as e:  # noqa: BLE001 - locked, damaged, missing or old index
            logger.info("find_bags: index filters skipped: %s", e)
            db = default_index_path()
            fill = f"`{command_line('scan', str(root))}` in a terminal fills it."
            skipped = ". ".join(("there is none yet", fill) if not db.exists() else
                                index_problem(db, e, option=DB_PATH_ENV) or (budget.clip(str(e)), fill))

    bags = []
    for i, f in enumerate(files):
        ctx.tick(walked + i, walked + len(files), "find_bags")  # progress goes on from the walk's count
        if text_terms and not all(t.lower() in str(f).lower() for t in text_terms):
            continue
        if refused := _leads_outside(f):
            bags.append({"path": str(f), "error": f"A link: {refused['message']}", "hint": refused["hint"]})
            continue
        if f in compressed:
            bags.append({"path": str(f), "error": compressed[f]})
            continue
        is_mcap = f.suffix.lower() == ".mcap"
        if index_paths is not None and (where := str(f.resolve())) not in index_paths:
            if where in unscored:
                no_score.append(str(f))
            elif where not in indexed:
                try:
                    if is_mcap or converted_copy(f) is not None:
                        _summary(_AgentBagFrame(f))
                    not_in_index += 1
                except Exception as e:  # noqa: BLE001 - said in the result
                    unreadable.append({"path": str(f), "error": bag_problem(e)})
            continue
        entry: dict[str, Any] = {"path": str(f), "format": "db3" if f.is_dir() else f.suffix.lower().lstrip(".")}
        try:
            entry["size_bytes"] = recording_size(f)
            readable = is_mcap or converted_copy(f) is not None
        except OSError:
            continue
        if readable:
            try:
                s = _summary(_AgentBagFrame(f))
            except Exception as e:  # noqa: BLE001 - one bad file mustn't sink the listing
                entry["error"] = bag_problem(e)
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
            if missing := missing_note(f):
                entry["missing_part"] = missing
        else:
            if topic_terms:
                not_converted += 1
                continue
            if missing := missing_converter(f):
                entry["note"] = "Not MCAP, and it can't be converted here yet."
                entry["hint"] = missing.why
            else:
                entry["note"] = "Not MCAP: the first tool that opens it converts it."
                entry["hint"] = (f"That leaves {converted_path(f).name} beside it, and can take minutes on a "
                                 "large recording.")
        bags.append(entry)

    result: dict[str, Any] = {"root": str(root)}
    budget.put_list(result, "bags", bags, limit, reserve=1500, keep_one=True, hint=lambda n: (
        f"Pass limit={min(len(bags), 200)} for more, or a narrower path= or query=."
        if n == limit < 200 else "Pass a narrower path= or query= for the rest."))
    if not scanned_all:
        result["scan_truncated"] = True
        result["scanned_entries"] = walked
        result["scan_hint"] = (f"Stopped after {FIND_BAGS_FILE_CAP} files and folders, so bags further down "
                               f"may be missing; pass a narrower path=.")
    if skipped:
        result["filters_skipped"] = index_terms
        result["filters_note"] = f"These filters need the bag index, so they were not applied: {skipped}"
    if not_in_index:
        result["not_in_index"] = not_in_index
        result["not_in_index_hint"] = (
            f"The index has never seen {not_in_index} of the bags under this folder, so {' '.join(index_terms)} "
            f"left them out. `{command_line('scan', str(root))}` in a terminal adds them, or says why it can't.")
    if no_score:
        budget.put_list(result, "no_score", no_score, 20, "Pass a narrower path= for the rest.")
        result["no_score_note"] = ("These bags are in the index without a score, as part of them can't be read, so "
                                   "health: left them out. health_check says which part.")
    if not_converted:
        result["not_converted"] = not_converted
        result["not_converted_hint"] = (f"{not_converted} .bag or .db3 recordings here haven't been converted to MCAP, "
                                        f"so topic: can't be answered for them. A query without it lists them.")
    if unreadable:
        budget.put_list(result, "unreadable", unreadable, 20, "Pass a narrower path= for the rest.")
        result["unreadable_note"] = "These bags can't be read, so they are left out and a scan can't add them either."
    return result


def _is_db3_folder(path: Path) -> bool:
    """A rosbag2 folder of .db3 files. One of .mcap files is read by those files."""
    return is_ros2_bag_directory(path) and not ros2_mcap_files(path)


def _next_page(key: str, kept: int, result: dict[str, Any]) -> str:
    """The hint for ``key``, a list that ``offset`` pages through: the entries after the ``kept`` shown."""
    offset = int(result.get("offset") or 0) + kept
    ctx = _current.get(None)
    if key == "topics" and (ctx is None or ctx.surface == COMMAND_SURFACE):  # `info --json` takes no offset
        command = command_line("tool", "bag_summary", "--bag", str(result.get("bag")), "--offset", str(offset))
        return f"`{command}` lists the next ones."
    return f"Pass offset={offset} for the next ones."


def _page(offset: int) -> int:
    if offset < 0:
        raise ToolError("invalid_arguments", f"offset is {offset}; it can't be negative.",
                        hint="offset is how many entries to skip: 0 for the first page.")
    return int(offset)


def topics_hint(key: str, kept: int, result: dict[str, Any]) -> str | None:
    """bag_summary's hint for a list the output budget cut."""
    return _next_page(key, kept, result) if key == "topics" else None


@_tool(read_only=True, trim_hint=topics_hint)
def bag_summary(bag: str, offset: int = 0) -> dict[str, Any]:
    """Summarize one bag: topics (type, count, rate, decodable), duration, start and end, size.

    Reads only the bag's summary, not message payloads, so it is fast on any
    size. Lists topics that can't be decoded and why. Includes the health
    score if health_check has already run on this bag. Times: start_utc and
    end_utc are wall-clock (null for a bag with no messages); every other
    time in these tools is seconds from the first message. Lists up to 200
    topics that fit in the result; ``offset`` skips that many to reach the rest.
    """
    bf = _open_bag(bag)
    s = _summary(bf)
    if (reports := _ctx().full_reports) is not None:
        reports["summary"] = s
    offset = _page(offset)
    out: dict[str, Any] = {"bag": str(bf.path), **{k: v for k, v in s.items() if k not in ("topics", "undecodable")}}
    score = _cached_health_score(bf.path)
    out["health_score"] = score
    if score is None:
        out["health_hint"] = "Run health_check for the 0-100 score and issues."
    budget.put_list(out, "undecodable", s["undecodable"], UNDECODABLE_CAP,
                    "In bag order. topics marks every one with decodable: false; offset=... reaches the later ones.",
                    reserve=budget.max_bytes() // 2)
    if offset:
        out["offset"] = offset
    budget.put_list(out, "topics", s["topics"][offset:], TOPIC_CAP, lambda n: _next_page("topics", n, out),
                    reserve=400, keep_one=True)
    out["topics_total"] = len(s["topics"])
    return out


def _about(recommendation: str, topics: set[str]) -> bool:
    """Whether a health recommendation is, or may be, about one of ``topics``."""
    if not re.match(r"Topics? /?\S", recommendation) or re.match(r"Topics? .* and \d+ more\b", recommendation):
        return True  # it names no topic, or not all of them
    return any(re.search(rf"(?<![\w/]){re.escape(t)}(?![\w/])", recommendation) for t in topics)


def _issues_for(issues: list[dict], wanted: set[str]) -> list[dict]:
    """Keep bag-wide issues and those about the requested topics, including grouped notes.

    Only the cache needs the full topic map. Rebuild each grouped message for
    this selection without mutating the cached issue or sending the whole map.
    """
    from resurrector.ingest.health_check import naming

    selected = []
    for issue in issues:
        if wanted and issue["topic"] and issue["topic"] not in wanted:
            continue
        if "topics" in issue:
            issue = issue.copy()
            group = issue.pop("topics")
            if wanted:
                group = {t: v for t, v in group.items() if t in wanted}
                if not group:
                    continue
                issue["message"] = naming(issue["message"].partition(": ")[0], group)
        selected.append(issue)
    return selected


@_tool(read_only=True, long_running=True, trim_hint="Pass topics=[...] for the ones you need.")
def health_check(bag: str, topics: list[str] | None = None) -> dict[str, Any]:
    """Score a bag 0-100 and list problems: dropped messages, gaps, rate drops, out-of-order times.

    One streaming pass over message headers (no decoding), cached when the
    system tracks file changes. Works on topics that can't be decoded. Each
    topic is judged against its own typical interval; one with no steady rate
    gets a note instead of gaps, or a warning if it may have lost most of its
    messages, and one with no messages scores null.
    Issues come most severe first, with start_sec/end_sec from the bag's
    first message; pass ``topics`` to keep only those topics and what holds
    for the whole bag.
    """
    from resurrector.ingest.health_check import MISSING_FILE_ADVICE

    bf = _open_bag(bag)
    for t in topics or []:
        _topic_info(bf, t)
    h = _health(bf)
    if (reports := _ctx().full_reports) is not None:
        reports["health"] = h
    wanted = set(topics or [])
    issues, scores, recs = _issues_for(h["issues"], wanted), h["topic_scores"], h["recommendations"]
    if wanted:
        scores = {t: s for t, s in scores.items() if t in wanted}
        recs = [r for r in recs if _about(r, wanted) or r == MISSING_FILE_ADVICE]
    out: dict[str, Any] = {"bag": str(bf.path), "score": h["score"]}
    # A robot stack can have 1,000 topics; scores come in bag order, like bag_summary's topics.
    budget.put_list(out, "topic_scores", scores, TOPIC_CAP,
                    "In bag order. Pass topics=[...] for others; issues covers every topic, worst first.")
    budget.put_list(out, "issues", issues, ISSUE_CAP,
                    "Most severe first. Pass topics=[...] for one topic's, or explain_window(start=..., end=...) "
                    "for a time range.")
    budget.put_list(out, "recommendations", recs, 10, "Pass topics=[...] for the ones about those topics.")
    return out


class _Numbers:
    """Use the same streaming accumulator as the Python skill and field summaries."""

    kind = "number"

    def __init__(self) -> None:
        from resurrector.core.streaming import FieldStats

        self.stats = FieldStats()

    @property
    def n(self) -> int:
        return self.stats.count

    def add(self, values) -> None:
        import numpy as np
        import polars as pl

        if values.dtype.is_integer():
            self.stats.add_integers(values)
        else:
            with np.errstate(over="ignore"):
                self.stats.add(values.cast(pl.Float64, strict=False).to_numpy())

    def result(self, single: bool, total: int) -> dict[str, Any]:
        s = self.stats
        return {"count": s.count, "min": budget.exact(s.min, single) if s.count else None,
                "max": budget.exact(s.max, single) if s.count else None,
                "mean": budget.round_sig(s.mean, 15) if s.count else None,
                "std": budget.round_sig(s.std, 15) if s.count else None,
                "nulls": total - s.count - s.infinite, **({"inf": s.infinite} if s.infinite else {})}


class _Values:
    """The values of one bool or string field, how often each came, and how often it changed."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        self.n = self.changes = 0
        self.counts: dict[Any, int] = {}
        self.more = False  # values past DISTINCT_CAP
        self.last = None

    def add(self, values) -> None:
        import polars as pl

        values = values.drop_nulls().alias("value")
        if not len(values):
            return
        self.n += len(values)
        self.changes += int((values != values.shift(1)).sum() or 0)
        self.changes += self.last is not None and values[0] != self.last
        self.last = values[-1]
        # First seen first (value_counts has no order), so a repeat call gives the same answer.
        seen = values.to_frame().group_by("value", maintain_order=True).agg(pl.len().alias("n"))
        for value, n in seen.iter_rows():
            if isinstance(value, str) and len(value) > budget.STRING_CAP:
                import hashlib

                value = (budget.clip(value), hashlib.sha1(value.encode()).hexdigest())  # bounded memory
            if value in self.counts:
                self.counts[value] += n
            elif len(self.counts) < DISTINCT_CAP:
                self.counts[value] = n
            else:
                self.more = True

    def result(self, single: bool, total: int) -> dict[str, Any]:
        tail = {"changes": self.changes, "nulls": total - self.n}
        if self.kind == "bool":
            return {"type": "bool", "count": self.n, "true": self.counts.get(True, 0),
                    "false": self.counts.get(False, 0), **tail}
        common = sorted(self.counts.items(), key=lambda kv: -kv[1])
        out: dict[str, Any] = {"type": "string", "count": self.n, "distinct": len(common)}
        if self.more:
            out["distinct_note"] = f"More than {DISTINCT_CAP:,}; top counts only the first {DISTINCT_CAP:,} seen."
        budget.put_list(out, "top", [{"value": v[0] if isinstance(v, tuple) else v, "count": n} for v, n in common],
                        5, "The most common. read_series(fields=[...]) gives the values in order.")
        del out["top_total"]  # distinct
        if "top_truncated" in out:
            out["top_total"] = len(common)
        return {**out, **tail}


@_tool(read_only=True, long_running=True, trim_hint=lambda key, kept, result: (
    _ALL_LEFT_OUT if key == "fields_left_out" else "Pass fields=[...] for the ones you need."))
def topic_stats(bag: str, topic: str, fields: list[str] | None = None,
                start: float | None = None, end: float | None = None) -> dict[str, Any]:
    """Per-field statistics for one topic, plus its rate and gaps.

    Numbers get count, min, max, mean, std and nulls (null or NaN); ``inf``
    counts infinite values, which the rest leave out. Min and max are exact;
    mean and std are rounded to 15 significant digits and rates to 10.
    Integer means of magnitude 10^15 or more round to the nearest integer.
    Bools get how many were true and false, strings how many distinct
    values and the most common ones; both say how often the value changed
    (read_series lists each change, find_events the times a value held).
    Streams the topic in chunks, so memory stays flat on any bag size. A gap
    is an interval longer than twice the topic's typical (median) one, or
    than twice the usual pause where messages come a few at once; the
    five largest are listed. ``start``/``end`` are seconds from the bag's
    first message; one at ``start`` is in the window, one at ``end`` isn't
    (unless the bag ends there). ``fields`` defaults to every field, up to 100 that fit;
    ``other_fields`` names the rest. ``rate_hz`` is the average between the
    first and last message, null under 2 messages. A field can start late.
    Missing entries count as nulls. Use dotted indices such as ``velocity.0``.
    """
    import numpy as np

    from resurrector.ingest.health_check import lost_or_now_and_then

    ctx = _ctx()
    bf = _open_bag(bag)
    info = _topic_info(bf, topic)
    _check_decodable(bf, [topic])
    s, e, s_ns, stop_ns = _window(bf, start, end)
    dur = bf.metadata.duration_sec or 1.0
    _preflight(bf, "decode", (e - s) / dur if dur else 1.0, topics=[topic], windowed=True)
    t0 = bf.metadata.start_time_ns
    interval, expected_hz, steps = _typical_interval_ns(bf, info)
    gap_ns = int(interval * 2.0) if interval else None

    count = 0
    first_ts: int | None = None
    prev_ts: int | None = None
    gap_count = 0
    largest: list[tuple[int, int, int]] = []  # (duration_ns, start_ns, end_ns) min-heap of size 5
    fields = list(dict.fromkeys(fields or []))
    stats: dict[str, _Numbers | _Values] = {}
    with _count_failures() as failures:
        for chunk in _view(bf, topic, s_ns, stop_ns).iter_chunks(CHUNK_SIZE):
            ctx.tick(count, info.message_count, "topic_stats")
            if chunk.height == 0:
                continue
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
            schema = chunk.schema
            for c in fields or schema:  # a field can start in a later chunk
                if c not in schema or (not fields and c in _TIME_COLUMNS):
                    continue
                kind = _kind(schema[c])
                if kind == "other":
                    continue
                have = stats.get(c)
                if have is None or (have.n == 0 and have.kind != kind):  # only nulls so far: now its type shows
                    stats[c] = _Numbers() if kind == "number" else _Values(kind)
                if stats[c].kind == kind or chunk[c].null_count() == chunk.height:
                    stats[c].add(chunk[c])

    empty: dict[str, Any] = {}
    if count and (missing := [f for f in fields if f not in stats]):
        empty = _empty_here(bf, info, missing, s_ns, stop_ns)
        stats.update({f: _Numbers() if _kind(t) == "number" else _Values(_kind(t)) for f, t in empty.items()})
        if missing := [f for f in missing if f not in empty]:
            raise _no_field(bf, info, missing, chunk, s_ns, stop_ns)
    span = prev_ts - first_ts if count else 0
    out: dict[str, Any] = {
        "bag": str(bf.path), "topic": topic,
        "window": {"start_sec": s, "end_sec": e},
        "count": count,
        "rate_hz": budget.round_sig((count - 1) * 1e9 / span) if span > 0 else None,
        "expected_rate_hz": budget.round_sig(expected_hz) if expected_hz else None,
        "first_sec": _sec(first_ts - t0) if count else None, "last_sec": _sec(prev_ts - t0) if count else None,
        "precision_note": "Min and max are exact. Mean and std use 15 significant digits, rates 10. "
                          "Integer means of magnitude 10^15 or more round to the nearest integer.",
    }
    gaps: dict[str, Any] = {"count": gap_count, "threshold_sec": budget.round_sig(gap_ns / 1e9) if gap_ns else None}
    gaps["largest"] = [{"start_sec": _sec(a - t0), "end_sec": _sec(b - t0), "duration_sec": _sec(d),
                        "start_ns": a, "end_ns": b} for d, a, b in sorted(largest, reverse=True)]
    if gap_count > len(largest):
        gaps.update(largest_total=gap_count, largest_truncated=True,
                    largest_hint="The longest ones. A shorter start=/end= lists the ones in that time.")
    out["gaps"] = gaps
    if steps and count > 1 and 1 + span / steps - count >= 0.5:  # some are missing in this window, too
        out["rate_note"] = lost_or_now_and_then(steps, count, span) + ". Compare with the publisher's rate."
    _note_failures(out, failures)
    _note_empty(out, empty)
    _note_left_out(out, _left_out(bf, topic, s_ns, stop_ns))
    single = {c for c, t in _declared_types(info, list(stats)).items() if t == "float32"}
    if not stats:
        out["fields"] = {}
        out["fields_note"] = (f"{topic} has no field that is a plain number, bool or string, so there is nothing to "
                              f"compute here." if count else "No messages in this window.")
        return out
    # Count absent chunks as nulls, too, including those before a field first appeared.
    results = {c: st.result(c in single, count) for c, st in stats.items()}
    more = "Pass fields=[...] with names from other_fields for the rest."
    kept = budget.put_list(out, "fields", results, FIELD_CAP, more, reserve=200)
    if kept < len(results):
        names = list(results)
        room = min(6000, len(json.dumps(names[kept:])))
        kept = budget.put_list(out, "fields", results, FIELD_CAP, more, reserve=room + 1200, keep_one=True)
        budget.put_list(out, "other_fields", names[kept:], None,
                        "In the order of the message definition. Pass fields=[...] for any of them.", reserve=200)
    return out


def _bucket_width(span_ns: int, buckets: int) -> int:
    """A bucket length in ns that makes at most ``buckets`` of ``span_ns``, rounded up to two
    digits, so the bucket times are short numbers."""
    width = max(1, -(-span_ns // buckets))
    step = 10 ** max(0, len(str(width)) - 2)
    return -(-width // step) * step


_FINER = 4  # _Summary keeps this many buckets per bucket asked for, so a result over the
#             budget loses a fifth of its buckets at a time, not half


class _Summary:
    """What read_series returns when the samples don't fit, built in one pass over the chunks:
    numeric fields as exact min and max per time bucket, bools and strings as their changes."""

    def __init__(self, numbers: list[str], values: list[str], start_ns: int, end_ns: int, buckets: int):
        self.numbers, self.values = numbers, values
        self.start_ns = start_ns
        self.span = end_ns - start_ns
        self.width = _bucket_width(self.span, buckets * _FINER)
        self.last_bucket = max(0, -(-self.span // self.width) - 1)
        self.buckets: dict[int, list] = {}  # number -> [count, [(min, max) per field]]
        self.changes: list[tuple[int, str, Any]] = []  # (time, field, new value), up to CHANGE_CAP
        self.changes_total = 0
        self._now: dict[str, Any] = {}

    def add(self, chunk) -> None:
        import numpy as np
        import polars as pl

        if self.numbers:
            ts = chunk["timestamp_ns"].to_numpy()
            at = np.minimum((ts - self.start_ns) // self.width, self.last_bucket)
            have = [c for c in self.numbers if c in chunk.columns]
            frame = chunk.select(
                pl.Series("bucket", at),
                *[(pl.when(pl.col(c).is_finite()).then(pl.col(c)) if chunk.schema[c].is_float() else pl.col(c))
                  .alias(f"f{i}") for i, c in enumerate(have)])
            merged = frame.group_by("bucket").agg(
                pl.len().alias("n"), *[pl.col(f"f{i}").min().alias(f"lo{i}") for i in range(len(have))],
                *[pl.col(f"f{i}").max().alias(f"hi{i}") for i in range(len(have))])
            for bucket, n, *ends in merged.iter_rows():
                found = dict(zip(have, zip(ends, ends[len(have):])))
                row = [n, [found.get(c, (None, None)) for c in self.numbers]]
                mine = self.buckets.get(bucket)
                self.buckets[bucket] = row if mine is None else _join(mine, row)
        fresh = []
        for c in self.values:
            if c not in chunk.columns:
                continue
            had, before = c in self._now, self._now.get(c)
            col = chunk[c]
            different = (~col.eq_missing(col.shift(1))).to_numpy().copy()
            different[0] = not had or col[0] != before
            where = np.nonzero(different)[0]
            self.changes_total += len(where)
            for k in where[:CHANGE_CAP + 1]:
                fresh.append((int(chunk["timestamp_ns"][int(k)]), c, col[int(k)]))
            self._now[c] = col[-1]
        if fresh and len(self.changes) <= CHANGE_CAP:
            fresh.sort(key=lambda x: x[0])
            self.changes = (self.changes + fresh)[:CHANGE_CAP + 1]

    def columns(self, single: set[str], t0: int, join: int = _FINER) -> dict[str, list]:
        """The buckets as columns, ``join`` neighbours made one."""
        rows: dict[int, list] = {}
        for bucket in sorted(self.buckets):
            to = bucket // join
            rows[to] = _join(rows[to], self.buckets[bucket]) if to in rows else self.buckets[bucket]
        width = self.width * join
        out: dict[str, list] = {
            "t_start_sec": [_sec(self.start_ns - t0 + k * width) for k in rows],
            "t_end_sec": [_sec(self.start_ns - t0 + min((k + 1) * width, self.span)) for k in rows],
            "count": [r[0] for r in rows.values()],
        }
        for i, c in enumerate(self.numbers):
            out[f"{c}.min"] = [budget.exact(r[1][i][0], c in single) for r in rows.values()]
            out[f"{c}.max"] = [budget.exact(r[1][i][1], c in single) for r in rows.values()]
        return out


def _join(a: list, b: list) -> list:
    """Two buckets' ``[count, [(min, max)]]`` as one."""
    def pick(x, y, best):
        return y if x is None else x if y is None else best(x, y)

    return [a[0] + b[0], [(pick(p[0], q[0], min), pick(p[1], q[1], max)) for p, q in zip(a[1], b[1])]]


@_tool(read_only=True, long_running=True, trim_hint="Pass a shorter start=/end=, or fewer fields=[...].")
def read_series(bag: str, topic: str, fields: list[str], start: float | None = None,
                end: float | None = None, max_points: int = 500) -> dict[str, Any]:
    """Read fields of one topic over a time window, as columns ready to inspect or plot.

    When the window holds at most ``max_points`` messages (default 500, max
    2000) and they fit in the result, you get every sample
    (``kind: "samples"``): numbers, bools and strings, exactly as recorded.
    Otherwise numbers come as a labelled min/max envelope
    (``kind: "minmax_envelope"``): per time bucket its start, end, message
    count and each field's exact min and max. Bools and strings come as
    ``changes``: the value at the start of the window, then each new value
    with its time (``kind: "changes"`` when there are no numbers). Narrow
    start/end to get every sample. A message at ``start`` is in the window,
    one at ``end`` isn't (unless the bag ends there).
    Times: ``t0_ns`` once in the header, ``t_sec`` per row from the bag's
    first message; ``t_ns = t0_ns + round(t_sec * 1e9)`` is the message's
    exact time. ``not_finite`` counts NaN and infinite samples, which show
    as null. Strings are cut to 200 characters. Missing numeric samples
    are null even when a field such as ``velocity.0`` first appears late.
    A payload ``t_sec`` gets its own sample column named in ``field_aliases``.
    The payload's ``timestamp_ns`` is ``msg.timestamp_ns``, or ``@timestamp_ns``
    if the message already has a ``msg`` field.
    """
    ctx = _ctx()
    bf = _open_bag(bag)
    info = _topic_info(bf, topic)
    _check_decodable(bf, [topic])
    if not fields:
        raise ToolError("invalid_arguments", "Pass at least one field.", hint="topic_stats lists the fields.")
    fields = list(dict.fromkeys(fields))
    s, e, s_ns, stop_ns = _window(bf, start, end)
    dur = bf.metadata.duration_sec or 1.0
    _preflight(bf, "decode", (e - s) / dur if dur else 1.0, topics=[topic], windowed=True)
    t0 = bf.metadata.start_time_ns
    max_points = max(1, min(int(max_points), MAX_POINTS_CAP))

    if start is None and end is None:
        n = info.message_count
    else:
        n = sum(1 for _ in bf._parser.iter_sizes(topics=[topic], start_time_ns=s_ns, end_time_ns=stop_ns))
    out: dict[str, Any] = {
        "bag": str(bf.path), "topic": topic, "window": {"start_sec": s, "end_sec": e},
        "t0_ns": t0, "time_note": "t_ns = t0_ns + round(t_sec * 1e9), exact",
        "messages_in_window": n}

    keep = n <= max_points
    held: list = []
    last = None
    summary: _Summary | None = None
    kinds: dict[str, str] = {}
    single: set[str] = set()
    nan, inf = dict.fromkeys(fields, 0), dict.fromkeys(fields, 0)

    def summarize() -> _Summary:
        return _Summary([f for f in fields if kinds[f] == "number"], [f for f in fields if kinds[f] != "number"],
                        s_ns, min(stop_ns, bf.metadata.end_time_ns), max(1, max_points // 2))

    empty: dict[str, Any] = {}
    with _count_failures() as failures:
        for chunk in _field_chunks(bf, info, s_ns, stop_ns, fields, empty):
            ctx.tick(message="read_series")
            last = chunk
            schema = chunk.schema
            if not kinds:
                missing = [f for f in fields if _kind(schema[f]) == "other"]
                if missing:
                    raise _no_field(bf, info, missing, chunk, s_ns, stop_ns)
                kinds = {f: _kind(schema[f]) for f in fields}
                single = {c for c, t in _declared_types(info, fields).items() if t == "float32"}
            for f in fields:
                if schema[f].is_float():
                    nan[f] += int(chunk[f].is_nan().sum() or 0)
                    inf[f] += int(chunk[f].is_infinite().sum() or 0)
            if keep:
                held.append(chunk.select(list(dict.fromkeys(["timestamp_ns", *fields]))))
            else:
                summary = summary or summarize()
                summary.add(chunk)
    _note_failures(out, failures)
    _note_empty(out, empty)
    aliases = {"t_sec": "@t_sec"} if "t_sec" in fields else {}
    if not kinds:
        return {**out, "kind": "samples", "columns": {"t_sec": [], **{aliases.get(f, f): [] for f in fields}},
                **({"field_aliases": aliases} if aliases else {})}
    if odd := {f: {k: v for k, v in (("nan", nan[f]), ("inf", inf[f])) if v} for f in fields if nan[f] or inf[f]}:
        out["not_finite"] = odd

    def values(f: str, chunks) -> list:
        return [budget.clip(v) if isinstance(v, str) else budget.exact(v, f in single)
                for c in chunks for v in (c[f].to_list() if f in c.columns else [None] * c.height)]

    def samples(chunks) -> dict[str, list]:
        times = [_sec(t - t0) for c in chunks for t in c["timestamp_ns"].to_list()]
        return {"t_sec": times, **{aliases.get(f, f): values(f, chunks) for f in fields}}

    size, room = budget._size, budget.max_bytes() - 600  # the hint below
    if keep:
        full = {**out, "kind": "samples", "columns": samples(held)}
        if aliases:
            full["field_aliases"] = aliases
        if size(full) <= room:
            return full
        per_row = (size(full) - size(out)) / n
        summary = summarize()
        for chunk in held:
            summary.add(chunk)
    else:
        some = [last.head(200)]  # enough to say how many rows would fit
        rows = samples(some)
        per_row = size(rows) / some[0].height
    fits = max(1, int((room - size(out)) / per_row))

    numbers = summary.numbers
    out["kind"] = "minmax_envelope" if numbers else "changes"
    if keep:
        out["truncated"] = True  # max_points allowed every sample; the output budget didn't
    if summary.values:
        rows = [{"t_sec": _sec(t - t0), "field": f, "value": budget.clip(v) if isinstance(v, str) else v}
                for t, f, v in summary.changes]

        def more_changes(k: int) -> str:
            if 0 < k < len(rows) and rows[k]["t_sec"] > rows[k - 1]["t_sec"]:
                return f"Pass start={rows[k]['t_sec']} to resume at the first omitted change."
            # A burst of changes can have one log time. Restarting at that
            # time gives the same page, and adding 1 ns loses the burst.
            return "To keep changes that share a timestamp, use export(topics=[...]) without sync."

        budget.put_list(out, "changes", rows, 100 if numbers else CHANGE_CAP, more_changes,
                        reserve=budget.max_bytes() // 2 if numbers else 600)
        out["changes_total"] = summary.changes_total
    if numbers:
        join = _FINER
        while True:
            columns = summary.columns(single, t0, join)
            spare = room - size({**out, "bucket_sec": 0.123456789, "buckets": len(columns["count"])})
            if (used := size(columns)) <= spare:
                break
            if len(columns["count"]) == 1:
                raise ToolError("invalid_arguments", f"{len(numbers)} fields don't fit in one result.",
                                hint="Pass fewer fields=[...] per call.")
            join = max(join + 1, math.ceil(join * used / max(spare, 1) * 0.98))
        if join > _FINER:
            out["truncated"] = True  # wider buckets than max_points asked for, to fit the output budget
        out.update(bucket_sec=_sec(summary.width * join), buckets=len(columns["count"]), columns=columns)
    what = "Each bucket has the exact min and max." if numbers else "Only changes are listed."
    if n <= min(fits, MAX_POINTS_CAP):
        out["hint"] = f"{what} Pass max_points={n} for every sample."
    else:
        most = min(fits, MAX_POINTS_CAP)
        out["hint"] = (f"{what} For every sample, pass a start=/end= that holds up to about {most} of the "
                       f"{n} messages" + (f", with max_points={most}" if most > max_points else "")
                       + (", or fewer fields." if len(fields) > 1 else "."))
    return out


# Row-wise building blocks for find_events. Anything that looks across rows
# (rolling, shift, diff, cum_*, aggregations, over, sort) is rejected: the
# expression runs per chunk, so those would be wrong at every chunk edge.
_ROW_WISE_PL = {"col", "lit", "when", "min_horizontal", "max_horizontal", "sum_horizontal",
                "mean_horizontal", "any_horizontal", "all_horizontal"}
_PL_DTYPES = {"Float32", "Float64", "Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16",
              "UInt32", "UInt64", "Boolean", "Utf8", "String"}


_WORDS = {"true": True, "false": False, "null": None, "none": None}
_WHERE_HINT = 'Examples: twist.linear.x > 2.0 and data == true, or pl.col("position.0").abs() > 1.5.'


def _plain_fields(where: str):
    """``where`` parsed, with plain field names as Polars columns.

    ``data == true``, ``twist.linear.x > 2 and not estop`` and
    ``position[0] < 1`` become ``pl.col("data") == True`` and so on, with
    ``&``, ``|`` and ``~`` for ``and``, ``or`` and ``not`` (which Polars
    expressions can't take) and chained comparisons split in two.
    """
    import ast

    def field_of(node) -> str | None:
        """The dotted name of a chain such as ``a.b[0].c`` that doesn't start at ``pl``."""
        if isinstance(node, ast.Name):
            return None if node.id == "pl" or node.id.lower() in _WORDS else node.id
        if isinstance(node, ast.Attribute):
            base = field_of(node.value)
            return base and f"{base}.{node.attr}"
        if isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Constant) and type(node.slice.value) is int:
            base = field_of(node.value)
            return base and f"{base}.{node.slice.value}"
        return None

    class Rewrite(ast.NodeTransformer):
        def visit(self, node):
            name = field_of(node)
            if name is not None:
                return ast.parse(f"pl.col({name!r})", mode="eval").body
            return super().visit(node)

        def visit_Name(self, node):
            return ast.Constant(_WORDS[node.id.lower()]) if node.id.lower() in _WORDS else node

        def visit_Call(self, node):
            # In `speed.abs()` the field is speed: abs is the method.
            if isinstance(node.func, ast.Attribute):
                node.func.value = self.visit(node.func.value)
            elif isinstance(node.func, ast.Name):
                raise ToolError("bad_expression", f"{node.func.id}() isn't something `where` can call.",
                                hint=f"Math is a method of the field: speed.abs() > 2, not abs(speed) > 2. {_WHERE_HINT}")
            else:
                node.func = self.visit(node.func)
            node.args = [self.visit(x) for x in node.args]
            node.keywords = [ast.keyword(k.arg, self.visit(k.value)) for k in node.keywords]
            return node

        def visit_BoolOp(self, node):
            parts = [self.visit(v) for v in node.values]
            op = ast.BitAnd() if isinstance(node.op, ast.And) else ast.BitOr()
            out = parts[0]
            for part in parts[1:]:
                out = ast.BinOp(out, op, part)
            return out

        def visit_UnaryOp(self, node):
            node.operand = self.visit(node.operand)
            return ast.UnaryOp(ast.Invert(), node.operand) if isinstance(node.op, ast.Not) else node

        def visit_Compare(self, node):
            sides = [self.visit(x) for x in (node.left, *node.comparators)]
            pairs = []
            for op, left, right in zip(node.ops, sides, sides[1:]):
                null = isinstance(right, ast.Constant) and right.value is None
                if null and isinstance(op, (ast.Eq, ast.NotEq, ast.Is, ast.IsNot)):
                    method = "is_null" if isinstance(op, (ast.Eq, ast.Is)) else "is_not_null"
                    pairs.append(ast.Call(ast.Attribute(left, method, ast.Load()), [], []))
                elif isinstance(op, (ast.In, ast.NotIn)):
                    among = ast.Call(ast.Attribute(left, "is_in", ast.Load()), [right], [])
                    pairs.append(among if isinstance(op, ast.In) else ast.UnaryOp(ast.Invert(), among))
                else:
                    op = {ast.Is: ast.Eq, ast.IsNot: ast.NotEq}.get(type(op), type(op))()
                    pairs.append(ast.Compare(left, [op], [right]))
            out = pairs[0]
            for pair in pairs[1:]:
                out = ast.BinOp(out, ast.BitAnd(), pair)
            return out

    from resurrector.core.transforms import parse_expression

    try:
        tree = parse_expression(where.strip())
    except ValueError as e:
        raise ToolError("bad_expression", f"`where` is {e}.", hint=_WHERE_HINT) from e
    return ast.fix_missing_locations(Rewrite().visit(tree))


class _NoNaN:
    """The ``_no_nan`` of :func:`~resurrector.core.transforms.nan_matches_nothing`
    that also counts the messages that had a NaN."""

    def __init__(self) -> None:
        self.found: list = []  # one mask per compared value of the current chunk

    def wrap(self, side, positions=None):
        import polars as pl

        if not isinstance(side, pl.Expr):
            return side
        if not side.meta.root_names():  # a pl.lit: the same for every message
            return side.fill_nan(None) if pl.select(side).to_series().dtype.is_float() else side

        def clean(values):
            if not values.dtype.is_float():
                return values
            nan = values.is_nan().fill_null(False)
            if nan.any():
                self.found.append((nan, positions))
                return values.fill_nan(None)
            return values

        return side.map_batches(clean)

    def skipped(self, matched) -> int:
        """How many of the chunk's messages had a NaN in a comparison and aren't in ``matched``
        (``x.is_nan() | (x > 1)`` holds for them); resets for the next chunk."""
        if not self.found:
            return 0
        import numpy as np

        some = np.zeros(len(matched), dtype=bool)
        for mask, positions in self.found:
            if positions is None and len(mask) == len(matched):
                some |= mask.to_numpy()
            elif positions is not None and len(mask) == len(positions):
                some[positions] |= mask.to_numpy()
        self.found.clear()
        return int((some & ~matched.to_numpy()).sum())


def _compile_row_wise(where: str, nan: _NoNaN):
    """The checked code for ``where`` and the fields it names."""
    import ast

    import polars as pl

    from resurrector.core.transforms import (
        ROW_WISE_METHODS, TOO_DEEP, compile_expression, make_expression, validate_polars_expression,
    )

    if not where.strip():
        raise ToolError("bad_expression", "`where` is empty.", hint=_WHERE_HINT)
    try:
        tree = validate_polars_expression(ast.unparse(_plain_fields(where)))
    except RecursionError as e:
        raise ToolError("bad_expression", f"`where` is {TOO_DEEP}.", hint=_WHERE_HINT) from e
    except ValueError as e:
        raise ToolError("bad_expression", str(e), hint=_WHERE_HINT) from e
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            if isinstance(node.value, ast.Name) and node.value.id == "pl":
                if node.attr not in _ROW_WISE_PL and node.attr not in _PL_DTYPES:
                    raise ToolError("bad_expression", f"pl.{node.attr} isn't allowed in find_events.",
                                    hint=f"Allowed: pl.{', pl.'.join(sorted(_ROW_WISE_PL))} and dtype names.")
            elif node.attr not in ROW_WISE_METHODS:
                raise ToolError(
                    "bad_expression",
                    f".{node.attr}() isn't one of the methods find_events runs. It reads the topic in chunks, "
                    f"so only comparisons and math on one message at a time give the right answer.",
                    hint="Use those, or export the topic and compute it there.",
                )
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "col"
                and isinstance(node.func.value, ast.Name)):
            names += [a.value for a in node.args if isinstance(a, ast.Constant) and isinstance(a.value, str)
                      and not a.value.startswith("^") and a.value != "*"]

    try:
        code = compile_expression(tree)
        expr, _ = make_expression(code, None, no_nan=nan.wrap)
    except Exception as e:  # noqa: BLE001
        raise ToolError("bad_expression", f"{type(e).__name__}: {e}", hint=_WHERE_HINT) from e
    if not isinstance(expr, pl.Expr):
        raise ToolError("bad_expression", "`where` names no field, so it is the same for every message.",
                        hint=_WHERE_HINT)
    return code, list(dict.fromkeys(names))


@_tool(read_only=True, long_running=True, trim_hint=lambda key, kept, result: (
    _next_page(key, kept, result) if key == "events" else None))
def find_events(bag: str, topic: str, where: str, start: float | None = None, end: float | None = None,
                min_duration_ms: float = 0.0, limit: int = 50, offset: int = 0) -> dict[str, Any]:
    """Find the time intervals where a condition on one topic holds.

    ``where`` compares fields: ``twist.linear.x > 2.0``, ``data == true``,
    ``data == "ESTOP"``, ``position[0] > 1 and not enabled``. The same as a
    row-wise Polars expression works too, and has functions:
    ``pl.col("twist.linear.x") > 2.0`` or
    ``(pl.col("orientation.z").abs() > 0.5) & pl.col("status").is_not_null()``.
    Methods that look across rows (rolling, shift, diff, cum_*, mean, over)
    are rejected. NaN never matches a comparison; ``nan_messages_skipped``
    counts the messages left out for one, and ``pl.col("x").is_nan()`` finds
    them. Consecutive matching messages form one interval, also across
    chunk boundaries; intervals shorter than ``min_duration_ms`` are dropped.
    Returns the first and last matching message times and message counts.
    ``offset`` skips that many qualifying intervals in the same window, even
    when several share a timestamp. ``limit`` defaults to 50 (at most 200).
    A message at ``start`` is in the window, one at ``end`` isn't (unless the
    bag ends there).
    """
    import numpy as np
    import polars as pl

    from resurrector.core.streaming import for_expression
    from resurrector.core.transforms import make_expression

    ctx = _ctx()
    bf = _open_bag(bag)
    info = _topic_info(bf, topic)
    _check_decodable(bf, [topic])
    nan = _NoNaN()
    code, names = _compile_row_wise(where, nan)
    s, e, s_ns, stop_ns = _window(bf, start, end)
    dur = bf.metadata.duration_sec or 1.0
    _preflight(bf, "decode", (e - s) / dur if dur else 1.0, topics=[topic], windowed=True)
    t0 = bf.metadata.start_time_ns
    limit = max(1, min(int(limit), 200))
    offset = _page(offset)
    if not math.isfinite(min_duration_ms) or min_duration_ms < 0:
        raise ToolError("invalid_arguments", "min_duration_ms must be finite and nonnegative.",
                        "Use 0 to include single-message events.")
    min_ns = ms_to_ns(min_duration_ms, bound="min")

    events: list[dict[str, Any]] = []
    total = 0
    open_start: int | None = None
    open_last: int | None = None
    open_count = 0
    schema = None  # of the last chunk, which the expression was compiled for

    def close():
        nonlocal total, open_start, open_last, open_count
        if open_start is not None and (open_last - open_start) >= min_ns:
            total += 1
            if total > offset and len(events) <= limit:  # one extra to check the next interval's time
                events.append({
                    "start_sec": _sec(open_start - t0), "end_sec": _sec(open_last - t0),
                    "duration_sec": _sec(open_last - open_start), "messages": open_count,
                    "start_ns": open_start, "end_ns": open_last,
                })
        open_start = open_last = None
        open_count = 0

    seen = skipped = 0
    empty: dict[str, Any] = {}
    with _count_failures() as failures:
        for chunk in _field_chunks(bf, info, s_ns, stop_ns, names, empty):
            ctx.tick(seen, info.message_count, "find_events")
            seen += chunk.height
            table = for_expression(chunk)
            try:
                if schema != chunk.schema:
                    expr, needs = make_expression(code, chunk.schema, no_nan=nan.wrap, table=chunk)
                    # Another chunk can have the same types but a different range.
                    schema = None if needs.checked_values else chunk.schema
                # A scalar predicate still describes every message in the chunk.
                mask_s = table.select("timestamp_ns", expr.alias("_m"))["_m"]
            except (Exception, pl.exceptions.PanicException) as ex:  # noqa: BLE001
                types = ", ".join(f"{n} is {_kind(chunk.schema[n])}" for n in names[:10])
                raise ToolError("bad_expression", f"{type(ex).__name__}: {str(ex).split(chr(10))[0]}",
                                hint=f"{types}. Text needs quotes; bools compare to true or false."
                                if types else _WHERE_HINT) from ex
            if mask_s.dtype == pl.Null:
                mask_s = mask_s.cast(pl.Boolean)
            if mask_s.dtype != pl.Boolean:
                raise ToolError("bad_expression", f"`where` must be true/false per row, got {mask_s.dtype}.",
                                hint="Compare against a value, e.g. x > 1.0.")
            mask_s = mask_s.fill_null(False)
            skipped += nan.skipped(mask_s)
            m = mask_s.to_numpy().astype(np.int8)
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
    out: dict[str, Any] = {"bag": str(bf.path), "topic": topic, "where": where,
                           "window": {"start_sec": s, "end_sec": e}}
    if skipped:
        out["nan_messages_skipped"] = skipped
        out["nan_note"] = "NaN matches no comparison. pl.col(\"x\").is_nan() finds those messages."
    _note_failures(out, failures)
    _note_empty(out, empty)
    if offset:
        out["offset"] = offset
    kept = budget.put_list(out, "events", events, limit, lambda n: _next_page("events", n, out),
                           reserve=600, keep_one=True)
    out["events_total"] = total
    # Moving the window is faster on a long bag. Only offer it when no interval can be lost.
    if not offset and 0 < kept < len(events):
        after = events[kept - 1]["end_ns"] - t0 + 1
        start_next = _sec(after)
        if sec_to_ns(start_next) == after <= events[kept]["start_ns"] - t0:
            out["events_hint"] += f" Or pass start={start_next} to narrow the window."
    return out


@_tool(read_only=True, long_running=True, trim_hint="Pass topics=[...] for the ones you need, or a shorter start=/end=.")
def explain_window(bag: str, start: float, end: float, topics: list[str] | None = None) -> dict[str, Any]:
    """Explain a time window: which topics were active, which went silent, and overlapping health issues.

    Use it around an event ("why did the robot stop at 222 s?"): pass a
    window a few seconds either side. Counts messages per topic in the window
    without decoding, and lists health issues whose time range overlaps it.
    An active topic has ``starts_sec`` or ``ends_sec`` when its first or last
    message in the bag is inside the window, and ``silent_from_sec`` with
    ``silent_for_sec`` when it stopped for a second or more.
    Uses the cached health report on systems that track file changes;
    on a bag with a damaged part elsewhere, ``health_note`` replaces it.
    Lists the 30 busiest topics, 50 silent ones and 30 issues; a cut list
    has its full count in ``*_total`` and says how to get the rest. Pass
    ``topics`` to look at only those (bag_summary names them all). A message
    at ``start`` is in the window, one at ``end`` isn't (unless the bag ends
    there).
    """
    from resurrector.core.copilot import window_activity

    bf = _open_bag(bag)
    for t in topics or []:
        _topic_info(bf, t)
    s, e, _, _ = _window(bf, start, end)
    if e <= s and bf.metadata.duration_sec > 0:  # clamped to the bag's end: a 0 s window has no rates
        raise ToolError("invalid_arguments", f"The window {start}-{end} s holds no time inside the bag.",
                        hint=f"This bag runs from 0 to {sec_text(bf.metadata.duration_sec, 3)} s.")
    s, e, win_dur, active, total = window_activity(bf, s, e)
    for t in active:
        for key in ("rate_in_window_hz", "overall_rate_hz"):
            if t[key] is not None:
                t[key] = budget.round_sig(t[key])
        for key in ("starts_sec", "ends_sec", "silent_from_sec", "silent_for_sec"):
            if key in t:
                t[key] = _sec(round(t[key] * 1e9))
    active_names = {t["topic"] for t in active}
    silent = [t.name for t in bf.metadata.topics if t.message_count > 0 and t.name not in active_names]
    unchecked = None
    try:
        h = _health(bf)
    except UnreadableBagError as x:  # it reads the whole bag; this window was read above
        h, unchecked = {"issues": [], "score": None}, x
    overlapping = []
    for i in h["issues"]:
        a, b = i.get("start_sec"), i.get("end_sec")
        if a is None and b is None:
            overlapping.append(i)
            continue
        a = a if a is not None else s
        b = b if b is not None else e
        if b >= s and (a < e or e >= bf.metadata.duration_sec):  # end isn't in the window, except the bag's
            overlapping.append(i)
    wanted = set(topics or [])
    overlapping = _issues_for(overlapping, wanted)
    if wanted:
        active = [t for t in active if t["topic"] in wanted]
        silent = [t for t in silent if t in wanted]
        total = sum(t["count_in_window"] for t in active)
    out: dict[str, Any] = {
        "bag": str(bf.path), "window": {"start_sec": _sec(round(s * 1e9)), "end_sec": _sec(round(e * 1e9)),
                                        "duration_sec": _sec(round(win_dur * 1e9))},
        "messages_in_window": total,
    }
    # A shorter window can't shorten the topic lists when every topic runs throughout.
    rest = "Pass topics=[...] for others; bag_summary names them all."
    budget.put_list(out, "active_topics", active, 30, f"Busiest first. {rest}")
    budget.put_list(out, "silent_topics", silent, 50, f"In bag order. {rest}")
    if unchecked is not None:
        out["health_note"] = f"Health wasn't checked: that takes the whole bag, and {bag_problem(unchecked)}"
        return out
    # health_check can't stand in here: its own cap may stop before this window.
    budget.put_list(out, "health_issues", overlapping, 30,
                    "Most severe first, then earliest. Pass a shorter start=/end=, or topics=[...], for the rest.")
    out["health_score"] = h["score"]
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
    from PIL import Image

    from resurrector.ingest.frame_index import read_nearest_frame
    from resurrector.ingest.images import to_display

    ctx = _ctx()
    bf = _open_bag(bag)
    info = _topic_info(bf, topic)
    if info.message_type not in _IMAGE_TYPES:
        raise ToolError("invalid_arguments", f"{topic} is {info.message_type}, not an image topic.",
                        hint="bag_summary shows each topic's type; image topics are sensor_msgs/Image or CompressedImage.")
    length = bf.metadata.duration_sec
    if not 0 <= time_sec <= length:
        raise ToolError("invalid_arguments", f"time_sec ({time_sec} s) isn't in the bag, which runs from 0 to {sec_text(length, 3)} s.",
                        hint="It is in seconds from the bag's first message, not wall-clock time.")
    t_ns = bf.metadata.start_time_ns + sec_to_ns(time_sec)
    try:
        w_ns = sec_to_ns(number("window_sec", window_sec), bound="max")
    except ValueError as e:
        raise ToolError("invalid_arguments", f"{e}.", hint="It is seconds either side of time_sec; 2 is the default.") from None
    arr, frame_ns = read_nearest_frame(bf.path, topic, t_ns, w_ns)
    if arr is None and frame_ns is not None:
        raise ToolError("tool_failed", f"The frame on {topic} nearest {time_sec} s is damaged and doesn't decode.",
                        hint="Ask for a slightly different time_sec to get the frame next to it.",
                        frame_time_sec=_sec(frame_ns - bf.metadata.start_time_ns))
    if arr is None:
        raise ToolError("not_found", f"No frame on {topic} within {window_sec} s of {time_sec} s.",
                        hint="Pass a larger window_sec, or check the topic's gaps with topic_stats.",
                        searched={"start_sec": round(time_sec - window_sec, 3), "end_sec": round(time_sec + window_sec, 3)})
    img = Image.fromarray(to_display(arr))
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
    cameras = [t.name for t in bf.topics if t.message_type in _IMAGE_TYPES]
    slug = safe_names(cameras, files=True, flatten=_slug, quiet=True)[topic]
    if len(slug.encode()) > 60:
        slug = slug.encode()[:51].decode(errors="ignore") + "_" + hashlib.sha1(topic.encode()).hexdigest()[:8]
    stem = bf.path.stem.encode()[:60].decode(errors="ignore")
    path = frames / f"{stem}_{bag_id}_{slug}_{frame_ns - t0}ns_{img.width}px.jpg"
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
        "frame_sec": _sec(frame_ns - t0), "frame_ns": int(frame_ns),
        "offset_ms": round((frame_ns - t_ns) / 1e6, 6),
        "path": str(path), "width": img.width, "height": img.height,
    }


_SYNC_HINT = ("A sync takes method (nearest, interpolate or sample_and_hold), tolerance_ms (milliseconds, or \"no limit\") "
              "and anchor (one of the topics, with messages). Each has a default.")
_WHOLE_SYNC = "result.json beside the Parquet file holds all of it."


def _sync_inputs(bf: BagFrame, topics: list[str], method: str, tolerance_ms: float | str | None,
                 anchor: str | None) -> tuple[list[str], float | None]:
    """Validate the selection before either asking for definitions or writing a table."""
    from resurrector.core import sync as sync_module

    topics = list(dict.fromkeys(topics))
    for topic in topics:
        _topic_info(bf, topic)
    if len(topics) < 2:
        raise ToolError("invalid_arguments", "Pass at least two different topics to sync.",
                        hint="bag_summary lists the topics; read_series reads one topic alone.")
    try:
        sync_module.check_method(method)
        tolerance_ms = sync_module.effective_tolerance_ms(method, tolerance_ms)
    except ValueError as err:
        raise ToolError("invalid_arguments", str(err), hint=_SYNC_HINT) from None
    if anchor is not None:
        _topic_info(bf, anchor)
    return topics, tolerance_ms


@_tool(read_only=False, long_running=True, trim_hint=_WHOLE_SYNC)
def sync_topics(bag: str, topics: list[str], method: str = "nearest", tolerance_ms: float | str | None = None,
                anchor: str | None = None, start: float | None = None,
                end: float | None = None) -> dict[str, Any]:
    """Time-align two or more topics into one table and write it as Parquet.

    ``method``: ``nearest`` (default), ``interpolate`` or ``sample_and_hold``.
    ``anchor`` is the topic whose timestamps define the rows (default: the
    one with the most messages in the window). The table's ``timestamp_ns``
    belongs to the anchor. For another topic's original times use
    ``read_series`` in a window small enough to return samples.
    A message at ``start`` is in the window, one at ``end`` isn't
    (unless the bag ends there). ``tolerance_ms`` is the largest time
    difference that still counts as a match, or ``"no limit"``: 50 for ``nearest`` when you leave it out,
    no limit for the other two; set it and held samples older than it, and
    interpolation across longer gaps, come out as NaN. Writes the table in
    chunks.
    Returns the Parquet path, row count, ``match_rate`` (the share of rows
    where each topic has a value; NaN isn't one), and a preview: the first
    five rows, up to 12 columns. ``result.json`` in the same folder has
    every list whole, for a sync of many topics.
    Columns are ``<topic>__<field>``, with ``/`` in the topic as ``_``;
    ``column_prefixes`` says which is which when two topics would share one.
    ``fields_left_out`` names data that is never a column (long lists,
    names, nested messages); ``left_out_columns`` lists fields that started
    too late in a large topic for the table to hold.
    """
    import polars as pl
    import pyarrow.parquet as pq

    from resurrector.core import sync as sync_module

    ctx = _ctx()
    bf = _open_bag(bag)
    topics, tolerance_ms = _sync_inputs(bf, topics, method, tolerance_ms, anchor)
    if anchor is not None:
        _check_decodable(bf, [], anchor)
        if anchor not in topics:
            raise ToolError("invalid_arguments", not_synced(anchor, topics),
                            hint="Add it to topics=[...], or leave anchor out for the topic with the most messages.")
    _check_decodable(bf, topics)
    s, e, s_ns, stop_ns = _window(bf, start, end)
    dur = bf.metadata.duration_sec or 1.0
    _preflight(bf, "decode", (e - s) / dur if dur else 1.0, topics=topics, windowed=True)
    windowed = start is not None or end is not None
    views = {t: (_view(bf, t, s_ns, stop_ns) if windowed else bf[t]) for t in topics}
    names = safe_names(topics, quiet=True)
    # A topic with no messages in the window has no values in the table; say which.
    if windowed:
        empty = [t for t in topics if next(iter(bf._parser.iter_sizes(
            topics=[t], start_time_ns=s_ns, end_time_ns=stop_ns)), None) is None]
    else:
        empty = [t for t in topics if _topic_info(bf, t).message_count == 0]
    if anchor in empty:
        raise ToolError("invalid_arguments", f"The anchor {anchor} has no messages in the window, so there are "
                                             f"no rows to align to.",
                        hint="Pass another anchor=, or none, or a window where it publishes.",
                        no_messages=empty)
    if anchor is None:  # the sync's own rule, applied here so the result can name the topic
        anchor = max(views, key=lambda t: views[t].message_count)

    partial = _partial_dir()
    out_file = partial / "synced.parquet"
    writer = None
    rows = 0
    matched: dict[str, int] = {}
    # Rows where a topic has any value. Not its first column's non-nulls:
    # an unmatched number is NaN, and any one field can be missing.
    has_value: dict[str, pl.Expr] | None = None
    left_out: dict[str, dict[str, Any]] = {}
    preview: list[dict[str, Any]] = []
    columns_total = 0
    chunks = sync_module.iter_synchronize(views, method=method, tolerance_ms=tolerance_ms, anchor=anchor,
                                          chunk_size=sync_module.SYNC_CHUNK_SIZE, late_columns="add")
    failures: dict[str, list] = {}
    try:
        try:
            for chunk in _counting(chunks, failures):
                ctx.tick(rows, None, "sync_topics")
                if writer is not None and len(chunk.columns) > len(writer.schema.names):
                    # Parquet can't gain a column: keep the file's, name the rest.
                    for c in chunk.columns:
                        if c in writer.schema.names or c in left_out:
                            continue
                        first = chunk[c].is_not_null().arg_max()
                        if first is not None and chunk[c][first] is not None:
                            left_out[c] = {"column": c, "starts_sec": _sec(
                                chunk["timestamp_ns"][first] - bf.metadata.start_time_ns)}
                    chunk = chunk.select(writer.schema.names)
                if has_value is None:
                    columns: dict[str, list[str]] = {t: [] for t in topics}
                    for c in chunk.columns:
                        if (t := topic_of_column(c, names)) is not None:
                            columns[t].append(c)
                    has_value = {
                        names[t]: pl.any_horizontal([
                            pl.col(c).is_not_null() & pl.col(c).is_not_nan()
                            if chunk.schema[c].is_float() else pl.col(c).is_not_null()
                            for c in cols
                        ]).sum().alias(names[t])
                        for t, cols in columns.items() if cols
                    }
                # As a list: a topic can be called /self. Empty for topics with no plain field (/tf).
                counts = chunk.select(list(has_value.values())).row(0, named=True) if has_value else {}
                for pfx, n in counts.items():
                    matched[pfx] = matched.get(pfx, 0) + int(n)
                if not preview:
                    columns_total = len(chunk.columns)
                    show = chunk.columns[:12]
                    single = _single_columns(bf, show, names)
                    preview = [{k: budget.clip(v) if isinstance(v, str) else budget.exact(v, k in single)
                                for k, v in row.items()} for row in chunk.select(show).head(5).to_dicts()]
                table = to_arrow(chunk)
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
        held = [{"topic": t, "field": k, "holds": v}
                for t in topics for k, v in _left_out(bf, t, s_ns, stop_ns).items()]
        late = sorted(left_out.values(), key=lambda c: c["starts_sec"])
        out = {
            "bag": str(bf.path), "topics": topics, "method": method,
            "tolerance_ms": sync_module.tolerance_used(method, tolerance_ms),
            "anchor": anchor, "window": {"start_sec": s, "end_sec": e}, "path": "synced.parquet", "rows": rows,
            "match_rate": {p: budget.round_sig(n / rows) for p, n in matched.items()},
            "preview": preview, "columns_total": columns_total,
        }
        if columns_total > 12:
            out["preview_note"] = f"The preview has the first 12 of {columns_total} columns; the file has them all."
        _note_failures(out, failures)
        if renamed(topics):
            out["column_prefixes"] = {t: f"{name}__" for t, name in names.items()}
        if empty:
            out["no_messages"] = empty
            kept_columns = [t for t in empty if names[t] in (has_value or {})]
            out["no_messages_note"] = "These topics have no messages in the window, so " + (
                "the table has no columns for them." if not kept_columns
                else "their columns have no values (NaN or null)." if len(kept_columns) == len(empty)
                else f"the columns of {_some(kept_columns)} have no values (NaN or null) and the others have no columns."
            )
        whole = {**out, **({"fields_left_out": held} if held else {}), **({"left_out_columns": late} if late else {})}
        (partial / "result.json").write_text(json.dumps(
            {**whole, "notes": _warned.get().notes(whole)}, indent=1, default=str))
        final = _finish_partial(partial, f"sync-{bf.path.stem}-{_stamp()}")
    except BaseException as e:
        _drop_partial(partial, e)
        raise
    out["path"] = str(final / "synced.parquet")
    if held:
        budget.put_list(out, "fields_left_out", held, LEFT_OUT_CAP, _WHOLE_SYNC)
        out["fields_left_out_note"] = _LEFT_OUT_NOTE
    if late:
        budget.put_list(out, "left_out_columns", late, LEFT_OUT_CAP, "The ones that start first. Pass start=<the "
                        "last starts_sec here>: that sync has the rest as columns, or lists them here.")
        out["left_out_columns_note"] = (
            f"The table does not have these fields. Its columns are set from each topic's first "
            f"{sync_module.SCHEMA_ROWS:,} messages, and these start later. To get them, sync a window that "
            f"starts near starts_sec."
        )
    return out


def _export_inputs(bf: BagFrame, topics: list[str] | None, format: str | None, preset: str | None,
                   sync: dict[str, Any] | None) -> tuple[str, list[str], dict[str, Any]]:
    """Resolve the export and reject invalid settings before the MCP decoder question."""
    from resurrector.core.export import (
        EXPORT_FORMATS,
        check_anchor,
        check_format,
        chosen_topics,
        dependency_error,
        resolve_preset,
    )
    from resurrector.core.sync import check_method, effective_tolerance_ms

    try:
        resolved = resolve_preset(preset, format=format, sync=None if sync is None else True, topics=topics)
    except ValueError as e:
        raise ToolError("invalid_arguments", str(e), hint="Pass one of those as preset, or leave preset out.") from e
    format = resolved["format"]
    try:
        check_format(format)
    except ValueError as e:
        raise ToolError("invalid_arguments", str(e), hint="Pass one of those as format.") from e
    missing = dependency_error(format)
    if missing is not None:
        plain = ", ".join(f for f in EXPORT_FORMATS if dependency_error(f) is None)
        raise _missing_extra(missing, f"Or pick a format this install can write: {plain}.")
    if not bf.metadata.message_count:
        raise ToolError("tool_failed", f"{bf.path.name} has no messages, so there is nothing to export.",
                        hint="find_bags(path=...) shows each bag's message_count.")
    for t in topics or []:
        _topic_info(bf, t)
    try:
        chosen = chosen_topics(bf, resolved, preset)
    except ValueError as e:
        raise ToolError("invalid_arguments", str(e), hint="Name the topics=[...], or pass another preset.") from e
    try:
        if unknown := [k for k in (sync or {}) if k not in ("method", "tolerance_ms", "anchor")]:
            raise ValueError(f"sync has no {', '.join(map(repr, unknown))}.")
        settings = {k: v for k, v in (sync or {}).items() if v is not None}
        method = settings.get("method", resolved["sync_method"])
        check_method(method)
        effective_tolerance_ms(method, settings.get("tolerance_ms"))
        if anchor_name(anchor := settings.get("anchor")):
            _topic_info(bf, anchor)
        check_anchor(bf, anchor, chosen, format, resolved["sync"])
    except UndecodableTopicError:
        raise
    except ValueError as e:
        raise ToolError("invalid_arguments", str(e), hint=_SYNC_HINT) from None
    return format, chosen, settings


@_tool(read_only=False, long_running=True, trim_hint=lambda key, kept, result: (
    "The folder at path holds them all." if key == "files" else "Pass fewer topics=[...] to see the rest."))
def export(bag: str, topics: list[str] | None = None, format: str | None = None,
           preset: str | None = None, skip_undecodable: bool = False,
           sync: dict[str, Any] | None = None) -> dict[str, Any]:
    """Export topics to ML-ready files: parquet, csv, hdf5, numpy, zarr, lerobot or rlds.

    Streams in chunks (memory stays flat). The output folder appears only
    when the export finishes, so a folder under its final name is always
    complete. ``topics`` defaults to every topic. ``preset`` sets the format,
    sync, rate and topics together: lerobot, rlds, training-tabular (synced
    Parquet at 50 Hz, no cameras), camera-only or multimodal (synced Zarr).
    ``format`` defaults to the preset's, else parquet. ``sync`` aligns the
    topics into one table, with sync_topics' ``method``, ``tolerance_ms`` and
    ``anchor``, each optional: ``{"method": "interpolate", "tolerance_ms": 20}``,
    or ``{}`` for the defaults. With a preset it changes the preset's sync.
    The result's ``sync`` has the three that were used.
    Topics that can't be decoded stop the export unless ``skip_undecodable`` is true. Returns the
    folder, the files written with their sizes and the ``topic`` each holds
    (none when it holds several), and what they leave out:
    ``skipped_topics`` had nothing to write, with the reason,
    ``fields_left_out`` are the pixels, points, covariances and long arrays
    no table holds, and ``decode_failures`` count messages that couldn't be
    read.
    """
    from resurrector.core.export import listed_files, listed_prefixes
    from resurrector.core.output_folder import read_listing

    ctx = _ctx()
    bf = _open_bag(bag)
    format, chosen, settings = _export_inputs(bf, topics, format, preset, sync)
    if not skip_undecodable:
        _check_decodable(bf, chosen)
    _preflight(bf, "decode", topics=chosen)
    partial = _partial_dir()
    try:
        with _count_failures() as failures, calling(tolerance_ms="tolerance_ms"):
            bf.export(topics=topics, format=format, output=str(partial), preset=preset,
                      sync=None if sync is None else True,
                      **{f"sync_{name}": value for name, value in settings.items()},
                      skip_undecodable=skip_undecodable)
        ctx.tick(message="export written")  # a cancel here still leaves only the .partial folder
        final = _finish_partial(partial, f"export-{bf.path.stem}-{format}-{_stamp()}")
    except BaseException as e:
        _drop_partial(partial, e)
        if isinstance(e, EmptyExportError) and e.anchor:
            raise ToolError("invalid_arguments", str(e), hint=_SYNC_HINT) from None
        raise
    listing = read_listing(final)
    files = listed_files(listing)
    out = {"bag": str(bf.path), "format": format, "path": str(final)}
    budget.put_list(out, "files", files, EXPORT_FILE_CAP, "The folder at path holds them all.")
    out["bytes"] = sum(f["bytes"] for f in files)
    if used := listing.get("sync"):
        out["sync"] = used
    if prefixes := listed_prefixes(listing):
        out["column_prefixes"] = prefixes
    fields = [{"topic": t, "field": f, "holds": what}
              for t, held in listing.get("fields_left_out", {}).items() for f, what in held.items()]
    for key, entries, cap in (("skipped_topics", listing.get("skipped_topics", []), TOPIC_CAP),
                              ("fields_left_out", fields, LEFT_OUT_CAP)):
        if entries:
            budget.put_list(out, key, entries, cap, "Pass fewer topics=[...] to see the rest.")
    _note_failures(out, failures)
    return {**out, **_payload_note(bf, chosen, format)}


@_tool(read_only=True, long_running=True, trim_hint=_next_page)
def compare_bags(a: str, b: str, offset: int = 0) -> dict[str, Any]:
    """Compare two bags: topics added or removed, and count, rate and duration changes.

    Use it for "what changed between the good run and the bad run".
    ``topic_changes`` has rate changes of 10% or more; ``shared_topics`` has
    both rates of every topic. Reads both bags to their end; one with a
    damaged part or a missing file is an error that names it. Each list holds
    up to 100 entries; ``offset`` skips that many in every list to reach the rest.
    """
    from resurrector.core.bag_diff import diff_bags

    pa, pb = _resolve(a), _resolve(b)
    for p in (pa, pb):
        if not p.exists():
            raise ToolError("not_found", f"No bag at {p}.", hint="find_bags lists the bags under a folder.")
    offset = _page(offset)
    total = 0
    for p in (pa, pb):
        with contextlib.suppress(UnreadableBagError):  # diff_bags names it, and the other if that is broken too
            total += _AgentBagFrame(p).metadata.message_count
    _refuse_slow(total / SCAN_MSGS_PER_SEC, "read", {"a": str(pa), "b": str(pb)})
    diff = diff_bags(pa, pb, progress=lambda n: _ctx().tick(n, total, "compare_bags"))
    out: dict[str, Any] = {"a": str(pa), "b": str(pb), **({"offset": offset} if offset else {})}
    # A quarter of the budget each, so one long list leaves room for the others.
    leave = {k: budget.max_bytes() * n // 4 for k, n in (("topics_added", 3), ("topics_removed", 2), ("topic_changes", 1))}
    for k, v in diff.to_dict().items():
        if isinstance(v, list):
            budget.put_list(out, k, v[offset:], 100, lambda n: _next_page(k, n, out),
                            reserve=leave.get(k, 1200), keep_one=True)
            out[f"{k}_total"] = len(v)
        else:
            out[k] = _sec(round(getattr(diff, k) * 1e9)) if k.startswith("duration_") else v
    return out


@_tool(read_only=True, long_running=True, trim_hint=lambda key, kept, result: (
    "Pass path=<this bag> for more." if key in ("issues", "contract_violations")
    else "Pass a narrower path= to see the rest." if key == "notes"
    else None if key == "reasons" else _next_page(key, kept, result)))
def run_qc(path: str, contract: str | None = None, offset: int = 0) -> dict[str, Any]:
    """Quality-check one bag or every bag under a folder; optionally check them against a contract.

    ``passed`` is the answer and ``reasons`` says why not: a bag that can't
    be read or has no messages, a health issue of severity error, a topic
    whose type differs between the bags, or a broken contract. Warnings
    are listed and don't fail. ``contract`` is a contract file
    (``resurrector contract init`` writes one from a good bag); every bag
    is checked against it for missing topics and rates out of range.
    Lists up to 50 bags, failing ones first; ``offset`` skips that many to
    reach the rest. Health results are cached on systems that track file changes.
    """
    from types import SimpleNamespace

    from resurrector.core.contract import check_contract, load_contract
    from resurrector.core.exceptions import ContractError
    from resurrector.core.qc import bag_files
    from resurrector.core.qc import run_qc as _run_qc

    ctx = _ctx()
    p = _resolve(path)
    if not p.exists():
        raise ToolError("not_found", f"No such file or folder: {p}", hint=_NO_PATH_HINT)
    offset = _page(offset)
    rules = None
    if contract:
        rules_file = _resolve(contract)
        init = f"{command_line('contract', 'init')} <good bag> -o {quote_arg(str(rules_file))}"
        if rules_file.is_dir():
            raise ToolError("invalid_arguments", f"{rules_file} is a folder, not a contract.",
                            hint="Name the contract file in it.")
        if not rules_file.is_file():
            raise ToolError("not_found", f"No contract at {rules_file}.",
                            hint=f"`{init}` writes one from a bag that is known to be good.")
        try:
            rules = load_contract(rules_file)
        except ContractError as e:
            raise ToolError("invalid_arguments", str(e), hint=f"Fix the file, or write a new one with `{init}`.") from None
        except RuntimeError as e:  # a .yaml contract without pyyaml
            command = invocation.package_install_command("pyyaml")
            raise ToolError("missing_extra", str(e),
                            hint=f"Run this in a terminal, then retry: {command}" if command else
                            "Save the contract as .json, with the same keys.",
                            **({"install_command": command} if command else {})) from None

    files, outside = [], []
    for f in bag_files([p]):
        (outside if _leads_outside(f) else files).append(f)
    sizes: dict[Path, int] = {}
    unread = 0  # messages in bags whose health isn't cached: what this call has to read
    for f in files:
        ctx.tick(message="run_qc")
        try:
            sizes[f] = _summary(_AgentBagFrame(f))["message_count"]
            unread += sizes[f] if _cached_health_score(f) is None else 0
        except ToolError:
            raise
        except Exception:  # noqa: BLE001 - the check itself reports a bag it can't read
            sizes[f] = 0
    _refuse_slow(unread / SCAN_MSGS_PER_SEC, "scan", {"path": str(p)})

    every, done = max(1, sum(sizes.values())), 0

    def checked(bag: Path, i: int) -> None:
        nonlocal done
        done = sum(sizes[f] for f in files[:i])
        ctx.tick(done, every, f"bag {i + 1} of {len(files)}")

    def health(bf: BagFrame):
        report = _health(bf, on_progress=lambda n: ctx.tick(done + n, every, bf.path.name))
        return SimpleNamespace(score=report["score"], issues=[
            SimpleNamespace(severity=i["severity"], check_name=i["check"], topic=i["topic"], message=i["message"])
            for i in report["issues"]])

    report = _run_qc(files, progress=checked, health=health)
    ctx.tick(every, every, "run_qc")  # a cancel in the last bag: run_qc took it for a bag it can't read
    many = len(files) > 1
    rows = []
    for result in report.bags:
        row = result.to_dict()
        issues = sorted(row.pop("issues"), key=lambda i: _SEVERITY_ORDER.get(i["severity"], 9))
        errors = [i for i in issues if i["severity"] == "error"]
        entry: dict[str, Any] = {"passed": not errors, **row, "errors": len(errors)}
        budget.put_list(entry, "issues", [{k: v for k, v in i.items() if k != "bag"} for i in issues],
                        5 if many else ISSUE_CAP,
                        "Most severe first. Pass path=<this bag> for more, or health_check(topics=[...]).")
        if rules is not None:
            ctx.tick(message="contract")
            broken = check_contract(result.bag_path, rules).violations
            entry["passed"] = entry["passed"] and not broken
            budget.put_list(entry, "contract_violations", [
                {"code": v.code, "topic": v.topic, "message": v.message} for v in broken], 10 if many else ISSUE_CAP,
                "Pass path=<this bag> for more.")
        rows.append(entry)
    rows.sort(key=lambda r: r["passed"])  # stable: failing first, then as found

    names = short_names(r["bag_path"] for r in rows)
    failed = [r for r in rows if not r["passed"]]
    with_errors = [r for r in rows if r["errors"]]
    broken = [r for r in rows if r.get("contract_violations")]
    fleet = [i.to_dict() for i in report.fleet_issues]
    drift = [i for i in fleet if i["severity"] == "error"]

    def some(bags: list[dict]) -> str:
        return _some([names[r["bag_path"]] for r in bags])

    reasons = []
    if outside:
        refused = _leads_outside(outside[0])
        reasons.append(f"{len(outside)} of {len(files) + len(outside)} bags weren't checked, because they are links that "
                       f"lead out of the folders this server may read: {_some([f.name for f in outside])}. {refused['hint']}")
    elif not files:
        reasons.append(f"Nothing was checked: there is no bag under {p}.")
    if with_errors:
        first = next(i for i in with_errors[0]["issues"] if i["severity"] == "error")
        reasons.append(f"{len(with_errors)} of {len(rows)} bags have errors: {some(with_errors)}. "
                       f"The first: {budget.clip(first['message'])}")
    if broken:
        reasons.append(f"{len(broken)} of {len(rows)} bags break the contract: {some(broken)}. "
                       f"The first: {budget.clip(broken[0]['contract_violations'][0]['message'])}")
    if drift:
        reasons.append(f"{len(drift)} difference{'s'[:len(drift) > 1]} between the bags count as errors. "
                       f"The first: {drift[0]['topic']}: {budget.clip(drift[0]['message'])}")
    out: dict[str, Any] = {
        "path": str(p), "passed": not reasons, "reasons": reasons,
        "summary": {"n_bags": report.n_bags, "failed": len(failed), "n_errors": report.n_errors,
                    "n_warnings": report.n_warnings,
                    **({"contract_failed": len(broken)} if rules is not None else {})},
    }
    if rules is not None:
        out["contract"] = str(rules_file)
    if offset:
        out["offset"] = offset
    fleet.sort(key=lambda i: _SEVERITY_ORDER.get(i["severity"], 9))
    budget.put_list(out, "fleet_issues", fleet[offset:], 30, lambda n: "Differences between the bags, most severe "
                    f"first. {_next_page('fleet_issues', n, out)}", reserve=budget.max_bytes() // 2, keep_one=True)
    out["fleet_issues_total"] = len(fleet)
    budget.put_list(out, "bags", rows[offset:], QC_BAG_CAP,
                    lambda n: f"Failing bags come first. {_next_page('bags', n, out)}", reserve=300, keep_one=True)
    out["bags_total"] = len(rows)
    return out


@_tool(read_only=False, trim_hint="Every type is loaded; pass path= with one package's folder to list only its types.")
def load_definitions(path: str) -> dict[str, Any]:
    """Load .msg message definitions so topics that couldn't be decoded can be read.

    ``path`` is a folder of ``.msg`` files (a ROS workspace like
    ``~/ros2_ws/src``, its ``install/`` after a build, or
    ``/opt/ros/<distro>/share`` for packages installed with ROS) or one
    ``.msg`` file inside ``<package>/msg/``. Python decoder files are refused here because
    they run code. The folder is remembered for later calls and other agent
    processes. Retry the call that reported undecodable_topics afterwards.
    """
    from resurrector.ingest.custom_decoders import load_decoders

    ctx = _ctx()
    p = _resolve(path, validate_definitions_path)
    if not p.exists():
        raise ToolError("not_found", f"No such file or folder: {p}",
                        hint="Look for <package>/msg/<Type>.msg in the workspace, or ask the user for the folder.")
    if p.suffix == ".py":
        raise ToolError(
            "invalid_arguments",
            "Python decoder files run code, so the agent tools don't load them.",
            hint="Point at a folder of .msg files, or start the server with --decoders <file.py> yourself.",
        )
    if not (p.is_dir() or p.suffix == ".msg"):
        raise ToolError("invalid_arguments", f"{p.name} is neither a folder nor a .msg file.",
                        hint="Pass the folder that holds the package's msg/ folder, e.g. ~/ros2_ws/src.")
    try:
        types = load_decoders(p)
    except ValueError as e:
        raise ToolError("not_found", str(e), hint="Look for <package>/msg/<Type>.msg under your workspace.") from e
    _record_decoder_path(ctx, p)
    out: dict[str, Any] = {"path": str(p)}
    budget.put_list(out, "loaded_types", types, LOADED_TYPE_CAP, REGISTRY["load_definitions"].trim_hint)
    return {**out, "next": "Retry the call that reported undecodable_topics."}
