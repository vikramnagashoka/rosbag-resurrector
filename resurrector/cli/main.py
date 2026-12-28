"""RosBag Resurrector CLI — Typer-based command line interface."""

from __future__ import annotations

import contextlib
import json
import logging
import os
import sys
from pathlib import Path
from typing import Annotated, Callable, Iterable, Optional, Sequence, TypeVar

import typer
from rich.markup import escape as rich_escape

from resurrector.cli.app import App
from resurrector.cli.console import Console, Table
from resurrector.cli.errors import about_the_index, index_trouble, os_reason as _os_reason, show_traceback
from resurrector.cli.jsonout import emit_json, is_stdout, json_option, route_stdout_to_stderr
from resurrector.cli.undecodable import DECODERS_HELP, SKIP_HELP
from resurrector.cli.writing import check_writable, exporting, file_to_replace, file_to_write, keep_file, writing
from resurrector.core.bag_text import sec_text, short_names, time_text
from resurrector.core.export import TENSORFLOW_WHERE
from resurrector.core.export_listing import some
from resurrector.core.small_file import same_file, write_whole

app = App(
    name="resurrector",
    help="RosBag Resurrector — Stop letting your rosbag data rot.",
    add_completion=False,
    # Use Markdown rendering for docstrings instead of the default Rich
    # markup mode. In Rich mode, brackets like `[vision]` (in our pip
    # extras strings) get parsed as markup tags and silently stripped.
    # Markdown treats brackets as plain text AND preserves lists / code
    # blocks / paragraphs in the docstrings, which the plain-text
    # fallback (mode=None) flattens into one wall of text.
    rich_markup_mode="markdown",
    epilog="RESURRECTOR_DEBUG=1 shows the full Python traceback of an error.",
)
console = Console()
# Fatal errors go to stderr. A bridge launched from the dashboard has its
# stdout discarded and its stderr written to a log, and the dashboard
# quotes that log when the bridge dies during startup. soft_wrap keeps a
# long message on one line, since only the last line gets quoted.
err_console = Console(stderr=True, soft_wrap=True)


def _stop(message: str, code: int = 1) -> typer.Exit:
    """``raise _stop(...)`` ends the command: ``message`` in red on stderr, then this exit code."""
    err_console.print(f"[red]{rich_escape(message)}[/red]", highlight=False)
    return typer.Exit(code)


# With --json a failed gate names this many reasons; the JSON has them all.
GATE_REASONS = 10


def _say_failed(reasons: list[str]) -> None:
    """Why a gate failed, one line each on stderr. For --json, whose file is
    all a CI log would otherwise mention."""
    _print_first(GATE_REASONS, reasons, lambda r: f"[red]FAIL {rich_escape(r)}[/red]", to=err_console)


T = TypeVar("T")


def _print_first(n: int, items: Sequence[T], line: Callable[[T], str], rest: str = "", *, indent: str = "",
                 to: Console | None = None) -> None:
    """A line for each of the first ``n`` items, then how many more there are and where: a list cut
    without a word reads as all of it."""
    to = to or console
    for item in items[:n]:
        to.print(indent + line(item), highlight=False, soft_wrap=True)
    if len(items) > n:
        to.print(f"{indent}[dim]and {len(items) - n} more{rest and f': {rich_escape(rest)}'}[/dim]",
                 highlight=False, soft_wrap=True)


def _one_of(value: str, allowed: tuple[str, ...], option: str) -> str:
    """``value`` in lower case when it's one of ``allowed``, else a usage error (exit 2)."""
    if value.lower() not in allowed:
        raise typer.BadParameter(f"{value!r} isn't one of: {', '.join(allowed)}.", param_hint=option)
    return value.lower()


def _open_bag(path: Path):
    """``BagFrame(path)`` with its metadata read, or a one-line error on
    stderr and exit 1 when it can't be read (see :func:`_try_bag`)."""
    bf, why = _try_bag(path)
    if bf is None:
        raise _stop(why)
    return bf


def _try_bag(path: Path, use=None):
    """``(BagFrame(path), "")`` with its metadata read, or ``(None, why)``
    when the path is missing, isn't a bag format, or isn't a readable bag
    (not an MCAP at all, cut off mid-write, or permission denied).

    With ``use``, ``(use(bag), "")``: its reads fail the same way.
    """
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.exceptions import ResurrectorError

    try:
        bf = BagFrame(path)
        bf.metadata  # reads the MCAP summary, where an unreadable file fails
        return (use(bf) if use else bf), ""
    except (FileNotFoundError, ResurrectorError) as e:  # these name the bag themselves
        show_traceback(e)
        return None, str(e)
    except (NotImplementedError, ValueError) as e:
        # Already says what's wrong (an unsupported extension, a folder).
        show_traceback(e)
        return None, f"Can't read {path}: {e}"
    except OSError as e:
        # Permission denied: name the file, which may be inside a bag folder.
        show_traceback(e)
        return None, f"Can't read {e.filename or path}: {_os_reason(e)}"


_IgnoreTopic = Annotated[Optional[list[str]], typer.Option("--ignore-topic",
    help="Topic to leave out of the checks and the score, such as one that "
         "publishes only on events. Pass it once per topic. "
         "e.g. --ignore-topic /contact",
)]


def _limit(text: str) -> float:
    """The value of an option that is a limit: a number, or ``no limit``."""
    from resurrector.core.units import read_limit

    try:
        return read_limit("it", text)
    except ValueError as e:
        raise typer.BadParameter(f"{e}.") from None


def _say_unused(ctx: typer.Context, **why: str) -> None:
    """Say of each option that does nothing in this run, if it was typed, ``why``."""
    if unused := [text for name, text in why.items() if ctx.get_parameter_source(name).name == "COMMANDLINE"]:
        err_console.print(f"[yellow]Not used: {'; '.join(unused)}.[/yellow]", highlight=False)


def _say_not_ignored(asked: list[str] | None, found: Iterable[str]) -> None:
    """Name the ``--ignore-topic`` values that no bag has: a typo would go unseen."""
    if missing := [t for t in asked or [] if t not in set(found)]:
        err_console.print(f"[yellow]No bag has the topic {rich_escape(', '.join(missing))}, "
                          "so --ignore-topic left nothing out for it.[/yellow]", highlight=False)


def _say_which(i: int, n: int, bag: str) -> None:
    """Which bag a command is at, on stderr: a big one takes minutes to read."""
    if n > 1:
        err_console.print(f"[dim]Bag {i} of {n}: {rich_escape(bag)}[/dim]", highlight=False)


def _run_qc(bags: list, **options):
    """``run_qc`` that says which bag it is at."""
    from resurrector.core.qc import bag_files, run_qc

    files = bag_files(bags)
    names = short_names(files)
    return run_qc(files, progress=lambda p, i: _say_which(i + 1, len(files), names[str(p)]), **options)


def _title(path: Path, bf) -> str:
    """The name of the bag asked for: ``run.bag``, not its MCAP copy ``run.bag.mcap``."""
    from resurrector.ingest.convert import needs_conversion

    return path.resolve().name if needs_conversion(path) else bf.metadata.path.name


def _say_skipped(p: Path, e: OSError) -> None:
    """Name a bag or folder a scan can't read, in one yellow line on stderr."""
    from resurrector.ingest.scanner import is_bag_path

    what = "" if is_bag_path(Path(p)) else "folder "
    err_console.print(f"[yellow]Can't read {what}{rich_escape(str(p))}: "
                      f"{rich_escape(_os_reason(e))}. Skipped it.[/yellow]")


def _scan_path(path: Path, full_hash: bool = False, on_skip=None) -> tuple[list, int]:
    """``scan_path(path)`` and how many bags it skipped because they can't
    be read. Each bag or folder it skipped is named in one yellow line on
    stderr (or passed to ``on_skip(path, error)``); only bags count, since
    an unreadable folder isn't a failed bag. A path that doesn't exist is a
    one-line error and exit 1."""
    from resurrector.ingest.scanner import is_bag_path, scan_path

    skipped = 0

    def skip(p: Path, e: OSError) -> None:
        nonlocal skipped
        skipped += is_bag_path(Path(p))
        (on_skip or _say_skipped)(Path(p), e)

    try:
        files = scan_path(path, full_hash=full_hash, on_error=skip)
    except OSError as e:
        if e.filename is None:
            # scan_path's own "Path does not exist: ..."
            err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        else:
            err_console.print(
                f"[red]Can't read {rich_escape(str(e.filename))}: {rich_escape(_os_reason(e))}[/red]"
            )
        raise typer.Exit(1)
    return files, skipped


def _command(*args: str | Path, db: Path | None = None) -> str:
    """A command the CLI suggests, to paste as it is: it runs this install, on
    the index this command used (``db``). Paths in it are absolute, because
    one that starts with a dash is read as an option."""
    from resurrector.core.invocation import command_line
    from resurrector.core.paths import user_path

    words = [os.path.abspath(user_path(a)) if isinstance(a, Path) else a for a in args]
    at = words.index("--") if "--" in words else len(words)
    return command_line(*words[:at], *(["--db", os.path.abspath(user_path(db))] if db else []), *words[at:])


def _holding(bags: Iterable[str | Path]) -> Path | str:
    """What to name in a command about ``bags``: the one bag, or the folder that holds them all."""
    paths = {Path(b) for b in bags}
    if len(paths) > 1:
        paths = {p.parent for p in paths}
    return paths.pop() if len(paths) == 1 else "FOLDER"


# How long a command waits for an index another program has open: on its way
# in, and with a bag already read (minutes, for a big one) and only its row to write.
_INDEX_WAIT_SEC = 2.0
_INDEX_WRITE_WAIT_SEC = 30.0


def _db_path(db: Path | None) -> Path:
    from resurrector.core.paths import default_index_path

    return Path(db) if db else default_index_path()


def _open_db(cls, db: Path | None, create_with: str | None, wait_sec: float | None = None, reads: bool = False):
    """``cls(db)`` for an index class (BagIndex, DatasetManager), or a
    one-line error on stderr and exit 1 when its DuckDB file can't be
    opened: locked by another process, a folder, damaged, not a DuckDB file.

    ``create_with`` is for a command that has nothing to do in a new index:
    the command that makes one. A ``--db`` that isn't there is then most
    likely a typo, and an error; the default index not being there yet is an
    empty one, in memory so that no file is left. ``reads``: the command
    changes nothing, so an index it may only read will do.
    """
    import duckdb

    from resurrector.ingest.indexer import open_to_read

    if create_with and not _db_path(db).exists():
        if db:
            raise _stop(f"No index at {db}. To make one: {_command(*create_with.split(), db=db)}")
        db = Path(":memory:")
    wait_sec = _INDEX_WAIT_SEC if wait_sec is None else wait_sec
    try:
        return open_to_read(cls, db, wait_sec) if reads else cls(db, wait_sec=wait_sec)
    except (duckdb.Error, OSError) as e:
        raise _stop(f"Can't open the index {_db_path(db)}: {index_trouble(db, e)}")


def _open_index(db: Path | None = None, *, create: bool = False, wait_sec: float | None = None, reads: bool = False):
    """The bag index at ``db`` (default: the user's), via :func:`_open_db`.
    With ``create``, a new one is made when it isn't there."""
    from resurrector.ingest.indexer import BagIndex

    return _open_db(BagIndex, db, None if create else "scan FOLDER", wait_sec, reads)


def _open_datasets(db: Path | None = None, *, create: bool = False, reads: bool = False):
    """A DatasetManager on the index at ``db``, via :func:`_open_db`."""
    from resurrector.core.dataset import DatasetManager

    return _open_db(DatasetManager, db, None if create else "dataset create NAME", reads=reads)


# --json on the read commands: one option (json_option), one writer
# (emit_json), in resurrector.cli.jsonout so other CLI modules share them.


def _tool_context():
    """The agent-tool context a read command's ``--json`` runs tools in:
    the path the user typed is read as is (no allowed roots) and the
    decoders are the command's own (see ``COMMAND_SURFACE``)."""
    from resurrector.agent import tools as agent_tools

    return agent_tools.make_context(surface=agent_tools.COMMAND_SURFACE)


def _tool_result(name: str, args: dict, ctx) -> dict:
    """An agent tool's result for a read command's ``--json``: the dict
    ``resurrector tool`` prints. A tool error is a one-line error on stderr
    and exit 1 (2 for a bug), like the command without --json."""
    from resurrector.agent import tools as agent_tools

    result = agent_tools.call(name, args, ctx)
    err = result.get("error")
    if err:
        hint = f" {err['hint']}" if err.get("hint") else ""
        err_console.print(f"[red]{rich_escape(err.get('message', ''))}{rich_escape(hint)}[/red]")
        raise typer.Exit(2 if err.get("code") == "internal_error" else 1)
    return result


def _print_version_and_exit(value: bool) -> None:
    """`--version` callback. Typer doesn't add this automatically."""
    if not value:
        return
    from resurrector import __version__
    console.print(f"resurrector {__version__}")
    raise typer.Exit()


@app.callback()
def _root_callback(
    version: Annotated[
        bool,
        typer.Option(
            "--version",
            "-V",
            help="Show the installed resurrector version and exit.",
            callback=_print_version_and_exit,
            is_eager=True,
        ),
    ] = False,
) -> None:
    """Root-level options shared across every subcommand."""
    # Only here so Typer wires up the --version flag at the top level;
    # the actual handling lives in _print_version_and_exit.
    pass


def _setup_logging(verbose: bool = False, log_file: Path | None = None):
    """Initialize logging based on CLI flags. A --log-file that can't be
    opened is a one-line error on stderr and exit 1."""
    from resurrector.logging_config import setup_logging
    try:
        setup_logging(
            level="DEBUG" if verbose else "WARNING",
            log_file=log_file,
            verbose=verbose,
        )
    except OSError as e:
        err_console.print(
            f"[red]Can't write the log file {rich_escape(str(log_file))}: "
            f"{rich_escape(_os_reason(e))}. Pass another path with --log-file.[/red]"
        )
        raise typer.Exit(1)


def _log_to_file(level: int, text: str) -> None:
    """A line for --log-file only, at any log level: the terminal shows it already."""
    logger = logging.getLogger("resurrector")
    for handler in logger.handlers:
        if isinstance(handler, logging.FileHandler):
            handler.handle(logger.makeRecord("resurrector.scan", level, "", 0, text, (), None))


@app.command()
def scan(
    path: Annotated[Path, typer.Argument(
        help="Directory or file to scan for bag files. "
             "e.g. resurrector scan ~/recordings",
    )],
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db; RESURRECTOR_HOME or RESURRECTOR_DB_PATH moves it. e.g. --db /data/myindex.db",
    )] = None,
    verbose: Annotated[bool, typer.Option("--verbose", "-v",
        help="Enable verbose logging. e.g. -v",
    )] = False,
    log_file: Annotated[Optional[Path], typer.Option("--log-file", callback=file_to_write, readable=False,
        help="Also write a log to a file: every bag that couldn't be read or "
             "indexed, and the final count. -v adds more. e.g. --log-file ./scan.log",
    )] = None,
    skip_frame_index: Annotated[bool, typer.Option(
        "--skip-frame-index",
        help="Skip pre-building the frame-offset cache for image topics. "
             "Dashboard/search will build it lazily on first access. "
             "e.g. --skip-frame-index",
    )] = False,
    full_hash: Annotated[bool, typer.Option(
        "--full-hash",
        help="Also compute a real SHA256 over every byte of each bag and "
             "store it in the index (column: sha256_full). Slow on large "
             "bags. Default behavior uses a fast fingerprint (first 1 MB + "
             "size) which is sufficient for change detection but is NOT "
             "a cryptographic digest. e.g. --full-hash",
    )] = False,
):
    """Scan a directory for bag files and index them.

    Every bag is read to its end for its health score. One with a damaged
    part is named here and indexed without a score. One that can't be read
    at all is named too; it isn't added to the index, and loses its score if
    it was there. Ctrl+C stops the scan and keeps the bags indexed so far.

    Exits 0 when at least one bag was indexed or the folder holds none, and
    1 when every bag failed. `resurrector health` exits 1 when it can't
    read one of them.

    Pre-builds the frame-offset cache for image topics during indexing,
    so the dashboard's ImageViewer and semantic search thumbnails are
    fast on the first access. Use --skip-frame-index to defer that work.

    A bag that hasn't changed since its last scan isn't read again, so
    scanning a folder with one new bag takes as long as that bag. One that
    was renamed, or whose permissions or tags changed, is read again: only
    that tells it from another copy with the same size and time.

    Scanning doesn't make camera frames searchable. For `search-frames` and
    the dashboard's search, run `resurrector index-frames <path>` after it.
    """
    _setup_logging(verbose, log_file)

    from resurrector.core.exceptions import DamagedBagError, bag_problem
    from resurrector.ingest.indexer import BagIndex, index_bag
    from resurrector.ingest.scanner import BAG_EXTENSIONS, say_missing
    from resurrector.cli.formatters import create_progress

    def skip(p: Path, e: OSError) -> None:
        _say_skipped(p, e)
        _log_to_file(logging.WARNING, f"Can't read {p}: {_os_reason(e)}. Skipped it.")

    files, skipped = _scan_path(path, full_hash=full_hash, on_skip=skip)
    if skipped and not files:
        _log_to_file(logging.INFO, f"Indexed 0 of {skipped} bag(s).")
        raise typer.Exit(1)  # each one is already named on stderr
    if not files:
        if path.is_file():
            *rest, last = sorted(BAG_EXTENSIONS)
            exts = f"{', '.join(rest)} or {last}"
            err_console.print(
                f"[red]{rich_escape(str(path))} isn't a bag file. resurrector scan "
                f"takes {exts} files, or a folder holding them.[/red]"
            )
            raise typer.Exit(1)
        console.print("[yellow]No bag files found.[/yellow]")
        raise typer.Exit()

    total_bags = len(files) + skipped
    console.print(f"Found [cyan]{total_bags}[/cyan] bag file(s)")

    # Open only while a bag is written, never while one is read: that takes
    # minutes, and the dashboard and other commands need the index meanwhile.
    index = _open_index(db, create=True)
    new = index.to_read(files, frame_offsets=not skip_frame_index)
    index.close()
    unchanged = f", {len(files) - len(new)} unchanged" if len(new) < len(files) else ""
    reading = {f.path for f in new}
    names = short_names(f.path for f in files)
    for f in files:
        if f.path not in reading:
            say_missing(f.path)  # as opening it does
    failed = skipped
    indexed = 0
    try:
        with create_progress() as progress:
            task = progress.add_task("Indexing bags...", total=len(new))
            for scanned_file in new:
                try:
                    _, health = index_bag(lambda: BagIndex(db, wait_sec=_INDEX_WRITE_WAIT_SEC), scanned_file,
                                          frame_offsets=not skip_frame_index)
                    indexed += 1
                    if isinstance(health, DamagedBagError):
                        note = (f"{health.what} The rest of it is indexed, without a health score. "
                                "Copy the bag again from where it was recorded if you can.")
                        err_console.print(f"[yellow]{rich_escape(names[str(scanned_file.path)])}: {rich_escape(note)}[/yellow]",
                                          soft_wrap=True)
                        _log_to_file(logging.WARNING, f"{scanned_file.path}: {note}")
                except Exception as e:
                    if about_the_index(e):  # the next bag couldn't be written either
                        err_console.print(f"[red]Can't write to the index: {rich_escape(index_trouble(db, e))}[/red]")
                        err_console.print(f"[yellow]Stopped. Indexed {indexed} of {total_bags} bag(s){unchanged}; "
                                          "run it again for the rest.[/yellow]")
                        raise typer.Exit(1)
                    failed += 1
                    show_traceback(e)
                    err_console.print(f"[red]Error indexing {rich_escape(names[str(scanned_file.path)])}: "
                                      f"{rich_escape(bag_problem(e))}[/red]")
                    _log_to_file(logging.WARNING, f"Can't index {scanned_file.path}: {bag_problem(e)}")
                progress.advance(task)
    except KeyboardInterrupt:
        console.print(f"[yellow]Stopped. Indexed {indexed} of {total_bags} bag(s){unchanged}; "
                      "run it again for the rest.[/yellow]")
        raise typer.Exit(130)

    index = _open_index(db, create=True, wait_sec=_INDEX_WRITE_WAIT_SEC)
    total = index.count()
    index.close()
    _log_to_file(logging.INFO, f"Indexed {indexed} of {total_bags} bag(s){unchanged}. The index holds {total}.")
    if failed == total_bags:
        # Nothing indexed: `resurrector scan x.mcap && ...` must not go on.
        raise typer.Exit(1)
    console.print(f"[green]Indexed {indexed} of {total_bags} bag(s){unchanged}. "
                  f"The index holds {total}.[/green]")


@app.command()
def info(
    path: Annotated[Path, typer.Argument(
        help="Path to a bag file (.mcap, .bag, or .db3). "
             "e.g. resurrector info experiment.mcap",
    )],
    json_output: Annotated[Optional[Path], json_option(
        "Write the summary as JSON instead of the table: the bag_summary agent "
        "tool's result, with health scores. A file has every topic; - is cut "
        "to what an agent can read. e.g. --json info.json",
    )] = None,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders",
        help=DECODERS_HELP,
    )] = None,
):
    """Print a detailed summary of a single bag: topics, message counts, duration, health.

    Reads the bag's metadata, computes a health report, and renders both
    as a formatted table. Useful as a "what's in this file?" first
    inspection before scanning into the index.

    With **--json** you get the same summary as the `bag_summary` agent
    tool (`resurrector tool bag_summary`), plus each topic's health score.

    Examples:
      resurrector info experiment.mcap

      resurrector info experiment.mcap --json -
    """
    from resurrector.cli.formatters import print_bag_info
    from resurrector.cli.undecodable import info_note, load_paths
    from resurrector.ingest.scanner import recording_size

    load_paths(decoders)
    bf = _open_bag(path)
    if json_output is not None:
        payload = _info_payload(path, whole=not is_stdout(json_output))[0]
        emit_json(payload, json_output, "Bag info")
    else:
        health, why = _health_if_it_reads(bf)
        print_bag_info(bf.metadata, health, recording_size(bf.path), _title(path, bf))
        info_note(bf.undecodable_topics(), judged=not why)
        payload = {"health_error": why}
    if payload.get("health_error"):
        raise _stop(payload["health_error"])


def _health_if_it_reads(bf):
    """``(health report, "")``, or an empty one without a score and why: what a bag's index says
    of it can be shown without its messages, which may be damaged in part."""
    from resurrector.core.exceptions import ResurrectorError
    from resurrector.ingest.health_check import BagHealthReport

    try:
        return bf.health_report(), ""
    except ResurrectorError as e:
        show_traceback(e)
        return BagHealthReport(score=None), str(e)


def _info_payload(path: Path, whole: bool = False) -> tuple[dict, dict]:
    """``info --json``: the bag_summary tool's dict, with the bag's health
    score filled in (as the table shows it) and each listed topic's, held
    to the agent output budget as printed (indent 2), like a tool result.
    With ``whole``, for a file, it has every topic and issue instead.

    Of a bag whose messages don't all read it has no scores, and
    ``health_error``, which says why.

    Returns the payload and the health_check result it used (quicklook
    adds its issues).
    """
    from resurrector.agent import tools as agent_tools

    ctx = _tool_context()
    if whole:
        # Capture this invocation's reports before trimming. The disk cache
        # may be read-only or disabled when file change times are unavailable.
        ctx.full_reports = {}
    health = agent_tools.call("health_check", {"bag": str(path)}, ctx)
    summary = _tool_result("bag_summary", {"bag": str(path)}, ctx)
    if failed := health.get("error"):
        health = {"score": None, "topic_scores": {}, "issues": [], "issues_total": 0, "recommendations": []}
        summary["health_error"] = failed["message"]
        if ctx.full_reports is not None:
            ctx.full_reports["health"] = health
    summary["health_score"] = health["score"]
    summary.pop("health_hint", None)  # "run health_check": it just ran
    if ctx.full_reports is not None:
        summary, health = (
            {**{k: v for k, v in cut.items() if k not in ("truncated", "budget", "hint")
                and not k.endswith(("_truncated", "_hint"))},
             **{k: v for k, v in ctx.full_reports[kind].items() if isinstance(v, (list, dict))}}
            for cut, kind in ((summary, "summary"), (health, "health")))
    scores = health["topic_scores"]
    summary["topics"] = [{**t, "health_score": scores.get(t["topic"])} for t in summary["topics"]]
    return (summary if whole else _fit_printed(summary)), health


def _fit_printed(payload: dict, earlier: dict | None = None) -> dict:
    """``payload`` held to the agent output budget as ``--json -`` prints it
    (indent 2, then a newline), the budget record included.

    ``budget.finalize`` measures compact JSON, about 25% smaller than the
    printed text, so its target shrinks until the printed text fits. The
    record then names the real budget, keeps the trims made earlier (the
    payload's own record, and ``earlier``: another tool result merged in),
    and gives each cut list its real total (``<key>_total``) where the
    payload has one.
    """
    import copy

    from resurrector.agent import budget
    from resurrector.agent.tools import topics_hint

    limit = budget.max_bytes()
    before = {**(earlier or {}), **((payload.get("budget") or {}).get("trimmed") or {})}
    target = limit
    while True:
        out = budget.finalize(copy.deepcopy(payload), budget=target, hint=topics_hint)
        trimmed = {k: dict(v) for k, v in before.items() if k in out}
        for key, info in ((out.get("budget") or {}).get("trimmed") or {}).items():
            trimmed[key] = {"total": max(info["total"], trimmed.get(key, {}).get("total", 0)), "kept": info["kept"]}
        for key, info in trimmed.items():
            total = out.get(f"{key}_total")
            if isinstance(total, int) and total > info["total"]:
                info["total"] = total
        if trimmed:
            out["truncated"] = True
            out["budget"] = {"max_bytes": limit, "trimmed": trimmed,
                             "hint": (out.get("budget") or payload.get("budget") or {}).get("hint")
                             or "Output was trimmed to fit the agent budget."}
        size = len(json.dumps(out, indent=2).encode()) + 1
        if size <= limit or target <= 1024:
            return out
        target = max(1024, target * limit // size - 64)


@app.command()
def health(
    ctx: typer.Context,
    path: Annotated[Path, typer.Argument(
        help="A single bag file or a directory of bags. Directories are "
             "scanned recursively and every found bag gets its own report. "
             "e.g. resurrector health experiment.mcap"
    )],
    format: Annotated[str, typer.Option("--format", "-f",
        help="rich (default): tables for reading. json: the same report for "
             "a program. e.g. -f json",
    )] = "rich",
    output: Annotated[Optional[Path], typer.Option("--output", "-o", callback=file_to_write, readable=False,
        help="Write the report as JSON to this .json file instead of "
             "printing it, over an earlier one. Another file name needs --format json. "
             "e.g. -o report.json",
    )] = None,
    json_output: Annotated[Optional[Path], json_option(
        "Write the report as JSON to this path: the same report as "
        "--format json --output PATH.",
    )] = None,
    ignore_topic: _IgnoreTopic = None,
):
    """Score every bag for data-quality issues — dropped messages, time gaps, anomalies.

    Each bag gets a 0-100 health score plus per-topic breakdowns and a
    list of specific findings: missing messages and time gaps, rate
    drops, out-of-order timestamps, topics that start late, end early or
    recorded nothing, and message-size anomalies. Times in the table are
    seconds from the bag's start. Use this before training to avoid
    feeding bad data into your model.

    Exits 1 when it found no bag or couldn't read one. The JSON has an
    entry for a bag it couldn't read too: a null score and an `error`.

    Examples:
      Single bag, formatted for the terminal:
          resurrector health experiment.mcap

      Whole directory, machine-readable JSON output:
          resurrector health ./bags --json report.json

      JSON on stdout (same as --format json):
          resurrector health experiment.mcap --json -
    """
    from resurrector.cli.formatters import print_health_report
    from resurrector.ingest.health_check import HealthConfig

    format = _one_of(format, ("rich", "json"), "--format")
    if output is not None and format == "rich":
        if json_output is None and output.suffix.lower() != ".json":
            ctx.fail(f"--output writes JSON. Name a .json file, or add --format json to write {output}.")
        format = "json"
    # --json DEST is --format json with DEST as the output ("-" = stdout), so
    # both spellings share one code path and write the same bytes.
    if json_output is not None:
        if output is not None:
            ctx.fail("Pass --json PATH or --format json --output PATH, not both.")
        format = "json"
    elif format == "json":
        json_output = output or Path("-")
        if is_stdout(json_output):
            route_stdout_to_stderr(ctx)

    is_folder = path.is_dir()
    unreadable: dict[str, str] = {}  # path -> why
    if is_folder:
        from resurrector.ingest.scanner import is_bag_path

        def skip(p: Path, e: OSError) -> None:
            _say_skipped(p, e)
            if is_bag_path(p):
                unreadable[str(p)] = f"Can't read {p}: {_os_reason(e)}"

        files, _ = _scan_path(path, on_skip=skip)
        paths = [f.path for f in files]
        if not paths and not unreadable:
            err_console.print(f"[red]No bags found in {rich_escape(str(path))}, so nothing was checked.[/red]")
    else:
        paths = [path]

    def into_bag(ns: int | None, bag_start_ns: int) -> float | None:
        return None if ns is None else round((ns - bag_start_ns) / 1e9, 9)

    names = short_names(paths)
    entries = {}
    config = HealthConfig(ignore_topics=ignore_topic or ())
    ignored: set[str] = set()
    for i, bag_path in enumerate(paths, 1):
        if format == "json":  # the reports themselves say it otherwise
            _say_which(i, len(paths), names[str(bag_path)])
        found, why = _try_bag(
            bag_path, use=lambda bf: (bf.health_report(config), bf.metadata.start_time_ns))
        if found is None:
            if not is_folder and format != "json":
                raise _stop(why)
            # One bad bag in a directory doesn't stop the others' reports.
            err_console.print(f"[red]{rich_escape(why)}[/red]")
            unreadable[str(bag_path)] = why
            continue
        report, bag_start_ns = found
        ignored.update(report.ignored_topics)
        if format == "rich":
            print_health_report(report, names[str(bag_path)])
            if report.ignored_topics:
                console.print(f"[dim]Ignored: {rich_escape(', '.join(report.ignored_topics))}[/dim]", highlight=False)
        entries[str(bag_path)] = {
            "score": report.score,
            "issues": [
                {
                    "check": i.check_name,
                    "severity": i.severity.value,
                    "message": i.message,
                    "topic": i.topic,
                    "start_time": i.start_time_sec,
                    # Seconds from the bag's start, as in health_check and what --start takes.
                    "start_sec": into_bag(i.start_time_ns, bag_start_ns),
                    "end_sec": into_bag(i.end_time_ns, bag_start_ns),
                }
                for i in report.issues
            ],
            "recommendations": report.recommendations,
            "topic_scores": {k: v.score for k, v in report.topic_scores.items()},
            **({"ignored_topics": report.ignored_topics} if report.ignored_topics else {}),
        }
    checked = len(entries)
    if checked:
        _say_not_ignored(ignore_topic, ignored)

    if format == "json":
        for bag, why in unreadable.items():
            entries[bag] = {"score": None, "error": why, "issues": [], "recommendations": [], "topic_scores": {}}
        # Not console.print: Rich wraps long lines (a long bag path key
        # broke the JSON when piped) and reads [brackets] as markup.
        emit_json(entries, json_output, "Report")
    if unreadable and is_folder:
        console.print(f"\n[red]Checked {checked} of {checked + len(unreadable)} bags. "
                      f"{len(unreadable)} couldn't be read.[/red]", highlight=False)
    elif checked > 1:
        console.print(f"\nChecked {checked} bags.", highlight=False)
    if unreadable or not checked:
        raise typer.Exit(1)


@app.command()
def qc(
    paths: Annotated[list[Path], typer.Argument(
        help="One or more bag files or directories. Directories are searched "
             "for bags as scan does. e.g. resurrector qc bag_a.mcap bag_b.mcap "
             "or resurrector qc /data/bags",
    )],
    json_output: Annotated[Optional[Path], json_option(
        "Write the QC report as JSON to this path (machine-readable, "
        "stable schema). Suitable for CI gating. e.g. --json qc.json.",
    )] = None,
    fail_on_error: Annotated[bool, typer.Option("--fail-on-error",
        help="Exit 1 if the report has any 'error'-severity issue. The CI "
             "gate. Finding no bag, or one it can't read, exits 1 with or "
             "without it. e.g. --fail-on-error",
    )] = False,
    anomalies: Annotated[bool, typer.Option("--anomalies",
        help="Also run relative cross-bag outlier detection and rank the "
             "fleet 'most suspicious first'. Needs 3 readable bags or more. "
             "e.g. --anomalies",
    )] = False,
    ignore_topic: _IgnoreTopic = None,
):
    """Bag-side data-quality checks for a single bag or a fleet of bags.

    Runs upstream QC before bags become training datasets:

    - **Per-bag**: health score (drops, gaps, rate drops, oversized
      messages) plus empty / very-short-bag detection.
    - **Cross-bag fleet**: schema drift (same topic with different
      message_type / .msg definition across bags), topic-set divergence
      (topic present in some bags but not others), recording-rate
      anomalies (>50% deviation from cross-bag median), coverage gaps
      and overlaps.

    Complementary to lerobot-doctor — that tool QCs converted LeRobot
    datasets; this one QCs the bags BEFORE conversion. Catches
    bag-collection problems (drift across recording sessions, missing
    sensors on one robot, etc.) that a single-dataset check wouldn't
    surface.

    Examples:
      Single bag, console output:
          resurrector qc experiment.mcap

      Whole campaign with JSON for CI:
          resurrector qc /data/campaign --json campaign_qc.json --fail-on-error
    """

    report = _run_qc(paths, detect_anomalies=anomalies, ignore_topics=ignore_topic or ())
    where = ", ".join(str(p) for p in paths)
    if json_output is not None:
        emit_json(report.to_dict(), json_output, "QC report")
    if not report.bags:
        # An artifact step that fetched nothing, or a wrong folder: a gate
        # that checked nothing must not pass.
        raise _stop(f"No bags found in {where}, so nothing was checked.")

    unread = [b for b in report.bags if any(i.code in ("bag_missing", "bag_unreadable") for i in b.issues)]
    checked = report.n_bags - len(unread)
    if checked:
        _say_not_ignored(ignore_topic, report.ignored_topics)
    names = short_names(b.bag_path for b in report.bags)
    if json_output is not None:
        _say_failed(_qc_failures(report.bags if fail_on_error else unread, names)
                    + ([f"all bags: {_qc_reason(i)}" for i in report.fleet_issues if i.severity == "error"]
                       if fail_on_error else []))
    else:
        _print_qc(report, names)
        if anomalies and checked >= 3 and not report.anomaly_ranking:
            console.print(f"[green]No anomalies across {checked} bags.[/green]", highlight=False)
        if not report.all_issues:
            console.print("[green]No issues found across the fleet.[/green]")
    if anomalies and checked < 3:
        err_console.print(f"[yellow]Anomaly detection needs 3 readable bags or more and found {checked}, "
                          f"so it didn't run.[/yellow]", highlight=False)
    if unread:
        raise _stop(f"Checked {checked} of {report.n_bags} bags. {len(unread)} couldn't be read.")
    if fail_on_error and report.n_errors > 0:
        raise typer.Exit(code=1)


def _qc_reason(issue) -> str:
    return f"{issue.code}: {issue.topic + ': ' if issue.topic else ''}{issue.message}"


def _qc_failures(bags: list, names: dict[str, str]) -> list[str]:
    """One line for each of ``bags`` that has errors: its first one and how many more."""
    lines = []
    for b in bags:
        if errors := [i for i in b.lines if i.severity == "error"]:
            more = f" (and {len(errors) - 1} more)" if len(errors) > 1 else ""
            lines.append(f"{names[b.bag_path]}: {_qc_reason(errors[0])}{more}")
    return lines


def _print_qc(report, names: dict[str, str]) -> None:
    """The QC report as text. ``names`` is what to call each bag (``short_names``)."""
    from resurrector.core.bag_text import length_text

    def line(issue, indent: str, bag: str = "", topics: str = "") -> None:
        color = {"error": "red", "warning": "yellow", "info": "cyan"}[issue.severity]
        about = " ".join(x for x in (f"[{topics or issue.topic}]" if topics or issue.topic else "", bag) if x)
        console.print(f"{indent}[{color}]{issue.severity.upper()}[/{color}] "
                      + rich_escape(f"[{issue.code}] {about + ' ' if about else ''}{issue.message}"),
                      soft_wrap=True)  # some hold a path, or a command to paste

    console.print(
        f"\n[bold]Bag-side QC: {report.n_bags} bag(s)[/bold]  "
        f"[red]{report.n_errors} error(s)[/red]  "
        f"[yellow]{report.n_warnings} warning(s)[/yellow]\n"
    )
    if report.ignored_topics:
        console.print(f"[dim]Ignored: {rich_escape(', '.join(report.ignored_topics))}[/dim]\n", highlight=False)
    table = Table(title="Per-bag")
    table.add_column("Bag")
    for column in ("Score", "Duration", "Messages", "Topics", "Issues"):
        table.add_column(column, justify="right", no_wrap=True)
    for b in report.bags:
        score_color = "green" if b.health_score >= 80 else ("yellow" if b.health_score >= 50 else "red")
        table.add_row(
            rich_escape(names[b.bag_path]),
            f"[{score_color}]{b.health_score}[/{score_color}]",
            length_text(b.duration_sec),
            f"{b.message_count:,}",
            str(b.n_topics),
            str(len(b.issues)),
        )
    console.print(table)

    # Only populated with --anomalies.
    if report.anomaly_ranking:
        console.print("\n[bold]Most suspicious bags[/bold] [dim](relative outliers)[/dim]")
        _print_first(10, report.anomaly_ranking, lambda r: (
            f"[yellow]{r['score']}×[/yellow] {rich_escape(names.get(r['bag_path'], r['name']))} "
            f"[dim]{rich_escape('; '.join(r['reasons'][:3]))}"
            f"{'...' if len(r['reasons']) > 3 else ''}[/dim]"), "--json lists them all", indent="  ")

    if report.fleet_issues:
        console.print("\n[bold]Cross-bag findings[/bold]")
        for issue in report.fleet_issues:
            line(issue, "  ", bag=f"{names.get(issue.bag, issue.bag)}:" if issue.bag else "")

    if any(b.issues for b in report.bags):
        console.print("\n[bold]Per-bag findings[/bold]")
    for b in report.bags:
        if not b.issues:
            continue
        console.print(f"\n  [dim]{rich_escape(names[b.bag_path])}[/dim]")
        # Topics that recorded nothing share a line: a robot stack has dozens.
        notes: dict[tuple[str, str], list] = {}
        for issue in b.lines:  # one per topic and check
            if issue.severity == "info" and issue.topic:
                notes.setdefault((issue.code, issue.message), []).append(issue)
            else:
                line(issue, "    ")
        for issues in notes.values():
            line(issues[0], "    ", topics=", ".join(i.topic for i in issues))
    if any(len(b.lines) < len(b.issues) for b in report.bags):
        console.print("\n  [dim]One line per topic and check. --json lists every issue.[/dim]")


@app.command(name="list")
def list_bags(
    after: Annotated[Optional[str], typer.Option(
        help="Show only bags that start on this date (UTC) or later. Takes "
             "2026-04-01, 2026-04 or 2026-04-01T12:00:00. e.g. --after 2026-04-01",
    )] = None,
    before: Annotated[Optional[str], typer.Option(
        help="Show only bags that start before this date (UTC), so "
             "2026-05-01 leaves May out. e.g. --before 2026-05-01",
    )] = None,
    has_topic: Annotated[Optional[str], typer.Option("--has-topic",
        help="Show only bags that contain this topic name (exact match). "
             "e.g. --has-topic /imu/data",
    )] = None,
    min_health: Annotated[Optional[int], typer.Option("--min-health", min=0, max=100,
        help="Show only bags with a health score >= this value (0-100). "
             "Useful for filtering down to clean training data. "
             "e.g. --min-health 80",
    )] = None,
    tag: Annotated[Optional[str], typer.Option("--tag",
        help="Show only bags with this tag: key:value, or key for any value. "
             "resurrector tag adds them. e.g. --tag task:pick_and_place",
    )] = None,
    limit: Annotated[Optional[int], typer.Option("--limit", "-n", min=0,
        help="Show at most this many, newest first; 0 shows all. Default 100. e.g. --limit 0",
    )] = None,
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db; RESURRECTOR_HOME or RESURRECTOR_DB_PATH moves it. e.g. --db /data/myindex.db",
    )] = None,
    json_output: Annotated[Optional[Path], json_option(
        "Write the list as JSON: per bag its path, duration, start, size, "
        "counts, health score and tags. e.g. --json bags.json",
    )] = None,
):
    """List bags in the index, optionally filtered by date, topic, health score or tag.

    Filters compose with AND — passing --after, --has-topic, and
    --min-health together returns bags matching all three. Shows the 100
    most recent matches and says how many there are; --limit 0 shows all.

    A bag whose file was moved or deleted shows **missing** instead of its
    score. `resurrector prune` drops those from the index. One whose file is
    not the one that was scanned shows **changed**: scan it again. One with
    a part that can't be read, or that can't be read at all, shows
    **damaged**, with the reason below the table.

    Examples:
      Everything in the index:
          resurrector list --limit 0

      Recent clean bags with IMU data:
          resurrector list --after 2026-01-01 --has-topic /imu/data \\
              --min-health 80

      Bags tagged task:pick_and_place:
          resurrector list --tag task:pick_and_place

      As JSON on stdout:
          resurrector list --has-topic /imu/data --json -
    """
    from resurrector.cli.formatters import print_bag_list
    from resurrector.ingest.indexer import has_changed, is_missing, named_filter
    from resurrector.ingest.scanner import missing_note, say_missing

    for option, name, value in (("--after", "after", after), ("--before", "before", before),
                                ("--has-topic", "topic", has_topic), ("--tag", "tag", tag)):
        try:
            if value is not None and value.strip():
                named_filter(f"{name}:{value}")
        except ValueError as e:
            raise typer.BadParameter(str(e), param_hint=option)
        if value is not None and not value.strip():
            raise typer.BadParameter("it's empty. A variable in the command may not be set.", param_hint=option)

    filters = {"after": after, "before": before, "has_topic": has_topic, "min_health": min_health, "tag_filter": tag}
    index = _open_index(db, reads=True)
    try:
        bags = index.list_bags(**filters, limit=(LIST_LIMIT if limit is None else limit) or None)
        total, indexed = index.count_bags(**filters), index.count()
    finally:
        index.close()
    for bag in bags:
        bag["missing"], bag["changed"] = is_missing(bag["path"]), has_changed(bag)
        bag["missing_part"] = None if bag["missing"] else missing_note(Path(bag["path"]))
        if bag["missing_part"]:
            say_missing(Path(bag["path"]), log=json_output is not None)  # the table has a line for each below
    if json_output is not None:
        emit_json(_list_payload(bags, total), json_output, "Bag list")
        return
    if not indexed:
        console.print("No bags found: the index is empty. Add some with "
                      + rich_escape(_command("scan", "FOLDER", db=db)), soft_wrap=True, highlight=False)
        return
    if not bags:
        console.print(f"No bag matches. The index holds {indexed}.", highlight=False)
        return
    print_bag_list(bags)
    if len(bags) < total:
        console.print(f"Showing {len(bags)} of {total} bags, newest first. --limit 0 shows all.", highlight=False)
    elif total < indexed:
        console.print(f"{total} of {indexed} bags match.", highlight=False)
    else:
        console.print(f"{total} bag{'' if total == 1 else 's'}.", highlight=False)
    names = short_names(b["path"] for b in bags)
    damaged = [b for b in bags if b.get("damage") and not b["changed"]]
    _print_first(LIST_DAMAGED, damaged, lambda b: (
        f"[yellow]Damaged: {rich_escape(names[b['path']])}: {rich_escape(b['damage'])}[/yellow]"),
        f"{_command('health', _holding(b['path'] for b in damaged))} names the damaged parts")
    incomplete: dict[tuple[Path, str], list[str]] = {}  # one line for all of a recording's files
    for b in bags:
        if b["missing_part"]:
            incomplete.setdefault((Path(b["path"]).parent, b["missing_part"]), []).append(names[b["path"]])
    _print_first(LIST_DAMAGED, [(some(of), note) for (_, note), of in incomplete.items()], lambda i: (
        f"[yellow]Incomplete: {rich_escape(i[0])}: {rich_escape(i[1])}[/yellow]"), "--json - names them all")
    if n := sum(b["missing"] for b in bags):
        console.print(f"[yellow]{n} missing: moved or deleted since the scan. To drop missing bags from the "
                      f"index: {rich_escape(_command('prune', db=db))}[/yellow]", highlight=False, soft_wrap=True)
    if changed := [b["path"] for b in bags if b["changed"]]:
        scan = _command("scan", _holding(changed), db=db)
        console.print(f"[yellow]{len(changed)} changed since the scan. To score again: "
                      f"{rich_escape(scan)}[/yellow]", highlight=False, soft_wrap=True)


LIST_LIMIT = 100  # rows `resurrector list` shows without --limit
LIST_DAMAGED = 5  # of them, how many it says the damaged part, or the missing file, of


def _list_payload(bags: list[dict], total: int) -> dict:
    """``list --json``: one entry per bag, keyed like find_bags entries.
    ``total`` is how many match, shown or not."""
    from datetime import datetime, timezone

    def utc(ns):
        return None if ns is None else datetime.fromtimestamp(ns / 1e9, tz=timezone.utc).isoformat()

    entries = [{
        "id": b["id"],
        "path": b["path"],
        "missing": b["missing"],
        "changed": b["changed"],
        "missing_part": b["missing_part"],
        "format": b.get("format"),
        "size_bytes": b.get("size_bytes"),
        # A bag without messages has no start; its summary says 0, which is 1970.
        "start_utc": utc(b.get("start_time_ns")) if b.get("message_count") else None,
        "start_ns": b.get("start_time_ns") if b.get("message_count") else None,
        "duration_sec": b.get("duration_sec"),
        "message_count": b.get("message_count"),
        "topic_count": len(b.get("topics", [])),
        "health_score": b.get("health_score"),
        "damage": b.get("damage"),
        "tags": [f"{t['key']}:{t['value']}" for t in b.get("tags", [])],
    } for b in bags]
    payload: dict = {"bags": entries, "count": len(entries), "total": total}
    if len(entries) < total:
        payload["truncated"] = True
        payload["hint"] = (f"Showing the {len(entries)} most recent of {total} matches. --limit 0 gives all; "
                           f"--after, --before, --has-topic, --min-health and --tag narrow them.")
    return payload


@app.command()
def prune(
    yes: Annotated[bool, typer.Option("--yes", "-y",
        help="Drop them without asking. Needed in a script. e.g. --yes",
    )] = False,
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db; RESURRECTOR_HOME or RESURRECTOR_DB_PATH moves it. e.g. --db /data/myindex.db",
    )] = None,
):
    """Drop bags whose file is gone from the index.

    Lists every indexed bag that was moved or deleted, with the tags, notes
    and image search data that go with it, then asks before dropping them.
    It never touches a bag file or a dataset.

    A bag on a drive that isn't connected looks missing too, so connect it
    first. For a bag you moved, run `resurrector scan` on its new folder
    instead: its tags, notes and place in datasets follow it there.

    Examples:
      resurrector prune

      resurrector prune --yes
    """
    index = _open_index(db)
    try:
        gone = index.missing_bags()
        if not gone:
            n = index.count()
            console.print("Nothing to drop: " + (f"all {n} indexed bags are where they were." if n
                                                 else "the index is empty."), highlight=False)
            return
        console.print(f"{len(gone)} of {index.count()} indexed bags are missing:", highlight=False)
        for bag in gone:
            loses = [f"{n} {what}{'' if n == 1 else 's'}" for n, what in (
                (bag["tags"], "tag"), (bag["notes"], "note"), (bag["embeddings"], "searchable frame")) if n]
            console.print(f"  {rich_escape(bag['path'])}" + (f"  (and its {', '.join(loses)})" if loses else ""),
                          soft_wrap=True, highlight=False)
        if not yes:
            if not sys.stdin.isatty():
                raise _stop("Dropped nothing. Add --yes to drop them without being asked.")
            console.print("A bag on a drive that isn't connected looks missing too.")
            if not typer.confirm("Drop them from the index?"):
                console.print("Dropped nothing.")
                raise typer.Exit(1)
        for bag in gone:
            index.remove_bag(bag["id"])
        console.print(f"[green]Dropped {len(gone)}. The index holds {index.count()}.[/green]", highlight=False)
    finally:
        index.close()


@app.command(epilog=(
    "Format support note: lerobot needs `[lerobot]` (Python 3.12+); zarr/rlds "
    "need `pip install 'rosbag-resurrector[all-exports]'`. rlds also needs "
    f"tensorflow, which the extra installs on {TENSORFLOW_WHERE}."
))
def export(
    ctx: typer.Context,
    path: Annotated[Optional[Path], typer.Argument(
        help="Path to a bag file (.mcap, .bag, or .db3). Not needed with --list-presets. "
             "e.g. resurrector export experiment.mcap --preset lerobot",
    )] = None,
    topics: Annotated[Optional[list[str]], typer.Option("--topics", "-t",
        help="Topics to export. Pass --topics multiple times for multi-topic "
             "exports. When omitted, every topic is exported (or, with --preset, "
             "the preset's topic filter applies). "
             "e.g. -t /imu/data -t /joint_states",
    )] = None,
    format: Annotated[Optional[str], typer.Option("--format", "-f",
        help="Output format. parquet (default), hdf5, csv, numpy "
             "(capped at 1 M rows per topic), zarr (needs [all-exports]), "
             "lerobot (needs [lerobot], Python 3.12+) / rlds (needs [all-exports], "
             f"whose tensorflow installs on {TENSORFLOW_WHERE}). "
             "Overrides the preset's format if --preset is set. "
             "e.g. -f hdf5",
    )] = None,
    output: Annotated[Path, typer.Option("--output", "-o",
        help="Output directory. Created if missing. Exporting the same bag "
             "into it again replaces what the earlier export wrote; another "
             "bag's export or your own files there stop it (lerobot needs a "
             "folder of its own). Without -o, when ./export holds another "
             "bag's export, a terminal gets `./export-<bag name>` instead. "
             "e.g. -o ./training_data",
    )] = Path("./export"),
    start: Annotated[Optional[str], typer.Option("--start",
        help="Export from this time on: seconds from the bag's start, or text "
             "such as '10s' or '1.5min'. e.g. --start 12.5",
    )] = None,
    end: Annotated[Optional[str], typer.Option("--end",
        help="Export up to this time, in the same form. e.g. --end 18s",
    )] = None,
    sync: Annotated[Optional[str], typer.Option("--sync",
        help="Sync method to time-align selected topics: 'nearest', "
             "'interpolate', 'sample_and_hold'. 'nearest' matches samples "
             "within 50 ms; the others have no limit. Overrides the preset's "
             "sync_method if --preset is set. Ignored for lerobot, which "
             "always resamples onto its fps grid. e.g. --sync nearest",
    )] = None,
    sync_tolerance_ms: Annotated[Optional[float], typer.Option("--sync-tolerance-ms", parser=_limit, metavar="MS",
        help="With --sync or a preset that syncs: the largest time difference that counts as a match, in "
             "milliseconds. Default: 50 for nearest, no limit for the others. "
             "e.g. --sync-tolerance-ms 20, or 'no limit'",
    )] = None,
    sync_anchor: Annotated[Optional[str], typer.Option("--sync-anchor",
        help="With --sync or a preset that syncs: the topic whose messages are the rows. Default: the one "
             "with the most messages. e.g. --sync-anchor /camera/rgb",
    )] = None,
    downsample: Annotated[Optional[float], typer.Option("--downsample",
        help="Resample to this rate in Hz before writing. Overrides the "
             "preset's downsample_hz if --preset is set. For lerobot this is "
             "the dataset fps, a whole number (default 30). "
             "e.g. --downsample 50",
    )] = None,
    preset: Annotated[Optional[str], typer.Option("--preset",
        help="Use a named export preset that bundles format + sync + "
             "downsample for common workflows. Available: lerobot, rlds, "
             "training-tabular, camera-only, multimodal. Run "
             "`resurrector export --list-presets` to see details. Any "
             "user-supplied flags override the preset's values. "
             "e.g. --preset lerobot",
    )] = None,
    list_presets_flag: Annotated[bool, typer.Option("--list-presets",
        help="List available export presets and their settings, then exit. "
             "e.g. --list-presets",
    )] = False,
    split: Annotated[Optional[list[str]], typer.Option("--split",
        help="Train/val/test split spec. Pass multiple times: "
             "--split train=0.8 --split val=0.1 --split test=0.1. "
             "Each split writes to its own subdirectory under -o. "
             "Ratios must sum to 1.0. "
             "e.g. --split train=0.8 --split val=0.1 --split test=0.1",
    )] = None,
    split_strategy: Annotated[str, typer.Option("--split-strategy",
        help="How to assign rows to splits when --split is set. "
             "'time' (default): chronological, best for time-series. "
             "'random': each row (each synced row with --sync) goes to a "
             "split at random, the same way every run; reads the bag once "
             "per split; not for lerobot or rlds. "
             "e.g. --split-strategy random",
    )] = "time",
    task: Annotated[Optional[str], typer.Option("--task",
        help="lerobot and rlds: what the robot was told to do, stored on every "
             "frame (lerobot defaults to the bag file name). "
             "e.g. --task 'pick up the red cube'",
    )] = None,
    action_topic: Annotated[Optional[list[str]], typer.Option("--action-topic",
        help="lerobot and rlds: topic whose fields are the `action` instead of "
             "the observation. Repeatable. e.g. --action-topic /cmd_vel",
    )] = None,
    allow_any_action: Annotated[bool, typer.Option("--allow-any-action",
        help="lerobot and rlds: take an --action-topic with data that an action has no "
             "place for (a camera, a point cloud, a trajectory, a CAN frame, only text in "
             "lerobot) instead of stopping. The action is then what else is in the message, "
             "such as a picture's height and width, or isn't there. e.g. --allow-any-action",
    )] = False,
    overwrite: Annotated[bool, typer.Option("--overwrite",
        help="Replace what is in the way in the output directory (another "
             "bag's export, files of your own with the same names or that you "
             "changed, an export of this bag with other settings that this one "
             "would replace only in part) instead of stopping. Your files "
             "under other names stay. e.g. --overwrite",
    )] = False,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders",
        help=DECODERS_HELP,
    )] = None,
    skip_undecodable: Annotated[bool, typer.Option("--skip-undecodable",
        help=SKIP_HELP,
    )] = False,
    json_output: Annotated[Optional[Path], json_option(
        "Write a summary of the finished export as JSON: the folder, the files "
        "written (first 50) and their sizes, the topics left out. With "
        "--list-presets, the presets. e.g. --json export.json",
    )] = None,
):
    """Export bag data to ML-ready formats — Parquet, HDF5, CSV, NumPy, Zarr, LeRobot, RLDS.

    Exports to Parquet, HDF5, CSV, Zarr, and RLDS are memory-bounded by
    chunk size, not topic size — open a 100 GB bag without OOMing. With
    --sync (and the rlds / training-tabular / multimodal presets) the
    synced table is written a chunk at a time too; topics under 1 M
    messages are loaded by the eager sync engine first. NumPy `.npz`
    materializes the full topic and refuses topics over 1 M messages.
    LeRobot streams its input but holds one episode's frame grid
    (duration x fps x numeric fields) in memory, because LeRobot's own
    writer buffers an episode before saving it; camera frames go to disk.
    RLDS writes a folder `tfds.builder_from_directory` opens, the bag as one
    episode; an episode over 2 GB is refused.

    The files appear in --output once all of them are written, so an export
    that fails or is stopped leaves nothing half-done there.

    **Presets** (--preset NAME) bundle format/sync/downsample for common
    workflows. User-supplied flags always override preset values, so a
    preset is a baseline, not a constraint.

    Examples:
      Manual config:
          resurrector export bag.mcap -t /imu/data -t /joint_states \\
              --sync nearest --downsample 50 --format hdf5 -o ./training

      One-line LeRobot v3 dataset (30 fps causal grid, cameras as video):
          resurrector export bag.mcap --preset lerobot -o ./lerobot_data

      Preset with override (LeRobot defaults but at 60 Hz):
          resurrector export bag.mcap --preset lerobot --downsample 60 \\
              -o ./lerobot_60hz
    """
    from resurrector.core.export import PRESETS

    # --list-presets short-circuits to a table dump and exits
    if list_presets_flag and json_output is not None:
        from dataclasses import asdict

        emit_json({"presets": [asdict(p) for p in PRESETS.values()]}, json_output, "Presets")
        raise typer.Exit()
    if list_presets_flag:
        t = Table(title="Export presets", show_header=True, header_style="bold")
        t.add_column("Name", style="cyan", no_wrap=True)
        t.add_column("Format")
        t.add_column("Sync")
        t.add_column("Hz")
        t.add_column("Topics")
        t.add_column("Description", style="dim")
        for p in PRESETS.values():
            t.add_row(
                p.name,
                p.format,
                "fps grid" if p.format == "lerobot" else (f"{p.sync_method}" if p.sync else "—"),
                f"{p.downsample_hz:.0f}" if p.downsample_hz else "native",
                p.topic_filter or "all",
                p.description,
            )
        console.print(t)
        if any(p.extras_required for p in PRESETS.values()):
            from resurrector.core.invocation import extra_install_command
            from resurrector.core.lerobot_export import LEROBOT_MIN_PYTHON, missing_lerobot_error

            # The commands for this install, by full path: soft_wrap keeps
            # each on one line so it pastes whole.
            console.print(
                "\n[dim]Extras required for some presets:\n"
                f"  lerobot (Python {'%d.%d' % LEROBOT_MIN_PYTHON}+): "
                f"{rich_escape(missing_lerobot_error().install_command)}\n"
                f"  multimodal and rlds: {rich_escape(extra_install_command('all-exports'))}\n"
                f"rlds needs tensorflow, which the extra installs on {TENSORFLOW_WHERE}; "
                f"{rich_escape(_command('doctor'))} checks this machine.[/dim]",
                soft_wrap=True,
            )
        raise typer.Exit()

    if path is None:
        ctx.fail("Missing argument 'PATH'. e.g. resurrector export run.mcap --preset lerobot")

    from resurrector.cli import undecodable
    from resurrector.agent import budget
    from resurrector.agent.tools import NOTE_CAP, _CoreWarnings, _count_failures as count_decode_failures
    from resurrector.core.exceptions import EarlierExportError, ResurrectorError, UndecodableTopicError
    from resurrector.core.output_folder import separate_summary

    warned = ctx.with_resource(_CoreWarnings(show=True))  # from the first look at the bag on, for --json
    bf = _open_bag(path)
    if start is not None or end is not None:
        from resurrector.core.export import check_times

        try:
            check_times(start, end, bf.duration_sec)
            bf = bf.time_slice(start, end)
        except ValueError as e:
            err_console.print(f"[red]--start/--end: {rich_escape(str(e))}[/red]")
            raise typer.Exit(2)
    undecodable.load_paths(decoders)
    # `sync` arg in CLI is the method string (or None); BagFrame.export
    # takes a bool sync + str sync_method separately. Resolve here.
    do_sync = True if sync is not None else None  # let the preset decide
    sync_method = sync if sync is not None else None

    # Parse --split entries (each like "train=0.8") into a dict
    split_dict: dict[str, float] | None = None
    if split:
        split_dict = {}
        for item in split:
            if "=" not in item:
                err_console.print(
                    f"[red]Invalid --split entry {rich_escape(repr(item))}; expected NAME=RATIO "
                    f"(e.g. train=0.8)[/red]"
                )
                raise typer.Exit(2)
            k, _, v = item.partition("=")
            if k.strip() in split_dict:
                err_console.print(f"[red]--split {rich_escape(k.strip())} is given twice; give each split once[/red]")
                raise typer.Exit(2)
            try:
                split_dict[k.strip()] = float(v.strip())
            except ValueError:
                err_console.print(f"[red]--split {rich_escape(repr(item))}: the ratio must be a number. Pass --split "
                                  f"once for each split: --split train=0.8 --split val=0.2[/red]", soft_wrap=True)
                raise typer.Exit(2)

    # Errors go to stderr, unwrapped: an ExportError has one failed column
    # per line, which hard wrapping at 80 columns would break up.
    # An undecodable topic is raised before anything is written, so asking
    # and then exporting again is safe.
    skip, left_out, failures = False, [], {}

    def write(folder: Path) -> Path:
        nonlocal skip, left_out, failures
        try:
            while True:
                try:
                    with undecodable.own_note(), count_decode_failures() as failures:
                        return bf.export(
                            topics=topics,
                            format=format,
                            output=str(folder),
                            sync=do_sync,
                            sync_method=sync_method,
                            sync_tolerance_ms=sync_tolerance_ms,
                            sync_anchor=sync_anchor,
                            downsample_hz=downsample,
                            preset=preset,
                            split=split_dict,
                            split_strategy=split_strategy,
                            task=task,
                            action_topics=action_topic,
                            allow_any_action=allow_any_action,
                            skip_undecodable=skip,
                            overwrite=overwrite,
                        )
                except UndecodableTopicError as e:
                    if e.anchor:
                        undecodable.ask(e.topics, other_anchor="Choose another one with --sync-anchor.")
                        continue
                    if skip:
                        err_console.print(
                            "[red]Export failed: none of the selected topics can be decoded, "
                            "so there is nothing to export.[/red]"
                        )
                        raise typer.Exit(1)
                    if skip_undecodable or undecodable.ask(e.topics) == undecodable.SKIP:
                        skip, left_out = True, e.topics
        except ImportError as e:
            err_console.print(f"[yellow]{rich_escape(str(e))}[/yellow]")
            raise typer.Exit(1)
        except EarlierExportError:
            raise
        except (ValueError, FileExistsError, NotImplementedError, ResurrectorError) as e:
            _export_failed(e)

    try:
        with separate_summary(None if is_stdout(json_output) else json_output, bf.path):
            result_path = exporting(ctx, output, bf.path, write)
    except EarlierExportError as e:
        _export_failed(e)

    if left_out:
        undecodable.left_out_note(left_out)  # stderr with --json -
    if json_output is not None:
        summary = _export_payload(bf, Path(result_path), preset, split_dict, left_out, failures)
        budget.put_list(summary, "notes", warned.notes(summary), NOTE_CAP, "The rest are on stderr.")
        emit_json(summary, json_output, "Export summary")
        return
    _say_exported(Path(result_path))
    if preset:
        console.print(f"[dim]Used preset: {rich_escape(preset)}[/dim]")
    if split_dict:
        names = ", ".join(split_dict.keys())
        console.print(f"[dim]Split ({split_strategy}): {rich_escape(names)}[/dim]")


def _say_exported(output: Path) -> None:
    from resurrector.core.export import sync_text
    from resurrector.core.output_folder import files_beside, read_listing

    listing = read_listing(output)
    instead = ", in place of the earlier export there" if listing.get("replaced") else ""
    beside = f" Beside it, from earlier exports: {rich_escape(some(there))}." if (there := files_beside(listing)) else ""
    console.print(f"[green]Exported to {rich_escape(str(output))}[/green]{instead}{'.' if beside else ''}{beside}",
                  soft_wrap=True)
    if used := listing.get("sync"):
        console.print(f"[dim]Synced: {rich_escape(sync_text(used))}.[/dim]", soft_wrap=True)


def _export_failed(e: Exception) -> None:
    """An export's own error as one line, exit 1. An ``OSError`` from the
    system (a file where the folder should be) is left to :func:`writing`."""
    if isinstance(e, OSError) and e.errno is not None:
        raise e
    err_console.print(f"[red]Export failed: {rich_escape(str(e))}[/red]")
    raise typer.Exit(1)


def _export_payload(bf, result: Path, preset: Optional[str], split: Optional[dict], left_out: list,
                    failures: dict) -> dict:
    """``export --json``: keyed like the export agent tool's result (bag,
    format, path, files with the topic each holds, files_total, bytes), plus
    the preset, the split, the topics left out (undecodable, or no messages
    to write), the fields the format can't hold and the messages that failed
    to decode. The command adds ``notes``, the warnings none of these say. ``files`` and ``bytes`` count what this run wrote. It
    ``replaced`` an earlier export there, or left files of one ``beside`` it."""
    from resurrector.agent import budget
    from resurrector.agent.tools import EXPORT_FILE_CAP, TOPIC_CAP, _note_failures as note_failures
    from resurrector.core.export import listed_files, listed_prefixes
    from resurrector.core.output_folder import files_beside, read_listing

    listing = read_listing(result)
    files = listed_files(listing)
    whole = "The folder at path holds them all."
    fields = [{"topic": t, "fields": list(names)} for t, names in listing["fields_left_out"].items()]
    skipped = [{"topic": t.topic, "message_type": t.message_type, "reason": t.reason} for t in left_out]
    skipped += [{"topic": s["topic"], "message_type": bf[s["topic"]].message_type, **s}
                for s in listing.get("skipped_topics", [])]
    out = {"bag": str(bf.path.resolve()), "format": listing["format"], "preset": preset, "path": str(result.resolve())}
    budget.put_list(out, "files", files, EXPORT_FILE_CAP, whole)
    out |= {"bytes": sum(f["bytes"] for f in files), "split": split, "replaced": listing.get("replaced", False)}
    budget.put_list(out, "beside", files_beside(listing), EXPORT_FILE_CAP, whole)
    if used := listing.get("sync"):
        out["sync"] = used
    if prefixes := listed_prefixes(listing):
        out["column_prefixes"] = prefixes
    fewer = "Export fewer topics at a time to see the rest."
    budget.put_list(out, "skipped_topics", skipped, TOPIC_CAP, fewer)
    budget.put_list(out, "fields_left_out", fields, TOPIC_CAP, fewer)
    note_failures(out, failures)
    return out


@app.command()
def publish(
    dataset_dir: Annotated[Path, typer.Argument(
        help="A materialized dataset directory (from `resurrector export` or "
             "`dataset export`). e.g. ./datasets/pick-place/1.0",
    )],
    repo_id: Annotated[str, typer.Option("--repo-id",
        help="Target HuggingFace dataset repo, `owner/name`. "
             "e.g. --repo-id myorg/pick-place-v1",
    )],
    private: Annotated[bool, typer.Option("--private",
        help="Create the HF repo as private. e.g. --private",
    )] = False,
    license_id: Annotated[Optional[str], typer.Option("--license",
        help="License id for the dataset card. Defaults to the one in the "
             "dataset's metadata; with neither, the card says none was given. "
             "e.g. --license cc-by-4.0",
    )] = None,
    qc: Annotated[bool, typer.Option("--qc/--no-qc",
        help="Run bag-side QC on the source bags first and embed a quality "
             "grade in the dataset card. On by default when source bags are "
             "resolvable. e.g. --no-qc to skip",
    )] = True,
    dry_run: Annotated[bool, typer.Option("--dry-run",
        help="Build + write the dataset card locally and list the files that "
             "would go up, but skip the upload. e.g. --dry-run",
    )] = False,
    token: Annotated[Optional[str], typer.Option("--token",
        help="HuggingFace token. Falls back to a cached login or HF_TOKEN. "
             "e.g. --token hf_xxx",
    )] = None,
):
    """Publish a dataset directory to the HuggingFace Hub with an auto card.

    Builds a HuggingFace dataset card (README with YAML frontmatter) from the
    directory's manifest + config, optionally embeds a `resurrector qc`
    quality grade, writes it into the directory, and uploads the folder.
    Reports and settings in the folder go up with bag names in place of
    their local paths; the files on your disk stay as they are.
    Publishing to the same repo again removes the files an earlier publish
    put there that this dataset doesn't have, and no others.

    The published page documents the sensor inventory, topic list, and data
    quality so consumers can judge the dataset before training — and credits
    rosbag-resurrector.

    Needs the publish extra:  `pip install 'rosbag-resurrector[publish]'`

    Examples:
      Preview the card without uploading:
          resurrector publish ./datasets/pick-place/1.0 \\
              --repo-id me/pick-place --dry-run

      Publish for real:
          resurrector publish ./datasets/pick-place/1.0 --repo-id me/pick-place
    """
    from resurrector.core.exceptions import FolderInUseError, InvalidRepoIdError, NotADatasetError, PublishError
    from resurrector.core.publish import (
        bags_to_grade,
        check_dataset_dir,
        check_repo_id,
        publish_dataset,
        put_right,
    )

    if not dataset_dir.is_dir():
        raise _stop(f"Not a directory: {dataset_dir}")
    try:
        check_repo_id(repo_id)
    except InvalidRepoIdError as e:
        err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(2)
    try:
        put_right(dataset_dir)
        check_dataset_dir(dataset_dir)
    except OSError as e:
        err_console.print(f"[red]Can't publish {rich_escape(str(dataset_dir))} yet: {rich_escape(_os_reason(e))}.[/red]"
                          if isinstance(e, FolderInUseError) else
                          f"[red]An export into {rich_escape(str(dataset_dir))} was cut off, and "
                          f"{rich_escape(str(e.filename))} can't be put back: {rich_escape(_os_reason(e))}.[/red]")
        raise typer.Exit(1)
    except NotADatasetError as e:
        err_console.print(f"[red]{rich_escape(str(e))}[/red]", soft_wrap=True)
        raise typer.Exit(1)

    # Optional QC pass over the source bags, if the config records them.
    qc_summary = None
    if qc:
        bag_paths, not_graded = bags_to_grade(dataset_dir)
        if bag_paths:
            report = _run_qc(bag_paths)
            names = short_names(b.bag_path for b in report.bags)
            qc_summary = report.to_dict()
            console.print(
                f"[dim]QC: {report.n_errors} error(s), "
                f"{report.n_warnings} warning(s) across {report.n_bags} bag(s)[/dim]"
            )
            issues = sorted((i for i in report.all_issues if i.severity in ("error", "warning")),
                            key=lambda i: i.severity)

            def said(issue) -> str:
                where = " ".join(filter(None, (issue.bag and names.get(issue.bag, issue.bag), issue.topic)))
                return f"[dim]{rich_escape(': '.join(filter(None, (issue.severity, where, issue.message))))}[/dim]"

            _print_first(5, issues, said, f"{_command('qc', _holding(bag_paths))} lists them all", indent="  ")
        else:
            console.print(f"[dim]No quality grade: {rich_escape(not_graded)}[/dim]", soft_wrap=True)

    try:
        result = publish_dataset(
            dataset_dir, repo_id, token=token, private=private,
            qc_summary=qc_summary, license=license_id, dry_run=dry_run,
        )
    except ImportError as e:
        console.print(f"[red]{rich_escape(str(e))}[/red]", soft_wrap=True)
        raise typer.Exit(1)
    except PublishError as e:
        err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(1)
    except KeyboardInterrupt:
        err_console.print(f"[yellow]Publish stopped. {rich_escape(repo_id)} may hold part of the upload; "
                          f"run the command again to finish it.[/yellow]")
        raise typer.Exit(130)
    except OSError as e:
        err_console.print(f"[red]Can't write the card to {rich_escape(str(dataset_dir))}: "
                          f"{rich_escape(_os_reason(e))}[/red]")
        raise typer.Exit(1)

    if not result.license:
        console.print("[yellow]No license given, and the dataset has none, so the card says so. "
                      "Set one with --license.[/yellow]")
    if result.dry_run:
        console.print(
            f"[yellow]Dry run[/yellow] — card written to {rich_escape(str(result.card_path))}. "
            f"{result.n_files} file(s) would upload to {rich_escape(result.url)}", soft_wrap=True
        )
        _print_first(20, result.files, lambda name: (
            f"[dim]{rich_escape(name)}"
            f"{'  (with names in place of local paths)' if name in result.without_paths else ''}[/dim]"), indent="  ")
    else:
        console.print(f"[green]Published {result.n_files} file(s) → {rich_escape(result.url)}[/green]", soft_wrap=True)
        if result.removed:
            console.print(f"Removed {len(result.removed)} file(s) an earlier publish put there and this dataset "
                          f"doesn't have: {some(result.removed)}", markup=False, soft_wrap=True)
        if result.left:
            err_console.print(f"[yellow]The repo also holds {len(result.left)} data file(s) this dataset doesn't "
                              f"have: {rich_escape(some(result.left))}. Publish didn't put them there, or can't "
                              f"tell, so it left them. If they are from an earlier version, delete them on the "
                              f"Hub.[/yellow]", soft_wrap=True)


@app.command()
def benchmark(
    bag: Annotated[Path, typer.Argument(
        help="Bag to benchmark. e.g. resurrector benchmark run_043.mcap",
    )],
    metrics: Annotated[Path, typer.Option("--metrics",
        help="JSON metric-spec file: a list of {name, direction, tolerance}. "
             "name is a metric id like 'rate:/imu/data' or 'health_score'; "
             "direction is lower_is_better, higher_is_better or stable (the "
             "default); tolerance is a fraction (default 0.1 = 10%). "
             "e.g. --metrics metrics.json",
    )],
    baseline: Annotated[Optional[Path], typer.Option("--baseline", callback=file_to_replace,
        help="JSON baseline file mapping metric name -> value. Regressions "
             "are measured against this. If it doesn't exist it is written "
             "from this bag, except with --fail-on-regression, which needs "
             "it. e.g. --baseline baseline.json",
    )] = None,
    update_baseline: Annotated[bool, typer.Option("--update-baseline",
        help="Write the current metric values to the --baseline path and exit "
             "(captures a new baseline). e.g. --update-baseline",
    )] = False,
    json_output: Annotated[Optional[Path], json_option(
        "Write the benchmark report as JSON. e.g. --json bench.json.",
    )] = None,
    fail_on_regression: Annotated[bool, typer.Option("--fail-on-regression",
        help="Exit 1 if any metric regressed past its tolerance. The CI "
             "gate. Exits 2 when there is no baseline to compare with. "
             "e.g. --fail-on-regression",
    )] = False,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders",
        help=DECODERS_HELP,
    )] = None,
):
    """Extract scalar metrics from a bag and gate on regressions vs a baseline.

    CI-for-robots: define metrics (recording rates, health, message counts,
    numeric column aggregates), commit a baseline, and fail a build when a
    change makes the robot measurably worse.

    Metric ids: `duration`, `message_count`, `health_score`,
    `rate:<topic>`, `count:<topic>`, `mean|min|max:<topic>:<column>`.
    A metrics.json that checks two of them:

        [{"name": "health_score", "direction": "higher_is_better"},
         {"name": "rate:/imu/data", "tolerance": 0.05}]

    A spec or baseline that can't be used, or a metric the baseline lacks
    under --fail-on-regression, is a one-line error and exit 2, so the gate
    never passes without comparing. A split recording with a file missing
    fails it, and no baseline is written from one: the metrics are those of
    the file that is there.

    Examples:
      Capture a baseline:
          resurrector benchmark good.mcap --metrics metrics.json \\
              --baseline baseline.json --update-baseline

      Gate a candidate in CI:
          resurrector benchmark candidate.mcap --metrics metrics.json \\
              --baseline baseline.json --fail-on-regression
    """
    from resurrector.core.benchmark import (
        UnknownMetricError, as_baseline, capture_baseline, check_whole, load_baseline, load_specs, run_benchmark,
    )
    from resurrector.core.exceptions import BenchmarkFileError, IncompleteBagError

    update = _command("benchmark", "GOOD.mcap", "--metrics", metrics,
                      "--baseline", baseline or "baseline.json", "--update-baseline")
    if update_baseline and baseline is None:
        raise _stop("--update-baseline needs --baseline FILE, the file to write.", 2)
    if update_baseline and fail_on_regression:
        raise _stop("Pass --update-baseline or --fail-on-regression, not both: "
                    "writing a baseline compares nothing.", 2)
    if fail_on_regression and baseline is None:
        raise _stop("--fail-on-regression needs --baseline FILE to compare with. Write one from a good bag: "
                    + update, 2)

    baseline_values = None
    try:
        specs = load_specs(metrics)
        if baseline is not None and not update_baseline and baseline.exists():
            baseline_values = load_baseline(baseline)
    except BenchmarkFileError as e:
        raise _stop(f"Can't use {e}", 2)
    except OSError as e:
        raise _stop(f"Can't read {e.filename}: {_os_reason(e)}", 2)
    if fail_on_regression:
        if baseline_values is None:
            raise _stop(f"Baseline not found: {baseline}. Write it from a good bag: {update}", 2)
        if absent := [spec.name for spec in specs if spec.name not in baseline_values]:
            raise _stop(f"{baseline} has no value for {', '.join(absent)}, so nothing would be compared. "
                        f"Write it again from a good bag: {update}", 2)
    # A baseline that isn't there yet is written from this bag, which is said below.
    write_baseline = baseline is not None and baseline_values is None
    if write_baseline:
        try:
            check_whole(bag)
        except IncompleteBagError as e:
            raise _stop(str(e))
    _open_bag(bag)

    from resurrector.cli import undecodable
    from resurrector.core.exceptions import UndecodableTopicError

    undecodable.load_paths(decoders)
    if write_baseline:
        check_writable("--baseline", baseline)
    while True:
        try:
            if update_baseline:
                values = capture_baseline(bag, specs)
            else:
                report = run_benchmark(bag, specs, baseline_values)
                values = as_baseline({c.name: c.current for c in report.checks}) if write_baseline else None
            break
        except UnknownMetricError as e:
            raise _stop(f"Metric error: {e}")
        except UndecodableTopicError as e:
            undecodable.ask(e.topics, can_skip=False)

    if write_baseline:
        with writing(baseline, "Baseline", option="--baseline"):
            write_whole(baseline, json.dumps(values, indent=2))
    if update_baseline:
        console.print(f"[green]Baseline ({len(values)} metrics) written to {rich_escape(str(baseline))}[/green]",
                      highlight=False, soft_wrap=True)
        if json_output:  # no report to write: the values just captured
            emit_json({"baseline": str(baseline), "metrics": values}, json_output, "Baseline")
        return

    if json_output:
        emit_json(report.to_dict(), json_output, "Benchmark report")
        if fail_on_regression:
            _say_failed([f"{bag.name}: {why}" for why in (*filter(None, [report.missing_part]),
                                                          *(_regression(c) for c in report.checks if c.regressed))])
    else:
        table = Table(title=f"Benchmark: {rich_escape(bag.name)}")
        table.add_column("Metric")
        for column in ("Current", "Baseline", "Δ%"):
            table.add_column(column, justify="right", no_wrap=True)
        table.add_column("Status", no_wrap=True)
        for c in report.checks:
            base_str = "—" if c.baseline is None else _number(c.baseline)
            pct_str = "—" if c.delta_pct is None else _benchmark_change(c)
            status = (
                "[red]REGRESSED[/red]" if c.regressed
                else ("[dim]no baseline[/dim]" if c.baseline is None else "[green]ok[/green]")
            )
            table.add_row(rich_escape(c.name), _number(c.current), base_str, pct_str, status)
        console.print(table)
        compared = sum(c.baseline is not None for c in report.checks)
        if report.regressed:
            console.print(f"\n[red]{report.n_regressions} metric(s) regressed.[/red]")
        elif compared:
            of = "" if compared == len(report.checks) else f" in the {compared} metric(s) that have a baseline"
            console.print(f"\n[green]No regressions{of}.[/green]", highlight=False)
        elif baseline is None:
            console.print("\nNothing was compared. Pass --baseline FILE to compare with an earlier bag.")
    if write_baseline:
        console.print(f"\nNothing was compared: {rich_escape(str(baseline))} didn't exist, so it was written "
                      f"from this bag. The next run compares with it.", highlight=False)

    if not json_output and report.missing_part:
        console.print(f"\n[red]{rich_escape(report.missing_part)} The metrics are those of this file alone.[/red]",
                      highlight=False)
    if fail_on_regression and not report.passed:
        raise typer.Exit(code=1)


def _benchmark_change(c) -> str:
    """Don't print a failure as exactly the allowed percentage."""
    pct = c.delta_pct * 100
    shown = f"{pct:+.1f}"
    if c.regressed and abs(float(shown)) <= c.tolerance * 100:
        return f"{'>' if c.delta > 0 else '<'}{(1 if c.delta > 0 else -1) * c.tolerance * 100:+g}%"
    return f"{shown}%"


def _regression(c) -> str:
    """A regressed metric in one line: ``rate:/imu/data is 35, was 100 (-65.0%, allowed 10%)``."""
    change = "" if c.delta_pct is None else f" ({_benchmark_change(c)}, allowed {c.tolerance * 100:g}%)"
    return f"{c.name} is {_number(c.current)}, was {_number(c.baseline)}{change}"


def _number(value: float) -> str:
    """A metric in the table: ``7,000`` and ``99.985``, not ``7e+03``."""
    if isinstance(value, int):  # past 2**53, where two that differ would look the same
        return f"{value:,}"
    if value == value // 1 and abs(value) < 1e15:
        return f"{value:,.0f}"
    return f"{value:,.1f}" if 1e5 <= abs(value) < 1e15 else f"{value:.6g}"


@app.command()
def diff(
    bag1: Annotated[Path, typer.Argument(
        help="First bag (the baseline / 'before'). e.g. baseline.mcap",
    )],
    bag2: Annotated[Path, typer.Argument(
        help="Second bag (the comparison / 'after'). e.g. experiment.mcap",
    )],
    json_output: Annotated[Optional[Path], json_option(
        "Write the structured diff as JSON to this path (stable schema, "
        "CI-friendly): topics added/removed, type/schema/rate/count "
        "changes, duration + message deltas, both rates of every topic. "
        "e.g. --json diff.json.",
    )] = None,
    fail_on_change: Annotated[bool, typer.Option("--fail-on-change",
        help="Exit non-zero if any change is detected: a topic added or "
             "removed, a type or schema change, a rate change of 10% or "
             "more, or any change in a "
             "topic's message count, so two healthy runs of different "
             "length fail it. A CI gate for fixed-length or replayed runs. "
             "e.g. --fail-on-change",
    )] = False,
):
    """Compare topic lists, message counts, rates, and durations across two bags.

    Useful for "did this run record what the previous run did?" sanity
    checks and for diagnosing setup drift between recordings (a topic
    silently dropped, a frequency change of 10% or more, a duration
    mismatch). It reads both bags to their end, about a second per GB, and
    fails for one with a damaged part, naming the seconds that are damaged,
    or a split recording with a file missing, naming the file.

    With **--json** you get a machine-readable structured diff (the same
    shape the dashboard's /api/diff endpoint returns); with
    **--fail-on-change** the command becomes a CI gate.

    To draw one topic of several bags in one chart, use the dashboard's
    Compare cell or its Compare runs page.

    Examples:
      Human-readable table:
          resurrector diff baseline.mcap experiment.mcap

      CI gate that the recording shape stays stable:
          resurrector diff baseline.mcap candidate.mcap --fail-on-change
    """
    from resurrector.cli.formatters import print_diff
    from resurrector.core.bag_diff import diff_bags, read_whole
    from resurrector.ingest.scanner import say_missing

    for b in (bag1, bag2):
        say_missing(b, log=False)  # the error names it
    opened = [_try_bag(b) for b in (bag1, bag2)]
    if not all(bf for bf, _ in opened):
        # Say what's wrong with both, also when one opens and isn't all there.
        whys = [why or _try_bag(b, lambda bf: read_whole([b]))[1] for b, (_, why) in zip((bag1, bag2), opened)]
        raise _stop("\n".join(dict.fromkeys(filter(None, whys))))
    meta1, meta2 = (bf.metadata for bf, _ in opened)
    result = diff_bags(bag1, bag2)
    if json_output is not None:
        emit_json(result.to_dict(), json_output, "Diff")
        if fail_on_change:
            _say_failed([f"{bag2.name}: {change}" for change in (
                *(f"{t} is new" for t in result.topics_added),
                *(f"{t} is missing" for t in result.topics_removed),
                *(f"{c.topic} {c.detail}" for c in result.topic_changes))])
    else:
        print_diff(meta1, meta2, result)
    if fail_on_change and result.has_changes:
        raise _stop(f"{result.n_changes} change(s) found, so --fail-on-change exits 1.")


# report --json lists at most this many active topics, health issues,
# probable-cause reasons and baseline-diff entries (each with its total); the
# report file has all of them. 30, as explain_window: a 240-topic, 480-issue
# bag prints about 16 KB (40 KB at 50, 186 KB for `health --json -`).
REPORT_JSON_CAP = 30


def _report_payload(bag: Path, out_path: Path, result, baseline: Path | None = None) -> dict:
    """``report --json``: the report's sections, minus the image. Lists are
    capped at :data:`REPORT_JSON_CAP` (topics most active first, issues
    errors first), each followed by ``<key>_total`` and, when cut, a
    ``<key>_hint``."""
    from resurrector.agent import budget
    from resurrector.core.invocation import command_line

    one_topic = (f"`{command_line('tool', 'health_check', '--bag', bag, '--topics', 'TOPIC')}` lists one "
                 "topic's issues; the report file has all of them.")
    hints = {
        "topics": "The report file lists every active topic; a narrower window lists fewer.",
        "health_issues": one_topic,
        "probable_cause_reasons": one_topic,
    }
    if baseline is not None:  # the report file caps these too
        diffed = f"`{command_line('diff', baseline, bag, '--json', 'diff.json')}` writes them all to a file."
        hints |= dict.fromkeys(("topics_added", "topics_removed", "topic_changes", "shared_topics"), diffed)

    def capped(d: dict, key: str) -> None:
        kept, meta = budget.cap_list(d.get(key) or [], REPORT_JSON_CAP, hint=hints.get(key, "The report file has the rest."))
        items = list(d.items())
        d.clear()
        for k, v in items:
            d[k] = kept if k == key else v
            if k == key:
                d[f"{key}_total"] = meta["total"]
                if meta.get("truncated"):
                    d[f"{key}_hint"] = meta["hint"]

    sections = {k: v for k, v in result.sections.items() if k not in ("bag_path", "thumbnail")}
    rank = {"error": 0, "warning": 1, "info": 2}
    sections["health_issues"] = sorted(sections.get("health_issues") or [],
                                       key=lambda i: rank.get(i.get("severity"), 3))
    for key in ("topics", "health_issues", "probable_cause_reasons"):
        capped(sections, key)
    certainty, cause = sections["probable_cause"], sections.pop("probable_cause_text")
    sections = {k2: v2 for k, v in sections.items() for k2, v2 in (
        [("probable_cause", cause), ("probable_cause_certainty", certainty)] if k == "probable_cause" else [(k, v)])}
    if isinstance(sections.get("diff"), dict):
        sections["diff"] = dict(sections["diff"])
        for key in ("topics_added", "topics_removed", "topic_changes", "shared_topics"):
            capped(sections["diff"], key)
    return {"bag": str(Path(bag).resolve()), "path": str(out_path.resolve()), "format": result.format,
            **sections,
            # The image itself is in the report file; here, whether there is one.
            "thumbnail": result.sections.get("thumbnail") is not None}


def _report_window(dur: float, start: float, end: Optional[float]) -> float:
    """``report``'s window end, after refusing the windows the explain_window
    tool refuses (same words): not finite, negative, starting after the bag
    ends, reversed, or holding no time inside the bag. Each is a one-line
    error and exit 1; before 0.10.0 they were clamped into a 0 s window and
    reported with a rate of 1e9 Hz."""
    import math

    end_sec = dur if end is None else end
    where = f"This bag runs from 0 to {sec_text(dur, 3)} s."
    if not (math.isfinite(start) and math.isfinite(end_sec)):
        problem = "start and end must be finite numbers of seconds."
    elif start < 0 or end_sec < 0:
        problem = "start and end are seconds from the bag's first message and can't be negative."
    elif start > dur:
        problem = f"start ({start} s) is after the bag ends ({sec_text(dur, 3)} s)."
        where = "Times are seconds from the bag's first message, not wall-clock time."
    elif end_sec < start:
        problem = f"end ({end_sec}) is before start ({start})."
    elif min(end_sec, dur) <= start:
        problem = f"The window {start}-{end_sec} s holds no time inside the bag."
    else:
        return end_sec
    err_console.print(f"[red]{rich_escape(problem)} {rich_escape(where)}[/red]")
    raise typer.Exit(1)


@app.command()
def report(
    ctx: typer.Context,
    bag: Annotated[Path, typer.Argument(
        help="Bag file to report on. e.g. experiment.mcap",
    )],
    start: Annotated[float, typer.Option("--start", "-s",
        help="Window start, seconds from bag start. e.g. --start 12.5")] = 0.0,
    end: Annotated[Optional[float], typer.Option("--end", "-e",
        help="Window end, seconds; a message at exactly this time isn't in it. "
             "Defaults to bag end, last message included. e.g. --end 18.0")] = None,
    output: Annotated[Optional[Path], typer.Option("--output", "-o", callback=file_to_write, readable=False,
        help="Write the report here. Extension picks the format (.html / .md). "
             "e.g. -o incident.html")] = None,
    overwrite: Annotated[bool, typer.Option("--overwrite",
        help="Replace the --output file if it exists. e.g. --overwrite")] = False,
    fmt: Annotated[Optional[str], typer.Option("--format",
        help="html or md, for an --output whose name doesn't say (default html). "
             "e.g. --format md")] = None,
    baseline: Annotated[Optional[Path], typer.Option("--baseline",
        help="A known-good bag to diff against. Adds a 'diff vs baseline' "
             "section. If either bag has a damaged part, the report says so "
             "instead, and the exit code is 1. e.g. --baseline good_run.mcap")] = None,
    use_llm: Annotated[bool, typer.Option("--llm",
        help="Have a Claude model write the summary (needs [copilot] + "
             "ANTHROPIC_API_KEY). Sends topic names and types, counts, rates, health issues and "
             "the bag's file name to Anthropic. If it can't, the summary is rule-based "
             "and a line says why.")] = False,
    json_output: Annotated[Optional[Path], json_option(
        "Also write the report's findings as JSON: the window, the probable "
        "cause, how sure it is and why, per-topic activity, health issues, the baseline diff "
        "and the report's path. e.g. --json incident.json",
    )] = None,
):
    """Generate a shareable incident report for a time window.

    Brush a bad window in the dashboard (or pick one from `qc --anomalies`),
    then produce a single self-contained HTML (or Markdown) report: the
    grounded evidence table, health findings, a per-topic activity chart, an
    optional camera thumbnail, an optional diff vs a known-good baseline, and
    the probable cause with how sure it is: known (a health error in the
    window), likely (a warning) or unknown (neither).

    The HTML is self-contained (inline CSS/SVG/base64) — drop it in a Slack
    thread, a GitHub issue, or an email and it just works.

    Examples:
      Whole-bag HTML report:
          resurrector report run.mcap -o incident.html

      A specific bad window, with a baseline diff:
          resurrector report run.mcap -s 1 -e 4 --baseline good.mcap \\
              -o incident.html

      Markdown for a GitHub issue:
          resurrector report run.mcap -s 1 -e 4 -o incident.md

      The findings as JSON on stdout (the report file is still written):
          resurrector report run.mcap -s 1 -e 4 -o incident.html --json -
    """
    from resurrector.cli.undecodable import own_note
    from resurrector.core.report import generate_incident_report, probable_cause
    from resurrector.ingest.scanner import recording_name

    bf = _open_bag(bag)
    if baseline is not None:
        _open_bag(baseline)
    fmt = fmt and _one_of(fmt, ("html", "md"), "--format")
    end_sec = _report_window(bf.metadata.duration_sec, start, end)

    ext = output.suffix.lower() if output is not None else ""
    named = {".html": "html", ".htm": "html", ".md": "md", ".markdown": "md"}.get(ext)
    if ext == ".pdf" or ext and named is None and fmt is None:
        err_console.print(f"[red]A report can't be a {rich_escape(ext)} file. Name it .html (which a browser "
                          f"can print to PDF) or .md.[/red]")
        raise typer.Exit(2)
    if named and fmt and named != fmt:
        err_console.print(f"[red]--format {fmt} doesn't fit {rich_escape(output.name)}. Give the file another "
                          f"name, or leave out --format.[/red]")
        raise typer.Exit(2)
    resolved_fmt = named or fmt or "html"
    if output is None:
        _say_unused(ctx, overwrite="--overwrite only applies with -o. Without it, the report gets a name that is free")
    else:
        keep_file(output, overwrite)
    # Without -o, a name that is free: not the last report's, nor --json's.
    names = (Path(f"{recording_name(Path(os.path.abspath(bag)))}_incident{n}.{resolved_fmt}") for n in ("", *(f"-{n}" for n in range(2, 10_000))))
    out_path = output or next(p for p in names if not p.exists() and not (json_output and same_file(p, json_output)))

    with writing(out_path, "Report"), own_note("copilot", "No AI summary"):
        result = generate_incident_report(
            bag, start, end_sec, output_path=out_path, fmt=resolved_fmt,
            baseline_bag=baseline, use_llm=use_llm,
        )
    cause_color = {"known": "red", "likely": "yellow", "unknown": "dim"}[result.probable_cause]
    console.print(
        f"[green]Report written to {rich_escape(str(out_path))}[/green]  "
        f"probable cause: {rich_escape(probable_cause(result.sections))} "
        f"(certainty: [{cause_color}]{result.probable_cause}[/{cause_color}])", soft_wrap=True
    )
    if note := result.sections["narrative_note"]:
        rule_based = "" if result.sections["narrative_source"] == "llm" else " The report has the rule-based summary."
        err_console.print(f"[yellow]{rich_escape(note)}{rule_based}[/yellow]")
    if json_output is not None:
        emit_json(_report_payload(bag, Path(out_path), result, baseline), json_output, "Report findings")
    if note := result.sections["diff_note"]:
        err_console.print(f"[red]{rich_escape(note)}[/red]", soft_wrap=True)
        raise typer.Exit(1)


# Bag Contracts — versioned 'what a good run looks like' spec, enforced in CI.
contract_app = App(help="Author + enforce bag contracts (CI-friendly).")
app.add_typer(contract_app, name="contract")


@contract_app.command("init")
def contract_init(
    bags: Annotated[list[Path], typer.Argument(
        help="One or more known-good bags (or directories). The contract is "
             "inferred from these. e.g. resurrector contract init good_*.mcap",
    )],
    output: Annotated[Path, typer.Option("--output", "-o", callback=file_to_write, readable=False,
        help="Where to write the contract: a .yaml or .json file. "
             "e.g. -o contract.yaml")] = Path("contract.yaml"),
    overwrite: Annotated[bool, typer.Option("--overwrite",
        help="Replace the contract file if it exists, edits included.")] = False,
    tolerance: Annotated[float, typer.Option("--rate-tolerance", min=0,
        help="Widen inferred rate ranges by this fraction, from 0 up to 1 "
             "(0.2 = ±20%). e.g. --rate-tolerance 0.1")] = 0.2,
):
    """Infer a contract from known-good bags.

    A topic is required if it recorded messages in every input bag (a
    channel declared with no messages isn't required); its rate range is
    the observed [min, max] widened by --rate-tolerance. Latched topics such
    as /tf_static, and topics with under 10 messages in one of the bags, get
    no rate range. Required TF frames are those present in every bag. Edit
    the output by hand, commit it, and enforce with
    `resurrector contract check` in CI.

    A bag it can't read in a folder is named and left out, and the exit
    code is then 1.

    Examples:
      resurrector contract init good_1.mcap good_2.mcap

      resurrector contract init ./good_bags -o contract.json --rate-tolerance 0.1
    """
    from resurrector.core.contract import infer_contract, save_contract
    from resurrector.core.qc import bag_files

    if not tolerance < 1:  # NaN too
        raise typer.BadParameter(f"{tolerance} isn't below 1. 0.2 allows 20% above and below the rates found.",
                                 param_hint="--rate-tolerance")
    keep_file(output, overwrite)
    resolved: list[Path] = []
    unread = 0
    for b in bags:
        if not b.is_dir():
            _open_bag(b)  # one named on the command line has to be there
            resolved.append(b)
            continue
        for found in bag_files([b]):
            _, why = _try_bag(found, use=lambda bf: bf._parser.read_through())
            if why:
                unread += 1
                err_console.print(f"[yellow]{rich_escape(why)}. Skipped it.[/yellow]")
            else:
                resolved.append(found)
    if not resolved:
        where = ", ".join(str(b) for b in bags)
        raise _stop(f"None of the {unread} bags in {where} can be read, so no contract was written." if unread
                    else f"No bags found in {where}, so no contract was written.")

    c = infer_contract(resolved, rate_tolerance=tolerance)
    if not c.topics and not c.tf_frames:
        err_console.print("[yellow]No topic recorded messages in every bag, so this contract requires "
                          "nothing; `contract check` refuses it until you add a topic.[/yellow]")
    with writing(output, "Contract"):
        save_contract(c, output)
    console.print(
        f"[green]Contract written to {rich_escape(str(output))}[/green] — "
        f"{len(c.topics)} topic(s), {len(c.tf_frames)} required TF frame(s), "
        f"inferred from {len(resolved)} bag(s).", soft_wrap=True
    )
    if unrated := [name for name, t in c.topics.items() if t.min_rate_hz is None]:
        console.print(f"No rate limit for {rich_escape(some(unrated))}: latched, or under "
                      f"10 messages in one of the bags.", highlight=False)
    for note in c.notes:
        err_console.print(f"[yellow]{rich_escape(note)}[/yellow]", highlight=False)
    if unread:
        raise _stop(f"{unread} of {unread + len(resolved)} bags couldn't be read, so the contract doesn't cover them.")


@contract_app.command("check")
def contract_check(
    bag: Annotated[Path, typer.Argument(help="Bag to validate. e.g. candidate.mcap")],
    contract_path: Annotated[Path, typer.Option("--contract", "-c",
        help="Contract file (.yaml / .json). e.g. -c contract.yaml")] = Path("contract.yaml"),
    json_output: Annotated[Optional[Path], json_option(
        "Write the result as JSON. e.g. --json result.json.")] = None,
    fail_on_violation: Annotated[bool, typer.Option("--fail-on-violation",
        help="Exit 1 if any violation is found. The CI gate. A bag that "
             "can't be read exits 1 with or without it.")] = False,
):
    """Validate a bag against a contract.

    Reports every violation (missing topic, a topic with no messages, wrong
    type, rate out of range or too few messages for a rate, missing TF
    frame, a split recording with a file missing). It reads the whole bag, about a second per GB, and one with a
    damaged part fails. With --fail-on-violation it's a CI gate: exit 1 on a violation.
    A contract that can't be used (missing, not valid JSON/YAML, an unknown
    key such as a misspelled rule, a rate that isn't a number) is a one-line
    error and exit 2, so a broken contract never passes as a clean bag.

    Example:
        resurrector contract check candidate.mcap -c contract.yaml \\
            --fail-on-violation
    """
    from resurrector.core.contract import load_contract, check_contract
    from resurrector.core.exceptions import ContractError

    if not contract_path.exists():
        raise _stop(f"Contract not found: {contract_path}. Pass its path with --contract, or write one from "
                    f"good bags: {_command('contract', 'init', 'GOOD.mcap', '-o', contract_path)}", 2)

    try:
        contract = load_contract(contract_path)
    except ContractError as e:
        raise _stop(str(e), 2)
    except OSError as e:  # a folder: exit 1 would read as a bag that broke the contract
        raise _stop(f"Can't read {e.filename}: {_os_reason(e)}", 2)
    result = check_contract(bag, contract)
    unread = any(v.code == "bag_unreadable" for v in result.violations)

    failed = unread or (fail_on_violation and not result.passed)
    if json_output is not None:
        emit_json(result.to_dict(), json_output, "Result")
        if failed:
            _say_failed([f"{bag.name}: {v.code}: {v.message}" for v in result.violations])
    elif unread:
        _open_bag(bag)  # says why, and exits 1
        raise _stop(result.violations[0].message)  # it opens, and a part of it doesn't read
    elif result.passed:
        console.print(f"[green]PASS[/green] {rich_escape(bag.name)} satisfies {rich_escape(contract_path.name)}")
    else:
        console.print(
            f"[red]FAIL[/red] {rich_escape(bag.name)}: {len(result.violations)} violation(s)"
        )
        for v in result.violations:
            topic_str = f" \\[{rich_escape(v.topic)}]" if v.topic else ""
            console.print(
                f"  [red]{rich_escape(v.code)}[/red]{topic_str} "
                f"{rich_escape(v.message)}"
            )

    if failed:
        raise typer.Exit(code=1)


@app.command()
def tag(
    path: Annotated[Path, typer.Argument(
        help="Path to an indexed bag file. "
             "e.g. resurrector tag experiment.mcap --add task:pick_and_place",
    )],
    add: Annotated[Optional[list[str]], typer.Option("--add",
        help="Tag to add, in `key:value` form. Pass --add multiple times to "
             "add several tags at once. Tags are stored in the index, not in "
             "the bag. e.g. --add task:pick_and_place --add robot:digit",
    )] = None,
    remove: Annotated[Optional[list[str]], typer.Option("--remove",
        help="Tag to remove. Use `key` alone to remove every value for that "
             "key, or `key:value` to remove a specific entry. Pass --remove "
             "multiple times to remove several. "
             "e.g. --remove task  or  --remove task:pick_and_place",
    )] = None,
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db; RESURRECTOR_HOME or RESURRECTOR_DB_PATH moves it. e.g. --db /data/myindex.db",
    )] = None,
):
    """Add or remove tags on an indexed bag for later filtering / organization.

    Tags are key:value pairs. `resurrector list --tag KEY:VALUE` finds the
    bags that have one, and so does `search("tag:task:grasp")` in Python.
    Without --add or --remove, just shows the bag's current tags.

    The bag must already be in the index (`resurrector scan` first).

    Examples:
      resurrector tag bag.mcap --add task:pick_and_place --add robot:digit

      Remove every task tag:
          resurrector tag bag.mcap --remove task

      Show the bag's tags:
          resurrector tag bag.mcap
    """
    for tag_str in add or []:
        key, _, value = tag_str.partition(":")
        if not key.strip() or not value.strip():
            raise typer.BadParameter(f"{tag_str!r} isn't key:value, e.g. task:pick_and_place.", param_hint="--add")
    for tag_str in remove or []:
        if not tag_str.partition(":")[0].strip():
            raise typer.BadParameter(f"{tag_str!r} has no key. Pass key or key:value.", param_hint="--remove")

    from resurrector.ingest.indexer import is_missing
    from resurrector.ingest.parser import resolve_bag_path
    from resurrector.ingest.scanner import say_missing

    try:
        # A ROS 2 recording folder is indexed as the .mcap file inside it.
        in_index = resolve_bag_path(path).resolve()
    except ValueError as e:  # a plain folder, or one split into several files, each a bag of its own
        raise _stop(str(e))
    index = _open_index(db)
    bag = index.get_bag_by_path(in_index)
    if bag is None:
        if is_missing(in_index):  # one that's in the index can be tagged after it moved
            index.close()
            raise _stop(f"Bag file not found: {path}")
        index.close()
        raise _stop(f"Bag not found in index. Run {_command('scan', path, db=db)} first.")
    say_missing(in_index)

    bag_id = bag["id"]
    # Before anything is written: a tag to remove that isn't there is a typo.
    tags = [f"{t['key']}:{t['value']}" for t in bag["tags"]] + (add or [])
    for tag_str in remove or []:
        key, _, value = tag_str.partition(":")
        if not any(t == tag_str if value else t.startswith(f"{key}:") for t in tags):
            index.close()
            has = f"It has {', '.join(tags)}." if tags else "It has no tags."
            raise _stop(f"No tag {tag_str} on {path.name}, so nothing was changed. {has}")

    for tag_str in add or []:
        key, _, value = tag_str.partition(":")
        index.add_tag(bag_id, key, value)
        console.print(f"[green]Added tag: {rich_escape(tag_str)}[/green]")
    for tag_str in remove or []:
        key, _, value = tag_str.partition(":")
        index.remove_tag(bag_id, key, value or None)
        console.print(f"[yellow]Removed tag: {rich_escape(tag_str)}[/yellow]")

    tags = index.get_bag(bag_id)["tags"]
    index.close()
    if tags:
        console.print("Current tags: " + rich_escape(", ".join(f"{t['key']}:{t['value']}" for t in tags)))
    else:
        console.print("[dim]No tags.[/dim]")


@app.command()
def quicklook(
    path: Annotated[Path, typer.Argument(
        help="Path to a bag file (.mcap, .bag, or .db3). "
             "e.g. resurrector quicklook experiment.mcap",
    )],
    json_output: Annotated[Optional[Path], json_option(
        "Write the overview as JSON: info's JSON plus each topic's group, the "
        "health issues (most severe first) and the top recommendations. A file "
        "has every topic and issue; - is cut to what an agent can read. "
        "e.g. --json quicklook.json",
    )] = None,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders",
        help=DECODERS_HELP,
    )] = None,
):
    """At-a-glance bag summary in the terminal: health, topics, sparklines, anomalies.

    Mid-weight inspection: heavier than `info`, lighter than `health`.
    Renders a single-screen overview with the bag's health badge,
    topic-grouped table with relative-message-count sparklines, and a
    short bullet list of any data-quality issues. Best for triaging a
    folder of bags one at a time.

    Examples:
      resurrector quicklook experiment.mcap

      resurrector quicklook experiment.mcap --json -
    """
    from resurrector.core.bag_text import length_text, rate_text
    from resurrector.core.topic_groups import classify_topics
    from rich.text import Text
    from resurrector.cli.formatters import format_size, health_badge, panel, topic_health_icon
    from resurrector.cli.undecodable import info_note, load_paths
    from resurrector.ingest.scanner import recording_size

    load_paths(decoders)
    bf = _open_bag(path)
    if json_output is not None:
        payload = _quicklook_payload(path, whole=not is_stdout(json_output))
        emit_json(payload, json_output, "Quicklook")
        if payload.get("health_error"):
            raise _stop(payload["health_error"])
        return
    meta = bf.metadata
    health, why = _health_if_it_reads(bf)
    groups = classify_topics(bf.topic_names)

    # Header panel
    badge = health_badge(health.score)
    console.print()
    header = Text()
    header.append(f"  {_title(path, bf)}\n", style="bold")
    header.append(f"  Health: ", style="dim")
    header.append_text(badge)
    header.append(
        f"  Duration: {length_text(meta.duration_sec)}  "
        f"Size: {format_size(recording_size(bf.path))}  "
        f"Topics: {len(meta.topics)}  "
        f"Messages: {meta.message_count:,}",
        style="dim",
    )
    console.print(panel(header, title="[bold blue]quicklook[/bold blue]"))

    # Topic table grouped. The names fold and the bar gives way before a
    # number or the health score does.
    longest = max((len(t) for t in bf.topic_names), default=0)
    bar_width = min(15, console.width - 52 - min(longest, 30))
    table = Table(show_header=True, header_style="bold", show_lines=False, pad_edge=False)
    table.add_column("Group", style="dim")
    table.add_column("Topic", style="cyan")
    table.add_column("Hz", justify="right", no_wrap=True)
    table.add_column("Count", justify="right", no_wrap=True)
    if bar_width >= 5:
        table.add_column("Share", no_wrap=True)  # of the busiest topic's messages
    table.add_column("Health", justify="center", no_wrap=True)
    max_count = max((t.message_count for t in meta.topics), default=0) or 1
    for group in groups:
        for i, topic_name in enumerate(group.topics):
            topic = bf._find_topic(topic_name)
            freq = rate_text(topic.frequency_hz) if topic.frequency_hz else "?"
            th = health.topic_scores.get(topic_name)
            h = topic_health_icon(th, short=True)

            bars = []
            if bar_width >= 5:
                filled = bar_width * topic.message_count // max_count
                bars = [f"[cyan]{'█' * filled}{'░' * (bar_width - filled)}[/cyan]"]
            g_label = rich_escape(group.name) if i == 0 else ""
            table.add_row(g_label, rich_escape(topic_name), freq, f"{topic.message_count:,}", *bars, h)

    console.print(table)
    if meta.message_count == 0:
        console.print("[yellow]The bag has no messages.[/yellow]")
    info_note(bf.undecodable_topics(), judged=not why)

    # Highlight anomalies
    if health.issues:
        console.print()
        n_errors = len([i for i in health.issues if i.severity.value in ("error", "critical")])
        n_warns = len([i for i in health.issues if i.severity.value == "warning"])
        summary = []
        if n_errors:
            summary.append(f"[red]{n_errors} error(s)[/red]")
        if n_warns:
            summary.append(f"[yellow]{n_warns} warning(s)[/yellow]")
        n_notes = len(health.issues) - n_errors - n_warns
        if n_notes:
            summary.append(f"[dim]{n_notes} note(s)[/dim]")
        console.print(f"  Issues: {', '.join(summary)}")
        _print_first(3, health.recommendations, lambda rec: f"[dim]→ {rich_escape(rec)}[/dim]",
                     f"{_command('health', path)} lists them all", indent="  ")

    console.print()
    if why:
        raise _stop(why)


def _quicklook_payload(path: Path, whole: bool = False) -> dict:
    """``quicklook --json``: :func:`_info_payload` plus what the quicklook
    screen adds, each topic's group, the issues and the recommendations (three
    of them), held to the agent output budget like a tool result unless ``whole``."""
    from resurrector.core.invocation import command_line
    from resurrector.core.topic_groups import classify_topics

    payload, health = _info_payload(path, whole)
    group_of = {t: g.name for g in classify_topics([t["topic"] for t in payload["topics"]]) for t in g.topics}
    payload["topics"] = [{**t, "group": group_of.get(t["topic"])} for t in payload["topics"]]
    payload["issues"] = health["issues"]
    payload["issues_total"] = health["issues_total"]
    if health.get("issues_truncated"):
        # Bounded follow-ups only: `health --json -` prints every issue
        # (83 KB for 295 issues on a 650 MB bag), past what an agent reads.
        payload["issues_truncated"] = True
        payload["issues_hint"] = (
            f"`{command_line('tool', 'health_check', '--bag', path, '--topics', 'TOPIC')}` lists one "
            f"topic's issues; `{command_line('health', path, '--json', 'health.json')}` writes all "
            "of them to a file.")
    recommendations = health["recommendations"]
    payload["recommendations"] = recommendations if whole else recommendations[:3]
    total = health.get("recommendations_total", len(recommendations))
    if total > len(payload["recommendations"]):
        payload |= {"recommendations_total": total, "recommendations_truncated": True, "recommendations_hint":
                    f"`{command_line('tool', 'health_check', '--bag', path)}` lists them."}
    if whole:
        return payload
    # health_check's own trims (issues, recommendations) stay in the record,
    # or the merged result would say only the topics were cut.
    return _fit_printed(payload, earlier=(health.get("budget") or {}).get("trimmed"))


@app.command()
def watch(
    path: Annotated[Path, typer.Argument(
        help="Directory to monitor, subfolders included. "
             "e.g. resurrector watch ~/recordings",
    )],
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db; RESURRECTOR_HOME or RESURRECTOR_DB_PATH moves it. e.g. --db /data/myindex.db",
    )] = None,
    interval: Annotated[float, typer.Option("--interval", "-i",
        help="How often (in seconds) to poll for new files, from 0.1. Default 5.0. "
             "Lower for more responsive detection at the cost of more "
             "filesystem reads. e.g. --interval 2",
    )] = 5.0,
):
    """Watch a folder for newly-recorded bags and index each one as it appears.

    Long-running command: first indexes the bags already in the folder
    (skipping ones the index already holds unchanged), then checks the
    folder every --interval seconds. A new or changed bag is indexed once
    it looks the same on two checks in a row, so a bag still being
    recorded or copied in waits until it's done: its metadata and a health
    report go to the index. A bag that fails to index is tried again when
    it changes. A bag it can't read is named once and tried again on
    every check. Press Ctrl+C to stop.

    Example:
      resurrector watch ~/recordings --interval 2
    """
    import os
    import time


    from resurrector.core.exceptions import DamagedBagError, bag_problem
    from resurrector.ingest.indexer import BagIndex, index_holder
    from resurrector.ingest.indexer import index_bag as write_bag
    from resurrector.ingest.scanner import scan_path
    from resurrector.cli.formatters import health_badge

    if not 0.1 <= interval <= 86_400:  # NaN too. Without a pause, the checks use a whole core.
        raise typer.BadParameter(f"{interval:g} isn't between 0.1 and 86400 seconds.", param_hint="--interval")
    if not path.is_dir():
        raise _stop(f"Not a folder: {path}. resurrector watch takes the folder the bags are recorded to.")

    # Each unreadable bag or folder is named once, not on every check, and
    # forgotten once a check reads it, so a later failure is named again.
    unreadable: set[str] = set()
    failing: set[str] = set()  # this check's

    def skip(p: Path, e: OSError) -> None:
        key = os.path.realpath(p)
        failing.add(key)
        if key not in unreadable:
            unreadable.add(key)
            err_console.print(f"[yellow]Can't read {rich_escape(str(p))}: {rich_escape(_os_reason(e))}. "
                              f"Trying again every {interval}s.[/yellow]")

    # Open only while a bag is written: held for as long as watch runs, the
    # index would be closed to the dashboard and every other command.
    def open_index() -> BagIndex:
        return BagIndex(db, wait_sec=_INDEX_WRITE_WAIT_SEC)

    def index_bag(scanned) -> None:
        try:
            _, report = write_bag(open_index, scanned)
            if isinstance(report, DamagedBagError):
                console.print(f"  Indexed without a health score: [yellow]{rich_escape(report.what)}[/yellow]",
                              soft_wrap=True)
                return
            console.print(f"  Indexed: {len(report.topic_scores)} topics, health: ", end="")
            console.print(health_badge(report.score))
        except Exception as e:
            if who := index_holder(e):
                tried.pop(str(scanned.path), None)  # nothing wrong with the bag: the next check takes it up again
                err_console.print(f"  [yellow]Can't write to the index: {rich_escape(who)} has it open. "
                                  f"Trying again.[/yellow]")
                return
            if about_the_index(e):  # damaged, or on a full disk: reading the bags again won't help
                raise _stop(f"Stopped watching. Can't write to the index: {index_trouble(db, e)} "
                            "Then start this again: it picks up what it missed.")
            show_traceback(e)
            console.print(f"  [red]Error: {rich_escape(bag_problem(e))}[/red]", soft_wrap=True)

    def name_of(scanned) -> str:
        """The bag's path in the folder: two folders in it can each hold a run.mcap."""
        folder = Path(os.path.realpath(path))
        inside = scanned.path.is_relative_to(folder)  # a link in it can lead out
        return rich_escape(str(scanned.path.relative_to(folder) if inside else scanned.path))

    def signature(scanned) -> tuple:
        return scanned.fingerprint, scanned.mtime, scanned.size_bytes, scanned.ctime_ns

    existing, _ = _scan_path(path, on_skip=skip)
    index = _open_index(db, create=True)
    todo = index.to_read(existing)
    index.close()
    # What each bag looked like when it was last indexed or tried. A bag that
    # failed (cut off mid-write, still recording) is tried again once it changes.
    tried = {str(f.path): signature(f) for f in existing}
    # A new or changed bag waits here until a second check finds it unchanged,
    # so one still being written isn't tried on every check.
    settling: dict[str, tuple] = {}

    try:
        for i, scanned in enumerate(todo, 1):
            console.print(f"[cyan]Indexing existing bag {i} of {len(todo)}:[/cyan] {name_of(scanned)}")
            index_bag(scanned)

        console.print(f"[bold]Watching[/bold] {rich_escape(str(path))} (poll every {interval}s, {len(tried)} bag(s) in it)",
                      soft_wrap=True)
        console.print("[dim]Press Ctrl+C to stop[/dim]\n")

        while True:
            time.sleep(interval)
            failing.clear()
            try:
                current = scan_path(path, on_error=skip)
            except OSError as e:
                if not path.is_dir():
                    err_console.print(f"[red]Stopped watching: {rich_escape(str(path))} is gone.[/red]")
                    raise typer.Exit(1)
                # A bag still being copied in, or deleted mid-scan, fails
                # this poll only; the watch keeps going and tries again.
                what = rich_escape(str(e.filename or e))
                console.print(f"[yellow]Skipped this poll, can't read {what}: "
                              f"{rich_escape(_os_reason(e))}. Trying again in {interval}s.[/yellow]")
                continue
            unreadable.intersection_update(failing)
            for scanned in sorted(current, key=lambda s: str(s.path) in tried):  # new paths first, as in to_read
                key, sig = str(scanned.path), signature(scanned)
                if tried.get(key) == sig:
                    settling.pop(key, None)
                    continue
                if settling.get(key) != sig:
                    settling[key] = sig
                    continue
                del settling[key]
                if key in tried:
                    console.print(f"[cyan]Bag changed, indexing it again:[/cyan] {name_of(scanned)}")
                else:
                    console.print(f"[cyan]New bag detected:[/cyan] {name_of(scanned)}")
                tried[key] = sig
                index_bag(scanned)
    except KeyboardInterrupt:
        console.print("\n[dim]Stopped watching.[/dim]")


from resurrector.cli.agent import agent_app  # noqa: E402  (`resurrector agent install / uninstall / status`)
app.add_typer(agent_app, name="agent")


# --- Dataset commands ---

dataset_app = App(help="Manage reproducible datasets.")
app.add_typer(dataset_app, name="dataset")


@dataset_app.command("create")
def dataset_create(
    name: Annotated[str, typer.Argument(
        help="Unique dataset name. e.g. pick-place-experiments",
    )],
    description: Annotated[str, typer.Option("--desc", "-d",
        help="Free-text description, stored with the dataset. Shows up in "
             "`dataset list` and the auto-generated README on export. "
             "e.g. --desc \"Pick-and-place runs across April\"",
    )] = "",
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. e.g. --db /data/myindex.db",
    )] = None,
):
    """Create a new versioned dataset (an empty container — add versions next).

    A "dataset" here is a named collection of bag references plus
    sync/export config. Versions are added separately via `dataset
    add-version`. On export, the toolchain writes a SHA256 manifest +
    README.md alongside the data so the dataset is reproducible.

    Example:
      resurrector dataset create pick-place-experiments \\
          --desc "Pick-and-place runs across April"
    """
    from resurrector.core.dataset import DatasetExistsError, InvalidNameError
    mgr = _open_datasets(db, create=True)
    try:
        did = mgr.create(name, description)
    except InvalidNameError as e:
        err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(1)
    except DatasetExistsError as e:
        listing = _command("dataset", "list", db=db)
        err_console.print(
            f"[red]{rich_escape(str(e))}. Choose another name; "
            f"{rich_escape(listing)} shows the names in use.[/red]"
        )
        raise typer.Exit(1)
    finally:
        mgr.close()
    console.print(f"[green]Created dataset '{rich_escape(name)}' (id={did})[/green]")


@dataset_app.command("add-version")
def dataset_add_version(
    ctx: typer.Context,
    name: Annotated[str, typer.Argument(
        help="Dataset name (must already exist via `dataset create`). "
             "e.g. pick-place-experiments",
    )],
    version: Annotated[str, typer.Argument(
        help="Version string for this configuration. It names the export's "
             "folder. e.g. 1.0  or  2026-04-28",
    )],
    bags: Annotated[list[Path], typer.Option("--bag", "-b",
        help="Bag file path. Pass --bag multiple times for multi-bag datasets. "
             "e.g. -b session_001.mcap -b session_002.mcap",
    )],
    topics: Annotated[Optional[list[str]], typer.Option("--topic", "-t",
        help="Topic to include. Pass --topic multiple times for multi-topic. "
             "When omitted, every topic is included (lerobot exports image "
             "topics as camera video). "
             "e.g. -t /imu/data -t /joint_states",
    )] = None,
    format: Annotated[str, typer.Option("--format", "-f",
        help="Export format applied at materialization time. parquet (default), "
             "hdf5, csv, lerobot, rlds, etc. e.g. -f hdf5",
    )] = "parquet",
    sync_method: Annotated[Optional[str], typer.Option("--sync",
        help="Optional time-alignment method for the included topics: "
             "nearest (within 50 ms), interpolate, sample_and_hold. Ignored for lerobot "
             "(always resampled onto its fps grid). e.g. --sync nearest",
    )] = None,
    sync_tolerance_ms: Annotated[Optional[float], typer.Option("--sync-tolerance-ms", parser=_limit, metavar="MS",
        help="With --sync: the largest time difference that counts as a match, in "
             "milliseconds. Default: 50 for nearest, no limit for the others. "
             "e.g. --sync-tolerance-ms 20, or 'no limit'",
    )] = None,
    sync_anchor: Annotated[Optional[str], typer.Option("--sync-anchor",
        help="With --sync: the topic whose messages are the rows. Default: the one "
             "with the most messages. e.g. --sync-anchor /camera/rgb",
    )] = None,
    downsample: Annotated[Optional[float], typer.Option("--downsample",
        help="Resample to this Hz before export. For lerobot, the dataset "
             "fps, a whole number (default 30). e.g. --downsample 50",
    )] = None,
    task: Annotated[Optional[str], typer.Option("--task",
        help="What the robot was told to do: on the dataset's README and card, and "
             "with lerobot and rlds on every frame. e.g. --task 'pick up the red cube'",
    )] = None,
    action_topic: Annotated[Optional[list[str]], typer.Option("--action-topic",
        help="lerobot and rlds: topic whose fields are the `action` instead of "
             "the observation. Repeatable. e.g. --action-topic /cmd_vel",
    )] = None,
    allow_any_action: Annotated[bool, typer.Option("--allow-any-action",
        help="lerobot and rlds: take an --action-topic with data that an action has no "
             "place for (a camera, a point cloud, a trajectory, a CAN frame, only text in "
             "lerobot) instead of stopping. The action is then what else is in the message, "
             "such as a picture's height and width, or isn't there. e.g. --allow-any-action",
    )] = False,
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. e.g. --db /data/myindex.db",
    )] = None,
):
    """Pin a set of bags + sync/export config to a named version of a dataset.

    The dataset itself is just metadata; this command attaches concrete
    bags. Re-export the same version later and you get the same data: a bag
    whose size or first megabyte changed since is refused, and one that was
    only modified, or put there again, since gets a warning.

    Example:
      resurrector dataset add-version pick-place-experiments 1.0 \\
          -b session_001.mcap -b session_002.mcap \\
          -t /imu/data -t /joint_states \\
          --sync nearest --downsample 50 --format parquet
    """
    from resurrector.core.dataset import (
        BagRef,
        DatasetExistsError,
        DatasetMetadata,
        DatasetNotFoundError,
        SyncConfig,
    )
    mgr = _open_datasets(db)
    bag_refs = [BagRef(path=str(b.resolve())) for b in bags]
    sync_cfg = None if sync_method is None else SyncConfig(sync_method, sync_tolerance_ms, sync_anchor)
    if sync_cfg is None:
        _say_unused(ctx, sync_tolerance_ms="--sync-tolerance-ms only applies with --sync",
                    sync_anchor="--sync-anchor only applies with --sync")
    listing = _command("dataset", "list", db=db)
    try:
        vid = mgr.create_version(
            dataset_name=name,
            version=version,
            bag_refs=bag_refs,
            topics=topics,
            sync_config=sync_cfg,
            export_format=format,
            downsample_hz=downsample,
            metadata=DatasetMetadata(task=task) if task else None,
            action_topics=action_topic,
            allow_any_action=allow_any_action,
        )
    except DatasetNotFoundError as e:
        # "--" keeps a name with a leading dash from reading as an option.
        create = _command("dataset", "create", *(["--"] if name.startswith("-") else []), name, db=db)
        err_console.print(
            f"[red]{rich_escape(str(e))}. Run {rich_escape(listing)} to see your "
            f"datasets, or {rich_escape(create)} to make this one.[/red]"
        )
        raise typer.Exit(1)
    except DatasetExistsError as e:
        err_console.print(
            f"[red]{rich_escape(str(e))}. Choose another version string; "
            f"{rich_escape(listing)} shows each dataset's versions.[/red]"
        )
        raise typer.Exit(1)
    except (ValueError, NotImplementedError) as e:
        # A bag, topic, format, rate or name the export would fail on.
        err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(1)
    except OSError as e:  # a bag that can't be opened
        err_console.print(f"[red]Can't read {rich_escape(str(e.filename or 'the bag'))}: "
                          f"{rich_escape(_os_reason(e))}[/red]")
        raise typer.Exit(1)
    finally:
        mgr.close()
    console.print(f"[green]Added version '{rich_escape(version)}' (id={vid}) to dataset '{rich_escape(name)}'[/green]")
    if task and format not in ("lerobot", "rlds"):
        console.print(f"[dim]The task goes on its README and card: {rich_escape(format)} files have no place for it.[/dim]")


@dataset_app.command("export")
def dataset_export(
    name: Annotated[str, typer.Argument(
        help="Dataset name. e.g. pick-place-experiments",
    )],
    version: Annotated[str, typer.Argument(
        help="Version to export (must exist via `dataset add-version`). e.g. 1.0",
    )],
    output: Annotated[Path, typer.Option("--output", "-o",
        help="Output directory; the version writes into OUTPUT/NAME/VERSION/. "
             "e.g. -o ./datasets",
    )] = Path("./datasets"),
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. e.g. --db /data/myindex.db",
    )] = None,
    overwrite: Annotated[bool, typer.Option("--overwrite",
        help="Replace files in the version's folder that were changed since the "
             "last export or that no export wrote, and remove an earlier "
             "export's files this one doesn't write, instead of stopping. Your "
             "files under other names stay. e.g. --overwrite",
    )] = False,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders",
        help=DECODERS_HELP,
    )] = None,
    skip_undecodable: Annotated[bool, typer.Option("--skip-undecodable",
        help=SKIP_HELP,
    )] = False,
):
    """Materialize a dataset version to disk with auto-generated README + SHA256 manifest.

    Reads each bag listed in the version, applies the version's sync /
    downsample / format settings, and writes the result to --output. A
    `manifest.json` records SHA256 hashes of every data file so the
    export is verifiable.

    Example:
      resurrector dataset export pick-place-experiments 1.0 -o ./datasets
    """
    from resurrector.cli import undecodable
    from resurrector.core.dataset import UnreadableBagError, version_format_hint
    from resurrector.core.exceptions import ResurrectorError, UndecodableTopicError
    from resurrector.core.export import ExportError
    undecodable.load_paths(decoders)
    mgr = _open_datasets(db)
    add_version = _command("dataset", "add-version", db=db)
    skip = skip_undecodable

    try:
        with writing(output, "Export"):
            try:
                while True:
                    # Raised before any bag is written, so exporting again is safe.
                    try:
                        result = mgr.export_version(name, version, str(output), overwrite=overwrite,
                                                    skip_undecodable=skip, on_bag=_say_which)
                        break
                    except UndecodableTopicError as e:
                        if e.anchor:
                            undecodable.ask(e.topics, other_anchor=f"For another one, add a version ({add_version}).")
                            continue
                        if skip:  # nothing else is left to export
                            _export_failed(e)
                        skip = undecodable.ask(e.topics) == undecodable.SKIP
            except ExportError as e:
                err_console.print(f"[red]Export failed: {rich_escape(str(e))}[/red]")
                if e.suggested_formats:
                    # This command has no --format: the version pins it.
                    err_console.print(rich_escape(version_format_hint(name, e.suggested_formats)))
                raise typer.Exit(1)
            except UnreadableBagError as e:
                # A version's bags are fixed, so the way out is a version without it.
                err_console.print(
                    f"[red]Export failed: {rich_escape(str(e))}. Replace that bag, or add a "
                    f"version without it ({rich_escape(add_version)}).[/red]"
                )
                raise typer.Exit(1)
            except ImportError as e:
                err_console.print(f"[yellow]{rich_escape(str(e))}[/yellow]")
                raise typer.Exit(1)
            except FileNotFoundError as e:
                if e.errno is not None:
                    raise
                # A bag moved or deleted after the version was added.
                err_console.print(
                    f"[red]Export failed: {rich_escape(str(e))}. If the bag was moved, run "
                    f"`{rich_escape(_command('scan', db=db))}` on its new folder and the version follows it. If it is gone, add a "
                    f"version without it ({rich_escape(add_version)}).[/red]"
                )
                raise typer.Exit(1)
            except (ValueError, KeyError, FileExistsError, ResurrectorError) as e:
                # LeRobot's frame guards, an undecodable camera, an unknown
                # dataset, a folder in use: one line, as `resurrector export`
                # prints them.
                _export_failed(e)
    finally:
        mgr.close()
    _say_exported(Path(result))


@dataset_app.command("delete")
def dataset_delete(
    name: Annotated[str, typer.Argument(
        help="Dataset name. e.g. pick-place-experiments",
    )],
    version: Annotated[Optional[str], typer.Argument(
        help="Version to delete. Without it, the dataset and all its versions "
             "are deleted. e.g. 1.0",
    )] = None,
    yes: Annotated[bool, typer.Option("--yes", "-y",
        help="Delete without asking. e.g. --yes",
    )] = False,
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. e.g. --db /data/myindex.db",
    )] = None,
):
    """Delete a dataset version, or a dataset with all its versions, from the index.

    Bags and exported files stay on disk. Asks first unless --yes is given.

    Examples:
      resurrector dataset delete pick-place-experiments 1.0

      resurrector dataset delete pick-place-experiments --yes
    """
    mgr = _open_datasets(db)
    try:
        ds = mgr.get_dataset(name)
        versions = [v["version"] for v in ds["versions"]] if ds else []
        if ds is None or version is not None and version not in versions:
            what = f"Dataset {name!r}" if ds is None else f"Version {version!r} of {name!r}"
            err_console.print(f"[red]{rich_escape(what)} doesn't exist. "
                              f"{rich_escape(_command('dataset', 'list', db=db))} shows what does.[/red]")
            raise typer.Exit(1)
        n = len(versions)
        what = (f"version {version!r} of dataset {name!r}" if version is not None
                else f"dataset {name!r} and its {n} version{'' if n == 1 else 's'}")
        if not yes:
            if not sys.stdin.isatty():
                err_console.print(f"[red]This deletes {rich_escape(what)}. Pass --yes to do it.[/red]")
                raise typer.Exit(1)
            if not typer.confirm(f"Delete {what}? Exported files stay on disk."):
                raise typer.Exit(1)
        if version is None:
            mgr.delete_dataset(name)
        else:
            mgr.delete_version(name, version)
    finally:
        mgr.close()
    console.print(f"[green]Deleted {rich_escape(what)}.[/green]")


def _utc(value):
    """A DuckDB ``TIMESTAMP DEFAULT current_timestamp`` as ISO 8601 UTC.

    DuckDB stores that default as naive local time, so ``astimezone``
    (which reads a naive time as local) gives the right instant."""
    from datetime import datetime, timezone

    return value.astimezone(timezone.utc).isoformat() if isinstance(value, datetime) else value


def _version_text(v: dict) -> str:
    """``v1``, or ``v1 (2 of 5 bags missing)`` for one that can't be exported as it is, and why."""
    total = len(set(v["bags"]))
    lost = [f"{len(v[state])} of {total} bag{'' if total == 1 else 's'} {state}" for state in ("missing", "changed", "incomplete") if v[state]]
    if v["problem"]:
        lost.append(f"can't be exported: {rich_escape(v['problem'])}")
    return rich_escape(v["version"]) + (f" [yellow]({', '.join(lost)})[/yellow]" if lost else "")


def _dataset_json(d: dict) -> dict:
    """``dataset list --json`` entry: the times in UTC, like ``list --json``'s ``start_utc``."""
    out = {k: _utc(v) for k, v in d.items() if k != "versions"}
    out["versions"] = [{k: _utc(v) for k, v in ver.items()} for ver in d.get("versions", [])]
    return out


@dataset_app.command("list")
def dataset_list(
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. e.g. --db /data/myindex.db",
    )] = None,
    json_output: Annotated[Optional[Path], json_option(
        "Write the datasets as JSON, each with its versions. "
        "e.g. --json datasets.json",
    )] = None,
):
    """Show every dataset in the index, with name, description, and versions.

    Examples:
      resurrector dataset list

      resurrector dataset list --json -
    """

    mgr = _open_datasets(db, reads=True)
    datasets = mgr.list_datasets()
    if json_output is not None:
        mgr.close()
        emit_json({"datasets": [_dataset_json(d) for d in datasets], "count": len(datasets)},
                  json_output, "Dataset list")
        return
    if not datasets:
        console.print("[dim]No datasets found.[/dim]")
        mgr.close()
        return

    table = Table(title="Datasets", show_header=True, header_style="bold")
    table.add_column("Name", style="cyan")
    table.add_column("Description")
    table.add_column("Versions")
    table.add_column("Updated", style="dim")

    for ds in datasets:
        # The labels, not a count: `dataset add-version` refuses a label in
        # use and points here to see them.
        table.add_row(
            rich_escape(ds["name"]),
            rich_escape(ds.get("description", "") or ""),
            ", ".join(_version_text(v) for v in ds.get("versions", [])) or "none",
            str(ds.get("updated_at", "")),
        )

    console.print(table)
    mgr.close()


# What --video writes; "" is a folder.
VIDEO_ENDINGS = ("", ".mp4", ".m4v", ".mov", ".avi", ".mkv", ".mpg", ".mpeg")


@app.command(name="export-frames")
def export_frames_cmd(
    ctx: typer.Context,
    path: Annotated[Path, typer.Argument(
        help="Path to a bag file (.mcap, .bag, or .db3). "
             "e.g. resurrector export-frames experiment.mcap -t /camera/rgb",
    )],
    topic: Annotated[str, typer.Option("--topic", "-t",
        help="Image topic to extract. Required. "
             "e.g. -t /camera/rgb/image_raw",
    )],
    output: Annotated[Path, typer.Option("--output", "-o",
        help="Where to write. By default a directory (created if missing), "
             "which gets one folder of images per topic. With --video, the "
             "MP4 file; a directory gets `<topic>.mp4` inside it. "
             "e.g. -o ./frames  or  -o preview.mp4",
    )] = Path("./frames"),
    format: Annotated[str, typer.Option("--format", "-f",
        help="Image format: 'png' (lossless, larger) or 'jpeg' (smaller, "
             "lossy). Default png. Not used with --video. "
             "e.g. -f jpeg",
    )] = "png",
    video: Annotated[bool, typer.Option("--video",
        help="Encode the frame sequence to a single MP4 video instead of "
             "writing individual images. Requires opencv (in the [vision-lite] "
             "extra). e.g. --video -o preview.mp4",
    )] = False,
    fps: Annotated[Optional[float], typer.Option("--fps",
        help="Frames per second for the output video. When omitted, the "
             "rate the frames were recorded at, so it plays in real time. "
             "Only with --video. e.g. --fps 30",
    )] = None,
    max_frames: Annotated[Optional[int], typer.Option("--max-frames",
        min=1, help="Stop after this many frames. Useful for spot-checking a long "
             "bag without writing every frame. Default: no limit. "
             "e.g. --max-frames 1000",
    )] = None,
    every_n: Annotated[int, typer.Option("--every-n",
        min=1, help="Sample every Nth frame. Default 1 (every frame). Set to 5 to "
             "thin a 30 Hz camera to 6 Hz output. Combine with --max-frames "
             "to bound both the rate and the count. e.g. --every-n 5",
    )] = 1,
    overwrite: Annotated[bool, typer.Option("--overwrite",
        help="Replace what is in the way: another bag's frames, files of your "
             "own with the same names, or the video file. e.g. --overwrite",
    )] = False,
):
    """Extract images from a single image topic to a folder or MP4 video.

    Differs from `search-frames`: this command writes ALL frames (or a
    rate-limited subset) of one topic; `search-frames` writes only frames
    matching a query. Use this to give an external tool (a labeler, a
    custom training pipeline) raw frame data.

    Modes:
      - Default: writes individual PNG/JPEG files into --output directory.
        Files are numbered (frame_000000.png); timestamps.csv beside them
        gives each one's timestamp. PNG keeps 16-bit gray and depth as
        recorded (float depth in metres becomes 16-bit millimetres). Depth
        in a JPEG and 16-bit colour become 8 bits, on one scale for all frames.
      - --video: encodes the same frame stream as a single MP4 at --output.
        Useful for quick visual review of a long camera recording.

    Examples:
      Dump every frame of /camera/rgb to ./frames as PNGs:
          resurrector export-frames bag.mcap -t /camera/rgb -o ./frames

      Make a 10 Hz preview video of a 30 Hz camera, the first 5 minutes:
          resurrector export-frames bag.mcap -t /camera/rgb \\
              --video -o preview.mp4 --every-n 3 --max-frames 3000

      Thin a 30 Hz topic to 6 Hz JPEGs:
          resurrector export-frames bag.mcap -t /camera/rgb \\
              -f jpeg --every-n 5 -o ./frames_thin
    """
    from resurrector.core.exceptions import EarlierExportError
    from resurrector.core.export import Exporter, frames_name
    from resurrector.core.vision import no_image_topic

    bf = _open_bag(path)
    images = [t.name for t in bf.metadata.topics if bf[t.name].is_image_topic]
    if topic not in images:
        err_console.print(f"[red]{rich_escape(no_image_topic(bf, topic, images))}[/red]")
        raise typer.Exit(1)
    if fps is not None and not video:
        err_console.print("[red]--fps sets a video's speed; add --video, or use --every-n to thin the frames.[/red]")
        raise typer.Exit(1)

    # OpenCV answers another ending with its own assertion failure on stderr.
    if video and output.suffix.lower() not in VIDEO_ENDINGS:
        raise _stop(f"Can't write a video as {output.suffix}: {output}. Give the file an .mp4 name.")
    if video:
        _say_unused(ctx, format="--format is for images, and --video writes an MP4")

    exporter = Exporter()

    def write(folder: Path) -> None:
        if video:
            target = folder if folder.suffix else folder / f"{frames_name(bf[topic])}.mp4"
            result = exporter.export_video(
                bf[topic], target, fps=fps, max_frames=max_frames, every_n=every_n, overwrite=overwrite)
            console.print(f"[green]Video exported to {rich_escape(str(result))}[/green]", soft_wrap=True)
        else:
            result = exporter.export_frames(
                bf[topic], folder, format=format, max_frames=max_frames, every_n=every_n, overwrite=overwrite)
            with open(result / "timestamps.csv", encoding="utf-8") as f:
                n = sum(1 for _ in f) - 1
            console.print(f"[green]{n:,} frame{'' if n == 1 else 's'} exported to "
                          f"{rich_escape(str(result))}[/green]", soft_wrap=True)

    try:
        exporting(ctx, output, bf.path, write)
    except EarlierExportError as e:
        _export_failed(e)
    except ImportError as e:  # no OpenCV: the message ends with the command that adds it
        err_console.print(f"[yellow]{rich_escape(str(e))}[/yellow]")
        raise typer.Exit(1)
    except ValueError as e:
        err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(1)


@app.command(name="index-frames")
def index_frames_cmd(
    path: Annotated[Path, typer.Argument(
        help="Bag file (.mcap, .bag, or .db3) or a directory of bags. Directories are "
             "indexed recursively; topics already in the search index are "
             "left as they are; pass --force to index them again. "
             "e.g. resurrector index-frames experiment.mcap"
    )],
    topic: Annotated[Optional[str], typer.Option("--topic", "-t",
        help="Image topic to index. When omitted, every image topic in the "
             "bag is indexed. "
             "e.g. -t /camera/rgb/image_raw",
    )] = None,
    sample_hz: Annotated[float, typer.Option("--sample-hz",
        help="Frames per second to look at, more than 0. Default 5.0: 1 in 6 "
             "frames of a 30 Hz camera. A frame that looks the same as the "
             "last one is left out, but at least one per second is always "
             "indexed. Lower is faster with a smaller index; higher finds "
             "things in view for less than a fifth of a second. "
             "e.g. --sample-hz 10",
    )] = 5.0,
    batch_size: Annotated[int, typer.Option("--batch-size",
        min=1, help="How many frames to feed the CLIP model per forward pass. "
             "Default 32 — increase on a GPU for throughput, decrease if "
             "running out of memory on CPU-only machines. "
             "e.g. --batch-size 64",
    )] = 32,
    force: Annotated[bool, typer.Option("--force",
        help="Index again even if embeddings already exist for the (bag, "
             "topic) pair. The old ones are replaced once the new ones are "
             "ready. e.g. --force",
    )] = False,
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db; RESURRECTOR_HOME or RESURRECTOR_DB_PATH moves it. Use the same value here, in `scan`, "
             "and in `search-frames`. e.g. --db /data/myindex.db",
    )] = None,
):
    """Compute CLIP embeddings for image frames so `search-frames` can find them.

    Runs after `resurrector scan`, which lists the bag but doesn't build
    this index. For each frame sampled at --sample-hz, runs the CLIP image
    encoder and stores the resulting 512-d vector in the index database.
    One-time cost per bag: about 10 seconds per minute of one camera on a
    recent laptop, longer on an old CPU.

    Preconditions:
      1. `pip install 'rosbag-resurrector[vision]'` (the CLIP model runs on
         this machine; it downloads ~600 MB on first use, cached at
         ~/.cache/huggingface).
      2. `resurrector scan <dir>` so the bag exists in the index.

    The dashboard and other commands keep working while this runs: the
    index is only open for the moment a camera's embeddings are stored.
    Stopping it with Ctrl+C keeps the cameras that were finished.

    An index built before v0.10.0 covers one camera per bag and skips most
    frames of a fixed camera. Add --force to rebuild it.

    Examples:
      Index every image topic in a single bag:
          resurrector scan experiment.mcap
          resurrector index-frames experiment.mcap

      Index just the front camera at high resolution:
          resurrector index-frames experiment.mcap -t /camera/front --sample-hz 10

      Rebuild the embeddings of every bag in a folder:
          resurrector index-frames ./bags --force
    """
    import duckdb

    from resurrector.core.exceptions import ClipModelError
    from resurrector.core.part import naming
    from resurrector.core.vision import FrameSearchEngine
    from resurrector.cli.formatters import create_progress
    from resurrector.ingest.indexer import BagIndex, OnDemandIndex

    if not path.exists():
        # Otherwise it reads as "Bag not indexed. Run 'resurrector scan'
        # first", and scan then fails on the same path.
        err_console.print(f"[red]Path does not exist: {rich_escape(str(path))}[/red]")
        raise typer.Exit(1)
    if not sample_hz > 0:
        err_console.print(f"[red]--sample-hz must be more than 0, not {sample_hz:g}. The default is 5.[/red]")
        raise typer.Exit(1)

    # Collect bag files
    skipped = 0
    if path.is_dir():
        files, skipped = _scan_path(path)
        bag_paths = [f.path for f in files]
    else:
        # The index stores the absolute path scan resolved.
        bag_paths = [path.resolve()]

    if not bag_paths:
        if skipped:
            raise typer.Exit(1)  # each one is already named on stderr
        console.print("[yellow]No bag files found.[/yellow]")
        raise typer.Exit()

    index = _open_index(db)
    bags = [(p, index.get_bag_by_path(p)) for p in bag_paths]
    index.close()
    # From here the index is only open while something is read or written. The
    # wait is long because a camera's embeddings may have taken minutes.
    engine = FrameSearchEngine(OnDemandIndex(lambda: BagIndex(db, wait_sec=120)))
    total_frames = indexed_bags = failed = 0
    names = short_names(bag_paths)
    scan_cmd = _command("scan", path, db=db)

    try:
        with create_progress() as progress:
            task = progress.add_task("Indexing frames...", total=len(bags))
            for done, (bag_path, bag) in enumerate(bags):
                name = rich_escape(names[str(bag_path)])
                progress.update(task, completed=done)
                if bag is None:
                    failed += 1
                    readable, why = _try_bag(bag_path)
                    if readable:  # else scan can't index it either
                        why = f"Bag not indexed: {names[str(bag_path)]}. Run {scan_cmd} first."
                    err_console.print(f"[yellow]{rich_escape(why)}[/yellow]")
                    continue

                def show(topic_name: str, share: float) -> None:
                    progress.update(task, description=f"Indexing {name} {rich_escape(topic_name)}...",
                                    completed=done + share)

                try:
                    with naming(bag=names[str(bag_path)]):
                        results = engine.index_topics(
                            bag["id"], bag_path, topic=topic, sample_hz=sample_hz,
                            batch_size=batch_size, force=force, on_progress=show,
                        )
                except (ImportError, ClipModelError) as e:
                    # The same for every bag: say it once.
                    err_console.print(f"[red]{rich_escape(str(e))}[/red]")
                    raise typer.Exit(1)
                except Exception as e:
                    failed += 1
                    show_traceback(e)
                    why = index_trouble(db, e) if isinstance(e, duckdb.Error) else str(e)
                    err_console.print(f"[red]Error: {name}: {rich_escape(why)}[/red]")
                    continue
                if not results:
                    console.print(f"{name}: no image topics, nothing to index", soft_wrap=True)
                for r in results:
                    console.print(f"{name} {rich_escape(r.topic)}: {rich_escape(_index_result(r))}", soft_wrap=True)
                total_frames += sum(r.indexed for r in results)
                indexed_bags += any(r.indexed for r in results)
                # Nothing searchable though the bag has cameras.
                failed += bool(results) and not any(r.indexed or r.existing for r in results)
            progress.update(task, description="Indexing frames...", completed=len(bags))
    except KeyboardInterrupt:
        console.print(f"[yellow]Stopped. Indexed {total_frames} frames from {indexed_bags} of {len(bags)} bag(s); "
                      "run it again for the rest.[/yellow]")
        raise typer.Exit(130)

    if failed == len(bag_paths):
        # No bag got frame embeddings: a script must not carry on to search-frames.
        raise typer.Exit(1)
    if total_frames:
        console.print(f"[green]Indexed {total_frames} frames from {indexed_bags} bag(s).[/green]")


def _index_result(r) -> str:
    """What ``index-frames`` did with one camera (a ``TopicIndexResult``), in words."""
    if r.existing:
        return f"already indexed ({r.existing} frames). Add --force to index it again"
    if not r.indexed:
        return f"0 frames indexed: {r.reason}"
    same = r.sampled - r.indexed
    return f"{r.indexed} frames indexed" + (f" ({same} more looked the same as the ones before them)" if same else "")


@app.command(name="search-frames")
def search_frames_cmd(
    ctx: typer.Context,
    query: Annotated[str, typer.Argument(
        help="Natural-language description of what to find. Plain English; "
             "no special syntax. e.g. resurrector search-frames "
             "\"robot dropping object\""
    )],
    top_k: Annotated[int, typer.Option("--top-k", "-k",
        min=1, help="Maximum number of matching frames (or clips, with --clips) to "
             "return. Default 20. Increase for broader recall; lower to focus "
             "on the highest-similarity matches. e.g. --top-k 50",
    )] = 20,
    clips: Annotated[bool, typer.Option("--clips",
        help="Group consecutive matching frames into temporal clips instead "
             "of returning isolated frames. Useful when a query matches a "
             "continuous scene — you get one entry per scene with start/end "
             "time and frame count. See also --clip-duration. e.g. --clips",
    )] = False,
    clip_duration: Annotated[float, typer.Option("--clip-duration",
        min=0.0, help="When --clips is on, the longest pause, in seconds, between two "
             "matching frames of one clip. A longer pause starts a new clip. "
             "Default 2.0 s. e.g. --clip-duration 5.0",
    )] = 2.0,
    min_similarity: Annotated[float, typer.Option("--min-sim",
        help="Minimum cosine similarity (0.0–1.0) for a frame to be returned. "
             "0.15 is a permissive default that surfaces dim/partial matches; "
             "raise to ~0.25 for stricter results. e.g. --min-sim 0.30",
    )] = 0.15,
    save: Annotated[Optional[Path], typer.Option("--save",
        help="Directory to save matched frames as image files (and a "
             "`results.json` with per-match metadata: rank, similarity, "
             "time in the bag, timestamp, bag, topic). With --clips, saves short clips per "
             "match instead. Useful for visually validating the search. "
             "The directory is created if it does not exist. "
             "e.g. --save ./search_results",
    )] = None,
    overwrite: Annotated[bool, typer.Option("--overwrite",
        help="Replace what is in the way in the --save directory: an earlier "
             "search's files, or yours with the same names. e.g. --overwrite",
    )] = False,
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db; RESURRECTOR_HOME or RESURRECTOR_DB_PATH moves it. Match the value used by `scan` and "
             "`index-frames`. e.g. --db /data/myindex.db",
    )] = None,
):
    """Find image frames in indexed bags using natural-language queries.

    Backed by CLIP embeddings stored in the DuckDB index. The query is
    embedded once, then compared against every frame embedding via cosine
    similarity. Results are ranked by similarity and printed as a table.
    Times are seconds from the start of the bag, as `report` takes them.

    Preconditions:
      1. `pip install 'rosbag-resurrector[vision]'` to install the CLIP
         model dependency.
      2. `resurrector scan <dir>` to index the bag(s).
      3. `resurrector index-frames <dir>` to compute the per-frame
         embeddings. `scan` doesn't do this. It is the slow step, once per bag.

    Output modes:
      - Default (frame mode): a table with one row per matching frame
        showing rank, similarity, bag, topic, time in the bag, and frame index.
      - --clips: rows are temporal clips (consecutive matching frames
        merged) showing time range and frame count. Better for "find a
        scene" queries than "find a still". A clip holds the frames within
        10% of the best score on their camera.
      - --save DIR: writes the actual frame images (or clip videos with
        --clips) to DIR, plus a results.json with full metadata. Open the
        directory in Finder/Explorer to validate matches visually.

    Examples:
      Inspect matches visually, then pick the most useful query:
          resurrector search-frames "person walking" --top-k 10 --save ./hits

      Find a continuous scene rather than individual stills:
          resurrector search-frames "robot turning left" --clips --save ./scenes

      Restrict to high-confidence matches:
          resurrector search-frames "collision" --min-sim 0.30
    """
    import duckdb

    from resurrector.core.exceptions import ClipModelError
    from resurrector.core.vision import FrameSearchEngine, save_search_results
    from resurrector.ingest.indexer import BagIndex, OnDemandIndex, open_to_read

    if not query.strip():
        err_console.print("[red]Say what to look for, e.g. resurrector search-frames \"a red box\".[/red]")
        raise typer.Exit(1)
    if not clips:
        _say_unused(ctx, clip_duration="--clip-duration only applies with --clips")
    if save is None:
        _say_unused(ctx, overwrite="--overwrite only applies with --save")

    index = _open_index(db, reads=True)
    count, paths = index.count_frame_embeddings(), index.bag_paths()
    index.close()
    # Checked before anything loads CLIP: embedding the query downloads a
    # ~600 MB model on first use, to search nothing. Exit 1, not the 0 of
    # "No matching frames found": nothing was searched, and a script must
    # not read this as "no frame shows the query". The dashboard's
    # /api/search/frames answers the same case with a 409 and this wording.
    if count == 0:
        err_console.print(
            "[yellow]No bags have CLIP frame embeddings yet. Index a bag with: "
            f"{rich_escape(_command('index-frames', db=db))} <bag-path>[/yellow]"
        )
        raise typer.Exit(1)

    engine = FrameSearchEngine(OnDemandIndex(lambda: open_to_read(BagIndex, db, wait_sec=30)))
    try:
        if clips:
            results = engine.search_temporal(
                query, clip_duration_sec=clip_duration, top_k=top_k, min_similarity=min_similarity)
        else:
            results = engine.search(query, top_k=top_k, min_similarity=min_similarity)
    except (ImportError, ClipModelError) as e:
        # No [vision] extra (frames indexed by another install), or no model.
        err_console.print(f"[yellow]{rich_escape(str(e))}[/yellow]")
        raise typer.Exit(1)
    except duckdb.Error as e:
        raise _stop(f"Can't open the index: {index_trouble(db, e)}")

    what = "clip" if clips else "frame"
    if not results:
        console.print(f"[dim]No {what}s match at --min-sim {min_similarity:g}. "
                      f"{count:,} indexed frames were searched.[/dim]")
        return

    table = Table(title=f"{what.capitalize()} Search: \"{rich_escape(query)}\"", show_header=True, header_style="bold")
    table.add_column("Rank", justify="right", width=5)
    table.add_column("Similarity", justify="right", width=12)
    table.add_column("Bag", style="cyan")
    table.add_column("Topic", style="dim")
    table.add_column("Time in bag", justify="right")
    table.add_column("Frames" if clips else "Frame", justify="right")
    names = short_names([*paths.values(), *(r.bag_path for r in results)])  # as `list` calls them
    with contextlib.closing(_open_index(db, reads=True)) as index:
        states = {bag_id: index.file_state(bag_id) for bag_id in {r.bag_id for r in results}}
    for i, r in enumerate(results, 1):
        if clips:
            score = f"{r.avg_similarity:.3f} avg"
            when, frame = f"{sec_text(r.start_offset_sec, 1)}s - {sec_text(r.end_offset_sec, 1)}s", str(r.frame_count)
        else:
            score, when, frame = f"{r.similarity:.3f}", time_text(r.offset_sec), f"#{r.frame_index}"
        state = states[r.bag_id] and f" [yellow]({states[r.bag_id]})[/yellow]"
        table.add_row(str(i), score, rich_escape(names[r.bag_path]) + (state or ""),
                      rich_escape(r.topic), when, frame)
    console.print(table)
    if "missing" in states.values():
        console.print(f"[yellow]missing: moved or deleted since the scan. {rich_escape(_command('prune', db=db))} "
                      f"drops such bags from the index.[/yellow]", highlight=False, soft_wrap=True)
    if "changed" in states.values():
        console.print("[yellow]changed: another file since the scan, and the frames found are the old one's. Run "
                      "scan and index-frames on it again.[/yellow]", highlight=False, soft_wrap=True)
    if results.total > len(results):
        console.print(f"The best {len(results)} of {results.total:,} matching {what}s. "
                      f"--top-k {min(results.total, top_k * 5)} shows more, a higher --min-sim narrows them.",
                      soft_wrap=True)

    if save:
        with writing(save, "Saving", option="--save"):
            folder = save_search_results(results, query, save, extract_clips=clips, overwrite=overwrite)
        entries = json.loads((folder / "results.json").read_text(encoding="utf-8"))["results"]
        problems = {e["error"] for e in entries if e.get("error")}
        saved = sum(1 for e in entries if e.get("saved_file"))
        for problem in sorted(problems):
            err_console.print(f"[yellow]{rich_escape(problem)}[/yellow]")
        console.print(f"[{'green' if saved else 'red'}]Saved {saved} of {len(entries)} {what}s to "
                      f"{rich_escape(str(folder))}[/]", soft_wrap=True)
        if not saved:
            raise typer.Exit(1)


# --- Bridge commands ---

bridge_app = App(help="Resurrector Bridge — stream bag data over WebSocket.")
app.add_typer(bridge_app, name="bridge")

_HOST_HELP = (
    "Address to listen on. Default 127.0.0.1: only this machine can connect. "
    "With 0.0.0.0 any machine on your network can read the data and control "
    "playback; there is no password. e.g. --host 0.0.0.0"
)
_BRIDGE_PORT_HELP = (
    "Port to listen on. Default 9090, which PlotJuggler's dialog suggests. "
    "e.g. -p 9091"
)
_MAX_RATE_HELP = (
    "Send at most this many messages per second of each topic, evenly "
    "spaced, e.g. 20 for a 1 kHz IMU on a slow network. Latched topics "
    "(/tf_static, /map) go whole. Default: every message. e.g. --max-rate 20"
)


def _stop_with(message: str) -> None:
    raise _stop(message)


def _check_bridge_options(host: str, port: int, max_rate: Optional[float],
                          record: Optional[Path], overwrite: bool, source: Optional[Path] = None) -> None:
    """Exit 1 with one line about the first option that can't work."""
    from resurrector.bridge.server import port_problem
    from resurrector.core.transforms import check_rate

    if problem := port_problem(host, port):
        _stop_with(problem)
    if max_rate is not None:
        try:
            check_rate(max_rate, "--max-rate")
        except ValueError as e:
            _stop_with(str(e))
    if record is None:
        return
    from resurrector.bridge.recorder import check_recording

    try:
        check_recording(record, *([source] if source else []), overwrite=overwrite)
    except (ValueError, FileExistsError) as e:
        _stop_with(f"--record: {e}")
    try:
        record.parent.mkdir(parents=True, exist_ok=True)
        with open(record, "ab"):  # permission, read-only drive
            pass
        if record.stat().st_size == 0:
            record.unlink()
    except OSError as e:
        _stop_with(f"Can't write --record {record}: {_os_reason(e)}.")


def _lan_address(ipv6: bool = False) -> str | None:
    """This machine's address on its network, or None without one. A UDP
    connect picks the outgoing interface and sends nothing."""
    import socket

    with socket.socket(socket.AF_INET6 if ipv6 else socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            s.connect(("2001:db8::1" if ipv6 else "192.0.2.1", 9))
            return f"[{s.getsockname()[0]}]" if ipv6 else s.getsockname()[0]
        except OSError:
            return None


def _bridge_banner(host: str, port: int) -> str:
    """Print where to connect. Returns ``host:port`` as this machine reaches it."""
    everywhere = {"0.0.0.0": "127.0.0.1", "::": "[::1]"}.get(host)
    here = f"{everywhere or (f'[{host}]' if ':' in host else host)}:{port}"
    shown = rich_escape(here)  # [fe80::1] reads as markup

    def line(text: str) -> None:
        console.print(f"  {text}", soft_wrap=True, highlight=False)

    line(f"Viewer:      [cyan]http://{shown}/[/cyan]")
    line(f"WebSocket:   [cyan]ws://{shown}/ws[/cyan]")
    line(f"PlotJuggler: Streaming > PlotJuggler Bridge > Start, URL [cyan]ws://{shown}[/cyan] (3.16 or newer)")
    if everywhere:
        ipv6 = host == "::"  # such a socket takes no IPv4 connections
        lan = _lan_address(ipv6)
        unknown = "[<this machine's IPv6 address>]" if ipv6 else "<this machine's address>"
        there = rich_escape(f"{lan or unknown}:{port}")
        line(f"From another machine: [cyan]http://{there}/[/cyan], PlotJuggler [cyan]ws://{there}[/cyan]")
        if ipv6:
            line("Only IPv6 addresses work with --host ::. For IPv4, use --host 0.0.0.0.")
        line("[yellow]Anyone on your network can read this data and control playback.[/yellow]")
    elif host in ("127.0.0.1", "localhost", "::1"):
        line("[dim]Only this machine can connect. Add --host 0.0.0.0 to let others on your network in.[/dim]")
    return here


def _run_bridge(bridge, host: str, port: int) -> None:
    import copy

    import uvicorn
    from uvicorn.config import LOGGING_CONFIG

    from resurrector.bridge.server import websocket_options
    from resurrector.dashboard.origin_check import answer_to

    answer_to(bridge, host)
    # The bridge's own messages (topics found, clients, drops) in uvicorn's
    # format. No access log: the viewer asks for the status twice a second.
    log_config = copy.deepcopy(LOGGING_CONFIG)
    log_config["loggers"]["resurrector.bridge"] = {
        "handlers": ["default"], "level": "INFO", "propagate": False,
    }
    uvicorn.run(bridge, host=host, port=port, log_level="info", log_config=log_config,
                access_log=False, **websocket_options())


@bridge_app.command("playback")
def bridge_playback(
    ctx: typer.Context,
    bag: Annotated[Path, typer.Argument(
        help="Path to a bag file (.mcap, .bag, or .db3). "
             "e.g. resurrector bridge playback experiment.mcap",
    )],
    port: Annotated[int, typer.Option("--port", "-p", help=_BRIDGE_PORT_HELP)] = 9090,
    host: Annotated[str, typer.Option("--host", help=_HOST_HELP)] = "127.0.0.1",
    speed: Annotated[float, typer.Option("--speed", "-s",
        help="Playback speed multiplier. 1.0 = real-time, 2.0 = 2× faster, "
             "0.5 = half-speed. Range 0.1–20. e.g. -s 2.0",
    )] = 1.0,
    topics: Annotated[Optional[list[str]], typer.Option("--topic", "-t",
        help="Topic to stream. Pass --topic multiple times for several. "
             "When omitted, all topics are streamed. "
             "e.g. -t /imu/data -t /joint_states",
    )] = None,
    play: Annotated[bool, typer.Option("--play",
        help="Start playing at once. Without it playback waits at the start "
             "of the bag for Play in the viewer or POST /api/playback/play, "
             "so a client that connects later misses nothing. e.g. --play",
    )] = False,
    loop: Annotated[bool, typer.Option("--loop",
        help="Restart playback from the beginning when the bag ends, "
             "indefinitely. Useful for live demos. e.g. --loop",
    )] = False,
    no_browser: Annotated[bool, typer.Option("--no-browser",
        help="Skip opening the built-in viewer in the default browser at "
             "startup. e.g. --no-browser",
    )] = False,
    max_rate: Annotated[Optional[float], typer.Option("--max-rate", help=_MAX_RATE_HELP)] = None,
    record: Annotated[Optional[Path], typer.Option("--record", readable=False,
        help="Also write every message played to an MCAP file at this path, "
             "once even with --loop, with each topic's QoS, so `ros2 bag play` "
             "treats it like the original. --topic applies, --max-rate "
             "doesn't. e.g. --record session.mcap",
    )] = None,
    overwrite: Annotated[bool, typer.Option("--overwrite", help="Replace the --record file if it exists.")] = False,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders",
        help=DECODERS_HELP,
    )] = None,
    skip_undecodable: Annotated[bool, typer.Option("--skip-undecodable",
        help=SKIP_HELP,
    )] = False,
):
    """Replay a recorded bag over WebSocket, for the built-in viewer and PlotJuggler.

    Playback waits at the start of the bag: press Play in the viewer, or
    pass ``--play``. At the end it stops, and Play starts it again from the
    beginning.

    The viewer opens in your browser and needs no internet. In PlotJuggler
    3.16 or newer choose Streaming > PlotJuggler Bridge, press Start and
    connect to the address printed here.

    Pass ``--record path.mcap`` to also write every relayed message to
    a fresh MCAP file. The recording is closed cleanly on shutdown
    (Ctrl+C); if the process dies hard, the file is still readable
    but lacks a summary index.
    """
    from resurrector.bridge.playback import check_speed
    from resurrector.bridge.server import create_bridge_app
    from resurrector.cli import undecodable
    from resurrector.core.paths import user_path
    from resurrector.core.topic_names import comma_note

    bag, record = user_path(bag), user_path(record) if record else None
    bf = _open_bag(bag)
    missing = [t for t in topics or [] if t not in bf.topic_names]
    if missing:
        _stop_with(f"Not in {bag.name}: {', '.join(missing)}. Topics in it: {', '.join(bf.topic_names) or 'none'}."
                   f"{comma_note(missing, bf.topic_names)}")
    try:
        applied = check_speed(speed)
    except ValueError as e:
        _stop_with(str(e))
    _check_bridge_options(host, port, max_rate, record, overwrite, source=bf.metadata.path)
    if record is None:
        _say_unused(ctx, overwrite="--overwrite only applies with --record")
    undecodable.load_paths(decoders)
    while problems := bf.undecodable_topics(topics):
        if skip_undecodable or undecodable.ask(problems) == undecodable.SKIP:
            left_out = {t.topic for t in problems}
            topics = [t for t in (topics or bf.topic_names) if t not in left_out]
            if not topics:
                err_console.print("[red]None of the topics can be decoded, so there is nothing to stream.[/red]")
                raise typer.Exit(1)
            undecodable.left_out_note(problems)
            break

    bridge = create_bridge_app(
        mode="playback", bag_path=bag, speed=applied,
        topics=topics, loop_playback=loop, max_rate_hz=max_rate,
        record_path=record, autoplay=play, record_overwrite=overwrite,
    )

    console.print(f"[bold]Resurrector Bridge: {rich_escape(bag.name)}[/bold]")
    here = _bridge_banner(host, port)
    note = "" if applied == speed else f" ({speed:g}x is outside 0.1x to 20x)"
    rate = f"at most {max_rate:g} messages/s per topic" if max_rate else "every message"
    console.print(f"  Speed {applied:g}x{note}, {'looping' if loop else 'once'}, {rate}", highlight=False)
    if record:
        console.print(f"  Recording to [cyan]{rich_escape(str(record))}[/cyan] "
                      f"{'from the start' if play else 'once playback starts'}", soft_wrap=True, highlight=False)
    if not sum(t.message_count for t in bf.topics if topics is None or t.name in topics):
        what = "These topics have" if topics else "This bag has"
        console.print(f"  [yellow]{what} no messages, so there is nothing to play.[/yellow]", highlight=False)
    elif not play:
        console.print("  [bold]Waiting at the start of the bag.[/bold] Press Play in the viewer, or run:", highlight=False)
        console.print(f"    curl -X POST http://{rich_escape(here)}/api/playback/play", soft_wrap=True, highlight=False)
    console.print()

    if not no_browser:
        import threading
        import webbrowser

        # A moment later, when the server below answers.
        opener = threading.Timer(1.0, webbrowser.open, [f"http://{here}/"])
        opener.daemon = True
        opener.start()

    _run_bridge(bridge, host, port)


@bridge_app.command("live")
def bridge_live(
    ctx: typer.Context,
    port: Annotated[int, typer.Option("--port", "-p", help=_BRIDGE_PORT_HELP)] = 9090,
    host: Annotated[str, typer.Option("--host", help=_HOST_HELP)] = "127.0.0.1",
    topics: Annotated[Optional[list[str]], typer.Option("--topic", "-t",
        help="ROS 2 topic to subscribe to. Pass --topic multiple times for "
             "several. When omitted, every topic being published is relayed, "
             "and new ones as they appear, except hidden topics, /rosout and "
             "/parameter_events. e.g. -t /imu/data -t /joint_states",
    )] = None,
    max_rate: Annotated[Optional[float], typer.Option("--max-rate", help=_MAX_RATE_HELP)] = None,
    record: Annotated[Optional[Path], typer.Option("--record", readable=False,
        help="Also write every relayed message to an MCAP file at this path, "
             "with each publisher's QoS. --max-rate doesn't apply. "
             "e.g. --record session.mcap",
    )] = None,
    overwrite: Annotated[bool, typer.Option("--overwrite", help="Replace the --record file if it exists.")] = False,
    no_browser: Annotated[bool, typer.Option("--no-browser",
        help="Accepted for API parity with `bridge playback`; live mode "
             "never opens a browser. e.g. --no-browser",
    )] = False,
):
    """Relay LIVE ROS 2 topics over WebSocket, for the built-in viewer and PlotJuggler.

    Subscribes to the topics of a running ROS 2 system and forwards their
    messages. Needs a shell where ROS 2 is sourced, and Resurrector
    installed for the Python that ROS 2 uses:

        source /opt/ros/humble/setup.bash
        python3 -m venv ~/resurrector-venv
        ~/resurrector-venv/bin/pip install rosbag-resurrector
        ~/resurrector-venv/bin/resurrector bridge live

    For message types of your own workspace, source its install/setup.bash
    too. For replaying recorded bags instead, use `bridge playback`.
    """
    from resurrector.bridge.live import rclpy_problem
    from resurrector.bridge.server import create_bridge_app
    from resurrector.core.paths import user_path

    if problem := rclpy_problem():
        _stop_with(problem)
    record = user_path(record) if record else None
    _check_bridge_options(host, port, max_rate, record, overwrite)
    if record is None:
        _say_unused(ctx, overwrite="--overwrite only applies with --record")

    bridge = create_bridge_app(mode="live", topics=topics, max_rate_hz=max_rate, record_path=record,
                               record_overwrite=overwrite)

    console.print("[bold]Resurrector Bridge: live ROS 2 topics[/bold]")
    _bridge_banner(host, port)
    rate = f"at most {max_rate:g} messages/s per topic" if max_rate else "every message"
    console.print(f"  Topics: {rich_escape(', '.join(topics)) if topics else 'all, as they appear'}; {rate}", highlight=False)
    if record:
        console.print(f"  Recording to [cyan]{rich_escape(str(record))}[/cyan]", soft_wrap=True, highlight=False)
    console.print()

    _run_bridge(bridge, host, port)


@app.command()
def dashboard(
    port: Annotated[int, typer.Option("--port", "-p", min=1, max=65535,
        help="Port to bind the web server on. Default 8080. e.g. -p 9090",
    )] = 8080,
    host: Annotated[str, typer.Option("--host",
        help="Address to bind. Default 127.0.0.1 (localhost only — "
             "intentional, since the dashboard has no auth). Set to "
             "0.0.0.0 to expose on the LAN; understand the security "
             "implications first. e.g. --host 0.0.0.0",
    )] = "127.0.0.1",
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db; RESURRECTOR_HOME or RESURRECTOR_DB_PATH moves it. e.g. --db /data/myindex.db",
    )] = None,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders",
        help=DECODERS_HELP + " The dashboard itself loads .msg folders only.",
    )] = None,
):
    """Launch the local web dashboard at http://localhost:8080.

    It opens on the notebook: pick a bag, and add plots, statistics,
    camera frames, synced tables, a 3D view, a health report and more as
    cells. Its Classic pages are one each for the library, one bag
    (with trim and bookmarks), its health, comparing bags, comparing
    runs, search, datasets and the bridge.

    It scans, reads and writes under the home folder, the temp folder,
    the folder you start it from and RESURRECTOR_HOME.
    RESURRECTOR_ALLOWED_ROOTS replaces that list: name every folder you
    need, with a colon between them (a semicolon on Windows).

    Example:
      resurrector dashboard
      RESURRECTOR_ALLOWED_ROOTS="$HOME:/data/bags" resurrector dashboard --port 9090
    """
    import uvicorn

    from resurrector.cli import undecodable
    undecodable.load_paths(decoders)

    # Before saying "Open ...": an index the pages can't read, or a port
    # another program already answers on.
    _open_index(db, create=True).close()
    from resurrector.bridge.server import port_problem

    if problem := port_problem(host, port):
        raise _stop(problem)

    # 0.0.0.0 means every address of this machine; a browser needs one of them.
    url_host = {"0.0.0.0": "127.0.0.1", "::": "[::1]"}.get(host, f"[{host}]" if ":" in host else host)
    console.print("[bold]Starting RosBag Resurrector Dashboard[/bold]")
    console.print(f"Open [cyan]http://{rich_escape(url_host)}:{port}[/cyan] in your browser", highlight=False)

    # Set DB path as environment variable for the dashboard to pick up
    import os
    if db:
        os.environ["RESURRECTOR_DB_PATH"] = str(db)

    from resurrector.dashboard.api import app as dashboard_app
    from resurrector.dashboard.origin_check import answer_to

    answer_to(dashboard_app, host)
    uvicorn.run(
        "resurrector.dashboard.api:app",
        host=host,
        port=port,
        log_level="info",
    )


@app.command()
def doctor():
    """Verify the install: prints a pass/warn/fail grid for every dependency.

    "Core install" (Python version, MCAP parser, DuckDB index, Polars,
    FastAPI, image decoding via Pillow — all required and bundled);
    "Command line" (whether typing `resurrector` in a new terminal runs
    this install, with the fix for how it was installed; not counted in
    the summary); and "Optional extras" (MP4 video export, CLIP
    semantic search, live ROS 2 bridge, Zarr / LeRobot / RLDS export, the
    AI summary, publishing, mcap CLI, ros2 CLI).
    Each row tells you exactly what to install if missing, with the command
    for the way this copy was installed.

    Run this after `pip install` to confirm what's working before
    chasing import errors. Exits with code 1 if any core check fails.

    Example:
      resurrector doctor
    """
    from resurrector.cli.doctor import run_all_checks, render
    results = run_all_checks()
    passed, warned, failed = render(results)
    if failed:
        raise typer.Exit(code=1)


@app.command()
def demo(
    output: Annotated[Optional[Path], typer.Option(
        "--output", "-o",
        help="Where to write the sample bag: an .mcap file, or a folder to "
             "put it in. Defaults to demo_sample.mcap (synth) or "
             "samples/hku2.mcap (--download) in ~/.resurrector, or in "
             "RESURRECTOR_HOME if you set it. e.g. -o /tmp/demo.mcap",
    )] = None,
    run_full: Annotated[bool, typer.Option(
        "--full",
        help="Also index the bag (scan), run a health check on it and, for "
             "the synthetic one, export /imu/data to Parquet. e.g. --full",
    )] = False,
    download: Annotated[bool, typer.Option(
        "--download",
        help="Download a real-data MCAP bag (HKU FAST-LIVO dataset, "
             "~844 MB, CC-BY-NC-4.0) instead of generating the synthetic "
             "sample. Real footage is needed for the dashboard's CLIP "
             "semantic frame search to return visually meaningful results. "
             "Idempotent — skips download if the file already exists. "
             "e.g. --download",
    )] = False,
    download_url: Annotated[Optional[str], typer.Option(
        "--download-url",
        help="With --download, fetch this MCAP bag instead of the HKU "
             "FAST-LIVO one. e.g. --download-url https://example.com/sample.mcap",
    )] = None,
    force: Annotated[bool, typer.Option(
        "--force",
        help="Re-download (or re-generate) even if the target file already "
             "exists. e.g. --force",
    )] = False,
):
    """Generate or download a sample bag and walk through the basic workflow.

    Default: generates a 5-second synthetic bag (fast, good for smoke tests,
    but the camera frames are solid colors that change over time, so CLIP
    search finds nothing useful in them). Pass --download to fetch a
    real-data MCAP bag with actual camera footage instead.

    An existing sample is reused unless --force is given, an earlier
    version wrote it, or it is broken (cut off mid-write, or the 1x1
    placeholder frames an install without Pillow used to write), in which
    case it is regenerated.

    Examples:
      Synthetic bag, and the walkthrough:
          resurrector demo --full

      Real recording, and the walkthrough:
          resurrector demo --download --full

      Another place for the file:
          resurrector demo --download -o /data/sample.mcap
    """
    if download_url and not download:
        raise typer.BadParameter("it needs --download.", param_hint="--download-url")
    from resurrector.core.exceptions import BagEndingError
    from resurrector.core.paths import resurrector_home, user_path
    from resurrector.demo.download import DEFAULT_SAMPLE_URL, sample_filename
    from resurrector.ingest.scanner import check_mcap_name

    if output is not None:
        output = user_path(output)
        if output.is_dir():
            output /= sample_filename(download_url or DEFAULT_SAMPLE_URL) if download else "demo_sample.mcap"
        try:
            check_mcap_name(output)
        except BagEndingError as e:
            raise _stop(str(e))
    if download:
        _demo_download(output=output, run_full=run_full, url=download_url, force=force)
        return

    # Default path: generate synthetic bag
    from resurrector.demo.sample_bag import (
        demo_config, generate_bag, stale_sample_reason, written_by_generator,
    )

    output = output or resurrector_home() / "demo_sample.mcap"

    reuse = output.exists() and not force
    stale = reuse and stale_sample_reason(output)
    if reuse and not stale and not written_by_generator(output):
        # Not a sample this command wrote (a user's own recording, say):
        # leave it untouched and stop, rather than walking through it.
        err_console.print(
            f"[yellow]{rich_escape(str(output))} exists and isn't a `resurrector demo` "
            f"sample, so it was left as is. To write a sample, pick another path "
            f"with -o (--force would replace it with synthetic data).[/yellow]",
        )
        raise typer.Exit(code=1)
    if reuse and not stale:
        console.print(f"[dim]Sample already exists at {rich_escape(str(output))} (use --force to regenerate)[/dim]",
                      soft_wrap=True)
    else:
        if stale:
            console.print(
                f"[yellow]Regenerating {rich_escape(str(output))}: {stale}.[/yellow]",
                soft_wrap=True,
            )
        console.print(f"[cyan]Generating demo bag at {rich_escape(str(output))}...[/cyan]", soft_wrap=True)
        try:
            with writing(output, "Demo"):
                output.parent.mkdir(parents=True, exist_ok=True)
                generate_bag(output, demo_config())
        except ImportError as e:
            console.print(f"[red]{rich_escape(str(e))}[/red]", soft_wrap=True)
            raise typer.Exit(code=1)
        console.print(f"[green][OK] Created {output.stat().st_size // 1024} KB bag[/green]\n")

    console.print("[cyan]Opening with BagFrame...[/cyan]")
    from resurrector.core.bag_frame import BagFrame
    bf = BagFrame(output)
    bf.info()
    console.print()

    indexed = run_full and _demo_scan(output)
    if run_full:
        console.print("[cyan]Running health check...[/cyan]")
        report = bf.health_report()
        console.print(f"Health score: [bold]{report.score}/100[/bold]")
        console.print(f"Warnings: {len(report.warnings)}\n")

        export_dir = output.parent / "demo_export"
        console.print(f"[cyan]Exporting /imu/data to Parquet at {rich_escape(str(export_dir))}...[/cyan]",
                      soft_wrap=True)
        # demo_export is this command's own folder, and a new demo bag another recording.
        bf.export(topics=["/imu/data"], format="parquet", output=str(export_dir), overwrite=True)
        console.print(f"[green][OK] Exported[/green]\n")

    _next_steps(
        *([] if indexed else [("Index the bag", ["scan", str(output)])]),
        ("Its health in detail", ["health", str(output)]),
        ("Open the web UI", ["dashboard"]),
    )
    if run_full and not indexed:
        raise typer.Exit(1)  # its message says why


def _demo_scan(bag: Path) -> bool:
    """``demo --full``'s scan step. False if the bag couldn't be indexed (a
    running dashboard holds the index, say), so the other steps still run."""
    console.print("[cyan]Indexing it, as resurrector scan does...[/cyan]")
    try:
        scan(bag)
    except typer.Exit as e:
        if e.exit_code >= 128:  # Ctrl+C stops all of it
            raise
        return False
    finally:
        console.print()
    return True


def _next_steps(*steps: tuple[str, list[str]]) -> None:
    """What to run next: each command whole and on its own line, so it can be pasted."""
    from resurrector.core.invocation import command_line

    console.print("[dim]Next steps:[/dim]")
    for what, args in steps:
        console.print(f"  [dim]{what}:[/dim]\n  [cyan]{rich_escape(command_line(*args))}[/cyan]",
                      soft_wrap=True, highlight=False)


def _demo_download(
    output: Optional[Path],
    run_full: bool,
    url: Optional[str],
    force: bool,
) -> None:
    """Implementation of `resurrector demo --download`."""
    import urllib.error

    from resurrector.demo.download import (
        DEFAULT_SAMPLE_URL,
        LICENSE_NOTE,
        download_sample,
        sample_filename,
    )
    from rich.progress import (
        BarColumn, DownloadColumn, Progress, TextColumn,
        TimeRemainingColumn, TransferSpeedColumn,
    )

    target = output  # may be None — download_sample handles default
    download_url = url or DEFAULT_SAMPLE_URL
    is_hku = download_url == DEFAULT_SAMPLE_URL
    filename = target.name if target else sample_filename(download_url)

    what = "real-data sample bag (HKU FAST-LIVO, ~844 MB)" if is_hku else rich_escape(filename)
    console.print(f"[cyan]Downloading {what}...[/cyan]", highlight=False)
    console.print(f"[dim]URL: {rich_escape(download_url)}[/dim]", soft_wrap=True)
    if target:
        console.print(f"[dim]Target: {rich_escape(str(target))}[/dim]", soft_wrap=True)
    console.print()

    progress = Progress(
        TextColumn(f"[bold blue]{rich_escape(filename)}"),
        BarColumn(),
        DownloadColumn(),
        TransferSpeedColumn(),
        TimeRemainingColumn(),
        console=console,
    )

    task_id = None
    try:
        with progress:
            def cb(bytes_so_far: int, total: int) -> None:
                nonlocal task_id
                if task_id is None:
                    # First chunk — set the bar's total now that we know it.
                    # If server didn't send Content-Length (total=0), the bar
                    # will show indeterminate spinner mode, which is fine.
                    task_id = progress.add_task("download", total=total or None)
                progress.update(task_id, completed=bytes_so_far)

            result = download_sample(
                target=target,
                url=download_url,
                progress_callback=cb,
                force=force,
            )
    except urllib.error.HTTPError as e:
        raise _stop(f"Download failed: the server answered {e.code} {e.reason} for {download_url}")
    except urllib.error.URLError as e:
        why = e.reason.strerror or e.reason if isinstance(e.reason, OSError) else e.reason
        raise _stop(f"Download failed: can't reach {download_url} ({why}). Check the link and the network.")
    except ValueError as e:
        raise _stop(f"Download failed: {e}")

    from resurrector.cli.formatters import format_size

    size, where = format_size(result.bytes_downloaded), rich_escape(str(result.path))
    if result.skipped:
        console.print(f"[green][OK] Already downloaded at {where} ({size}) — use --force to re-download[/green]\n",
                      soft_wrap=True)
    else:
        console.print(f"[green][OK] Downloaded {size} to {where}[/green]\n", soft_wrap=True)

    if is_hku:
        console.print(f"[yellow]{LICENSE_NOTE}[/yellow]\n")

    console.print("[cyan]Opening with BagFrame...[/cyan]")
    from resurrector.core.bag_frame import BagFrame
    bf = BagFrame(result.path)
    bf.info()
    console.print()

    indexed = run_full and _demo_scan(result.path)
    if run_full:
        console.print("[cyan]Running health check (real bags can take a moment)...[/cyan]")
        report = bf.health_report()
        console.print(f"Health score: [bold]{report.score}/100[/bold]")
        console.print(f"Warnings: {len(report.warnings)}\n")

    _next_steps(
        *([] if indexed else [("Index the bag", ["scan", str(result.path)])]),
        ("Make its camera frames searchable", ["index-frames", str(result.path)]),
        ("Search them", ["search-frames", "person walking", "--save", "./hits"]),
        ("Open the web UI", ["dashboard"]),
    )
    if run_full and not indexed:
        raise typer.Exit(1)  # its message says why


def _unique_tool_keys(pairs: list[tuple[str, object]]) -> dict:
    """A repeated JSON key would silently replace a setting, even inside sync."""
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Repeated argument {key!r}")
        result[key] = value
    return result


def _parse_tool_args(raw: list[str], fn=None) -> dict:
    """``--key value`` pairs into a dict. Values parse as JSON when they can
    (numbers, true/false, null, lists); a repeated key collects a list.
    Where ``fn`` takes text, a folder named ``2026`` stays text."""
    text = _text_params(fn) if fn is not None else set()
    out: dict = {}
    i = 0
    while i < len(raw):
        tok = raw[i]
        if not tok.startswith("--") or len(tok) <= 2:
            raise typer.BadParameter(f"Expected --name value, got {tok!r}")
        key, has_value, value = tok[2:].partition("=")
        key = key.replace("-", "_")  # the name's dashes only: a value keeps its own
        if has_value:
            i += 1
        elif i + 1 < len(raw) and not raw[i + 1].startswith("--"):
            value = raw[i + 1]
            i += 2
        else:
            value = "true"  # a bare flag
            i += 1
        try:
            parsed = json.loads(value, object_pairs_hook=_unique_tool_keys)
        except json.JSONDecodeError:
            parsed = value
        except (ValueError, RecursionError) as e:
            raise typer.BadParameter(str(e)) from None
        # A named contract must be checked. Reading --contract null as
        # omission let the gate pass without checking any requirements.
        if key in text and (isinstance(parsed, (int, float)) or (key == "contract" and parsed is None)):
            parsed = value
        if key in out:
            prev = out[key]
            out[key] = (prev if isinstance(prev, list) else [prev]) + (parsed if isinstance(parsed, list) else [parsed])
        else:
            out[key] = parsed
    return out


def _tool_args_hint(name: str, fn, raw: list[str]) -> str:
    """How to write a ``resurrector tool`` call whose flags didn't parse, most likely
    ``tool bag_summary run.mcap``, the way every other command takes its bag."""
    import inspect

    from resurrector.core.invocation import command_line

    if fn is None:
        return f"`{command_line('tool', '--list')}` names the tools."
    at = next((i for i, tok in enumerate(raw) if not tok.startswith("--") and (i == 0 or not raw[i - 1].startswith("--")
                                                                             or "=" in raw[i - 1])), None)
    params = inspect.signature(fn).parameters
    first = next((p.name for p in params.values() if p.default is p.empty), None)
    if at is not None and raw[at].partition("=")[0].replace("-", "_") in params and "=" in raw[at]:
        dashed = [f"--{t}" if not t.startswith("--") and t.partition("=")[0].replace("-", "_") in params and "=" in t
                  else t for t in raw]
        return f"Put two dashes before each name: `{command_line('tool', name, *dashed)}`."
    if at is not None and first and not any(t.partition("=")[0] == f"--{first}" for t in raw):
        return f"Name each argument: `{command_line('tool', name, *raw[:at], f'--{first}', *raw[at:])}`."
    flag = raw[at - 2] if at is not None and at >= 2 else ""
    if flag.startswith("--") and flag[2:].replace("-", "_") in _list_params(fn):
        return f"Repeat the flag for each item: `{command_line('tool', name, *raw[:at], flag, *raw[at:])}`."
    return f"`{command_line('tool', name, '--describe')}` lists the arguments."


def _param_types(fn) -> dict[str, tuple]:
    """The types each of ``fn``'s parameters takes: ``list[str] | None`` is two."""
    import types
    import typing

    return {
        name: typing.get_args(tp) if typing.get_origin(tp) in (typing.Union, types.UnionType) else (tp,)
        for name, tp in typing.get_type_hints(fn).items() if name != "return"
    }


def _list_params(fn) -> set[str]:
    """Names of ``fn``'s parameters that take a list (``list[str]``, ``list[str] | None``)."""
    import typing

    return {name for name, options in _param_types(fn).items()
            if any(t is list or typing.get_origin(t) is list for t in options)}


def _text_params(fn) -> set[str]:
    """Names of ``fn``'s parameters that take text, or a list of it, and no number."""
    return {name for name, options in _param_types(fn).items()
            if any(t in (str, list[str]) for t in options) and not {int, float, bool} & set(options)}


def _listify(fn, flags: dict) -> dict:
    """One ``--topics /a`` is a list of one: a flag given once can't spell a
    list otherwise (``--topics /a --topics /b`` already collects one)."""
    lists = _list_params(fn)
    return {k: [v] if k in lists and v is not None and not isinstance(v, list) else v
            for k, v in flags.items()}


@app.command(
    "tool",
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
)
def tool_cmd(
    ctx: typer.Context,
    name: Annotated[Optional[str], typer.Argument(help="Tool name; --list shows them all.")] = None,
    args_json: Annotated[Optional[list[str]], typer.Option("--args", help="One JSON object. Give each argument once, in JSON or flags.")] = None,
    out: Annotated[Optional[Path], typer.Option("--out", help="Output folder for exports, syncs and frames. Default ./resurrector_out.")] = None,
    list_tools: Annotated[bool, typer.Option("--list", help="List the tools and exit.")] = False,
    describe: Annotated[bool, typer.Option("--describe", help="Show the description, JSON input schema and tool annotations.")] = False,
):
    """Run one agent tool and print its JSON result on stdout.

    The same tools and results as `resurrector mcp`, for agents (and scripts)
    without an MCP connection. Exit code 0 on success, 1 for a tool error
    (the JSON has error.code and a hint), 2 for an internal error.

    Examples:
      resurrector tool --list

      resurrector tool bag_summary --bag run.mcap

      resurrector tool read_series --bag run.mcap --topic /imu/data \\
          --fields linear_acceleration.x --start 1 --end 2

      resurrector tool sync_topics \\
          --args '{"bag": "run.mcap", "topics": ["/a", "/b"]}'
    """
    import inspect as _inspect
    import sys as _sys

    from resurrector.agent import budget, tools as agent_tools

    def reject(message: str, hint: str, code: str = "invalid_arguments"):
        payload = budget.finalize_error({"error": {"code": code, "message": message, "hint": hint}})
        _sys.stdout.write(json.dumps(payload) + "\n")
        raise typer.Exit(1)

    if list_tools:
        _sys.stdout.write(json.dumps({"tools": agent_tools.tool_list()}) + "\n")
        raise typer.Exit(0)
    if not name:
        reject("Name a tool, or pass --list.", "Use resurrector tool --list to discover tool names.")
    spec = agent_tools.REGISTRY.get(name)
    if describe:
        if spec is None:
            reject(f"Unknown tool {name!r}.", "Tools: " + ", ".join(sorted(agent_tools.REGISTRY)), "not_found")
        from pydantic import TypeAdapter
        params = [
            {"name": p.name, "default": None if p.default is _inspect.Parameter.empty else p.default,
             "required": p.default is _inspect.Parameter.empty, "type": str(p.annotation)}
            for p in _inspect.signature(spec.fn).parameters.values()
        ]
        # Keep the human-readable type strings for existing clients. A
        # generic tool runner shouldn't have to interpret Python annotations.
        _sys.stdout.write(json.dumps({
            "name": name, "description": spec.description, "arguments": params,
            "inputSchema": TypeAdapter(spec.fn).json_schema(),
            "read_only": spec.read_only, "long_running": spec.long_running,
        }, default=str) + "\n")
        raise typer.Exit(0)
    try:
        if args_json and len(args_json) != 1:
            raise ValueError("Pass --args only once")
        args = json.loads(args_json[0], object_pairs_hook=_unique_tool_keys) if args_json else {}
        if not isinstance(args, dict):
            raise ValueError("not a JSON object")
    except (ValueError, RecursionError) as e:
        reject(f"--args can't be read: {e}.",
               'Pass one JSON object in single quotes, e.g. --args \'{"bag": "run.mcap"}\'.')
    try:
        flags = _parse_tool_args(list(ctx.args), spec.fn if spec is not None else None)
        if repeated := args.keys() & flags.keys():
            reject("Repeated arguments: " + ", ".join(sorted(repeated)) + ".",
                   "Give each argument once, in --args or as a flag. For lists use one JSON array or repeat a flag.")
        args.update(_listify(spec.fn, flags) if spec is not None else flags)
    except typer.BadParameter as e:
        reject(f"{e}.", _tool_args_hint(name, spec.fn if spec else None, list(ctx.args)))
    result = agent_tools.call(name, args, agent_tools.make_context(out, surface="cli"))
    _sys.stdout.write(json.dumps(result, default=str) + "\n")
    err = result.get("error")
    raise typer.Exit(0 if err is None else (2 if err.get("code") == "internal_error" else 1))


@app.command("mcp")
def mcp_cmd(
    ctx: typer.Context,
    http: Annotated[bool, typer.Option("--http", help="Serve streamable HTTP at `http://127.0.0.1:<port>/mcp` instead of stdio.")] = False,
    port: Annotated[int, typer.Option("--port", min=1, max=65535, help="HTTP port (with --http).")] = 8765,
    out: Annotated[Optional[Path], typer.Option("--out", help="Output folder for exports, syncs and frames. Default ./resurrector_out.")] = None,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders", help="A .msg folder or Python decoder file to load at start. Repeatable.")] = None,
    expect_version: Annotated[Optional[str], typer.Option("--expect-version", help="Exit with an error unless this is the installed version.")] = None,
):
    """Serve the agent tools over MCP (stdio by default).

    Point an MCP host at this command with the argument `mcp`, giving the
    host the command's full path (`resurrector doctor` shows it): hosts
    started from the Dock or an editor may not have your shell's PATH.
    Logs go to stderr; stdout carries only the protocol. With `--http`, point
    the host at `http://127.0.0.1:<port>/mcp` (printed at start).

    Examples:
      resurrector mcp
      resurrector mcp --http --port 8765
    """
    import sys as _sys

    from resurrector import __version__

    if expect_version and expect_version != __version__:
        from resurrector.core.invocation import version_install_command
        err_console.print(rich_escape(
            f"resurrector mcp: this is version {__version__}, but {expect_version} was expected. "
            f"Install the matching version: {version_install_command(expect_version)}"
        ))
        raise typer.Exit(1)
    import os as _os

    from resurrector.agent.server import port_problem, quiet_stdout, run as run_server
    from resurrector.core.paths import cannot_be_listed
    from resurrector.ingest.custom_decoders import ENV_VAR, load_decoders, load_env_decoders

    if http and (problem := port_problem(port)):
        raise _stop(problem)
    if not http:
        _say_unused(ctx, port="--port only applies with --http")

    # A Python decoder file runs here, before the stdio transport exists: its prints go to stderr.
    with quiet_stdout():
        load_env_decoders()  # before --decoders joins the variable below, so nothing loads twice
        for p in decoders or []:
            try:
                types = load_decoders(p)
                err_console.print(f"Loaded {len(types)} message type(s) from {rich_escape(str(p))}")
            except (OSError, ValueError) as e:
                raise _stop(f"Can't load decoders from {p}: {e}")
            # Recorded so the terminal commands in timeout_risk hints load the same
            # definitions (and so share this server's cache keys).
            prior, loaded = _os.environ.get(ENV_VAR, "").strip(), str(Path(p).resolve())
            if not cannot_be_listed(loaded):
                _os.environ[ENV_VAR] = _os.pathsep.join(x for x in (prior, loaded) if x)

    print(f"resurrector mcp {__version__} ({'http' if http else 'stdio'})", file=_sys.stderr)
    run_server(str(out) if out else None, http=http, port=port)


if __name__ == "__main__":
    # The frozen DMG/DEB build enters here. Opened from Finder, the macOS app
    # shows its dialog instead of printing help to nowhere.
    from resurrector.core.invocation import restore_library_path
    from resurrector.desktop import launched_from_finder, run as run_app

    restore_library_path()
    if launched_from_finder():
        raise SystemExit(run_app())
    app()
