"""RosBag Resurrector CLI — Typer-based command line interface."""

from __future__ import annotations

import json
import shlex
import sys
from pathlib import Path
from typing import Annotated, Optional

import typer
from rich.console import Console
from rich.markup import escape as rich_escape

from resurrector.cli.app import App
from resurrector.cli.jsonout import emit_json, is_stdout, json_option, route_stdout_to_stderr
from resurrector.cli.undecodable import DECODERS_HELP, SKIP_HELP
from resurrector.cli.writing import writing
from resurrector.core.export import TENSORFLOW_WHERE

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
)
console = Console()
# Fatal errors go to stderr. A bridge launched from the dashboard has its
# stdout discarded and its stderr written to a log, and the dashboard
# quotes that log when the bridge dies during startup. soft_wrap keeps a
# long message on one line, since only the last line gets quoted.
err_console = Console(stderr=True, soft_wrap=True)


def _open_bag(path: Path):
    """``BagFrame(path)`` with its metadata read, or a one-line error on
    stderr and exit 1 when the path is missing, isn't a bag format, or
    isn't a readable bag (not an MCAP at all, cut off mid-write, or
    permission denied)."""
    import errno
    import struct

    from mcap.exceptions import McapError

    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.exceptions import ConversionError, UnreadableBagError

    try:
        bf = BagFrame(path)
        bf.metadata  # reads the MCAP summary, where an unreadable file fails
    except (FileNotFoundError, UnreadableBagError, ConversionError) as e:
        err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(1)
    except (NotImplementedError, ValueError) as e:
        # Already says what's wrong (an unsupported extension, a folder).
        err_console.print(f"[red]Can't read {rich_escape(str(path))}: {rich_escape(str(e))}[/red]")
        raise typer.Exit(1)
    except OSError as e:
        if e.errno == errno.EINVAL:
            # The reader seeks back from the end, past the start of a file
            # too short to be an MCAP.
            reason, what = _not_mcap_reason(e), path
        else:  # permission denied: name the file, which may be inside a bag folder
            reason, what = _os_reason(e), e.filename or path
        err_console.print(f"[red]Can't read {rich_escape(str(what))}: {rich_escape(reason)}[/red]")
        raise typer.Exit(1)
    except (McapError, struct.error) as e:
        err_console.print(
            f"[red]Can't read {rich_escape(str(path))}: {rich_escape(_not_mcap_reason(e))}[/red]"
        )
        raise typer.Exit(1)
    return bf


def _not_mcap_reason(e: BaseException) -> str:
    """Why a bag's bytes didn't parse, for the struct / MCAP errors the
    reader raises on a file that isn't an MCAP or was cut off mid-write."""
    from resurrector.core.exceptions import UnreadableBagError

    if isinstance(e, UnreadableBagError):
        return e.why
    return f"it isn't an MCAP file, or it was cut off mid-write ({str(e) or type(e).__name__})"


def _os_reason(e: OSError) -> str:
    """An OSError's cause in words: "permission denied", not
    "[Errno 13] Permission denied: '/abs/path'" (the caller names the path)."""
    if isinstance(e, IsADirectoryError):
        return "it's a folder"
    if isinstance(e, (FileExistsError, NotADirectoryError)):
        # mkdir(parents=True) met a file where a folder should be.
        return "part of that path is a file, not a folder"
    return e.strerror.lower() if e.strerror else str(e)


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
        p = Path(p)
        is_bag = is_bag_path(p)
        skipped += is_bag
        if on_skip is not None:
            on_skip(p, e)
        else:
            what = "" if is_bag else "folder "
            err_console.print(f"[yellow]Can't read {what}{rich_escape(str(p))}: "
                              f"{rich_escape(_os_reason(e))}. Skipped it.[/yellow]")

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


def _db_flag(db: Path | None) -> str:
    """`` --db PATH`` for a command the CLI suggests, so following the hint
    acts on the index this command used; "" for the default index."""
    return f" --db {shlex.quote(str(db))}" if db else ""


def _index_reason(path: Path, e: Exception) -> str:
    """Why DuckDB couldn't open the index at ``path``, and what to do."""
    from resurrector.ingest.indexer import index_holder

    if isinstance(e, OSError):
        return _os_reason(e)  # its folder couldn't be created
    msg = str(e)
    who = index_holder(e)
    if who:
        return (f"{who} has it open, such as resurrector watch or the dashboard. "
                f"Try again when it's done, or pass another index with --db.")
    if path.is_dir():
        return (f"it's a folder. Pass an index file with --db, "
                f"e.g. --db {shlex.quote(str(path / 'index.db'))}.")
    if "not a valid DuckDB database" in msg:
        return "it isn't a resurrector index. Pass another path with --db."
    return (msg.removeprefix("IO Error: ").splitlines() or [type(e).__name__])[0]


def _open_db(cls, db: Path | None, **options):
    """``cls(db)`` for an index class (BagIndex, DatasetManager), or a
    one-line error on stderr and exit 1 when its DuckDB file can't be
    opened: locked by another process, a folder, not a DuckDB file."""
    import duckdb

    from resurrector.core.paths import default_index_path

    try:
        return cls(db, **options) if db else cls(**options)
    except (duckdb.IOException, OSError) as e:
        path = Path(db) if db else default_index_path()
        err_console.print(
            f"[red]Can't open the index {rich_escape(str(path))}: "
            f"{rich_escape(_index_reason(path, e))}[/red]"
        )
        raise typer.Exit(1)


def _open_index(db: Path | None = None, wait_sec: float = 0.0):
    """The bag index at ``db`` (default: the user's), via :func:`_open_db`."""
    from resurrector.ingest.indexer import BagIndex

    return _open_db(BagIndex, db, wait_sec=wait_sec)


def _open_datasets(db: Path | None = None):
    """A DatasetManager on the index at ``db``, via :func:`_open_db`."""
    from resurrector.core.dataset import DatasetManager

    return _open_db(DatasetManager, db)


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


def _setup_logging(verbose: bool = False, log_file: str | None = None):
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


@app.command()
def scan(
    path: Annotated[Path, typer.Argument(
        help="Directory or file to scan for bag files. "
             "e.g. resurrector scan ~/recordings",
    )],
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db. e.g. --db /data/myindex.db",
    )] = None,
    verbose: Annotated[bool, typer.Option("--verbose", "-v",
        help="Enable verbose logging. e.g. -v",
    )] = False,
    log_file: Annotated[Optional[str], typer.Option("--log-file",
        help="Also write logs to a file. e.g. --log-file ./scan.log",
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

    Every bag is read to its end for its health score, so a damaged one is
    named here and stays out of the index. Ctrl+C stops the scan and keeps
    the bags indexed so far.

    Pre-builds the frame-offset cache for image topics during indexing,
    so the dashboard's ImageViewer and semantic search thumbnails are
    fast on the first access. Use --skip-frame-index to defer that work.

    Scanning doesn't make camera frames searchable. For `search-frames` and
    the dashboard's search, run `resurrector index-frames <path>` after it.
    """
    _setup_logging(verbose, log_file)
    import duckdb

    from resurrector.core.exceptions import bag_problem
    from resurrector.ingest.indexer import index_bag
    from resurrector.ingest.scanner import BAG_EXTENSIONS
    from resurrector.cli.formatters import create_progress

    files, skipped = _scan_path(path, full_hash=full_hash)
    if skipped and not files:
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

    index = _open_index(db)
    failed = skipped
    indexed = 0
    try:
        with create_progress() as progress:
            task = progress.add_task("Indexing bags...", total=len(files))
            for scanned_file in files:
                try:
                    index_bag(index, scanned_file, frame_offsets=not skip_frame_index)
                    indexed += 1
                except duckdb.InterruptException:  # DuckDB's own way of taking Ctrl+C
                    raise KeyboardInterrupt from None
                except Exception as e:
                    failed += 1
                    err_console.print(f"[red]Error indexing {rich_escape(scanned_file.path.name)}: "
                                      f"{rich_escape(bag_problem(e))}[/red]")
                progress.advance(task)
    except KeyboardInterrupt:
        index.close()
        console.print(f"[yellow]Stopped. Indexed {indexed} of {total_bags} bag(s); run it again for the rest.[/yellow]")
        raise typer.Exit(130)

    total = index.count()
    index.close()
    if failed == total_bags:
        # Nothing indexed: `resurrector scan x.mcap && ...` must not go on.
        raise typer.Exit(1)
    console.print(f"[green]Indexed {indexed} of {total_bags} bag(s). "
                  f"The index holds {total}.[/green]")


@app.command()
def info(
    path: Annotated[Path, typer.Argument(
        help="Path to a bag file (.mcap, .bag, or .db3). "
             "e.g. resurrector info experiment.mcap",
    )],
    json_output: Annotated[Optional[Path], json_option(
        "Write the summary as JSON instead of the table: the bag_summary agent "
        "tool's result, with health scores. e.g. --json info.json",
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
        emit_json(_info_payload(path)[0], json_output, "Bag info")
        return
    health = bf.health_report()
    print_bag_info(bf.metadata, health, recording_size(bf.path))
    info_note(bf.undecodable_topics())


def _info_payload(path: Path) -> tuple[dict, dict]:
    """``info --json``: the bag_summary tool's dict, with the bag's health
    score filled in (as the table shows it) and each listed topic's, held
    to the agent output budget as printed (indent 2), like a tool result.

    Returns the payload and the health_check result it used (quicklook
    adds its issues).
    """
    ctx = _tool_context()
    health = _tool_result("health_check", {"bag": str(path)}, ctx)
    summary = _tool_result("bag_summary", {"bag": str(path)}, ctx)
    summary["health_score"] = health["score"]
    summary.pop("health_hint", None)  # "run health_check": it just ran
    scores = health["topic_scores"]
    summary["topics"] = [{**t, "health_score": scores.get(t["topic"])} for t in summary["topics"]]
    return _fit_printed(summary), health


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

    limit = budget.max_bytes()
    before = {**(earlier or {}), **((payload.get("budget") or {}).get("trimmed") or {})}
    target = limit
    while True:
        out = budget.finalize(copy.deepcopy(payload), budget=target)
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
        help="Output format. 'rich' (default) for human-readable tables in "
             "the terminal; 'json' for machine-readable output (pipe-friendly, "
             "stable schema). e.g. -f json",
    )] = "rich",
    output: Annotated[Optional[Path], typer.Option("--output", "-o",
        help="Write the report to this path instead of stdout. Only used "
             "with --format json. e.g. -o report.json",
    )] = None,
    json_output: Annotated[Optional[Path], json_option(
        "Write the report as JSON to this path: the same report as "
        "--format json --output PATH.",
    )] = None,
):
    """Score every bag for data-quality issues — dropped messages, time gaps, anomalies.

    Each bag gets a 0-100 health score plus per-topic breakdowns and a
    list of specific findings: missing messages and time gaps, rate
    drops, out-of-order timestamps, topics that start late, end early or
    recorded nothing, and message-size anomalies. Times in the table are
    seconds from the bag's start. Use this before training to avoid
    feeding bad data into your model.

    Examples:
      Single bag, formatted for the terminal:
          resurrector health experiment.mcap

      Whole directory, machine-readable JSON output:
          resurrector health ./bags --json report.json

      JSON on stdout (same as --format json):
          resurrector health experiment.mcap --json -
    """
    from resurrector.cli.formatters import print_health_report
    from resurrector.core.exceptions import UnreadableBagError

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

    unreadable = 0
    if path.is_dir():
        files, unreadable = _scan_path(path)
        paths = [f.path for f in files]
    else:
        paths = [path]

    all_reports = {}
    for bag_path in paths:
        try:
            bf = _open_bag(bag_path)
        except typer.Exit:
            if not path.is_dir():
                raise
            # One bad bag in a directory doesn't stop the others' reports.
            unreadable += 1
            continue
        try:
            report = bf.health_report()
        except UnreadableBagError as e:  # damaged past its index
            err_console.print(f"[red]{rich_escape(str(e))}[/red]")
            unreadable += 1
            continue
        all_reports[str(bag_path)] = report

        if format == "rich":
            print_health_report(report, bag_path.name)
            if not bf.has_checksums:
                console.print("[dim]This file stores no checksums, so damage that only changes values "
                              "can't be detected.[/dim]")

    if format == "json":
        json_data = {}
        for bag_path_str, report in all_reports.items():
            json_data[bag_path_str] = {
                "score": report.score,
                "issues": [
                    {
                        "check": i.check_name,
                        "severity": i.severity.value,
                        "message": i.message,
                        "topic": i.topic,
                        "start_time": i.start_time_sec,
                    }
                    for i in report.issues
                ],
                "recommendations": report.recommendations,
                "topic_scores": {
                    k: v.score for k, v in report.topic_scores.items()
                },
            }
        # Not console.print: Rich wraps long lines (a long bag path key
        # broke the JSON when piped) and reads [brackets] as markup.
        emit_json(json_data, json_output, "Report")
    if unreadable:
        raise typer.Exit(1)


@app.command()
def qc(
    paths: Annotated[list[Path], typer.Argument(
        help="One or more bag files or directories. Directories are scanned "
             "recursively for .mcap. e.g. resurrector qc bag_a.mcap bag_b.mcap "
             "or resurrector qc /data/bags",
    )],
    json_output: Annotated[Optional[Path], json_option(
        "Write the QC report as JSON to this path (machine-readable, "
        "stable schema). Suitable for CI gating. e.g. --json qc.json.",
    )] = None,
    fail_on_error: Annotated[bool, typer.Option("--fail-on-error",
        help="Exit non-zero if the report contains any 'error'-severity "
             "issues, or if no bag was found to check. Useful for CI "
             "pipelines. e.g. --fail-on-error",
    )] = False,
    anomalies: Annotated[bool, typer.Option("--anomalies",
        help="Also run relative cross-bag outlier detection and rank the "
             "fleet 'most suspicious first'. Needs >=3 bags. e.g. --anomalies",
    )] = False,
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
    from resurrector.core.qc import run_qc
    from rich.table import Table

    report = run_qc(paths, detect_anomalies=anomalies)

    if json_output:
        emit_json(report.to_dict(), json_output, "QC report")
    else:
        # Render to console
        console.print(
            f"\n[bold]Bag-side QC: {report.n_bags} bag(s)[/bold]  "
            f"[red]{report.n_errors} error(s)[/red]  "
            f"[yellow]{report.n_warnings} warning(s)[/yellow]\n"
        )
        # Per-bag summary
        if report.bags:
            table = Table(title="Per-bag")
            table.add_column("Bag")
            table.add_column("Score", justify="right")
            table.add_column("Duration", justify="right")
            table.add_column("Messages", justify="right")
            table.add_column("Topics", justify="right")
            table.add_column("Issues", justify="right")
            for b in report.bags:
                score_color = "green" if b.health_score >= 80 else (
                    "yellow" if b.health_score >= 50 else "red"
                )
                table.add_row(
                    Path(b.bag_path).name,
                    f"[{score_color}]{b.health_score}[/{score_color}]",
                    f"{b.duration_sec:.1f}s",
                    f"{b.message_count:,}",
                    str(b.n_topics),
                    str(len(b.issues)),
                )
            console.print(table)

        # Anomaly ranking (only populated with --anomalies)
        if report.anomaly_ranking:
            console.print("\n[bold]Most suspicious bags[/bold] [dim](relative outliers)[/dim]")
            ranked = [r for r in report.anomaly_ranking if r["score"] > 0]
            if not ranked:
                console.print("  [green]No relative outliers — the fleet looks consistent.[/green]")
            for r in ranked[:10]:
                console.print(
                    f"  [yellow]{r['score']}×[/yellow] {rich_escape(r['name'])} "
                    f"[dim]{rich_escape('; '.join(r['reasons'][:3]))}"
                    f"{'...' if len(r['reasons']) > 3 else ''}[/dim]"
                )
        elif anomalies:
            console.print(
                "\n[dim]Anomaly detection needs >=3 readable bags; "
                "skipped.[/dim]"
            )

        # Fleet issues
        if report.fleet_issues:
            console.print("\n[bold]Cross-bag findings[/bold]")
            for issue in report.fleet_issues:
                color = {"error": "red", "warning": "yellow", "info": "cyan"}[issue.severity]
                # rich_escape protects against topic / message strings that
                # contain brackets (e.g. /camera/compressed) being mis-parsed
                # as markup tags
                topic_str = (
                    f" \\[{rich_escape(issue.topic)}]" if issue.topic else ""
                )
                console.print(
                    f"  [{color}]{issue.severity.upper()}[/{color}] "
                    f"\\[{rich_escape(issue.code)}]{topic_str} "
                    f"{rich_escape(issue.message)}"
                )

        # Per-bag issues
        any_bag_issues = any(b.issues for b in report.bags)
        if any_bag_issues:
            console.print("\n[bold]Per-bag findings[/bold]")
            for b in report.bags:
                if not b.issues:
                    continue
                console.print(f"\n  [dim]{Path(b.bag_path).name}[/dim]")
                # Topics that recorded nothing share a line: a robot stack has dozens.
                notes: dict[tuple[str, str], list[str]] = {}
                for issue in b.lines:
                    if issue.severity == "info" and issue.topic:
                        notes.setdefault((issue.code, issue.message), []).append(issue.topic)
                        continue
                    color = {"error": "red", "warning": "yellow", "info": "cyan"}[issue.severity]
                    topic_str = (
                        f" \\[{rich_escape(issue.topic)}]" if issue.topic else ""
                    )
                    console.print(
                        f"    [{color}]{issue.severity.upper()}[/{color}] "
                        f"\\[{rich_escape(issue.code)}]{topic_str} "
                        f"{rich_escape(issue.message)}"
                    )
                for (code, message), topics in notes.items():
                    console.print(f"    [cyan]INFO[/cyan] \\[{rich_escape(code)}] "
                                  f"\\[{rich_escape(', '.join(topics))}] {rich_escape(message)}")
            if any(len(b.lines) < len(b.issues) for b in report.bags):
                console.print("\n  [dim]One line per topic and check. --json lists every issue.[/dim]")

        if not report.all_issues:
            console.print("[green]No issues found across the fleet.[/green]")

    if fail_on_error and report.n_errors > 0:
        raise typer.Exit(code=1)
    if fail_on_error and report.n_bags == 0:
        # An artifact step that fetched nothing, or a wrong folder: a gate
        # that checked nothing must not pass.
        where = ", ".join(str(p) for p in paths)
        err_console.print(f"[red]No .mcap bags found in {rich_escape(where)}, so nothing was checked.[/red]")
        raise typer.Exit(code=1)


@app.command(name="list")
def list_bags(
    after: Annotated[Optional[str], typer.Option(
        help="Show only bags recorded after this date (YYYY-MM-DD). "
             "e.g. --after 2026-04-01",
    )] = None,
    before: Annotated[Optional[str], typer.Option(
        help="Show only bags recorded before this date (YYYY-MM-DD). "
             "e.g. --before 2026-04-30",
    )] = None,
    has_topic: Annotated[Optional[str], typer.Option("--has-topic",
        help="Show only bags that contain this topic name (exact match). "
             "e.g. --has-topic /imu/data",
    )] = None,
    min_health: Annotated[Optional[int], typer.Option("--min-health",
        help="Show only bags with a health score >= this value (0-100). "
             "Useful for filtering down to clean training data. "
             "e.g. --min-health 80",
    )] = None,
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db. e.g. --db /data/myindex.db",
    )] = None,
    json_output: Annotated[Optional[Path], json_option(
        "Write the list as JSON: per bag its path, duration, start, size, "
        "counts, health score and tags. e.g. --json bags.json",
    )] = None,
):
    """List bags in the index, optionally filtered by date, topic, or health score.

    Filters compose with AND — passing --after, --has-topic, and
    --min-health together returns bags matching all three. Shows the 100
    most recent matches.

    Examples:
      Everything in the index:
          resurrector list

      Recent clean bags with IMU data:
          resurrector list --after 2026-01-01 --has-topic /imu/data --min-health 80

      As JSON on stdout:
          resurrector list --has-topic /imu/data --json -
    """
    from resurrector.cli.formatters import print_bag_list

    index = _open_index(db)
    # One more than the table shows, so the JSON can say there are more.
    bags = index.list_bags(
        after=after,
        before=before,
        has_topic=has_topic,
        min_health=min_health,
        limit=LIST_LIMIT + 1 if json_output is not None else LIST_LIMIT,
    )
    index.close()
    if json_output is not None:
        emit_json(_list_payload(bags), json_output, "Bag list")
        return
    print_bag_list(bags)


LIST_LIMIT = 100  # rows `resurrector list` shows (the index's list_bags default)


def _list_payload(bags: list[dict]) -> dict:
    """``list --json``: one entry per bag, keyed like find_bags entries."""
    from datetime import datetime, timezone

    def utc(ns):
        return None if ns is None else datetime.fromtimestamp(ns / 1e9, tz=timezone.utc).isoformat()

    entries = [{
        "id": b["id"],
        "path": b["path"],
        "format": b.get("format"),
        "size_bytes": b.get("size_bytes"),
        "start_utc": utc(b.get("start_time_ns")),
        "start_ns": b.get("start_time_ns"),
        "duration_sec": b.get("duration_sec"),
        "message_count": b.get("message_count"),
        "topic_count": len(b.get("topics", [])),
        "health_score": b.get("health_score"),
        "tags": [f"{t['key']}:{t['value']}" for t in b.get("tags", [])],
    } for b in bags[:LIST_LIMIT]]
    payload: dict = {"bags": entries, "count": len(entries)}
    if len(bags) > LIST_LIMIT:
        payload["truncated"] = True
        payload["hint"] = (f"Showing the {LIST_LIMIT} most recent matches. Narrow with "
                           f"--after, --before, --has-topic or --min-health.")
    return payload


@app.command(epilog=(
    "Format support note: lerobot needs `[lerobot]` (Python 3.12+); zarr/rlds "
    "need `pip install 'rosbag-resurrector[all-exports]'`. rlds also needs "
    f"tensorflow, which the extra installs on {TENSORFLOW_WHERE}."
))
def export(
    ctx: typer.Context,
    path: Annotated[Optional[Path], typer.Argument(
        help="Path to a bag file (.mcap). Not needed with --list-presets. "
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
        help="Output directory. Created if missing. Exporting into it again "
             "replaces what the earlier export wrote (lerobot: it can't hold "
             "files of your own). e.g. -o ./training_data",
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
    downsample: Annotated[Optional[float], typer.Option("--downsample",
        help="Resample to this rate in Hz before writing. Overrides the "
             "preset's downsample_hz if --preset is set. For lerobot this is "
             "the dataset fps, rounded to an integer (default 30). "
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
    overwrite: Annotated[bool, typer.Option("--overwrite",
        help="When the output directory holds an earlier export with files this "
             "one doesn't write (a split it no longer has), remove them instead "
             "of stopping. Never removes files no export wrote. e.g. --overwrite",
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
    """Export bag data to ML-ready formats — Parquet, HDF5, NumPy, Zarr, LeRobot, RLDS.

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
    from resurrector.core.export import PRESETS, ExportError

    # --list-presets short-circuits to a table dump and exits
    if list_presets_flag and json_output is not None:
        from dataclasses import asdict

        emit_json({"presets": [asdict(p) for p in PRESETS.values()]}, json_output, "Presets")
        raise typer.Exit()
    if list_presets_flag:
        from rich.table import Table
        t = Table(title="Export presets", show_header=True, header_style="bold")
        t.add_column("Name", style="cyan", no_wrap=True)
        t.add_column("Format")
        t.add_column("Sync")
        t.add_column("Hz")
        t.add_column("Topics")
        t.add_column("Description", style="dim", max_width=44)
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
                "`resurrector doctor` checks this machine.[/dim]",
                soft_wrap=True,
            )
        raise typer.Exit()

    if path is None:
        ctx.fail("Missing argument 'PATH'. e.g. resurrector export run.mcap --preset lerobot")

    from resurrector.cli import undecodable
    from resurrector.core.exceptions import ResurrectorError, UndecodableTopicError

    bf = _open_bag(path)
    if start is not None or end is not None:
        try:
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
            try:
                split_dict[k.strip()] = float(v.strip())
            except ValueError:
                err_console.print(f"[red]--split {rich_escape(repr(item))}: ratio must be numeric[/red]")
                raise typer.Exit(2)

    # Errors go to stderr, unwrapped: an ExportError has one failed column
    # per line, which hard wrapping at 80 columns would break up.
    # An undecodable topic is raised before anything is written, so asking
    # and then exporting again is safe.
    skip, left_out = False, []
    with writing(output, "Export"):
        try:
            while True:
                try:
                    with undecodable.own_note():
                        result_path = bf.export(
                            topics=topics,
                            format=format,
                            output=str(output),
                            sync=do_sync,
                            sync_method=sync_method,
                            downsample_hz=downsample,
                            preset=preset,
                            split=split_dict,
                            split_strategy=split_strategy,
                            task=task,
                            action_topics=action_topic,
                            skip_undecodable=skip,
                            overwrite=overwrite,
                        )
                    break
                except UndecodableTopicError as e:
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
        except (ValueError, FileExistsError, NotImplementedError, ResurrectorError) as e:
            _export_failed(e)

    if left_out:
        undecodable.left_out_note(left_out)  # stderr with --json -
    if json_output is not None:
        emit_json(_export_payload(bf, Path(result_path), format, preset, split_dict, left_out),
                  json_output, "Export summary")
        return
    console.print(f"[green]Exported to {result_path}[/green]")
    if preset:
        console.print(f"[dim]Used preset: {preset}[/dim]")
    if split_dict:
        names = ", ".join(split_dict.keys())
        console.print(f"[dim]Split ({split_strategy}): {names}[/dim]")


def _export_failed(e: Exception) -> None:
    """An export's own error as one line, exit 1. An ``OSError`` from the
    system (a file where the folder should be) is left to :func:`writing`."""
    if isinstance(e, OSError) and e.errno is not None:
        raise e
    err_console.print(f"[red]Export failed: {rich_escape(str(e))}[/red]")
    raise typer.Exit(1)


def _export_payload(bf, result: Path, format: Optional[str], preset: Optional[str],
                    split: Optional[dict], left_out: list) -> dict:
    """``export --json``: keyed like the export agent tool's result (bag,
    format, path, files, files_total, bytes), plus the preset, the split,
    the topics left out (undecodable, or no messages to write) and the fields
    the format can't hold.
    ``files`` and ``bytes`` count what this run wrote."""
    from resurrector.agent import budget
    from resurrector.agent.tools import EXPORT_FILE_CAP, TOPIC_CAP
    from resurrector.core.export import fields_left_out, resolve_preset
    from resurrector.core.output_folder import read_listing

    listing = read_listing(result)
    found = sorted((name, size) for name, (size, _) in listing["files"].items())
    files, meta = budget.cap_list([{"file": f, "bytes": n} for f, n in found], EXPORT_FILE_CAP,
                                  hint="The folder holds the rest.")
    format = resolve_preset(preset, format=format)["format"]  # what was written, preset or not
    fields = [{"topic": t, "fields": list(names)} for t in listing["topics"]
              if (names := fields_left_out(bf[t], format))]
    skipped = [{"topic": t.topic, "message_type": t.message_type, "reason": t.reason} for t in left_out]
    skipped += [{"topic": s["topic"], "message_type": bf[s["topic"]].message_type, **s}
                for s in listing.get("skipped_topics", [])]
    return {
        "bag": str(bf.path.resolve()), "format": format, "preset": preset,
        "path": str(result.resolve()), "files": files, "files_total": meta["total"],
        "bytes": sum(n for _, n in found),
        "split": split,
        "skipped_topics": skipped,
        "fields_left_out": budget.cap_list(fields, TOPIC_CAP, hint="")[0],
    }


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
    `dataset_config.json` goes up with bag names in place of their paths.

    The published page documents the sensor inventory, topic list, and data
    quality so consumers can judge the dataset before training — and credits
    rosbag-resurrector.

    Needs the publish extra:  `pip install 'rosbag-resurrector[publish]'`

    Examples:
      Preview the card without uploading:
          resurrector publish ./datasets/pick-place/1.0 --repo-id me/pick-place --dry-run

      Publish for real:
          resurrector publish ./datasets/pick-place/1.0 --repo-id me/pick-place
    """
    from resurrector.core.exceptions import InvalidRepoIdError, PublishError
    from resurrector.core.publish import check_repo_id, publish_dataset, read_dataset_config

    if not dataset_dir.is_dir():
        console.print(f"[red]Not a directory: {dataset_dir}[/red]")
        raise typer.Exit(1)
    try:
        check_repo_id(repo_id)
    except InvalidRepoIdError as e:
        err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(2)

    # Optional QC pass over the source bags, if the config records them.
    qc_summary = None
    if qc:
        bag_paths = []
        try:
            cfg, _ = read_dataset_config(dataset_dir)
            # bag_refs are {path: ...} dicts (dataset export); plain path
            # strings are accepted for hand-written configs.
            raw_refs = cfg.get("bag_refs") or []
            candidates = [
                r.get("path") if isinstance(r, dict) else r
                for r in raw_refs
            ]
            bag_paths = [c for c in candidates if c and Path(c).exists()]
        except Exception:
            bag_paths = []
        if bag_paths:
            from resurrector.core.qc import run_qc
            report = run_qc(bag_paths)
            qc_summary = report.to_dict()
            console.print(
                f"[dim]QC: {report.n_errors} error(s), "
                f"{report.n_warnings} warning(s) across {report.n_bags} bag(s)[/dim]"
            )
        else:
            console.print("[dim]QC skipped — no resolvable source bags in config.[/dim]")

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
            f"[yellow]Dry run[/yellow] — card written to {result.card_path}. "
            f"{result.n_files} file(s) would upload to {result.url}"
        )
        for name in result.files[:20]:
            note = "  (with bag names in place of paths)" if name == "dataset_config.json" else ""
            console.print(f"[dim]  {rich_escape(name)}{note}[/dim]", soft_wrap=True)
        if result.n_files > 20:
            console.print(f"[dim]  and {result.n_files - 20} more[/dim]")
    else:
        console.print(f"[green]Published {result.n_files} file(s) → {result.url}[/green]")


@app.command()
def benchmark(
    bag: Annotated[Path, typer.Argument(
        help="Bag to benchmark. e.g. resurrector benchmark run_043.mcap",
    )],
    metrics: Annotated[Path, typer.Option("--metrics",
        help="JSON metric-spec file: a list of {name, direction, tolerance}. "
             "name is a metric id like 'rate:/imu/data' or 'health_score'; "
             "direction is lower_is_better|higher_is_better|stable. "
             "e.g. --metrics metrics.json",
    )],
    baseline: Annotated[Optional[Path], typer.Option("--baseline",
        help="JSON baseline file mapping metric name -> value. Regressions "
             "are measured against this. e.g. --baseline baseline.json",
    )] = None,
    update_baseline: Annotated[bool, typer.Option("--update-baseline",
        help="Write the current metric values to the --baseline path and exit "
             "(captures a new baseline). e.g. --update-baseline",
    )] = False,
    json_output: Annotated[Optional[Path], json_option(
        "Write the benchmark report as JSON. e.g. --json bench.json.",
    )] = None,
    fail_on_regression: Annotated[bool, typer.Option("--fail-on-regression",
        help="Exit non-zero if any metric regressed past its tolerance. "
             "The CI gate. e.g. --fail-on-regression",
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

    Examples:
      Capture a baseline:
          resurrector benchmark good.mcap --metrics metrics.json --baseline baseline.json --update-baseline

      Gate a candidate in CI:
          resurrector benchmark candidate.mcap --metrics metrics.json --baseline baseline.json --fail-on-regression
    """
    from resurrector.core.benchmark import (
        load_specs, run_benchmark, capture_baseline, UnknownMetricError,
    )
    from rich.table import Table

    try:
        specs = load_specs(metrics)
    except (ValueError, OSError) as e:
        console.print(f"[red]Bad metrics spec: {rich_escape(str(e))}[/red]")
        raise typer.Exit(1)

    # Capture-baseline mode: compute current values, write them, exit.
    if update_baseline:
        if baseline is None:
            console.print("[red]--update-baseline requires --baseline <path>[/red]")
            raise typer.Exit(1)
        try:
            values = capture_baseline(bag, specs)
        except UnknownMetricError as e:
            console.print(f"[red]Metric error: {rich_escape(str(e))}[/red]")
            raise typer.Exit(1)
        baseline.write_text(json.dumps(values, indent=2))
        console.print(f"[green]Baseline ({len(values)} metrics) written to {baseline}[/green]")
        if json_output:  # no report to write: the values just captured
            emit_json({"baseline": str(baseline), "metrics": values}, json_output, "Baseline")
        return

    baseline_values = None
    if baseline is not None and baseline.exists():
        baseline_values = json.loads(baseline.read_text())

    from resurrector.cli import undecodable
    from resurrector.core.exceptions import UndecodableTopicError

    undecodable.load_paths(decoders)
    while True:
        try:
            report = run_benchmark(bag, specs, baseline_values)
            break
        except UnknownMetricError as e:
            console.print(f"[red]Metric error: {rich_escape(str(e))}[/red]")
            raise typer.Exit(1)
        except UndecodableTopicError as e:
            undecodable.ask(e.topics, can_skip=False)

    if json_output:
        emit_json(report.to_dict(), json_output, "Benchmark report")
    else:
        table = Table(title=f"Benchmark: {bag.name}")
        table.add_column("Metric")
        table.add_column("Current", justify="right")
        table.add_column("Baseline", justify="right")
        table.add_column("Δ%", justify="right")
        table.add_column("Status")
        for c in report.checks:
            base_str = "—" if c.baseline is None else f"{c.baseline:.3g}"
            pct_str = "—" if c.delta_pct is None else f"{c.delta_pct * 100:+.1f}%"
            status = (
                "[red]REGRESSED[/red]" if c.regressed
                else ("[dim]baseline set[/dim]" if c.baseline is None else "[green]ok[/green]")
            )
            table.add_row(c.name, f"{c.current:.3g}", base_str, pct_str, status)
        console.print(table)
        if report.regressed:
            console.print(f"\n[red]{report.n_regressions} metric(s) regressed.[/red]")
        else:
            console.print("\n[green]No regressions.[/green]")

    if fail_on_regression and report.regressed:
        raise typer.Exit(code=1)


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
        "changes, duration + message deltas. e.g. --json diff.json.",
    )] = None,
    fail_on_change: Annotated[bool, typer.Option("--fail-on-change",
        help="Exit non-zero if any change is detected: a topic added or "
             "removed, a type, schema or rate change, or any change in a "
             "topic's message count, so two healthy runs of different "
             "length fail it. A CI gate for fixed-length or replayed runs. "
             "e.g. --fail-on-change",
    )] = False,
):
    """Compare topic lists, message counts, and durations across two bags.

    Useful for "did this run record what the previous run did?" sanity
    checks and for diagnosing setup drift between recordings (a topic
    silently dropped, a frequency change, a duration mismatch).

    With **--json** you get a machine-readable structured diff (the same
    shape the dashboard's /api/diff endpoint returns); with
    **--fail-on-change** the command becomes a CI gate.

    For visual / numeric trace overlays, use the dashboard's Compare or
    Cross-bag Overlay pages instead.

    Examples:
      Human-readable table:
          resurrector diff baseline.mcap experiment.mcap

      CI gate that the recording shape stays stable:
          resurrector diff baseline.mcap candidate.mcap --fail-on-change
    """
    from resurrector.core.bag_diff import diff_bags

    _open_bag(bag1)
    _open_bag(bag2)
    # --json / --fail-on-change use the structured engine; the default
    # human view keeps the existing rich-table formatter unchanged.
    if json_output is not None or fail_on_change:
        result = diff_bags(bag1, bag2)
        if json_output is not None:
            emit_json(result.to_dict(), json_output, "Diff")
        else:
            from resurrector.cli.formatters import print_diff
            from resurrector.ingest.parser import parse_bag
            print_diff(parse_bag(bag1).get_metadata(), parse_bag(bag2).get_metadata())
        if fail_on_change and result.has_changes:
            raise typer.Exit(code=1)
        return

    from resurrector.ingest.parser import parse_bag
    from resurrector.cli.formatters import print_diff

    parser1 = parse_bag(bag1)
    parser2 = parse_bag(bag2)
    print_diff(parser1.get_metadata(), parser2.get_metadata())


# report --json lists at most this many active topics, health issues,
# probable-cause reasons and baseline-diff entries (each with its total); the
# report file has all of them. 30, as explain_window: a 240-topic, 480-issue
# bag prints about 16 KB (40 KB at 50, 186 KB for `health --json -`).
REPORT_JSON_CAP = 30


def _report_payload(bag: Path, out_path: Path, result) -> dict:
    """``report --json``: the report's sections, minus the image. Lists are
    capped at :data:`REPORT_JSON_CAP` (topics most active first, issues
    errors first), each followed by ``<key>_total`` and, when cut, a
    ``<key>_hint``."""
    from resurrector.agent import budget
    from resurrector.core.invocation import command_line

    one_topic = (f"`{command_line('tool', 'health_check', '--bag', str(bag), '--topics', 'TOPIC')}` lists one "
                 "topic's issues; the report file has all of them.")
    hints = {
        "topics": "The report file lists every active topic; a narrower window lists fewer.",
        "health_issues": one_topic,
        "probable_cause_reasons": one_topic,
        "topic_changes": "The report file lists every change; `resurrector diff A B --json FILE` writes them.",
    }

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
    if isinstance(sections.get("diff"), dict):
        sections["diff"] = dict(sections["diff"])
        for key in ("topics_added", "topics_removed", "topic_changes"):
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
    where = f"This bag runs from 0 to {dur:.3f} s."
    if not (math.isfinite(start) and math.isfinite(end_sec)):
        problem = "start and end must be finite numbers of seconds."
    elif start < 0 or end_sec < 0:
        problem = "start and end are seconds from the bag's first message and can't be negative."
    elif start > dur:
        problem = f"start ({start} s) is after the bag ends ({dur:.3f} s)."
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
    bag: Annotated[Path, typer.Argument(
        help="Bag file to report on. e.g. experiment.mcap",
    )],
    start: Annotated[float, typer.Option("--start", "-s",
        help="Window start, seconds from bag start. e.g. --start 12.5")] = 0.0,
    end: Annotated[Optional[float], typer.Option("--end", "-e",
        help="Window end, seconds. Defaults to bag end. e.g. --end 18.0")] = None,
    output: Annotated[Optional[Path], typer.Option("--output", "-o",
        help="Write the report here. Extension picks the format (.html / .md). "
             "e.g. -o incident.html")] = None,
    fmt: Annotated[Optional[str], typer.Option("--format",
        help="html or md, for an --output whose name doesn't say (default html). "
             "e.g. --format md")] = None,
    baseline: Annotated[Optional[Path], typer.Option("--baseline",
        help="A known-good bag to diff against. Adds a 'diff vs baseline' "
             "section. e.g. --baseline good_run.mcap")] = None,
    use_llm: Annotated[bool, typer.Option("--llm",
        help="Use the AI copilot for the narrative (needs [copilot] + "
             "ANTHROPIC_API_KEY). Falls back to rule-based otherwise.")] = False,
    json_output: Annotated[Optional[Path], json_option(
        "Also write the report's findings as JSON: the window, the probable "
        "cause and why, per-topic activity, health issues, the baseline diff "
        "and the report's path. e.g. --json incident.json",
    )] = None,
):
    """Generate a shareable incident report for a time window.

    Brush a bad window in the dashboard (or pick one from `qc --anomalies`),
    then produce a single self-contained HTML (or Markdown) report: the
    grounded evidence table, health findings, a per-topic activity chart, an
    optional camera thumbnail, an optional diff vs a known-good baseline, and
    a probable-cause verdict (known / likely / unknown).

    The HTML is self-contained (inline CSS/SVG/base64) — drop it in a Slack
    thread, a GitHub issue, or an email and it just works.

    Examples:
      Whole-bag HTML report:
          resurrector report run.mcap -o incident.html

      A specific bad window, with a baseline diff:
          resurrector report run.mcap -s 12 -e 18 --baseline good.mcap -o incident.html

      Markdown for a GitHub issue:
          resurrector report run.mcap -s 12 -e 18 -o incident.md

      The findings as JSON on stdout (the report file is still written):
          resurrector report run.mcap -s 12 -e 18 -o incident.html --json -
    """
    from resurrector.core.report import generate_incident_report

    bf = _open_bag(bag)
    if baseline is not None:
        _open_bag(baseline)
    end_sec = _report_window(bf.metadata.duration_sec, start, end)

    if fmt not in (None, "html", "md"):
        err_console.print(f"[red]Unknown report format {rich_escape(repr(fmt))}. Use html or md.[/red]")
        raise typer.Exit(2)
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
    out_path = output or Path(f"{bag.stem}_incident.{resolved_fmt}")

    with writing(out_path, "Report"):
        result = generate_incident_report(
            bag, start, end_sec, output_path=out_path, fmt=resolved_fmt,
            baseline_bag=baseline, use_llm=use_llm,
        )
    if use_llm and result.sections["narrative_source"] != "llm":
        err_console.print(f"[yellow]The report's text is the rule-based one: {rich_escape(_no_copilot_reason())}"
                          f"[/yellow]")
    cause_color = {"known": "red", "likely": "yellow", "unknown": "dim"}[result.probable_cause]
    console.print(
        f"[green]Report written to {out_path}[/green]  "
        f"probable cause: [{cause_color}]{result.probable_cause}[/{cause_color}]"
    )
    if json_output is not None:
        emit_json(_report_payload(bag, Path(out_path), result), json_output, "Report findings")


def _no_copilot_reason() -> str:
    """Why ``report --llm`` got no answer from the AI copilot."""
    import importlib.util
    import os

    if importlib.util.find_spec("anthropic") is None:
        from resurrector.core.exceptions import MissingExtraError

        return str(MissingExtraError("copilot", "--llm"))
    if not os.environ.get("ANTHROPIC_API_KEY"):
        return "--llm needs ANTHROPIC_API_KEY to be set."
    return "the AI copilot's request failed. Check your network and ANTHROPIC_API_KEY."


# Bag Contracts — versioned 'what a good run looks like' spec, enforced in CI.
contract_app = App(help="Author + enforce bag contracts (CI-friendly).")
app.add_typer(contract_app, name="contract")


@contract_app.command("init")
def contract_init(
    bags: Annotated[list[Path], typer.Argument(
        help="One or more known-good bags (or directories). The contract is "
             "inferred from these. e.g. resurrector contract init good_*.mcap",
    )],
    output: Annotated[Path, typer.Option("--output", "-o",
        help="Where to write the contract. .yaml (needs pyyaml) or .json. "
             "e.g. -o contract.yaml")] = Path("contract.yaml"),
    tolerance: Annotated[float, typer.Option("--rate-tolerance",
        help="Widen inferred rate ranges by this fraction (0.2 = ±20%).")] = 0.2,
):
    """Infer a contract from known-good bags.

    A topic is required if it recorded messages in every input bag (a
    channel declared with no messages isn't required); its rate range is
    the observed [min, max] widened by --rate-tolerance. Required TF frames
    are those present in every bag. Edit the output by hand, commit it, and
    enforce with `resurrector contract check` in CI.
    """
    from resurrector.core.contract import infer_contract, save_contract

    resolved: list[Path] = []
    for b in bags:
        resolved.extend(sorted(b.rglob("*.mcap")) if b.is_dir() else [b])
    if not resolved:
        console.print("[red]No bags found.[/red]")
        raise typer.Exit(code=1)

    c = infer_contract(resolved, rate_tolerance=tolerance)
    if not c.topics and not c.tf_frames:
        err_console.print("[yellow]No topic recorded messages in every bag, so this contract requires "
                          "nothing; `contract check` refuses it until you add a topic.[/yellow]")
    try:
        save_contract(c, output)
    except RuntimeError as e:
        console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(code=1)
    console.print(
        f"[green]Contract written to {output}[/green] — "
        f"{len(c.topics)} topic(s), {len(c.tf_frames)} required TF frame(s), "
        f"inferred from {len(resolved)} bag(s)."
    )


@contract_app.command("check")
def contract_check(
    bag: Annotated[Path, typer.Argument(help="Bag to validate. e.g. candidate.mcap")],
    contract_path: Annotated[Path, typer.Option("--contract", "-c",
        help="Contract file (.yaml / .json). e.g. -c contract.yaml")] = Path("contract.yaml"),
    json_output: Annotated[Optional[Path], json_option(
        "Write the result as JSON. e.g. --json result.json.")] = None,
    fail_on_violation: Annotated[bool, typer.Option("--fail-on-violation",
        help="Exit non-zero if any violation is found. The CI gate.")] = False,
):
    """Validate a bag against a contract.

    Reports every violation (missing topic, a topic with no messages, wrong
    type, rate out of range or too few messages for a rate, missing TF
    frame). With --fail-on-violation it's a CI gate: exit 1 on a violation.
    A contract that can't be used (missing, not valid JSON/YAML, an unknown
    key such as a misspelled rule, a rate that isn't a number) is a one-line
    error and exit 2, so a broken contract never passes as a clean bag.

    Example:
        resurrector contract check candidate.mcap -c contract.yaml --fail-on-violation
    """
    from resurrector.core.contract import load_contract, check_contract
    from resurrector.core.exceptions import ContractError
    from rich.markup import escape as rich_escape

    if not contract_path.exists():
        err_console.print(f"[red]Contract not found: {rich_escape(str(contract_path))}[/red]")
        raise typer.Exit(code=2)

    try:
        contract = load_contract(contract_path)
    except (ContractError, RuntimeError) as e:
        err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(code=2)
    result = check_contract(bag, contract)

    if json_output is not None:
        emit_json(result.to_dict(), json_output, "Result")
    elif result.passed:
        console.print(f"[green]PASS[/green] {bag.name} satisfies {contract_path.name}")
    else:
        console.print(
            f"[red]FAIL[/red] {bag.name}: {len(result.violations)} violation(s)"
        )
        for v in result.violations:
            topic_str = f" \\[{rich_escape(v.topic)}]" if v.topic else ""
            console.print(
                f"  [red]{rich_escape(v.code)}[/red]{topic_str} "
                f"{rich_escape(v.message)}"
            )

    if fail_on_violation and not result.passed:
        raise typer.Exit(code=1)


@app.command()
def tag(
    path: Annotated[Path, typer.Argument(
        help="Path to an indexed bag file. "
             "e.g. resurrector tag experiment.mcap --add task:pick_and_place",
    )],
    add: Annotated[Optional[list[str]], typer.Option("--add",
        help="Tag to add, in `key:value` form. Pass --add multiple times to "
             "add several tags at once. Tags are stored in the index and can "
             "be filtered on later (dashboard Library page, custom queries). "
             "e.g. --add task:pick_and_place --add robot:digit",
    )] = None,
    remove: Annotated[Optional[list[str]], typer.Option("--remove",
        help="Tag to remove. Use `key` alone to remove every value for that "
             "key, or `key:value` to remove a specific entry. Pass --remove "
             "multiple times to remove several. "
             "e.g. --remove task  or  --remove task:pick_and_place",
    )] = None,
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db. e.g. --db /data/myindex.db",
    )] = None,
):
    """Add or remove tags on an indexed bag for later filtering / organization.

    Tags are simple key:value pairs (free-form strings). After tagging,
    tagged bags surface in `resurrector list --has-topic` filters and the
    dashboard's Library page filter chips. Without --add or --remove,
    just shows the bag's current tags.

    Preconditions:
      The bag must already be in the index (`resurrector scan ...` first).

    Examples:
      resurrector tag bag.mcap --add task:pick_and_place --add robot:digit
      resurrector tag bag.mcap --remove task          # remove all task tags
      resurrector tag bag.mcap                        # show current tags
    """

    index = _open_index(db)
    bag = index.get_bag_by_path(path.resolve())
    if bag is None:
        scan_cmd = f"resurrector scan {shlex.quote(str(path))}{_db_flag(db)}"
        err_console.print(f"[red]Bag not found in index. Run {rich_escape(scan_cmd)} first.[/red]")
        index.close()
        raise typer.Exit(1)

    bag_id = bag["id"]

    if add:
        for tag_str in add:
            key, _, value = tag_str.partition(":")
            index.add_tag(bag_id, key, value)
            console.print(f"[green]Added tag: {tag_str}[/green]")

    if remove:
        for tag_str in remove:
            key, _, value = tag_str.partition(":")
            index.remove_tag(bag_id, key, value if value else None)
            console.print(f"[yellow]Removed tag: {tag_str}[/yellow]")

    # Show current tags
    bag = index.get_bag(bag_id)
    tags = bag.get("tags", [])
    if tags:
        # Pre-format outside the f-string so older Pythons (PEP 701 < 3.12)
        # don't choke on nested same-style quotes.
        tag_pairs = ", ".join("{}:{}".format(t["key"], t["value"]) for t in tags)
        console.print(f"Current tags: {tag_pairs}")
    else:
        console.print("[dim]No tags.[/dim]")

    index.close()


@app.command()
def quicklook(
    path: Annotated[Path, typer.Argument(
        help="Path to a bag file (.mcap, .bag, or .db3). "
             "e.g. resurrector quicklook experiment.mcap",
    )],
    json_output: Annotated[Optional[Path], json_option(
        "Write the overview as JSON: info's JSON plus each topic's group, the "
        "health issues (most severe first) and the top recommendations. "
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
    from resurrector.core.topic_groups import classify_topics
    from rich.panel import Panel
    from rich.table import Table
    from rich.text import Text
    from resurrector.cli.formatters import health_badge, format_size
    from resurrector.cli.undecodable import info_note, load_paths
    from resurrector.ingest.scanner import recording_size

    load_paths(decoders)
    bf = _open_bag(path)
    if json_output is not None:
        emit_json(_quicklook_payload(path), json_output, "Quicklook")
        return
    meta = bf.metadata
    health = bf.health_report()
    groups = classify_topics(bf.topic_names)

    # Header panel
    badge = health_badge(health.score)
    console.print()
    header = Text()
    header.append(f"  {meta.path.name}\n", style="bold")
    header.append(f"  Health: ", style="dim")
    header.append_text(badge)
    header.append(
        f"  Duration: {meta.duration_sec:.1f}s  "
        f"Size: {format_size(recording_size(bf.path))}  "
        f"Topics: {len(meta.topics)}  "
        f"Messages: {meta.message_count:,}",
        style="dim",
    )
    console.print(Panel(header, title="[bold blue]quicklook[/bold blue]", border_style="blue"))

    # Topic table grouped
    table = Table(show_header=True, header_style="bold", show_lines=False, pad_edge=False)
    table.add_column("Group", style="dim", width=14)
    table.add_column("Topic", style="cyan", min_width=25)
    table.add_column("Hz", justify="right", width=8)
    table.add_column("Count", justify="right", width=10)
    table.add_column("Rate", width=20)  # sparkline
    table.add_column("Health", justify="center", width=8)

    max_count = max((t.message_count for t in meta.topics), default=0) or 1
    for group in groups:
        for i, topic_name in enumerate(group.topics):
            topic = bf._find_topic(topic_name)
            freq = f"{topic.frequency_hz:.0f}" if topic.frequency_hz else "?"
            th = health.topic_scores.get(topic_name)
            if th:
                if th.empty:
                    h = "[dim]EMPTY[/dim]"
                elif th.score >= 90:
                    h = "[green]OK[/green]"
                elif th.score >= 70:
                    h = f"[yellow]{th.score}[/yellow]"
                else:
                    h = f"[red]{th.score}[/red]"
            else:
                h = "[dim]?[/dim]"

            # Simple sparkline based on message count relative to max
            bar_len = int(15 * topic.message_count / max_count)
            bar = "█" * bar_len + "░" * (15 - bar_len)

            g_label = group.name if i == 0 else ""
            table.add_row(g_label, topic_name, freq, f"{topic.message_count:,}", f"[cyan]{bar}[/cyan]", h)

    console.print(table)
    if meta.message_count == 0:
        console.print("[yellow]The bag has no messages.[/yellow]")
    info_note(bf.undecodable_topics())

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
        for rec in health.recommendations[:3]:
            console.print(f"  [dim]→ {rec}[/dim]")

    console.print()


def _quicklook_payload(path: Path) -> dict:
    """``quicklook --json``: :func:`_info_payload` plus what the quicklook
    screen adds, each topic's group, the issues and three recommendations,
    held to the agent output budget like a tool result."""
    from resurrector.core.topic_groups import classify_topics

    payload, health = _info_payload(path)
    group_of = {t: g.name for g in classify_topics([t["topic"] for t in payload["topics"]]) for t in g.topics}
    payload["topics"] = [{**t, "group": group_of.get(t["topic"])} for t in payload["topics"]]
    payload["issues"] = health["issues"]
    payload["issues_total"] = health["issues_total"]
    if health.get("issues_truncated"):
        from resurrector.core.invocation import command_line

        # Bounded follow-ups only: `health --json -` prints every issue
        # (83 KB for 295 issues on a 650 MB bag), past what an agent reads.
        payload["issues_truncated"] = True
        payload["issues_hint"] = (
            f"`{command_line('tool', 'health_check', '--bag', str(path), '--topics', 'TOPIC')}` lists one "
            f"topic's issues; `{command_line('health', str(path), '--json', 'health.json')}` writes all "
            "of them to a file.")
    payload["recommendations"] = health["recommendations"][:3]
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
             "~/.resurrector/index.db. e.g. --db /data/myindex.db",
    )] = None,
    interval: Annotated[float, typer.Option("--interval", "-i",
        help="How often (in seconds) to poll for new files. Default 5.0. "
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

    import duckdb

    from resurrector.core.exceptions import bag_problem
    from resurrector.ingest.indexer import index_bag as write_bag
    from resurrector.ingest.scanner import scan_path
    from resurrector.cli.formatters import health_badge

    if not path.is_dir():
        console.print(f"[red]Not a directory: {path}[/red]")
        raise typer.Exit(1)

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

    def index_bag(scanned) -> None:
        try:
            _, report = write_bag(index, scanned)
            console.print(f"  Indexed: {len(report.topic_scores)} topics, health: ", end="")
            console.print(health_badge(report.score))
        except duckdb.InterruptException:  # DuckDB's own way of taking Ctrl+C
            raise KeyboardInterrupt from None
        except Exception as e:
            console.print(f"  [red]Error: {rich_escape(bag_problem(e))}[/red]")

    def up_to_date(scanned) -> bool:
        bag = index.get_bag_by_path(scanned.path)
        return (bag is not None and bag["health_score"] is not None
                and bag["fingerprint"] == scanned.fingerprint and bag["mtime"] == scanned.mtime)

    def signature(scanned) -> tuple:
        return scanned.fingerprint, scanned.mtime, scanned.size_bytes

    existing, _ = _scan_path(path, on_skip=skip)
    index = _open_index(db)
    # What each bag looked like when it was last indexed or tried. A bag that
    # failed (cut off mid-write, still recording) is tried again once it changes.
    tried = {str(f.path): signature(f) for f in existing}
    # A new or changed bag waits here until a second check finds it unchanged,
    # so one still being written isn't tried on every check.
    settling: dict[str, tuple] = {}

    try:
        todo = [f for f in existing if not up_to_date(f)]
        for i, scanned in enumerate(todo, 1):
            console.print(f"[cyan]Indexing existing bag {i} of {len(todo)}:[/cyan] {scanned.path.name}")
            index_bag(scanned)

        console.print(f"[bold]Watching[/bold] {path} (poll every {interval}s, {len(tried)} bag(s) in it)")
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
            for scanned in current:
                key, sig = str(scanned.path), signature(scanned)
                if tried.get(key) == sig:
                    settling.pop(key, None)
                    continue
                if settling.get(key) != sig:
                    settling[key] = sig
                    continue
                del settling[key]
                if key in tried:
                    console.print(f"[cyan]Bag changed, indexing it again:[/cyan] {scanned.path.name}")
                else:
                    console.print(f"[cyan]New bag detected:[/cyan] {scanned.path.name}")
                tried[key] = sig
                index_bag(scanned)
    except KeyboardInterrupt:
        console.print("\n[dim]Stopped watching.[/dim]")
    finally:
        index.close()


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
    mgr = _open_datasets(db)
    try:
        did = mgr.create(name, description)
    except InvalidNameError as e:
        err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(1)
    except DatasetExistsError as e:
        listing = f"resurrector dataset list{_db_flag(db)}"
        err_console.print(
            f"[red]{rich_escape(str(e))}. Choose another name; "
            f"{rich_escape(listing)} shows the names in use.[/red]"
        )
        raise typer.Exit(1)
    finally:
        mgr.close()
    console.print(f"[green]Created dataset '{name}' (id={did})[/green]")


@dataset_app.command("add-version")
def dataset_add_version(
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
    downsample: Annotated[Optional[float], typer.Option("--downsample",
        help="Resample to this Hz before export. For lerobot, the dataset "
             "fps, rounded to an integer (default 30). e.g. --downsample 50",
    )] = None,
    task: Annotated[Optional[str], typer.Option("--task",
        help="lerobot and rlds: what the robot was told to do, stored on every "
             "frame, and shown on the dataset's card. e.g. --task 'pick up the red cube'",
    )] = None,
    action_topic: Annotated[Optional[list[str]], typer.Option("--action-topic",
        help="lerobot and rlds: topic whose fields are the `action` instead of "
             "the observation. Repeatable. e.g. --action-topic /cmd_vel",
    )] = None,
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. e.g. --db /data/myindex.db",
    )] = None,
):
    """Pin a set of bags + sync/export config to a named version of a dataset.

    The dataset itself is just metadata; this command attaches concrete
    bags. Re-export the same version later and you get the same data: a bag
    that changed since is refused.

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
    sync_cfg = SyncConfig(method=sync_method) if sync_method else None
    listing = f"resurrector dataset list{_db_flag(db)}"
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
        )
    except DatasetNotFoundError as e:
        # "--" keeps a name with a leading dash from reading as an option,
        # so --db has to come before it.
        create = (f"resurrector dataset create{_db_flag(db)} "
                  f"{'-- ' if name.startswith('-') else ''}{shlex.quote(name)}")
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
    console.print(f"[green]Added version '{version}' (id={vid}) to dataset '{name}'[/green]")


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
        help="When the version's folder holds an earlier export with files this "
             "one doesn't write, remove them instead of stopping. Never removes "
             "files no export wrote. e.g. --overwrite",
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
    `manifest.json` records SHA256 hashes of every file written so the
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
    add_version = f"resurrector dataset add-version{_db_flag(db)}"
    skip = skip_undecodable

    def say_which(i: int, n: int, bag: str) -> None:
        if n > 1:
            err_console.print(f"[dim]Bag {i} of {n}: {rich_escape(bag)}[/dim]")

    try:
        with writing(output, "Export"):
            try:
                while True:
                    # Raised before any bag is written, so exporting again is safe.
                    try:
                        result = mgr.export_version(name, version, str(output), overwrite=overwrite,
                                                    skip_undecodable=skip, on_bag=say_which)
                        break
                    except UndecodableTopicError as e:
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
                    f"[red]Export failed: {rich_escape(str(e))}. A version keeps the bag paths it "
                    f"was added with; add a new version with the bag's current path "
                    f"({rich_escape(add_version)}).[/red]"
                )
                raise typer.Exit(1)
            except (ValueError, KeyError, FileExistsError, ResurrectorError) as e:
                # LeRobot's frame guards, an undecodable camera, an unknown
                # dataset, a folder in use: one line, as `resurrector export`
                # prints them.
                _export_failed(e)
    finally:
        mgr.close()
    console.print(f"[green]Exported to {result}[/green]")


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
                              f"{rich_escape(f'resurrector dataset list{_db_flag(db)}')} shows what does.[/red]")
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
    from rich.table import Table

    mgr = _open_datasets(db)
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
            rich_escape(", ".join(v["version"] for v in ds.get("versions", [])) or "none"),
            str(ds.get("updated_at", "")),
        )

    console.print(table)
    mgr.close()


@app.command(name="export-frames")
def export_frames_cmd(
    path: Annotated[Path, typer.Argument(
        help="Path to a bag file (.mcap). "
             "e.g. resurrector export-frames experiment.mcap -t /camera/rgb",
    )],
    topic: Annotated[str, typer.Option("--topic", "-t",
        help="Image topic to extract. Required. "
             "e.g. -t /camera/rgb/image_raw",
    )],
    output: Annotated[Path, typer.Option("--output", "-o",
        help="Where to write. By default a directory (created if missing), "
             "which gets one folder of images per topic. With --video, the "
             "MP4 file; a directory gets <topic>.mp4 inside it. "
             "e.g. -o ./frames  or  -o preview.mp4",
    )] = Path("./frames"),
    format: Annotated[str, typer.Option("--format", "-f",
        help="Image format: 'png' (lossless, larger) or 'jpeg' (smaller, "
             "lossy). Default png. Ignored when --video is set. "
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
        recorded (float depth in metres becomes 16-bit millimetres).
      - --video: encodes the same frame stream as a single MP4 at --output.
        Useful for quick visual review of a long camera recording.

    Examples:
      Dump every frame of /camera/rgb to ./frames as PNGs:
          resurrector export-frames bag.mcap -t /camera/rgb -o ./frames

      Make a 10 Hz preview video, capped at 5 minutes worth of frames:
          resurrector export-frames bag.mcap -t /camera/rgb \
              --video -o preview.mp4 --fps 10 --max-frames 3000

      Thin a 30 Hz topic to 6 Hz JPEGs:
          resurrector export-frames bag.mcap -t /camera/rgb \
              -f jpeg --every-n 5 -o ./frames_thin
    """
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

    exporter = Exporter()
    try:
        with writing(output, "Export"):
            if video:
                target = output if output.suffix else output / f"{frames_name(bf[topic])}.mp4"
                result = exporter.export_video(
                    bf[topic], target, fps=fps, max_frames=max_frames, every_n=every_n)
                console.print(f"[green]Video exported to {rich_escape(str(result))}[/green]")
            else:
                result = exporter.export_frames(
                    bf[topic], output, format=format, max_frames=max_frames, every_n=every_n)
                with open(result / "timestamps.csv", encoding="utf-8") as f:
                    n = sum(1 for _ in f) - 1
                console.print(f"[green]{n:,} frame{'' if n == 1 else 's'} exported to "
                              f"{rich_escape(str(result))}[/green]")
    except ImportError as e:  # no OpenCV: the message ends with the command that adds it
        err_console.print(f"[yellow]{rich_escape(str(e))}[/yellow]")
        raise typer.Exit(1)
    except ValueError as e:
        err_console.print(f"[red]{rich_escape(str(e))}[/red]")
        raise typer.Exit(1)


@app.command(name="index-frames")
def index_frames_cmd(
    path: Annotated[Path, typer.Argument(
        help="Bag file (.mcap) or a directory of bags. Directories are "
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
             "~/.resurrector/index.db. Use the same value here, in `scan`, "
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

    index = _open_index(db, wait_sec=_INDEX_WAIT_SEC)
    bags = [(p, index.get_bag_by_path(p)) for p in bag_paths]
    index.close()
    # From here the index is only open while something is read or written. The
    # wait is long because a camera's embeddings may have taken minutes.
    engine = FrameSearchEngine(OnDemandIndex(lambda: BagIndex(db, wait_sec=120)))
    total_frames = indexed_bags = failed = 0
    scan_cmd = f"resurrector scan {shlex.quote(str(path))}{_db_flag(db)}"

    with create_progress() as progress:
        task = progress.add_task("Indexing frames...", total=len(bags))
        for done, (bag_path, bag) in enumerate(bags):
            name = rich_escape(bag_path.name)
            progress.update(task, completed=done)
            if bag is None:
                failed += 1
                err_console.print(f"[yellow]Bag not indexed: {name}. "
                                  f"Run {rich_escape(scan_cmd)} first.[/yellow]")
                continue

            def show(topic_name: str, share: float) -> None:
                progress.update(task, description=f"Indexing {name} {rich_escape(topic_name)}...",
                                completed=done + share)

            try:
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
                why = _index_reason(bag_path, e) if isinstance(e, duckdb.IOException) else str(e)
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

    if failed == len(bag_paths):
        # No bag got frame embeddings: a script must not carry on to search-frames.
        raise typer.Exit(1)
    if total_frames:
        console.print(f"[green]Indexed {total_frames} frames from {indexed_bags} bag(s).[/green]")


# How long a command waits for another program to let go of the index. The
# dashboard holds it for the length of a request.
_INDEX_WAIT_SEC = 2.0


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
    db: Annotated[Optional[Path], typer.Option("--db",
        help="Path to a non-default index database. Defaults to "
             "~/.resurrector/index.db. Match the value used by `scan` and "
             "`index-frames`. e.g. --db /data/myindex.db",
    )] = None,
):
    """Find image frames in indexed bags using natural-language queries.

    Backed by CLIP embeddings stored in the DuckDB index. The query is
    embedded once, then compared against every frame embedding via cosine
    similarity. Results are ranked by similarity and printed as a table.
    Times are seconds from the start of the bag, as `trim` takes them.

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
    from rich.table import Table

    from resurrector.core.exceptions import ClipModelError
    from resurrector.core.vision import FrameSearchEngine, save_search_results
    from resurrector.ingest.indexer import BagIndex, OnDemandIndex

    if not query.strip():
        err_console.print("[red]Say what to look for, e.g. resurrector search-frames \"a red box\".[/red]")
        raise typer.Exit(1)

    index = _open_index(db, wait_sec=_INDEX_WAIT_SEC)
    count = index.count_frame_embeddings()
    index.close()
    # Checked before anything loads CLIP: embedding the query downloads a
    # ~600 MB model on first use, to search nothing. Exit 1, not the 0 of
    # "No matching frames found": nothing was searched, and a script must
    # not read this as "no frame shows the query". The dashboard's
    # /api/search/frames answers the same case with a 409 and this wording.
    if count == 0:
        err_console.print(
            "[yellow]No bags have CLIP frame embeddings yet. Index a bag with: "
            f"resurrector index-frames <bag-path>{rich_escape(_db_flag(db))}[/yellow]"
        )
        raise typer.Exit(1)

    engine = FrameSearchEngine(OnDemandIndex(lambda: BagIndex(db, wait_sec=30)))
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
    except duckdb.IOException as e:
        err_console.print(f"[red]Can't open the index: {rich_escape(_index_reason(Path(db or '.'), e))}[/red]")
        raise typer.Exit(1)

    what = "clip" if clips else "frame"
    if not results:
        console.print(f"[dim]No {what}s match at --min-sim {min_similarity:g}. "
                      f"{count:,} indexed frames were searched.[/dim]")
        return

    table = Table(title=f"{what.capitalize()} Search: \"{rich_escape(query)}\"", show_header=True, header_style="bold")
    table.add_column("Rank", justify="right", width=5)
    table.add_column("Similarity", justify="right", width=12)
    table.add_column("Bag", style="cyan", max_width=30)
    table.add_column("Topic", style="dim")
    table.add_column("Time in bag", justify="right")
    table.add_column("Frames" if clips else "Frame", justify="right")
    for i, r in enumerate(results, 1):
        if clips:
            score = f"{r.avg_similarity:.3f} avg"
            when, frame = f"{r.start_offset_sec:.1f}s - {r.end_offset_sec:.1f}s", str(r.frame_count)
        else:
            score, when, frame = f"{r.similarity:.3f}", f"{r.offset_sec:.2f}s", f"#{r.frame_index}"
        table.add_row(str(i), score, rich_escape(Path(r.bag_path).name), rich_escape(r.topic), when, frame)
    console.print(table)
    if results.total > len(results):
        console.print(f"The best {len(results)} of {results.total:,} matching {what}s. "
                      f"--top-k {min(results.total, top_k * 5)} shows more, a higher --min-sim narrows them.",
                      soft_wrap=True)

    if save:
        folder = save_search_results(results, query, save, extract_clips=clips)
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
    "spaced, e.g. 20 for a 1 kHz IMU on a slow network. Default: every "
    "message. e.g. --max-rate 20"
)


def _stop_with(message: str) -> None:
    err_console.print(f"[red]{rich_escape(message)}[/red]")
    raise typer.Exit(1)


def _check_bridge_options(host: str, port: int, max_rate: Optional[float],
                          record: Optional[Path], source: Optional[Path] = None) -> None:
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
    if record.is_dir():
        _stop_with(f"--record {record} is a folder. Give a file name, e.g. {record / 'session.mcap'}.")
    if source is not None and record.exists() and record.samefile(source):
        _stop_with(f"--record {record} is the bag being played, so recording would erase it. Give another file name.")
    try:
        record.parent.mkdir(parents=True, exist_ok=True)
        with open(record, "ab"):  # permission, read-only drive
            pass
        if record.stat().st_size == 0:
            record.unlink()
    except OSError as e:
        _stop_with(f"Can't write --record {record}: {_os_reason(e)}.")


def _lan_address() -> str | None:
    """This machine's address on its network, or None without one. A UDP
    connect picks the outgoing interface and sends nothing."""
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            s.connect(("192.0.2.1", 9))
            return s.getsockname()[0]
        except OSError:
            return None


def _bridge_banner(host: str, port: int) -> str:
    """Print where to connect. Returns ``host:port`` as this machine reaches it."""
    everywhere = {"0.0.0.0": "127.0.0.1", "::": "[::1]"}.get(host)
    here = f"{everywhere or (f'[{host}]' if ':' in host else host)}:{port}"

    def line(text: str) -> None:
        console.print(f"  {text}", soft_wrap=True, highlight=False)

    line(f"Viewer:      [cyan]http://{here}/[/cyan]")
    line(f"WebSocket:   [cyan]ws://{here}/ws[/cyan]")
    line(f"PlotJuggler: Streaming > PlotJuggler Bridge > Start, URL [cyan]ws://{here}[/cyan] (3.16 or newer)")
    if everywhere:
        lan = _lan_address()
        there = f"{lan}:{port}" if lan else f"<this machine's address>:{port}"
        line(f"From another machine: [cyan]http://{there}/[/cyan], PlotJuggler [cyan]ws://{there}[/cyan]")
        line("[yellow]Anyone on your network can read this data and control playback.[/yellow]")
    elif host in ("127.0.0.1", "localhost", "::1"):
        line("[dim]Only this machine can connect. Add --host 0.0.0.0 to let others on your network in.[/dim]")
    return here


def _run_bridge(bridge, host: str, port: int) -> None:
    import copy

    import uvicorn
    from uvicorn.config import LOGGING_CONFIG

    from resurrector.bridge.server import websocket_options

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
    bag: Annotated[Path, typer.Argument(
        help="Path to MCAP bag file. e.g. resurrector bridge playback experiment.mcap",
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
    record: Annotated[Optional[Path], typer.Option("--record",
        help="Also write every message played to an MCAP file at this path, "
             "with each topic's QoS, so `ros2 bag play` treats it like the "
             "original. --topic applies, --max-rate doesn't. A file already "
             "there is replaced. e.g. --record session.mcap",
    )] = None,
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

    bag, record = user_path(bag), user_path(record) if record else None
    bf = _open_bag(bag)
    missing = [t for t in topics or [] if t not in bf.topic_names]
    if missing:
        _stop_with(f"Not in {bag.name}: {', '.join(missing)}. Topics in it: {', '.join(bf.topic_names) or 'none'}.")
    try:
        applied = check_speed(speed)
    except ValueError as e:
        _stop_with(str(e))
    _check_bridge_options(host, port, max_rate, record, source=bf.metadata.path)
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
        record_path=record, autoplay=play,
    )

    console.print(f"[bold]Resurrector Bridge: {rich_escape(bag.name)}[/bold]")
    here = _bridge_banner(host, port)
    note = "" if applied == speed else f" ({speed:g}x is outside 0.1x to 20x)"
    rate = f"at most {max_rate:g} messages/s per topic" if max_rate else "every message"
    console.print(f"  Speed {applied:g}x{note}, {'looping' if loop else 'once'}, {rate}", highlight=False)
    if record:
        console.print(f"  Recording to [cyan]{rich_escape(str(record))}[/cyan] "
                      f"{'from the start' if play else 'once playback starts'}", soft_wrap=True, highlight=False)
    if not play:
        console.print("  [bold]Waiting at the start of the bag.[/bold] Press Play in the viewer, or run:", highlight=False)
        console.print(f"    curl -X POST http://{here}/api/playback/play", soft_wrap=True, highlight=False)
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
    port: Annotated[int, typer.Option("--port", "-p", help=_BRIDGE_PORT_HELP)] = 9090,
    host: Annotated[str, typer.Option("--host", help=_HOST_HELP)] = "127.0.0.1",
    topics: Annotated[Optional[list[str]], typer.Option("--topic", "-t",
        help="ROS 2 topic to subscribe to. Pass --topic multiple times for "
             "several. When omitted, every topic being published is relayed, "
             "and new ones as they appear, except hidden topics, /rosout and "
             "/parameter_events. e.g. -t /imu/data -t /joint_states",
    )] = None,
    max_rate: Annotated[Optional[float], typer.Option("--max-rate", help=_MAX_RATE_HELP)] = None,
    record: Annotated[Optional[Path], typer.Option("--record",
        help="Also write every relayed message to an MCAP file at this path, "
             "with each publisher's QoS. --max-rate doesn't apply. A file "
             "already there is replaced. e.g. --record session.mcap",
    )] = None,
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
        python3 -m venv ~/resurrector-venv && ~/resurrector-venv/bin/pip install rosbag-resurrector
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
    _check_bridge_options(host, port, max_rate, record)

    bridge = create_bridge_app(mode="live", topics=topics, max_rate_hz=max_rate, record_path=record)

    console.print("[bold]Resurrector Bridge: live ROS 2 topics[/bold]")
    _bridge_banner(host, port)
    rate = f"at most {max_rate:g} messages/s per topic" if max_rate else "every message"
    console.print(f"  Topics: {', '.join(topics) if topics else 'all, as they appear'}; {rate}", highlight=False)
    if record:
        console.print(f"  Recording to [cyan]{rich_escape(str(record))}[/cyan]", soft_wrap=True, highlight=False)
    console.print()

    _run_bridge(bridge, host, port)


@app.command()
def dashboard(
    port: Annotated[int, typer.Option("--port", "-p",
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
             "~/.resurrector/index.db. e.g. --db /data/myindex.db",
    )] = None,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders",
        help=DECODERS_HELP + " The dashboard itself loads .msg folders only.",
    )] = None,
):
    """Launch the local web dashboard at http://localhost:8080.

    Pages: Library (browse / scan), Explorer (Plotly per-topic plots
    with brush-zoom and click-to-annotate), Health, Compare, Cross-bag
    Overlay, Search (semantic frame search), Datasets, Bridge.

    Scope of what the dashboard can scan is controlled by the
    RESURRECTOR_ALLOWED_ROOTS environment variable (os.pathsep-separated
    list of directory roots). Defaults to the home folder, the temp
    folder, the folder you start it from and RESURRECTOR_HOME.

    Example:
      resurrector dashboard
      RESURRECTOR_ALLOWED_ROOTS=/data/bags resurrector dashboard --port 9090
    """
    import uvicorn

    from resurrector.cli import undecodable
    undecodable.load_paths(decoders)

    console.print(f"[bold]Starting RosBag Resurrector Dashboard[/bold]")
    console.print(f"Open [cyan]http://{host}:{port}[/cyan] in your browser")

    # Set DB path as environment variable for the dashboard to pick up
    import os
    if db:
        os.environ["RESURRECTOR_DB_PATH"] = str(db)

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
    semantic search, live ROS 2 bridge, watch mode, Zarr / LeRobot / RLDS
    export, mcap CLI, ros2 CLI).
    Each row tells you exactly what to install if missing — for example:

      pip install 'rosbag-resurrector[vision]'
      pip install 'rosbag-resurrector[all-exports]'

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
        help="Where to write the sample bag. Defaults to "
             "~/.resurrector/demo_sample.mcap (synth) or "
             "~/.resurrector/samples/hku2.mcap (--download). "
             "e.g. -o /tmp/demo.mcap",
    )] = None,
    run_full: Annotated[bool, typer.Option(
        "--full",
        help="Also run scan + health + export on the bag, showing the "
             "full pipeline end-to-end. e.g. --full",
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
        help="Override the default download URL (HKU FAST-LIVO hku2). "
             "Use to fetch a different public sample bag. "
             "e.g. --download-url https://example.com/sample.mcap",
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
      resurrector demo --full                          # synthetic + walkthrough
      resurrector demo --download                      # fetch real-data sample
      resurrector demo --download --full               # download + walkthrough
      resurrector demo --download -o /data/sample.mcap # custom path
    """
    if download:
        _demo_download(output=output, run_full=run_full, url=download_url, force=force)
        return

    # Default path: generate synthetic bag
    from resurrector.demo.sample_bag import (
        BagConfig, generate_bag, stale_sample_reason, written_by_generator,
    )

    output = output or Path.home() / ".resurrector" / "demo_sample.mcap"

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
        console.print(f"[dim]Sample already exists at {output} (use --force to regenerate)[/dim]")
    else:
        if stale:
            console.print(
                f"[yellow]Regenerating {rich_escape(str(output))}: {stale}.[/yellow]",
                soft_wrap=True,
            )
        console.print(f"[cyan]Generating demo bag at {output}...[/cyan]")
        try:
            with writing(output, "Demo"):
                output.parent.mkdir(parents=True, exist_ok=True)
                generate_bag(output, BagConfig(duration_sec=5.0))
        except ImportError as e:
            console.print(f"[red]{rich_escape(str(e))}[/red]", soft_wrap=True)
            raise typer.Exit(code=1)
        console.print(f"[green][OK] Created {output.stat().st_size // 1024} KB bag[/green]\n")

    console.print("[cyan]Opening with BagFrame...[/cyan]")
    from resurrector.core.bag_frame import BagFrame
    bf = BagFrame(output)
    bf.info()
    console.print()

    if run_full:
        console.print("[cyan]Running health check...[/cyan]")
        report = bf.health_report()
        console.print(f"Health score: [bold]{report.score}/100[/bold]")
        console.print(f"Warnings: {len(report.warnings)}\n")

        export_dir = output.parent / "demo_export"
        console.print(f"[cyan]Exporting /imu/data to Parquet at {export_dir}...[/cyan]")
        bf.export(topics=["/imu/data"], format="parquet", output=str(export_dir))
        console.print(f"[green][OK] Exported[/green]\n")

    console.print(
        "[dim]Next steps:[/dim]\n"
        f"  [cyan]resurrector scan {output.parent}[/cyan]       # index the bag\n"
        f"  [cyan]resurrector health {output}[/cyan]    # detailed health report\n"
        f"  [cyan]resurrector dashboard[/cyan]                   # open the web UI\n"
    )


def _demo_download(
    output: Optional[Path],
    run_full: bool,
    url: Optional[str],
    force: bool,
) -> None:
    """Implementation of `resurrector demo --download`."""
    from resurrector.demo.download import (
        DEFAULT_SAMPLE_URL,
        LICENSE_NOTE,
        download_sample,
    )
    from rich.progress import (
        BarColumn, DownloadColumn, Progress, TextColumn,
        TimeRemainingColumn, TransferSpeedColumn,
    )

    target = output  # may be None — download_sample handles default
    download_url = url or DEFAULT_SAMPLE_URL

    console.print(
        f"[cyan]Downloading real-data sample bag (HKU FAST-LIVO, ~844 MB)...[/cyan]"
    )
    console.print(f"[dim]URL: {download_url}[/dim]")
    if target:
        console.print(f"[dim]Target: {target}[/dim]")
    console.print()

    progress = Progress(
        TextColumn("[bold blue]hku2.mcap"),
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
    except Exception as e:
        console.print(f"[red]Download failed: {type(e).__name__}: {rich_escape(str(e))}[/red]")
        raise typer.Exit(1)

    if result.skipped:
        size_mb = result.bytes_downloaded / (1024 * 1024)
        console.print(
            f"[green][OK] Already downloaded at {result.path} "
            f"({size_mb:.0f} MB) — use --force to re-download[/green]\n"
        )
    else:
        size_mb = result.bytes_downloaded / (1024 * 1024)
        console.print(
            f"[green][OK] Downloaded {size_mb:.0f} MB to {result.path}[/green]\n"
        )

    console.print(f"[yellow]{LICENSE_NOTE}[/yellow]\n")

    console.print("[cyan]Opening with BagFrame...[/cyan]")
    from resurrector.core.bag_frame import BagFrame
    bf = BagFrame(result.path)
    bf.info()
    console.print()

    if run_full:
        console.print("[cyan]Running health check (real bags can take a moment)...[/cyan]")
        report = bf.health_report()
        console.print(f"Health score: [bold]{report.score}/100[/bold]")
        console.print(f"Warnings: {len(report.warnings)}\n")

    console.print(
        "[dim]Next steps:[/dim]\n"
        f"  [cyan]resurrector scan {result.path.parent}[/cyan]\n"
        f"  [cyan]resurrector index-frames {result.path}[/cyan]    # build CLIP embeddings\n"
        f"  [cyan]resurrector search-frames \"person walking\" --save ./hits[/cyan]\n"
        f"  [cyan]resurrector dashboard[/cyan]                   # open localhost:8080\n"
    )


def _parse_tool_args(raw: list[str]) -> dict:
    """``--key value`` pairs into a dict. Values parse as JSON when they can
    (numbers, true/false, null, lists); a repeated key collects a list."""
    out: dict = {}
    i = 0
    while i < len(raw):
        tok = raw[i]
        if not tok.startswith("--") or len(tok) <= 2:
            raise typer.BadParameter(f"Expected --name value, got {tok!r}")
        key = tok[2:].replace("-", "_")
        if "=" in key:
            key, value = key.split("=", 1)
            i += 1
        elif i + 1 < len(raw) and not raw[i + 1].startswith("--"):
            value = raw[i + 1]
            i += 2
        else:
            value = "true"  # a bare flag
            i += 1
        try:
            parsed = json.loads(value)
        except ValueError:
            parsed = value
        if key in out:
            prev = out[key]
            out[key] = (prev if isinstance(prev, list) else [prev]) + (parsed if isinstance(parsed, list) else [parsed])
        else:
            out[key] = parsed
    return out


def _list_params(fn) -> set[str]:
    """Names of ``fn``'s parameters that take a list (``list[str]``, ``list[str] | None``)."""
    import types
    import typing

    names = set()
    for name, tp in typing.get_type_hints(fn).items():
        options = typing.get_args(tp) if typing.get_origin(tp) in (typing.Union, types.UnionType) else (tp,)
        if name != "return" and any(t is list or typing.get_origin(t) is list for t in options):
            names.add(name)
    return names


def _listify(fn, flags: dict) -> dict:
    """One ``--topics /a`` is a list of one: a flag given once can't spell a
    list otherwise (``--topics /a --topics /b`` already collects one)."""
    lists = _list_params(fn)
    return {k: [v] if k in lists and v is not None and not isinstance(v, list) else v
            for k, v in flags.items()}


@app.command(
    "tool",
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
    epilog=(
        "Examples:\n\n"
        "  resurrector tool --list\n\n"
        "  resurrector tool bag_summary --bag run.mcap\n\n"
        "  resurrector tool read_series --bag run.mcap --topic /imu/data "
        "--fields linear_acceleration.x --start 10 --end 12\n\n"
        "  resurrector tool sync_topics --args '{\"bag\": \"run.mcap\", \"topics\": [\"/a\", \"/b\"]}'"
    ),
)
def tool_cmd(
    ctx: typer.Context,
    name: Annotated[Optional[str], typer.Argument(help="Tool name; --list shows them all.")] = None,
    args_json: Annotated[Optional[str], typer.Option("--args", help="All arguments as one JSON object.")] = None,
    out: Annotated[Optional[Path], typer.Option("--out", help="Output folder for exports, syncs and frames. Default ./resurrector_out.")] = None,
    list_tools: Annotated[bool, typer.Option("--list", help="List the tools and exit.")] = False,
    describe: Annotated[bool, typer.Option("--describe", help="Show the tool's full description and arguments.")] = False,
):
    """Run one agent tool and print its JSON result on stdout.

    The same tools and results as `resurrector mcp`, for agents (and scripts)
    without an MCP connection. Exit code 0 on success, 1 for a tool error
    (the JSON has error.code and a hint), 2 for an internal error.
    """
    import inspect as _inspect
    import sys as _sys

    from resurrector.agent import tools as agent_tools

    if list_tools:
        _sys.stdout.write(json.dumps({"tools": agent_tools.tool_list()}) + "\n")
        raise typer.Exit(0)
    if not name:
        err_console.print("Name a tool, or pass --list.")
        raise typer.Exit(1)
    spec = agent_tools.REGISTRY.get(name)
    if describe:
        if spec is None:
            err_console.print(f"Unknown tool {name!r}. Tools: {', '.join(sorted(agent_tools.REGISTRY))}")
            raise typer.Exit(1)
        params = [
            {"name": p.name, "default": None if p.default is _inspect.Parameter.empty else p.default,
             "required": p.default is _inspect.Parameter.empty, "type": str(p.annotation)}
            for p in _inspect.signature(spec.fn).parameters.values()
        ]
        _sys.stdout.write(json.dumps({"name": name, "description": spec.description, "arguments": params}, default=str) + "\n")
        raise typer.Exit(0)
    try:
        args = json.loads(args_json) if args_json else {}
        if not isinstance(args, dict):
            raise ValueError("--args must be a JSON object")
        flags = _parse_tool_args(list(ctx.args))
        args.update(_listify(spec.fn, flags) if spec is not None else flags)
    except (ValueError, typer.BadParameter) as e:
        _sys.stdout.write(json.dumps({"error": {"code": "invalid_arguments", "message": str(e)}}) + "\n")
        raise typer.Exit(1)
    result = agent_tools.call(name, args, agent_tools.make_context(out, surface="cli"))
    _sys.stdout.write(json.dumps(result, default=str) + "\n")
    err = result.get("error")
    raise typer.Exit(0 if err is None else (2 if err.get("code") == "internal_error" else 1))


@app.command("mcp")
def mcp_cmd(
    http: Annotated[bool, typer.Option("--http", help="Serve streamable HTTP on 127.0.0.1 instead of stdio.")] = False,
    port: Annotated[int, typer.Option("--port", help="HTTP port (with --http).")] = 8765,
    out: Annotated[Optional[Path], typer.Option("--out", help="Output folder for exports, syncs and frames. Default ./resurrector_out.")] = None,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders", help="A .msg folder or Python decoder file to load at start. Repeatable.")] = None,
    expect_version: Annotated[Optional[str], typer.Option("--expect-version", help="Exit with an error unless this is the installed version.")] = None,
):
    """Serve the agent tools over MCP (stdio by default).

    Point an MCP host at this command with the argument `mcp`, giving the
    host the command's full path (`resurrector doctor` shows it): hosts
    started from the Dock or an editor may not have your shell's PATH.
    Logs go to stderr; stdout carries only the protocol.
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

    from resurrector.agent.server import quiet_stdout, run as run_server
    from resurrector.ingest.custom_decoders import ENV_VAR, load_decoders, load_env_decoders

    # A Python decoder file runs here, before the stdio transport exists: its prints go to stderr.
    with quiet_stdout():
        load_env_decoders()  # before --decoders joins the variable below, so nothing loads twice
        for p in decoders or []:
            try:
                types = load_decoders(p)
                err_console.print(f"Loaded {len(types)} message type(s) from {p}")
            except (OSError, ValueError) as e:
                err_console.print(f"Can't load decoders from {p}: {e}")
                raise typer.Exit(1)
            # Recorded so the terminal commands in timeout_risk hints load the same
            # definitions (and so share this server's cache keys).
            prior = _os.environ.get(ENV_VAR, "").strip()
            _os.environ[ENV_VAR] = _os.pathsep.join(x for x in (prior, str(Path(p).resolve())) if x)

    print(f"resurrector mcp {__version__} ({'http' if http else 'stdio'})", file=_sys.stderr)
    run_server(str(out) if out else None, http=http, port=port)


if __name__ == "__main__":
    # The frozen DMG/DEB build enters here. Opened from Finder, the macOS app
    # shows its dialog instead of printing help to nowhere.
    from resurrector.desktop import launched_from_finder, run as run_app

    if launched_from_finder():
        raise SystemExit(run_app())
    app()
