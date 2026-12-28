"""What a CLI command does when a bag has topics it can't decode.

Commands that read message fields (``export``, ``dataset export``,
``bridge playback``) stop before reading. With a terminal, the user
chooses: load decoders from a path on their machine, go on without those
topics, or stop. Without one (CI, a
pipe, the dashboard's bridge subprocess) the command exits with the
flags that answer the question up front, so it never waits for input
nobody will type.
"""

from __future__ import annotations

import contextlib
import logging
import shlex
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Optional

import typer
from resurrector.cli.console import Console, Table
from rich.markup import escape as rich_escape
from rich.prompt import Prompt

from resurrector.core.exceptions import COPY_AGAIN, UndecodableTopic, anchor_problem, went_without
from resurrector.ingest.custom_decoders import ENV_VAR, load_decoders

console = Console()
err_console = Console(stderr=True, soft_wrap=True)

DECODERS_HELP = (
    "Decoders for message types the bag can't be decoded from by itself: a "
    "folder of .msg files (e.g. ~/ros2_ws/src or /opt/ros/humble/share) or a "
    "Python file that calls register_decoder. Repeatable. "
    f"{ENV_VAR}=PATH does the same for every command. "
    "e.g. --decoders ~/ros2_ws/src"
)
SKIP_HELP = (
    "Leave out topics whose message type can't be decoded, instead of "
    "asking (or, without a terminal, failing). The health checks still "
    "cover them. e.g. --skip-undecodable"
)

RETRY = "retry"
SKIP = "skip"


def load_paths(paths: Optional[list[Path]]) -> None:
    """Load each ``--decoders`` path, or exit 1 naming the one that failed."""
    for p in paths or []:
        try:
            types = load_decoders(p)
        except (OSError, ValueError) as e:
            err_console.print(f"[red]--decoders {rich_escape(str(p))}: {rich_escape(str(e))}[/red]")
            raise typer.Exit(1)
        console.print(f"[dim]Loaded {_count(len(types), 'message type')} from {rich_escape(str(p))}[/dim]")


def ask(problems: list[UndecodableTopic], *, can_skip: bool = True, other_anchor: str = "") -> str:
    """Show what can't be decoded and ask what to do.

    Returns :data:`RETRY` after loading decoders from a path (the caller
    checks again: a definition can still be missing a type it uses) or
    :data:`SKIP` when the user chose to go on without these topics. Exits
    1 when the user stops, and when there's no terminal to ask in or
    nothing to choose. Loading is only offered when a definition could help.
    With ``other_anchor``, how to choose another one, the problem is the
    sync's anchor, which can't be left out.
    """
    loadable, damaged = _loadable(problems), any(t.damaged for t in problems)
    can_skip = can_skip and not other_anchor
    if not _interactive() or not (loadable or can_skip):
        _print_problems(problems, err_console, other_anchor)
        if damaged:
            err_console.print(COPY_AGAIN)
        if loadable:
            err_console.print(
                f"Pass --decoders PATH (a folder of .msg files, or a Python file that calls "
                f"register_decoder) to decode {_them(problems)}, or set {ENV_VAR}=PATH for every command."
            )
        if can_skip:
            err_console.print(f"Pass --skip-undecodable to go on without {_them(problems)}.")
        raise typer.Exit(1)

    _print_problems(problems, console, other_anchor)
    if damaged:
        console.print(COPY_AGAIN)
    options = []
    if loadable:
        options.append((RETRY, "Load decoders from a path (a folder of .msg files, or a Python file)"))
    if can_skip:
        covered = "" if damaged else f"; the health checks still cover {_them(problems)}"
        options.append((SKIP, f"Go on without {_them(problems)}{covered}"))
    options.append(("stop", "Stop"))
    console.print("\nThe built-in decoders can't read these message types. Choose:")
    for key, (_, text) in enumerate(options, 1):
        console.print(f"  [bold]{key}[/bold]  {text}")
    keys = [str(k) for k in range(1, len(options) + 1)]
    choice, _ = options[int(Prompt.ask("Choice", choices=keys, default="1", console=console)) - 1]
    if choice == SKIP:
        return SKIP
    if choice == "stop":
        raise typer.Exit(1)

    while True:
        raw = Prompt.ask("Path to a .msg folder or a Python file", console=console).strip()
        if not raw:
            raise typer.Exit(1)
        try:
            types = load_decoders(raw)
        except (OSError, ValueError) as e:
            console.print(f"[red]{rich_escape(str(e))}[/red]")
            continue
        quoted = rich_escape(shlex.quote(raw))
        console.print(
            f"[green]Loaded {_count(len(types), 'message type')} from {rich_escape(raw)}.[/green] "
            f"[dim]Next time pass --decoders {quoted}, or export {ENV_VAR}={quoted}.[/dim]",
            soft_wrap=True,
        )
        return RETRY


@contextlib.contextmanager
def own_note(module: str = "bag_frame", starts: str = "Left out ") -> Iterator[None]:
    """Silence a warning of ``resurrector.core.<module>`` for a command that
    prints it itself: by default ``BagFrame.export``'s about the topics it
    leaves out, which :func:`left_out_note` prints."""
    log = logging.getLogger(f"resurrector.core.{module}")

    def keep(record: logging.LogRecord) -> bool:
        return not record.getMessage().startswith(starts)

    log.addFilter(keep)
    try:
        yield
    finally:
        log.removeFilter(keep)


def left_out_note(problems: list[UndecodableTopic]) -> None:
    console.print(f"[yellow]{rich_escape(went_without(problems))}[/yellow]")


def info_note(problems: list[UndecodableTopic], judged: bool = True) -> None:
    """The footnote ``info`` and ``quicklook`` print under the topic table. ``judged``: the bag has a health score."""
    if not problems:
        return
    console.print(
        f"[yellow]{_count(len(problems), 'topic')} can't be decoded, so exports and "
        f"plots can't read {'its' if len(problems) == 1 else 'their'} fields"
        f"{f' (health still covers {_them(problems)})' * judged}:[/yellow]"
    )
    for t in problems:
        console.print(f"  [cyan]{rich_escape(t.topic)}[/cyan]  {rich_escape(t.message_type)}: {rich_escape(t.reason)}")
    if _loadable(problems):
        console.print(f"[dim]  Decode {_them(problems)} with --decoders PATH or {ENV_VAR}=PATH "
                      f"(a folder of .msg files, or a Python file that calls register_decoder).[/dim]")


def _loadable(problems: list[UndecodableTopic]) -> bool:
    """Whether definitions could decode any of them (not JSON, say)."""
    return any(t.loadable for t in problems)


def _print_problems(problems: list[UndecodableTopic], out: Console, other_anchor: str = "") -> None:
    if other_anchor:
        for t in problems:
            out.print(f"[bold yellow]{rich_escape(anchor_problem(t))}[/bold yellow] {rich_escape(other_anchor)}", soft_wrap=True)
        return
    out.print(f"[bold yellow]{_count(len(problems), 'topic')} use{'s' if len(problems) == 1 else ''} "
              f"a message type Resurrector can't decode:[/bold yellow]")
    table = Table(show_header=True, header_style="bold", box=None, pad_edge=False)
    table.add_column("Topic", style="cyan")
    table.add_column("Type")
    table.add_column("Why", style="dim")
    for t in problems:
        table.add_row(rich_escape(t.topic), rich_escape(t.message_type), rich_escape(t.reason))
    out.print(table)


def _interactive() -> bool:
    return sys.stdin.isatty() and sys.stdout.isatty()


def _them(problems: list) -> str:
    return "it" if len(problems) == 1 else "them"


def _count(n: int, noun: str) -> str:
    return f"{n} {noun}{'' if n == 1 else 's'}"
