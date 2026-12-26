"""``--json`` on the CLI commands: one option, one writer.

``--json PATH`` writes the file and prints "<what> saved to <PATH>", as
qc, diff, benchmark and contract check did before 0.10.0. ``--json -``
prints the JSON alone on stdout: the option's callback sends everything
else the command prints (tables, notes, prompts, stray ``print()`` calls)
to stderr before any of it is printed, so an agent can parse stdout. The
JSON is the same bytes either way: indent 2, as the files always were, or
compact when a result with an agent budget fits it only that way.

A leaf module: it imports no command, so every CLI module (``main``,
``agent``) can declare its ``--json`` with it.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Optional

import typer
from resurrector.cli.console import Console
from resurrector.cli.errors import os_reason
from resurrector.cli.writing import STDOUT_NAMES, WRITERS, file_to_write
from resurrector.core.small_file import write_whole
from rich.markup import escape

_console = Console()
_err_console = Console(stderr=True, soft_wrap=True)

# The real stdout, while a `--json -` command line runs. A stack so a
# nested invocation (a test calling the app inside a command) still finds
# its own.
_SAVED_STDOUT: list = []


def is_stdout(dest: Optional[Path | str]) -> bool:
    """``--json -``, or stdout by a name of its own: the JSON goes to stdout."""
    return str(dest) == "-" or str(dest) in STDOUT_NAMES


class _StdoutToStderr:
    """``sys.stdout`` points at ``sys.stderr`` from enter to exit.

    A class, not a ``@contextmanager`` generator: a generator left
    suspended (a usage error after ``--json -`` was parsed) runs its
    ``finally`` when it's garbage collected, and would then set
    ``sys.stdout`` to whatever it saved, long after the command ended.
    """

    def __enter__(self) -> "_StdoutToStderr":
        self._real = sys.stdout
        _SAVED_STDOUT.append(self._real)
        sys.stdout = sys.stderr
        return self

    def __exit__(self, *exc) -> None:
        sys.stdout = self._real
        if _SAVED_STDOUT and _SAVED_STDOUT[-1] is self._real:
            _SAVED_STDOUT.pop()


def route_stdout_to_stderr(ctx: typer.Context) -> None:
    """Send everything printed from now until the command line ends to stderr.

    Registered on the root context: Click closes it when the command line
    ends, whether the command returns, raises, or a later parameter fails
    to parse (the command's own context is never closed in that case).
    Rich consoles made with no file look up ``sys.stdout`` on every print,
    so they follow. Always the ``ctx`` Typer passes in, never
    ``click.get_current_context()``: Typer 0.29 runs its own copy of
    Click, and a plain install has no ``click`` package at all.
    """
    ctx.find_root().with_resource(_StdoutToStderr())


def _json_dest(ctx: typer.Context, param: typer.CallbackParam, value: Optional[Path]) -> Optional[Path]:
    """``--json`` callback: with ``-``, route the command's other output to stderr."""
    if str(value) == "-":
        route_stdout_to_stderr(ctx)
    return file_to_write(ctx, param, value)


WRITERS.append(_json_dest)


def json_option(help: str):
    """The ``--json`` option every command shares (see :func:`emit_json`)."""
    return typer.Option(
        "--json", callback=_json_dest, readable=False,  # os.access says no to /dev/stdout on a pipe
        help=f"{help} An earlier file there is replaced. Pass - to print the JSON on stdout, "
             "with everything else on stderr. "
             "e.g. --json -",
    )


def _default(o: Any) -> Any:
    # Paths only. Anything else json can't write is a bug in the payload
    # (a numpy scalar, a naive datetime): fail loudly instead of printing
    # str(o), which turns 42 into "42".
    if isinstance(o, Path):
        return str(o)
    raise TypeError(f"{type(o).__name__} in a --json payload: convert it first ({o!r})")


def emit_json(payload: Any, dest: Path, saved: str) -> None:
    """Write ``payload`` as JSON to ``dest``: stdout for ``-``, else a file
    followed by "<saved> saved to <dest>" on stdout. A file that can't be
    written is a one-line error and exit 1."""
    text = json.dumps(payload, indent=2, default=_default)
    limit = (payload.get("budget") or {}).get("max_bytes") if isinstance(payload, dict) else None
    if limit and len(text) + 1 > limit:
        text = json.dumps(payload, default=_default)
    if is_stdout(dest):
        out = _SAVED_STDOUT[0] if _SAVED_STDOUT else sys.stdout
        out.write(text + "\n")
        out.flush()
        return
    try:
        write_whole(dest, text)
    except OSError as e:
        _err_console.print(f"[red]Can't write {escape(str(dest))}: {escape(os_reason(e))}[/red]")
        raise typer.Exit(1)
    _console.print(f"[green]{saved} saved to {escape(str(dest))}[/green]", soft_wrap=True)
