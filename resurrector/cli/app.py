"""The ``typer.Typer`` every command is registered on.

The shell expands ``~`` only where a word starts with it: ``-o ~/out`` is
fine, but ``--output=~/out``, a quoted path, a Makefile and
``subprocess.run`` hand it over as typed, and the command would then look for
(or create) a folder named ``~``. Doing it here, for every ``Path``
parameter, means a new command can't forget to.
"""

from __future__ import annotations

import functools
from pathlib import Path
from typing import Any, Callable

import typer
from rich.console import Console
from rich.markup import escape

from resurrector.core.exceptions import ConversionError, UnreadableBagError
from resurrector.core.paths import user_path

err_console = Console(stderr=True, soft_wrap=True)


def _expanded(value: Any) -> Any:
    if isinstance(value, Path):
        return user_path(value)
    if isinstance(value, (list, tuple)):
        return type(value)(_expanded(v) for v in value)
    return value


class App(typer.Typer):
    """``typer.Typer`` whose commands get their ``Path`` values with ``~``
    expanded, and answer a bag that turns out to be damaged while it's read
    with one line on stderr and exit 1."""

    def command(self, *args: Any, **kwargs: Any) -> Callable[[Callable], Callable]:
        register = super().command(*args, **kwargs)

        def decorate(fn: Callable) -> Callable:
            @functools.wraps(fn)  # Typer reads the options from fn's signature
            def run(*a: Any, **kw: Any) -> Any:
                try:
                    return fn(*a, **{name: _expanded(value) for name, value in kw.items()})
                except (UnreadableBagError, ConversionError) as e:
                    err_console.print(f"[red]{escape(str(e))}[/red]")
                    raise typer.Exit(1)

            register(run)
            return fn

        return decorate
