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

from resurrector.core.paths import user_path


def _expanded(value: Any) -> Any:
    if isinstance(value, Path):
        return user_path(value)
    if isinstance(value, (list, tuple)):
        return type(value)(_expanded(v) for v in value)
    return value


class App(typer.Typer):
    """``typer.Typer`` whose commands get their ``Path`` values with ``~`` expanded."""

    def command(self, *args: Any, **kwargs: Any) -> Callable[[Callable], Callable]:
        register = super().command(*args, **kwargs)

        def decorate(fn: Callable) -> Callable:
            @functools.wraps(fn)  # Typer reads the options from fn's signature
            def run(*a: Any, **kw: Any) -> Any:
                return fn(*a, **{name: _expanded(value) for name, value in kw.items()})

            register(run)
            return fn

        return decorate
