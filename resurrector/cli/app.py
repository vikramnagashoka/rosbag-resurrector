"""The ``typer.Typer`` every command is registered on.

What every command needs is done here, so a new command can't forget it:

- ``~`` in a ``Path`` value. The shell expands it only where a word starts
  with it: ``-o ~/out`` is fine, but ``--output=~/out``, a quoted path, a
  Makefile and ``subprocess.run`` hand it over as typed, and the command
  would then look for (or create) a folder named ``~``.
- An exception the command lets out: one or two sentences on stderr and
  exit 1, from :mod:`resurrector.cli.errors`.
- An option typed without its value (``--sync -f parquet``). Click takes the
  next option for the value, and then blames the word after it, or writes to
  a folder named ``--overwrite``.
- An empty path (``scan "$BAGS"`` with no BAGS set), which is the current folder to Python.
- A file to write that the command also reads (:func:`~resurrector.cli.writing.check_outputs`).
- An error about a setting names the flag that sets it, not the argument it
  is in Python (:data:`resurrector.core.units.FLAGS`).
- The examples in ``--help``: one command per line. Markdown, which Typer
  reads docstrings as, runs them together into one paragraph.
- Output a stream can't encode (:func:`~resurrector.cli.console.tolerant_streams`).
"""

from __future__ import annotations

import errno
import functools
import inspect
import re
import textwrap
from pathlib import Path
from typing import Any, Callable

import typer
from rich.markup import escape
from typer.core import TyperCommand

from resurrector.cli.console import Console, tolerant_streams
from resurrector.cli.writing import check_outputs, files_named
from resurrector.core.paths import user_path

err_console = Console(stderr=True, soft_wrap=True, highlight=False)

# How a command ends on purpose. Typer brings its own copy of Click or uses
# the installed one, so the base of its usage errors is looked up, not imported.
_ON_PURPOSE = (typer.Exit, typer.Abort,
               next(c for c in typer.BadParameter.__mro__ if c.__name__ == "ClickException"))

_EXAMPLES = re.compile(r"^(Examples?):\n((?:[ \t]+\S.*\n?|[ \t]*\n)+)", re.M)


def _expanded(value: Any) -> Any:
    if isinstance(value, Path):
        return user_path(value)
    if isinstance(value, (list, tuple)):
        return type(value)(_expanded(v) for v in value)
    return value


def _help(doc: str | None) -> str | None:
    """``doc`` with its indented examples as a Markdown code block, which keeps their lines."""
    if doc is None:
        return None
    return _EXAMPLES.sub(
        lambda m: f"{m[1]}:\n\n{textwrap.indent(textwrap.dedent(m[2]), '    ')}", inspect.cleandoc(doc))


def _fail(e: Exception, values: dict[str, Any]) -> None:
    from resurrector.cli.errors import explain

    err_console.print(f"[red]{escape(explain(e, values))}[/red]")
    raise typer.Exit(1)


class _Command(TyperCommand):
    fn: Callable  # what the command runs

    def parse_args(self, ctx: Any, args: list[str]) -> list[str]:
        params = self.get_params(ctx)
        options = {name: p for p in params for name in (*p.opts, *p.secondary_opts) if name.startswith("-")}
        arguments = [p for p in params if not p.opts[0].startswith("-")]
        paths = files_named(self.fn)
        empty = "it's empty. A variable in the command may not be set."
        words, only_arguments, place = iter(args), False, 0
        for word in words:
            if only_arguments or not word.startswith("-") or word == "-":
                if not word and place < len(arguments) and arguments[place].name in paths:
                    raise typer.BadParameter(empty, ctx=ctx, param_hint=arguments[place].name.upper())
                if place < len(arguments) and arguments[place].nargs == 1:
                    place += 1
                continue
            if word == "--":
                only_arguments = True
                continue
            name, given, value = word.partition("=")
            if (option := options.get(name if given else word)) is None:
                if word.startswith("--"):
                    break  # no such option, which Click says
                continue  # -fparquet
            if option.is_flag or option.count:
                continue
            if not given:
                value = next(words, None)
                if value is not None and value.split("=")[0] in options:
                    raise typer.BadParameter(
                        f"it needs a value, and {value} is another option.", ctx=ctx, param_hint=word)
            if value == "" and option.name in paths:
                raise typer.BadParameter(empty, ctx=ctx, param_hint=name)
        return super().parse_args(ctx, args)

    def invoke(self, ctx: Any) -> Any:
        from resurrector.core.units import FLAGS

        flags = {p.name: max(p.opts, key=len) for p in self.get_params(ctx) if p.opts[0].startswith("-")}
        token = FLAGS.set(flags)
        try:
            return super().invoke(ctx)
        finally:
            FLAGS.reset(token)


class App(typer.Typer):
    """``typer.Typer`` with this project's paths, errors and help text (see the module)."""

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        tolerant_streams()
        return super().__call__(*args, **kwargs)

    def command(self, *args: Any, **kwargs: Any) -> Callable[[Callable], Callable]:
        def decorate(fn: Callable) -> Callable:
            @functools.wraps(fn)  # Typer reads the options from fn's signature
            def run(*a: Any, **kw: Any) -> Any:
                from resurrector.cli.errors import debug, show_traceback

                kw = {name: _expanded(value) for name, value in kw.items()}
                check_outputs(fn, kw)
                try:
                    return fn(*a, **kw)
                except _ON_PURPOSE as e:
                    # An error the command said in a line itself. Not Ctrl+C (130) or a usage error.
                    if isinstance(e, typer.Exit) and 0 < e.exit_code < 128:
                        show_traceback(e)
                    raise
                except Exception as e:
                    if type(e).__name__ == "InterruptException":  # DuckDB's, for a Ctrl+C while it works
                        raise KeyboardInterrupt from None
                    if debug() or (isinstance(e, OSError) and e.errno == errno.EPIPE):
                        raise  # EPIPE: `| head` closed the pipe, which Click ends quietly
                    _fail(e, kw)

            cls = type("_Command", (_Command,), {"fn": staticmethod(fn)})
            super(App, self).command(*args, **{"help": _help(fn.__doc__), "cls": cls, **kwargs})(run)
            return fn

        return decorate
