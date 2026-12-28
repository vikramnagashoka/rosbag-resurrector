"""What a CLI command that writes files does when it can't, or is stopped.

The writers put a file under its final name only once it is whole, and
clean up after any exception. This turns what ended them into one line and
an exit code, and makes ``kill`` and a closed terminal go the same way as
Ctrl-C instead of ending the process with the temporary files still there.

:func:`file_to_write` keeps an option that names a file from naming a bag or
other data, and :func:`check_outputs` from naming what the command reads.
"""

from __future__ import annotations

import contextlib
import errno
import os
import signal
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Annotated, Any, Optional, TypeVar, get_args, get_origin, get_type_hints

import typer
import typer.models
from rich.markup import escape as rich_escape

from resurrector.cli.console import Console
from resurrector.cli.errors import os_reason
from resurrector.core.exceptions import EarlierExportError, FolderInUseError
from resurrector.core.paths import user_path

err_console = Console(stderr=True, soft_wrap=True)


def file_to_replace(param: typer.CallbackParam, value: Optional[Path]) -> Optional[Path]:
    """Callback of an option that names a small file the command reads, or
    writes: refuses a recording, a table, the index and other data, before the
    command reads anything.

    ``resurrector qc --json *.mcap`` is why: the shell makes the first bag of
    the folder the file to write.
    """
    from resurrector.core.small_file import why_not_replace

    if value is not None and str(value) != "-" and (why := why_not_replace(value)):
        raise typer.BadParameter(f"{value} {why}. {_takes(param.opts[0])}")
    return value


# Stdout by a name of its own. With one of these, as with --json -, everything else goes to stderr.
STDOUT_NAMES = {"/dev/stdout", "/dev/fd/1", "/proc/self/fd/1"}


def file_to_write(ctx: typer.Context, param: typer.CallbackParam, value: Optional[Path]) -> Optional[Path]:
    """Callback of every option that names a report, a log or another small
    file to write: :func:`file_to_replace`, and a place it can be written to.
    Found out after an hour of exporting, it costs the hour."""
    file_to_replace(param, value)
    check_writable(param.opts[0], value)
    if str(value) in STDOUT_NAMES:
        from resurrector.cli.jsonout import route_stdout_to_stderr

        route_stdout_to_stderr(ctx)
    return value


def check_writable(option: str, value: Optional[Path]) -> None:
    from resurrector.core.small_file import why_not_write

    if value is not None and str(value) != "-" and (why := why_not_write(value)):
        raise typer.BadParameter(f"{value} {why}. {_takes(option)}", param_hint=option)


def keep_file(output: Path, overwrite: bool, option: str = "-o") -> None:
    """End the command if ``output`` is there and wasn't asked to go: a
    report or contract may have been edited, or be somebody's notes. Not for
    ``--json``, which is written anew on each run."""
    from resurrector.core.small_file import is_open_already

    if user_path(output).is_file() and not is_open_already(output) and not overwrite:
        err_console.print(f"[red]{rich_escape(str(output))} already exists. Pass --overwrite to replace it, or "
                          f"write another file with {option}.[/red]", highlight=False)
        raise typer.Exit(1)


WRITERS = [file_to_replace, file_to_write]  # and the callback of --json, which calls it


def _takes(option: str) -> str:
    return f"{option} takes the file to write{', or - for the terminal' if option == '--json' else ''}."


def _takes_path(hint: Any) -> bool:
    return hint is Path or any(map(_takes_path, get_args(hint)))


def files_named(command: Callable) -> dict[str, tuple[str, bool]]:
    """The parameters of ``command`` that take a path: what each is called on
    the command line, and whether it is a file to write. From the function's
    annotations, not from Click's parameters, which differ between Typer's versions."""
    named = {}
    for name, hint in get_type_hints(command, include_extras=True).items():
        # Python 3.10 has Optional[Annotated[...]] for one whose default is None.
        hint = next((h for h in (hint, *get_args(hint)) if get_origin(h) is Annotated), hint)
        if get_origin(hint) is Annotated and _takes_path(hint.__origin__):
            info = hint.__metadata__[0]
            # In Annotated the first name given to typer.Option is still in ``default``.
            names = [d for d in (info.default, *(info.param_decls or ())) if str(d).startswith("--")]
            is_option = isinstance(info, typer.models.OptionInfo)
            label = names[0] if names else f"--{name.replace('_', '-')}" if is_option else name.upper()
            named[name] = (label, info.callback in WRITERS)
    return named


def check_outputs(command: Callable, values: dict[str, Any]) -> None:
    """Refuse a file to write that is also a file the command reads or
    writes under another option: ``benchmark --metrics m.json --json m.json``
    would put the report in place of the metrics."""
    from resurrector.core.small_file import same_file

    given = {name: v if isinstance(v, (list, tuple)) else [v] for name, v in values.items()}
    named = files_named(command)
    for name, (option, writes) in named.items():
        for out in given.get(name, ()) if writes else ():
            for other, (label, _) in named.items():
                if other != name and any(p is not None and "-" not in (str(p), str(out)) and same_file(out, p)
                                         for p in given.get(other, ()) if out is not None):
                    raise typer.BadParameter(f"{out} is what {label} names too. {_takes(option)}", param_hint=option)


class _Stopped(KeyboardInterrupt):
    """A signal other than Ctrl-C asked the command to stop."""

    def __init__(self, signum: int):
        self.signum = signum


@contextlib.contextmanager
def writing(output: Path, what: str, *, option: str = "-o") -> Iterator[None]:
    """Run a command's writing part. ``what`` starts the sentence when it is
    stopped ("Export"); ``option`` is how to choose another ``output``."""
    try:
        with _signals_as_exceptions():
            yield
    except KeyboardInterrupt as e:
        signum = getattr(e, "signum", signal.SIGINT)
        finished = getattr(e, "finished", None)  # it came while the files moved to their names
        err_console.print(
            f"[yellow]{what} stopped. Nothing was written to {rich_escape(str(output))}.[/yellow]" if finished is None
            else f"[yellow]{what} was finished when it was stopped. It is in {rich_escape(str(finished))}.[/yellow]")
        raise typer.Exit(128 + signum)
    except EarlierExportError:
        raise  # not a disk that refused: the command says what is in the way
    except OSError as e:
        err_console.print(f"[red]{rich_escape(cant_write(output, e, option))}[/red]")
        raise typer.Exit(1)


T = TypeVar("T")


def exporting(ctx: typer.Context, output: Path, bag: Path, write: Callable[[Path], T]) -> T:
    """``write(folder)`` as :func:`writing` runs it, into ``output``, or into
    a folder of ``bag``'s own when -o wasn't given and the default folder
    holds another recording's export: ``./export-run_2``, said in a line.

    Only at a terminal. A script stops on the error instead: it would read
    the default folder next, and take the other recording's data for this one's.
    """
    from resurrector.cli.undecodable import _interactive

    asked = ctx.get_parameter_source("output")
    may_move = asked is not None and asked.name == "DEFAULT" and _interactive()
    own = [f"{output.name}-{bag.stem}{n}" for n in ["", *(f"-{n}" for n in range(2, 100))]] if may_move else []
    first = None
    for folder in [output, *map(output.with_name, own)]:
        try:
            with writing(folder, "Export"):
                if first is not None:
                    err_console.print(f"[dim]{rich_escape(first)} This one goes to {rich_escape(str(folder))}.[/dim]")
                return write(folder)
        except EarlierExportError as e:
            if not (own and e.other_recording):
                raise
            first = first or e.problem.replace(", so nothing was written", "")
    raise AssertionError("no free folder in a hundred")


def cant_write(output: Path, e: OSError, option: str = "-o") -> str:
    """Why ``output`` couldn't be written, and what to do."""
    if e.errno in (errno.ENOSPC, getattr(errno, "EDQUOT", None)):
        return f"Can't write to {output}: the disk is full. Free some space, or choose another place with {option}."
    # The folder that refused, not the hidden one inside it or beside the
    # file: .resurrector-partial-12ab, .run.mcap.12ab.partial, .demo.mcap.12ab.tmp.
    named = Path(os.fsdecode(e.filename)) if isinstance(e.filename, (str, bytes)) else output
    hidden = any(p.startswith(".") and ("partial" in p or p.startswith(f".{output.name}.")) for p in named.parts)
    where = output if hidden else named
    todo = ("Run it again" if e.errno == errno.ESTALE else
            f"Run it again then, or choose another place with {option}" if isinstance(e, FolderInUseError) else
            f"Choose another place with {option}")
    return f"Can't write to {where}: {os_reason(e)}. {todo}."


@contextlib.contextmanager
def _signals_as_exceptions() -> Iterator[None]:
    """SIGTERM and SIGHUP as exceptions, so the writers clean up. A signal
    the caller ignores (nohup) or handles stays as it is."""
    def stop(signum, frame):
        raise _Stopped(signum)

    changed = []
    if threading.current_thread() is threading.main_thread():
        for name in ("SIGTERM", "SIGHUP"):  # Windows has no SIGHUP
            signum = getattr(signal, name, None)
            if signum is not None and signal.getsignal(signum) is signal.SIG_DFL:
                signal.signal(signum, stop)
                changed.append(signum)
    try:
        yield
    finally:
        for signum in changed:
            signal.signal(signum, signal.SIG_DFL)
