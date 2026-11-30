"""How to run this same Resurrector install again, whatever PATH holds.

Commands Resurrector hands to someone else to run (the terminal command in
an agent tool's ``timeout_risk`` error, a hint naming another subcommand)
must reach the install that's running now. A bare ``resurrector`` doesn't:
a venv's ``bin`` is on PATH only while the venv is active, pipx and
``uv tool`` link into ``~/.local/bin``, which is often not on PATH, the
macOS app keeps its binary inside the ``.app``, and an MCP host may have
started this process by full path from an environment the agent's shell
doesn't share. A different install found first on PATH would run another
version. So these commands name the install by full path.

Where a running process finds itself:

=====================  ==============================================
frozen (DMG, DEB)      ``sys.executable`` is the binary
console script         ``sys.argv[0]`` is the script, or the uv / pipx
                       link to it in their bin folder (kept unresolved:
                       the link is the path that survives an upgrade)
anything else          ``sys.executable -m resurrector``
=====================  ==============================================
"""

from __future__ import annotations

import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

COMMAND = "resurrector"

# PowerShell on Windows (the default terminal there), POSIX sh elsewhere.
WINDOWS = os.name == "nt"


def self_script() -> Path | None:
    """The ``resurrector`` console script that started this process, if one did.

    On POSIX a shell that finds the script on PATH passes its full path,
    so a relative ``argv[0]`` (``./resurrector``) is a file here. Only a
    bare name that isn't a file here is looked up on PATH (Windows).
    """
    raw = sys.argv[0] if sys.argv else ""
    if not raw or Path(raw).stem.lower() != COMMAND:
        return None
    p = Path(os.path.abspath(raw))  # absolute, symlinks kept
    for candidate in (p, p.with_suffix(".exe")):  # Windows launchers drop .exe from argv[0]
        if candidate.is_file():
            return candidate
    if not os.path.dirname(raw):
        found = shutil.which(raw)
        if found:
            return Path(os.path.abspath(found))
    return None


def _package_root() -> Path:
    """The folder holding the ``resurrector`` package (site-packages, or a source checkout)."""
    return Path(__file__).resolve().parents[2]


def this_executable() -> Path | None:
    """The file that runs this install as ``resurrector``: the frozen binary or the console script.

    Also finds the script when this process was started another way (e.g.
    ``python -m resurrector``) by looking in this environment's scripts
    folder. None when there is no such file (e.g. a source checkout run
    with ``python -m``).
    """
    if getattr(sys, "frozen", False):
        return Path(sys.executable)
    script = self_script()
    if script is not None:
        return script
    import site
    import sysconfig

    # A scripts folder counts only when this package was installed into it:
    # ~/.local/bin (the user scheme) is shared with pipx and uv tool, whose
    # ``resurrector`` is a different install.
    root = _package_root()
    installed_here = {Path(sysconfig.get_path(k)).resolve() for k in ("purelib", "platlib")}
    folders = []
    if sys.prefix != sys.base_prefix or root in installed_here:  # a venv's scripts are its own
        folders.append(sysconfig.get_path("scripts"))
    try:
        if root == Path(site.getusersitepackages()).resolve():
            folders.append(sysconfig.get_path("scripts", sysconfig.get_preferred_scheme("user")))
    except (AttributeError, KeyError):
        pass
    for folder in filter(None, folders):
        for name in (COMMAND, COMMAND + ".exe"):
            p = Path(folder) / name
            if p.is_file():
                return p
    return None


def self_command() -> list[str]:
    """The argv prefix that runs this install: ``[<binary or script>]`` or ``[python, -m, resurrector]``.

    Uses only how this process was started (see the module docstring), so
    the command runs this install even when another one is on PATH.
    """
    if getattr(sys, "frozen", False):
        return [sys.executable]
    script = self_script()
    if script is not None:
        return [str(script)]
    cmd = [sys.executable]
    # -P keeps a ``resurrector/`` folder in the terminal's cwd from shadowing
    # the installed package. Not when this package is that cwd's source
    # checkout, which only imports from there.
    if sys.version_info >= (3, 11) and _package_root() != Path.cwd().resolve():
        cmd.append("-P")
    return [*cmd, "-m", "resurrector"]


# PowerShell single-quoted strings also end at the typographic single quotes.
_PS_QUOTES = "'\u2018\u2019\u201a\u201b"


def _ps_quote(s: str) -> str:
    for q in _PS_QUOTES:
        s = s.replace(q, q * 2)
    return "'" + s + "'"


def shell_line(argv: list[str], env: dict[str, str] | None = None) -> str:
    """``argv`` (and ``env``) as one line to paste into a terminal.

    POSIX sh quoting (``VAR=value cmd 'arg'``) on macOS and Linux;
    PowerShell (``$env:VAR='value'; & 'cmd' --% arg "arg"``) on Windows.
    ``--%`` hands the rest to the program as written: Windows PowerShell 5.1
    (and pwsh before 7.3) drops the double quotes inside a quoted native
    argument, which would break a JSON ``--args`` value.
    """
    env = env or {}
    if WINDOWS:
        sets = "".join(f"$env:{k}={_ps_quote(v)}; " for k, v in env.items())
        head = "& " + _ps_quote(argv[0])
        if len(argv) == 1:
            return sets + head
        return sets + head + " --% " + subprocess.list2cmdline(argv[1:])
    return " ".join([f"{k}={shlex.quote(v)}" for k, v in env.items()] + [shlex.quote(a) for a in argv])


def command_line(*args: str) -> str:
    """``resurrector <args>`` for this install, quoted for the local shell."""
    return shell_line([*self_command(), *args])
