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
frozen (DMG, DEB)      ``sys.executable`` is the binary, or the DEB's
                       ``/usr/bin`` link to it
console script         ``sys.argv[0]`` is the script, or the uv / pipx
                       link to it in their bin folder (kept unresolved:
                       the link is the path that survives an upgrade)
anything else          ``sys.executable -m resurrector``
=====================  ==============================================

The same goes for adding an optional extra: ``pip install
'rosbag-resurrector[x]'`` reaches whichever pip is first on PATH, and
fails or lands elsewhere for a uv tool, a pipx venv, a uv venv (no pip
inside) or the desktop app. :func:`extra_install` names the command for
the way this copy was installed (:func:`install_kind`).
"""

from __future__ import annotations

import hashlib
import os
import re
import shlex
import shutil
import subprocess
import sys
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

COMMAND = "resurrector"
DIST = "rosbag-resurrector"
DEB_COMMAND = Path("/usr/bin/resurrector")  # made by packaging/ubuntu/build_deb.sh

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


@lru_cache(maxsize=None)
def code_version() -> str:
    """What a stored result says it was made by: a kept health score or bag
    summary of another version is worked out again.

    The version number, and in a source checkout a hash of the code that makes
    them too: there it changes under one number."""
    from resurrector import __version__

    root = _package_root()
    if not (root / "pyproject.toml").is_file():
        return __version__
    code = hashlib.sha256()
    for name in ("agent/tools.py", "core/bag_frame.py", "ingest/fast_mcap.py", "ingest/health_check.py",
                 "ingest/parser.py"):
        code.update((root / "resurrector" / name).read_bytes())
    return f"{__version__}+{code.hexdigest()[:8]}"


def _frozen_executable() -> Path:
    """The standalone executable, or the ``/usr/bin`` link to it where the .deb made one:
    the path that survives an upgrade which moves the files behind it."""
    exe = Path(sys.executable)
    try:
        return DEB_COMMAND if DEB_COMMAND.is_symlink() and DEB_COMMAND.samefile(exe) else exe
    except OSError:  # a broken link
        return exe


def this_executable() -> Path | None:
    """The file that runs this install as ``resurrector``: the frozen binary or the console script.

    Also finds the script when this process was started another way (e.g.
    ``python -m resurrector``) by looking in this environment's scripts
    folder. None when there is no such file (e.g. a source checkout run
    with ``python -m``).
    """
    if getattr(sys, "frozen", False):
        return _frozen_executable()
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
        return [str(_frozen_executable())]
    script = self_script()
    if script is not None:
        return [str(script)]
    cmd = [sys.executable]
    # -P keeps a ``resurrector/`` folder in the terminal's cwd from shadowing
    # the installed package. Not when this package is that cwd's source
    # checkout, which only imports from there.
    try:
        cwd = Path.cwd().resolve()
    except OSError:  # the working folder was deleted
        cwd = None
    if sys.version_info >= (3, 11) and _package_root() != cwd:
        cmd.append("-P")
    return [*cmd, "-m", "resurrector"]


def restore_library_path() -> None:
    """Give the programs this process starts the user's LD_LIBRARY_PATH back.

    On Linux the frozen executable's launcher points it at the bundled
    libraries, and child processes inherit that: ``ros2`` and ``mcap`` would
    load the bundled libstdc++, which is older than the one a newer system's
    programs need, and stop. This process read the variable when it started,
    so its own libraries still load. A no-op for every other install.
    """
    if not getattr(sys, "frozen", False) or sys.platform != "linux":
        return
    original = os.environ.pop("LD_LIBRARY_PATH_ORIG", None)  # set only when the user had one
    if original is None:
        os.environ.pop("LD_LIBRARY_PATH", None)
    else:
        os.environ["LD_LIBRARY_PATH"] = original


# PowerShell single-quoted strings also end at the typographic single quotes.
_PS_QUOTES = "'\u2018\u2019\u201a\u201b"


def _ps_quote(s: str) -> str:
    for q in _PS_QUOTES:
        s = s.replace(q, q * 2)
    return "'" + s + "'"


def env_setting(name: str, value: str) -> str:
    """One environment variable as this machine's shell sets it: ``VAR=value``
    in front of a command, or ``$env:VAR='value'`` on a line before it."""
    return f"$env:{name}={_ps_quote(value)}" if WINDOWS else f"{name}={shlex.quote(value)}"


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
        sets = "".join(env_setting(k, v) + "; " for k, v in env.items())
        head = "& " + _ps_quote(argv[0])
        if len(argv) == 1:
            return sets + head
        return sets + head + " --% " + subprocess.list2cmdline(argv[1:])
    return " ".join([env_setting(k, v) for k, v in env.items()] + [shlex.quote(a) for a in argv])


def command_line(*args: str | Path) -> str:
    """``resurrector <args>`` for this install, quoted for the local shell. A
    :class:`Path` is written in full: one that starts with a dash would be
    read as an option."""
    return shell_line([*self_command(), *(os.path.abspath(a) if isinstance(a, Path) else a for a in args)])


def command_prefix(env: dict[str, str] | None = None) -> str:
    """This install's command (after ``env``), for :func:`quote_arg` words
    or ``<placeholders>`` to follow.

    Only the program goes through :func:`shell_line`: the rest of
    :func:`self_command` (``-P -m resurrector``) is plain words in both
    shells, and the ``--%`` shell_line puts after a PowerShell program
    would hand single-quoted arguments on with their quotes.
    """
    argv = self_command()
    return " ".join([shell_line(argv[:1], env), *argv[1:]])


# Arguments made only of these stay bare in PowerShell, so plain Windows
# paths stay readable. The dashboard's quoteArg (src/lib/cliCommand.ts)
# uses the same set.
_POWERSHELL_SAFE = re.compile(r"[A-Za-z0-9_+=:./\\-]+")


def quote_arg(arg: str) -> str:
    """One argument after :func:`command_prefix`, quoted for the same shell."""
    if WINDOWS:
        return arg if _POWERSHELL_SAFE.fullmatch(arg) else _ps_quote(arg)
    return shlex.quote(arg)


# ---------------------------------------------------------------- install kind


def frozen_name() -> str:
    """What a user calls the copy that holds its own Python, to start a sentence."""
    return "The .deb package" if sys.platform == "linux" else "The desktop app"


def install_kind() -> str:
    """How this install was made, from where it lives.

    One of frozen, uv-tool, uvx, uv-run, pipx, pipx-run, pixi, conda, venv
    or plain. uv-run is ``uv run --with`` giving Resurrector from the uv
    cache: a temporary environment, like uvx.
    """
    if getattr(sys, "frozen", False):
        return "frozen"
    prefix = _install_prefix()
    parts = [p.lower() for p in prefix.parts]
    uv_tool_dir = os.environ.get("UV_TOOL_DIR", "").strip()
    if uv_tool_dir and prefix.parent == Path(uv_tool_dir).expanduser():
        return "uv-tool"
    pipx_home = os.environ.get("PIPX_HOME", "").strip()
    if pipx_home:
        root = Path(pipx_home).expanduser()
        if prefix.parent == root / "venvs":
            return "pipx"
        if prefix.parent == root / ".cache":
            return "pipx-run"
    if _in_uv_cache(prefix, "archive"):
        return "uvx"
    if _in_uv_cache(prefix, "builds"):
        return "uv-run"
    if prefix.parent.name == "tools" and "uv" in parts and (prefix / "uv-receipt.toml").is_file():
        return "uv-tool"
    if any("pipx" in p for p in parts):
        if prefix.parent.name == "venvs":
            return "pipx"
        if prefix.parent.name == ".cache" or _in_pipx_cache(prefix):
            return "pipx-run"
    if ".pixi" in prefix.parts:
        return "pixi"
    if (prefix / "conda-meta").is_dir():
        return "conda"
    if sys.prefix != sys.base_prefix:
        return "venv"
    return "plain"


def _in_pipx_cache(prefix: Path) -> bool:
    """``prefix`` is ``<user cache>/pipx/<hash>``, where newer pipx keeps its
    ``pipx run`` environments (older ones: ``.cache/<hash>`` in the pipx home).

    The user cache is ``~/.cache`` or ``XDG_CACHE_HOME`` on Linux,
    ``~/Library/Caches`` on macOS; on Windows the folder is ``pipx\\Cache``.
    """
    folder, above = prefix.parent.name.lower(), prefix.parent.parent
    if folder == "cache":
        return above.name.lower() == "pipx"
    xdg = os.environ.get("XDG_CACHE_HOME", "").strip()
    return folder == "pipx" and (above.name.lower() in (".cache", "caches") or bool(xdg) and above == Path(xdg))


def _in_uv_cache(prefix: Path, bucket: str) -> bool:
    """``prefix`` is an environment in a uv cache's ``<bucket>-vN`` folder.

    uvx and ``uv run --with`` environments live in ``archive-vN``; ``uv run
    --with`` runs from a ``builds-vN/.tmp*`` overlay that uv deletes when the
    command ends. The cache root holds a CACHEDIR.TAG, which also finds a
    cache moved with UV_CACHE_DIR.
    """
    if not re.fullmatch(rf"{bucket}-v\d+", prefix.parent.name) or len(prefix.parents) < 2:
        return False
    return (prefix.parents[1] / "CACHEDIR.TAG").is_file() or "uv" in (p.lower() for p in prefix.parts)


def _package_prefix() -> Path | None:
    """The environment this package is installed in (the folder with its pyvenv.cfg), if it's a venv."""
    root = _package_root()
    for folder in [root, *root.parents][:4]:  # site-packages, lib/pythonX.Y, lib, prefix
        if (folder / "pyvenv.cfg").is_file():
            return folder
    return None


def _install_prefix() -> Path:
    """The environment that holds this install: ``sys.prefix``, except under ``uv run --with``.

    That runs from an overlay uv deletes afterwards, layered on the project's
    venv (when Resurrector is a project dependency) or on a uv cache
    environment (when it came from ``--with``). An install into the
    overlay is lost, so the project's venv is the one to change.
    """
    prefix = Path(sys.prefix)
    if _in_uv_cache(prefix, "builds"):
        home = _package_prefix()
        if home is not None and not _in_uv_cache(home, "archive"):
            return home
    return prefix


def _install_python() -> str:
    """The Python of :func:`_install_prefix`."""
    prefix = _install_prefix()
    if prefix == Path(sys.prefix):
        return sys.executable
    return str(prefix / "Scripts" / "python.exe") if WINDOWS else str(prefix / "bin" / "python")


# ---------------------------------------------------------------- optional extras


@dataclass(frozen=True)
class ExtraInstall:
    """A command that adds optional extras to this install.

    ``command`` is one line to paste into a terminal. It never ends in a
    ``# comment``: zsh doesn't treat ``#`` as a comment interactively, so a
    pasted note would reach the installer. ``note`` is text to show beside
    it ("" when none). ``switches_python`` is True when a ``python`` was
    asked for and the command installs onto it by itself. ``first`` is a
    command to run before ``command`` ("" when none): pipx moves its venv
    to another Python with a separate ``pipx reinstall``.
    """

    command: str
    note: str = ""
    switches_python: bool = False
    first: str = ""


def extra_install(*extras: str, python: str | None = None) -> ExtraInstall:
    """The command that adds ``extras`` to this copy of Resurrector.

    ``python`` is a Python version (``"3.12"``) the extras need, given only
    when this interpreter can't use them. Installers that choose their own
    Python (uv tool, uvx, uv run, pipx run, and the install suggested for
    the desktop app) then install onto it; pipx gets a ``first`` command
    that moves its venv there; anything else gets the plain
    :func:`pip_install_command`, for a new environment on that Python, with
    ``switches_python`` False so the caller says to switch first.

    ==========  ===============================================================
    uv-tool     ``uv tool install`` again with every requirement, ``--with``
                package, Python and index option in the tool's
                ``uv-receipt.toml``, plus the new extras. A plain ``uv tool
                install '<pkg>[x]'`` drops the extras and ``--with`` packages
                the tool had, and ``uv pip install`` into the tool lasts only
                until the next ``uv tool upgrade``. A receipt this can't
                rebuild (an unknown option, a git source, no TOML parser on
                3.10) gets the ``uv pip install`` form, with a note.
    pipx        ``pipx runpip <venv> install '<recorded spec + extras>'``.
                pipx records the runpip spec as the package's source, so it
                restates the extras (and pin, URL or path) the venv has, or
                ``pipx reinstall`` drops them. Another Python: ``first`` is
                ``pipx reinstall --python X <venv>`` (pipx ignores
                ``--python`` with ``install --force``).
    uvx         ``uvx --from '<pkg>[x]' resurrector``, plus a note: a
    pipx-run    temporary copy keeps nothing (``pipx run --spec`` and
    uv-run      ``uv run --with`` likewise; see :func:`run_with_extras`)
    pixi        ``pixi add --manifest-path <manifest> --pypi '<pkg>[x]'``
    frozen      ``pipx install '<pkg>[x]'``, or ``uv tool install`` where
                pipx or a Python the extras install on is missing (uv
                downloads one), plus a note: the app can't load extras.
                See :func:`_frozen_install`.
    venv        ``uv add --project <dir>`` in a uv project (``uv sync`` would
                remove a ``uv pip`` install); else ``<python> -m pip
                install``, or ``uv pip install --python <python>`` where
                the env has no pip (uv makes venvs without it)
    plain,      ``<python> -m pip install`` (``--user`` for a user-site
    conda       install), or the ``uv pip`` form without pip
    ==========  ===============================================================

    Where the command restates the whole requirement (uvx, pipx run, uv run,
    pixi, pipx), the extras already installed here (:func:`installed_extras`)
    are kept in it.

    ``--python`` comes before the requirement (and pipx's switch is a
    separate ``first`` command), so a command that switches Python never
    contains this install's plain command: the dashboard's export dialog
    tells "install the extra" from "switch Python first" by that
    (``installWontFix``).
    """
    if not extras:
        raise ValueError("extra_install needs at least one extra")
    kind = install_kind()
    if kind == "uv-tool":
        return _uv_tool_install(extras, python)
    if kind in TEMPORARY_KINDS:
        tool, keep = TEMPORARY_KINDS[kind]
        # The same for every extra, so doctor can print it once.
        note = (f"{tool} runs a temporary copy, so the extra is there only when Resurrector starts "
                f"from this command (add the subcommand, e.g. mcp). To keep it, use {keep} with the extra.")
        return ExtraInstall(run_with_extras(*extras, python=python) or "", note, switches_python=bool(python))
    if kind == "frozen":
        return _frozen_install(extras, python)
    if kind == "pipx":
        return _pipx_install(extras, python)
    if python:
        return ExtraInstall(pip_install_command(*extras))
    if kind == "pixi":
        manifest = _pixi_manifest()
        if manifest is not None:
            req = _requirement(extras, installed_extras())
            return ExtraInstall(shell_line(["pixi", "add", "--manifest-path", str(manifest), "--pypi", req]))
    if kind == "venv":
        project = _uv_project()
        if project is not None:
            # uv add merges the new extras with the ones the project already lists.
            return ExtraInstall(shell_line(["uv", "add", "--project", str(project), _requirement(extras)]))
    return ExtraInstall(shell_line(_pip_argv(_requirement(extras), kind)))


# Installs that run from a temporary environment: (how it's named, the
# installer that keeps a copy).
TEMPORARY_KINDS = {
    "uvx": ("uvx", "uv tool install"),
    "pipx-run": ("pipx run", "pipx install"),
    "uv-run": ("uv run --with", "uv tool install"),
}


def run_with_extras(*extras: str, args: tuple[str, ...] = (), python: str | None = None) -> str | None:
    """For a temporary copy (uvx, ``pipx run``, ``uv run --with``): the command
    that starts one with ``extras`` (and the extras it has now), then ``args``.

    An install into a temporary copy is gone when it exits, so the extra has
    to be in the command that starts it. None for any other kind of install.
    """
    kind = install_kind()
    if kind not in TEMPORARY_KINDS:
        return None
    req = _requirement(extras, installed_extras())
    py = ["--python", python] if python else []
    head = {
        "uvx": ["uvx", *py, "--from", req],
        "pipx-run": ["pipx", "run", *py, "--spec", req],
        "uv-run": ["uv", "run", *py, "--with", req],
    }[kind]
    return shell_line([*head, COMMAND, *args])


# The newest Python this package is tested on (pyproject.toml's classifiers).
_NEWEST_PYTHON = (3, 14)


def _frozen_install(extras: tuple[str, ...], python: str | None) -> ExtraInstall:
    """The Python package beside the desktop app, which can't load extras.

    The app's own Python says nothing about the ones on this machine, so an
    extra that needs certain versions (:func:`_frozen_pythons`) gets one that
    is installed, by its command name: pipx before 1.5 takes no bare version,
    and no pipx downloads one unless asked. uv takes both, so it's the answer
    when no such Python, or no pipx, is here.
    """
    note = (f"{frozen_name()} can't load optional extras. This installs Resurrector as a Python "
            "package with the extra; use that copy's resurrector command for this feature.")
    versions = _frozen_pythons(extras) or ([python] if python else [])
    installed = next((f"python{v}" for v in versions if _python_starts(shutil.which(f"python{v}"))), None)
    if shutil.which("pipx") and (installed or not versions):
        tool, pin = ["pipx", "install"], installed
    else:
        tool, pin = ["uv", "tool", "install"], versions[0] if versions else None
        if not shutil.which("uv"):
            note += " It needs uv, which also downloads Python: https://docs.astral.sh/uv/getting-started/installation/"
    return ExtraInstall(shell_line([*tool, *(["--python", pin] if pin else []), _requirement(extras)]),
                        note, switches_python=bool(pin))


def _frozen_pythons(extras: tuple[str, ...]) -> list[str]:
    """The Pythons on which ``extras`` install everything, best first
    ([] when any recent one does)."""
    minors = []
    if "all-exports" in extras:
        # tensorflow (RLDS) has wheels only up to a platform's newest Python.
        from resurrector.core.export import TENSORFLOW_MIN_PYTHON, TENSORFLOW_PLATFORMS, _running_platform

        _, system, machine = _running_platform()
        newest = TENSORFLOW_PLATFORMS.get((system, machine))
        if newest is not None:
            minors.append(range(newest[1], TENSORFLOW_MIN_PYTHON[1] - 1, -1))
    if "lerobot" in extras:
        from resurrector.core.lerobot_export import LEROBOT_MIN_PYTHON

        minors.append(range(LEROBOT_MIN_PYTHON[1], _NEWEST_PYTHON[1] + 1))
    return [f"3.{m}" for m in minors[0] if all(m in other for other in minors)] if minors else []


@lru_cache(maxsize=None)
def _python_starts(path: str | None) -> bool:
    """Whether ``path`` is a Python that runs: pyenv puts a ``python3.12`` on
    PATH for a version it has but isn't using, and that one only prints an error."""
    if path is None:
        return False
    try:
        return subprocess.run([path, "-c", "import venv"], stdin=subprocess.DEVNULL, capture_output=True,
                              timeout=10).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def extra_install_command(*extras: str, python: str | None = None) -> str:
    """Just the command of :func:`extra_install`."""
    return extra_install(*extras, python=python).command


def package_install_command(package: str) -> str | None:
    """The command that adds another package to this install, or None when nothing
    added would last (a temporary copy, the desktop app)."""
    kind = install_kind()
    if kind == "frozen" or kind in TEMPORARY_KINDS:
        return None
    if kind == "pipx":
        return shell_line(["pipx", "inject", _install_prefix().name, package])
    return shell_line(_pip_argv(package, kind))


def package_upgrade_command(package: str) -> str | None:
    """The command that upgrades a package this install depends on, or None for a copy
    that can't change (a temporary one, the desktop app)."""
    kind = install_kind()
    if kind == "frozen" or kind in TEMPORARY_KINDS:
        return None
    if kind == "uv-tool":  # upgrades what the tool depends on too
        return shell_line(["uv", "tool", "upgrade", _install_prefix().name])
    if kind == "pipx":
        return shell_line(["pipx", "runpip", _install_prefix().name, "install", "-U", package])
    *argv, package = _pip_argv(package, kind)
    return shell_line([*argv, "-U", package])


def version_install_command(version: str) -> str:
    """The command that turns this install into ``version``, extras kept."""
    extras = installed_extras()
    req = f"{_requirement(extras) if extras else DIST}=={version}"
    kind = install_kind()
    if kind in ("venv", "plain", "conda"):
        return shell_line(_pip_argv(req, kind))
    if kind == "pipx":
        return shell_line(["pipx", "install", "--force", req])
    return shell_line(["uv", "tool", "install", req])


def pip_install_command(*extras: str) -> str:
    """``pip install '<pkg>[extras]'``, for a new environment (not this install)."""
    req = _requirement(extras)
    return "pip install " + (_ps_quote(req) if WINDOWS else shlex.quote(req))


def _requirement(*groups) -> str:
    extras = sorted({e for group in groups for e in group})
    return f"{DIST}[{','.join(extras)}]"


def _normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _has_pip() -> bool:
    import importlib.util

    return importlib.util.find_spec("pip") is not None


def _pip_argv(req: str, kind: str) -> list[str]:
    python = _install_python()
    if not _has_pip():
        return ["uv", "pip", "install", "--python", python, req]
    user = ["--user"] if kind == "plain" and _user_site_install() else []
    return [python, "-m", "pip", "install", *user, req]



def _user_site_install() -> bool:
    """True when this package lives in the user site-packages (``pip install --user``)."""
    try:
        import site

        return _package_root() == Path(site.getusersitepackages()).resolve()
    except (AttributeError, OSError):
        return False


def _read_toml(path: Path) -> dict | None:
    try:
        import tomllib
    except ModuleNotFoundError:  # Python 3.10
        try:
            import tomli as tomllib
        except ModuleNotFoundError:
            return None
    try:
        data = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):  # TOMLDecodeError is a ValueError
        return None
    return data if isinstance(data, dict) else None


def _uv_project() -> Path | None:
    """The uv project whose environment this is (``<project>/.venv`` from ``uv sync``), or None.

    Only a project whose pyproject.toml has a ``[project]`` table naming
    another package: ``uv add`` refuses a workspace root without one, and
    can't add this package to its own checkout. Unreadable (no TOML parser
    on 3.10) counts as neither.
    """
    prefix = _install_prefix()
    try:
        cfg = (prefix / "pyvenv.cfg").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    project = prefix.parent
    if not re.search(r"^uv\s*=", cfg, re.M) or not (project / "uv.lock").is_file():
        return None
    meta = (_read_toml(project / "pyproject.toml") or {}).get("project")
    if not isinstance(meta, dict) or not isinstance(meta.get("name"), str) or _normalize(meta["name"]) == DIST:
        return None
    return project


def _pixi_manifest() -> Path | None:
    """The manifest of the pixi project whose environment this is (``<project>/.pixi/envs/<env>``)."""
    prefix = _install_prefix()
    if len(prefix.parents) < 3 or prefix.parent.name != "envs" or prefix.parents[1].name != ".pixi":
        return None
    for name in ("pixi.toml", "pyproject.toml"):
        manifest = prefix.parents[2] / name
        if manifest.is_file():
            return manifest
    return None


# Extras a restated requirement keeps. Not dev and packaging (for working on
# Resurrector itself) or bridge-live (rclpy comes from a ROS 2 install; pip
# can't install it).
_NOT_KEPT = frozenset({"dev", "packaging", "bridge-live"})
_EXTRA_MARKER = re.compile(r"""\bextra\s*==\s*["']([^"']+)["']""")


def installed_extras() -> list[str]:
    """The feature extras whose packages are all installed in this environment.

    An extra counts when it needs at least one package beyond the core
    dependencies (``[lerobot]`` on Python 3.11 adds only Pillow, which is
    core, so it doesn't) and every such package that applies here is
    installed.
    """
    from importlib import metadata

    try:
        requires = metadata.distribution(DIST).requires or []
    except metadata.PackageNotFoundError:
        return []
    core: set[str] = set()
    by_extra: dict[str, list[tuple[str, str]]] = {}
    for line in requires:
        spec, _, marker = line.partition(";")
        m = re.match(r"\s*([A-Za-z0-9][A-Za-z0-9._-]*)", spec)
        if not m:
            continue
        name = _normalize(m.group(1))
        extra = _EXTRA_MARKER.search(marker)
        if extra is None:
            core.add(name)
        else:
            by_extra.setdefault(extra.group(1), []).append((name, marker.strip()))
    found = []
    for extra, reqs in by_extra.items():
        if extra in _NOT_KEPT:
            continue
        needed = [name for name, marker in reqs if name not in core and _applies(marker, extra)]
        if needed and all(_dist_installed(name) for name in needed):
            found.append(extra)
    return sorted(found)


def _applies(marker: str, extra: str) -> bool:
    """Whether a requirement's marker holds here for ``extra``.

    ``packaging`` evaluates it (plotly, a core dependency, brings it in);
    without it, only a marker that says nothing but the extra counts.
    """
    try:
        from packaging.markers import InvalidMarker, Marker
    except ImportError:
        rest = _EXTRA_MARKER.sub("", marker).strip("() \t")
        return rest == ""
    try:
        return Marker(marker).evaluate({"extra": extra})
    except InvalidMarker:
        return False


def _dist_installed(name: str) -> bool:
    from importlib import metadata

    try:
        metadata.distribution(name.replace("-", "_"))
    except metadata.PackageNotFoundError:
        try:
            metadata.distribution(name)
        except metadata.PackageNotFoundError:
            return False
    return True


# ---------------------------------------------------------------- pipx


def _pipx_install(extras: tuple[str, ...], python: str | None) -> ExtraInstall:
    venv = _install_prefix().name  # with any --suffix
    runpip = shell_line(["pipx", "runpip", venv, "install", *_pipx_spec(extras)])
    if not python:
        return ExtraInstall(runpip)
    # pipx ignores --python with install --force. reinstall --python rebuilds
    # the venv on it from the recorded spec; runpip then adds the extras. Two
    # commands, not one joined with &&: that line would contain the plain
    # runpip line, which the dashboard reads as "this install's command fixes it".
    return ExtraInstall(runpip, first=shell_line(["pipx", "reinstall", "--python", python, venv]))


def _pipx_spec(extras: tuple[str, ...]) -> list[str]:
    """The pip words for runpip: the venv's recorded source with every extra merged in.

    pipx 1.19 records a runpip spec that names the main package as the
    package's source (1.11 doesn't), and ``pipx reinstall`` rebuilds from
    that source. So the spec keeps the extras already there, and the
    recorded pin, URL, path or ``--editable``; a bare ``'<pkg>[x]'`` would
    drop the other extras and swap a checkout or URL for PyPI.
    """
    import json

    add = {*extras, *installed_extras()}
    try:
        meta = json.loads((_install_prefix() / "pipx_metadata.json").read_text(encoding="utf-8"))
        main = meta["main_package"]
        spec, pip_args = main["package_or_url"], main.get("pip_args") or []
    except (OSError, ValueError, KeyError, TypeError):
        return [_requirement(add)]
    merged = _merge_spec_extras(spec, add) if isinstance(spec, str) else None
    if merged is None:
        return [_requirement(add)]
    return ["-e", merged] if isinstance(pip_args, list) and {"-e", "--editable"} & set(pip_args) else [merged]


_SPEC_NAME = re.compile(r"\s*([A-Za-z0-9][A-Za-z0-9._-]*)\s*(?:\[([^\]]*)\])?\s*(.*)", re.S)
_TRAILING_EXTRAS = re.compile(r"(.*?)(?:\[([^\]]*)\])?\s*", re.S)


def _merge_spec_extras(spec: str, add: set[str]) -> str | None:
    """``spec`` (a pipx ``package_or_url``) with extras ``add`` merged in, or None if it isn't one this knows."""
    def merged(recorded: str | None) -> str:
        names = {e.strip() for e in (recorded or "").split(",") if e.strip()}
        known = {_normalize(e) for e in names}
        return ",".join(sorted(names | {e for e in add if _normalize(e) not in known}))

    m = _SPEC_NAME.fullmatch(spec)
    if m and _normalize(m.group(1)) == DIST and not m.group(3).startswith((":", "/", "\\")):
        rest = m.group(3)
        sep = " " if rest.startswith(("@", ";")) else ""
        return f"{m.group(1)}[{merged(m.group(2))}]{sep}{rest}"
    if "://" in spec and not spec.lstrip().startswith(DIST):
        return f"{DIST}[{merged(None)}] @ {spec.strip()}"
    p = _TRAILING_EXTRAS.fullmatch(spec)
    if p and (Path(p.group(1)).is_absolute() or re.match(r"[A-Za-z]:[\\/]", p.group(1))):
        return f"{p.group(1)}[{merged(p.group(2))}]"
    return None


# ---------------------------------------------------------------- uv tool


def _uv_tool_install(extras: tuple[str, ...], python: str | None) -> ExtraInstall:
    argv = _uv_tool_reinstall(extras, python)
    if argv is not None:
        return ExtraInstall(shell_line(argv), switches_python=bool(python))
    if python:
        req = _requirement(extras, installed_extras())
        return ExtraInstall(shell_line(["uv", "tool", "install", "--python", python, req]), switches_python=True)
    req = _requirement(extras)
    return ExtraInstall(
        shell_line(["uv", "pip", "install", "--python", sys.executable, req]),
        note=("uv tool upgrade removes it again. To keep it, reinstall with uv tool install, "
              "listing this extra with every extra and --with package you installed it with."),
    )


# Receipt keys rebuilt below. Anything else, or a non-empty constraints /
# overrides list (those come from files), means the reinstall can't
# reproduce the tool, so the caller falls back to uv pip.
_RECEIPT_KEYS = frozenset({"requirements", "python", "entrypoints", "options", "constraints", "overrides",
                           "build-constraint-dependencies"})
# [tool.options] keys that are one value or a list, and their flag.
_RECEIPT_FLAGS = {
    "index-url": "--index-url",
    "extra-index-url": "--extra-index-url",
    "find-links": "--find-links",
    "index-strategy": "--index-strategy",
    "keyring-provider": "--keyring-provider",
    "resolution": "--resolution",
    "prerelease": "--prerelease",
    "fork-strategy": "--fork-strategy",
    "exclude-newer": "--exclude-newer",
    "link-mode": "--link-mode",
    "torch-backend": "--torch-backend",
}
_RECEIPT_SWITCHES = {
    "no-index": "--no-index",
    "compile-bytecode": "--compile-bytecode",
    "no-sources": "--no-sources",
    "no-build": "--no-build",
    "no-binary": "--no-binary",
    "no-build-isolation": "--no-build-isolation",
}


def _uv_tool_reinstall(extras: tuple[str, ...], python: str | None) -> list[str] | None:
    """``uv tool install`` argv that rebuilds this tool from its receipt with ``extras`` added, or None."""
    receipt = _read_toml(Path(sys.prefix) / "uv-receipt.toml") or {}
    tool = receipt.get("tool")
    if not isinstance(tool, dict) or set(tool) - _RECEIPT_KEYS:
        return None
    if any(tool.get(k) for k in ("constraints", "overrides", "build-constraint-dependencies")):
        return None
    reqs = tool.get("requirements")
    if not isinstance(reqs, list) or not all(isinstance(r, dict) for r in reqs):
        return None
    main = next((r for r in reqs if _normalize(str(r.get("name", ""))) == DIST), None)
    if main is None:
        return None
    for ep in tool.get("entrypoints") or []:
        # --with-executables-from: not rebuilt.
        if not isinstance(ep, dict) or _normalize(str(ep.get("from", DIST))) != DIST:
            return None
    head = _receipt_requirement(main, extras, main=True)
    if head is None:
        return None
    py = python or tool.get("python")
    if py is not None and not isinstance(py, str):
        return None
    # --python first: see extra_install.
    argv = ["uv", "tool", "install", *(["--python", py] if py else []), *head]
    for r in reqs:
        if r is main:
            continue
        arg = _receipt_requirement(r, (), main=False)
        if arg is None:
            return None
        argv += arg
    options = _receipt_options(tool.get("options") or {})
    if options is None:
        return None
    return [*argv, *options]


def _receipt_requirement(r: dict, add: tuple[str, ...], *, main: bool) -> list[str] | None:
    """The argv words for one receipt requirement, with extras ``add`` added: the package, or ``--with <req>``."""
    if set(r) - {"name", "extras", "marker", "specifier", "url", "path", "directory", "editable"}:
        return None  # git, subdirectory, index pins, ...
    name, recorded = r.get("name"), r.get("extras", [])
    if not isinstance(name, str) or not isinstance(recorded, list) \
            or not all(isinstance(e, str) for e in recorded):
        return None
    if any(not isinstance(r[k], str) for k in ("marker", "specifier", "url", "path", "directory", "editable")
           if k in r):
        return None
    extras = sorted({*recorded, *add})
    marker = r.get("marker")
    tail = f" ; {marker}" if marker else ""
    bracket = f"[{','.join(extras)}]" if extras else ""
    if "editable" in r:
        path = r["editable"]
        if marker or not Path(path).is_absolute():
            return None
        return ["-e", path + bracket] if main else ["--with-editable", path + bracket]
    if "url" in r:
        req = f"{name}{bracket} @ {r['url']}{tail}"
    elif "path" in r or "directory" in r:
        path = r.get("path") or r.get("directory")
        if not Path(path).is_absolute():
            return None
        req = f"{name}{bracket} @ {Path(path).as_uri()}{tail}"
    else:
        req = f"{name}{bracket}{r.get('specifier', '')}{tail}"
    return [req] if main else ["--with", req]


def _receipt_options(options: dict) -> list[str] | None:
    """Flags for a receipt's ``[tool.options]``: ``uv tool install`` replaces them with its own."""
    if not isinstance(options, dict):
        return None
    out: list[str] = []
    for key, value in options.items():
        if key in _RECEIPT_SWITCHES and isinstance(value, bool):
            out += [_RECEIPT_SWITCHES[key]] if value else []
        elif key in _RECEIPT_FLAGS and isinstance(value, str):
            out += [_RECEIPT_FLAGS[key], value]
        elif key in _RECEIPT_FLAGS and isinstance(value, list) and all(isinstance(v, str) for v in value):
            for v in value:
                out += [_RECEIPT_FLAGS[key], v]
        elif key == "index" and isinstance(value, list):
            for index in value:
                flag = _receipt_index(index)
                if flag is None:
                    return None
                out += flag
        else:
            return None
    return out


def _receipt_index(index) -> list[str] | None:
    """``--index`` / ``--default-index`` for one ``[[tool.options.index]]`` entry, or None."""
    if not isinstance(index, dict) or not isinstance(index.get("url"), str):
        return None
    # Explicit indexes, flat indexes and custom auth have no flag form.
    if set(index) - {"name", "url", "explicit", "default", "format", "authenticate"} or index.get("explicit") \
            or index.get("format", "simple") != "simple" or index.get("authenticate", "auto") != "auto":
        return None
    if index.get("default"):
        return ["--default-index", index["url"]]
    name = index.get("name")
    return ["--index", f"{name}={index['url']}" if name else index["url"]]
