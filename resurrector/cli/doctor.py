"""`resurrector doctor` — one-command environment readiness check.

Verifies which features are available with the current install and flags
what's missing. Designed to be the first thing a new user runs.
"""

from __future__ import annotations

import importlib.util
import os
import platform
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from resurrector.cli.console import Console, Table
from rich.markup import escape


@dataclass
class CheckResult:
    name: str
    status: str  # "pass" | "warn" | "fail"
    detail: str
    fix_hint: str = ""
    # "core"     — required for the basic install to work; warn/fail counts toward summary
    # "optional" — extras (vision, bridge, …); not installed by default and not a problem
    # "setup"    — the user's shell (is `resurrector` on PATH); shown with its fix, not counted
    tier: str = "core"
    # Shown once under the fixes, e.g. that uvx runs a temporary copy.
    note: str = ""


def _style(status: str) -> str:
    return {
        "pass": "[green]OK[/green]",
        "warn": "[yellow]WARN[/yellow]",
        "fail": "[red]FAIL[/red]",
    }.get(status, status)


def _optional_style(status: str) -> str:
    # Soften the "WARN" for optional extras so a clean install doesn't look broken.
    if status == "warn":
        return "[dim]not installed[/dim]"
    return _style(status)


def _check_python() -> CheckResult:
    v = sys.version_info
    version = f"{v.major}.{v.minor}.{v.micro}"
    if v < (3, 10):
        return CheckResult(
            "Python", "fail", f"{version} — need 3.10+",
            "Upgrade Python to 3.10 or newer",
        )
    return CheckResult("Python", "pass", version)


def _check_module(name: str, feature: str, fix: str, tier: str = "core") -> CheckResult:
    from resurrector.core.capabilities import import_problem

    if problem := import_problem(name):
        if problem.endswith("not installed"):
            return CheckResult(feature, "warn", problem, fix, tier=tier)
        return CheckResult(feature, "fail", problem, tier=tier)  # what it names is missing, not the package
    return CheckResult(feature, "pass", f"{name} available", tier=tier)


def _owner(path: Path) -> str:
    try:
        import pwd

        return pwd.getpwuid(path.stat().st_uid).pw_name
    except (ImportError, KeyError, OSError):
        return ""


def _unwritable_index(db: Path) -> CheckResult | None:
    """A fail when the index folder or file exists but this user can't write it.

    Old .deb installs run with `sudo -E` left ~/.resurrector owned by root;
    then every scan and the demo fail with "Permission denied".
    """
    import shlex

    from resurrector.core.paths import resurrector_home

    index_dir = db.parent
    if os.access(index_dir, os.W_OK | os.X_OK):
        if not db.exists() or os.access(db, os.R_OK | os.W_OK):
            return None
        problem = db
    else:
        problem = index_dir
    owner = _owner(problem)
    detail = (f"{problem} is not writable by you" + (f" (owned by {owner})" if owner else "")
              + "; scans and the demo will fail")
    if os.name == "nt":
        return CheckResult("Index location", "fail", detail, f"Give your user write access to {problem}")
    if index_dir == resurrector_home():
        fix = f'sudo chown -R "$USER" {shlex.quote(str(index_dir))}'
    elif problem == db:
        fix = f'sudo chown "$USER" {shlex.quote(str(db))}'
    else:  # a custom RESURRECTOR_DB_PATH folder: don't suggest taking it over
        fix = "Set RESURRECTOR_DB_PATH to a file in a folder you can write to"
    return CheckResult("Index location", "fail", detail, fix)


def _index_damage(db: Path) -> tuple[str, str] | None:
    """What's wrong with the index and what to do, or None when every row of
    it reads (or another process has it open, so it was fine for that one)."""
    import duckdb

    from resurrector.core.paths import DB_PATH_ENV
    from resurrector.ingest.indexer import connect_index, index_holder, index_problem

    try:
        with connect_index(db, read_only=True) as conn:
            for (table,) in conn.execute("SELECT table_name FROM duckdb_tables()").fetchall():
                # Reads every column without holding the rows. Not the image
                # embeddings: they can be gigabytes.
                if table != "frame_embeddings":
                    conn.execute(f'SELECT bit_xor(hash(t)) FROM "{table}" t').fetchone()
    except duckdb.Error as e:
        return None if index_holder(e) else index_problem(db, e, option=DB_PATH_ENV)
    return None


def _check_index_path() -> CheckResult:
    """The index the CLI and dashboard use: RESURRECTOR_DB_PATH, else RESURRECTOR_HOME/index.db."""
    from resurrector.core.paths import default_index_path

    db = default_index_path()
    index_dir = db.parent
    if not index_dir.exists():
        above = next(p for p in index_dir.absolute().parents if p.exists())
        if not os.access(above, os.W_OK | os.X_OK):
            return CheckResult(
                "Index location", "fail", f"{index_dir} can't be created: {above} is not writable by you",
                "Set RESURRECTOR_HOME to a folder you can write to",
            )
        return CheckResult("Index location", "pass", f"{index_dir} (the first scan creates it)")
    unwritable = _unwritable_index(db)
    if unwritable is not None:
        return unwritable
    try:
        if db.exists():
            if damage := _index_damage(db):
                what, fix = damage
                return CheckResult("Index location", "fail", f"{db}: {what}", fix)
            size_mb = db.stat().st_size / (1024 * 1024)
            return CheckResult(
                "Index location", "pass", f"{db} ({size_mb:.1f} MB)",
            )
        return CheckResult(
            "Index location", "pass", f"{index_dir} exists (no index yet)",
        )
    except OSError as e:
        return CheckResult(
            "Index location", "fail", f"cannot access: {e}",
            f"Check permissions on {index_dir}",
        )


def _check_allowed_roots() -> CheckResult:
    from resurrector.core.paths import resolve_allowed_roots

    raw = os.environ.get("RESURRECTOR_ALLOWED_ROOTS", "")
    if not raw:
        return CheckResult(
            "Dashboard allowed roots", "pass",
            "default: home, temp, the folder the dashboard starts in, RESURRECTOR_HOME",
            "RESURRECTOR_ALLOWED_ROOTS replaces these folders with the ones it names",
        )
    roots = [str(r) for r in resolve_allowed_roots()]
    if not roots:
        return CheckResult(
            "Dashboard allowed roots", "warn",
            f"RESURRECTOR_ALLOWED_ROOTS={raw} allows no folder from here (a relative folder doesn't count in /)",
            "Use absolute paths in RESURRECTOR_ALLOWED_ROOTS",
        )
    return CheckResult(
        "Dashboard allowed roots", "pass",
        f"{len(roots)} root(s): " + ", ".join(roots[:2]) + ("…" if len(roots) > 2 else ""),
    )


def _same_file(a: str | Path, b: str | Path) -> bool:
    try:
        return os.path.samefile(a, b)
    except OSError:
        return False


def _under(child: str | Path, parent: str | Path) -> bool:
    try:
        return Path(child).resolve().is_relative_to(Path(parent).resolve())
    except (OSError, ValueError):
        return False


# Where the DMG app's "Install Command" (and the frozen fix below) links the CLI.
_FROZEN_LINK = Path("/usr/local/bin/resurrector")


def _install_kind() -> str:
    """:func:`resurrector.core.invocation.install_kind`, looked up per call so tests can pin it."""
    from resurrector.core import invocation

    return invocation.install_kind()


def _shell_name() -> str:
    return Path(os.environ.get("SHELL", "")).name


def _activate(folder: Path) -> str:
    """The command that activates the venv whose scripts are in ``folder``, for this shell."""
    import shlex

    from resurrector.core.invocation import WINDOWS, _ps_quote

    if WINDOWS:
        return f"& {_ps_quote(str(folder / 'Activate.ps1'))}"
    script = {"fish": "activate.fish", "csh": "activate.csh", "tcsh": "activate.csh"}.get(_shell_name(), "activate")
    return f"source {shlex.quote(str(folder / script))}"


def _conda_env() -> str:
    import shlex

    prefix = Path(sys.prefix)
    if prefix.parent.name == "envs":
        return shlex.quote(prefix.name)
    if (prefix / "condabin").is_dir() or (prefix / "envs").is_dir():
        return "base"
    return shlex.quote(str(prefix))  # a `conda create -p <path>` env


def _prepend(folder: Path) -> tuple[str, str]:
    """(fix, note) that puts ``folder`` first on PATH in new terminals."""
    import shlex

    from resurrector.core.invocation import WINDOWS, _ps_quote

    if WINDOWS:
        user_path = "[Environment]::GetEnvironmentVariable('Path','User')"
        return (f"[Environment]::SetEnvironmentVariable('Path', {_ps_quote(str(folder) + ';')} + {user_path}, 'User')",
                "then open a new terminal")
    shell = _shell_name()
    if shell == "fish":
        return f"fish_add_path --move {shlex.quote(str(folder))}", ""
    line = "export PATH=" + shlex.quote(str(folder)) + ':"$PATH"'
    if shell == "zsh":
        rc = '"${ZDOTDIR:-$HOME}/.zshrc"'
    elif shell == "bash":
        rc = "~/.bash_profile" if sys.platform == "darwin" else "~/.bashrc"
    else:
        return line, "add it to your shell's startup file"
    return f"echo {shlex.quote(line)} >> {rc}", "then open a new terminal"


def _env_fix(kind: str) -> tuple[str, str] | None:
    """The fix for installs a shell reaches by activating them (venv, conda, pixi)."""
    import shlex

    if kind == "conda":
        return f"conda activate {_conda_env()}", "run it in each new terminal"
    if kind == "pixi":
        project = Path(sys.prefix).parents[2]  # <project>/.pixi/envs/<env>
        return f"cd {shlex.quote(str(project))} && pixi shell", "pixi puts the environment on PATH inside `pixi shell`"
    return None


def _path_fix(exe: Path) -> tuple[str, str]:
    """(copy-pasteable fix, note) that puts ``exe``'s install on PATH when nothing is there."""
    import shlex

    from resurrector.core.invocation import WINDOWS

    kind = _install_kind()
    if kind == "uv-tool":
        return "uv tool update-shell", "then open a new terminal"
    if kind == "pipx":
        return "pipx ensurepath", "then open a new terminal"
    if kind in ("uvx", "uv-run"):
        tool = "uvx" if kind == "uvx" else "uv run --with"
        return ("uv tool install rosbag-resurrector && uv tool update-shell",
                f"{tool} runs a temporary copy; this installs it and puts uv's bin folder on PATH; "
                "then open a new terminal")
    if kind == "pipx-run":
        return ("pipx install rosbag-resurrector && pipx ensurepath",
                "pipx run uses a temporary copy; this installs it and puts pipx's bin folder on PATH; "
                "then open a new terminal")
    env_fix = _env_fix(kind)
    if env_fix:
        return env_fix
    if kind == "venv":
        return _activate(exe.parent), "run it in each new terminal, or install with pipx or uv tool to keep the command"
    if kind == "frozen" and not WINDOWS and Path(os.path.abspath(exe)) != _FROZEN_LINK \
            and not _same_file(exe, _FROZEN_LINK):
        note = "or open the app and choose Install Command" if ".app/" in str(exe) else ""
        return (f"sudo mkdir -p {_FROZEN_LINK.parent} && sudo ln -sf {shlex.quote(str(exe))} {_FROZEN_LINK}",
                note)
    return _prepend(exe.parent)


# Putting one of these first on PATH would also put python3, pip and every
# other system command ahead of conda, pyenv, /usr/local/bin and ~/.local/bin.
_SYSTEM_BIN = (Path("/usr/bin"), Path("/bin"), Path("/usr/sbin"), Path("/sbin"))


def _in_system_bin(exe: Path) -> bool:
    return Path(os.path.abspath(exe)).parent in _SYSTEM_BIN


def _uninstall_fix(found: str) -> str:
    """The command that removes the pipx or uv tool install ``found`` comes from, or ""."""
    script = Path(found).resolve()  # pipx and uv tool link their venv's script into ~/.local/bin
    venv = script.parent.parent
    pipx_home = os.environ.get("PIPX_HOME", "").strip()
    uv_tool_dir = os.environ.get("UV_TOOL_DIR", "").strip()
    if (pipx_home and venv.parent == Path(pipx_home).expanduser().resolve() / "venvs") \
            or (venv.parent.name == "venvs" and any("pipx" in p.lower() for p in venv.parent.parts)):
        return f"pipx uninstall {venv.name}"
    if (uv_tool_dir and venv.parent == Path(uv_tool_dir).expanduser().resolve()) \
            or (venv.parent.name == "tools" and "uv" in [p.lower() for p in venv.parent.parts]):
        return f"uv tool uninstall {venv.name}"
    return ""


def _shadow_fix(exe: Path, found: str) -> tuple[str, str]:
    """(fix, note) that makes ``exe`` win over ``found``, another ``resurrector`` earlier on PATH.

    The tool fixes (update-shell, ensurepath, a /usr/local/bin link) only add
    a folder that's already there, so they can't change the order.
    """
    from resurrector.core.invocation import TEMPORARY_KINDS

    kind = _install_kind()
    if kind in TEMPORARY_KINDS:  # its folder is gone tomorrow
        return _path_fix(exe)
    env_fix = _env_fix(kind)
    if env_fix:
        return env_fix
    if kind == "venv":
        return _activate(exe.parent), "activating puts the venv first"
    if _in_system_bin(exe):  # the .deb's /usr/bin/resurrector
        return _uninstall_fix(found), ""
    return _prepend(exe.parent)


def _lookup_path() -> str:
    """PATH as a new terminal sees it.

    uvx and ``pipx run`` put their temporary copy's folder first for the one
    command they run, ``uv run --with`` its overlay, the --with environment
    and the environment the overlay extends, and ``uv run`` puts the project
    venv first; none of those stay on PATH afterwards.
    """
    from resurrector.core.invocation import _in_uv_cache, _package_prefix

    entries = [e for e in os.environ.get("PATH", "").split(os.pathsep) if e]
    kind = _install_kind()
    if kind in ("uvx", "pipx-run", "uv-run"):
        temporary = [sys.prefix]
        if kind == "uv-run" and _package_prefix() is not None:
            temporary.append(str(_package_prefix()))
        entries = [e for e in entries if not any(_under(e, t) for t in temporary)]
    elif os.environ.get("UV") and entries and _under(entries[0], sys.prefix):
        entries = entries[1:]
    base = _overlay_base() if os.environ.get("UV") else None
    if base is not None:
        # After the overlay, uv run --with puts the --with environment and
        # the environment the overlay extends (the project's venv, or the
        # base Python) first, for this one command.
        while entries and _in_uv_cache(Path(entries[0]).parent, "archive"):
            entries = entries[1:]
        if entries and _under(entries[0], base):
            entries = entries[1:]
    return os.pathsep.join(entries)


def _overlay_base() -> Path | None:
    """The environment a ``uv run --with`` overlay extends, from its pyvenv.cfg; None outside one."""
    from resurrector.core.invocation import _in_uv_cache

    prefix = Path(sys.prefix)
    if not _in_uv_cache(prefix, "builds"):
        return None
    try:
        lines = (prefix / "pyvenv.cfg").read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    for line in lines:
        key, sep, value = line.partition("=")
        if sep and key.strip() == "extends-environment" and value.strip():
            return Path(value.strip())
    return None


def _is_shim(found: str) -> bool:
    """A pyenv / asdf / mise shim, which runs whichever install that tool picks."""
    p = Path(found)
    return p.parent.name == "shims" and any(k in str(p).lower() for k in ("pyenv", "asdf", "mise"))


def _check_on_path() -> CheckResult:
    """Whether typing `resurrector` in a new terminal runs this install, with the fix for this kind of install.

    The agent tools' commands and hints name the install by full path (see
    resurrector.core.invocation), so this matters for typing the command by
    hand and for MCP host configs written with a bare name.
    """
    from resurrector.core.invocation import TEMPORARY_KINDS, shell_line, this_executable

    name = "resurrector on PATH"
    me = this_executable()
    found = shutil.which("resurrector", path=_lookup_path())
    if found and (me is None or _same_file(found, me)):
        return CheckResult(name, "pass", found, tier="setup")
    if found and _is_shim(found):
        return CheckResult(name, "pass", f"{found}, a version-manager shim (`pyenv which resurrector` "
                           "or its equivalent shows which install it runs)", tier="setup")
    if me is None:
        return CheckResult(name, "warn", "not on PATH (running from source?)",
                           shell_line([sys.executable, "-m", "resurrector", "--help"]), tier="setup")
    if found:
        fix, note = _shadow_fix(me, found)
        this = "temporary copy" if _install_kind() in TEMPORARY_KINDS else "install"
        detail = f"{found} comes first on PATH, not this {this} ({me}); uninstall that copy"
        if this == "temporary copy":
            detail += " if you install this one"
        elif not _in_system_bin(me):
            detail += ", or put this one first"
    else:
        fix, note = _path_fix(me)
        detail = f"not on PATH; this install is {me}"
    return CheckResult(name, "warn", detail, fix, tier="setup", note=note)


def _check_ros1_converter() -> CheckResult:
    from resurrector.core.capabilities import ros1_convert_install

    feature = "ROS 1 .bag files"
    if path := shutil.which("mcap"):
        return CheckResult(feature, "pass", f"mcap at {path}", tier="optional")
    if importlib.util.find_spec("rosbags") is not None:
        return CheckResult(feature, "pass", "rosbags available", tier="optional")
    how = ros1_convert_install()
    # The table would cut the address, so it goes below the command.
    tool = ("The mcap command-line tool works too: https://mcap.dev/guides/cli "
            "(a separate program, not the mcap Python package).")
    return CheckResult(
        feature, "warn", "needs the [ros1] extra or the mcap command-line tool",
        how["install_command"], tier="optional",
        note="\n".join(filter(None, [how.get("install_note", ""), tool])),
    )


def _ros2_writes_mcap(ros2: str) -> bool:
    """Whether this ROS 2 has its MCAP plugin, which Humble's own packages leave out."""
    # Where a sourced ROS 2 looks for its plugins.
    prefixes = [Path(p) for p in os.environ.get("AMENT_PREFIX_PATH", "").split(os.pathsep) if p]
    if prefixes:
        return any((p / "share" / "rosbag2_storage_mcap").exists() for p in prefixes)
    # Not sourced here, so `ros2` is a script that does it, or starts a container: ask it.
    try:
        said = subprocess.run([ros2, "bag", "record", "--help"], stdin=subprocess.DEVNULL, capture_output=True,
                              text=True, timeout=20).stdout
    except (OSError, UnicodeDecodeError, subprocess.SubprocessError):
        return True  # converting a bag then says what's wrong
    storages = re.search(r"\{([^{}]*\bsqlite3\b[^{}]*)\}", said)
    return storages is None or "mcap" in re.split(r"[,\s]+", storages[1])


def _check_ros2_converter() -> CheckResult:
    from resurrector.core.invocation import shell_line
    from resurrector.ingest.convert import UV_INSTALL, ros2_mcap_plugin, ros2_setup, rosbags_convert

    feature = "ROS 2 .db3 bags"
    path = shutil.which("ros2")
    if not path:
        detail = "needs ROS 2, and ros2 isn't on PATH"
        if setup := ros2_setup():
            return CheckResult(feature, "warn", detail, f"source {setup}", tier="optional")
        install, argv = rosbags_convert()
        convert = f"{shell_line(argv)} --src RECORDING --dst NEW_FOLDER --dst-storage mcap"
        note = [f"Then, to convert a .db3 recording without ROS 2: {convert}" if install else
                "rosbags-convert needs no ROS 2. Open the new folder afterwards.",
                "A .db3 from before ROS 2 Iron holds no message definitions: add --src-typestore ros2_humble (the ROS 2 "
                "that recorded it). Only ROS's own message types convert.",
                "If the command stops with an error, delete NEW_FOLDER before you run it again."]
        if argv[0] == "uvx" and not shutil.which("uvx"):
            note.append(f"uvx comes with uv: {UV_INSTALL}")
        note.append("With ROS 2 installed and sourced, .db3 recordings open directly: "
                    "https://docs.ros.org/en/jazzy/Installation.html")
        return CheckResult(feature, "warn", detail, install or convert, tier="optional", note="\n".join(note))
    if not _ros2_writes_mcap(path):
        return CheckResult(feature, "warn", f"ros2 at {path} can't write MCAP yet",
                           f"sudo apt install {ros2_mcap_plugin()}", tier="optional")
    return CheckResult(feature, "pass", f"ros2 at {path}", tier="optional")


def _check_spec(name: str, feature: str, fix: str, missing_detail: str = "", note: str = "") -> CheckResult:
    """Optional-tier presence check via find_spec — avoids importing heavy
    packages (torch, tensorflow) just to report that they're installed.
    ``fix`` must stay a bare copy-pasteable command; explanations go in
    ``missing_detail``."""
    if importlib.util.find_spec(name) is not None:
        return CheckResult(feature, "pass", f"{name} available", tier="optional")
    return CheckResult(
        feature, "warn", missing_detail or f"{name} not installed", fix, tier="optional", note=note,
    )


def _check_extra(module: str, feature: str, extra: str) -> CheckResult:
    """An optional row whose fix is the command that adds ``extra`` to this install."""
    from resurrector.core.invocation import extra_install

    install = extra_install(extra)
    r = _check_module(module, feature, install.command, tier="optional")
    if r.fix_hint:
        r.note = install.note
    return r


def _check_lerobot() -> CheckResult:
    """LeRobot needs Python 3.12+; on older interpreters the [lerobot]
    extra installs nothing, so say why instead of a bare 'not installed'."""
    from resurrector.core.lerobot_export import LEROBOT_MIN_PYTHON, missing_lerobot_error

    feature = "LeRobot export"
    v = sys.version_info
    floor = ".".join(map(str, LEROBOT_MIN_PYTHON))
    error = missing_lerobot_error(tuple(v[:2]))
    if tuple(v[:2]) < LEROBOT_MIN_PYTHON:
        return CheckResult(
            feature, "warn",
            f"needs Python {floor}+ (this is {v[0]}.{v[1]})",
            error.fix,
            tier="optional", note=error.install_note,
        )
    return _check_spec("lerobot", feature, error.install_command, note=error.install_note)


def _check_rlds() -> CheckResult:
    """RLDS writes TFRecords with tensorflow, which [all-exports] installs
    only where tensorflow ships wheels; elsewhere say why instead of
    pointing at an extra that can't deliver it."""
    from resurrector.core import export
    feature = "RLDS export (tensorflow)"
    if export.export_dependency_problem("rlds") is None:
        return CheckResult(feature, "pass", "tensorflow available", tier="optional")
    error = export._tensorflow_error()
    return CheckResult(
        feature, "warn", export.tensorflow_missing_detail(),
        error.fix, tier="optional", note=error.install_note,
    )


def _check_copilot() -> CheckResult:
    r = _check_extra("anthropic", "AI summary in Explain", "copilot")
    if r.status == "pass" and not os.environ.get("ANTHROPIC_API_KEY"):
        r.detail += "; it needs ANTHROPIC_API_KEY, which isn't set"
    return r


def run_all_checks() -> list[CheckResult]:
    """Run every check and return results."""
    from resurrector.core.capabilities import ros2_fix

    return [
        # --- core ---
        _check_python(),
        CheckResult("OS", "pass", f"{platform.system()} {platform.release()}"),
        _check_module("mcap", "MCAP parser", "pip install mcap (should be bundled)"),
        _check_module("duckdb", "DuckDB index", "pip install duckdb (should be bundled)"),
        _check_module("polars", "Polars", "pip install polars (should be bundled)"),
        _check_module("fastapi", "Dashboard backend", "pip install fastapi uvicorn"),
        # Import name is PIL, pip name is Pillow.
        _check_module("PIL", "Image decoding", "pip install Pillow (should be bundled)"),
        _check_index_path(),
        _check_allowed_roots(),
        # --- shell setup ---
        _check_on_path(),
        # --- optional extras ---
        # Each fix is the command that adds the extra to this install
        # (shell-quoted, so zsh doesn't glob the [extras] brackets).
        _check_extra("cv2", "Video export", "vision-lite"),
        _check_extra("sentence_transformers", "CLIP semantic search", "vision"),
        _check_module("rclpy", "Live ROS 2 bridge", ros2_fix()["install_command"], tier="optional"),
        _check_extra("zarr", "Zarr export", "all-exports"),
        _check_lerobot(),
        _check_rlds(),
        _check_copilot(),
        _check_extra("huggingface_hub", "Publish to Hugging Face", "publish"),
        _check_ros1_converter(),
        _check_ros2_converter(),
    ]


def render(results: list[CheckResult]) -> tuple[int, int, int]:
    """Print the core table, the command-line check and the optional table; return (pass, warn, fail) counts.

    Only core warnings/failures count toward the summary — missing optional
    extras shouldn't make a fresh install look broken.
    """
    console = Console()

    core = [r for r in results if r.tier == "core"]
    setup = [r for r in results if r.tier == "setup"]
    optional = [r for r in results if r.tier == "optional"]

    core_table = Table(title="Core install", show_header=True, header_style="bold")
    core_table.add_column("Check", style="cyan", no_wrap=True)
    core_table.add_column("Status", width=6)
    core_table.add_column("Detail", style="white")
    core_table.add_column("Fix hint", style="dim")

    passed = warned = failed = 0
    for r in core:
        # Escape detail/fix_hint so pip-extras like "[vision]" aren't
        # eaten by Rich's markup parser. _style() output is already markup
        # and must NOT be escaped. A failure's fix goes under the table,
        # where a command stays whole.
        core_table.add_row(r.name, _style(r.status), escape(r.detail),
                           "see below" if r.status == "fail" and r.fix_hint else escape(r.fix_hint))
        if r.status == "pass":
            passed += 1
        elif r.status == "warn":
            warned += 1
        else:
            failed += 1
    console.print(core_table)
    for r in core:
        if r.status == "fail" and r.fix_hint:
            console.print(f"To fix {r.name}:", markup=False, highlight=False)
            console.print("  " + r.fix_hint, markup=False, highlight=False, soft_wrap=True)

    if setup:
        # The shell, not the install: shown with the fix, not counted in the
        # summary. Plain lines, not a table: a table cell cuts a long path
        # with "…", and the fix has to copy whole.
        console.print()
        console.print("[bold]Command line[/bold]")
        for r in setup:
            console.print(f"{_style(r.status)} {escape(r.name)}")
            console.print("  " + r.detail, markup=False, highlight=False, soft_wrap=True)
            if r.fix_hint:
                console.print("  To fix, run:", markup=False, highlight=False)
                console.print("    " + r.fix_hint, markup=False, highlight=False, soft_wrap=True)
                if r.note:
                    console.print(f"  {r.note[0].upper()}{r.note[1:]}.", markup=False, highlight=False, soft_wrap=True)

    if optional:
        opt_table = Table(
            title="Optional extras (install only if you need the feature)",
            show_header=True, header_style="bold dim",
        )
        opt_table.add_column("Feature", style="cyan", no_wrap=True)
        opt_table.add_column("Status", width=14)
        opt_table.add_column("Detail", style="dim")
        for r in optional:
            opt_table.add_row(r.name, _optional_style(r.status), escape(r.detail))
            if r.status == "pass":
                passed += 1
        console.print()
        console.print(opt_table)
        # Under the table, not in a cell: the commands name this install by
        # full path, and a cell would wrap or cut them with "…".
        todo = [r for r in optional if r.status != "pass" and r.fix_hint]
        if todo:
            console.print()
            console.print("To add one:", markup=False, highlight=False)
            for r in todo:
                console.print("  " + r.name, markup=False, highlight=False)
                console.print("    " + r.fix_hint, markup=False, highlight=False, soft_wrap=True)
            for note in dict.fromkeys(n for r in todo for n in r.note.splitlines()):
                console.print(note, markup=False, highlight=False, soft_wrap=True)

    console.print()
    summary = f"[green]{passed} passed[/green]"
    if warned:
        summary += f"  [yellow]{warned} warnings[/yellow]"
    if failed:
        summary += f"  [red]{failed} failed[/red]"
    console.print(summary)

    if failed:
        console.print(
            "\n[red]One or more core checks failed. "
            "Core features may not work until you fix them.[/red]"
        )
    elif warned:
        console.print(
            "\n[yellow]Core install works, but one or more core checks "
            "raised a warning. See the table above.[/yellow]"
        )
    else:
        console.print(
            "\n[green]Core install looks good. "
            "Install optional extras above only if you need those features.[/green]"
        )

    return passed, warned, failed
