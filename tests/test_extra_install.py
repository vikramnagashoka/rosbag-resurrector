"""Install hints for optional extras name the command for THIS install.

Would catch: a hint that says ``pip install 'rosbag-resurrector[x]'`` to a
uv tool, a pipx venv, a uv venv (no pip inside), the desktop app, uvx or
pixi, where that pip installs into a different environment or fails, so the
extra never reaches the running Resurrector; and a uv tool reinstall that
drops the extras, ``--with`` packages, Python or index options the tool
already had (``uv tool install 'pkg[a]'`` on a ``pkg[b]`` tool removes b).

Each test puts ``sys.prefix`` where that kind of install lives, so
:func:`invocation.install_kind` and the command are tested together.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import pickle
import re
import shlex
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from resurrector.core import invocation
from resurrector.core.exceptions import MissingExtraError, ResurrectorError

REQ = "rosbag-resurrector[vision]"

try:
    import tomllib  # noqa: F401
    HAVE_TOML = True
except ModuleNotFoundError:  # Python 3.10: invocation falls back to tomli
    try:
        import tomli  # noqa: F401
        HAVE_TOML = True
    except ModuleNotFoundError:
        HAVE_TOML = False
# Without a TOML parser the receipt can't be read, so uv tool gets the uv pip fallback.
needs_toml = pytest.mark.skipif(not HAVE_TOML, reason="no tomllib / tomli to read uv-receipt.toml")


@pytest.fixture
def at(tmp_path, monkeypatch):
    """``at(*parts, venv=True)``: this process runs from ``tmp_path/<parts>``."""
    monkeypatch.delattr(sys, "frozen", raising=False)
    for var in ("UV_TOOL_DIR", "PIPX_HOME"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(invocation, "WINDOWS", False)
    monkeypatch.setattr(invocation, "_has_pip", lambda: True)
    monkeypatch.setattr(invocation, "installed_extras", lambda: [])

    def _at(*parts, venv=True):
        prefix = tmp_path.joinpath(*parts)
        prefix.mkdir(parents=True, exist_ok=True)
        monkeypatch.setattr(sys, "prefix", str(prefix))
        monkeypatch.setattr(sys, "base_prefix", str(tmp_path / "base") if venv else str(prefix))
        monkeypatch.setattr(sys, "executable", str(prefix / "bin" / "python"))
        return prefix

    return _at


def _parses_in_sh(line: str) -> None:
    subprocess.run(["/bin/sh", "-n", "-c", line], check=True)


# ---------------------------------------------------------------- pip-based installs


class TestPipEnvironments:
    def test_venv_runs_this_venvs_pip(self, at, tmp_path):
        prefix = at("My Env's venv")
        cmd = invocation.extra_install_command("vision")
        assert shlex.split(cmd) == [str(prefix / "bin" / "python"), "-m", "pip", "install", REQ]
        _parses_in_sh(cmd)

    def test_venv_without_pip_uses_uv_pip(self, at, monkeypatch):
        """uv creates venvs with no pip; `python -m pip` there fails."""
        prefix = at(".venv")
        monkeypatch.setattr(invocation, "_has_pip", lambda: False)
        cmd = invocation.extra_install_command("vision")
        assert shlex.split(cmd) == ["uv", "pip", "install", "--python", str(prefix / "bin" / "python"), REQ]

    def test_conda_env_runs_its_pip(self, at):
        prefix = at("miniconda3", "envs", "ros", venv=False)
        (prefix / "conda-meta").mkdir()
        assert shlex.split(invocation.extra_install_command("watch")) == [
            str(prefix / "bin" / "python"), "-m", "pip", "install", "rosbag-resurrector[watch]"]

    def test_user_site_install_adds_user(self, at, monkeypatch):
        at("usr", venv=False)
        monkeypatch.setattr(invocation, "_user_site_install", lambda: True)
        assert shlex.split(invocation.extra_install_command("vision"))[3:] == ["install", "--user", REQ]

    def test_uv_project_venv_uses_uv_add(self, at, tmp_path):
        """`uv sync` removes what `uv pip install` added; `uv add` merges extras into the project."""
        prefix = at("proj", ".venv")
        (prefix / "pyvenv.cfg").write_text("home = /usr/bin\nuv = 0.11.15\n")
        (tmp_path / "proj" / "uv.lock").write_text("")
        (tmp_path / "proj" / "pyproject.toml").write_text('[project]\nname = "my-robot"\n')
        cmd = invocation.extra_install_command("vision")
        assert shlex.split(cmd) == ["uv", "add", "--project", str(tmp_path / "proj"), REQ]

    def test_own_checkout_is_not_uv_added_to_itself(self, at, tmp_path):
        prefix = at("rosbag-analyzer", ".venv")
        (prefix / "pyvenv.cfg").write_text("uv = 0.11.15\n")
        (tmp_path / "rosbag-analyzer" / "uv.lock").write_text("")
        (tmp_path / "rosbag-analyzer" / "pyproject.toml").write_text('[project]\nname = "rosbag_resurrector"\n')
        assert " -m pip install " in invocation.extra_install_command("vision")

    def test_virtual_workspace_root_is_not_uv_added(self, at, tmp_path):
        """`uv add` errors in a workspace root with no [project] table."""
        prefix = at("ws", ".venv")
        (prefix / "pyvenv.cfg").write_text("uv = 0.11.15\n")
        (tmp_path / "ws" / "uv.lock").write_text("")
        (tmp_path / "ws" / "pyproject.toml").write_text('[tool.uv.workspace]\nmembers = ["pkgs/*"]\n')
        assert " -m pip install " in invocation.extra_install_command("vision")

    def test_unreadable_pyproject_is_not_uv_added(self, at, tmp_path, monkeypatch):
        """No TOML parser (3.10 without tomli) can't tell this package's own checkout from another project."""
        prefix = at("rosbag-analyzer", ".venv")
        (prefix / "pyvenv.cfg").write_text("uv = 0.11.15\n")
        (tmp_path / "rosbag-analyzer" / "uv.lock").write_text("")
        (tmp_path / "rosbag-analyzer" / "pyproject.toml").write_text('[project]\nname = "rosbag-resurrector"\n')
        monkeypatch.setattr(invocation, "_read_toml", lambda path: None)
        assert " -m pip install " in invocation.extra_install_command("vision")

    def test_extras_are_sorted_and_deduplicated(self, at):
        at("venv")
        assert invocation.extra_install_command("watch", "vision", "watch").endswith(
            "'rosbag-resurrector[vision,watch]'")

    def test_windows_quotes_for_powershell(self, at, monkeypatch, tmp_path):
        at("venv")
        monkeypatch.setattr(invocation, "WINDOWS", True)
        exe = r"C:\Users\O'Brien\venv\Scripts\python.exe"
        monkeypatch.setattr(sys, "executable", exe)
        assert invocation.extra_install_command("vision") == (
            r"& 'C:\Users\O''Brien\venv\Scripts\python.exe' --% -m pip install " + REQ)
        assert invocation.pip_install_command("vision") == f"pip install '{REQ}'"


# ---------------------------------------------------------------- tool installers


class TestToolInstallers:
    def test_pipx_runs_pip_in_its_venv(self, at):
        at("Library", "Application Support", "pipx", "venvs", "rosbag-resurrector@0.9")
        assert shlex.split(invocation.extra_install_command("vision")) == [
            "pipx", "runpip", "rosbag-resurrector@0.9", "install", REQ]

    @pytest.mark.parametrize("kind,parts,head", [
        ("uvx", (".cache", "uv", "archive-v0", "Xy12"), ["uvx", "--from"]),
        ("pipx run", (".local", "pipx", ".cache", "d059dc3"), ["pipx", "run", "--spec"]),
    ])
    def test_temporary_copies_restate_the_requirement_with_their_extras(
            self, at, monkeypatch, kind, parts, head):
        at(*parts)
        monkeypatch.setattr(invocation, "installed_extras", lambda: ["watch"])
        install = invocation.extra_install("vision")
        assert shlex.split(install.command) == [*head, "rosbag-resurrector[vision,watch]", "resurrector"]
        assert "temporary copy" in install.note and "#" not in install.command

    @pytest.mark.parametrize("parts,xdg", [
        ((".cache", "pipx", "d059dc3"), None),
        (("Library", "Caches", "pipx", "d059dc3"), None),
        (("scratch", "pipx", "d059dc3"), "scratch"),
        (("pipx", "Cache", "d059dc3"), None),  # Windows
        ((".local", "pipx", "venvs", "rosbag-resurrector"), "scratch"),
    ])
    def test_pipx_run_is_found_in_the_user_cache(self, at, tmp_path, monkeypatch, parts, xdg):
        """Would have caught: pipx 1.x's `pipx run` taken for a venv, so the install command
        it was told to run changed a folder pipx deletes."""
        monkeypatch.delenv("XDG_CACHE_HOME", raising=False)
        if xdg:
            monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / xdg))
        at(*parts)
        assert invocation.install_kind() == ("pipx" if "venvs" in parts else "pipx-run")

    def test_pixi_adds_to_the_project_manifest(self, at, tmp_path, monkeypatch):
        at("rosproj", ".pixi", "envs", "default")
        (tmp_path / "rosproj" / "pixi.toml").write_text("")
        monkeypatch.setattr(invocation, "installed_extras", lambda: ["all-exports"])
        assert shlex.split(invocation.extra_install_command("vision")) == [
            "pixi", "add", "--manifest-path", str(tmp_path / "rosproj" / "pixi.toml"), "--pypi",
            "rosbag-resurrector[all-exports,vision]"]

    def test_pixi_env_without_a_manifest_uses_its_pip(self, at):
        at("home", ".pixi", "envs", "tools")
        assert " -m pip install " in invocation.extra_install_command("vision")

    @pytest.fixture
    def desktop(self, at, monkeypatch):
        """``desktop(*commands)``: this is the standalone app, on a machine that has only ``commands``."""
        def _desktop(*commands, platform=((3, 12), "Linux", "x86_64")):
            from resurrector.core import export
            at("RosBag Resurrector.app", "Contents", "MacOS")
            monkeypatch.setattr(sys, "frozen", True, raising=False)
            monkeypatch.setattr(invocation.shutil, "which", lambda n: f"/bin/{n}" if n in commands else None)
            monkeypatch.setattr(invocation, "_python_starts", lambda path: path is not None)
            monkeypatch.setattr(export, "_running_platform", lambda: platform)
        return _desktop

    @pytest.mark.parametrize("system,name", [("darwin", "The desktop app "), ("linux", "The .deb package ")])
    @pytest.mark.parametrize("have,tool", [
        (("pipx", "uv"), ["pipx", "install"]),
        ((), ["uv", "tool", "install"]),
        (("uv",), ["uv", "tool", "install"]),
    ])
    def test_desktop_app_installs_the_package(self, desktop, monkeypatch, have, tool, system, name):
        desktop(*have)
        monkeypatch.setattr(sys, "platform", system)
        install = invocation.extra_install("vision")
        assert shlex.split(install.command) == [*tool, REQ]
        assert install.note.startswith(name)
        # A user with neither tool is told where to get one.
        assert ("docs.astral.sh/uv" in install.note) == (not have)

    @pytest.mark.parametrize("extra,have,command", [
        # Ubuntu 24.04 with apt's pipx, which refuses a bare 3.12 as well as a missing 3.13.
        ("all-exports", ("pipx", "python3.12"), "pipx install --python python3.12"),
        ("lerobot", ("pipx", "python3.12"), "pipx install --python python3.12"),
        # Debian 12 and Ubuntu 22.04: fine for tensorflow, too old for LeRobot.
        ("all-exports", ("pipx", "python3.11"), "pipx install --python python3.11"),
        ("lerobot", ("pipx", "uv", "python3.10"), "uv tool install --python 3.12"),
        # Homebrew's newest Python has no tensorflow wheel.
        ("all-exports", ("pipx", "python3.14"), "uv tool install --python 3.13"),
        ("lerobot", ("pipx", "python3.14"), "pipx install --python python3.14"),
        # The newest of several.
        ("all-exports", ("pipx", "python3.11", "python3.13", "python3.14"), "pipx install --python python3.13"),
        ("lerobot", (), "uv tool install --python 3.12"),
    ])
    def test_desktop_app_names_a_python_that_is_here_or_uv(self, desktop, extra, have, command):
        """Would catch: `pipx install --python 3.13` where there is no 3.13. pipx stops with
        "No executable for the provided Python version '3.13' found in PATH"."""
        desktop(*have)
        install = invocation.extra_install(extra)
        assert install.command == f"{command} 'rosbag-resurrector[{extra}]'"
        assert ("docs.astral.sh/uv" in install.note) == (command.startswith("uv") and "uv" not in have)

    def test_desktop_app_on_an_intel_mac_stops_at_tensorflows_last_python(self, desktop):
        desktop("pipx", "python3.13", "python3.12", platform=((3, 12), "Darwin", "x86_64"))
        assert "--python python3.12 " in invocation.extra_install("all-exports").command

    def test_a_python_that_only_prints_an_error_does_not_count(self, tmp_path):
        """pyenv puts python3.12 on PATH for a version it has but isn't using."""
        shim = tmp_path / "python3.12"
        shim.write_text("#!/bin/sh\necho 'pyenv: python3.12: command not found' >&2\nexit 127\n")
        shim.chmod(0o755)
        assert not invocation._python_starts(str(shim))
        assert not invocation._python_starts(None)
        assert invocation._python_starts(sys.executable)

    def test_the_newest_python_offered_is_one_the_package_is_tested_on(self):
        text = (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text()
        minors = [int(m) for m in re.findall(r"Python :: 3\.(\d+)", text)]
        assert invocation._NEWEST_PYTHON == (3, max(minors))

    def test_desktop_app_lerobot_error_installs_on_312(self, desktop):
        from resurrector.core.lerobot_export import missing_lerobot_error
        desktop("pipx", "python3.12")
        for app_python in ((3, 12), (3, 11)):  # the app's own Python doesn't matter
            e = missing_lerobot_error(app_python)
            assert e.python_where == ""
            assert "Install with: pipx install --python python3.12 'rosbag-resurrector[lerobot]'" in str(e)


def _pipx(at, tmp_path, package_or_url=None, pip_args=(), name="rosbag-resurrector"):
    prefix = at(".local", "pipx", "venvs", name)
    if package_or_url is not None:
        meta = {"main_package": {"package": "rosbag-resurrector", "package_or_url": package_or_url,
                                 "pip_args": list(pip_args)}, "pipx_metadata_version": "0.5"}
        (prefix / "pipx_metadata.json").write_text(json.dumps(meta))
    return prefix


class TestPipx:
    """pipx 1.19 records the runpip spec as the package's source and `pipx reinstall`
    rebuilds from it, so a bare 'pkg[x]' would drop the other extras, or swap a
    pinned version, checkout or URL for PyPI."""

    @pytest.mark.parametrize("recorded,pip_args,words", [
        ("rosbag-resurrector[watch]", (), ["rosbag-resurrector[vision,watch]"]),
        ("rosbag_resurrector[Watch]==0.9.0", (), ["rosbag_resurrector[Watch,vision]==0.9.0"]),
        ("rosbag-resurrector[watch]>=0.9; python_version >= '3.10'", (),
         ["rosbag-resurrector[vision,watch]>=0.9; python_version >= '3.10'"]),
        ("rosbag-resurrector @ https://x/rosbag_resurrector-0.9.0-py3-none-any.whl", (),
         ["rosbag-resurrector[vision] @ https://x/rosbag_resurrector-0.9.0-py3-none-any.whl"]),
        ("git+https://github.com/me/rosbag-analyzer@main", ("--index-url", "https://mirror/simple"),
         ["rosbag-resurrector[vision] @ git+https://github.com/me/rosbag-analyzer@main"]),
        ("/home/me/rosbag analyzer[watch]", (), ["/home/me/rosbag analyzer[vision,watch]"]),
        ("/home/me/rosbag-analyzer", ("--editable",), ["-e", "/home/me/rosbag-analyzer[vision]"]),
        ("rosbag-analyzer", (), ["rosbag-resurrector[vision]"]),  # relative: unknown, so the plain requirement
    ], ids=["extras", "pin", "marker", "named-url", "url", "path", "editable", "relative"])
    def test_runpip_restates_the_recorded_source_with_every_extra(self, at, tmp_path, recorded, pip_args, words):
        _pipx(at, tmp_path, recorded, pip_args)
        cmd = invocation.extra_install_command("vision")
        assert shlex.split(cmd) == ["pipx", "runpip", "rosbag-resurrector", "install", *words]
        _parses_in_sh(cmd)

    def test_runpip_keeps_installed_extras_without_metadata(self, at, tmp_path, monkeypatch):
        at(".local", "pipx", "venvs", "rosbag-resurrector@0.9")
        monkeypatch.setattr(invocation, "installed_extras", lambda: ["watch"])
        assert shlex.split(invocation.extra_install_command("vision")) == [
            "pipx", "runpip", "rosbag-resurrector@0.9", "install", "rosbag-resurrector[vision,watch]"]

    def test_switching_python_reinstalls_first(self, at, tmp_path):
        """pipx ignores --python with install --force; reinstall --python moves the venv."""
        _pipx(at, tmp_path, "rosbag-resurrector[watch]")
        install = invocation.extra_install("lerobot", python="3.12")
        assert install.first == "pipx reinstall --python 3.12 rosbag-resurrector"
        assert install.command == "pipx runpip rosbag-resurrector install 'rosbag-resurrector[lerobot,watch]'"
        assert "--force" not in install.first + install.command and not install.switches_python
        e = MissingExtraError("lerobot", "LeRobot export", python="3.12")
        assert str(e) == ("LeRobot export needs the [lerobot] extra. Run pipx reinstall --python 3.12 "
                          "rosbag-resurrector, then: pipx runpip rosbag-resurrector install "
                          "'rosbag-resurrector[lerobot,watch]'")
        assert e.python_where == "Python 3.12+" and e.install_command == install.command


class TestUvRun:
    """`uv run --with` runs from a builds-vN/.tmp* overlay that uv deletes when the command ends."""

    def test_package_from_with_is_a_temporary_copy(self, at, tmp_path, monkeypatch):
        (tmp_path / "cache").mkdir()
        (tmp_path / "cache" / "CACHEDIR.TAG").write_text("Signature: 8a477f597d28d172789f06886806bc55\n")
        archive = tmp_path / "cache" / "archive-v0" / "UXPh"
        (archive / "pyvenv.cfg").parent.mkdir(parents=True)
        (archive / "pyvenv.cfg").write_text("")
        monkeypatch.setattr(invocation, "_package_root", lambda: archive / "lib" / "python3.13" / "site-packages")
        monkeypatch.setattr(invocation, "installed_extras", lambda: ["watch"])
        at("cache", "builds-v0", ".tmpA2cW")
        assert invocation.install_kind() == "uv-run"
        install = invocation.extra_install("vision")
        assert shlex.split(install.command) == ["uv", "run", "--with", "rosbag-resurrector[vision,watch]", "resurrector"]
        assert install.note.startswith("uv run --with runs a temporary copy")

    def test_package_in_the_project_venv_is_added_to_the_project(self, at, tmp_path, monkeypatch):
        venv = tmp_path / "proj" / ".venv"
        venv.mkdir(parents=True)
        (venv / "pyvenv.cfg").write_text("uv = 0.11.15\n")
        (tmp_path / "proj" / "uv.lock").write_text("")
        (tmp_path / "proj" / "pyproject.toml").write_text('[project]\nname = "my-robot"\n')
        monkeypatch.setattr(invocation, "_package_root", lambda: venv / "lib" / "python3.13" / "site-packages")
        at(".cache", "uv", "builds-v0", ".tmpzoDW")
        assert invocation.install_kind() == "venv"
        if HAVE_TOML:
            assert shlex.split(invocation.extra_install_command("vision")) == [
                "uv", "add", "--project", str(tmp_path / "proj"), REQ]
        (tmp_path / "proj" / "uv.lock").unlink()  # not a uv project: that venv's own Python
        assert shlex.split(invocation.extra_install_command("vision")) == [
            str(venv / "bin" / "python"), "-m", "pip", "install", REQ]

    def test_uvx_in_a_moved_cache_is_found_by_its_tag(self, at, tmp_path):
        """UV_CACHE_DIR can put the cache anywhere; its root holds a CACHEDIR.TAG."""
        (tmp_path / "scratch").mkdir()
        (tmp_path / "scratch" / "CACHEDIR.TAG").write_text("")
        at("scratch", "archive-v0", "Xy12")
        assert invocation.install_kind() == "uvx"


# ---------------------------------------------------------------- uv tool


def _tool(at, receipt: str, monkeypatch, tmp_path):
    monkeypatch.setenv("UV_TOOL_DIR", str(tmp_path / "tools"))
    prefix = at("tools", "rosbag-resurrector")
    (prefix / "uv-receipt.toml").write_text(receipt)
    return prefix


class TestUvTool:
    @needs_toml
    def test_rebuilds_the_receipt_with_the_new_extra(self, at, monkeypatch, tmp_path):
        _tool(at, """
[tool]
requirements = [
    { name = "rosbag-resurrector", extras = ["watch"], specifier = ">=0.9", marker = "python_full_version >= '3.10'" },
    { name = "foxglove-schemas" , specifier = "==1.0" },
]
python = "3.12"
entrypoints = [{ name = "resurrector", install-path = "/x/bin/resurrector", from = "rosbag-resurrector" }]

[tool.options]
prerelease = "allow"
find-links = ["file:///wheels"]
index = [{ url = "https://mirror/simple", explicit = false, default = true, format = "simple", authenticate = "auto" },
         { name = "mine", url = "https://mine/simple", explicit = false, default = false, format = "simple", authenticate = "auto" }]
""", monkeypatch, tmp_path)
        cmd = invocation.extra_install_command("vision")
        assert shlex.split(cmd) == [
            "uv", "tool", "install", "--python", "3.12",
            "rosbag-resurrector[vision,watch]>=0.9 ; python_full_version >= '3.10'",
            "--with", "foxglove-schemas==1.0",
            "--prerelease", "allow", "--find-links", "file:///wheels",
            "--default-index", "https://mirror/simple", "--index", "mine=https://mine/simple",
        ]
        _parses_in_sh(cmd)

    @needs_toml
    def test_editable_and_path_sources_keep_their_source(self, at, monkeypatch, tmp_path):
        src = tmp_path / "my src"
        _tool(at, f"""
[tool]
requirements = [
    {{ name = "rosbag-resurrector", editable = {str(src)!r} }},
    {{ name = "plugin", extras = ["x"], directory = {str(src / 'plugin')!r} }},
]
""", monkeypatch, tmp_path)
        assert shlex.split(invocation.extra_install_command("vision")) == [
            "uv", "tool", "install", "-e", f"{src}[vision]",
            "--with", f"plugin[x] @ {(src / 'plugin').as_uri()}"]

    @needs_toml
    def test_switching_python_replaces_the_recorded_one(self, at, monkeypatch, tmp_path):
        _tool(at, '[tool]\nrequirements = [{ name = "rosbag-resurrector" }]\npython = "3.11"\n',
              monkeypatch, tmp_path)
        install = invocation.extra_install("lerobot", python="3.12")
        assert shlex.split(install.command) == [
            "uv", "tool", "install", "--python", "3.12", "rosbag-resurrector[lerobot]"]
        assert install.switches_python

    @pytest.mark.parametrize("receipt", [
        "",  # unreadable
        '[tool]\nrequirements = [{ name = "rosbag-resurrector", git = "https://github.com/x/y" }]\n',
        '[tool]\nrequirements = [{ name = "rosbag-resurrector" }]\nconstraints = [{ name = "numpy" }]\n',
        '[tool]\nrequirements = [{ name = "rosbag-resurrector" }]\n[tool.options]\nconfig-settings = { a = "b" }\n',
        '[tool]\nrequirements = [{ name = "rosbag-resurrector" }]\n[tool.options]\n'
        'index = [{ url = "https://x/simple", explicit = true }]\n',
        '[tool]\nrequirements = [{ name = "rosbag-resurrector", extras = "vision" }]\n',
        '[tool]\nrequirements = [{ name = "rosbag-resurrector" }]\n'
        'entrypoints = [{ name = "other", from = "other-package" }]\n',
    ], ids=["empty", "git", "constraints", "unknown-option", "explicit-index", "bad-extras", "executables-from"])
    def test_receipt_it_cant_rebuild_falls_back_to_uv_pip(self, at, monkeypatch, tmp_path, receipt):
        prefix = _tool(at, receipt, monkeypatch, tmp_path)
        install = invocation.extra_install("vision")
        assert shlex.split(install.command) == [
            "uv", "pip", "install", "--python", str(prefix / "bin" / "python"), REQ]
        assert "uv tool upgrade removes it" in install.note


def _wheel(out: Path, dist: str, version: str, files: dict[str, str], extras=None, script=None) -> None:
    """A hand-rolled wheel, so uv can install it with no index and no build backend."""
    norm = dist.replace("-", "_")
    info = f"{norm}-{version}.dist-info"
    meta = ["Metadata-Version: 2.1", f"Name: {dist}", f"Version: {version}"]
    for extra, deps in (extras or {}).items():
        meta.append(f"Provides-Extra: {extra}")
        meta += [f'Requires-Dist: {d} ; extra == "{extra}"' for d in deps]
    entries = {**files, f"{info}/METADATA": "\n".join(meta) + "\n",
               f"{info}/WHEEL": "Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n"}
    if script:
        entries[f"{info}/entry_points.txt"] = f"[console_scripts]\n{script}\n"
    records = []
    for name, text in entries.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(text.encode()).digest()).rstrip(b"=").decode()
        records.append(f"{name},sha256={digest},{len(text.encode())}")
    entries[f"{info}/RECORD"] = "\n".join([*records, f"{info}/RECORD,,"]) + "\n"
    with zipfile.ZipFile(out / f"{norm}-{version}-py3-none-any.whl", "w") as z:
        for name, text in entries.items():
            z.writestr(name, text)


@needs_toml
@pytest.mark.skipif(shutil.which("uv") is None or os.name == "nt", reason="needs uv and a POSIX shell")
def test_uv_tool_command_keeps_everything_through_an_upgrade(at, monkeypatch, tmp_path):
    """Runs the hint with the real uv, offline, on a stand-in package.

    The tool starts as ``rosbag-resurrector[watch] --with depc``. Adding
    [vision] must keep watch and depc, and a later ``uv tool upgrade`` (to a
    new version) must keep all three: a ``uv pip install`` into the tool
    loses vision on that upgrade, a plain ``uv tool install '...[vision]'``
    loses watch and depc at once.
    """
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    for dep in ("depa", "depb", "depc"):
        _wheel(wheels, dep, "1.0", {f"{dep}/__init__.py": ""})

    def publish(version):
        _wheel(wheels, "rosbag-resurrector", version, {"fake_resurrector/__init__.py": "def main(): pass\n"},
               extras={"vision": ["depa"], "watch": ["depb"]}, script="resurrector = fake_resurrector:main")

    publish("1.0")
    env = {**os.environ, "UV_TOOL_DIR": str(tmp_path / "tools"), "UV_TOOL_BIN_DIR": str(tmp_path / "bin"),
           "UV_CACHE_DIR": str(tmp_path / "cache"), "UV_OFFLINE": "1", "UV_NO_CONFIG": "1",
           "UV_PYTHON_DOWNLOADS": "never"}
    for var in ("UV_INDEX_URL", "UV_DEFAULT_INDEX", "UV_EXTRA_INDEX_URL", "UV_FIND_LINKS", "UV_NO_INDEX"):
        env.pop(var, None)
    py = f"{sys.version_info[0]}.{sys.version_info[1]}"

    def uv(*args):
        r = subprocess.run(["uv", *args], env=env, capture_output=True, text=True, timeout=300)
        assert r.returncode == 0, r.stderr

    uv("tool", "install", "--no-index", "--find-links", str(wheels), "rosbag-resurrector[watch]",
       "--with", "depc", "--python", py)
    monkeypatch.setenv("UV_TOOL_DIR", str(tmp_path / "tools"))
    prefix = at("tools", "rosbag-resurrector")
    assert invocation.install_kind() == "uv-tool"
    cmd = invocation.extra_install_command("vision")
    r = subprocess.run(["/bin/sh", "-c", cmd], env=env, capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stderr
    publish("1.1")
    uv("tool", "upgrade", "rosbag-resurrector")
    (site,) = prefix.glob("lib/python*/site-packages")
    installed = {p.name.split("-")[0] for p in site.glob("*.dist-info")}
    assert {"depa", "depb", "depc"} <= installed, installed
    assert (site / "rosbag_resurrector-1.1.dist-info").is_dir()


# ---------------------------------------------------------------- installed extras


class _Dist:
    def __init__(self, requires):
        self.requires = requires


def test_installed_extras_counts_only_extras_present_here(monkeypatch):
    from importlib import metadata

    have = {"rosbag_resurrector", "pillow", "opencv_python_headless", "watchdog", "rclpy", "pytest"}
    requires = [
        "Pillow>=10", "numpy",
        'Pillow>=10; extra == "vision-lite"', 'opencv-python-headless>=4.8; extra == "vision-lite"',
        'sentence-transformers; extra == "vision"', 'opencv-python-headless; extra == "vision"',
        'watchdog>=4; extra == "watch"',
        # Only Pillow (core) applies below 3.12, so [lerobot] adds nothing there.
        'lerobot[dataset]>=0.6; python_version >= "9.0" and extra == "lerobot"', 'Pillow; extra == "lerobot"',
        'rclpy; extra == "bridge-live"', 'pytest; extra == "dev"',
    ]

    def distribution(name):
        if name.replace("-", "_").lower() not in have:
            raise metadata.PackageNotFoundError(name)
        return _Dist(requires if name == invocation.DIST else [])

    monkeypatch.setattr(metadata, "distribution", distribution)
    assert invocation.installed_extras() == ["vision-lite", "watch"]


# ---------------------------------------------------------------- the exception


class TestMissingExtraError:
    def test_is_an_import_error_naming_this_installs_command(self, at):
        prefix = at("venv")
        e = MissingExtraError("vision-lite", "Video export", "OpenCV")
        assert isinstance(e, ImportError) and isinstance(e, ResurrectorError)
        assert (e.extra, e.feature) == ("vision-lite", "Video export")
        assert e.install_command == f"{prefix}/bin/python -m pip install 'rosbag-resurrector[vision-lite]'"
        assert str(e) == f"Video export needs OpenCV. Install with: {e.install_command}"

    def test_other_python_needed_says_to_switch_first(self, at):
        at("venv")
        e = MissingExtraError("lerobot", "LeRobot export", "the [lerobot] extra", python="3.12")
        assert e.python_where == "Python 3.12+"
        assert str(e) == ("LeRobot export needs the [lerobot] extra. "
                          "Use Python 3.12+, then: pip install 'rosbag-resurrector[lerobot]'")

    @needs_toml
    def test_installer_that_switches_python_needs_no_switch(self, at, monkeypatch, tmp_path):
        _tool(at, '[tool]\nrequirements = [{ name = "rosbag-resurrector" }]\n', monkeypatch, tmp_path)
        e = MissingExtraError("all-exports", "RLDS export", "tensorflow", python="3.13", python_where="Linux")
        assert e.python_where == "" and e.fix == e.install_command
        assert str(e).endswith("Install with: uv tool install --python 3.13 'rosbag-resurrector[all-exports]'")

    def test_note_follows_the_command(self, at):
        at(".cache", "uv", "archive-v0", "Ab")
        e = MissingExtraError("vision", "Semantic search")
        first, note = str(e).split("\n")
        assert first.endswith("Install with: uvx --from 'rosbag-resurrector[vision]' resurrector")
        assert note == e.install_note and "temporary copy" in note

    @pytest.mark.parametrize("kind", ["venv", "uv tool", "uvx", "pipx run", "pipx"])
    def test_switching_command_never_contains_this_installs_command(self, at, monkeypatch, tmp_path, kind):
        """The export dialog (installWontFix in dashboard/app/src/exportOptions.ts) reads a
        reason that contains the extra's command, and no "then: ", as "installing fixes it"."""
        if kind == "uv tool":
            if not HAVE_TOML:
                pytest.skip("no tomllib / tomli to read uv-receipt.toml")
            _tool(at, '[tool]\nrequirements = [{ name = "rosbag-resurrector" }]\n', monkeypatch, tmp_path)
        else:
            at(*{"venv": ("venv",), "uvx": (".cache", "uv", "archive-v0", "Ab"),
                 "pipx run": (".local", "pipx", ".cache", "d0"),
                 "pipx": (".local", "pipx", "venvs", "rosbag-resurrector")}[kind])
        plain = invocation.extra_install_command("all-exports")
        reason = str(MissingExtraError("all-exports", "RLDS export", "tensorflow", python="3.13",
                                       python_where="Linux"))
        assert plain not in reason or "then: " in reason

    def test_pickles(self, at):
        """A worker process's error must unpickle in the parent."""
        at("venv")
        e = MissingExtraError("lerobot", "LeRobot export", python="3.12")
        back = pickle.loads(pickle.dumps(e))
        assert type(back) is MissingExtraError and str(back) == str(e) and back.extra == "lerobot"


# ---------------------------------------------------------------- where the hints show up


@pytest.fixture
def uv_tool(at, monkeypatch, tmp_path):
    if not HAVE_TOML:
        pytest.skip("no tomllib / tomli to read uv-receipt.toml")
    """A uv tool install, whose command can't be mistaken for a pip line."""
    _tool(at, '[tool]\nrequirements = [{ name = "rosbag-resurrector", extras = ["watch"] }]\n',
          monkeypatch, tmp_path)
    return lambda extra: f"uv tool install 'rosbag-resurrector[{extra},watch]'"


def _blocked(monkeypatch, *modules):
    for m in modules:
        monkeypatch.setitem(sys.modules, m, None)



@pytest.mark.parametrize("kind,add,upgrade,version", [
    ("venv", "PIP pyyaml", "PIP -U duckdb", "PIP 'rosbag-resurrector[ros1]==1.2.3'"),
    ("conda", "PIP pyyaml", "PIP -U duckdb", "PIP 'rosbag-resurrector[ros1]==1.2.3'"),
    ("pipx", "pipx inject rr pyyaml", "pipx runpip rr install -U duckdb",
     "pipx install --force 'rosbag-resurrector[ros1]==1.2.3'"),
    ("uv-tool", "PIP pyyaml", "uv tool upgrade rr", "uv tool install 'rosbag-resurrector[ros1]==1.2.3'"),
    ("uvx", None, None, "uv tool install 'rosbag-resurrector[ros1]==1.2.3'"),
    ("frozen", None, None, "uv tool install 'rosbag-resurrector[ros1]==1.2.3'"),
])
def test_a_command_for_another_package_or_version_fits_the_install(monkeypatch, tmp_path, kind, add, upgrade, version):
    """Would catch: a pip command for a pipx copy, or one for a copy that is gone when the command ends."""
    monkeypatch.setattr(invocation, "WINDOWS", False)
    monkeypatch.setattr(invocation, "install_kind", lambda: kind)
    monkeypatch.setattr(invocation, "_install_prefix", lambda: Path("/tools/rr"))
    monkeypatch.setattr(invocation, "_install_python", lambda: "/tools/rr/bin/python")
    monkeypatch.setattr(invocation, "installed_extras", lambda: ["ros1"])
    for pip, start in ((True, "/tools/rr/bin/python -m pip install"),
                       (False, "uv pip install --python /tools/rr/bin/python")):
        monkeypatch.setattr(invocation, "_has_pip", lambda pip=pip: pip)
        got = (invocation.package_install_command("pyyaml"), invocation.package_upgrade_command("duckdb"),
               invocation.version_install_command("1.2.3"))
        assert got == tuple(c and c.replace("PIP", start) for c in (add, upgrade, version))


@pytest.mark.parametrize("platform,rlds,both", [
    (("Linux", "x86_64"), ["3.13", "3.12", "3.11", "3.10"], ["3.13", "3.12"]),
    (("Darwin", "x86_64"), ["3.12", "3.11", "3.10"], ["3.12"]),
])
def test_the_pythons_that_have_every_extra(monkeypatch, platform, rlds, both):
    """Would catch: the desktop app naming a Python that one of two extras doesn't have."""
    monkeypatch.setattr("resurrector.core.export._running_platform", lambda: ((3, 14), *platform))
    assert invocation._frozen_pythons(("all-exports",)) == rlds
    assert invocation._frozen_pythons(("all-exports", "lerobot")) == both
    assert (invocation._frozen_pythons(("lerobot",)), invocation._frozen_pythons(("ros1",))) == (
        ["3.12", "3.13", "3.14"], [])


class TestLibraryMessages:
    def test_video_export(self, uv_tool, monkeypatch, tmp_path):
        from resurrector.core.export import Exporter
        _blocked(monkeypatch, "cv2")
        with pytest.raises(MissingExtraError) as ei:
            Exporter().export_video(None, tmp_path / "x.mp4")
        assert str(ei.value) == f"Video export needs OpenCV. Install with: {uv_tool('vision-lite')}"

    def test_zarr_writer(self, uv_tool, monkeypatch, tmp_path):
        from resurrector.core.export import _stream_zarr
        _blocked(monkeypatch, "zarr")
        with pytest.raises(MissingExtraError, match=r"Install with: uv tool install 'rosbag-resurrector\[all-exports,watch\]'$"):
            _stream_zarr(iter(()), tmp_path, "t")

    def test_clip_model(self, uv_tool, monkeypatch):
        from resurrector.core.vision import CLIPEmbedder
        _blocked(monkeypatch, "sentence_transformers")
        with pytest.raises(MissingExtraError) as ei:
            CLIPEmbedder()._ensure_loaded()
        assert ei.value.extra == "vision" and uv_tool("vision") in str(ei.value)
        assert "pip install" not in str(ei.value)

    def test_openai_backend_names_the_local_one(self, uv_tool):
        """Would catch: ``backend="openai"`` accepted, then failing for every frame
        (OpenAI has no image embedding model)."""
        from resurrector.core.vision import CLIPEmbedder
        with pytest.raises(ValueError) as ei:
            CLIPEmbedder(backend="openai")
        assert "OpenAI has no image embedding model" in str(ei.value)
        assert uv_tool("vision") in str(ei.value) and "\n" not in str(ei.value)

    def test_publish(self, uv_tool, monkeypatch, tmp_path):
        from resurrector.core.publish import publish_dataset
        _blocked(monkeypatch, "huggingface_hub")
        (tmp_path / "ds").mkdir()
        (tmp_path / "ds" / "imu.csv").write_text("timestamp_ns")
        with pytest.raises(MissingExtraError) as ei:
            publish_dataset(tmp_path / "ds", "me/x", dry_run=False)
        assert str(ei.value) == f"Publishing needs the huggingface_hub package. Install with: {uv_tool('publish')}"

    def test_copilot(self, uv_tool, monkeypatch):
        from resurrector.core.copilot import _llm_narrative
        _blocked(monkeypatch, "anthropic")
        with pytest.raises(MissingExtraError) as ei:
            _llm_narrative({}, "model")
        assert str(ei.value) == f"The AI summary needs the anthropic SDK. Install with: {uv_tool('copilot')}"

    @pytest.mark.parametrize("python", [(3, 12), (3, 11)], ids=["py312", "py311"])
    def test_lerobot(self, uv_tool, monkeypatch, python):
        """Would catch: the hint depending on the Python running the tests
        (it read sys.version_info while the export presets read the pinned
        platform, so CI on 3.10/3.11 disagreed with a 3.14 dev box)."""
        from resurrector.core import export
        from resurrector.core.lerobot_export import import_lerobot_dataset
        monkeypatch.setattr(export, "_running_platform", lambda: (python, "Linux", "x86_64"))
        monkeypatch.setitem(sys.modules, "lerobot.datasets.lerobot_dataset", None)
        with pytest.raises(MissingExtraError) as ei:
            import_lerobot_dataset()
        if python >= (3, 12):
            assert str(ei.value) == ("LeRobot export needs the [lerobot] extra (Python 3.12+). "
                                     f"Install with: {uv_tool('lerobot')}")
        else:
            # A uv tool reinstalls onto 3.12 itself.
            assert str(ei.value) == (
                "LeRobot export needs the [lerobot] extra, which needs Python 3.12+ (this is 3.11). "
                "Install with: uv tool install --python 3.12 'rosbag-resurrector[lerobot,watch]'")

    @pytest.mark.parametrize("error,says", [
        (OSError("libtorch.so: cannot open shared object file"), "LeRobot export can't run: lerobot is installed, but "
                                                                 "fails to load: libtorch.so: cannot open"),
        (ImportError("cannot import name 'x' from 'torch'", name="torch"), "fails to load: cannot import name 'x'"),
        (ImportError("'datasets' is required but not installed. Install it with: pip install 'lerobot[dataset]'"),
         "needs the [lerobot] extra"),
    ])
    def test_a_lerobot_that_fails_to_load_is_not_called_missing(self, uv_tool, monkeypatch, error, says):
        """Would catch: a missing system library answered with a command that installs LeRobot again."""
        from resurrector.core import export
        from resurrector.core.lerobot_export import import_lerobot_dataset

        class Fails:
            @staticmethod
            def find_spec(name, path=None, target=None):
                if name.partition(".")[0] == "lerobot":
                    raise error
        monkeypatch.setattr(export, "_running_platform", lambda: ((3, 12), "Linux", "x86_64"))
        for name in [m for m in sys.modules if m.partition(".")[0] == "lerobot"]:
            monkeypatch.delitem(sys.modules, name)
        monkeypatch.setattr(sys, "meta_path", [Fails, *sys.meta_path])
        with pytest.raises(ImportError) as ei:
            import_lerobot_dataset()
        assert says in str(ei.value) and ("Install with" in str(ei.value)) == ("extra" in says)

    def test_capabilities(self, uv_tool):
        from resurrector.core.capabilities import get_capabilities
        caps = {name: cap.to_dict() for name, cap in get_capabilities().items()}
        for name, extra in (("vision", "vision"), ("all_exports", "all-exports"), ("publish", "publish"),
                            ("copilot", "copilot")):
            assert caps[name]["install_command"] == uv_tool(extra)
            assert caps[name]["install_note"] == ""
        assert "ROS 2" in caps["bridge_live"]["install_command"]

    def test_capabilities_carry_the_note(self, at):
        at(".cache", "uv", "archive-v0", "Ab")
        from resurrector.core.capabilities import get_capabilities
        cap = get_capabilities()["vision"].to_dict()
        assert cap["install_command"] == "uvx --from 'rosbag-resurrector[vision]' resurrector"
        assert "temporary copy" in cap["install_note"]

    @pytest.mark.parametrize("system,brew,command", [
        ("Darwin", False, "brew install mcap"),
        ("Linux", True, "brew install mcap"),
        ("Linux", False, "Download the mcap CLI for your platform from https://github.com/foxglove/mcap/releases "
                         "and put it on PATH"),
    ])
    def test_mcap_cli_command_is_one_line_without_comments(self, monkeypatch, system, brew, command):
        """The dashboard pastes install_command into a copy block; interactive zsh passes a
        `# macOS` comment to brew as formula names. The desktop app gets this command: it
        can't load the [ros1] extra."""
        from resurrector.core import capabilities, invocation
        monkeypatch.setattr(invocation, "install_kind", lambda: "frozen")
        monkeypatch.setattr(capabilities.platform, "system", lambda: system)
        monkeypatch.setattr(capabilities.shutil, "which", lambda name: "/x/brew" if brew and name == "brew" else None)
        cap = capabilities.get_capabilities()["ros1_convert"]
        assert cap.install_command == command
        assert ("releases" in cap.install_note) is (command == "brew install mcap")

    def test_ros1_bag_hint_adds_the_extra_to_this_install(self, tmp_path, monkeypatch):
        """Would have caught: the [ros1] extra changing nothing for a .bag, and no hint naming it."""
        import sys

        from resurrector.ingest import convert
        from resurrector.ingest.parser import parse_bag
        bag = tmp_path / "run 1.bag"
        bag.write_bytes(b"#ROSBAG V2.0\n")
        monkeypatch.setattr(convert.shutil, "which", lambda name: None)
        monkeypatch.setitem(sys.modules, "rosbags.rosbag1", None)  # not importable
        with pytest.raises(NotImplementedError) as ei:
            parse_bag(bag)
        msg = str(ei.value)
        assert "rosbag-resurrector[ros1]" in msg and "https://mcap.dev/guides/cli" in msg
        with pytest.raises(NotImplementedError, match="^ROS 1 .bag recordings are read by .*auto_convert=True"):
            parse_bag(bag, auto_convert=False)
