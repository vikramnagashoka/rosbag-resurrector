"""resurrector.core.invocation: commands that run this install whatever PATH holds.

Would catch: a generated command that says bare ``resurrector`` (fails in an
agent's shell when the venv isn't active, when pipx/uv's ~/.local/bin isn't
on PATH, or from the macOS app), or one that runs a different install
found first on PATH.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from resurrector.agent import tools
from resurrector.core import invocation
from resurrector.core.exceptions import ConversionError, DamagedBagError
from tests.fixtures.console_script import write_console_script as _console_script

MINIMAL_PATH = os.pathsep.join(["/usr/bin", "/bin"])


class TestSelfCommand:
    def test_console_script_by_full_path(self, tmp_path, monkeypatch):
        script = _console_script(tmp_path / "bin")
        monkeypatch.setattr(sys, "argv", [str(script), "mcp"])
        assert invocation.self_script() == script
        assert invocation.self_command() == [str(script)]

    def test_symlinked_script_keeps_the_link(self, tmp_path, monkeypatch):
        # uv tool and pipx link ~/.local/bin/resurrector to the tool venv; the link survives upgrades.
        script = _console_script(tmp_path / "venv" / "bin")
        link = tmp_path / "local" / "bin" / "resurrector"
        link.parent.mkdir(parents=True)
        link.symlink_to(script)
        monkeypatch.setattr(sys, "argv", [str(link)])
        assert invocation.self_command() == [str(link)]

    def test_bare_name_resolves_through_path(self, tmp_path, monkeypatch):
        script = _console_script(tmp_path / "bin")
        monkeypatch.setenv("PATH", str(script.parent))
        monkeypatch.setattr(sys, "argv", ["resurrector"])
        assert invocation.self_command() == [str(script)]

    def test_relative_script_becomes_absolute(self, tmp_path, monkeypatch):
        _console_script(tmp_path / "bin")
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(sys, "argv", [os.path.join("bin", "resurrector")])
        assert invocation.self_command() == [str(tmp_path / "bin" / "resurrector")]

    @pytest.mark.parametrize("argv0", ["./resurrector", "resurrector"])
    def test_script_in_the_cwd_beats_one_on_path(self, tmp_path, monkeypatch, argv0):
        """`./resurrector` (or `python resurrector`) is the file here, not whatever PATH finds."""
        here = _console_script(tmp_path / "here")
        other = _console_script(tmp_path / "other")
        monkeypatch.setenv("PATH", str(other.parent))
        monkeypatch.chdir(here.parent)
        monkeypatch.setattr(sys, "argv", [argv0])
        assert invocation.self_command() == [str(here)]

    def test_windows_launcher_without_exe_in_argv(self, tmp_path, monkeypatch):
        exe = tmp_path / "Scripts" / "resurrector.exe"
        exe.parent.mkdir()
        exe.write_bytes(b"MZ")
        monkeypatch.setattr(sys, "argv", [str(tmp_path / "Scripts" / "resurrector")])
        assert invocation.self_script() == exe

    def test_frozen_binary_is_its_own_command(self, monkeypatch):
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        assert invocation.self_command() == [sys.executable]
        assert invocation.this_executable() == Path(sys.executable)

    def test_the_deb_names_its_usr_bin_link(self, tmp_path, monkeypatch):
        """Would catch: an agent's server entry naming /usr/lib/rosbag-resurrector/..., which
        stops working if a later package moves its files."""
        exe = tmp_path / "lib" / "rosbag-resurrector" / "resurrector"
        exe.parent.mkdir(parents=True)
        exe.write_text("")
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        monkeypatch.setattr(sys, "executable", str(exe))
        link = tmp_path / "resurrector"
        monkeypatch.setattr(invocation, "DEB_COMMAND", link)
        assert invocation.self_command() == [str(exe)]
        link.symlink_to(exe)
        assert invocation.self_command() == [str(link)] and invocation.this_executable() == link
        link.unlink()
        link.symlink_to(tmp_path / "gone")
        assert invocation.this_executable() == exe

    @pytest.mark.parametrize("theirs", ["/opt/ros/jazzy/lib", None])
    def test_programs_the_deb_starts_get_the_users_library_path(self, monkeypatch, theirs):
        """Would catch: `ros2` and `mcap` started from the .deb loading its bundled, older
        libstdc++ and stopping with "GLIBCXX_3.4.32 not found"."""
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        monkeypatch.setattr(sys, "platform", "linux")
        # What PyInstaller's launcher sets.
        monkeypatch.setenv("LD_LIBRARY_PATH", f"/tmp/_MEI1:{theirs}" if theirs else "/tmp/_MEI1")
        if theirs:
            monkeypatch.setenv("LD_LIBRARY_PATH_ORIG", theirs)
        else:
            monkeypatch.delenv("LD_LIBRARY_PATH_ORIG", raising=False)
        invocation.restore_library_path()
        assert os.environ.get("LD_LIBRARY_PATH") == theirs
        assert "LD_LIBRARY_PATH_ORIG" not in os.environ

    def test_a_pip_install_leaves_the_library_path_alone(self, monkeypatch):
        monkeypatch.delattr(sys, "frozen", raising=False)
        monkeypatch.setenv("LD_LIBRARY_PATH", "/opt/ros/jazzy/lib")
        invocation.restore_library_path()
        assert os.environ["LD_LIBRARY_PATH"] == "/opt/ros/jazzy/lib"

    @pytest.mark.parametrize("argv0", ["/x/site-packages/pytest/__main__.py", "/x/resurrector/__main__.py", ""])
    def test_anything_else_runs_this_python_with_dash_m(self, monkeypatch, argv0):
        monkeypatch.setattr(sys, "argv", [argv0])
        monkeypatch.chdir(invocation._package_root())  # a source checkout: -P would break the import
        assert invocation.self_command() == [sys.executable, "-m", "resurrector"]

    @pytest.mark.skipif(sys.version_info < (3, 11), reason="-P is 3.11+")
    def test_dash_m_ignores_a_resurrector_folder_in_the_cwd(self, tmp_path, monkeypatch):
        impostor = tmp_path / "resurrector"
        impostor.mkdir()
        (impostor / "__init__.py").write_text("")
        (impostor / "__main__.py").write_text("print('IMPOSTOR')")
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(sys, "argv", [""])
        cmd = invocation.self_command()
        assert cmd == [sys.executable, "-P", "-m", "resurrector"]
        r = subprocess.run([*cmd, "--version"], capture_output=True, text=True, timeout=120)
        assert r.returncode == 0 and r.stdout.startswith("resurrector "), r.stdout + r.stderr


class TestThisExecutable:
    """The scripts folder counts only when this package was installed into it."""

    def _setup(self, tmp_path, monkeypatch, *, venv: bool, root_is_user_site: bool):
        import site
        import sysconfig

        user_bin = _console_script(tmp_path / "userbase" / "bin").parent
        monkeypatch.setattr(sys, "argv", [""])
        monkeypatch.setattr(sys, "base_prefix", sys.prefix if not venv else str(tmp_path / "base"))
        monkeypatch.setattr(invocation, "_package_root", lambda: tmp_path / "pkgroot")
        monkeypatch.setattr(site, "getusersitepackages",
                            lambda: str(tmp_path / ("pkgroot" if root_is_user_site else "elsewhere")))
        real = sysconfig.get_path

        def get_path(name, scheme=None, *a, **k):
            if name == "scripts":
                return str(user_bin) if scheme else str(tmp_path / "no-scripts")
            return real(name, scheme, *a, **k) if scheme else real(name)

        monkeypatch.setattr(sysconfig, "get_path", get_path)
        return user_bin / "resurrector"

    def test_user_bin_of_another_install_is_not_this_one(self, tmp_path, monkeypatch):
        # ~/.local/bin/resurrector may be pipx's or uv's copy, not this package's.
        self._setup(tmp_path, monkeypatch, venv=False, root_is_user_site=False)
        assert invocation.this_executable() is None

    def test_user_install_finds_its_script(self, tmp_path, monkeypatch):
        script = self._setup(tmp_path, monkeypatch, venv=False, root_is_user_site=True)
        assert invocation.this_executable() == script


class TestShellLine:
    def test_posix_quotes_spaces_and_json(self, monkeypatch):
        monkeypatch.setattr(invocation, "WINDOWS", False)
        line = invocation.shell_line(["/a b/resurrector", "tool", "x", "--args", '{"bag": "it\'s.mcap"}'],
                                     {"RESURRECTOR_HOME": "/h o/me"})
        assert shlex.split(line) == ["RESURRECTOR_HOME=/h o/me", "/a b/resurrector", "tool", "x", "--args",
                                     '{"bag": "it\'s.mcap"}']

    def test_windows_uses_powershell_stop_parsing(self, monkeypatch):
        """`--%` hands the JSON to the program intact; Windows PowerShell 5.1 would drop its quotes."""
        monkeypatch.setattr(invocation, "WINDOWS", True)
        args = json.dumps({"bag": r"C:\b r.mcap"})  # {"bag": "C:\\b r.mcap"}
        line = invocation.shell_line(
            [r"C:\Users\O'Brien\Scripts\resurrector.exe", "tool", "x", "--args", args],
            {"RESURRECTOR_HOME": r"C:\h"},
        )
        head = r"$env:RESURRECTOR_HOME='C:\h'; & 'C:\Users\O''Brien\Scripts\resurrector.exe' --% "
        # list2cmdline: quotes become \", backslashes not before a quote stay as they are.
        assert line == head + r'tool x --args "{\"bag\": \"C:\\b r.mcap\"}"'

    def test_powershell_doubles_typographic_quotes(self):
        assert invocation._ps_quote("Vikram\u2019s PC") == "'Vikram\u2019\u2019s PC'"


class TestRunsWithoutPath:
    """The commands run as written with only the system folders on PATH."""

    def test_python_dash_m_resurrector(self):
        r = subprocess.run([sys.executable, "-m", "resurrector", "--version"], capture_output=True, text=True,
                           env={**os.environ, "PATH": MINIMAL_PATH}, timeout=120)
        assert r.returncode == 0, r.stderr
        assert r.stdout.startswith("resurrector ")

    def test_a_file_that_starts_with_a_dash(self, tmp_path, monkeypatch):
        # Would catch: "No such option '-d'" from the command that an error message gave.
        monkeypatch.chdir(tmp_path)
        named = invocation.command_line("health", str(tmp_path / "-dash.mcap"))
        assert invocation.command_line("health", Path("-dash.mcap")) == named
        assert f"`{named}`" in str(DamagedBagError("-dash.mcap", ValueError("bad"), 1.0, 2.0, bag_end_sec=8.0))
        why = ConversionError("-dash.bag", "it needs a converter.", missing="mcap")
        assert str(tmp_path / "-dash.bag") in tools._map_exception(why)["error"]["hint"]

    @pytest.mark.skipif(os.name == "nt", reason="POSIX shell line")
    def test_command_line_from_a_console_script(self, tmp_path, monkeypatch):
        script = _console_script(tmp_path / "my env" / "bin")
        monkeypatch.setattr(sys, "argv", [str(script)])
        line = invocation.command_line("--version")
        assert line.startswith(shlex.quote(str(script)))
        r = subprocess.run(["/bin/sh", "-c", line], capture_output=True, text=True,
                           env={**os.environ, "PATH": MINIMAL_PATH}, timeout=120)
        assert r.returncode == 0, r.stderr
        assert r.stdout.startswith("resurrector ")


@pytest.mark.skipif(sys.platform == "win32", reason="Windows keeps a process's working folder")
def test_self_command_in_a_deleted_folder(tmp_path, monkeypatch):
    """Would catch: a refused path reported as a bug (FileNotFoundError from Path.cwd()) by a server
    started with python -m whose project folder was deleted."""
    gone = tmp_path / "gone"
    gone.mkdir()
    monkeypatch.setattr(invocation, "self_script", lambda: None)
    monkeypatch.chdir(gone)
    gone.rmdir()
    assert invocation.self_command()[-2:] == ["-m", "resurrector"]


def test_a_checkout_doesnt_keep_what_other_code_said(tmp_path, monkeypatch):
    """Would catch: after a pull that changed the health rules, the old reports and scores,
    as the version number was the same. An install from a release goes by that number alone."""
    from resurrector import __version__

    def of(root):
        monkeypatch.setattr(invocation, "_package_root", lambda: root)
        invocation.code_version.cache_clear()
        return invocation.code_version()

    here = invocation._package_root()
    try:
        assert of(tmp_path) == __version__
        for name in ("agent", "core", "ingest"):
            shutil.copytree(here / "resurrector" / name, tmp_path / "resurrector" / name, ignore=shutil.ignore_patterns("__pycache__"))
        (tmp_path / "pyproject.toml").touch()
        before = of(tmp_path)
        assert before.startswith(f"{__version__}+") and of(tmp_path) == before
        with open(tmp_path / "resurrector" / "ingest" / "health_check.py", "a") as f:
            f.write("# another rule\n")
        assert of(tmp_path) != before
    finally:
        invocation.code_version.cache_clear()
