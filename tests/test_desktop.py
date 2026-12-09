"""The macOS app opened from Finder (resurrector.desktop).

Would catch: the app doing nothing when double-clicked (the CLI printing
help to no terminal), a dialog choice that runs the wrong action, a path
with quotes breaking the AppleScript, and a cancelled password prompt
reported as an error.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
from pathlib import Path

import pytest

from resurrector import desktop


class FakeRunner:
    """Stands in for subprocess.run: answers osascript calls in order, records everything."""

    def __init__(self, *replies):
        self.replies = list(replies)
        self.calls: list[list[str]] = []

    def __call__(self, cmd, **kwargs):
        self.calls.append(list(cmd))
        if cmd[0] == desktop.OSASCRIPT:
            rc, out, err = self.replies.pop(0)
            return subprocess.CompletedProcess(cmd, rc, out, err)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    def dialogs(self):
        return [c for c in self.calls if c[0] == desktop.OSASCRIPT and "display dialog" in " ".join(c)]

    def installs(self):
        return [c for c in self.calls if c[0] == desktop.OSASCRIPT and "administrator privileges" in " ".join(c)]

    def opens(self):
        return [c for c in self.calls if c[0] == desktop.OPEN]


def _trailing(cmd: list[str]) -> list[str]:
    """The argv items after the -e script lines."""
    i = 1
    while i < len(cmd) and cmd[i] == "-e":
        i += 2
    return cmd[i:]


@pytest.fixture
def app(tmp_path, monkeypatch):
    exe = tmp_path / "Applications" / "RosBag Resurrector.app" / "Contents" / "MacOS" / "resurrector"
    exe.parent.mkdir(parents=True)
    exe.write_text("#!/bin/sh\n")
    exe.chmod(0o755)
    monkeypatch.setattr(sys, "executable", str(exe))
    return {"exe": exe, "link": tmp_path / "usr" / "local" / "bin" / "resurrector", "home": tmp_path / "home"}


class TestLaunchedFromFinder:
    @pytest.fixture
    def frozen_app(self, monkeypatch):
        monkeypatch.setattr(sys, "platform", "darwin")
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        monkeypatch.setattr(sys, "executable", "/Applications/RosBag Resurrector.app/Contents/MacOS/resurrector")
        monkeypatch.setattr(desktop, "_isatty", lambda: False)

    @pytest.mark.parametrize("argv", [[], ["-psn_0_1234567"]])
    def test_no_args_and_no_terminal(self, frozen_app, argv):
        assert desktop.launched_from_finder(argv)

    def test_args_run_the_cli(self, frozen_app):
        assert not desktop.launched_from_finder(["doctor"])

    def test_a_terminal_runs_the_cli(self, frozen_app, monkeypatch):
        monkeypatch.setattr(desktop, "_isatty", lambda: True)
        assert not desktop.launched_from_finder([])

    def test_not_frozen_or_not_in_an_app(self, frozen_app, monkeypatch):
        monkeypatch.setattr(sys, "executable", "/usr/local/bin/resurrector")
        assert not desktop.launched_from_finder([])
        monkeypatch.delattr(sys, "frozen")
        assert not desktop.launched_from_finder([])


class TestLinkState:
    def test_missing_ours_other_broken(self, tmp_path):
        exe = tmp_path / "app" / "resurrector"
        exe.parent.mkdir()
        exe.write_text("")
        link = tmp_path / "bin" / "resurrector"
        assert desktop.link_state(exe, link) == "missing"
        link.parent.mkdir()
        link.symlink_to(exe)
        assert desktop.link_state(exe, link) == "ours"
        other = tmp_path / "other"
        other.write_text("")
        link.unlink()
        link.symlink_to(other)
        assert desktop.link_state(exe, link) == "other"
        other.unlink()  # the old app was deleted: a broken link
        assert desktop.link_state(exe, link) == "other"


class TestRun:
    def test_install_then_open_the_dashboard(self, app):
        run = FakeRunner((0, "Install Command\n", ""), (0, "", ""), (0, "Open Dashboard\n", ""))
        assert desktop.run(run, link=app["link"], home=app["home"]) == 0

        first = _trailing(run.dialogs()[0])
        assert first[1:] == ["Install Command", "Quit", "Install Command", "Open Dashboard"]
        assert str(app["link"]) in first[0] and "password" in first[0]

        (install,) = run.installs()
        assert _trailing(install) == [str(app["exe"]), str(app["link"]), str(app["link"].parent)]
        # Paths travel as argv items, never inside the script source.
        assert all(str(app["exe"]) not in line for line in install[1:-3])

        (opened,) = run.opens()
        assert opened[:3] == [desktop.OPEN, "-a", "Terminal"]
        script = Path(opened[3])
        assert script.parent == app["home"] / "app" and os.access(script, os.X_OK)
        assert f"dashboard --port " in script.read_text()

    def test_cancelled_password_prompt_is_not_an_error(self, app):
        run = FakeRunner((0, "Install Command\n", ""), (1, "", "execution error: User canceled. (-128)"))
        desktop.run(run, link=app["link"], home=app["home"])
        assert len(run.dialogs()) == 1 and run.opens() == []

    def test_failed_install_shows_the_manual_command(self, app):
        run = FakeRunner((0, "Install Command\n", ""), (1, "", "ln: /usr/local/bin: Read-only file system"),
                         (0, "OK\n", ""))
        desktop.run(run, link=app["link"], home=app["home"])
        text = _trailing(run.dialogs()[1])[0]
        assert "Read-only file system" in text and "sudo ln -sf" in text and str(app["exe"]) in text
        assert run.opens() == []

    def test_installed_link_offers_terminal_and_dashboard(self, app):
        app["link"].parent.mkdir(parents=True)
        app["link"].symlink_to(app["exe"])
        run = FakeRunner((0, "Open Terminal\n", ""))
        desktop.run(run, link=app["link"], home=app["home"])
        assert _trailing(run.dialogs()[0])[2:] == ["Quit", "Open Terminal", "Open Dashboard"]
        assert run.installs() == [] and run.opens() == [[desktop.OPEN, "-a", "Terminal"]]

    def test_link_to_another_app_says_it_will_be_replaced(self, app, tmp_path):
        old = tmp_path / "old-app-binary"
        old.write_text("")
        app["link"].parent.mkdir(parents=True)
        app["link"].symlink_to(old)
        run = FakeRunner((0, "Quit\n", ""))
        desktop.run(run, link=app["link"], home=app["home"])
        assert "replaces the link" in _trailing(run.dialogs()[0])[0]
        assert run.installs() == [] and run.opens() == []

    def test_closed_dialog_does_nothing(self, app):
        run = FakeRunner((1, "", "User canceled. (-128)"))
        assert desktop.run(run, link=app["link"], home=app["home"]) == 0
        assert run.installs() == [] and run.opens() == []


class TestDashboardScript:
    def test_parses_and_names_the_app(self, tmp_path):
        text = desktop.dashboard_script(Path("/Applications/Rob's App.app/Contents/MacOS/resurrector"), 8123)
        f = tmp_path / "d.command"
        f.write_text(text)
        assert subprocess.run(["/bin/sh", "-n", str(f)]).returncode == 0
        assert "exec '/Applications/Rob'\"'\"'s App.app/Contents/MacOS/resurrector' dashboard --port 8123" in text
        assert "http://127.0.0.1:8123" in text

    def test_free_port_prefers_8080_then_any(self):
        with socket.socket() as busy:
            busy.bind(("127.0.0.1", 0))
            taken = busy.getsockname()[1]
            busy.listen()
            assert desktop._free_port(taken) != taken
        assert isinstance(desktop._free_port(), int)


@pytest.mark.skipif(sys.platform != "darwin" or not shutil.which("osacompile"), reason="macOS AppleScript")
class TestAppleScriptOnMac:
    @pytest.mark.parametrize("lines", [desktop._DIALOG, desktop._INSTALL], ids=["dialog", "install"])
    def test_compiles(self, lines, tmp_path):
        r = subprocess.run(["osacompile", *desktop._script_args(lines), "-o", str(tmp_path / "s.scpt")],
                           capture_output=True, text=True)
        assert r.returncode == 0, r.stderr

    def test_install_script_quotes_odd_paths(self, tmp_path):
        """The real script, minus the password prompt, links a path with a quote, a space and a $."""
        target = tmp_path / "Rob's $HOME.app" / "Contents" / "MacOS" / "resurrector"
        target.parent.mkdir(parents=True)
        target.write_text("#!/bin/sh\necho linked\n")
        target.chmod(0o755)
        link = tmp_path / "bin dir" / "resurrector"
        lines = [line.replace(" with administrator privileges", "") for line in desktop._INSTALL]
        assert lines != desktop._INSTALL
        r = subprocess.run([desktop.OSASCRIPT, *desktop._script_args(lines), str(target), str(link), str(link.parent)],
                           capture_output=True, text=True)
        assert r.returncode == 0, r.stderr
        assert desktop.link_state(target, link) == "ours"
        assert subprocess.run([str(link)], capture_output=True, text=True).stdout.strip() == "linked"


def test_frozen_entry_hands_finder_launches_to_the_dialog(monkeypatch):
    """resurrector/cli/main.py is the PyInstaller entry; run as __main__ it must call desktop.run."""
    import runpy

    monkeypatch.setattr(desktop, "launched_from_finder", lambda: True)
    monkeypatch.setattr(desktop, "run", lambda: 7)
    with pytest.raises(SystemExit) as stop:
        runpy.run_module("resurrector.cli.main", run_name="__main__")
    assert stop.value.code == 7
