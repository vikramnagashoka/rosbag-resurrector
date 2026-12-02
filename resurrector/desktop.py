"""What the macOS app does when it's opened from Finder or the Dock.

The DMG ships the CLI as ``RosBag Resurrector.app/Contents/MacOS/resurrector``.
Opened from Finder it gets no arguments and no terminal, so the CLI would
print its help to nowhere and exit, and nothing would seem to happen. It
shows a dialog instead:

- **Install Command** links ``/usr/local/bin/resurrector`` to the app
  (``/usr/local/bin`` is on macOS's default PATH), after an administrator
  password prompt. The app's name has no version, so the link survives
  replacing the app with a newer one.
- **Open Dashboard** starts ``resurrector dashboard`` in a Terminal window
  (closing the window stops it) and opens the browser when it answers.

Dialogs go through ``/usr/bin/osascript`` (``display dialog`` and ``do
shell script ... with administrator privileges``), which needs no extra
permission. Text and paths reach AppleScript as ``argv`` items, never
pasted into the script, so a path with quotes can't change what runs.
"""

from __future__ import annotations

import os
import shlex
import socket
import subprocess
import sys
from pathlib import Path
from typing import Callable

LINK = Path("/usr/local/bin/resurrector")
OSASCRIPT = "/usr/bin/osascript"
OPEN = "/usr/bin/open"
TITLE = "RosBag Resurrector"

Runner = Callable[..., "subprocess.CompletedProcess[str]"]

# argv: text, default button, button...
_DIALOG = [
    "on run argv",
    "set n to count of argv",
    "set labels to items 3 thru n of argv",
    "activate",
    f'return button returned of (display dialog (item 1 of argv) buttons labels '
    f'default button (item 2 of argv) with title "{TITLE}")',
    "end run",
]

# argv: target, link, link's folder
_INSTALL = [
    "on run argv",
    'do shell script "mkdir -p " & quoted form of (item 3 of argv) & " && ln -sf " & '
    'quoted form of (item 1 of argv) & " " & quoted form of (item 2 of argv) '
    "with administrator privileges",
    "end run",
]


def _script_args(lines: list[str]) -> list[str]:
    return [arg for line in lines for arg in ("-e", line)]


def _isatty() -> bool:
    try:
        return sys.stdin is not None and sys.stdin.isatty()
    except (AttributeError, ValueError):
        return False


def launched_from_finder(argv: list[str] | None = None) -> bool:
    """True when the frozen macOS app was opened from Finder or the Dock (no args, no terminal)."""
    argv = sys.argv[1:] if argv is None else argv
    args = [a for a in argv if not a.startswith("-psn_")]  # older macOS adds a process serial number
    return (
        sys.platform == "darwin"
        and bool(getattr(sys, "frozen", False))
        and ".app/Contents/MacOS/" in sys.executable
        and not args
        and not _isatty()
    )


def link_state(exe: Path, link: Path = LINK) -> str:
    """``"ours"`` (the link runs this app), ``"other"`` (something else, or a broken link) or ``"missing"``."""
    if not link.exists() and not link.is_symlink():
        return "missing"
    try:
        if os.path.samefile(link, exe):
            return "ours"
    except OSError:  # broken link, e.g. to an app that was deleted
        pass
    return "other"


def _dialog(run: Runner, text: str, buttons: list[str], default: str) -> str | None:
    r = run([OSASCRIPT, *_script_args(_DIALOG), text, default, *buttons], capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else None


def _install_link(run: Runner, exe: Path, link: Path) -> tuple[bool, str]:
    """(installed, error). A cancelled password prompt is (False, "")."""
    r = run([OSASCRIPT, *_script_args(_INSTALL), str(exe), str(link), str(link.parent)],
            capture_output=True, text=True)
    if r.returncode == 0:
        return True, ""
    err = (r.stderr or "").strip()
    if "-128" in err or "User canceled" in err:
        return False, ""
    return False, err or f"osascript exited {r.returncode}"


def _free_port(preferred: int = 8080) -> int:
    with socket.socket() as s:
        try:
            s.bind(("127.0.0.1", preferred))
            return preferred
        except OSError:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]


def dashboard_script(exe: Path, port: int) -> str:
    """The ``.command`` file Terminal runs: start the dashboard, open the browser once it answers."""
    url = f"http://127.0.0.1:{port}"
    return (
        "#!/bin/sh\n"
        "# Written by RosBag Resurrector.app. Close this window to stop the dashboard.\n"
        "clear\n"
        f"( i=0; while [ $i -lt 120 ]; do "
        f"/usr/bin/curl -s -o /dev/null {url} && exec {OPEN} {url}; "
        f"i=$((i+1)); sleep 0.5; done ) &\n"
        f"exec {shlex.quote(str(exe))} dashboard --port {port}\n"
    )


def _open_dashboard(run: Runner, exe: Path, folder: Path) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    script = folder / "RosBag Resurrector Dashboard.command"
    script.write_text(dashboard_script(exe, _free_port()))
    script.chmod(0o755)
    run([OPEN, "-a", "Terminal", str(script)], capture_output=True, text=True)


def run(runner: Runner = subprocess.run, link: Path = LINK, home: Path | None = None) -> int:
    """Show the app's dialog and do what the user picks. Returns the exit code."""
    from resurrector.core.paths import resurrector_home

    exe = Path(sys.executable)
    home = home or resurrector_home()
    state = link_state(exe, link)
    if state == "ours":
        choice = _dialog(runner, (
            "RosBag Resurrector runs from Terminal: try `resurrector --help` or `resurrector doctor`.\n\n"
            "Open the dashboard now? It runs in a Terminal window; close the window to stop it."
        ), ["Quit", "Open Terminal", "Open Dashboard"], "Open Dashboard")
    else:
        replaces = " It replaces the link that's there now." if state == "other" else ""
        choice = _dialog(runner, (
            "RosBag Resurrector runs from Terminal. Install the `resurrector` command so any Terminal "
            f"window can run it? This links {link} to this app and asks for your password.{replaces}\n\n"
            "Or open the dashboard now, in a Terminal window."
        ), ["Quit", "Install Command", "Open Dashboard"], "Install Command")
        if choice == "Install Command":
            ok, err = _install_link(runner, exe, link)
            if ok:
                choice = _dialog(runner, (
                    "Installed. In a new Terminal window, run `resurrector --help` to see every command."
                ), ["OK", "Open Dashboard"], "OK")
            elif err:
                _dialog(runner, (
                    f"The command wasn't installed: {err}\n\nTo link it yourself, run this in Terminal:\n"
                    f"sudo mkdir -p {shlex.quote(str(link.parent))} && "
                    f"sudo ln -sf {shlex.quote(str(exe))} {shlex.quote(str(link))}"
                ), ["OK"], "OK")
                choice = None
    if choice == "Open Dashboard":
        _open_dashboard(runner, exe, home / "app")
    elif choice == "Open Terminal":
        runner([OPEN, "-a", "Terminal"], capture_output=True, text=True)
    return 0
