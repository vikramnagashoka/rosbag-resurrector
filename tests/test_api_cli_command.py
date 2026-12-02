"""Commands the dashboard shows name this install, not a bare ``resurrector``.

Would catch: a copy-paste command or an error message that says
``resurrector ...`` when that isn't on the user's PATH: the dashboard
opened from the macOS app before Install Command, or started from a venv
the user's terminal hasn't activated. Also a copied command that runs
against a different index than this dashboard reads (``dashboard --db``).
``GET /api/system/paths`` hands the frontend the command prefix
(``cli_command``) and how to quote what it appends (``cli_shell``); the
server's own messages use the same prefix.
"""

from __future__ import annotations

import os
import shlex
import subprocess
import sys

import pytest
from fastapi.testclient import TestClient

from resurrector.core import invocation
from tests.fixtures.console_script import write_console_script


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setattr(invocation, "WINDOWS", False)
    from resurrector.dashboard.api import app
    return TestClient(app)


def _paths(client: TestClient) -> dict:
    r = client.get("/api/system/paths")
    assert r.status_code == 200, r.text
    return r.json()


def _argv(command: str, tmp_path) -> list[str]:
    """The command's words after the RESURRECTOR_HOME the fixture sets."""
    words = shlex.split(command)
    assert words[0] == f"RESURRECTOR_HOME={tmp_path / 'home'}"
    return words[1:]


class TestSystemPathsCliCommand:
    def test_frozen_app_is_its_own_binary(self, client, tmp_path, monkeypatch):
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        p = _paths(client)
        assert _argv(p["cli_command"], tmp_path) == [sys.executable]
        assert p["cli_shell"] == "posix"

    def test_console_script_by_full_path_quoted(self, client, tmp_path, monkeypatch):
        # A space in the folder, like "/Applications/RosBag Resurrector.app/...".
        script = write_console_script(tmp_path / "my venv" / "bin")
        monkeypatch.setattr(sys, "argv", [str(script), "dashboard"])
        p = _paths(client)
        assert _argv(p["cli_command"], tmp_path) == [str(script)]
        # Existing fields stay.
        assert {"home", "tmp", "cwd", "resurrector_cache", "allowed_roots"} <= p.keys()

    def test_python_dash_m_when_no_script_started_it(self, client, tmp_path, monkeypatch):
        monkeypatch.setattr(sys, "argv", [""])
        monkeypatch.chdir(tmp_path)
        cli = _paths(client)["cli_command"]
        expected = [sys.executable, "-P", "-m", "resurrector"] if sys.version_info >= (3, 11) \
            else [sys.executable, "-m", "resurrector"]
        assert _argv(cli, tmp_path) == expected
        # Shell-ready: a terminal runs it as written.
        r = subprocess.run(["sh", "-c", f"{cli} --version"], capture_output=True, text=True, timeout=120)
        assert r.returncode == 0 and r.stdout.startswith("resurrector "), r.stdout + r.stderr

    def test_no_settings_means_just_the_program(self, client, monkeypatch):
        monkeypatch.delenv("RESURRECTOR_HOME")
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        assert _paths(client)["cli_command"] == shlex.quote(sys.executable)

    def test_carries_the_index_this_dashboard_reads(self, client, tmp_path, monkeypatch):
        """`dashboard --db X` sets RESURRECTOR_DB_PATH in this process only; index-frames must write to X."""
        db = tmp_path / "my index" / "index.db"
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        words = _argv(_paths(client)["cli_command"], tmp_path)
        assert words == [f"RESURRECTOR_DB_PATH={db}", sys.executable]

    @pytest.mark.parametrize("db", ["my.db", "~/my.db"], ids=["relative", "tilde"])
    def test_settings_still_reach_this_index_from_another_folder(self, client, tmp_path, monkeypatch, db):
        """`dashboard --db my.db` keeps the path relative, and the user pastes the command in another folder.

        A `~` the shell didn't expand (a launchd plist, a systemd unit)
        must be expanded before it goes into an absolute path, where it
        would be a literal folder name.
        """
        (tmp_path / "dash").mkdir()
        (tmp_path / "term").mkdir()
        monkeypatch.chdir(tmp_path / "dash")
        monkeypatch.setenv("HOME", str(tmp_path / "user"))
        monkeypatch.setenv("RESURRECTOR_HOME", "state")
        monkeypatch.setenv("RESURRECTOR_DB_PATH", db)
        monkeypatch.setattr(sys, "argv", [""])
        cli = _paths(client)["cli_command"]
        assert shlex.split(cli)[:2] == [
            f"RESURRECTOR_HOME={os.path.abspath('state')}",
            f"RESURRECTOR_DB_PATH={os.path.abspath(os.path.expanduser(db))}",
        ]
        r = subprocess.run(["sh", "-c", f"{cli} dataset create from-terminal"],
                           cwd=tmp_path / "term", capture_output=True, text=True, timeout=120)
        assert r.returncode == 0, r.stdout + r.stderr
        assert [d["name"] for d in client.get("/api/datasets").json()["datasets"]] == ["from-terminal"]
        assert not (tmp_path / "term" / "my.db").exists()

    @pytest.mark.parametrize("frozen", [True, False], ids=["frozen", "dash-m"])
    def test_windows_is_powershell_without_stop_parsing(self, client, monkeypatch, frozen):
        """The page appends single-quoted args; after `--%` they'd reach the program with their quotes."""
        monkeypatch.delenv("RESURRECTOR_HOME")
        monkeypatch.setattr(invocation, "WINDOWS", True)
        monkeypatch.setattr(sys, "executable", r"C:\Program Files\Res'q\resurrector.exe")
        monkeypatch.setattr(sys, "argv", [""])
        if frozen:
            monkeypatch.setattr(sys, "frozen", True, raising=False)
        p = _paths(client)
        assert p["cli_shell"] == "powershell"
        head = r"& 'C:\Program Files\Res''q\resurrector.exe'"
        if frozen:
            assert p["cli_command"] == head
        else:
            assert p["cli_command"].startswith(head + " ")
            assert p["cli_command"].endswith(" -m resurrector")
        assert "--%" not in p["cli_command"]


class TestServerMessagesNameThisInstall:
    def test_no_indexed_frames_names_the_install(self, client, tmp_path, monkeypatch):
        script = write_console_script(tmp_path / "my venv" / "bin")
        monkeypatch.setattr(sys, "argv", [str(script), "dashboard"])
        cli = _paths(client)["cli_command"]
        r = client.get("/api/search/frames", params={"q": "a robot arm"})
        if r.status_code == 503:
            pytest.skip("resurrector.core.vision isn't importable here")
        assert r.status_code == 409, r.text
        message = r.json()["detail"]["message"]
        assert f"`{cli} index-frames <bag-path>`" in message
        command = message.split("`")[1]
        assert _argv(command, tmp_path) == [str(script), "index-frames", "<bag-path>"]

    def test_python_decoder_hint_names_the_install(self, client, tmp_path, monkeypatch):
        script = write_console_script(tmp_path / "my venv" / "bin")
        monkeypatch.setattr(sys, "argv", [str(script), "dashboard"])
        # The file the user gave, by full path: a literal `decoders.py` only
        # works from that file's folder, and only if it has that name.
        decoder = tmp_path / "my ws" / "my_decoders.py"
        decoder.parent.mkdir()
        decoder.write_text("x = 1\n")
        r = client.post("/api/decoders", json={"path": str(decoder)})
        assert r.status_code == 400, r.text
        command = r.json()["detail"].split("`")[1]
        assert _argv(command, tmp_path) == [str(script), "dashboard", "--decoders", str(decoder.resolve())]

    def test_windows_decoder_hint_quotes_the_path_for_powershell(self, client, tmp_path, monkeypatch):
        monkeypatch.delenv("RESURRECTOR_HOME")
        monkeypatch.setattr(invocation, "WINDOWS", True)
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        monkeypatch.setattr(sys, "executable", r"C:\Res\resurrector.exe")
        decoder = tmp_path / "it's ws" / "dec.py"
        decoder.parent.mkdir()
        decoder.write_text("x = 1\n")
        r = client.post("/api/decoders", json={"path": str(decoder)})
        assert r.status_code == 400, r.text
        quoted = "'" + str(decoder.resolve()).replace("'", "''") + "'"
        assert f"`& 'C:\\Res\\resurrector.exe' dashboard --decoders {quoted}`" in r.json()["detail"]


def test_vision_install_command_comes_from_capabilities(client, monkeypatch):
    """The Search page's install hint and the capability banner say the same thing."""
    from resurrector.core import capabilities

    real = capabilities.get_capabilities

    def patched():
        caps = real()
        caps["vision"] = capabilities.Capability(
            name="vision", available=False,
            install_command="/x/python -m pip install 'rosbag-resurrector[vision]'",
            description=caps["vision"].description,
        )
        return caps

    monkeypatch.setattr(capabilities, "get_capabilities", patched)
    r = client.get("/api/search/index-status")
    assert r.status_code == 200, r.text
    assert r.json()["install_command"] == "/x/python -m pip install 'rosbag-resurrector[vision]'"
