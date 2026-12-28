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


def _index_bag(bag) -> int:
    """Index ``bag`` where the fixture's dashboard reads (RESURRECTOR_HOME)."""
    from resurrector.ingest.indexer import BagIndex
    from resurrector.ingest.parser import parse_bag
    from resurrector.ingest.scanner import scan_path

    index = BagIndex()
    try:
        return index.upsert_bag(scan_path(bag)[0], parse_bag(bag).get_metadata())
    finally:
        index.close()


class TestExportHintsNameThisInstall:
    def test_dataset_format_hint_names_the_install(self, client, tmp_path, monkeypatch):
        """Would catch: the dataset-version export's 422 ending in a bare
        `resurrector dataset add-version ...`, which fails when this
        install isn't on the terminal's PATH."""
        from resurrector.core.dataset import DatasetManager
        from resurrector.core.export import FAILURE_UNSTORABLE, ExportColumnFailure, ExportError
        from resurrector.demo.sample_bag import BagConfig, generate_bag

        script = write_console_script(tmp_path / "my venv" / "bin")
        monkeypatch.setattr(sys, "argv", [str(script), "dashboard"])
        bag = generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=0.5))
        assert client.post("/api/datasets", json={"name": "pick place"}).status_code == 200
        r = client.post("/api/datasets/pick place/versions",
                        json={"version": "1.0", "bag_refs": [{"path": str(bag)}], "export_format": "hdf5"})
        assert r.status_code == 200, r.text
        err = ExportError([ExportColumnFailure("data", "TypeError", "a list", kind=FAILURE_UNSTORABLE)],
                          tmp_path / "out" / "imu_data.h5")
        assert err.suggested_formats == ["parquet"]

        def refuse(self, *args, **kwargs):
            raise err

        monkeypatch.setattr(DatasetManager, "export_version", refuse)
        r = client.post("/api/datasets/pick place/versions/1.0/export",
                        json={"output_dir": str(tmp_path / "out")})
        assert r.status_code == 422, r.text
        message = r.json()["detail"]["message"]
        cli = _paths(client)["cli_command"]
        assert f"{cli} dataset add-version " in message
        command = message.rsplit("then export that version: ", 1)[1]
        assert _argv(command, tmp_path) == [
            str(script), "dataset", "add-version", "pick place", "<new-version>",
            "-b", "<bag>", "...", "-f", "parquet",
        ]

    def test_frame_shape_hint_names_the_install(self, client, tmp_path, monkeypatch):
        """Would catch: the bag export's 400 for 1x1 demo frames telling the
        user to run a bare `resurrector demo -o <bag>`."""
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.exceptions import LeRobotFrameShapeError
        from resurrector.demo.sample_bag import BagConfig, generate_bag

        script = write_console_script(tmp_path / "my venv" / "bin")
        monkeypatch.setattr(sys, "argv", [str(script), "dashboard"])
        bag = generate_bag(tmp_path / "my demo.mcap", BagConfig(duration_sec=0.5))
        bag_id = _index_bag(bag)
        err = LeRobotFrameShapeError("/camera/rgb", (1, 1, 3), True, min_width=25, min_height=4,
                                     bag=bag, demo_sample=True)

        def refuse(self, *args, **kwargs):
            raise err

        monkeypatch.setattr(BagFrame, "export", refuse)
        r = client.post(f"/api/bags/{bag_id}/export",
                        params={"format": "lerobot", "output_dir": str(tmp_path / "lr")})
        assert r.status_code == 400, r.text
        detail = r.json()["detail"]
        cli = _paths(client)["cli_command"]
        assert f"`{cli} demo -o {shlex.quote(str(bag))}`" in detail
        command = detail.split("`")[1]
        assert _argv(command, tmp_path) == [str(script), "demo", "-o", str(bag)]
        # The rest of the message is the error's own.
        assert detail == str(err).replace("`resurrector demo", f"`{cli} demo")


class TestResurrectorCache:
    """``resurrector_cache`` is where the Jupyter button writes its exports."""

    def test_follows_resurrector_home(self, client, tmp_path):
        # Would catch: ~/.resurrector hardcoded, so a dashboard started with
        # RESURRECTOR_HOME (a hermetic or shared setup) wrote into the
        # user's real home folder.
        assert _paths(client)["resurrector_cache"] == str((tmp_path / "home").resolve())

    def test_relative_home_is_absolute(self, client, tmp_path, monkeypatch):
        # The browser joins file names onto it; a relative path would land
        # under whatever folder the trim route resolves it against.
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("RESURRECTOR_HOME", "state")
        assert _paths(client)["resurrector_cache"] == str((tmp_path / "state").resolve())

    def test_default_is_dot_resurrector(self, client, tmp_path, monkeypatch):
        monkeypatch.delenv("RESURRECTOR_HOME")
        monkeypatch.setenv("HOME", str(tmp_path / "user"))
        assert _paths(client)["resurrector_cache"] == str((tmp_path / "user" / ".resurrector").resolve())


def _patched_vision_capability(monkeypatch):
    """Make the vision capability report a known command and note."""
    from resurrector.core import capabilities

    real = capabilities.get_capabilities

    def patched():
        caps = real()
        caps["vision"] = capabilities.Capability(
            name="vision", available=False,
            install_command="uvx --from 'rosbag-resurrector[vision]' resurrector",
            install_note="uvx runs a temporary copy, so the extra is there only when ...",
            description=caps["vision"].description,
        )
        return caps

    monkeypatch.setattr(capabilities, "get_capabilities", patched)
    return patched()["vision"]


def test_vision_install_hint_comes_from_capabilities(client, monkeypatch):
    """The Search page's install hint and the capability banner say the
    same thing. Would catch: the Search page showing the uvx command
    without the note that it only lasts while that copy runs."""
    cap = _patched_vision_capability(monkeypatch)
    status = client.get("/api/search/index-status").json()
    assert (status["install_command"], status["install_note"]) == (cap.install_command, cap.install_note)

    from resurrector.ingest.indexer import BagIndex

    monkeypatch.setitem(sys.modules, "sentence_transformers", None)
    monkeypatch.setattr(BagIndex, "count_frame_embeddings", lambda self, *args: 3)
    r = client.get("/api/search/frames", params={"q": "a robot arm"})
    assert r.status_code == 503, r.text
    detail = r.json()["detail"]
    assert detail["kind"] == "vision_not_installed"
    assert (detail["install_command"], detail["install_note"]) == (cap.install_command, cap.install_note)
