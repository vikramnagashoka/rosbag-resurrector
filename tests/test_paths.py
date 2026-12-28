"""resurrector.core.paths: which folders the dashboard and agent tools may touch."""

from __future__ import annotations

import os
import shlex
import tempfile
from pathlib import Path

import pytest

from resurrector.core import paths
from resurrector.core.exceptions import PathNotAllowedError
from resurrector.core.paths import resolve_allowed_roots, validate_path


@pytest.fixture
def elsewhere(tmp_path, monkeypatch):
    """Home, temp and working folders that don't hold ``tmp_path/state``."""
    for name in ("user", "systmp", "work", "state"):
        (tmp_path / name).mkdir()
    monkeypatch.setenv("HOME", str(tmp_path / "user"))
    monkeypatch.setattr(tempfile, "gettempdir", lambda: str(tmp_path / "systmp"))
    monkeypatch.chdir(tmp_path / "work")
    monkeypatch.delenv("RESURRECTOR_ALLOWED_ROOTS", raising=False)
    return tmp_path


def test_resurrector_home_is_a_default_root(elsewhere, monkeypatch):
    # Would catch: the dashboard's Jupyter button exporting into
    # RESURRECTOR_HOME (what /api/system/paths calls resurrector_cache) and
    # getting a 403 when that folder is outside home, temp and cwd, e.g.
    # RESURRECTOR_HOME=/Volumes/ssd/resurrector.
    monkeypatch.setenv("RESURRECTOR_HOME", str(elsewhere / "state"))
    target = elsewhere / "state" / "jupyter_export_1.parquet"
    assert validate_path(target) == target.resolve()
    with pytest.raises(PathNotAllowedError):
        validate_path(elsewhere / "other" / "x.parquet")


def test_allowed_roots_replace_the_defaults(elsewhere, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(elsewhere / "state"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(elsewhere / "bags"))
    assert resolve_allowed_roots() == [(elsewhere / "bags").resolve()]


def test_allowed_roots_expand_tilde(elsewhere, monkeypatch):
    # Would catch: RESURRECTOR_ALLOWED_ROOTS='~/bags' (typical in an MCP host
    # config) allowing a literal ./~/bags folder, while the agent's terminal
    # commands, which expand it, point at ~/bags in the home folder.
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", f"~/bags{os.pathsep} ")
    assert resolve_allowed_roots() == [(elsewhere / "user" / "bags").resolve()]


class TestRelativeRoots:
    """`agent install --user` writes "." as a root: the folder the host starts the server in."""

    def test_dot_is_the_working_folder(self, elsewhere, monkeypatch):
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", ".")
        assert resolve_allowed_roots() == [(elsewhere / "work").resolve()]

    @pytest.mark.parametrize("entry", [".", "./", "..", "x/.."])
    def test_relative_root_that_lands_on_the_filesystem_root_is_dropped(self, entry, elsewhere, monkeypatch):
        # Would catch: a host that starts the server in / opening the whole disk to the tools.
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", os.pathsep.join([entry, str(elsewhere / "bags")]))
        monkeypatch.chdir("/")
        assert resolve_allowed_roots() == [(elsewhere / "bags").resolve()]
        with pytest.raises(PathNotAllowedError):
            validate_path("/usr/share")

    def test_nothing_left_allows_nothing(self, elsewhere, monkeypatch):
        # Would catch: falling back to the defaults, which are wider than what was asked for.
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", ".")
        monkeypatch.chdir("/")
        assert resolve_allowed_roots() == []
        with pytest.raises(PathNotAllowedError, match="Currently allowed: none"):
            validate_path(elsewhere / "user" / "run.mcap")

    def test_absolute_filesystem_root_is_the_users_choice(self, elsewhere, monkeypatch):
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", "/")
        monkeypatch.chdir("/")
        assert resolve_allowed_roots() == [Path("/").resolve()]

    @pytest.mark.skipif(os.name == "nt", reason="Windows keeps a process's working folder")
    def test_deleted_working_folder_is_dropped(self, elsewhere, monkeypatch):
        # Would catch: every call failing with FileNotFoundError once the project folder is gone.
        gone = elsewhere / "gone"
        gone.mkdir()
        monkeypatch.chdir(gone)
        gone.rmdir()
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", os.pathsep.join([".", str(elsewhere / "bags")]))
        assert resolve_allowed_roots() == [(elsewhere / "bags").resolve()]


@pytest.mark.skipif(os.name == "nt", reason="POSIX filesystem root")
def test_home_at_the_filesystem_root_does_not_open_the_disk(elsewhere, monkeypatch):
    # Would catch: `docker run --user 1000`, where HOME is often /, allowing every path; and
    # `agent install` there writing "/" as a folder the user chose.
    from resurrector.agent.install import default_roots

    monkeypatch.setenv("HOME", "/")
    monkeypatch.setenv("RESURRECTOR_HOME", str(elsewhere / "state"))
    monkeypatch.delenv("RESURRECTOR_ALLOWED_ROOTS", raising=False)
    monkeypatch.chdir(elsewhere)
    assert Path("/") not in resolve_allowed_roots()
    assert validate_path(elsewhere / "run.mcap")  # the working folder still counts
    with pytest.raises(PathNotAllowedError):
        validate_path("/usr/share")
    for scope in ("user", "project"):
        assert "/" not in default_roots(elsewhere, scope)


class TestRosInstall:
    """/opt/ros is outside every default root; only .msg loading may read it."""

    @pytest.fixture
    def ros(self, elsewhere, monkeypatch):
        ros = elsewhere / "opt" / "ros"
        (ros / "humble" / "share").mkdir(parents=True)
        monkeypatch.setattr(paths, "ROS_INSTALL_ROOT", ros)
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(elsewhere / "bags"))
        return ros

    def test_definitions_are_readable_and_nothing_else(self, ros):
        share = ros / "humble" / "share"
        assert paths.validate_definitions_path(share) == share.resolve()
        with pytest.raises(PathNotAllowedError):  # bags and outputs keep the plain rule
            validate_path(share)

    def test_no_way_out_of_it(self, ros, elsewhere):
        (elsewhere / "private").mkdir()
        (ros / "link").symlink_to(elsewhere / "private")
        for p in (ros / "link", ros / ".." / "private", elsewhere / "opt" / "ros2", elsewhere / "private"):
            with pytest.raises(PathNotAllowedError):
                paths.validate_definitions_path(p)


class TestHowToAllowAFolder:
    """What every refusal says to set. The variable replaces the list: "add it to
    RESURRECTOR_ALLOWED_ROOTS" took the home folder away from whoever hadn't set it yet."""

    @pytest.fixture(params=["not set", "set"])
    def refused(self, request, elsewhere, monkeypatch):
        """A bag outside the allowed folders, and the folders allowed before."""
        if request.param == "set":
            (elsewhere / "my bags").mkdir()
            monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(elsewhere / "my bags"))
        monkeypatch.setenv("RESURRECTOR_HOME", str(elsewhere / "state"))
        (elsewhere / "data drive").mkdir()
        bag = elsewhere / "data drive" / "run.mcap"
        bag.write_bytes(b"")
        return bag, resolve_allowed_roots()

    @staticmethod
    def _follow(text: str, monkeypatch) -> None:
        """Set what ``text`` says, read as the shell would."""
        setting = shlex.split(text[text.index("RESURRECTOR_ALLOWED_ROOTS="):])[0]
        monkeypatch.setenv(*setting.split("=", 1))

    @pytest.mark.skipif(os.name == "nt", reason="POSIX shell line")
    def test_the_error(self, refused, monkeypatch):
        bag, before = refused
        with pytest.raises(PathNotAllowedError) as e:
            validate_path(bag)
        self._follow(str(e.value), monkeypatch)
        for ok in (bag, bag.parent / "out", *before):
            validate_path(ok)

    @pytest.mark.skipif(os.name == "nt", reason="POSIX shell line")
    def test_the_agent_tools(self, refused, monkeypatch, tmp_path):
        from resurrector.agent import tools

        bag, before = refused
        ctx = tools.make_context(tmp_path / "work" / "out")
        error = tools.call("bag_summary", {"bag": str(bag)}, ctx)["error"]
        assert error["code"] == "path_not_allowed"
        # cd helps only while the working folder is one of the allowed ones.
        assert ("cd there" in error["hint"]) == ("RESURRECTOR_ALLOWED_ROOTS" not in os.environ)
        self._follow(error["hint"], monkeypatch)
        assert tools.call("bag_summary", {"bag": str(bag)}, ctx)["error"]["code"] != "path_not_allowed"
        for ok in before:
            validate_path(ok)

    @pytest.mark.skipif(os.name == "nt", reason="POSIX shell line")
    def test_a_link_the_dashboard_skips(self, refused, monkeypatch):
        pytest.importorskip("fastapi")
        from resurrector.dashboard.api import _leads_outside

        bag, before = refused
        link = before[0] / "link.mcap"
        link.symlink_to(bag)
        self._follow(_leads_outside(link), monkeypatch)
        assert _leads_outside(link) is None
        for ok in before:
            validate_path(ok)

    @pytest.mark.skipif(os.pathsep != ":", reason="folder names with the separator of this system")
    def test_a_name_the_list_cannot_hold(self, refused, elsewhere, tmp_path):
        """Followed as it was, the advice allowed two other folders."""
        pytest.importorskip("fastapi")
        from resurrector.agent import tools
        from resurrector.dashboard.api import _leads_outside

        _, before = refused
        bag = elsewhere / "run 10:30" / "run.mcap"
        bag.parent.mkdir()
        bag.write_bytes(b"")
        link = before[0] / "odd.mcap"
        link.symlink_to(bag)
        with pytest.raises(PathNotAllowedError) as e:
            validate_path(bag)
        hint = tools.call("bag_summary", {"bag": str(bag)}, tools.make_context(tmp_path / "out"))["error"]["hint"]
        for text in (str(e.value), hint, _leads_outside(link)):
            assert "has ':' in it" in text and "RESURRECTOR_ALLOWED_ROOTS=" not in text, text

    def test_names_each_folder_once_and_no_more_than_needed(self, elsewhere, monkeypatch):
        inside = elsewhere / "user" / "bags"
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", os.pathsep.join(map(str, [inside, elsewhere / "user", inside])))
        setting = paths.allowed_roots_with(elsewhere / "out" / "clip.mcap")
        assert setting.count(str(elsewhere / "user")) == 1 and str(elsewhere / "out") in setting
        assert "clip.mcap" not in setting
        # A file in / names itself, not the whole disk.
        root = Path(elsewhere.anchor)
        assert paths.allowed_roots_with(root / "run.mcap").rstrip("'").endswith("run.mcap")

    def test_powershell(self, elsewhere, monkeypatch):
        monkeypatch.setattr(paths.invocation, "WINDOWS", True)
        assert paths.allowed_roots_with(elsewhere / "o'neil").startswith("$env:RESURRECTOR_ALLOWED_ROOTS='")
        assert "o''neil'" in paths.allowed_roots_with(elsewhere / "o'neil")


def test_default_roots_come_in_one_order(elsewhere, monkeypatch):
    # Would catch: a list out of a set, so the error named the folders in another order each start.
    monkeypatch.setenv("RESURRECTOR_HOME", str(elsewhere / "state"))
    assert resolve_allowed_roots() == [(elsewhere / p).resolve() for p in ("user", "work", "state", "systmp")]


class TestOutputBase:
    def test_the_working_folder_when_it_is_allowed(self, elsewhere, monkeypatch):
        assert paths.output_base() == (elsewhere / "work").resolve()
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", os.pathsep.join([str(elsewhere / "user"), "."]))
        assert paths.output_base() == (elsewhere / "work").resolve()

    @pytest.mark.skipif(os.name == "nt", reason="folder modes")
    def test_else_the_first_that_can_be_written(self, elsewhere, monkeypatch):
        locked = elsewhere / "locked"
        locked.mkdir()
        roots = [locked, elsewhere / "gone", elsewhere / "user", elsewhere / "systmp"]
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", os.pathsep.join(map(str, roots)))
        monkeypatch.setattr(os, "access", lambda p, mode: Path(p) != locked.resolve())
        assert paths.output_base() == (elsewhere / "user").resolve()

    @pytest.mark.skipif(os.name == "nt", reason="POSIX filesystem root")
    def test_an_app_started_in_the_filesystem_root(self, elsewhere, monkeypatch):
        # The macOS app: "./export" was /export, which is refused and can't be written.
        monkeypatch.chdir("/")
        assert paths.output_base() == (elsewhere / "user").resolve()


def test_a_bag_with_a_colon_in_its_own_name_gets_the_steps_for_its_folder(tmp_path, monkeypatch):
    # Would catch: "rename it" for a file whose folder can be allowed as it is.
    from resurrector.agent import tools

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path / "in"))
    out = tmp_path / "out"
    out.mkdir()
    (out / "10:30.mcap").touch()
    hint = tools.call("bag_summary", {"bag": str(out / "10:30.mcap")})["error"]["hint"]
    assert "Rename" not in hint and "RESURRECTOR_ALLOWED_ROOTS" in hint, hint
