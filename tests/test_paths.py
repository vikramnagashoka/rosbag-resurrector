"""resurrector.core.paths: which folders the dashboard and agent tools may touch."""

from __future__ import annotations

import os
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
