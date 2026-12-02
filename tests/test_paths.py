"""resurrector.core.paths: which folders the dashboard and agent tools may touch."""

from __future__ import annotations

import os
import tempfile

import pytest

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
