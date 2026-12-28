"""Dashboard scans report the bags and folders they couldn't read.

scan_path skips an unreadable bag or folder and goes on. Would catch: the
dashboard's scans (blocking, streamed, job) dropping those silently, so a
folder of locked bags reads as "0 bags found" with nothing to say why.
"""

from __future__ import annotations

import json
import os
import sys

import pytest
from fastapi.testclient import TestClient

from resurrector.demo.sample_bag import BagConfig, generate_bag

pytestmark = pytest.mark.skipif(
    sys.platform == "win32" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="needs POSIX permissions enforced for this user",
)


@pytest.fixture
def folder(tmp_path):
    root = tmp_path / "bags"
    root.mkdir()
    generate_bag(root / "good.mcap", BagConfig(duration_sec=0.5))
    locked = root / "locked.mcap"
    locked.write_bytes(b"\x89MCAP0\r\n")
    locked.chmod(0)
    yield root
    locked.chmod(0o644)


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    from resurrector.dashboard.api import app
    return TestClient(app)


def _locked_error(errors, folder):
    [error] = [e for e in errors if e["file"] == str(folder / "locked.mcap")]
    assert error["error"] == "permission denied"  # the CLI's words
    return error


def test_blocking_scan_lists_the_bag_it_skipped(client, folder):
    r = client.post("/api/scan", params={"path": str(folder)})
    assert r.status_code == 200, r.text
    body = r.json()
    assert (body["scanned"], body["indexed"]) == (2, 1)
    _locked_error(body["errors"], folder)


def test_streamed_scan_sends_an_error_event_for_it(client, folder):
    r = client.post("/api/scan", params={"path": str(folder), "stream": "true"})
    events = [json.loads(line[len("data: "):]) for line in r.text.splitlines() if line.startswith("data: ")]
    assert events[0] == {"event": "start", "total": 2, "unchanged": 0}
    assert [e["file"] for e in events if e["event"] == "error"] == ["locked.mcap"]
    assert [e["progress"] for e in events if e["event"] in ("error", "indexed")] == [1, 2]
    done = events[-1]
    assert (done["event"], done["scanned"], done["indexed"]) == ("complete", 2, 1)
    _locked_error(done["errors"], folder)


def test_a_locked_folder_is_not_a_failed_bag(client, folder, caplog):
    # Would catch: a drive's locked lost+found shown as "1 failed" in the
    # dashboard's "Indexed 1 of 2 bag(s), 1 failed".
    import logging

    lost = folder / "lost+found"
    lost.mkdir()
    lost.chmod(0)
    try:
        with caplog.at_level(logging.WARNING, logger="resurrector.dashboard.api"):
            body = client.post("/api/scan", params={"path": str(folder)}).json()
    finally:
        lost.chmod(0o755)
    assert (body["scanned"], body["indexed"]) == (2, 1)
    assert [e["file"] for e in body["errors"]] == [str(folder / "locked.mcap")]
    assert any("lost+found" in r.getMessage() for r in caplog.records)
