"""Tests for the unified capabilities endpoint and the install-banner
wiring it powers (bridge live pre-check + scan error classification).

Covers the API surface only — frontend integration is exercised by
vitest in resurrector/dashboard/app.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from fastapi.testclient import TestClient


def _client() -> TestClient:
    from resurrector.dashboard.api import app
    return TestClient(app)


class TestCapabilitiesEndpoint:
    def test_returns_all_four_known_capabilities(self):
        r = _client().get("/api/system/capabilities")
        assert r.status_code == 200
        d = r.json()
        assert set(d.keys()) == {
            "vision", "bridge_live", "ros1_convert", "all_exports",
            "lerobot", "publish", "copilot",
        }

    def test_each_capability_has_required_fields(self):
        d = _client().get("/api/system/capabilities").json()
        for name, cap in d.items():
            assert cap["name"] == name
            assert isinstance(cap["available"], bool)
            assert isinstance(cap["install_command"], str)
            assert cap["install_command"]  # not empty
            assert isinstance(cap["description"], str)

    def test_vision_install_command_mentions_pip(self):
        d = _client().get("/api/system/capabilities").json()
        assert "pip install" in d["vision"]["install_command"]

    def test_ros1_install_command_adds_the_extra(self):
        d = _client().get("/api/system/capabilities").json()
        assert "[ros1]" in d["ros1_convert"]["install_command"]


class TestBridgeStartLiveModePreCheck:
    def test_live_mode_without_rclpy_returns_503_with_structured_detail(self):
        # rclpy isn't installed in the test env; if it ever is, skip.
        from resurrector.core.capabilities import _bridge_live_available
        if _bridge_live_available():
            import pytest
            pytest.skip("rclpy is installed in this environment")

        c = _client()
        r = c.post("/api/bridge/start", json={"mode": "live", "topics": ["/imu/data"]})
        assert r.status_code == 503
        detail = r.json()["detail"]
        assert detail["kind"] == "capability_unavailable"
        assert detail["capability"] == "bridge_live"
        assert "install_command" in detail
        assert "ROS 2" in detail["install_command"]

    def test_playback_mode_doesnt_pre_check_rclpy(self):
        # Playback should hit a downstream check (missing bag_path or busy
        # port) — anything BUT the rclpy capability gate. That proves we
        # only check rclpy when mode=live.
        import socket
        # Pick an unused port so we land on the bag_path check, not the
        # port-in-use check that might fire in environments running a
        # dev bridge.
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            free_port = s.getsockname()[1]
        c = _client()
        r = c.post("/api/bridge/start", json={"mode": "playback", "port": free_port})
        # 400 = bag_path missing (the path we actually want). 409/400
        # for other reasons also acceptable — we just need NOT 503 with
        # bridge_live capability detail.
        assert r.status_code != 503 or r.json().get("detail", {}).get("capability") != "bridge_live"


class TestScanErrorClassification:
    def test_ros1_bag_without_mcap_cli_gets_kind(self, tmp_path: Path, monkeypatch):
        # Make `mcap` CLI unavailable so the convert path fails predictably.
        import shutil
        original_which = shutil.which
        monkeypatch.setattr(
            shutil, "which",
            lambda name, *a, **kw: None if name == "mcap" else original_which(name, *a, **kw),
        )

        # Drop a fake .bag in tmp_path so scan_path picks it up.
        fake_bag = tmp_path / "legacy.bag"
        fake_bag.write_bytes(b"\x00")  # not a real bag, will fail downstream too

        # Point allowed roots at our tmp dir so the scan endpoint accepts it.
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))

        # Re-import the api to pick up the new env var.
        import importlib
        from resurrector.dashboard import api as api_mod
        importlib.reload(api_mod)
        c = TestClient(api_mod.app)

        r = c.post("/api/scan", params={"path": str(tmp_path)})
        assert r.status_code == 200
        d = r.json()
        # Either kind=ros1_convert_unavailable (mcap missing) or unknown
        # (fake-bag content fails). Both kinds should appear as classified
        # objects with a 'kind' field, never as raw strings.
        for err in d["errors"]:
            assert "kind" in err
            assert "file" in err
            assert "error" in err


@pytest.mark.parametrize("kind, restarts", [
    ("venv", True), ("plain", True), ("uv-tool", True), ("pipx", True),
    ("frozen", False), ("uvx", False), ("uv-run", False), ("pipx-run", False),
])
def test_restart_applies_only_where_the_command_adds_to_this_copy(monkeypatch, tmp_path, kind, restarts):
    """Would catch: the install banner saying "Restart the dashboard after
    installing" under a note that says the desktop app (or a uvx copy) can't
    load the extra, so a restart changes nothing."""
    import sys

    from resurrector.core import invocation
    from resurrector.core.capabilities import get_capabilities

    prefix = tmp_path / "tools" / "rosbag-resurrector"
    prefix.mkdir(parents=True)
    (prefix / "uv-receipt.toml").write_text('[tool]\nrequirements = [{ name = "rosbag-resurrector" }]\n')
    monkeypatch.setattr(sys, "prefix", str(prefix))
    monkeypatch.setattr(invocation, "install_kind", lambda: kind)
    monkeypatch.setattr(invocation, "installed_extras", lambda: [])
    monkeypatch.setattr(invocation, "_uv_project", lambda: None)
    caps = {name: cap.to_dict() for name, cap in get_capabilities().items()}
    for name in ("vision", "all_exports", "lerobot", "publish", "copilot"):
        assert caps[name]["restart_applies"] is restarts, (name, caps[name])
    # Not Python extras: ROS 2 lands outside any copy, and only the desktop app
    # can't use one that arrives. The mcap CLI lands outside too, and is what
    # the desktop app gets for ROS 1 bags.
    assert caps["bridge_live"]["restart_applies"] is (kind != "frozen")
    assert caps["ros1_convert"]["restart_applies"] is (restarts or kind == "frozen")


@pytest.mark.parametrize("missing, kind", [
    ("mcap", "ros1_convert_unavailable"), ("ros2", "ros2_convert_unavailable"),
    ("ros2-mcap-plugin", "ros2_convert_unavailable"), (None, "unknown"),
])
def test_a_bag_that_needs_a_converter_gets_that_converters_banner(missing, kind):
    """Would catch: the steps for ROS 2 under a ROS 1 bag, or install steps
    under a bag whose converter ran and failed."""
    from resurrector.core.exceptions import ConversionError
    from resurrector.dashboard.api import _classify_scan_error

    said = _classify_scan_error(Path("a.bag"), ConversionError("a.bag", "It can't be converted.", missing))
    assert said == {"file": "a.bag", "error": "It can't be converted.", "kind": kind}
