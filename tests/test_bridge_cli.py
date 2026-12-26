"""What `resurrector bridge` prints, refuses and starts. No server runs here."""

from __future__ import annotations

import socket

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from resurrector.bridge import live
from resurrector.bridge.server import create_bridge_app, port_problem
from resurrector.cli import main as cli
from resurrector.demo.sample_bag import BagConfig, generate_bag


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("bag") / "b.mcap", BagConfig(duration_sec=0.5))


@pytest.fixture
def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def run(monkeypatch, free_port):
    """Run ``bridge ...``; returns (result, the app and address served or None)."""
    def run(*args, port=free_port):
        served = []
        monkeypatch.setattr(cli, "_run_bridge", lambda app, host, port: served.append((app, host, port)))
        command = ["bridge", *map(str, args), "--no-browser", "--port", str(port)]
        result = CliRunner().invoke(cli.app, command, env={"COLUMNS": "300"})
        return result, served[0] if served else None
    return run


def _refusal(result) -> str:
    assert result.exit_code == 1, result.output
    assert "Traceback" not in result.output
    return " ".join(result.output.split())


class TestPlayback:
    def test_says_that_it_waits_and_how_to_start(self, run, bag, free_port):
        # Would catch: a banner that never said playback starts stopped, so
        # clients connected to silence (BRG-03, CLI-33).
        result, (app, host, _) = run("playback", bag)
        assert result.exit_code == 0, result.output
        assert "Waiting at the start" in result.output
        assert f"curl -X POST http://127.0.0.1:{free_port}/api/playback/play" in result.output
        assert host == "127.0.0.1", "only this machine unless asked"
        with TestClient(app) as client:
            assert client.get("/api/status").json()["state"] == "stopped"

    def test_play_starts_at_once(self, run, bag):
        result, (app, *_) = run("playback", bag, "--play")
        assert "Waiting" not in result.output
        with TestClient(app) as client:
            assert client.get("/api/status").json()["state"] == "playing"

    def test_unknown_topic_is_refused_with_the_ones_there_are(self, run, bag):
        result, served = run("playback", bag, "-t", "/nope")
        assert "/nope" in _refusal(result) and "/imu/data" in result.output
        assert served is None

    def test_speed_shown_is_the_speed_applied(self, run, bag):
        # Would catch: "Speed: 50.0x" for a playback at 20x (BRG-10).
        result, (app, *_) = run("playback", bag, "--speed", 50)
        assert "Speed 20x" in result.output and "50x is outside" in result.output
        with TestClient(app) as client:
            assert client.get("/api/status").json()["speed"] == 20.0

    @pytest.mark.parametrize("option, value, says", [
        ("--speed", "nan", "0.1 to 20"), ("--speed", "0", "0.1 to 20"), ("--max-rate", "0", "--max-rate"),
    ])
    def test_nonsense_is_refused(self, run, bag, option, value, says):
        result, served = run("playback", bag, option, value)
        assert says in _refusal(result) and served is None

    def test_record_over_the_source_bag_is_refused(self, run, bag):
        # Would catch: the recorder truncating the bag it is reading.
        size = bag.stat().st_size
        result, _ = run("playback", bag, "--record", bag)
        assert "is the recording being read" in _refusal(result)
        assert bag.stat().st_size == size

    @pytest.mark.parametrize("mode", ["playback", "live"])
    def test_an_earlier_recording_is_kept(self, run, bag, tmp_path, mode, monkeypatch):
        """Would catch: the same command a second time erasing the first run's recording."""
        monkeypatch.setattr(live, "rclpy_problem", lambda: None)
        out = tmp_path / "session.mcap"
        out.write_bytes(b"the only copy")
        args = [mode, *([bag] if mode == "playback" else [])]
        result, served = run(*args, "--record", out)
        assert "session.mcap is there already" in _refusal(result) and "--overwrite" in result.output
        assert served is None and out.read_bytes() == b"the only copy"
        with pytest.raises(FileExistsError, match="record_overwrite=True"):
            create_bridge_app(mode=mode, bag_path=bag if mode == "playback" else None, record_path=out)
        result, served = run(*args, "--record", out, "--overwrite")
        assert served is not None, result.output
        result, served = run(*args, "--overwrite")
        assert "--overwrite only applies with --record" in result.output and served is not None

    def test_record_into_a_folder_is_refused(self, run, bag, tmp_path):
        result, _ = run("playback", bag, "--record", tmp_path)
        assert "is a folder" in _refusal(result)

    def test_record_to_a_name_no_command_opens_is_refused(self, run, bag, tmp_path):
        result, _ = run("playback", bag, "--record", tmp_path / "drive_1")
        assert f"Use {tmp_path / 'drive_1.mcap'}." in _refusal(result)

    def test_all_interfaces_gives_addresses_that_work(self, run, bag, free_port, monkeypatch):
        # Would catch: "Viewer: http://0.0.0.0:9090/", which isn't an address
        # to connect to (BRG-12), and no word about who can connect.
        monkeypatch.setattr(cli, "_lan_address", lambda ipv6: "192.168.1.7")
        result, (_, host, _) = run("playback", bag, "--host", "0.0.0.0")
        assert host == "0.0.0.0"
        assert "//0.0.0.0" not in result.output
        assert f"http://127.0.0.1:{free_port}/" in result.output
        assert f"ws://192.168.1.7:{free_port}" in result.output
        assert "Anyone on your network" in result.output

    def test_every_ipv6_address_gives_one_that_answers(self, run, bag, free_port, monkeypatch):
        # Would catch: the IPv4 address printed for a socket that takes only
        # IPv6, and Rich dropping [fd12::7] as markup.
        asked = []
        monkeypatch.setattr(cli, "_lan_address", lambda ipv6=False: asked.append(ipv6) or "[fd12::7]")
        result, _ = run("playback", bag, "--host", "::")
        assert asked == [True]
        assert f"http://[fd12::7]:{free_port}/" in result.output and f"ws://[fd12::7]:{free_port}" in result.output
        assert f"http://[::1]:{free_port}/" in result.output and "--host 0.0.0.0" in result.output
        monkeypatch.setattr("resurrector.bridge.server.port_problem", lambda host, port: None)
        result, _ = run("playback", bag, "--host", "fd12::7")
        assert f"curl -X POST http://[fd12::7]:{free_port}/api" in result.output

    def test_the_ipv6_address_is_written_as_in_a_url(self):
        address = cli._lan_address(ipv6=True)
        assert address is None or (address.startswith("[") and address.endswith("]") and ":" in address)

    def test_a_bag_with_no_messages_says_so(self, run, tmp_path):
        # Would catch: the usual banner and "playing" for a bag that holds nothing.
        from tests.fixtures.typed_bag import FLOAT, write_typed_bag

        empty = write_typed_bag(tmp_path / "empty.mcap", {}, [])
        result, (app, *_) = run("playback", empty)
        assert "This bag has no messages" in result.output and "Press Play" not in result.output
        with TestClient(app) as client:
            client.post("/api/playback/play")
            while (status := client.get("/api/status").json())["state"] == "playing":
                pass
        assert status["error"] == "empty.mcap has no messages, so there is nothing to play."

        result, _ = run("playback", write_typed_bag(tmp_path / "one.mcap", {"/x": FLOAT}, [(0, "/x", {"data": 1.0})]))
        assert "no messages" not in result.output

    def test_port_in_use(self, run, bag):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            s.listen()
            port = s.getsockname()[1]
            result, served = run("playback", bag, port=port)
        text = _refusal(result)
        assert f"Port {port} is already in use" in text and "another port" in text
        assert served is None

    @pytest.mark.parametrize("port", [0, 65536, 99999])
    def test_port_out_of_range(self, run, bag, port):
        result, _ = run("playback", bag, port=port)
        assert "1024 to 65535" in _refusal(result)


def test_live_without_ros_is_one_clear_line(run):
    if live.is_rclpy_available():
        pytest.skip("a real rclpy is installed")
    result, served = run("live")
    assert "Live mode requires rclpy" in _refusal(result)
    assert served is None


class TestPortProblem:
    def test_free(self, free_port):
        assert port_problem("127.0.0.1", free_port) is None
        assert port_problem("0.0.0.0", free_port) is None

    def test_taken_on_every_interface(self):
        # Would catch: macOS letting 127.0.0.1:N be bound next to another
        # program's 0.0.0.0:N, so the bridge started and nobody reached it.
        with socket.socket() as s:
            s.bind(("0.0.0.0", 0))
            s.listen()
            assert "already in use" in port_problem("127.0.0.1", s.getsockname()[1])

    def test_not_allowed_is_not_in_use(self, monkeypatch):
        # Would catch: "Port 80 is already in use: Permission denied" (DM-31).
        def refuse(self, address):
            raise PermissionError(13, "Permission denied")
        monkeypatch.setattr(socket.socket, "bind", refuse)
        monkeypatch.setattr(socket.socket, "connect_ex", lambda self, address: 61)
        assert "administrator rights" in port_problem("127.0.0.1", 80)

    def test_not_an_address(self, free_port):
        assert "isn't an address of this machine" in port_problem("192.0.2.1", free_port)
        assert "isn't an address" in port_problem("no such host", free_port)
