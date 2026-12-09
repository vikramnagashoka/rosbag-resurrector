"""``resurrector mcp`` as a subprocess over stdio, the way an agent host runs it.

Stdout carries only the protocol: hosts parse every line as JSON-RPC, and
mcp's own client logs a bad line and moves on, so stdout hygiene is
checked with a raw driver that reads the server's stdout line by line.
The server loads Python decoders that print and write to fd 1 at import
and on every decoded message, a decoders.json with entries it refuses,
and runs tools whose code paths log and warn. The other tests drive the
server through ``mcp.Client``: the undecodable-topics question, a
definition loaded by a second process (R4), and a host cancel (R10).
"""

from __future__ import annotations

import json
import os
import queue
import subprocess
import sys
import threading
import time
from pathlib import Path

import anyio
import pytest
from mcp import Client
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp_types import ElicitResult

from resurrector.demo.sample_bag import BagConfig, generate_bag
from tests.fixtures.undecodable_bag import write_msg_folder, write_undecodable_bag

REPO = Path(__file__).resolve().parents[1]
GIZMO_TYPE = "acme_msgs/msg/Gizmo"

NOISY_DECODER = '''\
import os, sys
print("noise: print at import")
os.write(1, b"noise: fd 1 at import\\n")
from resurrector.ingest.parser import register_decoder

def decode(data):
    print("noise: print in decode")
    os.write(1, b"noise: fd 1 in decode\\n")
    return {"x": 1.0}

register_decoder("acme_msgs/msg/Gizmo", decode)
'''

NOISY_ENV_DECODER = '''\
import os
print("noise: env decoder at import")
os.write(1, b"noise: env decoder fd 1\\n")
from resurrector.ingest.parser import register_decoder
register_decoder("acme_msgs/msg/Unused", lambda data: {"y": 0.0})
'''


def _env(tmp_path: Path, **extra: str) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items()
           if k not in ("RESURRECTOR_ALLOWED_ROOTS", "RESURRECTOR_TOOL_TIMEOUT", "RESURRECTOR_AGENT_LOG",
                        "RESURRECTOR_AGENT_MAX_BYTES", "RESURRECTOR_OUT", "RESURRECTOR_DECODERS")}
    env["RESURRECTOR_HOME"] = str(tmp_path / "home")
    env["COLUMNS"] = "1000"  # the SDK logs through Rich, which wraps at 80 columns off a terminal
    env["PYTHONPATH"] = os.pathsep.join(p for p in (str(REPO), os.environ.get("PYTHONPATH", "")) if p)
    env.update(extra)
    return env


def _argv(tmp_path: Path, *extra: str) -> list[str]:
    return ["-m", "resurrector", "mcp", "--out", str(tmp_path / "out"), *extra]


class RawServer:
    """``resurrector mcp`` on pipes; keeps every stdout line it reads."""

    def __init__(self, tmp_path: Path, *extra: str, env: dict[str, str]):
        self.stderr_path = tmp_path / "server.stderr"
        self._err = open(self.stderr_path, "w")
        self.proc = subprocess.Popen([sys.executable, *_argv(tmp_path, *extra)], cwd=tmp_path, env=env,
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self._err,
                                     text=True, bufsize=1)
        self.lines: list[str] = []
        self._q: queue.Queue[str | None] = queue.Queue()
        self._next_id = 0
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.proc.stdout:
            self._q.put(line)
        self._q.put(None)

    def send(self, msg: dict) -> None:
        self.proc.stdin.write(json.dumps(msg) + "\n")
        self.proc.stdin.flush()

    def request(self, method: str, params: dict | None = None, timeout: float = 120) -> dict:
        self._next_id += 1
        rid = self._next_id
        self.send({"jsonrpc": "2.0", "id": rid, "method": method, "params": params or {}})
        deadline = time.monotonic() + timeout
        while True:
            line = self._q.get(timeout=max(0.1, deadline - time.monotonic()))
            if line is None:
                raise AssertionError(f"server exited; stderr:\n{self.stderr()[-3000:]}")
            self.lines.append(line)
            msg = json.loads(line)  # every stdout line must be one JSON-RPC message
            assert msg.get("jsonrpc") == "2.0", line
            if msg.get("id") == rid:
                return msg

    def call(self, name: str, args: dict) -> tuple[dict, list]:
        resp = self.request("tools/call", {"name": name, "arguments": args})
        assert "result" in resp, resp
        res = resp["result"]
        return json.loads(res["content"][0]["text"]), res["content"]

    def stderr(self) -> str:
        if not self._err.closed:
            self._err.flush()
        return self.stderr_path.read_text()

    def close(self):
        try:
            self.proc.stdin.close()
            self.proc.wait(timeout=30)
        except Exception:  # noqa: BLE001
            self.proc.kill()
        finally:
            self._err.close()


@pytest.fixture
def bags(tmp_path) -> dict[str, Path]:
    demo = tmp_path / "bags" / "demo.mcap"
    generate_bag(demo, BagConfig(duration_sec=3.0))
    (tmp_path / "bags" / "corrupt.mcap").write_bytes(b"\x89MCAP0\r\n" + b"not really an mcap")
    return {"demo": demo, "und": write_undecodable_bag(tmp_path / "bags" / "u.mcap"),
            "src": write_msg_folder(tmp_path / "ws" / "src")}


def test_stdout_carries_only_protocol_while_tools_print_log_and_warn(tmp_path, bags):
    """Would catch: a Python decoder's print (at import, before the transport exists, or per
    decoded message) or a native write to fd 1 landing on stdout, which breaks the host's parser."""
    noisy = tmp_path / "noisy_decoder.py"
    noisy.write_text(NOISY_DECODER)
    env_decoder = tmp_path / "noisy_env.py"
    env_decoder.write_text(NOISY_ENV_DECODER)
    home = tmp_path / "home"
    home.mkdir()
    # Entries the server refuses with a warning on stderr, at start and on each call.
    (home / "decoders.json").write_text(json.dumps({"paths": [str(noisy), str(tmp_path / "missing_dir")]}))
    srv = RawServer(tmp_path, "--decoders", str(noisy),
                    env=_env(tmp_path, RESURRECTOR_DECODERS=str(env_decoder)))
    try:
        init = srv.request("initialize", {"protocolVersion": "2025-11-25", "capabilities": {},
                                          "clientInfo": {"name": "stdio-test", "version": "0"}})
        assert init["result"]["serverInfo"]["name"] == "resurrector"
        srv.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        listed = srv.request("tools/list")["result"]["tools"]
        assert len(listed) == 13
        assert srv.request("prompts/list")["result"]["prompts"]

        # The noisy decoder prints and writes to fd 1 for each of 200 messages.
        stats, _ = srv.call("topic_stats", {"bag": str(bags["und"]), "topic": "/gizmo", "fields": ["x"]})
        assert stats["count"] == 200 and stats["fields"]["x"]["mean"] == 1.0
        # A corrupt bag in the folder: find_bags reports it per entry and goes on.
        found, _ = srv.call("find_bags", {"path": str(bags["demo"].parent)})
        assert any("error" in b for b in found["bags"]) and any(b.get("duration_sec") for b in found["bags"])
        exported, _ = srv.call("export", {"bag": str(bags["demo"]), "topics": ["/imu/data"], "format": "csv"})
        assert exported["files_total"] == 1
        refused, _ = srv.call("load_definitions", {"path": str(noisy)})
        assert refused["error"]["code"] == "invalid_arguments"
        frame, content = srv.call("get_frame", {"bag": str(bags["demo"]), "topic": "/camera/rgb", "time_sec": 1.0})
        assert content[1]["type"] == "image" and content[1]["mimeType"] == "image/jpeg"
        bad, _ = srv.call("topic_stats", {"bag": str(bags["demo"])})
        assert bad["error"]["code"] == "invalid_arguments"
        assert srv.request("tools/list")["result"]["tools"]  # still serving
    finally:
        srv.close()
    err = srv.stderr()
    for noise in ("noise: print at import", "noise: fd 1 at import", "noise: print in decode",
                  "noise: fd 1 in decode", "noise: env decoder at import", "noise: env decoder fd 1"):
        assert noise in err, noise  # it happened, and went to stderr
    assert "decoders.json: skipping" in err
    assert not any("noise" in line for line in srv.lines)


def test_undecodable_question_over_stdio_without_the_noisy_decoder(tmp_path, bags):
    """A clean server (no decoder for /gizmo): export with skip_undecodable logs a warning
    naming the topic left out; the stream stays clean."""
    srv = RawServer(tmp_path, env=_env(tmp_path))
    try:
        srv.request("initialize", {"protocolVersion": "2025-11-25", "capabilities": {},
                                   "clientInfo": {"name": "stdio-test", "version": "0"}})
        srv.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        e, _ = srv.call("topic_stats", {"bag": str(bags["und"]), "topic": "/gizmo"})
        assert e["error"]["code"] == "undecodable_topics" and e["error"]["follow_up"]["health_only"]
        r, _ = srv.call("export", {"bag": str(bags["und"]), "skip_undecodable": True})
        assert [f["file"] for f in r["files"]] == ["widget.parquet"]
        h, _ = srv.call("health_check", {"bag": str(bags["und"])})
        assert "/gizmo" in h["topic_scores"]
    finally:
        srv.close()
    assert "/gizmo" in srv.stderr()  # the skip warning went to stderr


def _client(tmp_path: Path, errlog, mode: str = "auto", **kw) -> Client:
    params = StdioServerParameters(command=sys.executable, args=_argv(tmp_path), env=_env(tmp_path), cwd=tmp_path)
    return Client(stdio_client(params, errlog=errlog), mode=mode, **kw)


@pytest.mark.parametrize("mode", ["legacy", "auto"])
async def test_question_and_answer_over_stdio(mode, tmp_path, bags):
    asked = []

    async def answer(ctx, params):
        asked.append(params.message)
        return ElicitResult(action="accept", content={"choice": "load_definitions", "path": str(bags["src"])})

    with open(tmp_path / "server.stderr", "w") as errlog:
        async with _client(tmp_path, errlog, mode=mode, elicitation_callback=answer) as c:
            r = await c.call_tool("topic_stats", {"bag": str(bags["und"]), "topic": "/gizmo", "fields": ["x"]})
    assert not r.is_error, r.content[0].text
    assert r.structured_content["fields"]["x"]["max"] == pytest.approx(199 * 0.25)
    assert len(asked) == 1 and "/gizmo" in asked[0]


async def test_definitions_loaded_by_another_process_reach_the_running_server(tmp_path, bags):
    """R4: the server is running; `resurrector tool load_definitions` runs in a second process;
    the server's next call decodes the topic, with no restart."""
    with open(tmp_path / "server.stderr", "w") as errlog:
        async with _client(tmp_path, errlog) as c:
            before = await c.call_tool("bag_summary", {"bag": str(bags["und"])})
            assert [u["topic"] for u in before.structured_content["undecodable"]] == ["/gizmo"]
            other = tmp_path / "elsewhere"
            other.mkdir()
            loaded = subprocess.run([sys.executable, "-m", "resurrector", "tool", "load_definitions",
                                     "--path", str(bags["src"])], cwd=other, env=_env(tmp_path),
                                    capture_output=True, text=True, timeout=120)
            assert loaded.returncode == 0, loaded.stdout + loaded.stderr
            after = await c.call_tool("bag_summary", {"bag": str(bags["und"])})
            assert after.structured_content["undecodable"] == []
            stats = await c.call_tool("topic_stats", {"bag": str(bags["und"]), "topic": "/gizmo", "fields": ["x"]})
            assert not stats.is_error, stats.content[0].text


async def test_host_cancel_over_stdio_stops_the_call_and_the_server_keeps_serving(tmp_path, bags):
    """R10 over real JSON-RPC: the client's cancel sends notifications/cancelled; the worker
    stops within one chunk (100K messages of a 200K pass), the call log records it, and the
    next call is answered."""
    big = tmp_path / "bags" / "big.mcap"
    generate_bag(big, BagConfig(duration_sec=50.0, imu_hz=4000.0, joint_hz=10.0, camera_hz=1.0, lidar_hz=1.0,
                                include_tf=False, include_compressed=False))
    log = tmp_path / "home" / "agent_calls.jsonl"
    with open(tmp_path / "server.stderr", "w") as errlog:
        async with _client(tmp_path, errlog) as c:
            with anyio.CancelScope() as scope:
                async def cancel(progress, total, message):
                    scope.cancel()
                await c.call_tool("health_check", {"bag": str(big)}, progress_callback=cancel)
            assert scope.cancelled_caught
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline and not log.exists():
                await anyio.sleep(0.05)
            entry = json.loads(log.read_text().splitlines()[0])
            assert entry["tool"] == "health_check" and entry["cancelled"] and entry["code"] == "cancelled", entry
            ok = await c.call_tool("bag_summary", {"bag": str(bags["demo"])})
            assert not ok.is_error
    assert "health_check was cancelled by the agent host" in (tmp_path / "server.stderr").read_text()


def test_server_run_from_python_keeps_stdout_clean(tmp_path, bags):
    """`resurrector.agent.server.run()` without the CLI: RESURRECTOR_DECODERS loads inside
    build_server, which run() wraps in quiet_stdout."""
    env_decoder = tmp_path / "noisy_env.py"
    env_decoder.write_text(NOISY_ENV_DECODER)
    env = _env(tmp_path, RESURRECTOR_DECODERS=str(env_decoder))
    proc = subprocess.run(
        [sys.executable, "-c", f"from resurrector.agent.server import run; run(out_dir={str(tmp_path / 'out')!r})"],
        input=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                          "params": {"protocolVersion": "2025-11-25", "capabilities": {},
                                     "clientInfo": {"name": "t", "version": "0"}}}) + "\n",
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=120)
    lines = proc.stdout.splitlines()
    assert lines and all(json.loads(x)["jsonrpc"] == "2.0" for x in lines), proc.stdout[:500]
    assert "noise: env decoder at import" in proc.stderr and "noise: env decoder fd 1" in proc.stderr
