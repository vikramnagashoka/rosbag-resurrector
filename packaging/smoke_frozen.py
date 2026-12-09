"""Smoke-test a built resurrector executable (the DMG / .deb binary) as an agent host uses it.

    python packaging/smoke_frozen.py dist/macos/resurrector

1. Starts ``<exe> mcp`` and speaks raw JSON-RPC over its stdio, the way a
   host does: ``initialize``, ``tools/list``, ``prompts/list`` and a
   ``bag_summary`` call. Any non-JSON line on stdout fails the check.
2. Runs ``<exe> agent install --print --for claude`` in an empty folder: it
   must name every shipped skill and write nothing.

Prints the time to the ``initialize`` reply (a onefile binary unpacks itself
first, so this is the cold start a host's startup timeout has to cover).
Needs a Python with resurrector installed, only to write the sample bag.
Exit status 1 on any failure.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

SKILLS = ("resurrector-ci-gate", "resurrector-custom-messages", "resurrector-dataset",
          "resurrector-python", "resurrector-triage")
TOOLS = 13


def _fail(msg: str) -> None:
    print(f"smoke_frozen: FAIL: {msg}", file=sys.stderr)
    raise SystemExit(1)


def handshake(exe: Path, bag: Path, work: Path) -> float:
    env = {**os.environ, "RESURRECTOR_HOME": str(work / "home"),
           "RESURRECTOR_ALLOWED_ROOTS": os.pathsep.join([str(bag.parent), str(work)])}
    stderr = open(work / "server.stderr", "w")
    started = time.monotonic()
    proc = subprocess.Popen([str(exe), "mcp", "--out", str(work / "out")], cwd=work, env=env,
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr)

    def send(msg: dict) -> None:
        proc.stdin.write((json.dumps(msg) + "\n").encode())
        proc.stdin.flush()

    def reply(msg_id: int) -> dict:
        while True:
            line = proc.stdout.readline()
            if not line:
                _fail(f"the server closed stdout. stderr:\n{(work / 'server.stderr').read_text()[-3000:]}")
            try:
                msg = json.loads(line)
            except ValueError:
                _fail(f"non-JSON on stdout (corrupts the protocol): {line[:200]!r}")
            if msg.get("id") == msg_id:
                if "error" in msg:
                    _fail(f"request {msg_id}: {msg['error']}")
                return msg["result"]

    try:
        send({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-06-18", "capabilities": {},
            "clientInfo": {"name": "smoke_frozen", "version": "0"}}})
        init = reply(1)
        cold = time.monotonic() - started
        send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        send({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        tools = {t["name"] for t in reply(2)["tools"]}
        send({"jsonrpc": "2.0", "id": 3, "method": "prompts/list"})
        prompts = {p["name"] for p in reply(3)["prompts"]}
        send({"jsonrpc": "2.0", "id": 4, "method": "tools/call",
              "params": {"name": "bag_summary", "arguments": {"bag": str(bag)}}})
        summary = json.loads(reply(4)["content"][0]["text"])
    finally:
        proc.stdin.close()
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
        stderr.close()

    if len(tools) != TOOLS:
        _fail(f"{len(tools)} tools, expected {TOOLS}: {sorted(tools)}")
    missing = {s.removeprefix("resurrector-") for s in SKILLS} - prompts
    if missing:
        _fail(f"no prompt for {sorted(missing)}: the skills aren't in the executable (--add-data)")
    if "error" in summary or not summary.get("topics"):
        _fail(f"bag_summary: {summary}")
    print(f"mcp: {init['serverInfo']['name']} {init['serverInfo']['version']}, initialize reply in {cold:.2f} s, "
          f"{len(tools)} tools, {len(prompts)} prompts, bag_summary read {len(summary['topics'])} topics")
    return cold


def agent_install_print(exe: Path, work: Path) -> None:
    ws = work / "ws"
    ws.mkdir()
    env = {**os.environ, "HOME": str(work / "home"), "RESURRECTOR_HOME": str(work / "rhome")}
    proc = subprocess.run([str(exe), "agent", "install", "--print", "--for", "claude"], cwd=ws, env=env,
                          stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=300)
    if proc.returncode != 0:
        _fail(f"agent install --print exited {proc.returncode}:\n{proc.stdout}{proc.stderr}")
    missing = [s for s in SKILLS if f".claude/skills/{s}" not in proc.stdout]
    if missing:
        _fail(f"agent install --print doesn't name {missing}:\n{proc.stdout}")
    out = proc.stdout
    entry = json.loads(out[out.index("{"):out.index("\nWould add skill")])["resurrector"]
    if Path(entry["command"]).resolve() != exe.resolve() or entry["args"][0] != "mcp":
        _fail(f"the server entry doesn't run this executable's mcp: {entry}")
    if any(ws.iterdir()):
        _fail(f"--print wrote files: {sorted(p.name for p in ws.iterdir())}")
    print(f"agent install --print --for claude: server entry + {len(SKILLS)} skills, nothing written")


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    exe = Path(sys.argv[1]).absolute()
    if not exe.is_file():
        _fail(f"{exe} doesn't exist; build it with make -C packaging build-base")
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    with tempfile.TemporaryDirectory(prefix="smoke-frozen-") as tmp:
        work = Path(tmp)
        bag = generate_bag(work / "smoke.mcap", BagConfig(duration_sec=2.0))
        handshake(exe, bag, work)
        agent_install_print(exe, work)


if __name__ == "__main__":
    main()
