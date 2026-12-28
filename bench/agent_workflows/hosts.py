"""Exercise an installed wheel's project registrations using a local MCP client.

Use a clean virtualenv and run this file from outside the repository with
Python 3.11+ (or with tomli on 3.10). No editor, credentials or model required.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from mcp import Client
from mcp.client.stdio import StdioServerParameters, stdio_client
from recordings import make

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib

HOSTS = {"codex", "cursor", "claude", "vscode"}
CONFIG = [".codex/config.toml", ".cursor/mcp.json", ".mcp.json"]
SKILLS = [".agents/skills", ".claude/skills", ".github/skills"]


async def launch(entry, work, catalog):
    params = StdioServerParameters(command=entry["command"], args=entry["args"], env=entry["env"], cwd=work)
    async with Client(stdio_client(params)) as client:
        assert len((await client.list_tools()).tools) == 13
        assert {p.name for p in (await client.list_prompts()).prompts} == catalog
        report = await client.call_tool("run_qc", {"path": str(work / "line A"), "contract": str(work / "gate.json")})
        assert not report.is_error and report.structured_content["passed"] is False
        bags = report.structured_content["bags"]
        assert {Path(b["bag_path"]).name: b["passed"] for b in bags} == {"run 14.mcap": True, "run 15.mcap": False}


def check(root):
    project = root / "project with spaces"
    home = root / "home"
    home.mkdir()
    make(project)
    cli = shutil.which("resurrector")
    assert cli, "Activate the wheel environment first"
    env = {k: v for k, v in os.environ.items() if not k.startswith("RESURRECTOR_") and k != "PYTHONPATH"}
    env.update(HOME=str(home), USERPROFILE=str(home), CODEX_HOME=str(home / ".codex"),
               RESURRECTOR_HOME=str(home / ".resurrector"))

    def run(*args):
        p = subprocess.run([cli, "agent", *args], cwd=project, env=env, text=True, capture_output=True, timeout=60)
        assert p.returncode == 0, (args, p.stdout, p.stderr)
        return p.stdout

    def selection(*names):
        for folder in SKILLS:
            installed = {path.parent.name for path in (project / folder).glob("*/SKILL.md")}
            assert installed == {"resurrector-" + n for n in names}, (folder, installed)
        status = json.loads(run("status", "--json", "-"))
        assert not status["problems"] and set(status["scopes"]["project"]) == HOSTS, status

    catalog = {p["name"] for p in json.loads(run("skills", "--json", "-"))["skills"]}
    assert catalog == {"triage", "dataset", "ci-gate", "custom-messages", "python"}
    install = ["install", "--for", ",".join(sorted(HOSTS))]
    select = [*install, "--skill", "triage", "--skills-only"]
    run(*select, "--print")
    assert not any((project / f).exists() for f in CONFIG + SKILLS)
    run(*select)
    selection("triage")
    assert not any((project / f).exists() for f in CONFIG)
    run(*install, "--skill", "dataset")
    run(*install)
    selection("triage", "dataset")
    configs = {name: (project / name).read_bytes() for name in CONFIG}
    for name, content in configs.items():
        if name.endswith(".toml"):
            entry = tomllib.loads(content.decode())["mcp_servers"]["resurrector"]
        else:
            entry = json.loads(content)["mcpServers"]["resurrector"]
        assert Path(entry["command"]).samefile(cli)
        asyncio.run(launch(entry, project, catalog))
        print(name, "13 tools, 5 prompts, run 14 passed, run 15 failed")
    run("uninstall", "--skill", "triage")
    selection("dataset")
    run(*install, "--skills-only", "--skill", "python")
    selection("dataset", "python")
    template = project / ".agents/skills/resurrector-python/scripts/chunked_template.py"
    cmd = [sys.executable, str(template), "line A/run 14.mcap", "/encoder",
           "--chunk-size", "2", "--fields", "data", "--start", "7.2", "--end", "7.958"]
    reading = json.loads(subprocess.check_output(cmd, cwd=project, env=env, timeout=60))
    assert reading["count"] == 16 and reading["fields"]["data"]["mean"] == 2**60 + 152
    assert all((project / name).read_bytes() == content for name, content in configs.items())
    run("uninstall")
    assert not any((project / f).exists() for f in CONFIG)
    print("Interactive editors were not launched. All commands ran in a temporary workspace.")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        check(Path(folder).resolve())
