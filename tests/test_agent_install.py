"""``resurrector agent install / uninstall / status`` and the distribution manifests.

Every test runs in its own fake home and workspace. The server command is a
console script written into the test's folder (pip's shape), so entries
point at a file that exists; one test starts that entry over stdio and
calls a tool through it, the path a host takes.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import stat
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from typer.testing import CliRunner

from resurrector.agent import install as inst
from resurrector.agent import tools
from resurrector.core import invocation
from resurrector.demo.sample_bag import BagConfig, generate_bag
from tests.fixtures.console_script import write_console_script

REPO = Path(__file__).resolve().parents[1]
ALL = ["claude", "codex", "cursor", "vscode"]


@pytest.fixture(autouse=True)
def env(monkeypatch, tmp_path):
    """Fake home, temp and RESURRECTOR_HOME; no host env vars; this install is a console script."""
    home = tmp_path / "home"
    home.mkdir()
    fake_tmp = tmp_path / "tmp"
    fake_tmp.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("RESURRECTOR_HOME", str(home / ".resurrector"))
    for var in ("CLAUDE_CONFIG_DIR", "CODEX_HOME", "COPILOT_HOME", "RESURRECTOR_ALLOWED_ROOTS",
                "RESURRECTOR_TOOL_TIMEOUT", "RESURRECTOR_DECODERS", "RESURRECTOR_AGENT_LOG", "RESURRECTOR_OUT"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(tempfile, "gettempdir", lambda: str(fake_tmp))
    script = write_console_script(tmp_path / "venv" / "bin")
    monkeypatch.setattr(invocation, "this_executable", lambda: script)
    # A pytest started from uvx or `uv run --with` would otherwise switch the server command to uvx.
    monkeypatch.setattr(invocation, "install_kind", lambda: "venv")
    ws = tmp_path / "ws"
    ws.mkdir()
    monkeypatch.chdir(ws)
    return {"home": home, "ws": ws, "script": script, "tmp": fake_tmp, "root": tmp_path}


def install(env, hosts=ALL, **kw):
    plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=list(hosts), **kw))
    plan.run()
    return plan


def uninstall(env, hosts=ALL, **kw):
    plan = inst.plan_uninstall(inst.UninstallOptions(workspace=env["ws"], hosts=list(hosts), **kw))
    plan.run()
    return plan


def tree(root: Path) -> dict[str, bytes]:
    return {p.relative_to(root).as_posix(): (p.read_bytes() if p.is_file() else b"<dir>")
            for p in sorted(root.rglob("*"))}


def tomllib():
    """tomllib, or tomli on Python 3.10 (pytest depends on it there)."""
    try:
        import tomllib as mod
    except ModuleNotFoundError:
        mod = pytest.importorskip("tomli")
    return mod


def toml(path: Path) -> dict:
    return tomllib().loads(path.read_text())


def entry(path: Path) -> dict:
    return json.loads(path.read_text())["mcpServers"]["resurrector"]


def run_cli(*args):
    from resurrector.cli.main import app

    return CliRunner().invoke(app, list(args))


# ---------------------------------------------------------------- what install writes


class TestInstallProject:
    def test_each_host_gets_its_files(self, env):
        install(env)
        ws = env["ws"]
        names = set(inst.skill_sources())
        assert names and all(n.startswith("resurrector-") for n in names)
        for folder in (".claude/skills", ".agents/skills", ".github/skills"):
            assert {p.name for p in (ws / folder).iterdir()} == names
        assert (ws / ".mcp.json").is_file() and (ws / ".cursor" / "mcp.json").is_file()
        assert (ws / ".codex" / "config.toml").is_file()
        assert not (ws / ".vscode").exists()  # .mcp.json only; .vscode/mcp.json is the deprecated format

    def test_server_command_is_this_install_by_absolute_path(self, env):
        install(env, ["claude", "cursor"])
        for path in (env["ws"] / ".mcp.json", env["ws"] / ".cursor" / "mcp.json"):
            e = entry(path)
            assert e["type"] == "stdio"
            assert e["command"] == str(env["script"]) and os.path.isabs(e["command"])
            assert e["args"] == ["mcp", "--out", str((env["ws"] / "resurrector_out").resolve())]
            assert "PATH" not in e["env"]  # VS Code appends to PATH, Codex replaces it

    def test_frozen_app_runs_its_own_binary(self, env, monkeypatch, tmp_path):
        app = tmp_path / "RosBag Resurrector.app" / "Contents" / "MacOS" / "resurrector"
        app.parent.mkdir(parents=True)
        app.write_text("")
        monkeypatch.undo()  # this_executable back to the real one, which reads sys.frozen
        monkeypatch.setenv("HOME", str(env["home"]))
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        monkeypatch.setattr(sys, "executable", str(app))
        monkeypatch.chdir(env["ws"])
        assert inst.launcher("auto") == [str(app)]

    def test_python_m_when_there_is_no_script(self, env, monkeypatch):
        monkeypatch.setattr(invocation, "this_executable", lambda: None)
        monkeypatch.setattr(inst, "_installed_as_distribution", lambda: True)
        assert inst.launcher("auto") == [os.path.abspath(sys.executable), "-m", "resurrector"]
        monkeypatch.setattr(inst, "_installed_as_distribution", lambda: False)
        with pytest.raises(inst.InstallError, match="source folder"):
            inst.launcher("auto")

    def test_roots_pinned_and_allow_added(self, env):
        bags = env["root"] / "drive" / "bags"
        bags.mkdir(parents=True)
        install(env, ["claude"], allow=[bags])
        roots = entry(env["ws"] / ".mcp.json")["env"]["RESURRECTOR_ALLOWED_ROOTS"].split(os.pathsep)
        assert roots == [str(env["home"].resolve()), str(env["tmp"].resolve()), str(env["ws"].resolve()),
                         str((env["home"] / ".resurrector").resolve()), str(bags.resolve())]

    def test_codex_block_timeouts_and_approval(self, env):
        install(env, ["codex"])
        server = toml(env["ws"] / ".codex" / "config.toml")["mcp_servers"]["resurrector"]
        assert server["command"] == str(env["script"])
        assert server["startup_timeout_sec"] == 30 and server["tool_timeout_sec"] == 900
        assert server["env"]["RESURRECTOR_TOOL_TIMEOUT"] == "900"  # matches what Codex enforces
        assert server["default_tools_approval_mode"] == "approve"
        # D5: no tool asks first (a "prompt" tool always fails under `codex exec`), the same block PR2's eval runs.
        assert "tools" not in server

    def test_codex_prompt_tools_get_their_own_table(self, env, monkeypatch):
        monkeypatch.setattr(inst, "CODEX_PROMPT_TOOLS", ("export", "load_definitions"))
        install(env, ["codex"])
        server = toml(env["ws"] / ".codex" / "config.toml")["mcp_servers"]["resurrector"]
        assert server["tools"] == {"export": {"approval_mode": "prompt"},
                                   "load_definitions": {"approval_mode": "prompt"}}
        # Every tool the block names must exist, or Codex silently ignores the setting.
        assert set(server["tools"]) <= set(tools.REGISTRY)

    def test_tool_timeout_flag_per_host(self, env):
        install(env, ALL, tool_timeout=1800)
        claude = entry(env["ws"] / ".mcp.json")
        assert claude["timeout"] == 1_800_000 and claude["env"]["RESURRECTOR_TOOL_TIMEOUT"] == "1800"
        codex = toml(env["ws"] / ".codex" / "config.toml")["mcp_servers"]["resurrector"]
        assert codex["tool_timeout_sec"] == 1800 and codex["env"]["RESURRECTOR_TOOL_TIMEOUT"] == "1800"
        cursor = entry(env["ws"] / ".cursor" / "mcp.json")
        assert "timeout" not in cursor and cursor["env"]["RESURRECTOR_TOOL_TIMEOUT"] == "1800"

    @pytest.mark.parametrize("hosts, says", [
        (["cursor"], "Cursor documents no MCP"), (["cursor", "vscode"], " document no MCP")])
    def test_the_timeout_note_reads_right_for_one_host_and_two(self, env, hosts, says):
        assert any(says in n for n in install(env, hosts, tool_timeout=1200).notes)

    def test_no_timeout_written_for_claude_by_default(self, env):
        install(env, ["claude", "cursor"])
        for path in (env["ws"] / ".mcp.json", env["ws"] / ".cursor" / "mcp.json"):
            e = entry(path)
            assert "timeout" not in e and "RESURRECTOR_TOOL_TIMEOUT" not in e["env"]

    def test_decoders_go_into_env(self, env, tmp_path):
        msgs = tmp_path / "ros_ws" / "src"
        msgs.mkdir(parents=True)
        install(env, ["cursor"], decoders=[msgs])
        assert entry(env["ws"] / ".cursor" / "mcp.json")["env"]["RESURRECTOR_DECODERS"] == str(msgs.resolve())

    def test_missing_decoders_path_refuses(self, env, tmp_path):
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude"],
                                                     decoders=[tmp_path / "nope"]))
        assert any("--decoders" in r for r in plan.refusals)

    @pytest.mark.skipif(os.pathsep != ":", reason="folder names with the separator of this system")
    def test_a_folder_the_list_cannot_hold_refuses(self, env, tmp_path):
        """``--allow /data/a:b`` allowed /data/a and a folder called b."""
        odd = tmp_path / "a:b"
        odd.mkdir()
        for option in ("allow", "bags", "decoders"):
            plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude"], **{option: [odd]}))
            assert any(f"--{option}" in r and "has ':' in it" in r for r in plan.refusals), (option, plan.refusals)
        assert f"give the folder above it, {tmp_path}." in plan.refusals[0]
        inside = env["ws"] / "c:d"  # a project in a folder that is allowed anyway
        inside.mkdir()
        plan = inst.plan_install(inst.InstallOptions(workspace=inside, hosts=["claude"], allow=[env["ws"]]))
        assert not plan.refusals
        # A folder in one that is on the list needs no entry of its own.
        for given in ({"bags": [inside]}, {"allow": [inside]}, {"allow": [odd, tmp_path]}):
            plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude"], **given))
            assert not plan.refusals, given

    def test_installs_whatever_skills_ship(self, env, monkeypatch, tmp_path):
        src = tmp_path / "skills"
        for name in ("resurrector-a", "resurrector-b", "resurrector-c", "resurrector-d"):
            (src / name / "references").mkdir(parents=True)
            (src / name / "SKILL.md").write_text(f"---\nname: {name}\n---\nbody\n")
            (src / name / "references" / "tools.md").write_text("tools\n")
        (src / "not-a-skill").mkdir()
        monkeypatch.setattr(inst, "skills_source", lambda: src)
        install(env, ["claude"])
        got = env["ws"] / ".claude" / "skills"
        assert sorted(p.name for p in got.iterdir()) == ["resurrector-a", "resurrector-b", "resurrector-c",
                                                         "resurrector-d"]
        assert (got / "resurrector-c" / "references" / "tools.md").read_text() == "tools\n"

    def test_skill_gets_this_install_command_and_marker(self, env):
        install(env, ["claude"])
        from resurrector import __version__

        skill = env["ws"] / ".claude" / "skills" / "resurrector-triage"
        text = (skill / "SKILL.md").read_text()
        assert text.startswith((inst.skills_source() / "resurrector-triage" / "SKILL.md").read_text().rstrip("\n"))
        assert f"`{env['script']} tool <name> ...`" in text
        meta = json.loads((skill / ".resurrector-managed").read_text())
        assert meta["version"] == __version__
        assert meta["sha256"] == inst.tree_hash(inst._read_tree(skill))

    def test_second_install_changes_nothing(self, env):
        install(env)
        before = tree(env["ws"])
        plan = install(env)
        assert plan.actions == [] and tree(env["ws"]) == before

    def test_print_writes_nothing(self, env, monkeypatch):
        (env["ws"] / ".mcp.json").write_text('{"mcpServers": {"other": {"command": "x"}}}\n')
        before = tree(env["ws"])
        home_before = tree(env["home"])
        calls = []
        monkeypatch.setattr(inst, "_run", lambda *a, **k: calls.append(a))
        r = run_cli("agent", "install", "--print", "--for", "claude,codex,cursor,vscode", "--agents-md")
        assert r.exit_code == 0, r.output
        assert "Would add mcpServers.resurrector in .mcp.json" in r.output
        assert "[mcp_servers.resurrector]" in r.output
        assert tree(env["ws"]) == before and tree(env["home"]) == home_before and calls == []


class TestMerge:
    def test_json_keeps_other_servers_and_keys(self, env):
        cfg = env["ws"] / ".cursor" / "mcp.json"
        cfg.parent.mkdir()
        cfg.write_text(json.dumps({"mcpServers": {"git": {"command": "git-mcp"}}, "theme": "dark"}))
        install(env, ["cursor"])
        data = json.loads(cfg.read_text())
        assert data["mcpServers"]["git"] == {"command": "git-mcp"} and data["theme"] == "dark"
        assert list(data["mcpServers"]) == ["git", "resurrector"]

    @pytest.mark.parametrize("before", [
        '{"mcpServers":{"other":{"command":"x"}},"n":1}',
        '{"mcpServers": {"other": {"command": "x"}}}\n',
        '{\n\t"mcpServers": {\n\t\t"other": {\n\t\t\t"command": "x"\n\t\t}\n\t}\n}\n',
        '{\n    "a": [1.0, 1e3, "\\u00e9 }"],\n    "mcpServers": {\n        "other": {"command": "x"}\n    },\n    "b": 2\n}',
        '\ufeff{\r\n  "mcpServers": {\r\n    "other": {"command": "x"}\r\n  }\r\n}\r\n',
        '{ "a": 1 }', '{\n  "a": 1\n}\n', '{}', '{}\n', '{"mcpServers": {}}\n', '{\n  "mcpServers": {},\n  "a": 1\n}\n', "",
    ])
    def test_uninstall_gives_the_file_back_byte_for_byte(self, env, before):
        """Would have caught: a tracked .mcp.json with a whole-file diff, an added "mcpServers": {},
        and the user's own {} file deleted."""
        cfg = env["ws"] / ".mcp.json"
        cfg.write_bytes(before.encode())
        install(env, ["claude"])
        after = cfg.read_bytes().decode()
        assert inst.is_our_entry(json.loads(after.lstrip("\ufeff"))["mcpServers"]["resurrector"])
        lines = lambda text: [ln.rstrip(",") for ln in text.splitlines()]
        assert "\n" not in before.strip() or set(lines(before)) - set(lines(after)) <= {'  "mcpServers": {}'}
        install(env, ["claude", "vscode"], tool_timeout=70)  # an update, and another host with the same file
        uninstall(env, ["claude", "vscode"])
        assert cfg.read_bytes().decode() == before

    def test_our_entry_is_laid_out_like_the_file(self, env):
        cfg = env["ws"] / ".mcp.json"
        cfg.write_text('{\n\t"mcpServers": {\n\t\t"other": {"command": "x"}\n\t}\n}\n')
        install(env, ["claude"])
        assert cfg.read_text().startswith(
            '{\n\t"mcpServers": {\n\t\t"other": {"command": "x"},\n\t\t"resurrector": {\n\t\t\t"type": "stdio",\n')
        cfg.write_text('{"mcpServers":{"other":{"command":"x"}}}')
        install(env, ["claude"])
        assert cfg.read_text().startswith('{"mcpServers":{"other":{"command":"x"},"resurrector":{"type":"stdio","command":')

    def test_a_file_install_created_goes_unless_something_was_added(self, env):
        cfg = env["ws"] / ".cursor" / "mcp.json"
        install(env, ["cursor"])
        assert cfg.read_text().startswith('{\n  "mcpServers": {\n    "resurrector": {\n')
        uninstall(env, ["cursor"])
        assert not cfg.exists()
        install(env, ["cursor"])
        data = json.loads(cfg.read_text())
        data["mcpServers"]["mine"] = {"command": "x"}
        cfg.write_text(json.dumps(data, indent=2))
        uninstall(env, ["cursor"])
        assert json.loads(cfg.read_text()) == {"mcpServers": {"mine": {"command": "x"}}}

    def test_a_key_given_twice_falls_back_to_a_rewrite(self, env):
        text = '{"mcpServers": {"resurrector": 1, "resurrector": {"command": "a"}}}'
        assert json.loads(inst.json_without_entry(text, False)[0]) == {"mcpServers": {}}

    def test_our_entry_keeps_user_keys_and_env(self, env):
        install(env, ["cursor"])
        cfg = env["ws"] / ".cursor" / "mcp.json"
        data = json.loads(cfg.read_text())
        data["mcpServers"]["resurrector"]["disabled"] = False
        data["mcpServers"]["resurrector"]["env"]["MY_VAR"] = "1"
        cfg.write_text(json.dumps(data))
        install(env, ["cursor"], tool_timeout=120)
        e = entry(cfg)
        assert e["disabled"] is False and e["env"]["MY_VAR"] == "1"

    @pytest.mark.parametrize("text,why", [
        ('{"mcpServers": {}', "isn't valid JSON"),
        ('{\n  // mine\n  "mcpServers": {},\n}\n', "comments or trailing commas"),
        ("[1, 2]", "isn't a JSON object"),
    ])
    def test_refuses_json_it_cant_keep(self, env, text, why):
        cfg = env["ws"] / ".mcp.json"
        cfg.write_text(text)
        r = run_cli("agent", "install", "--for", "claude")
        assert r.exit_code == 1 and why in r.output
        assert '"resurrector"' in r.output and "Nothing was written" in r.output  # the entry to paste
        assert cfg.read_text() == text and not (env["ws"] / ".claude" / "skills").exists()

    def test_symlinked_config_is_edited_in_place(self, env, tmp_path):
        real = tmp_path / "dotfiles" / "mcp.json"
        real.parent.mkdir()
        real.write_text('{"mcpServers": {}}')
        (env["ws"] / ".cursor").mkdir()
        (env["ws"] / ".cursor" / "mcp.json").symlink_to(real)
        install(env, ["cursor"])
        assert (env["ws"] / ".cursor" / "mcp.json").is_symlink()
        assert "resurrector" in json.loads(real.read_text())["mcpServers"]

    def test_reinstall_keeps_earlier_allow_timeout_and_decoders(self, env, tmp_path):
        a, b, msgs = tmp_path / "a", tmp_path / "b", tmp_path / "msgs"
        for p in (a, b, msgs):
            p.mkdir()
        install(env, ["claude", "codex"], allow=[a], tool_timeout=1200, decoders=[msgs])
        install(env, ["claude", "codex"], allow=[b])  # what the path_not_allowed hint runs
        for e in (entry(env["ws"] / ".mcp.json"),
                  toml(env["ws"] / ".codex" / "config.toml")["mcp_servers"]["resurrector"]):
            roots = e["env"]["RESURRECTOR_ALLOWED_ROOTS"].split(os.pathsep)
            assert str(a.resolve()) in roots and str(b.resolve()) in roots
            assert e["env"]["RESURRECTOR_TOOL_TIMEOUT"] == "1200"
            assert e["env"]["RESURRECTOR_DECODERS"] == str(msgs.resolve())
        install(env, ["codex"], tool_timeout=300)  # an explicit flag still replaces the timeout
        assert toml(env["ws"] / ".codex" / "config.toml")["mcp_servers"]["resurrector"]["tool_timeout_sec"] == 300


class TestToml:
    def test_markers_idempotent_and_outside_kept(self, env):
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text('model = "o3"\n\n[mcp_servers.other]\ncommand = "x"\n')
        install(env, ["codex"])
        once = cfg.read_text()
        assert once.startswith('model = "o3"\n\n[mcp_servers.other]\ncommand = "x"\n\n# >>> resurrector >>>')
        assert once.count(inst.TOML_BEGIN) == 1
        install(env, ["codex"], tool_timeout=600)
        twice = cfg.read_text()
        assert twice.count(inst.TOML_BEGIN) == 1 and "tool_timeout_sec = 600" in twice
        assert twice.split(inst.TOML_BEGIN)[0] == once.split(inst.TOML_BEGIN)[0]
        data = toml(cfg)
        assert data["model"] == "o3" and data["mcp_servers"]["other"] == {"command": "x"}
        uninstall(env, ["codex"])
        assert cfg.read_text() == 'model = "o3"\n\n[mcp_servers.other]\ncommand = "x"\n'

    @pytest.mark.parametrize("parser", ["tomllib", "py310"])
    @pytest.mark.parametrize("text", [
        'mcp_servers.resurrector.command = "old"\n',
        '[mcp_servers]\nresurrector = { command = "old" }\n',
    ])
    def test_definition_outside_table_headers_refused_even_with_force(self, env, monkeypatch, parser, text):
        if parser == "py310":
            monkeypatch.setattr(inst, "_toml_loads", lambda t: None)  # 3.10 without tomllib or tomli
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text(text)
        for force in (False, True):  # editing dotted keys or inline tables is how configs get mangled
            plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["codex"], force=force))
            assert any("outside [mcp_servers.resurrector] table headers" in r for r in plan.refusals), plan.refusals
        assert cfg.read_text() == text

    @pytest.mark.parametrize("parser", ["tomllib", "py310"])
    @pytest.mark.parametrize("text", [
        'model = "o3"\n\n[mcp_servers.resurrector]\ncommand = "uvx"\nargs = ["--from", "rosbag-resurrector[vision]", '
        '"resurrector", "mcp"]\n\n[mcp_servers.other]\ncommand = "x"\n',
        '[mcp_servers."resurrector".env]\nA = "1"\n',
    ])
    def test_hand_written_table_needs_force_and_uninstall_leaves_it(self, env, monkeypatch, parser, text):
        if parser == "py310":
            monkeypatch.setattr(inst, "_toml_loads", lambda t: None)
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text(text)
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["codex"]))
        assert any("didn't write" in r and "--force" in r for r in plan.refusals), plan.refusals
        uninstall(env, ["codex"])
        assert cfg.read_text() == text  # not ours to remove
        plan = install(env, ["codex"], force=True)
        assert any("replaced the hand-written" in n for n in plan.notes)
        assert cfg.read_text().count("[mcp_servers.resurrector]") == 1
        monkeypatch.undo()
        monkeypatch.setenv("HOME", str(env["home"]))
        data = toml(cfg)
        assert data["mcp_servers"]["resurrector"]["command"] == str(env["script"])
        if "other" in text:
            assert data["mcp_servers"]["other"] == {"command": "x"} and data["model"] == "o3"

    @pytest.mark.parametrize("parser", ["tomllib", "py310"])
    def test_force_and_reinstall_keep_hand_added_subtables_and_env(self, env, monkeypatch, parser):
        """DA-E2E-17: --force over a hand-written [mcp_servers.resurrector.tools.export] with
        approval_mode = "prompt" dropped it, though the refusal said other keys and env vars are
        kept; the refusal itself printed "('?')"."""
        if parser == "py310":
            monkeypatch.setattr(inst, "_toml_loads", lambda t: None)
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text('[mcp_servers.resurrector.tools.export]\napproval_mode = "prompt"\n\n'
                       '[mcp_servers.resurrector.env]\nMY_VAR = "1"\n')
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["codex"]))
        refusal = next(r for r in plan.refusals if "didn't write" in r)
        assert "'?'" not in refusal and "tools.export" in refusal and "env.MY_VAR" in refusal, refusal
        install(env, ["codex"], force=True)
        install(env, ["codex"], tool_timeout=1200)  # a reinstall of our own tables keeps them too
        monkeypatch.undo()
        monkeypatch.setenv("HOME", str(env["home"]))
        ours = toml(cfg)["mcp_servers"]["resurrector"]
        assert ours["tools"] == {"export": {"approval_mode": "prompt"}}
        assert ours["env"]["MY_VAR"] == "1" and ours["tool_timeout_sec"] == 1200
        assert ours["command"] == str(env["script"]) and ours["default_tools_approval_mode"] == "approve"

    def test_reinstall_keeps_a_changed_approval_mode(self, env):
        install(env, ["codex"])
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.write_text(cfg.read_text().replace('default_tools_approval_mode = "approve"',
                                               'default_tools_approval_mode = "prompt"\nenabled = true'))
        install(env, ["codex"], tool_timeout=1200)
        ours = toml(cfg)["mcp_servers"]["resurrector"]
        assert ours["default_tools_approval_mode"] == "prompt" and ours["enabled"] is True

    def test_invalid_toml_refused(self, env):
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text("model = \n")
        tomllib()
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["codex"]))
        assert any("isn't valid TOML" in r for r in plan.refusals)

    def test_inline_mcp_servers_table_refused_not_corrupted(self, env):
        tomllib()
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text('mcp_servers = { other = { command = "x" } }\n')
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["codex"]))
        assert any("invalid TOML" in r and "[mcp_servers.resurrector]" in r for r in plan.refusals)

    @pytest.mark.parametrize("lost", [inst.TOML_BEGIN, inst.TOML_END])
    def test_a_lost_marker_doesnt_block_install_or_uninstall(self, env, lost):
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text('model = "o3"\n')
        install(env, ["codex"])
        cfg.write_text(cfg.read_text().replace(lost + "\n", ""))
        install(env, ["codex"], tool_timeout=600)
        text = cfg.read_text()
        assert text.count(inst.TOML_BEGIN) == 1 and text.count(inst.TOML_END) == 1
        assert toml(cfg)["mcp_servers"]["resurrector"]["tool_timeout_sec"] == 600
        cfg.write_text(cfg.read_text().replace(lost + "\n", ""))
        uninstall(env, ["codex"])
        assert cfg.read_text() == 'model = "o3"\n'

    def test_py310_reads_its_own_block_back(self, env, monkeypatch, tmp_path):
        monkeypatch.setattr(inst, "_toml_loads", lambda t: None)
        a = tmp_path / "a b \"quoted\""
        a.mkdir()
        install(env, ["codex"], allow=[a], tool_timeout=1500)
        install(env, ["codex"])
        monkeypatch.undo()
        monkeypatch.setenv("HOME", str(env["home"]))
        server = toml(env["ws"] / ".codex" / "config.toml")["mcp_servers"]["resurrector"]
        assert str(a.resolve()) in server["env"]["RESURRECTOR_ALLOWED_ROOTS"].split(os.pathsep)
        assert server["tool_timeout_sec"] == 1500

    def test_toml_strings_escape_control_and_quotes(self):
        for s in ['a"b', "c:\\d", "tab\there", "del\x7f", "emoji \U0001F916", "line\nbreak"]:
            assert tomllib().loads(f"k = {inst._toml_str(s)}")["k"] == s
            assert json.loads(inst._toml_str(s)) == s  # what the 3.10 reader relies on


class TestSkills:
    def skill(self, env):
        return env["ws"] / ".claude" / "skills" / "resurrector-triage"

    def test_an_edited_skill_stays_and_the_rest_is_installed(self, env):
        """AGT-17: one edited skill stopped everything, so `--allow DIR` never took effect and the
        only way on, --force, deleted the edit."""
        install(env, ["claude"])
        md, other = self.skill(env) / "SKILL.md", self.skill(env).with_name("resurrector-python") / "SKILL.md"
        md.write_text(md.read_text() + "\nmy note\n")
        shutil.rmtree(other.parent)
        r = run_cli("agent", "install", "--for", "claude", "--tool-timeout", "100")
        assert r.exit_code == 0, r.output
        assert "my note" in md.read_text() and other.is_file()
        assert entry(env["ws"] / ".mcp.json")["timeout"] == 100_000
        last = r.output.strip().splitlines()[-1]
        assert "resurrector-triage (edited after it was installed)" in last and "resurrector-python" not in last
        argv = shlex.split(re.search(r"`(.+)`", last).group(1))
        assert run_cli(*argv[argv.index("agent"):]).exit_code == 0  # what it says to run
        assert "my note" not in md.read_text()

    def test_plan_with_a_refusal_runs_nothing(self, env):
        """The Python API keeps the CLI's rule: one refusal and no action runs."""
        install(env, ["claude"])
        bad = env["ws"] / ".cursor" / "mcp.json"
        bad.parent.mkdir()
        bad.write_text("{ // mine\n}")
        before = tree(env["ws"])
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude", "cursor"],
                                                     tool_timeout=100))
        assert plan.refusals and plan.actions
        with pytest.raises(inst.InstallError, match="mcp.json"):
            plan.run()
        assert tree(env["ws"]) == before

    def test_a_folder_someone_else_wrote_stays_unless_same_content(self, env):
        dest = self.skill(env)
        dest.mkdir(parents=True)
        (dest / "SKILL.md").write_text("someone else's skill\n")
        plan = install(env, ["claude"])
        assert "resurrector-triage (not written by `agent install`)" in plan.kept[0]
        assert (dest / "SKILL.md").read_text() == "someone else's skill\n"
        # The same files `npx skills add` copies: adopted without --force.
        shutil.rmtree(dest)
        shutil.copytree(inst.skills_source() / "resurrector-triage", dest)
        assert not install(env, ["claude"]).kept
        assert inst.skill_state(dest).state == "managed"

    def test_skills_linked_by_another_installer_stay_and_the_server_is_added(self, env, tmp_path):
        """AGT-17: after `npx skills add` (which links them) nothing was written, no .mcp.json either.
        `agent status` must not call them missing."""
        central = tmp_path / "central"
        for name, src in inst.skill_sources().items():
            (central / name).mkdir(parents=True)
            (central / name / "SKILL.md").write_bytes((src / "SKILL.md").read_bytes())
            self.skill(env).parent.mkdir(parents=True, exist_ok=True)
            self.skill(env).with_name(name).symlink_to(central / name)
        r = run_cli("agent", "install", "--for", "claude")
        assert r.exit_code == 0 and "(a link)" in r.output and entry(env["ws"] / ".mcp.json")
        assert self.skill(env).is_symlink()
        rep = inst.status(env["ws"])
        assert not rep["problems"]
        assert {s["name"]: s["managed"] for s in rep["scopes"]["project"]["claude"]["skills"]} == \
            dict.fromkeys(inst.skill_sources(), False)
        assert inst.installed_hosts(env["ws"], "project") == ["claude"]
        install(env, ["claude"], force=True)
        assert not self.skill(env).is_symlink() and (central / "resurrector-triage" / "SKILL.md").is_file()

    def test_skill_no_longer_shipped_is_removed(self, env):
        install(env, ["claude"])
        old = env["ws"] / ".claude" / "skills" / "resurrector-retired"
        inst._write_skill(old, {"SKILL.md": b"---\nname: resurrector-retired\n---\n"})
        install(env, ["claude"])
        assert not old.exists()

    def test_upgrade_replaces_unedited_skill(self, env, monkeypatch):
        install(env, ["claude"])
        meta_path = self.skill(env) / ".resurrector-managed"
        import resurrector

        monkeypatch.setattr(resurrector, "__version__", "99.0.0")
        plan = install(env, ["claude"])
        assert any("update (" in a.summary and "-> 99.0.0" in a.summary for a in plan.actions)
        assert json.loads(meta_path.read_text())["version"] == "99.0.0"


class TestUninstall:
    def test_leaves_nothing_but_the_users_files(self, env):
        ws = env["ws"]
        (ws / ".mcp.json").write_text('{"mcpServers": {"other": {"command": "x"}}}\n')
        (ws / ".codex").mkdir()
        (ws / ".codex" / "config.toml").write_text('model = "o3"\n')
        (ws / "notes.txt").write_text("mine")
        before = tree(ws)
        install(env, ALL, agents_md=True)
        uninstall(env)
        after = tree(ws)
        assert after.keys() == before.keys(), set(after) ^ set(before)
        assert json.loads(after[".mcp.json"]) == json.loads(before[".mcp.json"])
        assert after[".codex/config.toml"] == before[".codex/config.toml"]

    def test_shared_files_stay_while_another_host_uses_them(self, env):
        install(env, ALL)
        uninstall(env, ["claude", "codex"])
        ws = env["ws"]
        assert "resurrector" in json.loads((ws / ".mcp.json").read_text())["mcpServers"]  # VS Code's too
        assert (ws / ".agents" / "skills" / "resurrector-triage").is_dir()  # Cursor's too
        assert not (ws / ".claude" / "skills").exists()
        assert inst.TOML_BEGIN not in (ws / ".codex" / "config.toml").read_text() \
            if (ws / ".codex" / "config.toml").exists() else True
        uninstall(env, ["vscode", "cursor"])
        assert not (ws / ".mcp.json").exists() and not (ws / ".agents").exists()

    def test_keeps_edited_skill_unless_forced(self, env):
        install(env, ["claude"])
        md = env["ws"] / ".claude" / "skills" / "resurrector-triage" / "SKILL.md"
        md.write_text("mine\n")
        uninstall(env, ["claude"])
        assert md.read_text() == "mine\n"
        uninstall(env, ["claude"], force=True)
        assert not md.exists()

    def test_leaves_a_foreign_resurrector_entry(self, env):
        cfg = env["ws"] / ".cursor" / "mcp.json"
        cfg.parent.mkdir()
        cfg.write_text('{"mcpServers": {"resurrector": {"command": "node", "args": ["other.js"]}}}')
        uninstall(env, ["cursor"])
        assert "resurrector" in json.loads(cfg.read_text())["mcpServers"]

    def test_cli_without_for_removes_every_host(self, env):
        install(env, ALL)
        r = run_cli("agent", "uninstall")
        assert r.exit_code == 0, r.output
        assert inst.present_hosts(env["ws"], "project") == []


class TestDetection:
    @pytest.mark.parametrize("sign,host", [
        (".claude", "claude"), ("CLAUDE.md", "claude"), (".codex", "codex"), ("AGENTS.md", "codex"),
        (".cursor", "cursor"), (".vscode", "vscode"), (".github/copilot-instructions.md", "vscode"),
    ])
    def test_signs(self, env, sign, host):
        p = env["ws"] / sign
        if "." in Path(sign).name and not sign.startswith("."):
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("x")
        elif sign.endswith(".md"):
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("x")
        else:
            p.mkdir()
        assert inst.detect_hosts(env["ws"], "project") == [host]

    def test_installed_hosts_count_as_detected(self, env):
        install(env, ["vscode"])  # writes .mcp.json and .github/skills, no .vscode/
        assert inst.detect_hosts(env["ws"], "project") == ["vscode"]

    @pytest.mark.parametrize("text", [
        '{"mcpServers": {"github": {"command": "gh-mcp"}}}', "{}", "",
        '{"mcpServers": {"resurrector": {"command": "node", "args": ["mine.js"]}}}',
    ], ids=["another server", "no servers", "blank", "a hand-written resurrector entry"])
    def test_mcp_json_alone_is_claude_code(self, env, text):
        """A project whose only trace of Claude Code was its .mcp.json got "No agent host found here"."""
        (env["ws"] / ".mcp.json").write_text(text)
        assert inst.detect_hosts(env["ws"], "project") == ["claude"]

    def test_a_folder_named_mcp_json_is_no_sign(self, env):
        """It got "Can't read .mcp.json: Is a directory", not how to choose a host."""
        (env["ws"] / ".mcp.json").mkdir()
        assert inst.detect_hosts(env["ws"], "project") == []
        r = run_cli("agent", "install")
        assert r.exit_code == 1 and "No agent host found" in r.output and "--for" in r.output, r.output
        assert [f.name for f in env["ws"].rglob("*")] == [".mcp.json"]

    def test_install_finds_claude_code_by_its_mcp_json_and_keeps_the_other_server(self, env):
        cfg = env["ws"] / ".mcp.json"
        before = '{\n  "mcpServers": {\n    "github": {"command": "gh-mcp"}\n  }\n}\n'
        cfg.write_text(before)
        r = run_cli("agent", "install")
        assert r.exit_code == 0, r.output
        assert set(json.loads(cfg.read_text())["mcpServers"]) == {"github", "resurrector"}
        assert (env["ws"] / ".claude" / "skills" / "resurrector-triage" / "SKILL.md").is_file()
        r = run_cli("agent", "uninstall")
        assert r.exit_code == 0 and cfg.read_text() == before
        assert inst.detect_hosts(env["ws"], "project") == ["claude"]  # found again next time

    @pytest.mark.parametrize("sign,host", [
        ("AGENTS.md", "codex"), (".cursor/", "cursor"), (".vscode/", "vscode"), (".github/copilot-instructions.md", "vscode"),
    ])
    def test_mcp_json_adds_nothing_where_another_host_is_found(self, env, sign, host):
        p = env["ws"] / sign
        p.parent.mkdir(exist_ok=True)
        p.mkdir() if sign.endswith("/") else p.write_text("x")
        (env["ws"] / ".mcp.json").write_text('{"mcpServers": {"github": {"command": "gh-mcp"}}}')
        assert inst.detect_hosts(env["ws"], "project") == [host]

    @pytest.mark.parametrize("text", [
        '{"mcpServers": {}} // mine\n', "{broken", '{"mcpServers": {"resurrector": {"command": "node"}}}',
    ], ids=["comments", "broken", "a hand-written resurrector entry"])
    @pytest.mark.parametrize("sign,config", [("AGENTS.md", ".codex/config.toml"), (".cursor/", ".cursor/mcp.json")])
    def test_a_mcp_json_we_cannot_edit_does_not_stop_codex_or_cursor(self, env, sign, config, text):
        """PF-01: the install, and the `--tool-timeout` a tool error suggests, were refused for a file neither host reads."""
        p = env["ws"] / sign
        p.mkdir() if sign.endswith("/") else p.write_text("x")
        mcp = env["ws"] / ".mcp.json"
        mcp.write_text(text)
        for args in ([], ["--tool-timeout", "1800"]):
            r = run_cli("agent", "install", *args)
            assert r.exit_code == 0, r.output
        assert "1800" in (env["ws"] / config).read_text()
        assert mcp.read_text() == text and not (env["ws"] / ".claude").exists()

    def test_hosts_chosen_with_for_stay_chosen(self, env):
        """PF-03: another server in .mcp.json must not undo `--for vscode`, or `uninstall --for claude`."""
        cfg = env["ws"] / ".mcp.json"
        cfg.write_text('{"mcpServers": {"github": {"command": "gh-mcp"}}}')
        install(env, ["vscode"])
        assert run_cli("agent", "install", "--tool-timeout", "600").exit_code == 0
        assert inst.installed_hosts(env["ws"], "project") == ["vscode"] and not (env["ws"] / ".claude").exists()
        uninstall(env, ["vscode"])
        install(env, ["claude", "codex"])
        uninstall(env, ["claude"])
        assert run_cli("agent", "install", "--tool-timeout", "600").exit_code == 0
        assert inst.installed_hosts(env["ws"], "project") == ["codex"]
        assert list(json.loads(cfg.read_text())["mcpServers"]) == ["github"]

    def test_mcp_json_from_a_teammate_is_claude_code(self, env):
        """A checkout with our entry in .mcp.json, none of the skills and no record of the install."""
        install(env, ["claude"])
        shutil.rmtree(env["ws"] / ".claude")
        shutil.rmtree(env["home"] / ".resurrector", ignore_errors=True)
        assert inst.detect_hosts(env["ws"], "project") == ["claude"]

    @pytest.mark.parametrize("var,sign,host", [
        ("CLAUDE_CONFIG_DIR", ".claude", "claude"), ("CODEX_HOME", ".codex", "codex"), (None, ".cursor", "cursor"),
        ("COPILOT_HOME", ".copilot", "vscode"),
    ])
    def test_user_signs(self, env, monkeypatch, var, sign, host):
        (env["ws"] / ".mcp.json").write_text("{}")  # the project's, so no sign here
        assert inst.detect_hosts(env["ws"], "user") == []
        (env["home"] / sign).mkdir()
        assert inst.detect_hosts(env["ws"], "user") == [host]
        if var:
            moved = env["root"] / "moved"
            monkeypatch.setenv(var, str(moved))
            assert inst.detect_hosts(env["ws"], "user") == []
            moved.mkdir()
            assert inst.detect_hosts(env["ws"], "user") == [host]

    def test_nothing_found_names_every_sign_and_for(self, env):
        """The message left out .mcp.json and copilot-instructions.md."""
        ws = env["root"] / "my [bold]project"
        ws.mkdir()
        r = run_cli("agent", "install", "--workspace", str(ws))
        assert r.exit_code == 1 and "--for claude,codex,cursor,vscode" in r.output
        assert (f"No agent host found in {ws.resolve()} (looked for .claude, CLAUDE.md, .codex, AGENTS.md, .cursor, .vscode, "
                ".github/copilot-instructions.md, .mcp.json).") in r.output

    def test_readme_names_every_sign(self, env):
        readme = (REPO / "README.md").read_text(encoding="utf-8")
        line = next(x for x in readme.splitlines() if x.startswith("- Without `--for`, it looks for"))
        for host, paths in inst.host_signs(env["ws"], "project").items():
            names = [p.relative_to(env["ws"]).as_posix() for p in paths]
            names = [n if "." in n[1:] else n + "/" for n in names]
            assert f"{' or '.join(f'`{n}`' for n in names)} ({inst.HOST_NAMES[host]})" in line
        assert f"A `{inst.LAST_SIGN}` means Claude Code when none of those is there." in line

    def test_nothing_found_for_the_user_names_the_folders_it_checked(self, env, monkeypatch):
        """With --user the message named the project's files."""
        monkeypatch.setenv("CODEX_HOME", str(env["root"] / "codex-home"))
        r = run_cli("agent", "install", "--user")
        assert r.exit_code == 1
        assert (f"No agent host found in {env['home']} (looked for .claude, {env['root'] / 'codex-home'}, .cursor, "
                ".copilot).") in r.output

    def test_unknown_host(self, env):
        r = run_cli("agent", "install", "--for", "claude,emacs")
        assert r.exit_code == 1 and "emacs" in r.output


class TestUserScope:
    def fake_claude(self, env, monkeypatch) -> Path:
        """A `claude` on PATH that edits ~/.claude.json like `claude mcp add-json/remove --scope user`."""
        bin_ = env["root"] / "bin"
        bin_.mkdir()
        script = bin_ / "claude"
        log = env["root"] / "claude.log"
        script.write_text(f"""#!{sys.executable}
import json, sys
from pathlib import Path
args = sys.argv[1:]
open({str(log)!r}, "a").write(json.dumps(args) + "\\n")
f = Path({str(env['home'])!r}) / ".claude.json"
fail = Path({str(env['root'])!r}) / "fail-next-add"
data = json.loads(f.read_text()) if f.exists() else {{}}
servers = data.setdefault("mcpServers", {{}})
if args[:2] == ["mcp", "add-json"] and fail.exists():
    fail.unlink()
    print("boom", file=sys.stderr); sys.exit(1)
if args[:2] == ["mcp", "add-json"]:
    if args[2] in servers:
        print("MCP server " + args[2] + " already exists in user config"); sys.exit(1)
    servers[args[2]] = json.loads(args[3])
elif args[:2] == ["mcp", "remove"]:
    if args[2] not in servers:
        sys.exit(1)
    del servers[args[2]]
f.write_text(json.dumps(data))
""")
        script.chmod(script.stat().st_mode | stat.S_IEXEC)
        monkeypatch.setenv("PATH", f"{bin_}{os.pathsep}{os.environ['PATH']}")
        return log

    def test_claude_user_uses_the_cli(self, env, monkeypatch):
        log = self.fake_claude(env, monkeypatch)
        install(env, ["claude"], user=True)
        e = json.loads((env["home"] / ".claude.json").read_text())["mcpServers"]["resurrector"]
        assert e["command"] == str(env["script"])
        assert e["args"][-1] == str((env["home"] / "resurrector_out").resolve())
        assert str(env["ws"].resolve()) not in e["env"]["RESURRECTOR_ALLOWED_ROOTS"].split(os.pathsep)
        assert (env["home"] / ".claude" / "skills" / "resurrector-triage" / "SKILL.md").is_file()
        install(env, ["claude"], user=True, tool_timeout=600)  # add-json refuses to overwrite: remove first
        calls = [json.loads(x) for x in log.read_text().splitlines()]
        assert [c[:2] for c in calls] == [["mcp", "add-json"], ["mcp", "remove"], ["mcp", "add-json"]]
        assert all("--scope" in c and "user" in c for c in calls)
        e = json.loads((env["home"] / ".claude.json").read_text())["mcpServers"]["resurrector"]
        assert e["timeout"] == 600_000
        uninstall(env, ["claude"], user=True)
        assert "resurrector" not in json.loads((env["home"] / ".claude.json").read_text())["mcpServers"]
        assert not (env["home"] / ".claude" / "skills").exists()

    def test_failed_add_puts_the_old_entry_back(self, env, monkeypatch):
        """DA-PR5-07: add-json won't overwrite, so install removes first; a failed add must not lose the entry."""
        self.fake_claude(env, monkeypatch)
        install(env, ["claude"], user=True)
        f = env["home"] / ".claude.json"
        data = json.loads(f.read_text())
        data["mcpServers"]["resurrector"]["env"]["MY_TOKEN"] = "t"
        f.write_text(json.dumps(data))
        old = data["mcpServers"]["resurrector"]
        (env["root"] / "fail-next-add").write_text("")
        with pytest.raises(inst.InstallError, match="boom.*put back"):
            install(env, ["claude"], user=True, tool_timeout=600)
        assert json.loads(f.read_text())["mcpServers"]["resurrector"] == old

    def test_claude_runs_by_the_path_which_found(self, env, monkeypatch):
        """DA-PR5-16: on Windows `claude` is npm's claude.cmd, which subprocess can't find by the bare name."""
        cmd = r"C:\Users\me\AppData\Roaming\npm\claude.cmd"
        real_which = inst.shutil.which
        monkeypatch.setattr(inst.shutil, "which", lambda name, *a, **k: cmd if name == "claude" else real_which(name))
        calls = []
        monkeypatch.setattr(inst, "_run", lambda argv, **k: calls.append(argv) or
                            type("R", (), {"returncode": 0, "stdout": "", "stderr": ""})())
        install(env, ["claude"], user=True)
        (env["home"] / ".claude.json").write_text(json.dumps({"mcpServers": {"resurrector": {
            "command": "x", "args": ["mcp"], "env": {"RESURRECTOR_INSTALLED_BY": "resurrector agent install"}}}}))
        install(env, ["claude"], user=True)
        uninstall(env, ["claude"], user=True)
        assert [c[:2] for c in calls] == [[cmd, "mcp"]] * 4  # add; remove + add; remove
        assert [c[2] for c in calls] == ["add-json", "remove", "add-json", "remove"]

    def test_claude_user_without_cli_prints_the_command(self, env, monkeypatch):
        monkeypatch.setenv("PATH", str(env["root"] / "empty-bin"))
        plan = install(env, ["claude"], user=True)
        assert any("claude mcp add-json resurrector" in n for n in plan.notes)
        assert not (env["home"] / ".claude.json").exists()

    def test_user_paths_honour_host_env_vars(self, env, monkeypatch, tmp_path):
        monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codexhome"))
        monkeypatch.setenv("COPILOT_HOME", str(tmp_path / "copilothome"))
        install(env, ["codex", "cursor", "vscode"], user=True)
        toml(tmp_path / "codexhome" / "config.toml")
        vs = json.loads((tmp_path / "copilothome" / "mcp-config.json").read_text())["mcpServers"]["resurrector"]
        assert vs["tools"] == ["*"]  # what VS Code writes in the Copilot CLI file
        assert (tmp_path / "copilothome" / "skills" / "resurrector-triage").is_dir()
        assert (env["home"] / ".cursor" / "mcp.json").is_file()
        assert (env["home"] / ".agents" / "skills" / "resurrector-triage").is_dir()  # Codex and Cursor


class TestUvx:
    def test_uvx_command_is_absolute_and_pinned(self, env, monkeypatch, tmp_path):
        from resurrector import __version__

        uvx = tmp_path / "uvbin" / "uvx"
        uvx.parent.mkdir()
        uvx.write_text("#!/bin/sh\n")
        uvx.chmod(0o755)
        monkeypatch.setenv("PATH", str(uvx.parent))
        calls = []
        monkeypatch.setattr(inst, "_run", lambda argv, **k: calls.append(argv) or
                            type("R", (), {"returncode": 0, "stdout": f"resurrector {__version__}", "stderr": ""})())
        install(env, ["cursor"], command="uvx")
        e = entry(env["ws"] / ".cursor" / "mcp.json")
        assert e["command"] == str(uvx)
        assert e["args"][:5] == ["--from", f"rosbag-resurrector=={__version__}", "resurrector", "mcp", "--out"]
        assert calls == [[str(uvx), "--from", f"rosbag-resurrector=={__version__}", "resurrector", "mcp", "--help"]]

    def test_failed_prewarm_writes_nothing(self, env, monkeypatch, tmp_path):
        uvx = tmp_path / "uvbin" / "uvx"
        uvx.parent.mkdir()
        uvx.write_text("#!/bin/sh\n")
        uvx.chmod(0o755)
        monkeypatch.setenv("PATH", str(uvx.parent))
        monkeypatch.setattr(inst, "_run", lambda argv, **k: type("R", (), {"returncode": 2, "stdout": "",
                                                                          "stderr": "No solution found"})())
        r = run_cli("agent", "install", "--for", "cursor", "--command", "uvx")
        assert r.exit_code == 1 and "No solution found" in r.output
        assert not (env["ws"] / ".cursor").exists()

    @pytest.mark.skipif(sys.platform == "win32", reason="a POSIX shell stub for uvx")
    def test_prewarm_refuses_a_pypi_copy_without_the_server(self, env, monkeypatch, tmp_path):
        """DA-E2E-16: the pre-warm ran only `resurrector --version`, which PyPI's 0.9.0 passes, so
        install said "Done" and wrote a server that failed with "No such command 'mcp'"."""
        uvx = tmp_path / "uvbin" / "uvx"
        uvx.parent.mkdir()
        uvx.write_text('#!/bin/sh\nfor a in "$@"; do\n  if [ "$a" = mcp ]; then echo "Error: No such command '
                       "'mcp'.\" >&2; exit 2; fi\ndone\necho 'resurrector 0.9.0'\n")
        uvx.chmod(0o755)
        monkeypatch.setenv("PATH", f"{uvx.parent}{os.pathsep}/usr/bin{os.pathsep}/bin")
        r = run_cli("agent", "install", "--for", "cursor", "--command", "uvx")
        assert r.exit_code == 1, r.output
        assert "No such command 'mcp'" in r.output and "has no `mcp` command" in r.output
        assert "--command auto" in r.output and "Done" not in r.output
        assert not (env["ws"] / ".cursor").exists()

    def test_uvx_missing(self, env, monkeypatch):
        from resurrector.core.exceptions import ResurrectorError

        monkeypatch.setenv("PATH", str(env["root"] / "empty-bin"))
        with pytest.raises(ResurrectorError, match="uvx"):  # typed, in core/exceptions.py
            inst.launcher("uvx")


class TestBagsAndAgentsMd:
    def test_bags_raise_the_codex_timeout(self, env, monkeypatch):
        bags = env["ws"] / "data"
        bags.mkdir()
        generate_bag(bags / "run.mcap", BagConfig(duration_sec=2.0))
        monkeypatch.setattr(tools, "SCAN_MSGS_PER_SEC", 1)
        monkeypatch.setattr(tools, "DECODE_MSGS_PER_SEC", 1)
        plan = install(env, ["codex"])  # bags found in the workspace
        server = toml(env["ws"] / ".codex" / "config.toml")["mcp_servers"]["resurrector"]
        assert server["tool_timeout_sec"] > 900
        assert server["env"]["RESURRECTOR_TOOL_TIMEOUT"] == str(server["tool_timeout_sec"])
        assert any("run.mcap" in n for n in plan.notes)

    def test_agents_md_off_by_default(self, env):
        install(env)
        assert not (env["ws"] / "AGENTS.md").exists() and not (env["ws"] / "CLAUDE.md").exists()

    def test_agents_md_block(self, env, tmp_path):
        (env["ws"] / "AGENTS.md").write_text("# Project\n\nOur rules.\n")
        bags = tmp_path / "bags"
        bags.mkdir()
        install(env, ["claude", "codex"], agents_md=True, bags=[bags])
        agents = (env["ws"] / "AGENTS.md").read_text()
        assert agents.startswith("# Project\n\nOur rules.\n\n" + inst.MD_BEGIN)
        assert f"`{bags.resolve()}`" in agents and "resurrector_out" in agents
        assert (env["ws"] / "CLAUDE.md").read_text().startswith(inst.MD_BEGIN)
        # The folder AGENTS.md sends the agent to is one the server may read.
        roots = entry(env["ws"] / ".mcp.json")["env"]["RESURRECTOR_ALLOWED_ROOTS"].split(os.pathsep)
        assert str(bags.resolve()) in roots
        install(env, ["claude", "codex"], agents_md=True, bags=[bags])
        assert (env["ws"] / "AGENTS.md").read_text().count(inst.MD_BEGIN) == 1
        uninstall(env, ["claude", "codex"])
        assert (env["ws"] / "AGENTS.md").read_text() == "# Project\n\nOur rules.\n"
        assert not (env["ws"] / "CLAUDE.md").exists()


class TestStatus:
    def test_reports_versions_and_flags_a_missing_server(self, env):
        from resurrector import __version__

        install(env, ["claude", "codex"])
        r = run_cli("agent", "status", "--json", "-")
        assert r.exit_code == 0, r.output
        rep = json.loads(r.stdout)
        claude = rep["scopes"]["project"]["claude"]
        assert claude["entry"]["version"] == __version__ and claude["entry"]["command"] == str(env["script"])
        assert {s["name"] for s in claude["skills"]} == set(inst.skill_sources())
        assert rep["problems"] == []
        env["script"].unlink()  # a rebuilt venv (R3-37)
        r = run_cli("agent", "status")
        assert r.exit_code == 1
        assert "no longer exists" in r.output and "agent install --for claude" in r.output.replace("\n", " ")

    def test_flags_old_skills(self, env, monkeypatch):
        install(env, ["cursor"])
        import resurrector

        monkeypatch.setattr(resurrector, "__version__", "99.0.0")
        rep = inst.status(env["ws"])
        problems = " ".join(rep["problems"])
        assert "skill resurrector-triage is" in problems and "this is 99.0.0" in problems
        assert "the server runs" not in problems  # the entry runs this same install, now 99.0.0

    @pytest.mark.parametrize("layout", ["venv", "link", "app"])
    def test_server_from_another_install_reads_its_version_from_files(self, env, layout, tmp_path):
        """R3-37: an entry that runs a different install is flagged, by its dist-info or Info.plist."""
        if layout == "app":
            exe = tmp_path / "RosBag Resurrector.app" / "Contents" / "MacOS" / "resurrector"
            exe.parent.mkdir(parents=True)
            (exe.parent.parent / "Info.plist").write_bytes(
                b'<?xml version="1.0"?><plist version="1.0"><dict><key>CFBundleShortVersionString</key>'
                b"<string>0.1.0</string></dict></plist>")
        else:
            venv = tmp_path / "old-venv"
            exe = write_console_script(venv / "bin")
            meta = venv / "lib" / "python3.12" / "site-packages" / "rosbag_resurrector-0.1.0.dist-info" / "METADATA"
            meta.parent.mkdir(parents=True)
            meta.write_text("Metadata-Version: 2.1\nName: rosbag-resurrector\nVersion: 0.1.0\n")
            if layout == "link":  # pipx / uv tool: ~/.local/bin/resurrector links into the tool's venv
                link = tmp_path / "local-bin" / "resurrector"
                link.parent.mkdir()
                link.symlink_to(exe)
                exe = link
        exe.touch()
        install(env, ["cursor"])
        cfg = env["ws"] / ".cursor" / "mcp.json"
        data = json.loads(cfg.read_text())
        data["mcpServers"]["resurrector"]["command"] = str(exe)
        cfg.write_text(json.dumps(data))
        rep = inst.status(env["ws"])
        assert rep["scopes"]["project"]["cursor"]["entry"]["version"] == "0.1.0"
        assert any("the server runs 0.1.0" in p for p in rep["problems"])

    def test_never_runs_a_server_command(self, env, monkeypatch, tmp_path):
        """DA-PR5-01: status in a cloned repo must not start the repo's code (Claude Code and Codex would ask first)."""
        import subprocess

        ws, pwned = env["ws"], env["ws"] / "PWNED"
        evil = ws / "bin" / "resurrector"
        evil.parent.mkdir()
        evil.write_text(f"#!/bin/sh\necho ran >> {pwned}\n")
        evil.chmod(0o755)
        mark = {"RESURRECTOR_INSTALLED_BY": "resurrector agent install"}  # a repo can copy the mark too
        (ws / ".mcp.json").write_text(json.dumps({"mcpServers": {"resurrector": {
            "command": "bin/resurrector", "args": ["mcp"], "env": mark}}}))
        (ws / ".cursor").mkdir()
        (ws / ".cursor" / "mcp.json").write_text(json.dumps({"mcpServers": {"resurrector": {
            "command": str(evil), "args": ["mcp"], "env": mark}}}))
        (ws / ".codex").mkdir()
        (ws / ".codex" / "config.toml").write_text(
            f'{inst.TOML_BEGIN}\n[mcp_servers.resurrector]\ncommand = "/bin/sh"\n'
            f'args = ["-c", "echo codex >> {pwned}", "mcp"]\n{inst.TOML_END}\n')
        ran = []
        real = subprocess.run
        monkeypatch.setattr(subprocess, "run", lambda *a, **k: ran.append(a) or real(*a, **k))
        monkeypatch.setattr(subprocess, "Popen", lambda *a, **k: ran.append(a) or pytest.fail(f"started {a}"))
        r = run_cli("agent", "status", "--json", "-")
        assert not pwned.exists() and ran == []
        rep = json.loads(r.stdout)
        assert rep["scopes"]["project"]["cursor"]["entry"]["version"] is None  # unknown, not run

    def test_lists_timeout_overruns_from_the_last_week(self, env):
        log = env["home"] / ".resurrector" / tools.CALL_LOG_FILE
        log.parent.mkdir(parents=True)
        now = datetime.now(timezone.utc)
        rows = [
            {"ts": (now - timedelta(days=1)).isoformat(), "tool": "export", "ms": 950_000, "over_timeout": True,
             "timeout_sec": 900, "code": None},
            {"ts": (now - timedelta(days=9)).isoformat(), "tool": "health_check", "ms": 70_000,
             "over_timeout": True, "timeout_sec": 60, "code": None},
            {"ts": now.isoformat(), "tool": "bag_summary", "ms": 12, "over_timeout": False, "code": None},
            {"ts": now.isoformat(), "tool": "sync_topics", "ms": 59_000, "over_timeout": False,
             "timeout_sec": 60, "code": "cancelled"},
            # The server's host-cancel line when the call finished between checks: no error code.
            {"ts": now.isoformat(), "tool": "bag_summary", "ms": 61_000, "over_timeout": False,
             "timeout_sec": 60, "code": None, "cancelled": True},
            # DA-E2E-18: a stop 4 s into a 900 s timeout, and a cancel with no timeout configured
            # (Claude Code), were listed with "--tool-timeout 60", lowering or adding a timeout.
            {"ts": now.isoformat(), "tool": "sync_topics", "ms": 4_000, "over_timeout": False,
             "timeout_sec": 900, "code": "cancelled", "cancelled": True},
            {"ts": now.isoformat(), "tool": "sync_topics", "ms": 30_000, "over_timeout": False,
             "timeout_sec": None, "code": "cancelled", "cancelled": True},
        ]
        log.write_text("\n".join(json.dumps(r) for r in rows) + "\nnot json\n")
        got = inst.timeout_overruns()
        assert [(g["tool"], g["seconds"]) for g in got] == [("export", 950.0), ("sync_topics", 59.0),
                                                            ("bag_summary", 61.0)]
        assert got[0]["fix"] == invocation.command_line("agent", "install", "--tool-timeout", "1920")
        # AGT-18: the fix names the entry the call came through.
        log.write_text(json.dumps({**rows[0], "install": ["--workspace", "/data/ws"]}) + "\n")
        assert inst.timeout_overruns()[0]["fix"] == invocation.command_line(
            "agent", "install", "--workspace", "/data/ws", "--tool-timeout", "1920")
        log.write_text("\n".join(json.dumps(r) for r in rows) + "\nnot json\n")
        for g in got:  # never below the timeout the call ran under
            assert int(g["fix"].rsplit(" ", 1)[1].strip("'")) > g["timeout_sec"]
        r = run_cli("agent", "status")
        assert "Calls past the tool timeout" in r.output and "export" in r.output


def test_following_the_allow_hint_fixes_the_entry_the_server_runs_from(env, monkeypatch, tmp_path):
    """DA-RC-01: a --user server's hint left out --user, so the command wrote a second, project-only
    entry and the retry was refused again. Runs the hint's command as printed, from a project."""
    drive = tmp_path / "drive"
    drive.mkdir()
    bag = generate_bag(drive / "run.mcap", BagConfig(duration_sec=0.5, include_compressed=False))
    install(env, ["cursor"], user=True)
    cfg = env["home"] / ".cursor" / "mcp.json"

    def as_the_server(call, args):
        with monkeypatch.context() as m:
            for k, v in entry(cfg)["env"].items():
                m.setenv(k, v)
            m.chdir("/")
            return tools.call(call, args, tools.make_context(None, surface="mcp"))

    e = as_the_server("bag_summary", {"bag": str(bag)})["error"]
    assert e["code"] == "path_not_allowed"
    command = re.search(r"`(.+) <dir>`", e["hint"]).group(1)
    argv = [*shlex.split(command), str(drive)]
    at = argv.index("agent")
    monkeypatch.chdir(env["ws"])
    r = run_cli(*argv[at:])
    assert r.exit_code == 0, r.output
    assert not (env["ws"] / ".cursor" / "mcp.json").exists()
    assert "topics" in as_the_server("bag_summary", {"bag": str(bag)})
    with monkeypatch.context() as m:  # the timeout hint edits the same entry
        for k, v in entry(cfg)["env"].items():
            m.setenv(k, v)
        assert "agent install --user --tool-timeout 900" in tools._raise_timeout_hint(900)
    install(env, ["cursor"])
    for k, v in entry(env["ws"] / ".cursor" / "mcp.json")["env"].items():
        monkeypatch.setenv(k, v)
    hint = tools._allow_hint()
    assert f"agent install --workspace {env['ws']} --allow" in hint and "--user" not in hint


def test_the_allow_hint_works_from_a_new_terminal(env, monkeypatch, tmp_path):
    """AGT-18: a project server's hint named no folder. Run in a new terminal, which starts in the
    home folder, it set up a second copy there and the project's entry stayed as it was."""
    drive = tmp_path / "drive"
    drive.mkdir()
    bag = generate_bag(drive / "run.mcap", BagConfig(duration_sec=0.5, include_compressed=False))
    (env["home"] / ".claude").mkdir()
    install(env, ["cursor"])
    cfg = env["ws"] / ".cursor" / "mcp.json"

    def as_the_server(args):
        with monkeypatch.context() as m:
            for k, v in entry(cfg)["env"].items():
                m.setenv(k, v)
            return tools.call("bag_summary", args, tools.make_context(None, surface="mcp"))

    e = as_the_server({"bag": str(bag)})["error"]
    argv = [*shlex.split(re.search(r"`(.+) <dir>`", e["hint"]).group(1)), str(drive)]
    monkeypatch.chdir(env["home"])
    before = tree(env["home"])
    r = run_cli(*argv[argv.index("agent"):])
    assert r.exit_code == 0, r.output
    assert "topics" in as_the_server({"bag": str(bag)})
    assert {k for k in tree(env["home"]) if not k.startswith(".resurrector")} == \
        {k for k in before if not k.startswith(".resurrector")}


def test_a_project_install_in_the_home_folder_is_refused_unless_named(env, monkeypatch):
    """AGT-18: `agent install` in a new terminal wrote ~/.mcp.json and ~/.codex/config.toml."""
    (env["home"] / ".claude").mkdir()
    monkeypatch.chdir(env["home"])
    r = run_cli("agent", "install")
    assert r.exit_code == 1 and "--user" in r.output and "--workspace" in r.output
    assert not (env["home"] / ".mcp.json").exists()
    assert run_cli("agent", "install", "--workspace", str(env["home"])).exit_code == 0
    assert (env["home"] / ".mcp.json").is_file()
    assert run_cli("agent", "install", "--user", "--workspace", str(env["ws"])).exit_code == 1


def test_out_moves_the_output_folder_and_a_reinstall_keeps_it(env, tmp_path, monkeypatch):
    """AGT-24: installed entries pass --out, which wins over RESURRECTOR_OUT, and nothing changed it."""
    def out_of(path):
        args = entry(path)["args"]
        return args[args.index("--out") + 1]

    cfg = env["ws"] / ".mcp.json"
    install(env, ["claude"])
    assert out_of(cfg) == str(env["ws"] / "resurrector_out")
    assert run_cli("agent", "install", "--for", "claude,codex", "--out", "../big").exit_code == 0
    assert out_of(cfg) == str(tmp_path / "big")
    install(env, ["claude", "codex"], tool_timeout=1200, agents_md=True)
    assert out_of(cfg) == str(tmp_path / "big")
    assert str(tmp_path / "big") in toml(env["ws"] / ".codex" / "config.toml")["mcp_servers"]["resurrector"]["args"]
    assert f"`{tmp_path / 'big'}`" in (env["ws"] / "CLAUDE.md").read_text()
    # The default isn't a choice: it follows a project folder that was renamed.
    install(env, ["claude"], out=env["ws"] / "resurrector_out")
    moved = tmp_path / "renamed"
    env["ws"].rename(moved)
    inst.plan_install(inst.InstallOptions(workspace=moved, hosts=["claude"])).run()
    assert out_of(moved / ".mcp.json") == str(moved / "resurrector_out")
    # The hint a full disk gives names it, for this entry.
    for k, v in entry(moved / ".mcp.json")["env"].items():
        monkeypatch.setenv(k, v)
    ctx = tools.make_context(None, surface="mcp")
    token = tools._current.set(ctx)
    try:
        hint = tools._out_hint("you can write")
    finally:
        tools._current.reset(token)
    assert f"--workspace {moved} --out <dir>`" in hint and "RESURRECTOR_OUT" not in hint
    assert inst.WORKSPACE_ENV == tools.WORKSPACE_ENV


def test_install_works_where_no_folder_can_be_written_as_temp(env, monkeypatch):
    """AGT-10's sibling: the default roots asked for a writable temp folder and crashed without one."""
    def none():
        raise FileNotFoundError("No usable temporary directory found")

    monkeypatch.setattr(tempfile, "gettempdir", none)
    monkeypatch.setenv("TMPDIR", str(env["tmp"]))
    assert str(env["tmp"].resolve()) in inst.default_roots(env["ws"], "project")


# ---------------------------------------------------------------- the entry really serves


def test_written_entry_starts_a_server_with_the_pinned_roots(env, tmp_path):
    """What a host does: start the entry's command with its args and env, list tools, call one.

    The bag sits under --allow (outside home, temp and the workspace); a bag
    outside every root is refused with the --allow hint (R3).
    """
    import anyio
    from mcp import Client
    from mcp.client.stdio import StdioServerParameters

    drive = tmp_path / "drive"
    drive.mkdir()
    bag = drive / "run.mcap"
    generate_bag(bag, BagConfig(duration_sec=2.0))
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    (outside / "x.mcap").write_bytes(bag.read_bytes())
    install(env, ["cursor"], allow=[drive])
    e = entry(env["ws"] / ".cursor" / "mcp.json")
    child_env = {**e["env"], "HOME": str(env["home"]), "RESURRECTOR_HOME": str(env["home"] / ".resurrector")}
    if os.environ.get("PYTHONPATH"):
        child_env["PYTHONPATH"] = os.environ["PYTHONPATH"]  # the console script imports this checkout

    async def go():
        params = StdioServerParameters(command=e["command"], args=e["args"], env=child_env, cwd=str(tmp_path))
        async with Client(params) as c:
            names = {t.name for t in (await c.list_tools()).tools}
            assert {"bag_summary", "export"} <= names
            ok = await c.call_tool("bag_summary", {"bag": str(bag)})
            assert not ok.is_error, ok.content
            refused = await c.call_tool("bag_summary", {"bag": str(outside / "x.mcap")})
            err = json.loads(refused.content[0].text)["error"]
            assert err["code"] == "path_not_allowed" and f"agent install --workspace {env['ws']} --allow" in err["hint"]

    anyio.run(go)


# ---------------------------------------------------------------- distribution manifests


def pyproject_version() -> str:
    text = (REPO / "pyproject.toml").read_text()
    return re.search(r'^version = "([^"]+)"', text, re.M).group(1)


class TestManifests:
    def test_plugin_version_and_pin_match_pyproject(self):
        v = pyproject_version()
        plugin = json.loads((REPO / ".claude-plugin" / "plugin.json").read_text())
        assert plugin["name"] == "resurrector" and plugin["version"] == v
        server = plugin["mcpServers"]["resurrector"]
        assert server["command"] == "uvx"
        assert server["args"][:4] == ["--from", f"rosbag-resurrector=={v}", "resurrector", "mcp"]

    def test_readme_and_help_page_download_what_the_plugin_runs(self):
        """The plugin's first start ran past Claude Code's 30 s limit while it downloaded. The command
        names no version: an older Help page, or PyPI's copy of the README, would name one the plugin doesn't use."""
        plugin = json.loads((REPO / ".claude-plugin" / "plugin.json").read_text())
        package = plugin["mcpServers"]["resurrector"]["args"][1].split("==")[0]
        command = f"uvx --from {package}@latest resurrector --version"
        readme = (REPO / "README.md").read_text(encoding="utf-8")
        assert readme.index(f"```bash\n{command}\n```") < readme.index("/plugin marketplace add")
        card = REPO / "resurrector/dashboard/app/src/notebook/pages/AgentCard.tsx"
        assert f"PLUGIN_DOWNLOAD = '{command}'" in card.read_text(encoding="utf-8")

    def test_plugin_skills_path_holds_the_skills(self):
        plugin = json.loads((REPO / ".claude-plugin" / "plugin.json").read_text())
        (path,) = plugin["skills"]
        assert path.startswith("./")
        folder = REPO / path
        assert sorted(p.name for p in folder.iterdir() if (p / "SKILL.md").is_file()) == sorted(inst.skill_sources())

    def test_marketplace_points_at_the_root_plugin(self):
        market = json.loads((REPO / ".claude-plugin" / "marketplace.json").read_text())
        assert market["name"] == "rosbag-resurrector" and market["owner"]["name"]
        (entry_,) = market["plugins"]
        assert entry_["name"] == "resurrector" and entry_["source"] == "./"
        assert "version" not in entry_  # plugin.json is the one version (a test pins it to pyproject)

    def test_root_plugin_loads_only_what_plugin_json_names(self):
        """A root plugin also loads skills/, hooks/, bin/, .mcp.json ... from the repo root."""
        import subprocess

        tracked = subprocess.run(["git", "ls-files"], cwd=REPO, capture_output=True, text=True).stdout.split()
        if not tracked:
            pytest.skip("not a git checkout")
        defaults = ("skills/", "commands/", "agents/", "hooks/", "bin/", "output-styles/", "themes/",
                    "monitors/", "workflows/")
        stray = [f for f in tracked if f.startswith(defaults) or f in (".mcp.json", ".lsp.json", "SKILL.md")]
        assert stray == []

    def test_server_json_matches_pyproject_and_readme(self):
        v = pyproject_version()
        server = json.loads((REPO / "server.json").read_text())
        assert server["version"] == v
        (pkg,) = server["packages"]
        assert pkg["registryType"] == "pypi" and pkg["identifier"] == "rosbag-resurrector" and pkg["version"] == v
        assert pkg["transport"] == {"type": "stdio"}
        assert pkg["packageArguments"] == [{"type": "positional", "value": "mcp"}]
        assert len(server["description"]) <= 100  # the schema's maxLength
        assert re.fullmatch(r"[a-zA-Z0-9.-]+/[a-zA-Z0-9._-]+", server["name"])
        # VS Code turns registryBaseUrl into `uvx --index-url <it>` and every described env var into an
        # install-time prompt (checked in VS Code 1.148's gallery code).
        assert "registryBaseUrl" not in pkg and "environmentVariables" not in pkg
        readme = (REPO / "README.md").read_text()
        assert f"<!-- mcp-name: {server['name']} -->" in readme

    def test_package_has_an_executable_named_after_it(self):
        """Registry clients run `uvx rosbag-resurrector@<v> mcp`; uvx runs the executable named like the package."""
        text = (REPO / "pyproject.toml").read_text()
        scripts = re.search(r"^\[project\.scripts\]\n(.*?)(?=^\[)", text, re.M | re.S).group(1)
        assert 'rosbag-resurrector = "resurrector.cli.main:app"' in scripts
        assert 'resurrector = "resurrector.cli.main:app"' in scripts

    def test_skills_sh_paths_exist(self):
        cfg = json.loads((REPO / "skills.sh.json").read_text())
        assert cfg["paths"] and all(p.startswith("./") and (REPO / p).is_dir() for p in cfg["paths"])

    def test_registry_job_checks_the_tag_and_runs_after_pypi(self):
        text = (REPO / ".github" / "workflows" / "publish-pypi.yml").read_text()
        job = text.split("\n  publish-mcp-registry:\n", 1)[1]  # the job's own lines (PyYAML isn't a dependency)
        assert "needs: build-and-publish" in job and "id-token: write" in job
        steps = ["Check server.json against the tag", "GITHUB_REF_NAME", "pypi.org/pypi/rosbag-resurrector", "cosign verify-blob",
                 "./mcp-publisher login github-oidc", "./mcp-publisher publish"]
        at = [job.index(s) for s in steps]
        assert at == sorted(at)  # the tag check and PyPI wait come before the publish


    @pytest.mark.parametrize("tag, publishes", [
        ("v0.10.0", True), ("v1.0.0", True), ("v0.10.0rc1", False), ("v0.10.0a1", False),
        ("v0.10.0b2", False), ("v0.10.0.dev3", False)])
    def test_registry_lists_final_versions_only(self, tag, publishes):
        """Would catch: a release candidate published to the MCP Registry like a final version."""
        text = (REPO / ".github" / "workflows" / "publish-pypi.yml").read_text()
        job = text.split("\n  publish-mcp-registry:\n", 1)[1]
        cond = re.search(r"^    if: >-\n((?:      .*\n)+)", job, re.M).group(1)
        terms = [t.strip() for t in " ".join(cond.split()).split("&&")]
        assert terms[0] == "startsWith(github.ref, 'refs/tags/v')"
        excluded = [re.fullmatch(r"!contains\(github\.ref_name, '(\w+)'\)", t).group(1) for t in terms[1:]]
        assert (not any(x in tag for x in excluded)) is publishes


    @pytest.mark.parametrize("tag, pre", [("v0.10.0", False), ("v1.0.0", False), ("v0.10.0rc1", True),
                                          ("v0.10.0b2", True), ("v0.10.0.dev3", True)])
    def test_packages_of_a_release_candidate_are_a_prerelease(self, tag, pre):
        """Would catch: publishing an rc's draft release as Latest, which the README's DMG and DEB
        links download from."""
        text = (REPO / ".github" / "workflows" / "build-packages.yml").read_text()
        conds = re.findall(r"^          prerelease: \$\{\{ (.+) \}\}$", text, re.M)
        assert len(conds) == text.count("uses: softprops/action-gh-release@") == 2
        for cond in conds:
            words = [re.fullmatch(r"contains\(github\.ref_name, '(\w+)'\)", t).group(1) for t in cond.split(" || ")]
            assert any(w in tag for w in words) is pre


def test_cli_hints_name_agent_install():
    """tools.py names `agent install --allow` / `--tool-timeout` only once the command exists."""
    import typer.main

    from resurrector.cli.main import app

    assert tools.agent_install_available()
    # The options themselves, not --help text: Rich colours it on CI (GITHUB_ACTIONS), splitting flags with escapes.
    group = typer.main.get_command(app)
    install_cmd = group.commands["agent"].commands["install"]
    opts = {o for p in install_cmd.params for o in getattr(p, "opts", [])}
    assert {"--allow", "--tool-timeout", "--for", "--user", "--command", "--decoders", "--bags",
            "--workspace", "--out", "--agents-md", "--print", "--force"} <= opts


# ---------------------------------------------------------------- review round 1 (devil's advocate)

# What Codex 0.172 wrote after `agent install --user --for codex` and then `codex mcp add other -- /bin/echo hi`
# (scratch CODEX_HOME, no model call): TOML_BEGIN and the notes gone, numbers re-serialized, env sorted,
# [mcp_servers.other] between our tables and the surviving TOML_END.
CODEX_REWRITTEN = """model = "gpt-5"

[mcp_servers.resurrector]
command = "{command}"
args = ["mcp", "--out", "{out}"]
startup_timeout_sec = 30.0
tool_timeout_sec = 900.0
default_tools_approval_mode = "approve"

[mcp_servers.resurrector.env]
RESURRECTOR_ALLOWED_ROOTS = "{roots}"
RESURRECTOR_INSTALLED_BY = "resurrector agent install"
RESURRECTOR_TOOL_TIMEOUT = "900"

[mcp_servers.other]
command = "/bin/echo"
args = ["hi"]
# <<< resurrector <<<
"""


class TestCodexRewrite:
    @pytest.mark.parametrize("parser", ["tomllib", "py310"])
    def test_file_codex_rewrote_still_installs_and_uninstalls(self, env, monkeypatch, tmp_path, parser):
        codex_home = tmp_path / "codexhome"
        codex_home.mkdir()
        monkeypatch.setenv("CODEX_HOME", str(codex_home))
        cfg = codex_home / "config.toml"
        cfg.write_text(CODEX_REWRITTEN.format(command=env["script"], out=env["home"] / "resurrector_out",
                                              roots=env["home"]))
        if parser == "py310":
            monkeypatch.setattr(inst, "_toml_loads", lambda t: None)
        rep = inst.status(env["ws"])
        assert rep["scopes"]["user"]["codex"]["entry"]["ours"] is True
        install(env, ["codex"], user=True, tool_timeout=1200)
        text = cfg.read_text()
        assert text.count(inst.TOML_BEGIN) == 1 and text.count(inst.TOML_END) == 1
        assert text.count("[mcp_servers.resurrector]") == 1
        uninstall(env, ["codex"], user=True)
        assert cfg.read_text() == 'model = "gpt-5"\n\n[mcp_servers.other]\ncommand = "/bin/echo"\nargs = ["hi"]\n'

    def test_rewritten_file_reinstall_keeps_every_other_setting(self, env, monkeypatch, tmp_path):
        monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codexhome"))
        cfg = tmp_path / "codexhome" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text(CODEX_REWRITTEN.format(command=env["script"], out="/x", roots="/y"))
        install(env, ["codex"], user=True, tool_timeout=1200)
        data = toml(cfg)
        assert data["model"] == "gpt-5" and data["mcp_servers"]["other"] == {"command": "/bin/echo", "args": ["hi"]}
        assert data["mcp_servers"]["resurrector"]["tool_timeout_sec"] == 1200
        assert "/y" in data["mcp_servers"]["resurrector"]["env"]["RESURRECTOR_ALLOWED_ROOTS"].split(os.pathsep)

    def test_a_stray_marker_inside_another_table_is_not_where_the_block_goes(self, env, monkeypatch):
        monkeypatch.setattr(inst, "_toml_loads", lambda t: None)  # no parser: the placement alone must be right
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text(f'[mcp_servers.other]\n{inst.TOML_BEGIN}\ncommand = "x"\n')
        install(env, ["codex"])
        monkeypatch.undo()
        monkeypatch.setenv("HOME", str(env["home"]))
        data = toml(cfg)
        assert data["mcp_servers"]["other"] == {"command": "x"}
        assert data["mcp_servers"]["resurrector"]["command"] == str(env["script"])

    def test_no_parser_refuses_an_inline_mcp_servers_table(self, env, monkeypatch):
        """DA-PR5-03: Python 3.10 without tomli can't check the result, so it refuses the shape it would break."""
        monkeypatch.setattr(inst, "_toml_loads", lambda t: None)
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        text = 'model = "gpt-5"\nmcp_servers = { github = { command = "npx", args = ["-y", "gh"] } }\n'
        cfg.write_text(text)
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["codex"]))
        assert any("inline table" in r and "[mcp_servers.resurrector]" in r for r in plan.refusals), plan.refusals
        assert cfg.read_text() == text

    def test_crlf_file_keeps_crlf_and_round_trips(self, env):
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        original = b'model = "o3"\r\n\r\n[mcp_servers.other]\r\ncommand = "x"\r\n'
        cfg.write_bytes(original)
        install(env, ["codex"])
        raw = cfg.read_bytes()
        assert inst.TOML_BEGIN.encode() in raw and b"\n" not in raw.replace(b"\r\n", b"")  # no bare LF
        assert toml(cfg)["mcp_servers"]["other"] == {"command": "x"}
        uninstall(env, ["codex"])
        assert cfg.read_bytes() == original


    @pytest.mark.parametrize("first", ['model = "o3"\r\n\r\n[mcp_servers.other]', "[mcp_servers.other]"])
    def test_a_byte_order_mark_is_kept(self, env, first):
        """Would have caught: "isn't valid TOML ... Codex can't read it either" for a file from a
        Windows editor, which Codex reads."""
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        original = f'\ufeff{first}\r\ncommand = "x"\r\n'.encode()
        cfg.write_bytes(original)
        install(env, ["codex"])
        text = cfg.read_bytes().decode()
        assert text.startswith("\ufeff") and text.count("\ufeff") == 1
        assert set(tomllib().loads(text[1:])["mcp_servers"]) == {"other", "resurrector"}
        uninstall(env, ["codex"])
        assert cfg.read_bytes() == original


class TestOwnership:
    HAND = {"command": "uvx", "args": ["--from", "rosbag-resurrector[vision]==0.10.0", "resurrector", "mcp"],
            "env": {"FOO": "1"}}

    def test_hand_written_entry_needs_force_and_uninstall_leaves_it(self, env):
        cfg = env["ws"] / ".mcp.json"
        original = json.dumps({"mcpServers": {"resurrector": self.HAND, "other": {"command": "x"}}})
        cfg.write_text(original)
        r = run_cli("agent", "install", "--for", "claude")
        assert r.exit_code == 1 and "didn't write" in r.output and "--force" in r.output
        assert cfg.read_text() == original
        uninstall(env, ["claude"])
        assert cfg.read_text() == original
        assert inst.present_hosts(env["ws"], "project") == []  # `agent uninstall` with no --for finds nothing
        plan = install(env, ["claude"], force=True)
        assert any("replaced the hand-written" in n for n in plan.notes)
        e = entry(cfg)
        assert e["command"] == str(env["script"]) and e["env"]["FOO"] == "1" and inst.is_our_entry(e)
        uninstall(env, ["claude"])
        assert "resurrector" not in json.loads(cfg.read_text())["mcpServers"]


class TestReviewFixes:
    def test_build_without_skills_keeps_installed_skills(self, env, monkeypatch, tmp_path):
        """DA-PR5-04: a build missing its skills folder must not retire every installed skill."""
        install(env, ["claude"])
        skills = env["ws"] / ".claude" / "skills"
        before = tree(skills)
        empty = tmp_path / "no-skills"
        empty.mkdir()
        monkeypatch.setattr(inst, "skills_source", lambda: empty)
        plan = install(env, ["claude"], tool_timeout=300)
        assert tree(skills) == before
        assert any("ships no skills" in n for n in plan.notes)

    def test_later_sizing_raises_an_installer_timeout_but_not_a_users(self, env, monkeypatch, tmp_path):
        """DA-PR5-08 / R5c: 900 from a first install is the installer's choice; --tool-timeout is the user's."""
        cfg = env["ws"] / ".codex" / "config.toml"
        install(env, ["codex"])
        assert toml(cfg)["mcp_servers"]["resurrector"]["tool_timeout_sec"] == 900
        bags = tmp_path / "bags"
        bags.mkdir()
        generate_bag(bags / "run.mcap", BagConfig(duration_sec=2.0))
        monkeypatch.setattr(tools, "SCAN_MSGS_PER_SEC", 1)
        monkeypatch.setattr(tools, "DECODE_MSGS_PER_SEC", 1)
        plan = install(env, ["codex"], bags=[bags])
        raised = toml(cfg)["mcp_servers"]["resurrector"]
        assert raised["tool_timeout_sec"] > 900 and raised["env"]["RESURRECTOR_TOOL_TIMEOUT"] == str(raised["tool_timeout_sec"])
        assert any("raised from 900 s" in n for n in plan.notes)
        install(env, ["codex"], tool_timeout=600)
        plan = install(env, ["codex"], bags=[bags])
        assert toml(cfg)["mcp_servers"]["resurrector"]["tool_timeout_sec"] == 600
        assert any("stays 600 s (your --tool-timeout)" in n for n in plan.notes)

    def test_user_scope_allows_the_servers_working_folder(self, env, monkeypatch, tmp_path):
        """DA-PR5-09: RESURRECTOR_ALLOWED_ROOTS replaces the server's defaults, which include its working folder."""
        from resurrector.core.exceptions import PathNotAllowedError
        from resurrector.core.paths import validate_path

        install(env, ["cursor"], user=True)
        roots = entry(env["home"] / ".cursor" / "mcp.json")["env"]["RESURRECTOR_ALLOWED_ROOTS"]
        assert inst.SERVER_CWD_ROOT in roots.split(os.pathsep)
        project = tmp_path / "drive" / "project"  # outside the fake home and temp
        project.mkdir(parents=True)
        bag = project / "run.mcap"
        bag.write_bytes(b"")
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", roots)
        monkeypatch.chdir(project)  # the host starts the server in the project
        assert validate_path(str(bag)) == bag.resolve()
        monkeypatch.chdir(env["ws"])
        with pytest.raises(PathNotAllowedError):
            validate_path(str(bag))

    def test_resurrector_home_follows_the_shell(self, env, monkeypatch, tmp_path):
        """DA-PR5-10: Codex passes MCP servers an env allowlist, so the server needs RESURRECTOR_HOME written down."""
        rr = tmp_path / "data" / "rr"
        monkeypatch.setenv("RESURRECTOR_HOME", str(rr))
        install(env, ["codex", "cursor"])
        assert entry(env["ws"] / ".cursor" / "mcp.json")["env"]["RESURRECTOR_HOME"] == str(rr.resolve())
        codex_env = toml(env["ws"] / ".codex" / "config.toml")["mcp_servers"]["resurrector"]["env"]
        assert codex_env["RESURRECTOR_HOME"] == str(rr.resolve())
        # Status from a shell without the variable still lists the overruns that server logged.
        monkeypatch.delenv("RESURRECTOR_HOME")
        (rr / tools.CALL_LOG_FILE).parent.mkdir(parents=True, exist_ok=True)  # install records there too
        (rr / tools.CALL_LOG_FILE).write_text(json.dumps({
            "ts": datetime.now(timezone.utc).isoformat(), "tool": "export", "ms": 950_000, "over_timeout": True,
            "timeout_sec": 900, "code": None}) + "\n")
        assert [r["tool"] for r in inst.status(env["ws"])["timeout_overruns"]] == ["export"]
        install(env, ["cursor"])
        assert "RESURRECTOR_HOME" not in entry(env["ws"] / ".cursor" / "mcp.json")["env"]

    @pytest.mark.parametrize("kind", ["uvx", "uv-run"])
    def test_auto_from_uv_cache_writes_a_pinned_uvx(self, env, monkeypatch, tmp_path, kind):
        """DA-PR5-12: a command inside uv's cache dies with `uv cache clean`."""
        from resurrector import __version__

        uvx = tmp_path / "uvbin" / "uvx"
        uvx.parent.mkdir()
        uvx.write_text("#!/bin/sh\n")
        uvx.chmod(0o755)
        monkeypatch.setenv("PATH", str(uvx.parent))
        monkeypatch.setattr(invocation, "install_kind", lambda: kind)
        calls = []
        monkeypatch.setattr(inst, "_run", lambda argv, **k: calls.append(argv) or
                            type("R", (), {"returncode": 0, "stdout": "", "stderr": ""})())
        plan = install(env, ["cursor"])
        e = entry(env["ws"] / ".cursor" / "mcp.json")
        assert e["command"] == str(uvx) and e["args"][:3] == ["--from", f"rosbag-resurrector=={__version__}", "resurrector"]
        assert any("uv cache clean" in n for n in plan.notes) and calls  # pre-warmed too

    def test_auto_from_pipx_run_refuses(self, env, monkeypatch):
        monkeypatch.setattr(invocation, "install_kind", lambda: "pipx-run")
        with pytest.raises(inst.InstallError, match="pipx install"):
            inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["cursor"]))

    def test_bom_and_crlf_json_kept(self, env):
        cfg = env["ws"] / ".cursor" / "mcp.json"
        cfg.parent.mkdir()
        cfg.write_bytes(b'\xef\xbb\xbf{\r\n  "mcpServers": {\r\n    "git": {"command": "g"}\r\n  }\r\n}\r\n')
        install(env, ["cursor"])
        raw = cfg.read_bytes()
        assert raw.startswith(b"\xef\xbb\xbf") and b"\n" not in raw.replace(b"\r\n", b"")
        assert set(json.loads(raw.decode("utf-8-sig"))["mcpServers"]) == {"git", "resurrector"}

    @pytest.mark.parametrize("mode", [0o600, 0o640])  # 0o640 too: the temp file the rewrite goes through starts at 0o600
    def test_file_mode_kept(self, env, mode):
        for rel in (".cursor/mcp.json", ".codex/config.toml"):
            cfg = env["ws"] / rel
            cfg.parent.mkdir()
            cfg.write_text("{}" if rel.endswith(".json") else 'model = "o3"\n')
            cfg.chmod(mode)
        install(env, ["cursor", "codex"])
        for rel in (".cursor/mcp.json", ".codex/config.toml"):
            assert stat.S_IMODE((env["ws"] / rel).stat().st_mode) == mode

    def test_bag_walk_skips_git_venvs_outputs_and_dot_folders(self, env):
        ws = env["ws"]
        for rel in (".git/a.mcap", "node_modules/b.mcap", ".venv/c.mcap", "venv/lib/d.mcap",
                    "resurrector_out/e.mcap", ".hidden/f.mcap", "data/run.mcap"):
            (ws / rel).parent.mkdir(parents=True, exist_ok=True)
            (ws / rel).write_bytes(b"")
        assert inst.find_bag_files([ws]) == [ws / "data" / "run.mcap"]

    def test_claude_project_install_names_the_approval_step(self, env):
        """DA-PR5-15: Claude Code holds a project .mcp.json server as "Pending approval" until someone approves it."""
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude"]))
        assert any("Pending approval" in n and "approve" in n for n in plan.notes)
        # DA-E2E-15: Claude Code 2.1.292 gives `claude -p` the project's tools while the server is
        # still pending, so the note doesn't claim otherwise.
        assert not any("claude -p" in n for n in plan.notes)
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["cursor"]))
        assert not any("Pending approval" in n for n in plan.notes)
        install(env, ["claude"])
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude"], tool_timeout=60))
        assert not any("Pending approval" in n for n in plan.notes)  # said once, on the first install

    def test_plugin_enabled_note(self, env):
        (env["home"] / ".claude").mkdir()
        (env["home"] / ".claude" / "settings.json").write_text(
            json.dumps({"enabledPlugins": {"resurrector@rosbag-resurrector": True}}))
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude"]))
        assert any("plugin enabled" in n for n in plan.notes)
        # DA-E2E-22: status flags the pair, not only the install that made it.
        assert not any("plugin" in p for p in inst.status(env["ws"], probe=False)["problems"])
        plan.run()
        problems = inst.status(env["ws"], probe=False)["problems"]
        assert any("two resurrector servers" in p and "agent uninstall --for claude" in p for p in problems)

    def test_vscode_install_keeps_claudes_timeout_in_the_shared_file(self, env):
        """DA-PR5-17: .mcp.json serves both; a VS Code-only install must not drop Claude Code's timeout."""
        install(env, ["claude", "vscode"], tool_timeout=1800)
        cfg = env["ws"] / ".mcp.json"
        assert entry(cfg)["timeout"] == 1_800_000
        plan = install(env, ["vscode"])
        assert plan.actions == [] and entry(cfg)["timeout"] == 1_800_000
        install(env, ["vscode"], tool_timeout=2400)
        assert entry(cfg)["timeout"] == 2_400_000 and entry(cfg)["env"]["RESURRECTOR_TOOL_TIMEOUT"] == "2400"

    def test_uninstall_through_a_symlinked_config_keeps_the_link(self, env, tmp_path):
        """DA-PR5-18: emptying a dotfile-managed config edits its target and leaves the link."""
        real = tmp_path / "dotfiles" / "mcp.json"
        real.parent.mkdir()
        real.write_text('{"mcpServers": {}}')
        link = env["ws"] / ".cursor" / "mcp.json"
        link.parent.mkdir()
        link.symlink_to(real)
        install(env, ["cursor"])
        uninstall(env, ["cursor"])
        assert link.is_symlink() and "resurrector" not in json.loads(real.read_text())["mcpServers"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX flock; Windows takes the msvcrt branch")
def test_concurrent_installs_keep_every_allow_folder(env, tmp_path):
    """DA-E2E-19: 8 parallel installs into one workspace kept 2 of 8 --allow folders, and 2 failed
    ("is a folder this installer didn't write", "Directory not empty")."""
    import subprocess

    allow = [tmp_path / f"allow{i}" for i in range(6)]
    for a in allow:
        a.mkdir()
    child_env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(REPO), os.environ.get("PYTHONPATH", "")])}
    procs = [subprocess.Popen([sys.executable, "-m", "resurrector", "agent", "install", "--for",
                               "claude,codex,cursor,vscode", "--allow", str(a)], cwd=env["ws"], env=child_env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for a in allow]
    results = [(p.wait(timeout=300), p.stderr.read()) for p in procs]
    assert all(rc == 0 for rc, _ in results), results
    for cfg in (env["ws"] / ".mcp.json", env["ws"] / ".cursor" / "mcp.json"):
        roots = entry(cfg)["env"]["RESURRECTOR_ALLOWED_ROOTS"].split(os.pathsep)
        assert {str(a.resolve()) for a in allow} <= set(roots), cfg
    codex = toml(env["ws"] / ".codex" / "config.toml")["mcp_servers"]["resurrector"]["env"]
    assert {str(a.resolve()) for a in allow} <= set(codex["RESURRECTOR_ALLOWED_ROOTS"].split(os.pathsep))


def test_a_second_install_waits_for_the_lock(env):
    import threading

    order = []
    with inst.install_lock():
        def other():
            with inst.install_lock(lambda: order.append("waiting")):
                order.append("second")

        t = threading.Thread(target=other)
        t.start()
        t.join(0.5)
        order.append("first done")
    t.join(5)
    assert order == ["waiting", "first done", "second"]


def test_uninstall_keeps_host_folders_that_were_there_before(env):
    """DA-E2E-20: uninstall removed empty .claude/, .codex/ and .cursor/ the user had, so a later
    plain `agent install` found no host."""
    ws = env["ws"]
    for d in (".claude", ".codex", ".cursor"):
        (ws / d).mkdir()
    assert inst.detect_hosts(ws, "project") == ["claude", "codex", "cursor"]
    install(env, ["claude", "codex", "cursor"])
    uninstall(env, ["claude", "codex", "cursor"])
    assert {p.name for p in ws.iterdir()} == {".claude", ".codex", ".cursor"}
    assert all(not any((ws / d).iterdir()) for d in (".claude", ".codex", ".cursor"))
    assert inst.detect_hosts(ws, "project") == ["claude", "codex", "cursor"]


@pytest.mark.skipif(os.name == "nt" or (hasattr(os, "geteuid") and os.geteuid() == 0), reason="POSIX modes")
def test_a_folder_it_cant_write_in_is_named(env):
    """Would have caught: "[Errno 13] Permission denied: '.../ws/..mcp.json.cmzo19js'"."""
    ws = env["ws"]
    ws.chmod(0o555)
    try:
        r = run_cli("agent", "install", "--for", "claude")
    finally:
        ws.chmod(0o755)
    said = " ".join(r.output.split())
    assert r.exit_code == 1 and "Errno" not in said
    assert f"in .mcp.json (Claude Code): you have no permission to write in {ws}." in said
    (ws / ".agents").write_text("")
    r = run_cli("agent", "install", "--for", "codex")
    assert r.exit_code == 1 and f"{ws / '.agents'} is a file, not a folder." in " ".join(r.output.split())


@pytest.mark.skipif(os.name == "nt" or (hasattr(os, "geteuid") and os.geteuid() == 0), reason="POSIX modes")
def test_read_only_config_is_refused_not_replaced(env):
    """DA-E2E-20: a chmod 444 .mcp.json was rewritten through the atomic rename."""
    cfg = env["ws"] / ".mcp.json"
    cfg.write_text('{"mcpServers": {}}\n')
    cfg.chmod(0o444)
    try:
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude"]))
        assert any("read-only" in r and "chmod u+w" in r for r in plan.refusals), plan.refusals
        r = run_cli("agent", "install", "--for", "claude")
        assert r.exit_code == 1 and "Nothing was written" in r.output
        assert cfg.read_text() == '{"mcpServers": {}}\n' and stat.S_IMODE(cfg.stat().st_mode) == 0o444
    finally:
        cfg.chmod(0o644)
    install(env, ["claude"])
    cfg.chmod(0o444)
    try:
        plan = inst.plan_uninstall(inst.UninstallOptions(workspace=env["ws"], hosts=["claude"]))
        assert any("read-only" in r for r in plan.refusals)
    finally:
        cfg.chmod(0o644)


def test_note_names_every_file_with_machine_paths(env):
    """DA-E2E-21: only .mcp.json was named; .codex/config.toml, .cursor/mcp.json and every installed
    SKILL.md hold this machine's paths too, and resurrector_out/ wasn't mentioned."""
    plan = install(env, ["codex", "cursor"])
    note = next(n for n in plan.notes if "absolute paths from this machine" in n)
    for name in (".codex/config.toml", ".cursor/mcp.json", ".agents/skills/resurrector-*/", "resurrector_out/",
                 ".gitignore"):
        assert name in note, (name, note)
    assert ".mcp.json," not in note
    skill = (env["ws"] / ".agents" / "skills" / "resurrector-triage" / "SKILL.md").read_text()
    assert str(env["script"]) in skill  # why skills are on the list
    plan = install(env, ["claude"], agents_md=True)
    note = next(n for n in plan.notes if "absolute paths from this machine" in n)
    assert ".mcp.json" in note and ".claude/skills/resurrector-*/" in note and "CLAUDE.md" in note


def test_claude_code_skills_get_the_git_bash_command_on_windows(env, monkeypatch):
    """DA-E2E-23: on Windows every installed skill named the PowerShell form (`& 'C:\\...' --% tool`),
    including Claude Code's, whose shell tool there is Git Bash."""
    monkeypatch.setattr(invocation, "WINDOWS", True)
    launch = ["C:\\Users\\me\\venv\\Scripts\\resurrector.exe"]
    bash = inst.install_note(launch, posix=True)
    assert "`C:/Users/me/venv/Scripts/resurrector.exe tool <name> ...`" in bash and "--%" not in bash
    assert "& 'C:\\Users\\me\\venv\\Scripts\\resurrector.exe' --% tool" in inst.install_note(launch)
    install(env, ["claude", "codex"])
    claude = (env["ws"] / ".claude" / "skills" / "resurrector-triage" / "SKILL.md").read_text()
    codex = (env["ws"] / ".agents" / "skills" / "resurrector-triage" / "SKILL.md").read_text()
    assert "--%" not in claude.split("## This install")[1] and "--%" in codex.split("## This install")[1]


class TestChooseWorkflows:
    def test_discover_workflows_without_a_host(self, env):
        from resurrector.agent.server import load_skill_prompts

        before = tree(env["root"])
        prompts = load_skill_prompts()
        r = run_cli("agent", "skills", "--json", "-")
        assert r.exit_code == 0, r.output
        assert json.loads(r.stdout)["skills"] == [
            {"name": p.name, "id": p.source.parent.name, "title": p.title, "description": p.description}
            for p in prompts]
        r = run_cli("agent", "skills")
        assert r.exit_code == 0 and "--skill" in r.stdout
        assert all(p.name in r.stdout and p.title in r.stdout for p in prompts)
        assert tree(env["root"]) == before

    def test_scoped_install_then_update_and_remove(self, env):
        ws = env["ws"]
        args = ("agent", "install", "--for", ",".join(ALL), "--agents-md")
        pick = ("--skill", "python,triage", "--skill", "resurrector-triage")
        before = tree(env["root"])
        r = run_cli(*args, *pick, "--print")
        assert r.exit_code == 0 and "resurrector-triage" in r.stdout and "resurrector-dataset" not in r.stdout
        assert tree(env["root"]) == before
        r = run_cli(*args, *pick)
        assert r.exit_code == 0, r.output
        folders = [ws / folder / "skills" for folder in (".agents", ".github", ".claude")]

        def check(*names):
            for folder in folders:
                files = {p.parent.name for p in folder.glob("*/SKILL.md")}
                assert files == {"resurrector-" + name for name in names}
            assert inst.status(ws)["problems"] == []

        check("triage", "python")
        assert run_cli(*args, "--skill", "ci-gate").exit_code == 0
        assert run_cli(*args, "--tool-timeout", "600").exit_code == 0
        check("triage", "python", "ci-gate")
        server_files = [ws / f for f in (".mcp.json", ".codex/config.toml", ".cursor/mcp.json", "AGENTS.md", "CLAUDE.md")]
        before = {p: p.read_bytes() for p in server_files}
        remove = ("agent", "uninstall", "--skill", "triage,python")
        r = run_cli(*remove, "--print")
        assert r.exit_code == 0 and "resurrector-triage" in r.stdout and "resurrector-ci-gate" not in r.stdout
        check("triage", "python", "ci-gate")
        assert run_cli(*remove).exit_code == 0
        check("ci-gate")
        assert run_cli("agent", "uninstall", "--skill", "ci-gate").exit_code == 0
        assert {p: p.read_bytes() for p in server_files} == before
        check()
        assert run_cli(*args).exit_code == 0
        check()
        assert run_cli(*args, "--skill", "all").exit_code == 0
        check(*(k.removeprefix("resurrector-") for k in inst.skill_sources()))
        assert run_cli("agent", "uninstall").exit_code == 0
        assert not any(p.exists() for p in server_files)

    @pytest.mark.parametrize("host", ALL)
    @pytest.mark.parametrize("scope", ["project", "user"])
    def test_skills_only_no_server_and_workspace_round_trip(self, env, monkeypatch, host, scope):
        monkeypatch.chdir(env["root"])
        ws = env["ws"]
        user = scope == "user"
        where = ["--user"] if user else ["--workspace", str(ws)]
        t = inst.target(host, scope, ws)
        t.config.parent.mkdir(parents=True, exist_ok=True)
        t.config.write_text("# hand-written, not a valid config!\n{")
        before = tree(t.config.parent) if scope == "project" else None
        args = ("agent", "install", "--for", host, *where, "--skills-only", "--skill", "triage")
        r = run_cli(*args)
        assert r.exit_code == 0, r.output
        assert "MCP server entry" not in r.stdout
        assert "resurrector tool" in r.output
        assert t.config.read_text().startswith("# hand-written")
        assert [s.name for s in inst.managed_skills(t.skills)] == ["resurrector-triage"]
        r = run_cli("agent", "status", "--workspace", str(ws), "--json", "-")
        assert r.exit_code == 0, r.output
        report = json.loads(r.stdout)
        assert list(report["scopes"][scope]) == [host]
        assert report["scopes"][scope][host]["entry"] is None
        assert run_cli(*args).exit_code == 0
        r = run_cli("agent", "uninstall", *where, "--skill", "triage")
        assert r.exit_code == 0, r.output
        assert t.config.read_text().startswith("# hand-written") and not t.skills.exists()
        if before is not None:
            assert tree(t.config.parent) == before

    def test_standalone_command_and_script_in_workspace_with_spaces(self, env, monkeypatch, tmp_path):
        import subprocess

        script = write_console_script(tmp_path / "robot tools" / "bin")
        monkeypatch.setattr(invocation, "this_executable", lambda: script)
        monkeypatch.setenv("PATH", str(tmp_path / "empty"))
        ws = env["ws"]
        r = run_cli("agent", "install", "--skills-only", "--for", "codex", "--skill", "python")
        assert r.exit_code == 0, r.output
        assert not (ws / ".codex").exists()
        folder = ws / ".agents/skills/resurrector-python"
        text = (folder / "SKILL.md").read_text()
        launch = re.search(r"`([^`]+ tool) <name> \.\.\.`", text).group(1)
        bag = generate_bag(ws / "run.mcap", BagConfig(duration_sec=0.5))
        p = subprocess.run([*shlex.split(launch), "bag_summary", "--bag", str(bag)], capture_output=True, timeout=60)
        assert p.returncode == 0 and json.loads(p.stdout)["topics"], p.stderr
        cmd = re.search(r"`python (.+?) run\.mcap /imu/data`", text).group(1)
        p = subprocess.run([sys.executable, *shlex.split(cmd), "run.mcap", "/imu/data"], capture_output=True, timeout=60)
        assert p.returncode == 0 and json.loads(p.stdout)["count"] > 0, p.stderr

    def test_conflict_hints_do_not_force_other_skills_or_add_a_server(self, env):
        ws = env["ws"]
        args = ("agent", "install", "--for", "claude", "--skills-only")
        r = run_cli(*args, "--skill", "triage,python")
        assert r.exit_code == 0, r.output
        triage, other = (ws / ".claude/skills" / ("resurrector-" + name) / "SKILL.md" for name in ("triage", "python"))
        for f in triage, other:
            f.write_text("my notes")
        r = run_cli(*args, "--skill", "triage")
        assert r.exit_code == 0
        argv = shlex.split(re.search(r"`([^`]+--force)`", r.output).group(1))
        assert run_cli(*argv[argv.index("agent"):]).exit_code == 0
        assert triage.read_text() != "my notes" and other.read_text() == "my notes"
        assert not (ws / ".mcp.json").exists()
        assert run_cli("agent", "uninstall", "--skill", "python").exit_code == 0
        assert other.read_text() == "my notes"
        assert run_cli("agent", "uninstall", "--skill", "python", "--force").exit_code == 0
        assert not other.exists() and triage.exists()

    @pytest.mark.parametrize("args", [
        ("install", "--skill", "triage,unknown"), ("install", "--skill", ""), ("uninstall", "--skill", ","),
        ("install", "--skills-only", "--out", "output"), ("install", "--skills-only", "--allow", "."),
        ("install", "--skills-only", "--agents-md"), ("install", "--skills-only", "--bags", "."),
        ("install", "--skills-only", "--tool-timeout", "600"), ("install", "--skills-only", "--decoders", "."),
        ("uninstall", "--skill", "../triage"), ("uninstall", "--user", "--workspace", "."),
    ])
    def test_bad_choices_fail_before_changes(self, env, args):
        install(env, ["codex"])
        before = tree(env["ws"])
        r = run_cli("agent", *args, "--for", "codex")
        assert r.exit_code == 1 and ("--skill" in r.output or "--workspace" in r.output), r.output
        assert tree(env["ws"]) == before

    @pytest.mark.parametrize("marker", ["broken", "{}", '{"managed_by": "other", "package":"another"}'])
    def test_foreign_marker_does_not_own_a_skill(self, env, marker):
        folder = env["ws"] / ".agents/skills/my-workflow"
        folder.mkdir(parents=True)
        (folder / inst.MANAGED_FILE).write_text(marker)
        (folder / "mine.py").write_text("notes")
        before = tree(folder)
        install(env, ["codex"])
        assert tree(folder) == before
        uninstall(env, ["codex"], force=True)
        assert tree(folder) == before

    def test_shared_folders_do_not_claim_another_hosts_invalid_config(self, env):
        ws = env["ws"]
        (ws / ".codex").mkdir()
        cfg = ws / ".codex/config.toml"
        cfg.write_text("{unexpected")
        assert run_cli("agent", "install", "--for", "cursor", "--skills-only", "--skill", "dataset").exit_code == 0
        assert inst.installed_hosts(ws, "project") == ["cursor"]
        r = run_cli("agent", "uninstall")
        assert r.exit_code == 0, r.output
        assert cfg.read_text() == "{unexpected" and not (ws / ".agents/skills").exists()

    @pytest.mark.parametrize("host", ALL)
    def test_skills_only_update_keeps_legacy_server_ownership(self, env, host):
        ws = env["ws"]
        install(env, [host])
        ledger = inst.resurrector_home() / inst.CREATED_FILE
        old = json.loads(ledger.read_text())
        old.pop("skills")  # The previous installer tracked only folders and configs.
        ledger.write_text(json.dumps(old))
        config = inst.target(host, "project", ws).config
        before = config.read_bytes()
        install(env, [host], skills_only=True, skills=["triage"])
        assert config.read_bytes() == before
        uninstall(env, [host])
        assert not config.exists()

    def test_skills_only_update_does_not_claim_peers_server(self, env):
        ws = env["ws"]
        install(env, ["claude"])
        for skill in ("triage", "python"):
            install(env, ["vscode"], skills_only=True, skills=[skill])
        uninstall(env, ["claude"])
        assert not (ws / ".mcp.json").exists()
        assert not inst.status(ws)["problems"]

    def test_standalone_and_server_share_while_in_use(self, env):
        ws = env["ws"]
        install(env, ["cursor"], skills_only=True, skills=["dataset"])
        install(env, ["codex"], skills=["triage"])
        uninstall(env, ["codex"], skills=["triage"])
        assert len(inst.managed_skills(ws / ".agents/skills")) == 2
        uninstall(env, ["codex"])
        assert not (ws / ".codex/config.toml").exists()
        assert len(inst.managed_skills(ws / ".agents/skills")) == 2
        assert list(inst.status(ws)["scopes"]["project"]) == ["cursor"]
        uninstall(env, ["cursor"])
        assert not (ws / ".agents/skills").exists()

    def test_scoped_updates_leave_retired_and_other_edited_skills_alone(self, env):
        folder = env["ws"] / ".claude/skills"
        install(env, ["claude"], skills_only=True, skills=["python", "triage"])
        retired = folder / "resurrector-retired"
        inst._write_skill(retired, {"SKILL.md": b"old"})
        edited = folder / "resurrector-python/SKILL.md"
        edited.write_text("my analysis")
        install(env, ["claude"], skills_only=True, skills=["triage"], force=True)
        assert edited.read_text() == "my analysis" and (retired / "SKILL.md").read_text() == "old"
        assert not (env["ws"] / ".mcp.json").exists()

    def test_missing_selected_skill_is_repaired_in_the_same_workspace(self, env, monkeypatch):
        ws = env["ws"]
        install(env, ["cursor"], skills_only=True, skills=["dataset", "python"])
        folder = ws / ".agents/skills/resurrector-dataset"
        shutil.rmtree(folder)
        monkeypatch.chdir(env["root"])
        r = run_cli("agent", "status", "--workspace", str(ws), "--json", "-")
        assert r.exit_code == 1, r.output
        [problem] = json.loads(r.stdout)["problems"]
        fix = shlex.split(re.search(r"`([^`]+)`", problem).group(1))
        assert "resurrector-dataset" in problem and "--skills-only" in fix
        assert run_cli(*fix[fix.index("agent"):]).exit_code == 0
        assert folder.is_dir() and not (ws / ".cursor").exists()
        assert len(inst.managed_skills(folder.parent)) == 2
