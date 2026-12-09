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
        assert cfg.read_text().startswith('{\n  "mcpServers"')  # 2-space indent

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
        '[mcp_servers.resurrector]\ncommand = "old"\n',
        '[mcp_servers."resurrector".env]\nA = "1"\n',
        'mcp_servers.resurrector.command = "old"\n',
        '[mcp_servers]\nresurrector = { command = "old" }\n',
    ])
    def test_duplicate_table_outside_markers_refused(self, env, monkeypatch, parser, text):
        if parser == "py310":
            monkeypatch.setattr(inst, "_toml_loads", lambda t: None)  # 3.10 without tomllib or tomli
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text(text)
        for force in (False, True):  # --force never writes a second table
            plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["codex"], force=force))
            assert any("outside the resurrector markers" in r for r in plan.refusals), plan.refusals
        assert cfg.read_text() == text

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

    def test_broken_markers_refused(self, env):
        cfg = env["ws"] / ".codex" / "config.toml"
        cfg.parent.mkdir()
        cfg.write_text(f'{inst.TOML_BEGIN}\n[mcp_servers.resurrector]\ncommand = "x"\n')
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["codex"]))
        assert any("broken resurrector markers" in r for r in plan.refusals)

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

    def test_edited_skill_refuses_without_force(self, env):
        install(env, ["claude"])
        md = self.skill(env) / "SKILL.md"
        md.write_text(md.read_text() + "\nmy note\n")
        r = run_cli("agent", "install", "--for", "claude", "--tool-timeout", "100")
        assert r.exit_code == 1 and "was edited" in r.output and "--force" in r.output
        assert "my note" in md.read_text()
        assert "timeout" not in entry(env["ws"] / ".mcp.json")  # nothing else was written either
        install(env, ["claude"], force=True)
        assert "my note" not in md.read_text()

    def test_plan_with_a_refusal_runs_nothing(self, env):
        """The Python API keeps the CLI's rule: one refusal and no action runs."""
        install(env, ["claude"])
        md = self.skill(env) / "SKILL.md"
        md.write_text("mine\n")
        before = tree(env["ws"])
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude", "cursor"],
                                                     tool_timeout=100))
        assert plan.refusals and plan.actions
        with pytest.raises(inst.InstallError, match="was edited"):
            plan.run()
        assert tree(env["ws"]) == before

    def test_foreign_folder_refused_unless_same_content(self, env):
        dest = self.skill(env)
        dest.mkdir(parents=True)
        (dest / "SKILL.md").write_text("someone else's skill\n")
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude"]))
        assert any("didn't write" in r for r in plan.refusals)
        # The same files `npx skills add` copies: adopted without --force.
        import shutil

        shutil.rmtree(dest)
        shutil.copytree(inst.skills_source() / "resurrector-triage", dest)
        install(env, ["claude"])
        assert inst.skill_state(dest).state == "managed"

    def test_symlinked_skill_refused(self, env, tmp_path):
        target = tmp_path / "central" / "resurrector-triage"
        target.mkdir(parents=True)
        (target / "SKILL.md").write_text("x")
        self.skill(env).parent.mkdir(parents=True)
        self.skill(env).symlink_to(target)
        plan = inst.plan_install(inst.InstallOptions(workspace=env["ws"], hosts=["claude"]))
        assert any("is a link" in r for r in plan.refusals)
        install(env, ["claude"], force=True)
        assert not self.skill(env).is_symlink() and (target / "SKILL.md").read_text() == "x"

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

    def test_nothing_found_without_a_tty_exits_naming_for(self, env):
        r = run_cli("agent", "install")
        assert r.exit_code == 1 and "--for claude,codex,cursor,vscode" in r.output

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
data = json.loads(f.read_text()) if f.exists() else {{}}
servers = data.setdefault("mcpServers", {{}})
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
        assert calls == [[str(uvx), "--from", f"rosbag-resurrector=={__version__}", "resurrector", "--version"]]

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

    def test_uvx_missing(self, env, monkeypatch):
        monkeypatch.setenv("PATH", str(env["root"] / "empty-bin"))
        with pytest.raises(inst.InstallError, match="uvx"):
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

    def test_version_probe_ignores_colour(self, env, monkeypatch):
        """With FORCE_COLOR set (CI does), `resurrector --version` comes back with escape codes in the number."""
        from resurrector import __version__

        monkeypatch.setenv("FORCE_COLOR", "1")
        install(env, ["cursor"])
        rep = inst.status(env["ws"])
        assert rep["scopes"]["project"]["cursor"]["entry"]["version"] == __version__
        assert rep["problems"] == []

    def test_flags_old_skills_and_server(self, env, monkeypatch):
        install(env, ["cursor"])
        import resurrector

        monkeypatch.setattr(resurrector, "__version__", "99.0.0")
        rep = inst.status(env["ws"])
        problems = " ".join(rep["problems"])
        assert "skill resurrector-triage is" in problems and "this is 99.0.0" in problems
        assert "the server runs" in problems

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
        ]
        log.write_text("\n".join(json.dumps(r) for r in rows) + "\nnot json\n")
        got = inst.timeout_overruns()
        assert [g["tool"] for g in got] == ["export", "sync_topics", "bag_summary"]
        assert got[0]["fix"] == invocation.command_line("agent", "install", "--tool-timeout", "1920")
        r = run_cli("agent", "status")
        assert "Calls past the tool timeout" in r.output and "export" in r.output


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
            assert err["code"] == "path_not_allowed" and "agent install --allow" in err["hint"]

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
            "--agents-md", "--print", "--force"} <= opts
