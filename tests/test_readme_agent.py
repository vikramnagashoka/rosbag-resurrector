"""README's "Use with your agent" section says what the code does.

Each test ties a README sentence to the constant or behaviour behind it, so
a change to one without the other fails here.
"""

from __future__ import annotations

import re
import tempfile
from pathlib import Path

import pytest

from resurrector.agent import install as inst
from resurrector.agent import tools
from resurrector.core import invocation
from tests.fixtures.console_script import write_console_script

REPO = Path(__file__).resolve().parents[1]


def _agent_section() -> str:
    text = (REPO / "README.md").read_text()
    start = text.index("## Use with your agent")
    return text[start:text.index("\n## ", start + 1)]


def _codex_note() -> str:
    section = _agent_section()
    start = section.index("- **Codex**")
    return section[start:section.index("\n- **", start + 1)]


def _tomllib():
    try:
        import tomllib as mod
    except ModuleNotFoundError:
        mod = pytest.importorskip("tomli")
    return mod


def test_codex_approval_sentence_matches_what_install_writes():
    # Would catch (DA-E2E-26): README saying `export` and `load_definitions`
    # ask each time while install writes approve for every tool.
    note = _codex_note()
    if not inst.CODEX_PROMPT_TOOLS:
        assert 'default_tools_approval_mode = "approve"' in note and "every tool runs without asking" in note
        assert "ask each time" not in note
    else:
        for tool in inst.CODEX_PROMPT_TOOLS:
            assert f"`{tool}`" in note and "ask" in note


@pytest.fixture
def ws(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("RESURRECTOR_HOME", str(home / ".resurrector"))
    for var in ("CODEX_HOME", "RESURRECTOR_ALLOWED_ROOTS", "RESURRECTOR_TOOL_TIMEOUT", "RESURRECTOR_DECODERS",
                "RESURRECTOR_OUT"):
        monkeypatch.delenv(var, raising=False)
    fake_tmp = tmp_path / "tmp"
    fake_tmp.mkdir()
    monkeypatch.setattr(tempfile, "gettempdir", lambda: str(fake_tmp))
    script = write_console_script(tmp_path / "venv" / "bin")
    monkeypatch.setattr(invocation, "this_executable", lambda: script)
    monkeypatch.setattr(invocation, "install_kind", lambda: "venv")
    w = tmp_path / "ws"
    w.mkdir()
    monkeypatch.chdir(w)
    return w


def _install(ws: Path, **kw) -> None:
    inst.plan_install(inst.InstallOptions(workspace=ws, hosts=["codex"], **kw)).run()


def test_codex_export_prompt_snippet_survives_reinstall(ws):
    # The README's TOML snippet, appended to the installed file as a user would,
    # is kept by the next install (DA-E2E-17) and is a table Codex reads.
    snippet = re.search(r"```toml\n(.*?)```", _codex_note(), re.S).group(1)
    snippet = "\n".join(line.strip() for line in snippet.splitlines()) + "\n"
    _install(ws)
    cfg = ws / ".codex" / "config.toml"
    cfg.write_text(cfg.read_text() + "\n" + snippet)
    _install(ws, tool_timeout=1200)
    ours = _tomllib().loads(cfg.read_text())["mcp_servers"]["resurrector"]
    assert ours["tools"]["export"] == {"approval_mode": "prompt"} and ours["tool_timeout_sec"] == 1200
    assert "export" in tools.REGISTRY
    assert cfg.read_text().count("[mcp_servers.resurrector.tools.export]") == 1


def test_output_folder_sentences_match_the_defaults(ws, monkeypatch, tmp_path):
    # Would catch (DA-E2E-28): README saying outputs always land in the
    # project's resurrector_out/, while --user entries write to the home
    # folder and an entry started in / falls back to RESURRECTOR_HOME/out.
    # And (AGT-24): "RESURRECTOR_OUT overrides all of these", when --out wins.
    section = _agent_section()
    assert "`~/resurrector_out/`" in section and "`~/.resurrector/out`" in section
    assert "`RESURRECTOR_OUT` is used when `--out` isn't given" in section
    assert "`resurrector agent install --out DIR`" in section
    project = inst.Settings(workspace=ws, scope="project", launcher=["x"])
    user = inst.Settings(workspace=ws, scope="user", launcher=["x"])
    new = inst.ExistingEntry()
    assert project.out_dir(new) == str((ws / "resurrector_out").resolve())
    assert user.out_dir(new) == str((Path.home() / "resurrector_out").resolve())
    monkeypatch.setenv(tools.OUT_ENV, str(tmp_path / "from_env"))
    assert tools.make_context(tmp_path / "given").out_dir == (tmp_path / "given").resolve()
    assert tools.make_context().out_dir == (tmp_path / "from_env").resolve()
    monkeypatch.delenv(tools.OUT_ENV)
    monkeypatch.chdir("/")
    monkeypatch.delenv("RESURRECTOR_HOME")
    assert tools.default_out_dir() == Path.home() / ".resurrector" / "out"
    plugin = (REPO / ".claude-plugin" / "plugin.json").read_text()
    assert "${CLAUDE_PROJECT_DIR}/resurrector_out" in plugin


def test_every_file_with_machine_paths_is_named(ws):
    # Would catch (DA-E2E-21): README naming only .mcp.json.
    section = _agent_section()
    for name in (".mcp.json", ".codex/config.toml", ".cursor/mcp.json", "installed skills", "`resurrector_out/`"):
        assert name in section, name


def test_vscode_note_drops_the_setting_that_gates_only_the_ui():
    # Would catch (DA-E2E-29): telling users to turn on a setting that VS Code
    # 1.148 doesn't check when it reads .mcp.json.
    assert "workspaceRootConfig" not in _agent_section()
    card = (REPO / "resurrector/dashboard/app/src/notebook/pages/AgentCard.tsx").read_text()
    assert "workspaceRootConfig" not in card
