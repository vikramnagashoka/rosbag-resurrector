"""Every ``resurrector`` command the docs show is one the CLI accepts.

Each command line in the README, ARCHITECTURE, examples/README, the agent
skills and the commands' own ``--help`` is parsed by the real CLI, without
running it: an unknown command or option, a missing required one or a value
of the wrong type fails here.
"""

from __future__ import annotations

import re
import shlex
from pathlib import Path

import pytest
import typer.core
import typer.main

from resurrector.agent import tools
from resurrector.cli.main import app

REPO = Path(__file__).resolve().parents[1]
DOCS = [REPO / "README.md", REPO / "ARCHITECTURE.md", REPO / "examples" / "README.md",
        *sorted((REPO / "resurrector" / "agent" / "skills").rglob("*.md"))]
CLI = typer.main.get_command(app)
# click's class under the typer installed: from 0.29 typer carries its own click.
UsageError = typer.BadParameter.__base__


def _join(lines: list[str]) -> list[str]:
    """The lines with each trailing-backslash continuation joined on."""
    out: list[str] = []
    for line in lines:
        if out and out[-1].endswith("\\"):
            out[-1] = out[-1][:-1] + " " + line.strip()
        else:
            out.append(line.strip())
    return out


def _doc_commands():
    for path in DOCS:
        for block in re.findall(r"^[ ]*```(?:bash|sh|shell)\n(.*?)^[ ]*```", path.read_text(encoding="utf-8"), re.M | re.S):
            for line in _join(block.splitlines()):
                if line.startswith("resurrector "):
                    yield pytest.param(line, id=f"{path.relative_to(REPO)}: {line[:70]}")


def _help_commands(command: typer.core.TyperCommand = CLI, name: str = "resurrector"):
    for line in _join(f"{command.help or ''}\n{command.epilog or ''}".splitlines()):
        if line.startswith("resurrector ") and not line.endswith((".", ":", ",")):
            yield pytest.param(line, id=f"{name} --help: {line[:70]}")
    for sub, child in getattr(command, "commands", {}).items():
        yield from _help_commands(child, f"{name} {sub}")


def parse(line: str) -> None:
    """Parse one command line as the CLI would; raises UsageError."""
    args = shlex.split(line, comments=True)[1:]
    for i, arg in enumerate(args):  # what follows is another command, or a file
        if arg in ("|", ">", "&&", "||", ";", "2>", ">>"):
            args = args[:i]
            break
    command, root = CLI, typer.Context(CLI, info_name="resurrector")
    ctx = root
    while isinstance(command, typer.core.TyperGroup) and args and not args[0].startswith("-"):
        _, child, args = command.resolve_command(ctx, args)
        command, ctx = child, typer.Context(child, info_name=child.name, parent=ctx)
    try:
        with command.make_context(command.name, args, parent=ctx.parent) as parsed:
            if command.name == "tool" and parsed.params.get("name"):
                assert parsed.params["name"] in tools.REGISTRY, f"no agent tool {parsed.params['name']}"
    except typer.Exit:  # --help and --version
        pass
    finally:
        root.close()  # `--json -` holds stdout back until the root context closes


@pytest.mark.parametrize("line", [*_doc_commands(), *_help_commands()])
def test_documented_command_parses(line, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    try:
        parse(line)
    except UsageError as e:
        pytest.fail(f"{line}\n{e.format_message()}")


def test_the_check_sees_a_wrong_command():
    for line in ("resurrector trim run.mcap", "resurrector report run.mcap --begin 3",
                 "resurrector contract check", "resurrector report run.mcap --start soon"):
        with pytest.raises(UsageError):
            parse(line)


def test_every_command_is_in_the_readme():
    """A command nobody can read about may as well not exist."""
    shown = {" ".join(shlex.split(p.values[0], comments=True)[1:3]) for p in _doc_commands() if p.id.startswith("README")}

    def names(group, prefix=""):
        for name, child in group.commands.items():
            if isinstance(child, typer.core.TyperGroup):
                yield from names(child, f"{prefix}{name} ")
            elif not child.hidden:
                yield prefix + name

    missing = [n for n in names(CLI) if not any(s == n or s.startswith(n + " ") for s in shown)]
    assert not missing, f"not in any README command block: {missing}"


def test_the_help_pages_python_runs_as_pasted(tmp_path, monkeypatch):
    """The classic Help page's Python snippets, one after the other, on a demo
    bag. Catches a snippet with a name nobody defined (`pl`, `process`) or a
    column no bag has."""
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    generate_bag(tmp_path / "experiment.mcap", BagConfig(duration_sec=2.0))
    page = (REPO / "resurrector" / "dashboard" / "app" / "src" / "pages" / "Help.tsx").read_text(encoding="utf-8")
    section = page[page.index('id="python-api"'):page.index('id="rest-api"')]
    snippets = re.findall(r"<CodeBlock>\{`(.*?)`\}</CodeBlock>", section, re.S)
    assert len(snippets) == 4
    names: dict = {}
    for snippet in snippets:
        exec(compile(snippet, "Help.tsx", "exec"), names)  # noqa: S102
    assert names["df"].height
    assert (tmp_path / "out").is_dir()
