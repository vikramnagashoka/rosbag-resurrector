"""``resurrector agent skills / install / uninstall / status``.

The work lives in :mod:`resurrector.agent.install`; this module is the
command line around it. Every command builds the full plan first, so a
refusal (a config that isn't plain JSON, a duplicate Codex table) stops it
before anything is written. A skill the user edited doesn't stop it: the
rest is installed, and the last lines say what was left and how to replace it.
"""

from __future__ import annotations

import contextlib
import sys
from pathlib import Path
from typing import Annotated, Optional

import typer
from rich.markup import escape

from resurrector.cli.app import App
from resurrector.cli.console import Console
from resurrector.cli.jsonout import emit_json, json_option

agent_app = App(
    help="Add Resurrector's MCP server and skills to Claude Code, Codex, Cursor or VS Code Copilot.",
    no_args_is_help=True,
    rich_markup_mode="markdown",
)
out = Console(soft_wrap=True, highlight=False)
err = Console(stderr=True, soft_wrap=True, highlight=False)

FOR_HELP = "Hosts: claude, codex, cursor, vscode (comma-separated or repeated). Default: each host whose files are here (.claude/, AGENTS.md, .cursor/, .vscode/ and others)."
SKILL_HELP = "Choose skills by short or full name. Repeat or comma-separate. See `agent skills`."


@agent_app.command("skills")
def skills_cmd(
    json_out: Annotated[Optional[Path], json_option("Write the skill catalog as JSON.")] = None,
):
    """List the workflows you can install and the names of their MCP prompts."""
    from resurrector.agent.install import skills_source
    from resurrector.agent.server import load_skill_prompts

    skills = [{"name": p.name, "id": p.source.parent.name, "title": p.title, "description": p.description}
              for p in load_skill_prompts(skills_source())]
    if json_out:
        emit_json({"skills": skills}, json_out, "Skills")
    elif skills:
        for skill in skills:
            out.print(f"[bold]{escape(skill['name'])}[/bold]  {escape(skill['title'] or skill['description'])}")
        out.print(f"Example: resurrector agent install --for codex --skill {escape(skills[0]['name'])} --skills-only")
        out.print("Omit --skills-only to configure the MCP server too. It exposes the full set of tools and prompts.")
    else:
        err.print("This build ships no skills. Reinstall Resurrector.")
        raise typer.Exit(1)


def _hosts(values: list[str] | None, ws: Path, scope: str) -> list[str]:
    """The hosts ``--for`` names, else the ones found, else the answer to a question."""
    from resurrector.agent.install import HOSTS, LAST_SIGN, InstallError, detect_hosts, host_signs, parse_hosts

    try:
        hosts = parse_hosts(values)
    except InstallError as e:
        err.print(escape(str(e)))
        raise typer.Exit(1)
    if hosts:
        return hosts
    detected = detect_hosts(ws, scope)
    if detected:
        return detected
    if sys.stdin.isatty() and sys.stdout.isatty():
        answer = typer.prompt(f"Which agent hosts should Resurrector install into? ({', '.join(HOSTS)})", default="claude")
        try:
            hosts = parse_hosts([answer])
        except InstallError as e:
            err.print(escape(str(e)))
            raise typer.Exit(1)
        if hosts:
            return hosts
    base = ws if scope == "project" else Path.home()
    looked = [p.relative_to(base).as_posix() if p.is_relative_to(base) else str(p)
              for paths in host_signs(ws, scope).values() for p in paths]
    looked += [LAST_SIGN] if scope == "project" else []
    err.print(escape(f"No agent host found in {base} (looked for {', '.join(looked)}). "
                     f"Name one with --for {','.join(HOSTS)}."))
    raise typer.Exit(1)


def _show(plan, dry_run: bool) -> None:
    head = "Would" if dry_run else "Done:"
    for a in plan.actions:
        out.print(f"{head} {escape(a.summary)}")
        if dry_run and a.preview:
            for line in a.preview.rstrip("\n").splitlines():
                out.print("    " + escape(line))


def _notes(plan) -> None:
    for n in plan.notes:
        err.print(escape(n))


def _kept(plan) -> None:
    """Last, so it isn't missed: skills the install left as they are, and how to replace them."""
    for k in plan.kept:
        err.print("[yellow]" + escape(k) + "[/yellow]")


@agent_app.command("install")
def install_cmd(
    for_: Annotated[Optional[list[str]], typer.Option("--for", help=FOR_HELP)] = None,
    skill: Annotated[Optional[list[str]], typer.Option("--skill", help=SKILL_HELP + " Default: previous selection or all. Use --skill all to restore the full set.")] = None,
    skills_only: Annotated[bool, typer.Option("--skills-only", help="Copy skills for use with the CLI or an existing server. Leave MCP settings alone.")] = False,
    user: Annotated[bool, typer.Option("--user", help="Install for your user (every project) instead of this folder.")] = False,
    command: Annotated[str, typer.Option("--command", help="auto: this install's resurrector by full path (uvx when this copy runs from uv's cache). uvx: `uvx --from rosbag-resurrector==<this version>`.")] = "auto",
    allow: Annotated[Optional[list[Path]], typer.Option("--allow", help="A folder the tools may read bags from, besides home, temp and this folder. Repeatable; earlier ones are kept.")] = None,
    workspace: Annotated[Optional[Path], typer.Option("--workspace", exists=True, file_okay=False, help="The project folder to install into. Default: this folder.")] = None,
    output: Annotated[Optional[Path], typer.Option("--out", help="Where the tools write exports, synced tables and frames. Default: resurrector_out in the project (your home folder with --user); kept on a re-install.")] = None,
    decoders: Annotated[Optional[list[Path]], typer.Option("--decoders", help="A .msg folder or Python decoder file the server loads at start. Repeatable.")] = None,
    tool_timeout: Annotated[Optional[int], typer.Option("--tool-timeout", min=1, help="Tool timeout in seconds, written to the host (Codex, Claude Code) and the server. Codex default 900.")] = None,
    bags: Annotated[Optional[list[Path]], typer.Option("--bags", help="Where the bags are: sizes the Codex timeout from the largest bag and names the folder with --agents-md. Default: bags found in this folder.")] = None,
    agents_md: Annotated[bool, typer.Option("--agents-md", help="Also add a short block to AGENTS.md / CLAUDE.md naming the bags, the tools and the output folder.")] = False,
    print_only: Annotated[bool, typer.Option("--print", help="Show every change and write nothing.")] = False,
    force: Annotated[bool, typer.Option("--force", help="Replace skills that were edited, and skills or `resurrector` server entries this installer didn't write.")] = False,
):
    """Write the MCP server entry and copy the skills for each agent host.

    The server entry runs this install by full path (hosts often lack your
    shell's PATH), writes outputs to `./resurrector_out` and may read bags
    under home, temp, this folder and each `--allow` folder. Running it
    again updates everything and keeps earlier `--allow` folders, `--out`,
    `--tool-timeout` and `--decoders`. A skill you edited stays as it is
    unless you pass `--force`. Use `--skill` to add or update specific
    workflows. Other workflows stay in place. This controls local skills
    only. The MCP server provides its complete tool and prompt catalog.

    Examples:
      resurrector agent install
      resurrector agent install --for codex --skill triage,python --skills-only
      resurrector agent install --for claude,codex --allow /data/bags
      resurrector agent install --print
    """
    from resurrector.agent.install import InstallOptions, install_lock

    if user and workspace is not None:
        err.print("--workspace names a project's folder and --user installs for every project. Pass one of them.")
        raise typer.Exit(1)
    ws = (workspace or Path.cwd()).resolve()
    if not user and workspace is None and ws == Path.home().resolve():
        # Most likely a new terminal: the hints' commands and the README's assume the project's folder.
        err.print("This is your home folder, not a project, so nothing was installed. Go to the project's folder "
                  "(or pass --workspace DIR), or add --user to install for every project.")
        raise typer.Exit(1)
    scope = "user" if user else "project"
    hosts = _hosts(for_, ws, scope)
    opts = InstallOptions(workspace=ws, hosts=hosts, user=user, command=command, allow=list(allow or []),
                          decoders=list(decoders or []), out=output, tool_timeout=tool_timeout, bags=list(bags or []),
                          agents_md=agents_md, force=force, skills=skill, skills_only=skills_only)
    with contextlib.nullcontext() if print_only else install_lock(_waiting):  # --print writes nothing
        _install(opts, print_only)


def _waiting() -> None:
    err.print("Waiting for another `resurrector agent install` or `uninstall` to finish...")


def _install(opts, print_only: bool) -> None:
    from resurrector.agent.install import InstallError, plan_install

    try:
        plan = plan_install(opts)
    except InstallError as e:
        err.print(escape(str(e)))
        raise typer.Exit(1)
    if plan.refusals:
        for r in plan.refusals:
            err.print("[red]" + escape(r) + "[/red]")
        err.print("Nothing was written.")
        raise typer.Exit(1)
    if print_only:
        _show(plan, dry_run=True)
        _notes(plan)
        if not plan.actions:
            out.print("Nothing to change.")
        _kept(plan)
        return
    try:
        plan.run()
    except (InstallError, OSError) as e:
        _show_partial_failure(plan, e)
        raise typer.Exit(1)
    _show(plan, dry_run=False)
    _notes(plan)
    if plan.actions:
        out.print("Restart the agent to pick up the skills." if opts.skills_only else
                  "Restart the agent (or reload its MCP servers) to pick this up.")
    else:
        out.print("Already installed; nothing changed.")
    _kept(plan)


def _show_partial_failure(plan, e: BaseException) -> None:
    err.print(f"[red]{escape(str(e))}[/red]")
    err.print("Run the same command again once that's fixed; it picks up from what's there.")


@agent_app.command("uninstall")
def uninstall_cmd(
    for_: Annotated[Optional[list[str]], typer.Option("--for", help="Hosts to remove from. Default: every host Resurrector is installed in here.")] = None,
    skill: Annotated[Optional[list[str]], typer.Option("--skill", help=SKILL_HELP + " Keep the server and instruction files.")] = None,
    skills_only: Annotated[bool, typer.Option("--skills-only", help="Remove managed skills and keep the server and instruction files.")] = False,
    workspace: Annotated[Optional[Path], typer.Option("--workspace", exists=True, file_okay=False, help="Remove from this project folder. Default: this folder.")] = None,
    user: Annotated[bool, typer.Option("--user", help="Remove the user-scope install instead of this folder's.")] = False,
    force: Annotated[bool, typer.Option("--force", help="Also remove skills that were edited after install.")] = False,
    print_only: Annotated[bool, typer.Option("--print", help="Show what would be removed and remove nothing.")] = False,
):
    """Remove the server entries and skills `agent install` wrote, and nothing else.

    A `resurrector` server entry written by hand stays where it is.

    Examples:
      resurrector agent uninstall
      resurrector agent uninstall --for cursor
      resurrector agent uninstall --skill triage
    """
    from resurrector.agent.install import InstallError, install_lock, parse_hosts

    if user and workspace is not None:
        err.print("Pass either --workspace or --user.")
        raise typer.Exit(1)
    ws = (workspace or Path.cwd()).resolve()
    try:
        hosts = parse_hosts(for_)
    except InstallError as e:
        err.print(escape(str(e)))
        raise typer.Exit(1)
    with contextlib.nullcontext() if print_only else install_lock(_waiting):
        _uninstall(ws, hosts, user, force, print_only, skill, skills_only)


def _uninstall(ws: Path, hosts: list[str], user: bool, force: bool, print_only: bool,
               skills: list[str] | None, skills_only: bool) -> None:
    from resurrector.agent.install import InstallError, UninstallOptions, plan_uninstall, present_hosts

    hosts = hosts or present_hosts(ws, "user" if user else "project")
    try:
        plan = plan_uninstall(UninstallOptions(workspace=ws, hosts=hosts, user=user, force=force,
                                               skills=skills, skills_only=skills_only))
    except InstallError as e:
        err.print(escape(str(e)))
        raise typer.Exit(1)
    if plan.refusals:
        for r in plan.refusals:
            err.print("[red]" + escape(r) + "[/red]")
        err.print("Nothing was removed.")
        raise typer.Exit(1)
    if print_only:
        _show(plan, dry_run=True)
        _notes(plan)
        return
    try:
        plan.run()
    except (InstallError, OSError) as e:
        _show_partial_failure(plan, e)
        raise typer.Exit(1)
    _show(plan, dry_run=False)
    _notes(plan)


@agent_app.command("status")
def status_cmd(
    json_out: Annotated[Optional[Path], json_option("Write the report as JSON to this path.")] = None,
    workspace: Annotated[Optional[Path], typer.Option("--workspace", exists=True, file_okay=False, help="Inspect this project folder. Default: this folder.")] = None,
):
    """Show what's installed here and for your user, and what's out of date.

    Flags a server command that no longer exists (a rebuilt venv), a server
    or skill version that differs from this install, and tool calls from the
    last 7 days that ran past the tool timeout. Exit code 1 when anything is
    flagged. Runs no server command: versions come from the uvx pin or the
    files installed next to the command.

    Example:
      resurrector agent status
    """
    from resurrector.agent.install import HOST_NAMES, status

    report = status(workspace or Path.cwd())
    if json_out:
        emit_json(report, json_out, "Status")
        raise typer.Exit(1 if report["problems"] else 0)
    out.print(f"Resurrector {report['version']}: {escape(report['command'] or 'no installed command')}")
    for scope, hosts in report["scopes"].items():
        where = report["workspace"] if scope == "project" else "user"
        if not hosts:
            out.print(f"\n{escape(where)}: nothing installed")
            continue
        out.print(f"\n{escape(where)}:")
        for host, info in hosts.items():
            e = info["entry"]
            line = f"  {HOST_NAMES[host]}: "
            line += f"server {e['command']} ({e.get('version') or 'version unknown'})" if e else "no server entry"
            out.print(escape(line))
            if e and e.get("timeout_sec"):
                out.print(f"    tool timeout {e['timeout_sec']} s")
            for s in info["skills"]:
                what = f"{s['version']}" + (" (edited)" if s["edited"] else "") if s["managed"] else \
                    "(not written by agent install)"
                out.print(escape(f"    skill {s['name']} {what}"))
    if report["timeout_overruns"]:
        out.print("\nCalls past the tool timeout (last 7 days):")
        for r in report["timeout_overruns"]:
            what = "ran past the timeout" if r["over_timeout"] else "cancelled by the host near the timeout"
            out.print(escape(f"  {r['ts']} {r['tool']}: {r['seconds']} s, timeout {r['timeout_sec']} s, {what}. "
                             f"Fix: {r['fix']}"))
    if report["problems"]:
        out.print("\nProblems:")
        for p in report["problems"]:
            out.print("  [yellow]" + escape(p) + "[/yellow]")
        raise typer.Exit(1)
