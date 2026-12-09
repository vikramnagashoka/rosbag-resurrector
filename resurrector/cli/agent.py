"""``resurrector agent install / uninstall / status``.

The work lives in :mod:`resurrector.agent.install`; this module is the
command line around it. Every command builds the full plan first, so a
refusal (an edited skill, a config that isn't plain JSON, a duplicate Codex
table) stops it before anything is written.
"""

from __future__ import annotations

import contextlib
import json
import sys
from pathlib import Path
from typing import Annotated, Optional

import typer
from rich.console import Console
from rich.markup import escape

agent_app = typer.Typer(
    help="Add Resurrector's MCP server and skills to Claude Code, Codex, Cursor or VS Code Copilot.",
    no_args_is_help=True,
    rich_markup_mode="markdown",
)
out = Console(soft_wrap=True, highlight=False)
err = Console(stderr=True, soft_wrap=True, highlight=False)

FOR_HELP = "Hosts: claude, codex, cursor, vscode (comma-separated or repeated). Default: the hosts this folder shows signs of."


def _json_dest(ctx: typer.Context, value: Optional[str]) -> Optional[str]:
    """``--json`` callback, the convention every ``--json`` option follows: with ``-`` the JSON is
    the only thing on stdout, so anything else the command prints goes to stderr."""
    if value == "-":
        saved = sys.stdout
        ctx.meta["resurrector_json_stdout"] = saved
        ctx.with_resource(contextlib.redirect_stdout(sys.stderr))
    return value


def _hosts(values: list[str] | None, detected: list[str], verb: str) -> list[str]:
    from resurrector.agent.install import HOSTS, InstallError, parse_hosts

    try:
        hosts = parse_hosts(values)
    except InstallError as e:
        err.print(escape(str(e)))
        raise typer.Exit(1)
    if hosts:
        return hosts
    if detected:
        return detected
    if sys.stdin.isatty() and sys.stdout.isatty():
        answer = typer.prompt(f"Which agent hosts should Resurrector {verb}? ({', '.join(HOSTS)})", default="claude")
        try:
            hosts = parse_hosts([answer])
        except InstallError as e:
            err.print(escape(str(e)))
            raise typer.Exit(1)
        if hosts:
            return hosts
    err.print(f"No agent host found here (.claude/, .codex/, .cursor/, .vscode/, CLAUDE.md, AGENTS.md). "
              f"Name one with --for {','.join(HOSTS)}.")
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


@agent_app.command("install")
def install_cmd(
    for_: Annotated[Optional[list[str]], typer.Option("--for", help=FOR_HELP)] = None,
    user: Annotated[bool, typer.Option("--user", help="Install for your user (every project) instead of this folder.")] = False,
    command: Annotated[str, typer.Option("--command", help="auto: this install's resurrector by full path (uvx when this copy runs from uv's cache). uvx: `uvx --from rosbag-resurrector==<this version>`.")] = "auto",
    allow: Annotated[Optional[list[Path]], typer.Option("--allow", help="A folder the tools may read bags from, besides home, temp and this folder. Repeatable; earlier ones are kept.")] = None,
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
    again updates everything and keeps earlier `--allow` folders,
    `--tool-timeout` and `--decoders`.
    """
    from resurrector.agent.install import InstallError, InstallOptions, detect_hosts, plan_install

    ws = Path.cwd()
    scope = "user" if user else "project"
    hosts = _hosts(for_, detect_hosts(ws, scope), "install into")
    opts = InstallOptions(workspace=ws, hosts=hosts, user=user, command=command, allow=list(allow or []),
                          decoders=list(decoders or []), tool_timeout=tool_timeout, bags=list(bags or []),
                          agents_md=agents_md, force=force)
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
        return
    try:
        plan.run()
    except (InstallError, OSError) as e:
        _show_partial_failure(plan, e)
        raise typer.Exit(1)
    _show(plan, dry_run=False)
    _notes(plan)
    if plan.actions:
        out.print("Restart the agent (or reload its MCP servers) to pick this up.")
    else:
        out.print("Already installed; nothing changed.")


def _show_partial_failure(plan, e: BaseException) -> None:
    err.print(f"[red]{escape(str(e))}[/red]")
    err.print("Run the same command again once that's fixed; it picks up from what's there.")


@agent_app.command("uninstall")
def uninstall_cmd(
    for_: Annotated[Optional[list[str]], typer.Option("--for", help="Hosts to remove from. Default: every host Resurrector is installed in here.")] = None,
    user: Annotated[bool, typer.Option("--user", help="Remove the user-scope install instead of this folder's.")] = False,
    force: Annotated[bool, typer.Option("--force", help="Also remove skills that were edited after install.")] = False,
    print_only: Annotated[bool, typer.Option("--print", help="Show what would be removed and remove nothing.")] = False,
):
    """Remove the server entries and skills `agent install` wrote, and nothing else.

    A `resurrector` server entry written by hand stays where it is.
    """
    from resurrector.agent.install import InstallError, UninstallOptions, parse_hosts, plan_uninstall, present_hosts

    ws = Path.cwd()
    scope = "user" if user else "project"
    try:
        hosts = parse_hosts(for_) or present_hosts(ws, scope)
    except InstallError as e:
        err.print(escape(str(e)))
        raise typer.Exit(1)
    plan = plan_uninstall(UninstallOptions(workspace=ws, hosts=hosts, user=user, force=force))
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
    ctx: typer.Context,
    json_out: Annotated[Optional[str], typer.Option("--json", callback=_json_dest, help="Write the report as JSON to this path. Pass - to print the JSON on stdout, with everything else on stderr.")] = None,
):
    """Show what's installed here and for your user, and what's out of date.

    Flags a server command that no longer exists (a rebuilt venv), a server
    or skill version that differs from this install, and tool calls from the
    last 7 days that ran past the tool timeout. Exit code 1 when anything is
    flagged. Runs no server command: versions come from the uvx pin or the
    files installed next to the command.
    """
    from resurrector.agent.install import HOST_NAMES, status

    report = status(Path.cwd())
    if json_out:
        text = json.dumps(report, indent=2) + "\n"
        if json_out == "-":
            stdout = ctx.meta.get("resurrector_json_stdout", sys.stdout)
            stdout.write(text)
            stdout.flush()
        else:
            Path(json_out).write_text(text, encoding="utf-8")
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
                out.print(escape(f"    skill {s['name']} {s['version']}" + (" (edited)" if s["edited"] else "")))
    if report["timeout_overruns"]:
        out.print("\nCalls past the tool timeout (last 7 days):")
        for r in report["timeout_overruns"]:
            what = "ran past the timeout" if r["over_timeout"] else "cancelled by the host"
            out.print(escape(f"  {r['ts']} {r['tool']}: {r['seconds']} s, timeout {r['timeout_sec']} s, {what}. "
                             f"Fix: {r['fix']}"))
    if report["problems"]:
        out.print("\nProblems:")
        for p in report["problems"]:
            out.print("  [yellow]" + escape(p) + "[/yellow]")
        raise typer.Exit(1)
