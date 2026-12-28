"""Rich console output formatting for the CLI."""

from __future__ import annotations

from typing import Any

from rich.markup import escape
from rich.panel import Panel
from rich.text import Text
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, TaskProgressColumn

from resurrector.cli.console import Console, Table
from resurrector.core.bag_diff import RATE_CHANGE, BagDiff
from resurrector.core.bag_text import length_text, rate_text, rates_apart, short_names
from resurrector.ingest.health_check import BagHealthReport, HealthIssue, Severity, TopicHealth
from resurrector.ingest.parser import BagMetadata

console = Console()


def format_size(size_bytes: int) -> str:
    """Format byte size to human-readable string."""
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size_bytes < 1024:
            return f"{size_bytes:.1f} {unit}"
        size_bytes /= 1024
    return f"{size_bytes:.1f} PB"


def health_badge(score: int | None) -> Text:
    """Create a colored health score badge."""
    if score is None:
        return Text(" ? ", style="bold white on red")
    if score >= 90:
        return Text(f" {score}/100 ", style="bold white on green")
    elif score >= 70:
        return Text(f" {score}/100 ", style="bold black on yellow")
    elif score >= 50:
        return Text(f" {score}/100 ", style="bold white on dark_orange")
    else:
        return Text(f" {score}/100 ", style="bold white on red")


def topic_health_icon(th: TopicHealth | None, short: bool = False) -> str:
    """A topic's health for a table cell. ``short``: a bad score without its word."""
    if th is None:
        return "?"
    color = {"EMPTY": "dim", "OK": "green", "WARN": "yellow"}.get(th.state.partition("(")[0], "red")
    return f"[{color}]{th.score if short and '(' in th.state else th.state}[/{color}]"


def severity_style(severity: Severity) -> str:
    """Return a Rich style for a severity level."""
    return {
        Severity.INFO: "dim",
        Severity.WARNING: "yellow",
        Severity.ERROR: "red",
        Severity.CRITICAL: "bold red",
    }.get(severity, "")


def panel(content: Any, title: str) -> Panel:
    """A header box: as wide as the terminal, or as its text when nobody is looking."""
    return Panel(content, title=title, border_style="blue", expand=console.to_terminal)


def print_bag_info(metadata: BagMetadata, health: BagHealthReport, file_size: int, name: str | None = None):
    """Print a formatted bag info summary, under ``name`` when it isn't the file's own."""
    # Header
    console.print()
    console.print(panel(
        f"[bold]{escape(name or metadata.path.name)}[/bold]\n"
        f"Health: {_score_text(health.score)} | "
        f"Duration: [cyan]{length_text(metadata.duration_sec)}[/cyan] | "
        f"Size: [cyan]{format_size(file_size)}[/cyan] | "
        f"Topics: [cyan]{len(metadata.topics)}[/cyan] | "
        f"Messages: [cyan]{metadata.message_count:,}[/cyan]",
        title="RosBag Resurrector",
    ))

    # Topics table
    table = Table(title="Topics", show_header=True, header_style="bold")
    # A narrow terminal wraps the names; the numbers and the score never shrink.
    table.add_column("Topic", style="cyan")
    table.add_column("Type", style="dim")
    table.add_column("Count", justify="right", no_wrap=True)
    table.add_column("Freq (Hz)", justify="right", no_wrap=True)
    table.add_column("Health", justify="center", no_wrap=True)

    for topic in metadata.topics:
        freq = rate_text(topic.frequency_hz) if topic.frequency_hz else "?"
        th = health.topic_scores.get(topic.name)
        health_str = topic_health_icon(th)
        table.add_row(
            escape(topic.name),
            escape(topic.types),
            f"{topic.message_count:,}",
            freq,
            health_str,
        )

    console.print(table)


def print_health_report(health: BagHealthReport, bag_name: str):
    """Print a detailed health report."""
    console.print()
    console.print(panel(
        f"Health Score: {_score_text(health.score)}",
        title=f"Health Report — {escape(bag_name)}",
    ))

    if not health.issues:
        console.print("[green]No issues detected. All checks passed.[/green]")
        return

    # Topics that recorded nothing go on one line: a robot stack has dozens.
    empty = sorted(t for t, th in health.topic_scores.items() if th.empty)
    issues = [i for i in health.issues_by_check() if i.topic not in empty]
    if issues:
        _print_issues(issues)
        if len(health.issues) - len(empty) > len(issues):
            console.print("[dim]One row per topic and check. --json lists every issue.[/dim]")
    else:
        console.print("[green]No issues detected. All checks passed.[/green]")
    if empty:
        console.print(f"[dim]Recorded no messages ({len(empty)} of {len(health.topic_scores)} topics): "
                      f"{escape(', '.join(empty))}[/dim]")

    # Recommendations
    if health.recommendations:
        console.print()
        console.print("[bold]Recommendations:[/bold]")
        for rec in health.recommendations:
            console.print(f"  [dim]-[/dim] {escape(rec)}")

    if not health.topic_scores:
        return
    # Per-topic breakdown
    console.print()
    topic_table = Table(title="Per-Topic Scores", show_header=True, header_style="bold")
    topic_table.add_column("Topic", style="cyan")
    topic_table.add_column("Score", justify="center", no_wrap=True)
    topic_table.add_column("Issues", justify="right", no_wrap=True)

    for topic, th in sorted(health.topic_scores.items()):
        topic_table.add_row(
            escape(topic),
            "[dim]-[/dim]" if th.empty else _score_text(th.score),
            str(len(th.issues)),
        )

    console.print(topic_table)


def _print_issues(issues: list[HealthIssue]):
    """One row per topic and check. Times are from the bag's start."""
    table = Table(title="Issues", show_header=True, header_style="bold")
    table.add_column("Severity", justify="center", no_wrap=True)
    table.add_column("Topic", style="cyan", ratio=2)
    table.add_column("What was found", ratio=3)

    for issue in issues:
        table.add_row(
            Text(issue.severity.value.upper(), style=severity_style(issue.severity)),
            Text(issue.topic or "-"),
            Text.assemble((f"{issue.check_name}: ", "dim"), issue.message),
        )

    console.print(table)


def print_bag_list(bags: list[dict[str, Any]]):
    """Print a table of indexed bags.

    A terminal gets the shortest name that tells each bag apart from the
    others; a pipe gets full paths. A bag whose file is gone (``missing``) or
    isn't the one that was scanned (``changed``) shows that instead of the
    score it had, and part of a recording (``missing_part``) shows it beside.
    """
    if not bags:
        console.print("[dim]No bags found.[/dim]")
        return

    table = Table(title="Indexed Bags", show_header=True, header_style="bold")
    table.add_column("ID", justify="right", style="dim", no_wrap=True)
    table.add_column("Path", style="cyan")
    table.add_column("Duration", justify="right", no_wrap=True)
    table.add_column("Size", justify="right", no_wrap=True)
    table.add_column("Topics", justify="right", no_wrap=True)
    table.add_column("Health", justify="center", no_wrap=True)
    table.add_column("Tags", style="dim")

    names = short_names(b["path"] for b in bags) if console.to_terminal else {}
    for bag in bags:
        score = bag.get("health_score")
        health = _score_text(score) if score is not None and score >= 0 else (
            "[red]damaged[/red]" if bag.get("damage") else "[dim]?[/dim]")
        if bag.get("missing_part"):
            health += " [red]incomplete[/red]"
        table.add_row(
            str(bag["id"]),
            escape(names.get(bag["path"], bag["path"])),
            length_text(bag['duration_sec']) if bag.get("duration_sec") else "?",
            format_size(bag.get("size_bytes") or 0),
            str(len(bag.get("topics", []))),
            "[red]missing[/red]" if bag.get("missing") else "[yellow]changed[/yellow]" if bag.get("changed") else health,
            escape(", ".join(f"{t['key']}:{t['value']}" for t in bag.get("tags", []))) or "-",
        )

    console.print(table)


def print_diff(meta1: BagMetadata, meta2: BagMetadata, diff: BagDiff):
    """Print a side-by-side comparison of two bags, then what changed."""
    names = short_names([meta1.path, meta2.path])
    name1, name2 = (escape(names[str(m.path)]) for m in (meta1, meta2))
    table = Table(title="Bag Comparison", show_header=True, header_style="bold")
    table.add_column("Property", style="bold", no_wrap=True)
    table.add_column(name1, style="cyan")
    table.add_column(name2, style="green")

    table.add_row("Duration", length_text(meta1.duration_sec), length_text(meta2.duration_sec))
    table.add_row("Messages", f"{meta1.message_count:,}", f"{meta2.message_count:,}")
    table.add_row("Topics", str(len(meta1.topics)), str(len(meta2.topics)))

    console.print(table)

    if shared := diff.shared_topics:
        console.print(f"\n[bold]Shared topics ({len(shared)}):[/bold]")
        topic_table = Table(show_header=True, header_style="bold")
        topic_table.add_column("Topic", style="cyan")
        topic_table.add_column(f"Count ({name1})", justify="right")
        topic_table.add_column(f"Count ({name2})", justify="right")
        topic_table.add_column(f"Hz ({name1})", justify="right")
        topic_table.add_column(f"Hz ({name2})", justify="right")
        for t in shared:
            a, b = t.rate_a_hz, t.rate_b_hz
            rates = rates_apart(a, b) if a and b and a != b else ("-" if r is None else rate_text(r) for r in (a, b))
            topic_table.add_row(escape(t.topic), f"{t.count_a:,}", f"{t.count_b:,}", *rates)
        console.print(topic_table)

    for name, only in ((name1, diff.topics_removed), (name2, diff.topics_added)):
        if only:
            console.print(f"\n[yellow]Only in {name}:[/yellow] {escape(', '.join(only))}")
    if diff.topic_changes:
        console.print(f"\n[bold]Changed topics ({len({c.topic for c in diff.topic_changes})}):[/bold]")
        for c in diff.topic_changes:
            console.print(f"  [cyan]{escape(c.topic)}[/cyan]  {escape(c.detail)}", highlight=False)
    if not diff.has_changes:
        console.print("\n[green]No changes: the same topics, types and message counts, "
                      f"and rates less than {RATE_CHANGE:.0%} apart.[/green]")


def _score_text(score: int | None) -> str:
    """Format a score with color."""
    if score is None:
        return "[dim]?[/dim]"
    if score >= 90:
        return f"[green]{score}/100[/green]"
    elif score >= 70:
        return f"[yellow]{score}/100[/yellow]"
    else:
        return f"[red]{score}/100[/red]"


def create_progress() -> Progress:
    """Create a Rich progress bar for scanning/processing."""
    return Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TaskProgressColumn(),
        console=console,
    )
