"""Agent tools: the same tools a coding agent gets, from Python and over MCP.

``resurrector agent install`` gives Claude Code, Codex, Cursor or VS Code
Copilot thirteen tools through an MCP server (``resurrector mcp``). This
script calls them two ways:

1. Directly from Python with ``resurrector.agent.tools.call``, the one
   implementation behind every surface.
2. Through MCP with ``mcp.Client``: first in-process, then against
   ``resurrector mcp`` started as a subprocess over stdio, which is what an
   agent host does.

Run:
    python examples/27_agent_tools.py

What you'll see:
  1. bag_summary, health_check, topic_stats, read_series and find_events
     results, each with its size in bytes (every result stays under 24 KB of
     JSON), and a capped list that says how to get the rest
  2. An error as data: a bad expression comes back with a code and a hint
  3. The tool and prompt lists and a call over MCP, in-process
  4. The same over stdio, against ``resurrector mcp`` as a subprocess
"""

from __future__ import annotations

import asyncio
import json
import os
import sys

from _common import ensure_bag, ensure_output_dir, header, section

from resurrector.agent import budget, tools


def size(result: dict) -> str:
    return f"{len(json.dumps(result)):,} B (budget {budget.max_bytes():,} B)"


def from_python(bag: str, out: str) -> None:
    section("1. Tools from Python: resurrector.agent.tools.call")
    ctx = tools.make_context(out)

    summary = tools.call("bag_summary", {"bag": bag}, ctx)
    print(f"  bag_summary: {len(summary['topics'])} topics, "
          f"{summary['duration_sec']:.1f} s, {size(summary)}")
    for t in summary["topics"][:4]:
        print(f"    {t['topic']:<20} {t['type']:<32} {t['count']:>5} msgs  {t['rate_hz']:.0f} Hz")

    health = tools.call("health_check", {"bag": bag}, ctx)
    print(f"  health_check: score {health['score']}, {health['issues_total']} issues, {size(health)}")

    stats = tools.call("topic_stats", {"bag": bag, "topic": "/imu/data",
                                       "fields": ["linear_acceleration.z"]}, ctx)
    z = stats["fields"]["linear_acceleration.z"]
    print(f"  topic_stats: /imu/data at {stats['rate_hz']:.0f} Hz, linear_acceleration.z "
          f"mean {z['mean']:.3f} std {z['std']:.3f}, {size(stats)}")

    # Over the whole bag, read_series returns a min/max envelope sized by
    # max_points; a short window returns the raw samples.
    whole = tools.call("read_series", {
        "bag": bag, "topic": "/imu/data", "fields": ["linear_acceleration.z"], "max_points": 50,
    }, ctx)
    print(f"  read_series, whole bag: {whole['kind']}, {len(whole['columns']['count'])} buckets "
          f"of {whole['bucket_sec']:.2f} s, {size(whole)}")
    window = tools.call("read_series", {
        "bag": bag, "topic": "/imu/data", "fields": ["linear_acceleration.z"], "start": 1.0, "end": 1.05,
    }, ctx)
    print(f"  read_series, 1.00-1.05 s: {window['kind']}, {len(window['columns']['t_sec'])} samples, {size(window)}")

    # Lists are capped; a capped list says so, with the total and how to get the rest.
    threshold = round(z["mean"] + z["std"], 3)
    query = {
        "bag": bag, "topic": "/imu/data", "where": f"linear_acceleration.z > {threshold}", "limit": 5,
    }
    events = tools.call("find_events", query, ctx)
    print(f"  find_events: {len(events['events'])} of {events['events_total']} intervals where "
          f"linear_acceleration.z > {threshold}, {size(events)}")
    for e in events["events"][:3]:
        print(f"    {e['start_sec']:.3f} s to {e['end_sec']:.3f} s")
    if events.get("events_truncated"):
        print(f"    {events['events_hint']}")
        # Keep the original window. Two events can share one timestamp.
        page = tools.call("find_events", {**query, "offset": len(events["events"])}, ctx)
        print(f"    Read {len(page['events'])} more intervals at offset {page['offset']}.")

    section("2. Errors come back as data, with a code and a hint")
    bad = tools.call("find_events", {"bag": bag, "topic": "/imu/data", "where": "open('x')"}, ctx)
    print(f"  code: {bad['error']['code']}")
    print(f"  message: {bad['error']['message']}")
    print(f"  hint: {bad['error']['hint']}")


async def over_mcp(bag: str, out: str) -> None:
    from mcp import Client
    from mcp.client.stdio import StdioServerParameters, stdio_client

    from resurrector.agent.server import build_server

    section("3. The same tools over MCP, in-process")
    async with Client(build_server(out)) as client:
        listed = (await client.list_tools()).tools
        read_only = sum(1 for t in listed if t.annotations.read_only_hint)
        print(f"  {len(listed)} tools ({read_only} read-only): {', '.join(sorted(t.name for t in listed))}")
        prompts = (await client.list_prompts()).prompts
        print(f"  {len(prompts)} prompts (one per skill): {', '.join(p.name for p in prompts)}")
        result = await client.call_tool("bag_summary", {"bag": bag})
        data = json.loads(result.content[0].text)
        print(f"  call_tool bag_summary: {len(data['topics'])} topics")

    section("4. resurrector mcp over stdio, as an agent host starts it")
    # `python -m resurrector.cli.main` is the `resurrector` console script of
    # the install running this file. Hosts get the full path to `resurrector`
    # instead (agent install writes it).
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "resurrector.cli.main", "mcp", "--out", out],
        env={**os.environ},
    )
    with open(os.devnull, "w") as errlog:  # the server logs to stderr
        async with Client(stdio_client(params, errlog=errlog)) as client:
            listed = (await client.list_tools()).tools
            result = await client.call_tool("health_check", {"bag": bag})
            data = json.loads(result.content[0].text)
            print(f"  {len(listed)} tools over stdio; health_check score {data['score']}")


def main() -> None:
    header("27 — v0.10.0: agent tools from Python and over MCP")
    out = ensure_output_dir()
    bag = str(ensure_bag(out / "agent_tools_demo.mcap", duration_sec=5.0))
    agent_out = str(out / "agent_out")

    from_python(bag, agent_out)
    asyncio.run(over_mcp(bag, agent_out))

    print(
        "\n  Same results from a shell: resurrector tool bag_summary --bag <bag>\n"
        "  Add the tools to your agent: resurrector agent install (see README, \"Use with your agent\").\n"
    )


if __name__ == "__main__":
    main()
