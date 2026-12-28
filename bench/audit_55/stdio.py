"""Ask a fresh MCP server for the same counter event with and without a time limit."""

import asyncio
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from mcp import Client
from mcp.client.stdio import StdioServerParameters, stdio_client

from test_signal_delta import recording


async def check(root: Path):
    bag = recording(root / "drive.mcap", [100_000_001, 100_000_002, 100_000_003, 2**63], "uint64")
    params = StdioServerParameters(
        command=sys.executable, args=["-m", "resurrector", "mcp", "--out", str(root / "out")],
        env={**os.environ, "RESURRECTOR_HOME": str(root / "home"), "RESURRECTOR_ALLOWED_ROOTS": str(root)},
        cwd=root,
    )
    starts = []
    async with Client(stdio_client(params)) as client:
        for window in ({}, {"end": 2.9}):
            args = {"bag": str(bag), "topic": "/t", "where": "n*n > 10000000200000000", **window}
            result = await client.call_tool("find_events", args)
            assert not result.is_error, result.content
            events = result.structured_content["events"]
            print(window, events)
            starts.append([(e["start_sec"], e["end_sec"]) for e in events])
    assert starts == [[(0, 3)], [(0, 2)]]


if __name__ == "__main__":
    with TemporaryDirectory() as temp:
        asyncio.run(check(Path(temp)))
