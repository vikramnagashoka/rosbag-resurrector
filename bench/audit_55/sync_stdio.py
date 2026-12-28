"""Compare the MCP sync preview, saved table and export using sub-millisecond limits."""

import asyncio
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl
from mcap_ros2.writer import Writer
from mcp import Client
from mcp.client.stdio import StdioServerParameters, stdio_client
from polars.testing import assert_frame_equal


def make_drive(path):
    """Each command is one or two nanoseconds after a wheel reading."""
    with Writer(str(path)) as writer:
        schema = writer.register_msgdef("std_msgs/msg/Int32", "int32 data\n")
        for i in range(4):
            at = 1_750_000_000_000_000_123 + i * 100_000_000
            after = at + 1 + i % 2
            writer.write_message("/wheel", schema, {"data": 100 + i}, log_time=at, publish_time=at)
            for value in (-1, 10 + i):
                writer.write_message("/cmd", schema, {"data": value}, log_time=after, publish_time=after)


async def check(root):
    path = root / "drive.mcap"
    make_drive(path)
    params = StdioServerParameters(
        command=sys.executable, args=["-m", "resurrector", "mcp", "--out", str(root / "out")],
        env={**os.environ, "RESURRECTOR_HOME": str(root / "home"), "RESURRECTOR_ALLOWED_ROOTS": str(root)},
        cwd=root,
    )
    args = {"bag": str(path), "topics": ["/cmd", "/wheel"]}
    async with Client(stdio_client(params)) as client:
        for limit, matched in [(0.0000019, 2), (0.000002, 4), ("no limit", 4)]:
            settings = {"anchor": "/wheel", "method": "nearest", "tolerance_ms": limit}
            sync = await client.call_tool("sync_topics", {**args, **settings})
            export = await client.call_tool("export", {**args, "format": "parquet", "sync": settings})
            for result in (sync, export):
                assert not result.is_error, result.content
            a, b = sync.structured_content, export.structured_content
            first = pl.read_parquet(a["path"])
            [saved] = Path(b["path"]).rglob("*.parquet")
            assert_frame_equal(first, pl.read_parquet(saved))
            want = [10, 11, 12, 13] if matched == 4 else [10, None, 12, None]
            values = first["cmd__data"].fill_nan(None).to_list()
            print(limit, values, a["match_rate"], b["sync"])
            assert first["wheel__data"].to_list() == [100, 101, 102, 103]
            assert values == want
            assert [row["cmd__data"] for row in a["preview"]] == want
            assert a["rows"] == 4 and a["match_rate"]["cmd"] == matched / 4
            assert all(a[key] == b["sync"][key] == value for key, value in settings.items())


if __name__ == "__main__":
    with TemporaryDirectory() as temp:
        asyncio.run(check(Path(temp)))
