#!/usr/bin/env python3
"""Memory that syncing topics of over 1M messages adds: the CHANGELOG's table.

    PY=~/.venvs/resurrector/bin/python
    $PY bench/sync_memory.py make /tmp/four_imus.mcap   # 175 MB, about a minute
    $PY bench/sync_memory.py run /tmp/four_imus.mcap    # prints one line per case

The bag has four 1 kHz ``sensor_msgs/Imu`` topics of 1,050,000 messages each,
at slightly different phases. ``run`` measures the ``resurrector`` that the
interpreter imports, so run it from a venv with v0.9.0 for the older column.
Each case syncs the four topics (nearest, 50 ms) in a fresh process. The number
is that process's highest memory (``ru_maxrss``) less what it held after its
imports and opening the bag.
"""

from __future__ import annotations

import json
import resource
import subprocess
import sys
import tempfile
import time
from pathlib import Path

TOPICS = [f"/imu_{i}" for i in range(4)]
MESSAGES = 1_050_000
T0 = 1_700_000_000_000_000_000
CASES = {"iter_synchronize": None, "Parquet": "parquet", "HDF5": "hdf5", "Zarr": "zarr"}


def make(path: Path) -> None:
    from mcap.writer import Writer

    from resurrector.demo.sample_bag import SCHEMAS, _encode_imu_message

    imu = SCHEMAS["sensor_msgs/msg/Imu"]
    with path.open("wb") as f:
        writer = Writer(f)
        writer.start(profile="ros2", library="bench/sync_memory.py")
        schema = writer.register_schema(name="sensor_msgs/msg/Imu", encoding=imu["encoding"], data=imu["data"].encode())
        channels = [writer.register_channel(topic=t, message_encoding="cdr", schema_id=schema) for t in TOPICS]
        for i in range(MESSAGES):
            for k, channel in enumerate(channels):
                t = T0 + i * 1_000_000 + k * 100_000
                x = (i % 5000) / 5000 + k
                data = _encode_imu_message(t // 10**9, t % 10**9, x, -x, 9.81, x / 2, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0)
                writer.add_message(channel_id=channel, log_time=t, publish_time=t, sequence=i, data=data)
        writer.finish()


def peak_mb() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1e6 if sys.platform == "darwin" else 1e3)


def case(path: str, name: str) -> None:
    """One case, in this process; prints its result as JSON."""
    from resurrector import BagFrame
    from resurrector.core.sync import iter_synchronize

    bf = BagFrame(path)
    views = {t: bf[t] for t in TOPICS}
    before, start = peak_mb(), time.monotonic()
    if CASES[name] is None:
        rows = sum(len(chunk) for chunk in iter_synchronize(views, method="nearest", tolerance_ms=50))
    else:
        with tempfile.TemporaryDirectory() as out:
            bf.export(topics=TOPICS, format=CASES[name], output=out, sync=True)
        rows = None
    print(json.dumps({"mb": peak_mb() - before, "sec": time.monotonic() - start, "rows": rows}))


def run(path: str) -> None:
    from importlib.metadata import version

    print(f"rosbag-resurrector {version('rosbag-resurrector')}, Python {sys.version.split()[0]}")
    for name in CASES:
        done = subprocess.run([sys.executable, __file__, "case", path, name], capture_output=True, text=True)
        if done.returncode:
            print(f"{name}: failed: {(done.stderr.strip().splitlines() or ['?'])[-1]}")
            continue
        result = json.loads(done.stdout.splitlines()[-1])
        print(f"{name}: {result['mb']:,.0f} MB, {result['sec']:.0f} s")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] in ("make", "run"):
        make(Path(sys.argv[2])) if sys.argv[1] == "make" else run(sys.argv[2])
    elif len(sys.argv) == 4 and sys.argv[1] == "case":
        case(sys.argv[2], sys.argv[3])
    else:
        sys.exit(__doc__)
