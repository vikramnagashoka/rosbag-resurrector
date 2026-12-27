"""Optional checks using the installed LeRobot writer. Invoke pytest on this file explicitly."""

import json
from importlib import metadata

from mcap_ros2.writer import Writer
import pytest

from resurrector import BagFrame
from resurrector.core.lerobot_export import export_lerobot
from tests.fixtures.typed_bag import write_typed_bag, FLOAT, TEXT


@pytest.fixture(autouse=True)
def offline(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("HF_HUB_OFFLINE", "1")
    monkeypatch.setenv("HF_DATASETS_OFFLINE", "1")
    print(metadata.version("lerobot"))


def test_preserve_nonclock_fields_on_disk(tmp_path):
    path = tmp_path / "sensor.mcap"
    with Writer(str(path)) as writer:
        s = writer.register_msgdef(
            "lab_msgs/msg/Timing", "uint64 ticks\nuint8 timestamp_valid\nint32 timestamp_error\n"
        )
        for i in range(2):
            writer.write_message(
                "/clock",
                s,
                dict(ticks=100 + i, timestamp_valid=i, timestamp_error=4),
                log_time=1_700_000_000_000_000_000 + i * 10**9,
            )
    root = tmp_path / "timing"
    result = export_lerobot([BagFrame(path)], None, root, fps=1)
    info = json.loads((root / "meta" / "info.json").read_text())
    state = info["features"]["observation.state"]
    print("export result", result, "state", state)
    assert state["shape"] == [3]


@pytest.mark.parametrize("text_first", [True, False])
def test_optional_text_topic(tmp_path, text_first):
    def record(label, topics):
        path = tmp_path / (label + ".mcap")
        rows = [
            (i * 10**9, topic, {"data": "move" if topic == "/text" else float(i)})
            for i in range(2)
            for topic in topics
        ]
        return BagFrame(write_typed_bag(path, topics, rows))

    bags = [record("labeled", {"/arm": FLOAT, "/text": TEXT}), record("plain", {"/arm": FLOAT})]
    if not text_first:
        bags.reverse()
    out = tmp_path / "dataset"
    export_lerobot(bags, None, out, fps=1)
    info = json.loads((out / "meta" / "info.json").read_text())
    assert (info["total_episodes"], info["total_frames"]) == (2, 4)
