"""An export of several splits or bags runs the same readers and writers for
each: what they log says which one it is about."""

from __future__ import annotations

import logging
import re
import sys
from pathlib import Path

import pytest

from resurrector.core.bag_frame import BagFrame
from tests.fixtures.rlds import fake_tensorflow
from tests.fixtures.typed_bag import FLOAT, T0, write_typed_bag

MS = 1_000_000
TOPICS = ["/fast", "/stops", "/one", "/none", "/tick", "/count"]
NUMBERS = ["/fast", "/none"]


def _bag(path: Path, stops: int) -> Path:
    """10 s: /stops ends early, /one has one message, /none has none, /tick no
    fields, /count numbers past 2^53, and every 40th of /fast is cut short."""
    from mcap.reader import make_reader
    from mcap.writer import Writer

    messages = [
        *((i * 50 * MS, "/fast", {"data": float(i)}) for i in range(200)),
        *((i * 50 * MS, "/stops", {"data": float(i)}) for i in range(stops)),
        *((i * 100 * MS, "/count", {"data": 2**60 + i}) for i in range(100)),
        (4_000 * MS, "/one", {"data": 1.0}),
    ]
    whole = write_typed_bag(path.with_suffix(".whole"), {
        **dict.fromkeys(["/fast", "/stops", "/one", "/none"], FLOAT),
        "/count": ("std_msgs/msg/Int64", "int64 data\n")}, messages)
    with open(whole, "rb") as src, open(path, "wb") as dst:
        reader, writer, n = make_reader(src), Writer(dst), 0
        writer.start()
        summary = reader.get_summary()
        for s in summary.schemas.values():
            writer.register_schema(name=s.name, encoding=s.encoding, data=s.data)
        ids = {c.id: writer.register_channel(c.topic, c.message_encoding, c.schema_id, c.metadata)
               for c in summary.channels.values()}
        for _, channel, m in reader.iter_messages():
            n += channel.topic == "/fast"
            cut = channel.topic == "/fast" and n % 40 == 0
            writer.add_message(ids[channel.id], m.log_time, m.data[:6] if cut else m.data, m.publish_time)
        # The oldest mcap-ros2-support can't write a type without fields.
        empty = writer.register_schema(name="std_msgs/msg/Empty", encoding="ros2msg", data=b"")
        tick = writer.register_channel("/tick", "cdr", empty)
        for at in (1, 9):
            writer.add_message(tick, T0 + at * 1000 * MS, b"\0\1\0\0\0", T0 + at * 1000 * MS)
        writer.finish()
    whole.unlink()
    return path


def _split(format, topics=TOPICS, **settings):
    def job(bags, out):
        BagFrame(bags[0]).export(topics, format=format, output=str(out), split={"a": 0.5, "b": 0.5}, **settings)
    return job


def _dataset(format, topics=TOPICS, **sync):
    def job(bags, out):
        from resurrector.core.dataset import BagRef, DatasetManager, SyncConfig

        manager = DatasetManager(out.parent / "index.db")
        manager.create("ds")
        manager.create_version("ds", "v1", bag_refs=[BagRef(path=str(b)) for b in bags], topics=topics,
                               sync_config=SyncConfig(**sync) if sync else None, export_format=format)
        manager.export_version("ds", "v1", output_dir=str(out))
    return job


def _overlay(bags, out):
    from resurrector.core.cross_bag import align_bags_by_offset

    align_bags_by_offset(bags, "/fast")


def _lines(bags, out):
    from resurrector.core.cross_bag import series_of_bags

    series_of_bags(bags, "/fast")


def _difference(bags, out):
    from resurrector.core.cross_bag import difference_of_bags

    difference_of_bags(*bags, "/fast", "data")


def _joined(bags, out):
    from resurrector.core.concatenated import concatenate_bags

    concatenate_bags(bags)["/fast"].to_polars()


def _joined_messages(bags, out):
    from resurrector.core.concatenated import concatenate_bags

    assert len(list(concatenate_bags(bags).iter_messages("/fast"))) == 400


DAMAGED = "failed to decode"
HOLD = {"method": "sample_and_hold", "anchor": "/fast"}
LINES = {"method": "interpolate", "anchor": "/fast"}
JOBS = {
    # job: (what does it, what it has to say of the parts)
    "split": (_split("numpy"), {"a": [DAMAGED, "Topic '/none' has no", "count: column 'data' has integers"],
                                "b": [DAMAGED, "Topic '/one' has no", "Topic '/stops' has no"]}),
    "split, held": (_split("parquet", sync=True, sync_method="sample_and_hold", sync_anchor="/fast"), {
        "a": ["after the last message of /one", "/none has no", "/tick: the messages have no fields"],
        "b": ["/one has no messages in this range", "/stops has no messages in this range", "/count has integers"]}),
    "split, interpolated": (_split("csv", sync=True, sync_method="interpolate", sync_anchor="/fast"), {
        "a": ["/one has one message in this range"], "b": ["/tick has one message in this range"]}),
    "split, RLDS": (_split("rlds", sync=True, sync_method="sample_and_hold", sync_anchor="/fast"), {
        "a": [DAMAGED, "after the last message of /one"], "b": [DAMAGED, "/one has no messages in this range"]}),
    "split, LeRobot": (_split("lerobot", NUMBERS), {"a": [DAMAGED, "Topic /none has no"], "b": [DAMAGED, "Topic /none has no"]}),
    "dataset": (_dataset("hdf5"), {"e": [DAMAGED, "Topic '/none' has no"], "g": [DAMAGED, "count: column 'data' has integers"]}),
    "dataset, held": (_dataset("parquet", **HOLD), {
        "e": ["after the last message of /stops"], "g": ["after the last message of /stops", "/none has no"]}),
    "dataset, interpolated": (_dataset("hdf5", **LINES), {
        "e": ["/one has one message"], "g": ["/one has one message", "/count has integers"]}),
    "dataset, RLDS": (_dataset("rlds"), {"e": [DAMAGED], "g": [DAMAGED]}),
    "dataset, RLDS, held": (_dataset("rlds", **HOLD), {
        "e": ["after the last message of /stops"], "g": [DAMAGED, "after the last message of /stops"]}),
    "dataset, LeRobot": (_dataset("lerobot", NUMBERS), {"e": [DAMAGED, "Topic /none has no"], "g": [DAMAGED, "Topic /none has no"]}),
    "overlay": (_overlay, {"e": [DAMAGED], "g": [DAMAGED]}),
    "lines": (_lines, {"e": [DAMAGED], "g": [DAMAGED]}),
    "difference": (_difference, {"e": [DAMAGED], "g": [DAMAGED]}),
    "joined": (_joined, {"e": [DAMAGED], "g": [DAMAGED]}),
    "joined messages": (_joined_messages, {"e": [DAMAGED], "g": [DAMAGED]}),
}
NAMED = re.compile(r"(?:Split '(\w)'|(\w)(?:\.mcap)?): |(\w)\.mcap has ")
OF_ALL = "Topic '/none' has no messages in the exported range; no dataset written for it"


@pytest.mark.parametrize("name", JOBS)
def test_what_is_logged_names_the_part(name, tmp_path, monkeypatch, caplog):
    if "LeRobot" in name:
        pytest.importorskip("lerobot")
    elif "RLDS" in name:
        monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())
    job, said = JOBS[name]
    bags = [_bag(tmp_path / "e.mcap", 100), _bag(tmp_path / "g.mcap", 30)]
    with caplog.at_level(logging.WARNING, "resurrector"):
        job(bags, tmp_path / "out")
    found: dict[str, list[str]] = {}
    for record in caplog.records:
        text = record.getMessage()
        part = NAMED.match(text)
        assert part or text == OF_ALL, f"which one? {text}"
        if part:
            found.setdefault(part[part.lastindex], []).append(text)
    assert found.keys() == said.keys()
    for part, expected in said.items():
        for text in expected:
            assert any(text in line for line in found[part]), (part, text, found[part])


def test_one_bag_needs_no_name(tmp_path, caplog):
    bag = _bag(tmp_path / "e.mcap", 100)
    with caplog.at_level(logging.WARNING, "resurrector"):
        _dataset("parquet", **HOLD)([bag], tmp_path / "out")
        _overlay([bag], None)
    assert len(caplog.records) > 5
    assert not [r.getMessage() for r in caplog.records if NAMED.match(r.getMessage())]


def test_a_page_names_the_bag_of_what_didnt_decode(tmp_path):
    """The dashboard's notes on a dataset's export: a count for each bag."""
    from resurrector.agent.tools import CoreNotes

    bags = [_bag(tmp_path / "e.mcap", 100), _bag(tmp_path / "g.mcap", 30)]
    with CoreNotes() as said:
        _dataset("parquet", **HOLD)(bags, tmp_path / "out")
    notes = said.notes({"skipped_topics": []})
    for bag in bags:
        assert any(n.startswith(f"5 messages of type std_msgs/msg/Float64 in {bag.name} failed to decode") for n in notes)
    assert len(notes) == len({n.casefold() for n in notes}) and not any("CDR parse error" in n for n in notes)
