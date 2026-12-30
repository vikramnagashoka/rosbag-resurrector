"""An action is checked where the dataset has rows. A command's messages after
the last frame refused an export they aren't in, and numbers only there made a
dataset without an action, or with NaN for it in each step, a success."""

from __future__ import annotations

import logging
import math
import random
import re
import struct
from contextlib import closing, nullcontext
from pathlib import Path

import polars as pl
import pytest
from fastapi.testclient import TestClient
from mcap_ros2.writer import Writer

from resurrector.agent import tools
from resurrector.core import rows_taken
from resurrector.core.bag_frame import BagFrame
from resurrector.core.concatenated import concatenate_bags
from resurrector.core.dataset import BagRef, DatasetManager, SyncConfig
from resurrector.core.exceptions import EpisodeMismatchError, NotAnActionError
from resurrector.core.export import Exporter, synced_chunks
from resurrector.core.lerobot_export import _plan_episode, export_lerobot
from resurrector.core.output_folder import read_listing
from resurrector.core.rows_taken import EpisodeRows, Rows, _times as times
from resurrector.core.splits import split_export
from resurrector.dashboard.api import app
from tests.fixtures.rlds import read_rlds
from tests.fixtures.typed_bag import T0, write_typed_bag
from tests.fixtures.undecodable_bag import GIZMO_IDL, GIZMO_TYPE
from tests.test_action_topics import (  # noqa: F401  (two are fixtures)
    HEADER, MULTI, SITES, _writers, action_of, fake_lerobot, layout, made, run_cli,
)

MS = 1_000_000
OBS = ("my_msgs/msg/Obs", "float64 x\n")
CMD = ("my_msgs/msg/Cmd", "float64[] q\n")
GIZMO = (GIZMO_TYPE, "ros2idl", GIZMO_IDL)
FORMATS = pytest.mark.parametrize("format", ["lerobot", "rlds"])


def record(path: Path, numbers, obs=(0, 2000), cmd=(0, 3000), step=50, late_ns=0) -> Path:
    """/obs every 20 ms, so the anchor of a synced table, and /cmd with a list of ``numbers(ms)`` numbers."""
    msgs = [(t * MS, "/obs", {"x": t}) for t in range(obs[0], obs[1] + 1, 20)]
    msgs += [(t * MS + late_ns, "/cmd", {"q": [float(t)] * numbers(t)}) for t in range(cmd[0], cmd[1] + 1, step)]
    return write_typed_bag(path, {"/obs": OBS, "/cmd": CMD}, sorted(msgs, key=lambda m: m[0]))


def export(bag, out, format, **settings):
    BagFrame(bag).export(["/obs"], format, output=out, sync=format == "rlds", action_topics=["/cmd"], **settings)


@pytest.fixture
def anywhere(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    return tmp_path


# Where the dataset has no row: (the times of /obs, whether a time of /cmd is in the dataset).
OUTSIDE = pytest.mark.parametrize("obs, inside", [((0, 2000), lambda t: t <= 2000), ((1000, 3000), lambda t: t >= 1000)],
                                  ids=["after", "before"])


@FORMATS
@OUTSIDE
@pytest.mark.parametrize("name", SITES)
def test_a_message_outside_the_rows_refuses_nothing(anywhere, fake_lerobot, name, format, obs, inside):  # noqa: F811
    bag = record(anywhere / "b.mcap", lambda t: 3 if inside(t) else 200, obs)
    SITES[name][1](bag, anywhere / "out", anywhere / "index.db", False, format)
    assert action_of(anywhere / "out", format, fake_lerobot) == ["q.0", "q.1", "q.2"]


@FORMATS
@OUTSIDE
@pytest.mark.parametrize("name", SITES)
def test_numbers_outside_the_rows_are_no_action(anywhere, fake_lerobot, name, format, obs, inside):  # noqa: F811
    bag, out, index = record(anywhere / "b.mcap", lambda t: 0 if inside(t) else 3, obs), anywhere / "out", anywhere / "index.db"
    option, run = SITES[name]
    with pytest.raises((NotAnActionError, RuntimeError)) as e:
        run(bag, out, index, False, format)
    said = str(e.value)
    row = "frame" if format == "lerobot" else "step"
    assert re.search(rf"it has values from \S+ to \S+ s, and the dataset's {row}s are from \S+ to \S+ s, and ", said), said
    assert (f"The command has to be in the dataset's {row}s: choose topics that have messages while the command is given. "
            f"To export it anyway, use {option}.") in said
    assert not out.exists() and fake_lerobot.create == []
    index.unlink(missing_ok=True)
    run(bag, out, index, True, format)


@FORMATS
@pytest.mark.parametrize("obs, at, taken", [
    ((0, 2000), 2000 * MS, True), ((0, 2000), 2000 * MS + 1, False),  # the last frame, and the last row's nearest
    ((1000, 3000), 1000 * MS, True), ((1000, 3000), 950 * MS, False),
])
def test_exactly_on_the_first_and_the_last_row(tmp_path, format, obs, at, taken):
    msgs = [(t * MS, "/obs", {"x": t}) for t in range(obs[0], obs[1] + 1, 20)]
    msgs += [(t * MS, "/cmd", {"q": [1.0] * 3}) for t in range(0, 3001, 50) if t * MS != at]
    bag = write_typed_bag(tmp_path / "b.mcap", {"/obs": OBS, "/cmd": CMD}, sorted(
        [*msgs, (at, "/cmd", {"q": [1.0] * 200})], key=lambda m: m[0]))
    if taken:
        with pytest.raises(NotAnActionError, match="up to 200"):
            export(bag, tmp_path / "out", format)
    else:
        export(bag, tmp_path / "out", format)


def test_of_two_messages_as_close_to_a_row_the_later_is_taken(tmp_path):
    """The first row is between /cmd's messages of 980 and 1020 ms, the last one between those of 1980 and 2020 ms."""
    def bag(at):
        return record(tmp_path / f"{at}.mcap", lambda t: 200 if t == at else 3, (1000, 2000), (20, 3000), step=40)

    for at in (1020, 2020):
        with pytest.raises(NotAnActionError, match="up to 200"):
            export(bag(at), tmp_path / "out", "rlds", sync_anchor="/obs")
    for at in (980, 2060):
        export(bag(at), tmp_path / f"out{at}", "rlds", sync_anchor="/obs")


def test_a_topic_without_numbers_does_not_end_the_frames(tmp_path):
    """Would catch: the 200 numbers at 1500 ms taken for a message after the last frame."""
    msgs = [(t * MS, "/obs", {"x": t}) for t in range(0, 2001, 20)] + [(t * MS, "/note", {"text": "a"}) for t in range(0, 1001, 100)]
    msgs += [(t * MS, "/cmd", {"q": [1.0] * (200 if t == 1500 else 3)}) for t in range(0, 2001, 50)]
    bag = write_typed_bag(tmp_path / "b.mcap", {"/obs": OBS, "/note": ("my_msgs/msg/Note", "string text\n"), "/cmd": CMD},
                          sorted(msgs, key=lambda m: m[0]))
    with pytest.raises(NotAnActionError, match="up to 200"):
        BagFrame(bag).export(["/obs", "/note"], "lerobot", output=tmp_path / "out", action_topics=["/cmd"])


def test_the_message_the_first_frame_holds_is_in_it(tmp_path):
    """/obs starts at 1010 ms, so the first frame holds /cmd's message of 1000 ms, and a row takes the nearest."""
    bag = record(tmp_path / "b.mcap", lambda t: 200 if t == 1000 else 3, (1010, 3000))
    for format in ("lerobot", "rlds"):
        with pytest.raises(NotAnActionError, match="up to 200"):
            export(bag, tmp_path / "out", format)
    later = record(tmp_path / "c.mcap", lambda t: 200 if t == 1000 else 3, (1030, 3000))
    with pytest.raises(NotAnActionError, match="up to 200"):
        export(later, tmp_path / "out", "lerobot")
    export(later, tmp_path / "out", "rlds")  # 1050 is nearer


def test_no_row_near_a_message(tmp_path, caplog):
    """Would catch: an action that is NaN in every step, called a success."""
    far = record(tmp_path / "far.mcap", lambda t: 3, (0, 1000), (1200, 2000))
    with pytest.raises(NotAnActionError, match=re.escape(
            "/cmd (my_msgs/msg/Cmd) isn't taken as the action: it has values from 1.20 to 2.00 s, and the dataset's steps are from "
            "0.00 to 1.00 s, and the action would have only q.0, q.1, q.2, without a value. The command has to be in the dataset's "
            "steps: raise the tolerance (50 ms, set with sync_tolerance_ms) or choose topics that have messages while the command is "
            "given. ")) as e:
        export(far, tmp_path / "out", "rlds")
    assert e.value.nothing_left
    export(far, tmp_path / "wide", "rlds", sync_tolerance_ms=200)
    good = record(tmp_path / "good.mcap", lambda t: 3)
    with closing(DatasetManager(tmp_path / "index.db")) as mgr, caplog.at_level(logging.WARNING):
        mgr.create("ds")
        for made in (True, False):  # said when the version is made, and again by its export
            caplog.clear()
            if made:
                mgr.create_version("ds", "1", [BagRef(str(good)), BagRef(str(far))], topics=["/obs"], export_format="rlds",
                                   action_topics=["/cmd"], sync_config=SyncConfig("nearest"))
            else:
                mgr.export_version("ds", "1", tmp_path / "both")
            [warned] = [r for r in caplog.records if "No step has a value" in r.getMessage()]
            assert warned.getMessage().endswith("No step has a value of the action topic /cmd: it has values from 1.20 to 2.00 s, "
                                                "and the dataset's steps are from 0.00 to 1.00 s.")
            assert "far.mcap" in warned.getMessage() and "good.mcap" not in warned.getMessage()


@FORMATS
@pytest.mark.parametrize("split", [False, True])
def test_an_action_that_no_row_has(tmp_path, fake_lerobot, format, split):  # noqa: F811
    """/cmd has numbers between two rows only. Would catch: a dataset without an action. With a value in one split, or
    the option, it is one."""
    row, settings = "frame" if format == "lerobot" else "step", {"downsample_hz": 2}
    if split:
        settings["split"] = {"train": 0.5, "val": 0.5}
    between = record(tmp_path / "b.mcap", lambda t: 3 if t % 500 == 250 else 0, (0, 3000))
    with pytest.raises(NotAnActionError, match=(
            rf"{'3 of its 30' if split else '6 of its 61'} messages have a value, and no {row} takes one of those, .*"
            rf"in the dataset's {row}s: raise the rate \(2 {row}s a second, set with downsample_hz\)"
            rf"{'' if row == 'frame' else re.escape(' or make a step of each of its messages (/cmd as sync_anchor, without downsample_hz)')}"
            r"\. To export it anyway, use allow_any_action=True")):
        export(between, tmp_path / "out", format, **settings)
    assert not (tmp_path / "out").exists() and fake_lerobot.create == []
    export(between, tmp_path / "any", format, **settings, allow_any_action=True)
    if split and format == "rlds":  # LeRobot's splits have the same fields or there are none
        once = record(tmp_path / "c.mcap", lambda t: 3 if t % 500 == 250 or t == 500 else 0, (0, 3000))
        export(once, tmp_path / "once", format, **settings)
        train, val = (read_rlds(tmp_path / "once" / s)[0]["steps"]["action/cmd__q.0"] for s in ("train", "val"))
        assert [v for v in train if v == v] == [500.0] and all(v != v for v in val)


STAMPED = {
    # type, definition, message number i with the command c, or with c None one that has none
    "a header": ("geometry_msgs/msg/TwistStamped", HEADER % "float64 x\nfloat64 y\n",
                 lambda i, c: {"header": stamp(i), "x": math.nan if c is None else c, "y": math.nan}),
    "a header and lists": ("sensor_msgs/msg/JointState", HEADER % "string[] name\nfloat64[] position\nfloat64[] velocity\n",
                           lambda i, c: {"header": stamp(i), "name": ["a"], "position": [] if c is None else [c], "velocity": []}),
    "a layout": (*MULTI, lambda i, c: {"layout": layout(1), "data": [] if c is None else [c]}),
    "a time in microseconds": ("px4_msgs/msg/TrajectorySetpoint", "uint64 timestamp\nfloat32[3] position\nfloat32 yaw\n",
                               lambda i, c: {"timestamp": i * 1000, "position": [math.nan if c is None else c] * 3, "yaw": math.nan}),
    "nothing": (*OBS, lambda i, c: {"x": math.nan if c is None else c}),
}


def stamp(i: int) -> dict:
    return {"stamp": {"sec": 1, "nanosec": i}, "frame_id": "base"}


def stamped(path: Path, kind: str, has) -> Path:
    """/obs every 20 ms for 3 s, and /cmd every 50 ms with a command at the times ``has(ms)``."""
    name, text, make = STAMPED[kind]
    return write_typed_bag(path, {"/obs": OBS, "/cmd": (name, text)}, sorted(
        [(t * MS, "/obs", {"x": t}) for t in range(0, 3001, 20)]
        + [(t * MS, "/cmd", make(t, float(t) if has(t) else None)) for t in range(0, 3001, 50)], key=lambda m: m[0]))


@FORMATS
@pytest.mark.parametrize("kind", STAMPED)
@pytest.mark.parametrize("split", [None, {"train": 0.5, "val": 0.5}], ids=["whole", "split"])
def test_a_time_stamp_is_no_value_of_an_action(tmp_path, fake_lerobot, format, kind, split):  # noqa: F811
    """Would catch: an action that is NaN throughout taken for one, because of the stamp, the frame's name or the layout
    beside it; and one refused for a split like that beside a good one."""
    never = stamped(tmp_path / "never.mcap", kind, lambda t: False)
    with pytest.raises(NotAnActionError, match={"a layout": "it has no data", "a header and lists": r"its name \(text\) would be left out"}.get(
            kind, "none of its 30 messages has a number that isn't NaN" if split else "none of its 61 messages has a number that isn't NaN")):
        export(never, tmp_path / "no", format, split=split)
    between = stamped(tmp_path / "between.mcap", kind, lambda t: t % 500 == 250)
    with pytest.raises(NotAnActionError, match="messages have a value, and no (frame|step) takes one of those"):
        export(between, tmp_path / "no", format, split=split, downsample_hz=2)
    assert not (tmp_path / "no").exists() and fake_lerobot.create == []
    # Lists that are empty in one split leave a LeRobot dataset without that field, and its splits have to be alike.
    if not (format == "lerobot" and split and kind in ("a layout", "a header and lists")):
        export(stamped(tmp_path / "half.mcap", kind, lambda t: t < 1500), tmp_path / "out", format, split=split)


@FORMATS
@pytest.mark.parametrize("without", ["empty lists", "NaN", "no message", "too far", "between two rows"])
@pytest.mark.parametrize("where", ["a split", "a bag"])
def test_an_action_missing_from_a_part_is_said_in_one_way(tmp_path, caplog, format, where, without):
    """The rows written are the same for each. Would catch: a refusal for the empty lists, and a warning for the rest."""
    def numbers(t, first, last):
        """What /cmd's message at ``t`` holds in the part from ``first`` to ``last``, or None for no message."""
        if not first <= t <= last:
            return [1.0]
        return {"empty lists": [], "NaN": [math.nan], "no message": None, "too far": [1.0] if t < first + 20 else None,
                "between two rows": [1.0] if t % 500 == 250 else []}[without]

    def bag(name, end, first, last):
        obs = [t for t in range(0, end + 1, 20) if not (without == "too far" and first <= t < first + 300)]
        cmd = [(t, q) for t in range(0, end + 1, 50) if (q := numbers(t, first, last)) is not None]
        return write_typed_bag(tmp_path / name, {"/obs": OBS, "/cmd": CMD}, sorted(
            [(t * MS, "/obs", {"x": t}) for t in obs] + [(t * MS, "/cmd", {"q": q}) for t, q in cmd], key=lambda m: m[0]))

    if format == "lerobot" and without in ("no message", "too far"):
        pytest.skip("such an episode has no frame, or holds the message in each")
    bare = "val" if where == "a split" else "bare.mcap"
    with caplog.at_level(logging.WARNING), (
            pytest.raises(EpisodeMismatchError, match=f"{bare} has no data on /cmd")
            if format == "lerobot" and without != "NaN" else nullcontext()):
        if where == "a split":
            export(bag("b.mcap", 4000, 2000, 4000), tmp_path / "out", format, split={"train": 0.5, "val": 0.5}, downsample_hz=2)
        else:
            refs = [BagRef(str(bag("good.mcap", 2000, 9000, 9000))), BagRef(str(bag("bare.mcap", 2000, 0, 2000)))]
            with closing(DatasetManager(tmp_path / "index.db")) as mgr:
                mgr.create("ds")
                mgr.create_version("ds", "1", refs, topics=["/obs"], export_format=format, action_topics=["/cmd"], downsample_hz=2,
                                   sync_config=SyncConfig("nearest") if format == "rlds" else None)
                caplog.clear()
                mgr.export_version("ds", "1", tmp_path / "out")
    if format == "lerobot":
        assert without != "NaN" or "has NaN, infinity or a number beyond float32's 3.4e38 in cmd/q.0" in caplog.text
        return
    [said] = [m for r in caplog.records if "/cmd" in (m := r.getMessage()) and "no column for it" not in m]
    assert bare in said and "train" not in said and "good.mcap" not in said
    assert ("/cmd has no messages in this " if without == "no message" else "No step has a value of the action topic /cmd: ") in said


@FORMATS
@pytest.mark.parametrize("names, lacks", [(["a"], "its names (text) would be left out"), ([], "it has no data where the dataset has ")])
def test_too_many_numbers_after_the_last_row_and_none_before(tmp_path, format, names, lacks):
    """Would catch: "it has no data" of messages with text, or a range to export that would be refused as well."""
    msgs = [(t * MS, "/obs", {"x": t}) for t in range(0, 2001, 20)]
    msgs += [(t * MS, "/cmd", {"names": names, "q": [1.0] * (200 if t > 2000 else 0)}) for t in range(0, 3001, 50)]
    bag = write_typed_bag(tmp_path / "b.mcap", {"/obs": OBS, "/cmd": ("my_msgs/msg/Named", "string[] names\nfloat64[] q\n")},
                          sorted(msgs, key=lambda m: m[0]))
    with pytest.raises(NotAnActionError, match=re.escape(f"isn't taken as the action: {lacks}")) as e:
        export(bag, tmp_path / "out", format)
    assert "The command has to be" not in str(e.value)


@pytest.mark.parametrize("names, lacks", [(["a"], "its names (text) would be left out"), ([], "it has no data where the dataset has steps")])
def test_the_same_in_one_of_two_bags(tmp_path, caplog, names, lacks):
    """Would catch: a refusal for the names, and a warning for the rest."""
    def write(name, numbers):
        return BagRef(str(write_typed_bag(tmp_path / name, {"/obs": OBS, "/cmd": ("my_msgs/msg/Named", "string[] names\nfloat64[] q\n")}, sorted(
            [(t * MS, "/obs", {"x": t}) for t in range(0, 2001, 20)]
            + [(t * MS, "/cmd", {"names": names, "q": [1.0] * numbers(t)}) for t in range(0, 3001, 50)], key=lambda m: m[0]))))

    with closing(DatasetManager(tmp_path / "index.db")) as mgr, caplog.at_level(logging.WARNING):
        mgr.create("ds")
        mgr.create_version("ds", "1", [write("good.mcap", lambda t: 3), write("late.mcap", lambda t: 200 if t > 2000 else 0)], topics=["/obs"],
                           export_format="rlds", action_topics=["/cmd"], sync_config=SyncConfig("nearest"))
    assert [r.getMessage() for r in caplog.records] == [f"late.mcap: No step has a value of the action topic /cmd: {lacks}."]


@FORMATS
@pytest.mark.parametrize("topics", [None, ["/obs", "/extra"]], ids=["all", "named"])
@pytest.mark.parametrize("schema, data", [(GIZMO, b""), (None, b"\0\1\0\0\1")], ids=["no definition", "damaged"])
def test_a_version_with_a_topic_that_cannot_be_read_yet(tmp_path, format, topics, schema, data):
    """Its export says so, and can be given the decoder. Would catch: a version that can't be added, or one without an
    action that can, for a topic beside it."""
    def version(name, numbers):
        path = tmp_path / name
        with open(path, "wb") as f:
            w = Writer(f)
            obs, cmd = (w.register_msgdef(*kind) for kind in (OBS, CMD))
            extra = w._writer.register_channel("/extra", "cdr", w._writer.register_schema(*schema) if schema else obs.id)
            for t in range(0, 3001, 10):
                at = {"log_time": T0 + t * MS, "publish_time": T0 + t * MS}
                w._writer.add_message(extra, data=data, **at)
                if t <= 2000 and t % 20 == 0:
                    w.write_message("/obs", obs, {"x": t}, **at)
                if t % 50 == 0:
                    w.write_message("/cmd", cmd, {"q": [1.0] * numbers(t)}, **at)
            w.finish()
        mgr.create_version("ds", name, [BagRef(str(path))], topics=topics, export_format=format, action_topics=["/cmd"],
                           sync_config=SyncConfig("nearest") if format == "rlds" else None)

    with closing(DatasetManager(tmp_path / "index.db")) as mgr:
        mgr.create("ds")
        version("good.mcap", lambda t: 3)
        if schema:
            with pytest.raises(NotAnActionError, match="it has values from 2.05 to 3.00 s, and the dataset's"):
                version("late.mcap", lambda t: 3 if t > 2000 else 0)


def test_a_value_after_the_first_thousand_frames(tmp_path, fake_lerobot):  # noqa: F811
    """They are looked at before the others. Would catch: a refusal of a command that comes later."""
    export(record(tmp_path / "b.mcap", lambda t: 3 if t >= 1900 else 0), tmp_path / "out", "lerobot", downsample_hz=600)
    assert len(fake_lerobot.frames) == 1201


@FORMATS
def test_one_of_two_action_topics_without_a_value(tmp_path, caplog, format):
    """Would catch: a refusal of the arm's command for a gripper that never had one, or no word of it."""
    msgs = [(t * MS, topic, {"x": x}) for t in range(0, 2001, 20) for topic, x in (("/obs", 0), ("/arm", t), ("/grip", math.nan))]
    bag = write_typed_bag(tmp_path / "b.mcap", dict.fromkeys(["/obs", "/arm", "/grip"], OBS), msgs)
    with caplog.at_level(logging.WARNING):
        BagFrame(bag).export(["/obs"], format, output=tmp_path / "out", sync=format == "rlds", action_topics=["/arm", "/grip"])
    if format == "rlds":
        assert "No step has a value of the action topic /grip: none of its 101 messages has a number that isn't NaN." in caplog.text
    assert "action topic /arm" not in caplog.text


@FORMATS
def test_a_split_is_named_when_only_it_is_wrong(tmp_path, format):
    """Each split has rows of its own. Would catch: messages between the last row of one and the first of the next."""
    def refused(numbers, obs=(0, 3000)) -> str:
        with pytest.raises(NotAnActionError) as e:
            split_export(BagFrame(record(tmp_path / "b.mcap", numbers, obs)), ["/obs"], tmp_path / "out", {"train": 0.5, "val": 0.5},
                         format=format, sync=True, action_topics=["/cmd"])
        return e.value.topics["/cmd"]

    assert refused(lambda t: 200 if t == 2500 else 3).startswith("/cmd (my_msgs/msg/Cmd) isn't taken as the action in val: its q (")
    assert refused(lambda t: 200 if t in (500, 2500) else 3).startswith("/cmd (my_msgs/msg/Cmd) isn't taken as the action: its q (")


def test_concatenated_bags_have_rows_together(tmp_path):
    first = record(tmp_path / "a.mcap", lambda t: 3, (0, 1000), (0, 1000))
    second = record(tmp_path / "b.mcap", lambda t: 3 if t <= 3000 else 200, (2000, 3000), (2000, 4000))
    settings = {"format": "rlds", "sync": True, "action_topics": ["/cmd"]}
    Exporter().export(concatenate_bags([first, second]), ["/obs"], output_dir=tmp_path / "out", **settings)
    wrong = record(tmp_path / "c.mcap", lambda t: 200 if t == 2500 else 3, (2000, 3000), (2000, 4000))
    for i, bags in enumerate((
        concatenate_bags([first, wrong]),
        concatenate_bags([wrong, first], mode="index"),  # the later one first
        concatenate_bags([record(tmp_path / "d.mcap", lambda t: 3, (0, 3500), (0, 3500), step=1000), wrong]),  # both at once
    )):
        with pytest.raises(NotAnActionError, match=r"isn't taken as the action in c\.mcap: its q \("):
            Exporter().export(bags, ["/obs"], output_dir=tmp_path / f"no{i}", **settings)


def test_a_command_of_the_second_bag_before_that_of_the_first(tmp_path):
    """The first bag's starts after the last row. Would catch: the second's never looked at, and a dataset with an action refused."""
    bags = [record(tmp_path / "a.mcap", lambda t: 3, (0, 200), (2000, 2500)), record(tmp_path / "b.mcap", lambda t: 3, (1000, 1200), (0, 1200), step=100)]
    for method in ("nearest", "sample_and_hold", "interpolate"):
        out = tmp_path / method
        Exporter().export(concatenate_bags(bags, mode="index"), ["/obs"], format="rlds", output_dir=out, sync=True, action_topics=["/cmd"],
                          sync_method=method, sync_anchor="/obs", sync_tolerance_ms=100)
        assert all(v == v for v in read_rlds(out)[0]["steps"]["action/cmd__q.0"])


@pytest.mark.parametrize("mode, order", [("time", (0, 1)), ("index", (0, 1)), ("index", (1, 0))])
def test_an_action_in_one_of_the_concatenated_bags(tmp_path, mode, order):
    """The rows of all are one dataset. Would catch: one refused, or taken, for what the first bag alone has."""
    bags = [record(tmp_path / "a.mcap", lambda t: 0, (0, 1000), (0, 1000)), record(tmp_path / "b.mcap", lambda t: 3, (2000, 3000), (2000, 3000))]
    settings = {"format": "rlds", "sync": True, "action_topics": ["/cmd"]}
    Exporter().export(concatenate_bags([bags[i] for i in order], mode=mode), ["/obs"], output_dir=tmp_path / "out", **settings)
    values = read_rlds(tmp_path / "out")[0]["steps"]["action/cmd__q.0"]
    assert sum(v == v for v in values) == 51 and sum(v != v for v in values) == 51
    never = record(tmp_path / "c.mcap", lambda t: 0 if t <= 3000 else 3, (2000, 3000), (2000, 4000))
    with pytest.raises(NotAnActionError, match="it has values from 3.05 to 4.00 s, and the dataset's steps are from 0.00 to 3.00 s"):
        Exporter().export(concatenate_bags([[bags[0], never][i] for i in order], mode=mode), ["/obs"],
                          output_dir=tmp_path / "no", **settings)


@FORMATS
def test_only_a_list_that_is_left_out_is_looked_for_in_the_rows(tmp_path, monkeypatch, format):
    """Would catch: every export reading its action twice for what only a list that is once too long needs."""
    def no(*_):
        raise AssertionError("read the times")

    monkeypatch.setattr(EpisodeRows, "taken", no)
    if format == "lerobot":
        monkeypatch.setattr(rows_taken, "_times", no)
    export(record(tmp_path / "b.mcap", lambda t: 3 + (t > 1500)), tmp_path / "out", format)
    with pytest.raises(AssertionError, match="read the times"):
        export(record(tmp_path / "c.mcap", lambda t: 200 if t > 2500 else 3), tmp_path / "out", format, overwrite=True)


# Each way to export an RLDS dataset, with these settings of its rows: method, tolerance_ms, anchor and hz.
WAYS = {}


def way(run):
    WAYS[run.__name__] = run


def python_settings(settings) -> dict:
    return {{"hz": "downsample_hz"}.get(k, f"sync_{k}"): v for k, v in settings.items()}


def flags(settings) -> list:
    names = {"method": "--sync", "tolerance_ms": "--sync-tolerance-ms", "anchor": "--sync-anchor", "hz": "--downsample"}
    return [str(x) for k, v in {"method": "nearest", **settings}.items() for x in (names[k], v)]


HALVES = {"train": 0.5, "val": 0.5}


@way
def of_a_bag(bag, out, index, settings):
    BagFrame(bag).export(["/obs"], "rlds", output=out, sync=True, action_topics=["/cmd"], **python_settings(settings))


@way
def of_a_split(bag, out, index, settings):
    BagFrame(bag).export(["/obs"], "rlds", output=out, sync=True, action_topics=["/cmd"], split=HALVES, **python_settings(settings))


@way
def exporter(bag, out, index, settings):
    Exporter().export(BagFrame(bag), ["/obs"], "rlds", out, sync=True, action_topics=["/cmd"], **python_settings(settings))


@way
def splits(bag, out, index, settings):
    split_export(BagFrame(bag), ["/obs"], out, HALVES, format="rlds", sync=True, action_topics=["/cmd"], **python_settings(settings))


@way
def dataset_manager(bag, out, index, settings):
    made(index)
    with closing(DatasetManager(index)) as mgr:
        config = SyncConfig(**{"method": "nearest", **{k: v for k, v in settings.items() if k != "hz"}})
        mgr.create_version("ds", "1", [BagRef(str(bag))], topics=["/obs"], export_format="rlds", action_topics=["/cmd"],
                           sync_config=config, downsample_hz=settings.get("hz"))
        mgr.export_version("ds", "1", out)


@way
def cli_export(bag, out, index, settings):
    run_cli("export", bag, "-f", "rlds", "-t", "/obs", "-o", out, "--action-topic", "/cmd", *flags(settings))


@way
def cli_split(bag, out, index, settings):
    run_cli("export", bag, "-f", "rlds", "-t", "/obs", "-o", out, "--action-topic", "/cmd", *flags(settings), "--split", "train=0.5",
            "--split", "val=0.5")


@way
def cli_dataset(bag, out, index, settings):
    made(index)
    run_cli("dataset", "add-version", "ds", "1", "-b", bag, "-f", "rlds", "-t", "/obs", "--action-topic", "/cmd", "--db", index, *flags(settings))
    run_cli("dataset", "export", "ds", "1", "-o", out, "--db", index)


@way
def dashboard(bag, out, index, settings):
    made(index)
    client = TestClient(app)
    for path, body in (("", {"version": "1", "bag_refs": [{"path": str(bag)}], "topics": ["/obs"], "action_topics": ["/cmd"],
                             "export_format": "rlds", "sync_config": {k: v for k, v in settings.items() if k != "hz"},
                             **({"downsample_hz": settings["hz"]} if "hz" in settings else {})}),
                       ("/1/export", {"output_dir": str(out)})):
        r = client.post(f"/api/datasets/ds/versions{path}", json=body)
        if r.status_code != 200:
            raise RuntimeError(r.text)


@pytest.mark.parametrize("name", WAYS)
def test_each_setting_counts_in_every_way_to_export(anywhere, name):
    """In the first recording /cmd ends 100 ms before /obs starts, twice. In the second it has numbers between two rows a
    second only. Would catch: a check that isn't given the method, tolerance, rate or anchor that the export uses, and
    so refuses a dataset that has its action, or lets one without it through."""
    apart = write_typed_bag(anywhere / "apart.mcap", {"/obs": OBS, "/cmd": OBS}, sorted(
        [(t * MS, "/obs", {"x": t}) for start in (1000, 3000) for t in range(start, start + 881, 20)]
        + [(t * MS, "/cmd", {"x": t}) for start in (0, 2000) for t in range(start, start + 901, 50)], key=lambda m: m[0]))
    between = record(anywhere / "between.mcap", lambda t: 3 if t % 500 == 250 else 0, (0, 3000))
    for i, (bag, settings, has) in enumerate((
        (apart, {}, False), (apart, {"tolerance_ms": 99}, False), (apart, {"tolerance_ms": 100}, True),
        (apart, {"method": "sample_and_hold"}, True), (apart, {"method": "sample_and_hold", "tolerance_ms": 99}, False),
        (apart, {"anchor": "/cmd"}, True), (between, {}, True), (between, {"hz": 2}, False),
        (between, {"hz": 2, "tolerance_ms": 250}, False), (between, {"hz": 4}, True),
    )):
        out, index = anywhere / f"out{i}", anywhere / "index.db"
        index.unlink(missing_ok=True)
        if not has:
            with pytest.raises((NotAnActionError, RuntimeError), match="isn't taken as the action"):
                WAYS[name](bag, out, index, settings)
            assert not out.exists(), settings
            continue
        WAYS[name](bag, out, index, settings)
        for folder in {p.parent for p in out.rglob("features.json")}:
            steps = read_rlds(folder)[0]["steps"]
            assert any(v == v for v in next(v for k, v in steps.items() if k.startswith("action/"))), settings


@pytest.mark.parametrize("name, tolerance, anchor, rate", [
    *((name, "sync_tolerance_ms", "sync_anchor", "downsample_hz") for name in ("of_a_bag", "of_a_split", "exporter", "splits")),
    *((name, "--sync-tolerance-ms", "--sync-anchor", "--downsample") for name in ("cli_export", "cli_split", "cli_dataset")),
    *((name, "tolerance_ms", "anchor", "downsample_hz") for name in ("dataset_manager", "dashboard")),
])
def test_a_setting_has_the_name_the_caller_knows(anywhere, name, tolerance, anchor, rate):
    """Would catch: "set with tolerance_ms" from a function that calls it sync_tolerance_ms."""
    far = record(anywhere / "far.mcap", lambda t: 3, (0, 1000), (1200, 2000))
    between = record(anywhere / "between.mcap", lambda t: 3 if t % 500 == 250 else 0, (0, 3000))
    for bag, settings, said in (
        (far, {}, f"raise the tolerance (50 ms, set with {tolerance})"),
        (between, {"hz": 2}, f"raise the rate (2 steps a second, set with {rate}) or make a step of each of its messages "
                             f"(/cmd as {anchor}, without {rate})"),
    ):
        (anywhere / "index.db").unlink(missing_ok=True)
        with pytest.raises((NotAnActionError, RuntimeError)) as e:
            WAYS[name](bag, anywhere / "out", anywhere / "index.db", settings)
        assert said in str(e.value)


def every(step, has, obs=range(0, 2001, 20), end=2000):
    """/obs at ``obs``, and /cmd every ``step`` ms with three numbers where ``has(ms)``, else none."""
    return [(t * MS, "/obs", {"x": t}) for t in obs] + [(t * MS, "/cmd", {"q": [1.0] * 3 if has(t) else []}) for t in range(0, end + 1, step)]


TOPICS = "choose topics that have messages while the command is given"
EACH = "make a step of each of its messages (/cmd as sync_anchor"
# Why no row has a value: (format, settings, messages, what is said to help, with what it means, and what doesn't help).
CAUSES = {
    "after the last frame": ("lerobot", {}, every(50, lambda t: t > 2000, end=3000), {TOPICS: None}, [{"downsample_hz": 200}]),
    "between two frames": ("lerobot", {"downsample_hz": 2}, every(50, lambda t: t % 500 == 250),
                           {"raise the rate (2 frames a second, set with downsample_hz)": {"downsample_hz": 20}}, []),
    "after the last step, held": ("rlds", {"sync_method": "sample_and_hold"}, every(50, lambda t: t > 2000, end=3000), {TOPICS: None},
                                  [{"sync_tolerance_ms": 5000}]),
    "after the last step, interpolated": ("rlds", {"sync_method": "interpolate"}, every(50, lambda t: t > 2050, end=3000), {TOPICS: None},
                                          [{"sync_tolerance_ms": 5000}]),
    "after the last step, empty before": ("rlds", {}, every(50, lambda t: t > 2050, end=3000), {TOPICS: None}, [{"sync_tolerance_ms": 5000}]),
    "too far after the last step": ("rlds", {}, [m for m in every(50, lambda t: True, end=3000) if m[1] == "/obs" or m[0] > 2100 * MS], {
        "raise the tolerance (50 ms, set with sync_tolerance_ms)": {"sync_tolerance_ms": 200}, TOPICS: None}, []),
    "too far in a gap": ("rlds", {"sync_anchor": "/obs"}, [m for m in every(500, lambda t: True, obs=[*range(0, 901, 20), *range(1100, 2001, 20)])
                                                         if m[1] == "/obs" or m[0] == 1000 * MS], {
        "raise the tolerance (50 ms, set with sync_tolerance_ms)": {"sync_tolerance_ms": 100}, EACH + ")": {"sync_anchor": "/cmd"}}, []),
    "between two steps, beside empty ones": ("rlds", {}, every(50, lambda t: t % 100 == 50, obs=range(0, 2001, 100)) + [
        (t * MS + 1, "/obs", {"x": t}) for t in range(0, 2001, 100)], {EACH + ")": {"sync_anchor": "/cmd"}}, [{"sync_tolerance_ms": 5000}]),
    "a low rate": ("rlds", {"downsample_hz": 2}, every(50, lambda t: t % 500 == 250), {
        "raise the rate (2 steps a second, set with downsample_hz)": {"downsample_hz": 20},
        EACH + ", without downsample_hz)": {"sync_anchor": "/cmd", "downsample_hz": None}}, [{"sync_anchor": "/cmd"}, {"sync_tolerance_ms": 5000}]),
    "a low rate of its own": ("rlds", {"downsample_hz": 2, "sync_anchor": "/cmd"}, every(50, lambda t: t % 500 == 250), {
        "raise the rate (2 steps a second, set with downsample_hz)": {"downsample_hz": 20}}, [{"sync_tolerance_ms": 5000}]),
}


@pytest.mark.parametrize("cause", CAUSES)
def test_what_is_said_to_help_does(tmp_path, cause):
    """Would catch: "change the tolerance" where none can help, and "change the rate" of frames that end before the command."""
    format, settings, msgs, ways, others = CAUSES[cause]
    bag = write_typed_bag(tmp_path / "b.mcap", {"/obs": OBS, "/cmd": CMD}, sorted(msgs, key=lambda m: m[0]))
    with pytest.raises(NotAnActionError) as e:
        export(bag, tmp_path / "no", format, **settings)
    row = "frame" if format == "lerobot" else "step"
    assert f". The command has to be in the dataset's {row}s: {' or '.join(ways)}. To export it anyway" in str(e.value)
    for i, change in enumerate(c for c in ways.values() if c):
        export(bag, tmp_path / f"out{i}", format, **settings | change)
    for change in others:
        with pytest.raises(NotAnActionError):
            export(bag, tmp_path / "no", format, **settings | change)


@FORMATS
def test_nothing_helps_a_command_that_is_never_given(tmp_path, format):
    with pytest.raises(NotAnActionError, match=r"none of its 41 messages has a number that isn't NaN(?! or text)") as e:
        export(write_typed_bag(tmp_path / "b.mcap", {"/obs": OBS, "/cmd": OBS}, sorted(
            [(t * MS, "/obs", {"x": t}) for t in range(0, 2001, 20)] + [(t * MS, "/cmd", {"x": math.nan}) for t in range(0, 2001, 50)],
            key=lambda m: m[0])), tmp_path / "out", format)
    assert "has to be in" not in str(e.value)


@FORMATS
@pytest.mark.parametrize("good, said", [(True, r"it has values from 2\.05 to 3\.00 s \(41 more can't be decoded: \w.*\), and the dataset's"),
                                        (False, r"none of its 20 messages has a number that isn't NaN \(41 more can't be decoded: \w")],
                         ids=["good later", "NaN later"])
def test_messages_that_cannot_be_decoded_are_part_of_the_reason(tmp_path, format, good, said):
    """The command is in them. Would catch: "it has values from 2.05 s" with no word of the 41 before."""
    path = tmp_path / "b.mcap"
    with open(path, "wb") as f:
        w = Writer(f)
        obs = w.register_msgdef(*OBS)
        cut = w._writer.register_channel("/cmd", "cdr", obs.id)
        for t in range(0, 3001, 10):
            at = {"log_time": T0 + t * MS, "publish_time": T0 + t * MS}
            if t <= 2000 and t % 20 == 0:
                w.write_message("/obs", obs, {"x": t}, **at)
            if t % 50 == 0:
                w._writer.add_message(cut, data=b"\0\1\0\0" + (b"\1" if t <= 2000 else struct.pack("<d", 1.0 if good else math.nan)), **at)
        w.finish()
    with pytest.raises(NotAnActionError, match=said):
        export(path, tmp_path / "out", format)


@pytest.mark.parametrize("numbers", ["NaN", "an empty list", "a list after the last step", "a list between two steps"])
def test_text_is_a_value_of_an_rlds_action(tmp_path, numbers):
    """RLDS keeps it, also alone. Would catch: "the action would have only mode, width, without a value" of a mode in each step."""
    kind = ("my_msgs/msg/Grip", "std_msgs/Header header\nstring child_frame_id\nstring mode\n" + ("float64 width\n" if numbers == "NaN" else "float64[] width\n")
            + HEADER.split("%s")[1])

    def bag(name, mode):
        width = {"NaN": lambda t: math.nan, "an empty list": lambda t: [], "a list after the last step": lambda t: [1.0] * (t > 2000),
                 "a list between two steps": lambda t: [1.0] * (t % 500 == 250)}[numbers]
        return write_typed_bag(tmp_path / name, {"/obs": OBS, "/cmd": kind}, sorted(
            [(t * MS, "/obs", {"x": t}) for t in range(0, 2001, 20)]
            + [(t * MS, "/cmd", {"header": stamp(t), "child_frame_id": "grip", "mode": mode, "width": width(t)}) for t in range(0, 2501, 50)], key=lambda m: m[0]))

    export(bag("said.mcap", "open"), tmp_path / "out", "rlds", downsample_hz=2)
    assert read_rlds(tmp_path / "out")[0]["steps"]["action/cmd__mode"] == ["open"] * 5
    with pytest.raises(NotAnActionError, match="isn't taken as the action"):
        export(bag("silent.mcap", ""), tmp_path / "no", "rlds", downsample_hz=2)
    said = {"NaN": "none of its 51 messages has a number that isn't NaN, and", "an empty list": r"its child_frame_id \(text\), mode \(text\) would",
            "a list after the last step": "it has values from 2.05 to 2.50 s", "a list between two steps": "5 of its 51 messages have a value"}
    with pytest.raises(NotAnActionError, match=said[numbers]):  # a frame has no text
        export(bag("frames.mcap", "open"), tmp_path / "no", "lerobot", downsample_hz=2)


@FORMATS
def test_an_action_topic_that_is_always_empty_beside_a_good_one(tmp_path, format):
    """Its messages can't be a command. README says that this one stops the export, and that one with NaN doesn't."""
    msgs = [(t * MS, topic, {"q": q}) for t in range(0, 2001, 20) for topic, q in (("/obs", [1.0]), ("/arm", [2.0]), ("/grip", []))]
    bag = write_typed_bag(tmp_path / "b.mcap", dict.fromkeys(["/obs", "/arm", "/grip"], CMD), msgs)
    with pytest.raises(NotAnActionError, match=r"^/grip \(my_msgs/msg/Cmd\) isn't taken as the action: it has no data"):
        BagFrame(bag).export(["/obs"], format, output=tmp_path / "out", sync=format == "rlds", action_topics=["/arm", "/grip"])


def test_the_times_of_bags_that_overlap_are_not_held(tmp_path, monkeypatch):
    """Would catch: 409 MB for 6.4 million rows."""
    bags = [record(tmp_path / f"{n}.mcap", lambda t: 3, (start, 60_000), (start, 60_000)) for n, start in (("a", 0), ("b", 10))]
    read = []
    monkeypatch.setattr(rows_taken, "_times", lambda view: (read.append(t) or t for t in times(view)) if view.name == "/obs" else times(view))
    rows = EpisodeRows(Rows("rlds", anchor="/obs"), concatenate_bags(bags), ["/obs", "/cmd"], ["/cmd"])._times()
    assert [next(rows) - T0 for _ in range(4)] == [0, 10 * MS, 20 * MS, 30 * MS] and len(read) < 10
    assert sorted(rest := list(rows)) == rest and len(rest) == 6001 - 4


@pytest.mark.parametrize("format, rate", [("rlds", "Downsample (Hz)"), ("lerobot", "Frame rate (fps)")])
def test_the_form_of_the_dashboard_reads_its_own_labels(anywhere, format, rate):
    """Would catch: "set with downsample_hz", which is nowhere on the page, and a topic that is called as a setting is, renamed."""
    made(anywhere / "index.db")
    bag = write_typed_bag(anywhere / "b.mcap", {"/obs": OBS, "/anchor": CMD}, sorted(
        [(t * MS, "/obs", {"x": t}) for t in range(0, 3001, 20)]
        + [(t * MS, "/anchor", {"q": [1.0] * (3 if t % 500 == 250 else 0)}) for t in range(0, 3001, 50)], key=lambda m: m[0]))
    r = TestClient(app).post("/api/datasets/ds/versions", json={
        "version": "1", "bag_refs": [{"path": str(bag)}], "topics": ["/obs"], "action_topics": ["/anchor"], "export_format": format,
        "sync_config": {} if format == "rlds" else None, "downsample_hz": 2})
    said, why = (r.json()["detail"][k] for k in ("message", "why"))
    assert f'set with "{rate}")' in why and "set with downsample_hz)" in said and "/anchor (my_msgs/msg/Cmd)" in why
    if format == "rlds":
        assert f'(/anchor as "Anchor", without "{rate}")' in why and "(/anchor as anchor, without downsample_hz)" in said


@pytest.mark.parametrize("command", [False, True])
def test_the_settings_of_a_version_are_those_of_a_new_one(anywhere, monkeypatch, command):
    """Made by a version of Resurrector that didn't look. Would catch: "/cmd as sync_anchor" of an export that has no such setting."""
    bag, index = record(anywhere / "b.mcap", lambda t: 3 if t % 500 == 250 else 0), anywhere / "index.db"
    made(index)
    with closing(DatasetManager(index)) as mgr, monkeypatch.context() as m:
        m.setattr("resurrector.core.export.check_actions", lambda *_, **__: None)
        mgr.create_version("ds", "1", [BagRef(str(bag))], topics=["/obs"], export_format="rlds", action_topics=["/cmd"],
                           sync_config=SyncConfig("nearest"), downsample_hz=2)
    with pytest.raises((NotAnActionError, RuntimeError)) as e:
        if command:
            run_cli("dataset", "export", "ds", "1", "-o", anywhere / "out", "--db", index)
        else:
            with closing(DatasetManager(index)) as mgr:
                mgr.export_version("ds", "1", anywhere / "out")
    of = " of a new version (`dataset add-version`)"
    said = (f"(/cmd as --sync-anchor{of}, without --downsample{of})" if command
            else "(/cmd as anchor of a new version, without downsample_hz of a new version)")
    assert said in str(e.value), e.value


def test_the_rate_of_a_lerobot_dataset_has_the_name_the_caller_knows(tmp_path):
    bag = record(tmp_path / "b.mcap", lambda t: 3 if t % 500 == 250 else 0, (0, 3000))
    for run, setting in (
        (lambda out: BagFrame(bag).export(["/obs"], "lerobot", output=out, action_topics=["/cmd"], downsample_hz=2), "downsample_hz"),
        (lambda out: export_lerobot([BagFrame(bag)], ["/obs"], out, fps=2, action_topics=["/cmd"]), "fps"),
    ):
        with pytest.raises(NotAnActionError, match=rf"the rate \(2 frames a second, set with {setting}\)"):
            run(tmp_path / "out")


def random_times(rng: random.Random, step: int) -> list[int]:
    t, end = sorted(rng.sample(range(0, 600, 5), 2))
    out = []
    while t <= end:
        out.append(t)
        t += step if rng.random() < 0.7 else rng.randint(1, 3 * step)
    return out


@pytest.mark.parametrize("seed", range(4))
def test_the_rows_are_those_the_exporters_make(tmp_path, seed):
    """Message i of /cmd says i, so the rows show which they took. One in eight of /rare has a number. Would catch: a
    row's neighbor, a tie, a tolerance, a frame or the order of two bags counted otherwise than by the exporters."""
    rng = random.Random(seed)
    checked = {True: 0, False: 0}
    for k in range(80):
        def write(name):
            obs, cmd = random_times(rng, rng.choice([5, 20, 50])), random_times(rng, rng.choice([5, 10, 50]))
            write_typed_bag(tmp_path / name, dict.fromkeys(["/obs", "/cmd", "/rare"], OBS), sorted(
                [(t * MS, "/obs", {"x": 0}) for t in obs] + [(t * MS, "/cmd", {"x": t}) for t in cmd]
                + [(t * MS, "/rare", {"x": 1 if rng.random() < 1 / 8 else math.nan}) for t in cmd], key=lambda m: m[0]))
            return tmp_path / name, obs, cmd

        path, obs, cmd = write(f"{k}.mcap")
        topics = ["/obs", "/cmd", "/rare"]
        if k % 4:
            bag = BagFrame(path)
            if k % 4 == 3:  # two bags, in either order, that mostly overlap
                other, _, more = write(f"{k}b.mcap")
                bag, cmd = concatenate_bags([path, other], mode=rng.choice(["time", "index"])), sorted(cmd + more)
            rows = Rows("rlds", rng.choice([None, 7, 30]), rng.choice(["nearest", "sample_and_hold", "interpolate"]),
                        rng.choice([None, 0, 5, 7.5, 20, 100]), "/obs")
            table = pl.concat(synced_chunks(bag, topics, rows.method, rows.hz, rows.tolerance_ms, rows.anchor),
                              how="diagonal_relaxed")
            values, rare = table["cmd__x"].to_list(), table["rare__x"].to_list()
        else:
            bag, rows = BagFrame(path), Rows("lerobot", rng.choice([5, 10, 50]))
            if max(obs[0], cmd[0]) > min(t[-1] for t in (obs, cmd) if len(t) > 1 or t is obs):
                continue  # no frame can hold both
            values, rare = _plan_episode(bag, topics, ["/cmd", "/rare"], rows.hz, False).action.T.tolist()
        these = EpisodeRows(rows, bag, topics, ["/cmd", "/rare"])
        used = []
        for v in values:  # between two messages, both were used
            if v is not None and not math.isnan(v):
                used += [max(t for t in cmd if t <= v + 1e-6), min(t for t in cmd if t >= v - 1e-6)]
        assert these.taken("/cmd") == ((T0 + min(used) * MS, T0 + max(used) * MS) if used else None), (k, rows)
        has = any(v is not None and not math.isnan(v) for v in rare)
        assert these.value_of("/rare")[0] == has, (k, rows)
        assert these.value_of("/cmd")[0] == bool(used), (k, rows)
        checked[has] += 1
    assert min(checked.values()) > 5, checked


@pytest.mark.parametrize("split", [None, {"train": 0.5, "val": 0.5}])
def test_an_observation_without_a_number_in_the_frames_is_listed(tmp_path, caplog, split):
    """Would catch: "has no numeric fields" of a topic that has some, and no word of it in the export's listing."""
    bag = record(tmp_path / "b.mcap", lambda t: 0 if t <= 2000 else 3)
    with caplog.at_level(logging.WARNING):
        BagFrame(bag).export(["/obs", "/cmd"], "lerobot", output=tmp_path / "out", split=split)
    skipped = {(s["topic"], s["reason"]) for s in read_listing(tmp_path / "out")["skipped_topics"]}
    assert ("/cmd", "no numbers in the dataset's frames") in skipped
    assert "Topic /cmd has no numbers in the dataset's frames, so it is not in the dataset" in caplog.text


def test_an_agent_reads_once_that_a_topic_was_left_out(anywhere, fake_lerobot, monkeypatch):  # noqa: F811
    """Would catch: the same thing in skipped_topics and again as a note."""
    monkeypatch.setattr("resurrector.core.export.dependency_error", lambda format: None)  # with LeRobot or without
    bag = record(anywhere / "b.mcap", lambda t: 0 if t <= 2000 else 3)
    result = tools.call("export", {"bag": str(bag), "topics": ["/obs", "/cmd"], "format": "lerobot"},
                        tools.make_context(anywhere / "out"))
    assert [t["topic"] for t in result["skipped_topics"]] == ["/cmd"], result
    assert not [n for n in result.get("notes", []) if "/cmd" in n]
