"""An action is checked where the dataset has rows. A command's messages after
the last frame refused an export they aren't in, and numbers only there made a
dataset without an action, or with NaN for it in each step, a success."""

from __future__ import annotations

import logging
import math
import random
from contextlib import closing
from pathlib import Path

import polars as pl
import pytest

from resurrector.core import rows_taken
from resurrector.core.bag_frame import BagFrame
from resurrector.core.concatenated import concatenate_bags
from resurrector.core.dataset import BagRef, DatasetManager, SyncConfig
from resurrector.core.exceptions import NotAnActionError
from resurrector.core.export import Exporter, synced_chunks
from resurrector.core.lerobot_export import _plan_episode
from resurrector.core.output_folder import read_listing
from resurrector.core.rows_taken import NONE_TAKEN, Rows
from resurrector.core.splits import split_export
from tests.fixtures.rlds import read_rlds
from tests.fixtures.typed_bag import T0, write_typed_bag
from tests.test_action_topics import SITES, _writers, action_of, fake_lerobot  # noqa: F401  (two fixtures)

MS = 1_000_000
OBS = ("my_msgs/msg/Obs", "float64 x\n")
CMD = ("my_msgs/msg/Cmd", "float64[] q\n")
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
    assert f"it has no data where the dataset has {'frames' if format == 'lerobot' else 'rows'}, and " in said
    assert f"To export it anyway, use {option}." in said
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
    said = (r"/cmd \(my_msgs/msg/Cmd\) isn't taken as the action: no row takes any of its 17 messages \(nearest, 50 ms, set with "
            r"tolerance_ms\), and the action would have only q.0, q.1, q.2, without a value\.")
    with pytest.raises(NotAnActionError, match=said) as e:
        export(far, tmp_path / "out", "rlds")
    assert e.value.nothing_left
    export(far, tmp_path / "wide", "rlds", sync_tolerance_ms=200)
    good = record(tmp_path / "good.mcap", lambda t: 3)
    with closing(DatasetManager(tmp_path / "index.db")) as mgr, caplog.at_level(logging.WARNING):
        mgr.create("ds")
        mgr.create_version("ds", "1", [BagRef(str(good)), BagRef(str(far))], topics=["/obs"], export_format="rlds",
                           action_topics=["/cmd"], sync_config=SyncConfig("nearest"))
        assert "No step has a value" not in caplog.text
        mgr.export_version("ds", "1", tmp_path / "both")
    [warned] = [r.getMessage() for r in caplog.records if "No step has a value" in r.getMessage()]
    assert "far.mcap" in warned and "/cmd, though it has 17 messages" in warned and "good.mcap" not in warned


@FORMATS
@pytest.mark.parametrize("split", [False, True])
def test_the_writers_refuse_an_action_that_no_row_has(tmp_path, fake_lerobot, format, split):  # noqa: F811
    """/cmd has numbers between two rows only, which the check before the export can't see. Would catch: a dataset
    without an action. With a value in one split, or the option, it is one."""
    row, settings = "frame" if format == "lerobot" else "step", {"downsample_hz": 2}
    if split:
        settings["split"] = {"train": 0.5, "val": 0.5}
    between = record(tmp_path / "b.mcap", lambda t: 3 if t % 500 == 250 else 0, (0, 3000))
    with pytest.raises(NotAnActionError, match=f"isn't taken as the action: no {row} has a value of it. .*use allow_any_action=True"):
        export(between, tmp_path / "out", format, **settings)
    assert not (tmp_path / "out").exists() and fake_lerobot.create == []
    export(between, tmp_path / "any", format, **settings, allow_any_action=True)
    if format == "rlds" and split:
        once = record(tmp_path / "c.mcap", lambda t: 3 if t % 500 == 250 or t == 500 else 0, (0, 3000))
        export(once, tmp_path / "once", format, **settings)
        train, val = (read_rlds(tmp_path / "once" / s)[0]["steps"]["action/cmd__q.0"] for s in ("train", "val"))
        assert [v for v in train if v == v] == [500.0] and all(v != v for v in val)


@FORMATS
def test_an_action_of_nothing_but_nan(tmp_path, format):
    """Would catch: a dataset whose action is NaN throughout; and one refused for a split like that beside a good one."""
    def bag(last):
        msgs = [(t * MS, "/obs", {"x": t}) for t in range(0, 3001, 20)]
        msgs += [(t * MS, "/cmd", {"q": [1.0 if t < last else math.nan]}) for t in range(0, 3001, 50)]
        return write_typed_bag(tmp_path / f"{last}.mcap", {"/obs": OBS, "/cmd": CMD}, sorted(msgs, key=lambda m: m[0]))

    for split in (None, {"train": 0.5, "val": 0.5}):
        with pytest.raises(NotAnActionError, match=f"no {'frame' if format == 'lerobot' else 'step'} has a value of it"):
            export(bag(0), tmp_path / "no", format, split=split)
    assert not (tmp_path / "no").exists()
    export(bag(1500), tmp_path / "out", format, split={"train": 0.5, "val": 0.5})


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
    with pytest.raises(NotAnActionError, match=r"isn't taken as the action in c\.mcap: its q \("):
        Exporter().export(concatenate_bags([first, wrong]), ["/obs"], output_dir=tmp_path / "no", **settings)


@FORMATS
def test_a_command_of_one_length_is_read_once(tmp_path, monkeypatch, format):
    """Would catch: every export reading its action twice for what only a list that changes length needs."""
    def no(*_):
        raise AssertionError("read the times")

    bag = record(tmp_path / "b.mcap", lambda t: 3)
    monkeypatch.setattr(rows_taken, "_times", no)
    export(bag, tmp_path / "out", format)
    with pytest.raises(AssertionError, match="read the times"):
        export(record(tmp_path / "c.mcap", lambda t: 3 + (t > 2500)), tmp_path / "out", format, overwrite=True)


def random_times(rng: random.Random, step: int) -> list[int]:
    t, end = sorted(rng.sample(range(0, 600, 5), 2))
    out = []
    while t <= end:
        out.append(t)
        t += step if rng.random() < 0.7 else rng.randint(1, 3 * step)
    return out


@pytest.mark.parametrize("seed", range(4))
def test_the_range_is_that_of_the_rows_the_exporters_make(tmp_path, seed):
    """Message i of /cmd says i, so the rows show which they took. Would catch: a row's neighbor, a tie, a tolerance or
    a frame counted otherwise than by the exporters."""
    rng = random.Random(seed)
    checked = 0
    for k in range(60):
        obs, cmd = random_times(rng, rng.choice([5, 20, 50])), random_times(rng, rng.choice([5, 10, 50]))
        bag = BagFrame(write_typed_bag(tmp_path / f"{k}.mcap", {"/obs": OBS, "/cmd": OBS}, sorted(
            [(t * MS, "/obs", {"x": 0}) for t in obs] + [(t * MS, "/cmd", {"x": i}) for i, t in enumerate(cmd)], key=lambda m: m[0])))
        if k % 3:
            rows = Rows("rlds", rng.choice([None, 7, 30]), rng.choice(["nearest", "sample_and_hold", "interpolate"]),
                        rng.choice([None, 0, 5, 7.5, 20, 100]), "/obs", rng.choice(["null", "hold"]))
            table = pl.concat(synced_chunks(bag, ["/obs", "/cmd"], rows.method, rows.hz, rows.tolerance_ms, rows.anchor, rows.boundary),
                              how="diagonal_relaxed")
            values = table["cmd__x"].to_list()
        else:
            rows = Rows("lerobot", rng.choice([5, 10, 50]))
            if max(obs[0], cmd[0]) > min(t[-1] for t in (obs, cmd) if len(t) > 1 or t is obs):
                continue  # no frame can hold both
            values = _plan_episode(bag, ["/obs", "/cmd"], ["/cmd"], rows.hz, False).action[:, 0].tolist()
        has = [v is not None and not math.isnan(v) for v in values]
        used = [T0 + cmd[i] * MS for v, known in zip(values, has) if known for i in (math.floor(v), math.ceil(v))]
        taken = rows.taken(bag, ["/obs", "/cmd"], ["/cmd"], "/cmd")
        first, last = taken or (T0 + cmd[0] * MS, T0 + cmd[-1] * MS)
        assert not used or taken != NONE_TAKEN and first <= min(used) and max(used) <= last, (k, rows)
        assert not has[0] or first == min(used), (k, rows)
        assert not has[-1] or last == max(used), (k, rows)
        alike = rows.taken(bag, ["/obs", "/cmd"], ["/cmd"], "/cmd", alike=True)
        assert not used or alike is None or alike[0] <= min(used) and max(used) <= alike[1], (k, rows)
        checked += bool(used)
    assert checked > 20


@pytest.mark.parametrize("split", [None, {"train": 0.5, "val": 0.5}])
def test_an_observation_without_a_number_in_the_frames_is_listed(tmp_path, caplog, split):
    """Would catch: "has no numeric fields" of a topic that has some, and no word of it in the export's listing."""
    bag = record(tmp_path / "b.mcap", lambda t: 0 if t <= 2000 else 3)
    with caplog.at_level(logging.WARNING):
        BagFrame(bag).export(["/obs", "/cmd"], "lerobot", output=tmp_path / "out", split=split)
    skipped = {(s["topic"], s["reason"]) for s in read_listing(tmp_path / "out")["skipped_topics"]}
    assert ("/cmd", "no numbers in the dataset's frames") in skipped
    assert "Topic /cmd has no numbers in the dataset's frames, so it is not in the dataset" in caplog.text
