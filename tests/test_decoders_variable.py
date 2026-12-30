"""``RESURRECTOR_DECODERS`` names the user's decoders for every command, Python and the dashboard. A Python file in
it was read once a type had no decoder, too late for the type that asked, and never for one that has."""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import threading
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

import resurrector
from resurrector.agent import tools
from resurrector.cli.main import app as cli
from resurrector.core.bag_frame import BagFrame
from resurrector.dashboard.api import app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import custom_decoders
from resurrector.ingest.parser import _DECODER_REGISTRY, list_decoders, register_decoder, unregister_decoder
from tests.fixtures.typed_bag import write_typed_bag
from tests.fixtures.undecodable_bag import GIZMO_TYPE, write_msg_folder, write_undecodable_bag

N = "my_msgs/msg/N"
IMU = "sensor_msgs/msg/Imu"


@pytest.fixture(autouse=True)
def _own_decoders(tmp_path, monkeypatch):
    kept = dict(_DECODER_REGISTRY)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path.parent))
    monkeypatch.setenv("COLUMNS", "300")
    variable(monkeypatch)
    yield
    custom_decoders._reset_for_tests()
    _DECODER_REGISTRY.clear()
    _DECODER_REGISTRY.update(kept)


def variable(monkeypatch, *paths) -> None:
    """As in a new process with the variable set to ``paths``."""
    monkeypatch.setenv(custom_decoders.ENV_VAR, os.pathsep.join(map(str, paths)))
    custom_decoders._reset_for_tests()


def decoder(path: Path, msg_type: str, field: str = "mine", before: str = "") -> Path:
    path.write_text(f"{before}\nfrom resurrector import register_decoder\n"
                    f"register_decoder({msg_type!r}, lambda raw: {{{field!r}: float(len(raw))}})\n")
    return path


@pytest.fixture(scope="module")
def bags(tmp_path_factory) -> dict[str, tuple[Path, str, str]]:
    """``{who decodes the type: (bag, topic, type)}``."""
    root = tmp_path_factory.mktemp("bags")
    embedded = write_typed_bag(root / "n.mcap", {"/n": (N, "float64 x\n")}, [(i * 10**8, "/n", {"x": i}) for i in range(20)])
    return {"nothing": (write_undecodable_bag(root / "gizmo.mcap", n=20), "/gizmo", GIZMO_TYPE), "the bag": (embedded, "/n", N),
            "Resurrector": (generate_bag(root / "demo.mcap", BagConfig(duration_sec=0.5)), "/imu/data", IMU)}


def run(*args) -> str:
    r = CliRunner().invoke(cli, [str(a) for a in args])
    assert r.exit_code == 0, r.output
    return r.stdout


def by_python(bag, topic, out):
    return BagFrame(bag)[topic].to_polars().columns[1:]


def by_messages(bag, topic, out):
    return list(next(iter(BagFrame(bag)[topic].iter_messages())).data)


def by_sync(bag, topic, out):
    return [c.rpartition("__")[2] for c in BagFrame(bag).sync([topic]).columns if c != "timestamp_ns"]


def by_export(bag, topic, out, *more):
    run("export", bag, "-t", topic, "-f", "csv", "-o", out, *more)
    [table] = out.rglob("*.csv")
    return table.read_text().splitlines()[0].split(",")[1:]


def by_tool(bag, topic, out):
    return list(json.loads(run("tool", "topic_stats", "--bag", bag, "--topic", topic))["fields"])


def by_agent(bag, topic, out):
    return list(tools.call("topic_stats", {"bag": str(bag), "topic": topic})["fields"])


def by_dashboard(bag, topic, out):
    run("scan", bag)
    client = TestClient(app)
    [found] = client.get("/api/bags").json()
    r = client.get(f"/api/bags/{found['id']}/topics{topic}", params={"limit": 3})
    assert r.status_code == 200, r.text
    return [c for c in r.json()["columns"] if c != "timestamp_ns"]


WAYS = [by_python, by_messages, by_sync, by_export, by_tool, by_agent, by_dashboard]


@pytest.mark.parametrize("known_to", ["nothing", "the bag", "Resurrector"])
@pytest.mark.parametrize("way", WAYS, ids=lambda f: f.__name__)
def test_a_python_decoder_in_the_variable_is_used(bags, tmp_path, monkeypatch, way, known_to):
    bag, topic, msg_type = bags[known_to]
    variable(monkeypatch, decoder(tmp_path / "mine.py", msg_type))
    fields = way(bag, topic, tmp_path / "out")
    assert [f if isinstance(f, str) else f["field"] for f in fields] == ["mine"]


@pytest.mark.parametrize("way", WAYS, ids=lambda f: f.__name__)
def test_a_msg_folder_in_the_variable_is_used(bags, tmp_path, monkeypatch, way):
    variable(monkeypatch, write_msg_folder(tmp_path / "ws"))
    fields = [f if isinstance(f, str) else f["field"] for f in way(*bags["nothing"][:2], tmp_path / "out")]
    assert {"x", "n"} <= set(fields) or way is by_messages and {"header", "x", "n"} == set(fields)


def test_a_folder_in_the_variable_does_not_replace_what_the_bag_says(bags, tmp_path, monkeypatch):
    """A workspace that moved on since the recording. A .msg file is for a type nothing else decodes."""
    folder = tmp_path / "ws" / "my_msgs" / "msg"
    folder.mkdir(parents=True)
    (folder / "N.msg").write_text("float64 renamed\n")
    variable(monkeypatch, tmp_path / "ws")
    assert by_python(*bags["the bag"][:2], None) == ["x"]


@pytest.mark.parametrize("how", ["--decoders", "load_decoders", "register_decoder", "registered before the first bag"])
def test_what_the_user_names_comes_before_the_variable(bags, tmp_path, monkeypatch, how):
    bag, topic, msg_type = bags["the bag"]
    variable(monkeypatch, decoder(tmp_path / "theirs.py", msg_type, "variable"))
    mine = decoder(tmp_path / "mine.py", msg_type)
    if how == "--decoders":
        assert by_export(bag, topic, tmp_path / "out", "--decoders", mine) == ["mine"]
        return
    if how != "registered before the first bag":
        assert by_python(bag, topic, None) == ["variable"]
    if how == "load_decoders":
        resurrector.load_decoders(mine)
    else:
        register_decoder(msg_type, lambda raw: {"mine": 1.0})
    assert by_python(bag, topic, None) == ["mine"]


def test_a_folder_given_comes_before_the_variables(bags, tmp_path, monkeypatch):
    old, new = write_msg_folder(tmp_path / "old"), write_msg_folder(tmp_path / "new")
    [text] = old.rglob("Gizmo.msg")
    text.write_text("std_msgs/Header header\nfloat64 old_x\nint32 old_n\n")
    variable(monkeypatch, old)
    assert "old_x" in by_python(*bags["nothing"][:2], None)
    variable(monkeypatch, old)
    fields = by_export(*bags["nothing"][:2], tmp_path / "out", "--decoders", new)
    assert "x" in fields and "old_x" not in fields


def test_another_process_gets_the_same_from_the_loaded_paths(bags, tmp_path, monkeypatch):
    """`bridge playback` starts one with these. Would catch: the variable's decoder replacing the option's there."""
    bag, topic, msg_type = bags["the bag"]
    theirs, mine = decoder(tmp_path / "theirs.py", msg_type, "variable"), decoder(tmp_path / "mine.py", msg_type)
    variable(monkeypatch, theirs)
    resurrector.load_decoders(mine)
    assert by_python(bag, topic, None) == ["mine"]
    paths = custom_decoders.loaded_paths()
    assert paths == [theirs.resolve(), mine.resolve()]
    variable(monkeypatch)
    for path in paths:
        resurrector.load_decoders(path)
    assert by_python(bag, topic, None) == ["mine"]


def test_several_paths_the_later_first(bags, tmp_path, monkeypatch):
    bag, topic, msg_type = bags["the bag"]
    monkeypatch.chdir(tmp_path)
    decoder(tmp_path / "a.py", msg_type, "a")
    decoder(tmp_path / "b.py", msg_type, "b")
    variable(monkeypatch, "a.py", write_msg_folder(tmp_path / "ws"), "", " b.py ")
    assert by_python(bag, topic, None) == ["b"]
    assert "x" in by_python(*bags["nothing"][:2], None)


@pytest.mark.parametrize("entry, said", [("gone.py", "No such file or folder"), ("exits.py", "SystemExit while loading"),
                                         ("raises.py", "RuntimeError while loading: boom"), ("empty.py", "registered no decoder")])
def test_a_file_that_does_not_load_is_said_once(bags, tmp_path, monkeypatch, caplog, entry, said):
    """Also when each type has a decoder, where a mistyped path was never looked at."""
    decoder(tmp_path / "exits.py", N, before="import sys; sys.exit(0)")
    decoder(tmp_path / "raises.py", N, before="raise RuntimeError('boom')")
    (tmp_path / "empty.py").write_text("x = 1\n")
    variable(monkeypatch, tmp_path / entry)
    with caplog.at_level(logging.WARNING):
        assert by_python(*bags["the bag"][:2], None) == by_python(*bags["the bag"][:2], None) == ["x"]
    [warned] = [r.getMessage() for r in caplog.records if "RESURRECTOR_DECODERS" in r.getMessage()]
    assert said in warned


def test_a_decoder_file_that_exits_does_not_end_the_command_with_success(bags, tmp_path):
    """`sys.exit(main())` at the end of a script. Would catch: exit 0 and nothing written."""
    exits = decoder(tmp_path / "exits.py", GIZMO_TYPE, before="import sys; sys.exit(0)")
    r = CliRunner().invoke(cli, ["export", str(bags["nothing"][0]), "-t", "/gizmo", "-o", str(tmp_path / "out"), "--decoders", str(exits)])
    assert r.exit_code == 1 and "SystemExit while loading" in " ".join(r.output.split())


def test_a_file_that_prints_leaves_the_json_whole(bags, tmp_path):
    env = {**os.environ, "RESURRECTOR_DECODERS": str(decoder(tmp_path / "says.py", N, before="print('hello')")),
           "PYTHONPATH": str(Path(resurrector.__file__).parents[1])}
    r = subprocess.run([sys.executable, "-m", "resurrector.cli.main", "info", str(bags["the bag"][0]), "--json", "-"],
                       env=env, capture_output=True, text=True, timeout=60)
    assert json.loads(r.stdout)["topics"], r.stderr


def test_a_decoder_that_is_removed_stays_removed(bags, tmp_path, monkeypatch):
    bag, topic, msg_type = bags["the bag"]
    variable(monkeypatch, decoder(tmp_path / "mine.py", msg_type))
    assert msg_type in list_decoders()
    variable(monkeypatch, tmp_path / "mine.py")
    assert unregister_decoder(msg_type)
    assert by_python(bag, topic, None) == ["x"]


def test_a_thread_waits_for_the_file_another_one_loads(bags, tmp_path, monkeypatch):
    """Would catch: two cells of the dashboard at once, one of them with the bag's own fields."""
    bag, topic, msg_type = bags["the bag"]
    variable(monkeypatch, decoder(tmp_path / "slow.py", msg_type, before="import time; time.sleep(0.3)"))
    got = []
    threads = [threading.Thread(target=lambda: got.append(by_python(bag, topic, None))) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    assert got == [["mine"]] * 4


def test_a_decoder_file_that_reads_a_bag_as_it_loads(bags, tmp_path, monkeypatch):
    bag, topic, msg_type = bags["the bag"]
    reads = f"from resurrector import BagFrame\nassert BagFrame({str(bag)!r})[{topic!r}].to_polars().height == 20"
    variable(monkeypatch, decoder(tmp_path / "reads.py", msg_type, before=reads))
    assert by_python(bag, topic, None) == ["mine"]
