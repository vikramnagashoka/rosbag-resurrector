"""``RESURRECTOR_DECODERS`` names the user's decoders for every command, Python and the dashboard. A Python file in
it was read once a type had no decoder, too late for the type that asked, and never for one that has."""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

import resurrector
from resurrector.agent import tools
from resurrector.cli.main import app as cli
from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import DecodersStillLoadingError
from resurrector.dashboard.api import app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import custom_decoders
from resurrector.ingest.parser import _DECODER_REGISTRY, described, list_decoders, register_decoder, unregister_decoder
from tests.fixtures.typed_bag import write_typed_bag
from tests.fixtures.undecodable_bag import GIZMO_TYPE, write_msg_folder, write_undecodable_bag
from tests.test_bridge_api import _free_port

N = "my_msgs/msg/N"
IMU = "sensor_msgs/msg/Imu"
AT_START = dict(_DECODER_REGISTRY)


@pytest.fixture(autouse=True)
def _own_decoders(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path.parent))
    monkeypatch.setenv("COLUMNS", "300")
    variable(monkeypatch)
    yield
    variable(monkeypatch)


def variable(monkeypatch, *paths) -> None:
    """As in a new process with the variable set to ``paths``."""
    monkeypatch.setenv(custom_decoders.ENV_VAR, os.pathsep.join(map(str, paths)))
    custom_decoders._reset_for_tests()
    _DECODER_REGISTRY.clear()
    _DECODER_REGISTRY.update(AT_START)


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


@pytest.mark.parametrize("variables, given", [("py", "folder"), ("folder", "py")])
def test_a_python_decoder_comes_before_a_folder_wherever_each_is_named(bags, tmp_path, monkeypatch, variables, given):
    """A .msg file is for a type nothing else decodes. README says so; it said that what is given always came first."""
    paths = {"py": decoder(tmp_path / "mine.py", GIZMO_TYPE), "folder": write_msg_folder(tmp_path / "ws")}
    variable(monkeypatch, paths[variables])
    assert by_export(*bags["nothing"][:2], tmp_path / "out", "--decoders", paths[given]) == ["mine"]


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
    variable(monkeypatch, "a.py", "b.py", "a.py")
    assert by_python(bag, topic, None) == ["a"]


def test_a_path_loaded_again_comes_last(bags, tmp_path, monkeypatch):
    """In this process, and in one that loads the same paths in their order."""
    bag, topic, msg_type = bags["the bag"]
    a, b = decoder(tmp_path / "a.py", msg_type, "a"), decoder(tmp_path / "b.py", msg_type, "b")
    for path in (a, b, a):
        resurrector.load_decoders(path)
    assert by_python(bag, topic, None) == ["a"]
    assert custom_decoders.loaded_paths() == [b.resolve(), a.resolve()]


@pytest.mark.parametrize("kind", ["py", "folder"])
def test_a_variable_that_is_set_after_the_first_read(bags, tmp_path, monkeypatch, kind):
    """In a notebook, with os.environ. Would catch: each later read refused, as though it weren't set."""
    by_python(*bags["the bag"][:2], None)
    with pytest.raises(resurrector.UndecodableTopicError):
        by_python(*bags["nothing"][:2], None)
    path = decoder(tmp_path / "mine.py", GIZMO_TYPE) if kind == "py" else write_msg_folder(tmp_path / "ws")
    monkeypatch.setenv(custom_decoders.ENV_VAR, str(path))
    assert ("mine" if kind == "py" else "x") in by_python(*bags["nothing"][:2], None)


SEQUENCES = [("a", "a"), ("ab", "b"), ("ba", "a"), ("b", "b"), ("ac", "c"), ("cb", "b"), ("aba", "a"), ("", "built in"), ("c", "c")]


@pytest.mark.parametrize("known_to", ["the bag", "Resurrector"])
def test_each_value_of_the_variable_counts_from_the_next_read(bags, tmp_path, monkeypatch, known_to):
    """As in a new process. Would catch: c still used after "a:c" became "c:b", or nothing."""
    bag, topic, msg_type = bags[known_to]
    built_in = by_python(bag, topic, None)
    for n in "abc":
        decoder(tmp_path / f"{n}.py", msg_type, n)
    for names, used in SEQUENCES:
        monkeypatch.setenv(custom_decoders.ENV_VAR, os.pathsep.join(str(tmp_path / f"{n}.py") for n in names))
        assert by_python(bag, topic, None) == (built_in if used == "built in" else [used]), names
        assert custom_decoders.loaded_paths() == [(tmp_path / f"{n}.py").resolve() for n in dict.fromkeys(reversed(names))][::-1], names
    # What the program registers stays, whatever the variable names next.
    register_decoder(msg_type, lambda raw: {"own": 1.0})
    for names in ("a", ""):
        monkeypatch.setenv(custom_decoders.ENV_VAR, os.pathsep.join(str(tmp_path / f"{n}.py") for n in names))
        assert by_python(bag, topic, None) == ["own"]


@pytest.mark.parametrize("known_to", ["the bag", "Resurrector"])
def test_what_else_happened_before_the_variable_changes(bags, tmp_path, monkeypatch, known_to):
    """Would catch: the variable's decoder kept after a file failed that replaced it, and one that comes back."""
    bag, topic, msg_type = bags[known_to]
    built_in = by_python(bag, topic, None)
    variable(monkeypatch, decoder(tmp_path / "mine.py", msg_type))
    fails = decoder(tmp_path / "fails.py", msg_type, "fails")
    fails.write_text(fails.read_text() + "raise RuntimeError('boom')\n")
    with pytest.raises(ValueError, match="boom"):
        resurrector.load_decoders(fails)
    assert by_python(bag, topic, None) == ["mine"]
    monkeypatch.setenv(custom_decoders.ENV_VAR, "")
    assert by_python(bag, topic, None) == built_in
    variable(monkeypatch, tmp_path / "mine.py")
    assert unregister_decoder(msg_type)
    monkeypatch.setenv(custom_decoders.ENV_VAR, "")
    assert msg_type not in list_decoders()


def test_each_folder_in_the_variable_counts_from_the_next_read(bags, tmp_path, monkeypatch):
    folders = {n: write_msg_folder(tmp_path / n) for n in "ab"}
    for n, folder in folders.items():
        [text] = folder.rglob("Gizmo.msg")
        text.write_text(f"std_msgs/Header header\nfloat64 {n}_x\nint32 n\n")
    for names in ("a", "ab", "ba", "b"):
        monkeypatch.setenv(custom_decoders.ENV_VAR, os.pathsep.join(str(folders[n]) for n in names))
        assert [f for f in by_python(*bags["nothing"][:2], None) if f.endswith("_x")] == [f"{names[-1]}_x"]
    monkeypatch.setenv(custom_decoders.ENV_VAR, "")
    with pytest.raises(resurrector.UndecodableTopicError):
        by_python(*bags["nothing"][:2], None)


@pytest.fixture
def shared(tmp_path, monkeypatch):
    """Two decoder files that register one function, which a module of the user's has."""
    (tmp_path / "lib").mkdir()
    (tmp_path / "lib" / "my_robot_decoders.py").write_text("def decode(raw):\n    return {'mine': float(len(raw))}\n")
    monkeypatch.syspath_prepend(str(tmp_path / "lib"))
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(tmp_path / "lib"), str(Path(resurrector.__file__).parents[1])]))
    for name in ("shared.py", "again.py"):
        (tmp_path / name).write_text(f"from my_robot_decoders import decode\nfrom resurrector import register_decoder\nregister_decoder({N!r}, decode)\n")
    variable(monkeypatch, tmp_path / "shared.py")
    yield tmp_path
    sys.modules.pop("my_robot_decoders", None)


@pytest.mark.parametrize("name", ["shared.py", "again.py"])
def test_a_function_that_is_registered_already(bags, shared, name):
    """Would catch: "ran but registered no decoder" of a file that the variable names too."""
    bag, topic, msg_type = bags["the bag"]
    assert by_export(bag, topic, shared / "out", "--decoders", shared / name) == ["mine"]
    assert resurrector.load_decoders(shared / name) == [msg_type] == resurrector.load_decoders(shared / name)
    assert by_python(bag, topic, None) == ["mine"]


def test_the_dashboards_bridge_with_such_a_file(bags, shared):
    """It's given each loaded path, and has the variable too. Would catch: 400, "Bridge exited during startup"."""
    bag, topic, _ = bags["the bag"]
    client = TestClient(app)
    run("scan", bag)
    [found] = client.get("/api/bags").json()
    assert client.get(f"/api/bags/{found['id']}/topics{topic}", params={"limit": 3}).status_code == 200
    r = client.post("/api/bridge/start", json={"mode": "playback", "bag_path": str(bag), "port": _free_port(), "topics": [topic]})
    try:
        assert r.status_code == 200, r.text
    finally:
        client.post("/api/bridge/stop")


def test_a_file_that_registers_in_a_thread(bags, tmp_path):
    path = tmp_path / "threads.py"
    path.write_text(f"import threading\nfrom resurrector import register_decoder\nt = threading.Thread(target=register_decoder, "
                    f"args=({N!r}, lambda raw: {{'mine': 1.0}}))\nt.start()\nt.join()\n")
    assert resurrector.load_decoders(path) == [N]
    assert by_python(*bags["the bag"][:2], None) == ["mine"]


def test_a_variable_that_gets_one_more_path(bags, tmp_path, monkeypatch):
    """Each file runs once, the later path counts, and what the program registers comes before both."""
    bag, topic, msg_type = bags["the bag"]
    ran = tmp_path / "ran.txt"
    a, b, c = (decoder(tmp_path / f"{n}.py", msg_type, n, before=f"open({str(ran)!r}, 'a').write({n!r})") for n in "abc")
    variable(monkeypatch, a)
    assert by_python(bag, topic, None) == ["a"]
    monkeypatch.setenv(custom_decoders.ENV_VAR, os.pathsep.join(map(str, (a, b))))
    assert by_python(bag, topic, None) == by_python(bag, topic, None) == ["b"]
    register_decoder(msg_type, lambda raw: {"own": 1.0})
    monkeypatch.setenv(custom_decoders.ENV_VAR, os.pathsep.join(map(str, (a, b, c))))
    assert by_python(bag, topic, None) == ["own"]
    resurrector.load_decoders(b)
    assert by_python(bag, topic, None) == ["b"] and ran.read_text() == "abcb"


def test_what_a_server_is_given_is_loaded_once(bags, tmp_path, monkeypatch):
    """`mcp --decoders` adds the path to the variable, for the commands it suggests."""
    ran = tmp_path / "ran.txt"
    mine = decoder(tmp_path / "mine.py", N, before=f"open({str(ran)!r}, 'a').write('x')")
    resurrector.load_decoders(mine)
    monkeypatch.setenv(custom_decoders.ENV_VAR, str(mine.resolve()))
    assert by_python(*bags["the bag"][:2], None) == ["mine"] and ran.read_text() == "x"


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


@pytest.mark.parametrize("args", [["info", "BAG", "--json", "-"], ["tool", "bag_summary", "--bag", "BAG"],
                                  ["tool", "topic_stats", "--bag", "BAG", "--topic", "/n"]])
def test_a_file_that_prints_leaves_the_json_whole(bags, tmp_path, args):
    """Would catch: "hello" before the JSON of `resurrector tool`, which is all an agent reads."""
    env = {**os.environ, "RESURRECTOR_DECODERS": str(decoder(tmp_path / "says.py", N, before="print('hello')")),
           "PYTHONPATH": str(Path(resurrector.__file__).parents[1])}
    r = subprocess.run([sys.executable, "-m", "resurrector.cli.main", *(str(bags["the bag"][0]) if a == "BAG" else a for a in args)],
                       env=env, capture_output=True, text=True, timeout=60)
    assert json.loads(r.stdout), r.stderr
    assert r.stderr.count("hello") == 1


def half(path: Path, msg_type: str) -> Path:
    """A file that registers a decoder, removes another and then fails."""
    decoder(path, msg_type)
    path.write_text(path.read_text() + f"from resurrector import unregister_decoder\nunregister_decoder({IMU!r})\nraise RuntimeError('boom')\n")
    return path


@pytest.mark.parametrize("how", ["variable", "load_decoders"])
def test_a_file_that_fails_half_way_changes_nothing(bags, tmp_path, monkeypatch, caplog, how):
    """Would catch: "can't load half.py", and its decoder used all the same, with answers kept as those of no decoder."""
    before, none = by_python(*bags["Resurrector"][:2], None), custom_decoders.definitions_fingerprint()
    path = half(tmp_path / "half.py", N)
    if how == "variable":
        variable(monkeypatch, path)
    else:
        with pytest.raises(ValueError, match="RuntimeError while loading: boom"):
            resurrector.load_decoders(path)
    assert by_python(*bags["the bag"][:2], None) == ["x"]
    assert by_python(*bags["Resurrector"][:2], None) == before
    assert ("can't load" in caplog.text) == (how == "variable")
    assert custom_decoders.definitions_fingerprint() == none and custom_decoders.loaded_paths() == []


def test_a_file_that_reads_a_bag_and_registers_nothing(bags, tmp_path, monkeypatch):
    """Would catch: the types of the variable's file returned as this one's."""
    variable(monkeypatch, decoder(tmp_path / "theirs.py", N))
    reads = tmp_path / "reads.py"
    reads.write_text(f"from resurrector import BagFrame\nBagFrame({str(bags['the bag'][0])!r})['/n'].to_polars()\n")
    with pytest.raises(ValueError, match="registered no decoder"):
        resurrector.load_decoders(reads)


def test_answers_are_kept_apart_for_each_set_of_decoders(bags, tmp_path, monkeypatch):
    """The caches of the agent tools and the dashboard have this in their keys, before anything is read."""
    seen = [custom_decoders.definitions_fingerprint()]
    mine, ws = decoder(tmp_path / "mine.py", N), write_msg_folder(tmp_path / "ws")
    for paths in ([mine], [mine, decoder(tmp_path / "more.py", GIZMO_TYPE)]):
        variable(monkeypatch, *paths)
        seen.append(custom_decoders.definitions_fingerprint())
    variable(monkeypatch, ws)
    custom_decoders.load_env_decoders()
    seen.append(custom_decoders.definitions_fingerprint())
    [text] = ws.rglob("Gizmo.msg")
    text.write_text(text.read_text() + "float64 more\n")
    seen.append(custom_decoders.definitions_fingerprint())
    assert len(set(seen)) == 5
    variable(monkeypatch, mine)
    assert custom_decoders.definitions_fingerprint() == seen[1]


def test_a_picture_that_the_variable_decodes_is_not_its_size_alone(tmp_path, monkeypatch):
    """The first question asked of a topic. Would catch: "its pictures would be an observation" of a command."""
    bag = generate_bag(tmp_path / "demo.mcap", BagConfig(duration_sec=0.5))
    variable(monkeypatch)
    assert described(BagFrame(bag)["/camera/rgb"]).alone
    view = BagFrame(bag)["/camera/rgb"]
    variable(monkeypatch, decoder(tmp_path / "mine.py", "sensor_msgs/msg/Image"))
    assert not described(view).alone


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


def test_a_decoder_file_that_reads_a_bag_as_it_loads(bags, tmp_path, monkeypatch, caplog):
    """Would catch: a file that loads itself, over and over."""
    bag, topic, msg_type = bags["the bag"]
    ran = tmp_path / "ran.txt"
    reads = (f"open({str(ran)!r}, 'a').write('x')\nfrom resurrector import BagFrame\n"
             f"assert BagFrame({str(bag)!r})[{topic!r}].to_polars().height == 20")
    variable(monkeypatch, decoder(tmp_path / "reads.py", msg_type, before=reads))
    assert by_python(bag, topic, None) == ["mine"]
    assert ran.read_text() == "x" and caplog.messages == []


POOL = """
from concurrent.futures import ThreadPoolExecutor
from resurrector import BagFrame
with ThreadPoolExecutor(2) as pool:
    list(pool.map(lambda _: BagFrame({bag!r})[{topic!r}].to_polars(), range(6)))
"""


def test_a_decoder_file_that_reads_a_bag_in_threads_has_an_end(bags, tmp_path, monkeypatch, caplog):
    """The threads wait for the file, and it for them. Would catch: a command that never ends, and says nothing."""
    bag, topic, msg_type = bags["the bag"]
    monkeypatch.setattr(custom_decoders, "_WAIT_SEC", 0.3)
    waits, lock = [], custom_decoders._env_lock

    class Counted:
        def acquire(self, timeout):
            waits.append(timeout)
            return lock.acquire(timeout=timeout)

        def release(self):
            lock.release()

        def __enter__(self):
            return lock.__enter__()

        def __exit__(self, *exc):
            return lock.__exit__(*exc)

    monkeypatch.setattr(custom_decoders, "_env_lock", Counted())
    pool = decoder(tmp_path / "pool.py", msg_type, before=POOL.format(bag=str(bag), topic=topic))
    variable(monkeypatch, pool)
    got = []
    thread = threading.Thread(target=lambda: got.append(by_python(bag, topic, None)), daemon=True)
    started = time.monotonic()
    thread.start()
    thread.join(20)
    assert got == [["x"]] and time.monotonic() - started < 10
    assert waits.count(0.3) <= 3  # the command's own and, at most, the first of each of the 2 threads: not all 6 reads
    [said] = caplog.messages
    assert "can't load" in said and "pool.py" in said and "in threads of its own never is" in said
    variable(monkeypatch)
    resurrector.load_decoders(pool)  # nothing waits for it
    assert by_python(bag, topic, None) == ["mine"]


def test_the_dashboard_loads_the_files_before_it_serves(tmp_path, monkeypatch):
    """Would catch: the first pages waiting for a file that imports torch."""
    ran, seen = tmp_path / "ran.txt", []
    variable(monkeypatch, decoder(tmp_path / "mine.py", N, before=f"open({str(ran)!r}, 'a').write('x')"))
    monkeypatch.setattr("uvicorn.run", lambda *_, **__: seen.append(ran.read_text()))
    monkeypatch.setattr("resurrector.bridge.server.port_problem", lambda *_: "")
    run("dashboard", "--port", "8999")
    assert seen == ["x"]


def test_a_read_does_not_go_on_without_a_file_that_is_slow(bags, tmp_path, monkeypatch):
    """Would catch: the bag's own fields for a request that came while the user's decoder loaded."""
    bag, topic, msg_type = bags["the bag"]
    run("scan", bag)
    [found] = TestClient(app).get("/api/bags").json()
    monkeypatch.setattr(custom_decoders, "_WAIT_SEC", 0.2)
    go = tmp_path / "go"
    variable(monkeypatch, decoder(tmp_path / "slow.py", msg_type, before=(
        f"import time, pathlib\nwhile not pathlib.Path({str(go)!r}).exists():\n    time.sleep(0.01)")))
    first = threading.Thread(target=by_python, args=(bag, topic, None), daemon=True)
    first.start()
    while True not in custom_decoders._env_busy:
        time.sleep(0.01)
    try:
        with pytest.raises(DecodersStillLoadingError, match="The decoder files in RESURRECTOR_DECODERS have been loading for 0.2 seconds"):
            by_python(bag, topic, None)
        # An agent gets an error in its form, and a page one that says to try again. Would catch: a raise, and 422.
        said = tools.call("topic_stats", {"bag": str(bag), "topic": topic})["error"]
        assert "have been loading for" in said["message"] and set(said) == {"code", "message", "hint"}
        for page in ("/api/bags", f"/api/bags/{found['id']}/topics{topic}"):
            r = TestClient(app).get(page)
            assert r.status_code == 503 and "have been loading for" in r.json()["detail"], page
    finally:
        go.touch()
        first.join(20)
    assert by_python(bag, topic, None) == ["mine"]
