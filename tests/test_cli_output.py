"""What the commands print: nothing cut in a pipe, no number cut on a
terminal, brackets and odd characters as they are, errors as sentences.

Before: a table piped to a file was laid out for 80 columns, so ``list |
grep`` missed bags; on a terminal ``info`` cut topic names, rates and scores
to "…"; Rich took ``[/x]`` in a bag or topic name for markup and crashed, or
dropped ``[x]``; a Latin-1 stdout ended in UnicodeEncodeError; and errors no
command had thought of were tracebacks.
"""

from __future__ import annotations

import json
import os
import re
import socket
import subprocess
import sys
from collections import Counter

import duckdb
import pytest
import typer.main
from typer.testing import CliRunner

from resurrector.cli import console as cli_console
from resurrector.cli.app import App
from resurrector.cli.main import app
from resurrector.core.invocation import command_line
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.indexer import BagIndex

LONG = "/robot_7/front_left_wheel/encoder/filtered/velocity_estimate"
BRACKETS = "/t[/x][bold]"


def _bag(path, topics=(LONG,), n=100, start=0, gap=()):
    """``n`` messages at 100 Hz on each topic, more on each later topic; none
    for the ``i`` in ``gap``."""
    from mcap.writer import Writer

    t0 = 1_700_000_000_000_000_000 + start * 10**9
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "wb") as f:
        w = Writer(f)
        w.start()
        schema = w.register_schema(name="std_msgs/msg/Float64", encoding="ros2msg", data=b"float64 data\n")
        ids = [w.register_channel(topic=t, message_encoding="cdr", schema_id=schema) for t in topics]
        for i in (i for i in range(n) if i not in gap):
            for k, cid in enumerate(ids):
                for _ in range(k + 1):
                    t = t0 + i * 10_000_000
                    w.add_message(channel_id=cid, log_time=t, publish_time=t, data=b"\x00\x01\x00\x00" + bytes(8))
        w.finish()
    return path


@pytest.fixture(autouse=True)
def _home(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)


def _run(*args, columns="80"):
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": columns})


@pytest.fixture
def terminal(monkeypatch):
    """The commands print as if to a terminal 80 columns wide."""
    monkeypatch.setenv("COLUMNS", "80")
    monkeypatch.setattr(cli_console.Console, "to_terminal", True)
    return _run


COMMANDS = {
    "info": ["info", "{bag}"], "quicklook": ["quicklook", "{bag}"], "health": ["health", "{bag}"],
    "qc": ["qc", "{bag}", "{other}"], "diff": ["diff", "{bag}", "{other}"], "list": ["list"],
}


@pytest.fixture
def bags(tmp_path):
    folder = tmp_path / ("recordings_" + "x" * 60)
    found = {"bag": _bag(folder / "a" / "run_0.mcap", topics=(LONG, "/imu"), n=1220, gap=range(500, 520)),
             "other": _bag(folder / "b" / "run_0.mcap", topics=("/imu",), n=1300, start=100)}
    assert _run("scan", folder).exit_code == 0
    return found


@pytest.mark.parametrize("command", list(COMMANDS))
def test_a_pipe_gets_every_value_on_one_line(bags, command):
    # Would catch: `resurrector list | grep run_0` finding nothing: the path
    # was cut to 80 columns with "…", or folded over three lines.
    r = _run(*[a.format(**bags) for a in COMMANDS[command]])
    assert r.exit_code == 0, r.output
    assert "…" not in r.stdout
    expected = [str(b.resolve()) for b in bags.values()] if command == "list" else [LONG, "2,400"]
    if command in ("health", "qc"):
        expected = {"health": [LONG], "qc": ["a/run_0.mcap", "b/run_0.mcap", "3,600"]}[command]
    for text in expected:
        assert text in r.stdout, text


@pytest.mark.parametrize("command", list(COMMANDS))
def test_an_80_column_terminal_cuts_nothing(bags, terminal, command):
    # Would catch: "/robot_7/front…", "1,2…" and a health score of "10…" at
    # 80 columns, the usual size.
    r = terminal(*[a.format(**bags) for a in COMMANDS[command]])
    assert r.exit_code == 0, r.output
    assert "…" not in r.stdout
    # A finding or advice holds a path or a command, so the terminal wraps it: a line break in it would be copied.
    assert max(len(line) for line in r.stdout.splitlines() if not re.match(r" +(→|(ERROR|WARNING|INFO) \[)", line)) <= 80
    if command in ("info", "quicklook"):
        assert "1,200" in r.stdout and "2,400" in r.stdout and "100" in r.stdout
    if command == "list":  # the shortest names that differ, not two times run_0.mcap
        assert "a/run_0.mcap" in r.stdout and "b/run_0.mcap" in r.stdout


@pytest.mark.parametrize("on", ["pipe", "terminal"])
def test_names_that_differ_at_the_end_stay_apart(tmp_path, monkeypatch, terminal, on):
    """Would catch: two hits both from "rosbag2_2026_12_25-10_00_00_1…" in `search-frames`, and
    "pick-place-expe…" twice in `dataset list`."""
    from resurrector.core.vision import FrameSearchEngine, FrameSearchResult, SearchResults
    from resurrector.ingest.indexer import BagIndex

    if on == "pipe":
        monkeypatch.undo()
        monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    hits = [tmp_path / day / f"rosbag2_2026_12_25-10_00_00_{n}.mcap" for day in ("mon", "tue") for n in (10, 11)]
    monkeypatch.setattr(BagIndex, "count_frame_embeddings", lambda self: 4)
    monkeypatch.setattr(FrameSearchEngine, "search", lambda self, *a, **k: SearchResults(
        [FrameSearchResult(1, str(h), "/robot_1/head_camera/image_raw", 10**9, 0.3, 7) for h in hits], 4))
    names = ["pick-place-experiment-left-arm", "pick-place-experiment-left-arm-again"]
    for name in names:
        assert _run("dataset", "create", name, "--desc", "Grasping at the bench, both arms, December").exit_code == 0

    def cells(out: str, column: int, one_line: int) -> list[str]:
        """What a column says in each row, its wrapped lines together; ``one_line`` is one that never wraps."""
        rows: list[str] = []
        for line in out.splitlines():
            if line.startswith("│"):
                parts = [p.strip() for p in line.split("│")[1:-1]]
                rows += [""] * bool(parts[one_line])
                rows[-1] += parts[column]
        return rows

    searched, listed = _run("search-frames", "a red cup").stdout, _run("dataset", "list").stdout
    assert "…" not in searched + listed
    if on == "pipe":
        assert all(f"{h.parent.name}/{h.name}" in searched for h in hits), searched
        assert all(name in listed for name in names), listed
    else:
        assert max(map(len, (searched + listed).splitlines())) <= 80
        assert cells(searched, 2, 0) == [f"{h.parent.name}/{h.name}" for h in hits], searched
        assert sorted(cells(listed, 0, 2)) == names, listed


def test_brackets_in_names_are_text(tmp_path):
    # Would catch: MarkupError for a topic with "[/x]" in it, and "[bold]"
    # vanishing from every name printed.
    bag = _bag(tmp_path / "br[ac]ket[bold].mcap", topics=(BRACKETS,), n=500, gap=range(200, 400))
    empty = _bag(tmp_path / "e" / "br[ac]ket[bold].mcap", topics=("/other",), start=50)
    (tmp_path / "m.json").write_text(json.dumps([{"name": f"rate:{BRACKETS}"}]))
    (tmp_path / "c.json").write_text(json.dumps({"topics": {"/gone[/x]": {}}}))
    for args, code, says in (
        (["scan", tmp_path], 0, "Indexed 2 of 2"),
        (["info", bag], 0, BRACKETS), (["quicklook", bag], 0, BRACKETS), (["health", bag], 0, BRACKETS),
        (["qc", bag, empty], 0, f"[topic_set_divergence] [{BRACKETS}]"), (["diff", bag, empty], 0, BRACKETS),
        (["benchmark", bag, "--metrics", tmp_path / "m.json"], 0, BRACKETS),
        (["contract", "check", bag, "-c", tmp_path / "c.json"], 0, "/gone[/x]"),
        (["contract", "init", bag, "-o", tmp_path / "c[bold].json"], 0, "c[bold].json"),
        (["tag", bag, "--add", "note:[/red]"], 0, "note:[/red]"), (["list"], 0, "note:[/red]"),
        (["report", bag, "-o", tmp_path / "r[bold].html"], 0, "r[bold].html"),
        (["info", tmp_path / "no[/x].mcap"], 1, "no[/x].mcap"),
    ):
        r = _run(*args)
        assert r.exit_code == code and "Traceback" not in r.output, (args, r.output)
        assert says in r.output, (args, r.output)


def test_brackets_in_output_paths_are_text(tmp_path, monkeypatch):
    # Would catch: `export -o 'e[/a]'` crashing in MarkupError after the files
    # were written, and "Exported to run" for a folder named run[left].
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "i[/x].db"))
    bag = _bag(tmp_path / "a.mcap")
    for args, code, says in (
        (["export", bag, "-o", "e[/a]"], 0, "Exported to e[/a]"),
        (["export", bag, "-o", "run[left]"], 0, "Exported to run[left]"),
        (["export", bag, "-o", "run[left]2", "--json", "s[left].json"], 0, "Export summary saved to s[left].json"),
        (["export", bag, "-o", "o", "-t", "/no[/t]"], 1, "/no[/t]"),
        (["publish", "e[/a]", "--repo-id", "a/b", "--dry-run"], 0, "card written to e[/a]/README.md"),
        (["publish", "none[left]", "--repo-id", "a/b", "--dry-run"], 1, "Not a directory: none[left]"),
        (["dataset", "create", "dd"], 0, "Created dataset"),
        (["dataset", "add-version", "dd", "1.0", "-b", bag], 0, "Added version"),
        (["dataset", "export", "dd", "1.0", "-o", "ds[/left]"], 0, "Exported to ds[/left]/dd/1.0"),
        (["scan", bag, "--log-file", "l[/x]/s[left].log"], 0, "Indexed 1 of 1"),
        (["demo", "-o", "demo[/x].mcap"], 0, "Generating demo bag at demo[/x].mcap"),
        (["export-frames", "demo[/x].mcap", "-t", "/camera/rgb", "--max-frames", "1", "-o", "f[/x]"], 0, "to f[/x]"),
        (["report", bag, "-o", "r[/x].html"], 0, "Report written to r[/x].html"),
        (["watch", "none[/x]"], 1, "Not a folder: none[/x]"),
        (["tool", "no[/x]", "--describe"], 1, "Unknown tool 'no[/x]'"),
        (["mcp", "--decoders", "none[/x]"], 1, "none[/x]"),
        (["info", bag, "--decoders", "none[/x]"], 1, "none[/x]"),
    ):
        r = _run(*args, columns="2000")
        assert r.exit_code == code and "Traceback" not in r.output, (args, r.output)
        assert "Something went wrong" not in r.output and says in r.output, (args, r.output)


@pytest.mark.parametrize("encoding", ["ascii", "iso8859-1"])
@pytest.mark.parametrize("command", ["info", "quicklook", "qc"])
def test_a_stream_that_cant_print_a_character(tmp_path, encoding, command):
    # Would catch: UnicodeEncodeError for a table's lines with LANG=C or a
    # Latin-1 locale, before one row was printed.
    bag = _bag(tmp_path / "läuft→.mcap")
    env = {**os.environ, "PYTHONIOENCODING": encoding, "PYTHONUTF8": "0"}
    p = subprocess.run([sys.executable, "-m", "resurrector.cli.main", command, str(bag)],
                       capture_output=True, env=env, timeout=60)
    assert p.returncode == 0, p.stderr
    out = p.stdout.decode(encoding)
    assert "ft->.mcap" in out and "Traceback" not in p.stderr.decode(encoding)


def test_what_you_copy_is_on_one_line(terminal, tmp_path, monkeypatch):
    # Would catch: at 80 columns, line breaks inside `mcap recover <path>` from watch and qc, and
    # inside the path an export went to: pasted, they are two commands or no file.
    import time

    folder = tmp_path / ("recordings_" + "x" * 60) / "a day"
    bag = _bag(folder / "ok" / "run.mcap", topics=("/imu",))
    cut = folder / "cut" / "run.mcap"
    cut.parent.mkdir()
    cut.write_bytes(bag.read_bytes()[:-60])
    monkeypatch.setattr(time, "sleep", lambda s: (_ for _ in ()).throw(KeyboardInterrupt))
    fix = f"mcap recover '{cut.resolve()}' -o fixed.mcap"
    assert fix in terminal("watch", cut.parent).stdout and fix in terminal("qc", cut.parent.resolve()).stdout
    assert fix in terminal("scan", cut.parent).stderr
    assert f"Watching {folder} (poll" in terminal("watch", folder).stdout
    out = folder / "out"
    (folder / "m.json").write_text('[{"name": "message_count"}]')
    for path, args in {
        "imu": ("export", bag, "-t", "/imu", "-o", out / "imu"), "q.json": ("qc", bag, "--json", out / "q.json"),
        "r.html": ("report", bag, "-o", out / "r.html"), "c.yaml": ("contract", "init", bag, "-o", out / "c.yaml"),
        "b.json": ("benchmark", bag, "--metrics", folder / "m.json", "--baseline", out / "b.json", "--update-baseline"),
    }.items():
        r = terminal(*args)
        assert r.exit_code == 0 and f" {out / path}" in r.stdout, r.output


def _commands(typer_app, *path):
    """``(("dataset", "create"), function)`` for every command."""
    for c in typer_app.registered_commands:
        yield (*path, c.name or c.callback.__name__.replace("_", "-")), c.callback
    for g in typer_app.registered_groups:
        yield from _commands(g.typer_instance, *path, g.name or g.typer_instance.info.name)


@pytest.mark.parametrize("path,fn", [pytest.param(p, f, id=" ".join(p)) for p, f in _commands(app)])
def test_help_keeps_each_example_on_its_line(path, fn):
    # Would catch: a command's examples run together into one paragraph, one
    # broken in the middle of a command at 80 columns, and "tag:KEY:VALUE"
    # printed with a picture of a key in it.
    for columns in ("80", "200"):
        r = _run(*path, "--help", columns=columns)
        assert r.exit_code == 0, r.output
        lines, goes_on = [line.strip(" │") for line in r.stdout.splitlines()], False
        for example in (line.strip() for line in fn.__doc__.splitlines()):
            if goes_on or example.startswith(("resurrector ", "source ", "python3 ", "~/resurrector", '[{"')):
                assert example in lines and not re.search(r"\S {3}", example.partition(" #")[0].strip())
                goes_on = example.endswith("\\")
    assert not re.search("Examples?: resurrector", r.stdout)
    assert not [c for c in r.stdout if ord(c) >= 0x1F000]


def _click_commands(command, *path):
    """``(("dataset", "create"), command)`` for every command and group, the app itself too."""
    yield path, command
    for name, sub in getattr(command, "commands", {}).items():
        yield from _click_commands(sub, *path, name)


@pytest.mark.parametrize("path,command", [
    pytest.param(p, c, id=" ".join(p) or "resurrector") for p, c in _click_commands(typer.main.get_command(app))])
def test_help_keeps_every_placeholder(path, command):
    # Would catch: `mcp --help` giving the address as http://127.0.0.1:/mcp.
    # Help is read as Markdown, where a bare <port> is an HTML tag and is dropped.
    r = _run(*path, "--help", columns="1000")
    shown = " ".join(re.sub(r"\x1b\[[\d;]*m|[│\n]", " ", r.stdout).split())
    texts = [command.help or "", *(getattr(p, "help", None) or "" for p in command.params)]
    wanted = Counter(" ".join(m.split()) for t in texts for m in re.findall(r"<[^<>]+>|\[[^][]+\]", t))
    assert {m: n for m, n in wanted.items() if shown.count(m) < n} == {}


class TestErrors:
    """cli/errors.py answers whatever a command lets out."""

    @pytest.fixture
    def fail(self):
        def fail(error):
            broken = App()

            @broken.command()
            def cmd():
                raise error

            @broken.command()
            def other():
                pass

            return CliRunner().invoke(broken, ["cmd"])
        return fail

    def _errors(self):
        import duckdb
        from mcap.exceptions import InvalidMagic

        from resurrector.core.exceptions import UnreadableBagError

        return [
            (PermissionError(13, "Permission denied", "/data/x"), "Can't open /data/x: permission denied. Check its"),
            (FileNotFoundError(2, "No such file", "/data/x"), "Can't open /data/x: no such file or folder."),
            (OSError(28, "No space left on device", "/data/x"), "Can't write to /data/x: no space left on device. Free"),
            (OSError(28, "No space left on device"), "The disk is full. Free some space"),
            (InvalidMagic(b"junkjunk"), "Can't read the bag: it isn't an MCAP file"),
            (UnreadableBagError("/data/x.mcap", ValueError("bad"), ), "Can't read /data/x.mcap: "),
            (duckdb.IOException("IO Error: Could not read enough bytes from file"), "it's damaged. Build it again"),
            (ValueError("start (5) is after end (3)"), "start (5) is after end (3)"),
            (KeyError("Dataset 'x' not found"), "Dataset 'x' not found"),
            (KeyError("name"), "Something went wrong inside resurrector: KeyError: name"),
        ]

    @pytest.mark.parametrize("i", range(10))
    def test_an_error_is_a_sentence(self, fail, i):
        # Would catch: a traceback from any command that doesn't catch this
        # error itself.
        error, says = self._errors()[i]
        r = fail(error)
        assert r.exit_code == 1 and isinstance(r.exception, SystemExit)
        assert says in r.stderr and "Traceback" not in r.output and r.stdout == ""
        assert len(r.stderr.strip().splitlines()) <= 2

    def test_debug_shows_where_it_came_from(self, fail, monkeypatch):
        # Would catch: no way left to see the traceback a bug report needs.
        monkeypatch.setenv("RESURRECTOR_DEBUG", "1")
        assert isinstance(fail(KeyError("name")).exception, KeyError)

    @pytest.mark.parametrize("args,cause", [
        (("info", "{junk}"), "parser.py"), (("scan", "{junk}", "--db", "{tmp}/i.db"), "parser.py"),
        (("export", "{bag}", "-t", "/nope", "-o", "{tmp}/out"), "in export\n"),
        (("list", "--db", "{tmp}/nope.db"), "in _open_db\n"),
    ])
    def test_debug_shows_it_for_errors_a_command_words_itself(self, tmp_path, monkeypatch, args, cause):
        # Would catch: RESURRECTOR_DEBUG=1 changing nothing for most errors, the ones said in one line.
        junk = tmp_path / "junk.mcap"
        junk.write_text("junk")
        args = [a.format(junk=junk, bag=_bag(tmp_path / "a.mcap"), tmp=tmp_path) for a in args]
        plain = _run(*args)
        assert plain.exit_code == 1 and "Traceback" not in plain.output
        monkeypatch.setenv("RESURRECTOR_DEBUG", "1")
        r = _run(*args)
        assert r.exit_code == 1 and "Traceback" in r.stderr and cause in r.stderr
        assert plain.stderr.splitlines()[-1] in r.stderr and "Traceback" not in r.stdout

    def test_ctrl_c_and_exit_codes_pass_through(self, fail):
        # Control: these aren't errors to explain.
        import typer

        assert fail(typer.Exit(3)).exit_code == 3
        assert fail(KeyboardInterrupt()).exit_code == 130
        assert fail(typer.BadParameter("no", param_hint="--x")).exit_code == 2

    @pytest.mark.parametrize("command", [["list"], ["tag", "{bag}"], ["prune"], ["dataset", "list"], ["dashboard"]])
    def test_a_damaged_index(self, tmp_path, command):
        # Would catch: a duckdb traceback, and the dashboard saying "Open
        # http://..." and then failing on every page.
        db = tmp_path / "bad.db"
        db.write_bytes(b"x" * 5000)
        bag = _bag(tmp_path / "a.mcap")
        r = _run(*[a.format(bag=bag) for a in command], "--db", db)
        assert r.exit_code == 1 and str(db) in r.stderr and "resurrector scan FOLDER" in r.stderr
        assert len(r.stderr.strip().splitlines()) == 1 and "Traceback" not in r.output


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="needs a folder this user can't write to")
@pytest.mark.parametrize("args", [
    ("demo", "-o", "{out}/d.mcap"),
    ("export-frames", "{bag}", "-t", "/camera/rgb", "--video", "-o", "{out}/v.mp4"),
    ("scan", "{bag}", "--db", "{out}/i.db"),
], ids=lambda a: a[0])
def test_a_folder_that_cant_be_written_to(tmp_path, args):
    # Would catch: a hidden temporary name (.d.mcap.21d4aad5.tmp) that nobody asked for, "Give the
    # file an .mp4 name" for v.mp4, and DuckDB's own text.
    if "--video" in args:
        pytest.importorskip("cv2")
    bag, out = generate_bag(tmp_path / "run.mcap", BagConfig(duration_sec=0.3)), tmp_path / "ro"
    out.mkdir()
    out.chmod(0o555)
    try:
        r = _run(*[a.format(bag=bag, out=out) for a in args])
    finally:
        out.chmod(0o755)
    assert r.exit_code == 1 and f"{args[-1].format(out=out)}: permission denied. " in r.stderr, r.output
    assert "/." not in r.stderr.replace("/..", "") and list(out.iterdir()) == []


def test_a_video_name_opencv_doesnt_know(tmp_path):
    # Would catch: OpenCV's "Assertion failed" on the terminal before our line. It writes to the
    # process's own stderr, hence the subprocess.
    pytest.importorskip("cv2")
    bag = generate_bag(tmp_path / "run.mcap", BagConfig(duration_sec=0.3))
    r = subprocess.run([sys.executable, "-m", "resurrector", "export-frames", str(bag), "-t", "/camera/rgb",
                        "--video", "-o", "e.xyz"], capture_output=True, text=True, cwd=tmp_path)
    assert r.returncode == 1 and r.stderr == "Can't write a video as .xyz: e.xyz. Give the file an .mp4 name.\n"


@pytest.mark.parametrize("command", ["info", "quicklook"])
def test_a_converted_recording_goes_by_its_own_name(tmp_path, command):
    # Would catch: `info run.bag` titled run.bag.mcap, a file the user never made.
    (tmp_path / "run.bag").write_bytes(b"#ROSBAG V2.0\n")
    copy = _bag(tmp_path / "run.bag.mcap")
    times = os.stat(tmp_path / "run.bag")
    os.utime(copy, ns=(times.st_atime_ns, times.st_mtime_ns))  # the copy is up to date
    r = _run(command, tmp_path / "run.bag")
    assert r.exit_code == 0 and "run.bag " in r.stdout and "run.bag.mcap" not in r.stdout, r.output


def test_dashboard_on_a_busy_port(monkeypatch):
    # Would catch: "Open http://127.0.0.1:8080 in your browser" followed by
    # uvicorn's error, or another program's page behind that link.
    import uvicorn

    monkeypatch.setattr(uvicorn, "run", lambda *a, **kw: None)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        s.listen()
        port = s.getsockname()[1]
        r = _run("dashboard", "--port", port)
    assert r.exit_code == 1 and f"Port {port} is already in use" in r.stderr and "Open" not in r.stdout
    r = _run("dashboard", "--port", port, "--host", "0.0.0.0")
    assert r.exit_code == 0 and f"Open http://127.0.0.1:{port} in your browser" in r.stdout
    assert _run("dashboard", "--port", 99999).exit_code == 2


class TestHealth:
    @pytest.fixture
    def folder(self, tmp_path):
        _bag(tmp_path / "bags" / "good.mcap")
        (tmp_path / "bags" / "bad.mcap").write_text("junk")
        return tmp_path / "bags"

    def test_an_unknown_format_is_refused(self, folder):
        # Would catch: `--format yaml` printing nothing and exiting 0.
        r = _run("health", folder, "--format", "yaml")
        assert r.exit_code == 2 and "rich, json" in r.stderr
        assert json.loads(_run("health", folder / "good.mcap", "--format", "JSON").stdout)

    def test_output_writes_the_file_it_names(self, folder, tmp_path):
        # Would catch: `-o report.json` without --format json ignored: no
        # file, and nothing said.
        out = tmp_path / "report.json"
        assert _run("health", folder / "good.mcap", "-o", out).exit_code == 0
        assert list(json.loads(out.read_text()).values())[0]["score"] == 100
        r = _run("health", folder / "good.mcap", "-o", tmp_path / "report.txt")
        assert r.exit_code == 2 and not (tmp_path / "report.txt").exists()

    def test_says_how_many_it_checked(self, folder, tmp_path):
        # Would catch: exit 0 for a folder without bags, and for one with an
        # unreadable bag no count of what the scores cover.
        r = _run("health", folder)
        assert r.exit_code == 1 and "Checked 1 of 2 bags. 1 couldn't be read." in r.stdout
        r = _run("health", folder, "--json", "-")
        assert r.exit_code == 1
        assert sorted((os.path.basename(b), v["score"], "error" in v) for b, v in json.loads(r.stdout).items()) == [
            ("bad.mcap", None, True), ("good.mcap", 100, False)]
        (tmp_path / "none").mkdir()
        r = _run("health", tmp_path / "none")
        assert r.exit_code == 1 and "nothing was checked" in r.stderr


class TestDiff:
    def test_a_rate_change_is_shown(self, tmp_path):
        # Would catch: the table listing only counts, so a topic at half the
        # rate for twice as long read as "no changes".
        a = _bag(tmp_path / "a.mcap", topics=("/imu",), n=100)
        b = generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=0.5))
        out = _run("diff", a, b).stdout
        assert "Only in a.mcap: /imu" in out and "/joint_states" in out
        b = _bag(tmp_path / "b2.mcap", topics=("/x", "/imu"), n=100)  # /imu twice as often
        out = _run("diff", a, b).stdout
        assert "Changed topics (1):" in out and "rate 100.0 Hz → 201.0 Hz (+101%)" in out
        assert "No changes" in _run("diff", a, a).stdout

    def test_the_gate_with_a_json_file_says_why(self, tmp_path):
        # Would catch: "Diff saved to d.json" and exit 1, and no reason.
        a, b = _bag(tmp_path / "a.mcap", topics=("/imu",)), _bag(tmp_path / "b.mcap", topics=("/gps",))
        r = _run("diff", a, b, "--fail-on-change", "--json", tmp_path / "d.json")
        assert r.exit_code == 1
        assert r.stderr.splitlines()[:2] == ["FAIL b.mcap: /gps is new", "FAIL b.mcap: /imu is missing"]
        assert _run("diff", a, b, "--json", tmp_path / "d.json").exit_code == 0


@pytest.mark.parametrize("command", ["info", "quicklook"])
def test_a_json_file_has_every_topic(tmp_path, command):
    # Would catch: a file with 37 of a bag's 75 topics, cut to the size an
    # agent reads, and a hint naming options quicklook doesn't have.
    names = [f"/vehicle/diagnostics/subsystem_{i:03}/temperature_estimate" for i in range(240)]
    bag = _bag(tmp_path / "many.mcap", topics=names[:1] + names[1:], n=2)
    out = tmp_path / "out.json"
    assert _run(command, bag, "--json", out).exit_code == 0
    whole = json.loads(out.read_text())
    assert [t["topic"] for t in whole["topics"]] == names and whole["topics_total"] == 240
    assert all(t["health_score"] == 100 and (command == "info" or t["group"]) for t in whole["topics"])
    assert not [k for k in whole if "truncated" in k or "hint" in k or k == "budget"]
    # On stdout it's for an agent, and cut to its budget as before.
    printed = json.loads(_run(command, bag, "--json", "-").stdout)
    assert len(printed["topics"]) < 240 and printed["truncated"] is True
    assert set(whole) == {k for k in printed if k not in ("truncated", "budget")
                          and not k.endswith(("_truncated", "_hint"))}


def test_scan_log_file_names_what_failed(tmp_path):
    # Would catch: a scan.log of 0 bytes after a scan where two bags failed.
    folder = tmp_path / "bags"
    good = _bag(folder / "good.mcap")
    (folder / "junk.mcap").write_text("junk")
    (folder / "cut.mcap").write_bytes(good.read_bytes()[:900])
    log = tmp_path / "scan.log"
    r = _run("scan", folder, "--log-file", log)
    lines = log.read_text().splitlines()
    assert r.exit_code == 0 and len(lines) == 3
    assert "[WARNING]" in lines[0] and f"Can't index {folder.resolve() / 'cut.mcap'}: " in lines[0]
    assert "[WARNING]" in lines[1] and f"Can't index {folder.resolve() / 'junk.mcap'}: it isn't an MCAP" in lines[1]
    assert "[INFO]" in lines[2] and lines[2].endswith("Indexed 1 of 3 bag(s). The index holds 1.")
    assert r.stderr.count("junk.mcap") == 1  # the terminal says it once


class TestDemo:
    def test_full_indexes_the_sample(self, tmp_path):
        # Would catch: `demo --full` (scan, health, export, says its help)
        # leaving the index, and so the dashboard, empty.
        r = _run("demo", "--full")
        sample = tmp_path / "home" / "demo_sample.mcap"  # RESURRECTOR_HOME moves it
        assert r.exit_code == 0, r.output
        assert str(sample.resolve()) in _run("list").stdout and "Index the bag" not in r.stdout
        # Each next command is whole, on a line of its own, ready to paste.
        assert [line.split(" health ")[1] for line in r.stdout.splitlines() if " health /" in line] == [str(sample)]

    def test_full_goes_on_when_the_index_cant_be_opened(self, tmp_path):
        # Would catch: the health and export steps lost to an index that
        # another process holds, or its failure hidden behind exit 0.
        home = tmp_path / "home"
        home.mkdir()
        (home / "index.db").write_bytes(b"x" * 5000)
        r = _run("demo", "--full")
        assert r.exit_code == 1 and "Can't open the index" in r.stderr and "Traceback" not in r.output
        assert "[OK] Exported" in r.stdout and "Index the bag" in r.stdout

    @pytest.mark.parametrize("interrupt", [KeyboardInterrupt, duckdb.InterruptException])
    def test_ctrl_c_in_the_scan_stops_the_rest(self, monkeypatch, interrupt):
        """Would catch: `demo --full` going on to health and the export after Ctrl+C."""
        def stop(*args, **kwargs):
            raise interrupt("INTERRUPT Error: Interrupted!")

        monkeypatch.setattr(BagIndex, "upsert_bag", stop)
        r = _run("demo", "--full")
        assert r.exit_code == 130 and "Stopped." in r.output, r.output
        assert "Running health check" not in r.output and "Error" not in r.output


@pytest.mark.parametrize("args", [("list",), ("search-frames", "a red cup"), ("dataset", "list")])
def test_ctrl_c_while_duckdb_reads_is_130(tmp_path, monkeypatch, args):
    """Would catch: "INTERRUPT Error: Interrupted!" and exit 1, as if the index were at fault."""
    from resurrector.core.dataset import DatasetManager

    db = tmp_path / "i.db"
    assert _run("scan", _bag(tmp_path / "b.mcap"), "--db", db).exit_code == 0

    def stop(*args, **kwargs):
        raise duckdb.InterruptException("INTERRUPT Error: Interrupted!")

    for cls, name in ((BagIndex, "list_bags"), (BagIndex, "count_frame_embeddings"), (DatasetManager, "list_datasets")):
        monkeypatch.setattr(cls, name, stop)
    r = _run(*args, "--db", db)
    assert r.exit_code == 130 and "INTERRUPT" not in r.output, r.output


def test_a_cut_list_says_how_many_more(tmp_path, monkeypatch):
    """Would catch: ten suspicious bags, three recommendations or five damaged bags that read as all of them."""
    import resurrector.ingest.health_check as health_check

    fleet = tmp_path / "fleet"
    for i in range(40):  # 27 alike, 13 cut short
        _bag(fleet / f"r{i:02d}.mcap", topics=("/x",), n=200 if i < 27 else 40 + i)
    ranked = _run("qc", fleet, "--anomalies").stdout.partition("Most suspicious bags")[2].partition("Cross-bag")[0]
    assert len(re.findall(r"r\d\d.mcap", ranked)) == 10 and "and 3 more: --json lists them all" in ranked, ranked

    bags = [_bag(tmp_path / "bad" / f"b{i}.mcap", n=100 + i) for i in range(7)]
    assert _run("scan", tmp_path / "bad", "--db", tmp_path / "i.db").exit_code == 0
    for bag in bags:
        bag.write_bytes(bag.read_bytes()[:2000])
    _run("scan", tmp_path / "bad", "--db", tmp_path / "i.db")
    listed = _run("list", "--db", tmp_path / "i.db").stdout
    whole = command_line("health", str(tmp_path / "bad"))  # to paste: this install, on the folder that holds them
    assert listed.count("Damaged: ") == 5 and f"and 2 more: {whole} names the damaged parts" in listed, listed

    bags = [_bag(tmp_path / "gaps" / f"g{i}.mcap", topics=("/x",), n=300, gap=range(100, 200)) for i in range(7)]
    _run("dataset", "create", "d", "--db", tmp_path / "i.db")
    _run("dataset", "add-version", "d", "1", *(w for b in bags for w in ("-b", b)), "--db", tmp_path / "i.db")
    assert _run("dataset", "export", "d", "1", "-o", tmp_path / "ds", "--db", tmp_path / "i.db").exit_code == 0
    said = _run("publish", tmp_path / "ds" / "d" / "1", "--repo-id", "a/b", "--qc", "--dry-run").output
    assert f"and 8 more: {command_line('qc', str(tmp_path / 'gaps'))} lists them all" in said, said

    monkeypatch.setattr(health_check, "_recommendations", lambda *a: [f"Do {n}." for n in range(12)])
    bag = _bag(tmp_path / "gap.mcap", topics=("/x",), n=300, gap=range(100, 200))
    seen = _run("quicklook", bag).stdout
    assert "Do 2." in seen and "Do 3." not in seen and "and 9 more" in seen and f"health {bag}" in seen, seen
    told = json.loads(_run("quicklook", bag, "--json", "-").stdout)
    assert len(told["recommendations"]) == 3 and told["recommendations_total"] == 12, told
    assert told["recommendations_truncated"] and "health_check" in told["recommendations_hint"]
    assert _run("quicklook", bag, "--json", tmp_path / "q.json").exit_code == 0
    assert len(json.loads((tmp_path / "q.json").read_text())["recommendations"]) == 12


@pytest.mark.parametrize("args", [["qc", "{fleet}"], ["qc", "{fleet}", "--json", "-"], ["health", "{fleet}", "--json", "-"]],
                         ids=lambda a: " ".join(a))
def test_a_command_over_many_bags_says_which_it_is_at(tmp_path, args):
    """Would catch: an hour of nothing on the terminal for `qc` over a campaign."""
    for day in ("mon", "tue"):
        _bag(tmp_path / "fleet" / day / "run.mcap")
    r = _run(*[a.format(fleet=tmp_path / "fleet") for a in args])
    assert "Bag 1 of 2: mon/run.mcap\nBag 2 of 2: tue/run.mcap\n" in r.stderr, r.stderr
    assert "Bag 1" not in _run(*[a.format(fleet=tmp_path / "fleet/mon/run.mcap") for a in args]).stderr
