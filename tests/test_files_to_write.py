"""What an option that names a small file to write may replace.

Every command with such an option is found by walking the app, so a new one is covered by being there.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import sys
from pathlib import Path

import pytest
import typer
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.core.small_file import write_whole
from resurrector.demo.sample_bag import BagConfig, generate_bag


needs_posix_permissions = pytest.mark.skipif(
    sys.platform == "win32" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="needs POSIX permissions enforced for this user")


def _commands(group=None, prefix=()):
    for name, command in (group or typer.main.get_command(app)).commands.items():
        if hasattr(command, "commands"):
            yield from _commands(command, (*prefix, name))
        else:
            yield (*prefix, name), command


# What each needs beside the option: bags, or another file.
_ARGS = {
    ("scan",): ["{bag}"], ("info",): ["{bag}"], ("health",): ["{bag}"], ("qc",): ["{bag}"], ("list",): [],
    ("export",): ["{bag}", "-t", "/imu/data", "-o", "{dir}/new"], ("benchmark",): ["{bag}", "--metrics", "{spec}"],
    ("diff",): ["{bag}", "{bag2}"], ("report",): ["{bag}"], ("quicklook",): ["{bag}"], ("contract", "init"): ["{bag}"],
    ("contract", "check"): ["{bag}", "-c", "{contract}"], ("agent", "status"): [], ("agent", "skills"): [],
    ("dataset", "list"): [],
}
_NAMES = {"--json", "--log-file", "--baseline", "--output"}
_FOLDERS_OR_BAGS = {("export", "--output"), ("export-frames", "--output"), ("demo", "--output"), ("dataset export", "--output"),
                    ("report", "--baseline")}
OPTIONS = [(name, opt) for name, c in _commands() for p in c.params for opt in _NAMES.intersection(p.opts)
           if (" ".join(name), opt) not in _FOLDERS_OR_BAGS]


@pytest.fixture(scope="module")
def made(tmp_path_factory):
    """One of everything a wrong name can hit."""
    folder = tmp_path_factory.mktemp("made")
    home, was = folder / "home", os.environ.get("RESURRECTOR_HOME")
    os.environ["RESURRECTOR_HOME"] = str(home)
    try:
        generate_bag(folder / "a.mcap", BagConfig(duration_sec=1.0))
        generate_bag(folder / "b.mcap", BagConfig(duration_sec=0.5))
        (folder / "spec.json").write_text('[{"name": "count:/imu/data"}]')
        run = CliRunner().invoke
        for args in (["scan", folder / "a.mcap"], ["export", folder / "a.mcap", "-t", "/imu/data", "-o", folder / "pq"],
                     ["export", folder / "a.mcap", "-t", "/imu/data", "-f", "csv", "-o", folder / "csv"],
                     ["contract", "init", folder / "a.mcap", "-o", folder / "contract.json"]):
            r = run(app, [str(a) for a in args])
            assert r.exit_code == 0, r.output
    finally:
        os.environ.pop("RESURRECTOR_HOME") if was is None else os.environ.__setitem__("RESURRECTOR_HOME", was)
    (folder / "Foo.msg").write_text("float64 x\n")
    return folder


@pytest.fixture
def files(made, tmp_path, monkeypatch):
    folder = tmp_path / "w"
    shutil.copytree(made, folder)
    monkeypatch.setenv("RESURRECTOR_HOME", str(folder / "home"))
    monkeypatch.chdir(folder)
    return folder


def _run(folder: Path, name, option, target):
    fill = {"bag": folder / "a.mcap", "bag2": folder / "b.mcap", "spec": folder / "spec.json",
            "contract": folder / "contract.json", "dir": folder}
    extra = {"--baseline": ["--update-baseline"], "--output": ["--overwrite"] if name == ("contract", "init") else ["--format", "json"]
             if name == ("health",) else ["--format", "html"]}.get(option, [])
    return CliRunner().invoke(app, [*name, *(a.format(**fill) for a in _ARGS[name]), option, str(target), *extra])


def _said(r) -> str:
    return " ".join(r.output.replace("│", " ").split())  # without the box Typer draws


def _contents(folder: Path) -> dict[str, bytes]:
    return {str(p.relative_to(folder)): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


@pytest.mark.skipif(not os.path.exists("/dev/stdout"), reason="there is no /dev/stdout")
def test_stdout_by_its_name(files):
    """Would catch: "Path '/dev/stdout' is not readable" on a pipe, "no such file or folder" with ``> new.json``,
    a line of ours after the JSON, and ``>> log`` replacing the log. Every option that names a small file, at once."""
    import subprocess

    fill = {"bag": files / "a.mcap", "bag2": files / "b.mcap", "spec": files / "spec.json",
            "contract": files / "contract.json", "dir": files}
    started = []
    for i, (name, option) in enumerate(o for o in OPTIONS if o[1] != "--baseline"):  # that one is read as well
        args = [*name, *(a.format(**fill) for a in _ARGS[name]), option, "/dev/stdout"]
        if name in (("health",), ("report",)) and option == "--output":
            args += ["--format", "json" if name == ("health",) else "md"]
        (files / f"log{i}").write_text("first\n")
        with open(files / f"log{i}", "a") as log, open(files / f"new{i}", "w") as new:
            for out in (subprocess.PIPE, log, new):
                env = {**os.environ, "RESURRECTOR_HOME": str(files / f"home{len(started)}")}  # one index each
                started.append((i, option, args, out, subprocess.Popen(
                    [sys.executable, "-m", "resurrector", *(a.replace(str(files / "new"), str(files / f"new{len(started)}")) for a in args)],
                    stdout=out, stderr=subprocess.PIPE, env=env, cwd=files, text=True)))
    for i, option, args, out, process in started:
        printed, err = process.communicate(timeout=120)
        if out is not subprocess.PIPE:
            printed = (files / f"{'log' if 'log' in out.name else 'new'}{i}").read_text()
            assert printed.startswith("first\n") == ("log" in out.name), (args, printed[:200])
            printed = printed.removeprefix("first\n")
        assert "not readable" not in err and "Can't write" not in err and printed.strip(), (args, out, err)
        if option == "--json" or "--format json" in " ".join(args):
            json.loads(printed)


def test_the_walk_finds_them():
    assert len(OPTIONS) >= 16 and {n for n, _ in OPTIONS} == set(_ARGS)


@pytest.mark.parametrize("what", ["home/index.db", "pq/imu_data.parquet", "csv/imu_data.csv", "Foo.msg", "a.mcap",
                                  "pq/.resurrector-export.json", "link to the index", "hard link to the index"])
@pytest.mark.parametrize("name, option", OPTIONS, ids=lambda v: " ".join(v) if isinstance(v, tuple) else v)
def test_data_is_not_replaced(files, name, option, what):
    """Would catch: `info run.mcap --json ~/.resurrector/index.db` (a mistyped --db) replacing the index,
    or an exported table, with a report and exit 0."""
    target = files / what
    if "link" in what:
        target = files / "r.json"
        target.hardlink_to(files / "home/index.db") if "hard" in what else target.symlink_to(files / "home/index.db")
    before = _contents(files)
    r = _run(files, name, option, target)
    assert r.exit_code == 2 and option in r.output, r.output
    assert _contents(files) == before


@pytest.mark.parametrize("args", [
    "benchmark a.mcap --metrics spec.json --json spec.json",
    "benchmark a.mcap --metrics spec.json --json ./w/../spec.json",
    "benchmark a.mcap --metrics spec.json --baseline spec.json --update-baseline",
    "benchmark a.mcap --metrics spec.json --baseline base.json --json base.json",
    "contract check a.mcap -c contract.json --json contract.json",
    "contract check a.mcap -c contract.json --json link.json",
    "report a.mcap -o r.html --json r.html",
    "report a.mcap -o r.html --json r.html --baseline b.mcap",
    "scan a.mcap --db new.db --log-file new.db",
    "health a.mcap -o h.json --json h.json",
])
def test_a_file_the_command_also_names_is_not_written(files, args):
    """Would catch: the benchmark report in place of its metrics, or the JSON in place of the report."""
    (files / "base.json").write_text('{"count:/imu/data": 200}')
    (files / "link.json").symlink_to(files / "contract.json")
    (files / "w").mkdir()
    before = _contents(files)
    r = CliRunner().invoke(app, args.split())
    assert r.exit_code == 2 and "names too" in _said(r), r.output
    assert re.search("--(json|output|baseline|log-file) takes the file to write", _said(r)), r.output
    assert _contents(files) == before


@pytest.mark.parametrize("where, why", [
    ("folder", "is a folder"), ("Foo.msg/r.json", "is a file, not a folder"),
    pytest.param("locked/r.json", "permission denied in", marks=needs_posix_permissions),
    pytest.param("locked.json", "permission denied", marks=needs_posix_permissions)])
@pytest.mark.parametrize("name, option", OPTIONS, ids=lambda v: " ".join(v) if isinstance(v, tuple) else v)
def test_a_place_that_cant_be_written_is_said_before_the_work(files, name, option, where, why):
    """Would catch: `export --json` naming a folder that can't be written once everything is exported,
    and `contract check` exiting 1, a contract that failed, for it."""
    for folder in ("folder", "locked"):
        (files / folder).mkdir()
    (files / "locked.json").write_text("{}")
    (files / "locked").chmod(0o555)
    (files / "locked.json").chmod(0o444)
    before = _contents(files)
    r = _run(files, name, option, files / where)
    (files / "locked").chmod(0o755)
    assert r.exit_code == 2 and why in _said(r) and option in _said(r), r.output
    assert _contents(files) == before


@pytest.mark.parametrize("name, option", OPTIONS, ids=lambda v: " ".join(v) if isinstance(v, tuple) else v)
def test_the_folder_of_a_report_is_made(files, name, option):
    """Would catch: `report -o new/r.html` making its folder and `--json new/r.json` failing for want of it."""
    r = _run(files, name, option, files / "new/deeper/r.json")
    assert r.exit_code in (0, 1) and (files / "new/deeper/r.json").stat().st_size, r.output


@needs_posix_permissions
def test_a_baseline_that_is_only_read_may_be_read_only(files):
    """Would catch: a CI checkout nobody may write to refused as the file to write."""
    (files / "base.json").write_text('{"count:/imu/data": 200}')
    (files / "base.json").chmod(0o444)
    args = ["benchmark", "a.mcap", "--metrics", "spec.json", "--baseline", "base.json"]
    assert CliRunner().invoke(app, [*args, "--fail-on-regression"]).exit_code == 0
    r = CliRunner().invoke(app, [*args, "--update-baseline"])
    assert r.exit_code == 2 and "permission denied" in r.output, r.output


@pytest.mark.parametrize("name, option", OPTIONS, ids=lambda v: " ".join(v) if isinstance(v, tuple) else v)
def test_an_earlier_report_is_replaced(files, name, option):
    target = files / ("r.html" if name == ("report",) and option == "--output" else "r.json")
    for _ in range(2):
        r = _run(files, name, option, target)
        assert r.exit_code in (0, 1) and target.stat().st_size, r.output


def test_a_second_report_gets_a_name_of_its_own(files):
    """Would catch: the report of another window, or of another run's run.mcap, replacing the first."""
    for n, args in enumerate((["-e", "0.5"], ["-s", "0.5"], ["--json", "a_incident-3.html"])):
        assert CliRunner().invoke(app, ["report", "a.mcap", *args]).exit_code == 0
        assert len(list(files.glob("a_incident*.html"))) == n + 1 + (n == 2)
    assert "<html" in (files / "a_incident-4.html").read_text() and json.loads((files / "a_incident-3.html").read_text())


def test_reports_of_two_recording_folders_have_their_names(files, monkeypatch):
    """Would catch: run_12.00 and run_12.30 both giving run_12_incident.html, or ".html" in the folder itself."""
    for name in ("run_12.00", "run_12.30"):
        (files / name).mkdir()
        shutil.copy(files / "a.mcap", files / name / f"{name}_0.mcap")
        (files / name / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: mcap\n")
        r = CliRunner().invoke(app, ["report", name])
        assert r.exit_code == 0 and (files / f"{name}_incident.html").is_file(), r.output
    monkeypatch.chdir(files / "run_12.00")
    assert CliRunner().invoke(app, ["report", "."]).exit_code == 0
    assert (files / "run_12.00" / "run_12.00_incident.html").is_file()


class TestWriteWhole:
    @pytest.fixture
    def full_disk(self, monkeypatch):
        real = os.fdopen

        def fdopen(fd, *a, **kw):
            f = real(fd, *a, **kw)
            write = f.write

            def some(text):
                write(text[:10])
                raise OSError(28, "No space left on device")
            f.write = some
            return f
        monkeypatch.setattr("resurrector.core.small_file.os.fdopen", fdopen)

    def test_a_full_disk_leaves_the_old_file(self, tmp_path, full_disk):
        """Would catch: `contract init --overwrite` leaving a shorter contract that still parses."""
        path = tmp_path / "contract.yaml"
        path.write_text("topics: {}\n")
        with pytest.raises(OSError):
            write_whole(path, "x" * 5000)
        assert [p.name for p in tmp_path.iterdir()] == ["contract.yaml"] and path.read_text() == "topics: {}\n"

    def test_follows_a_link_and_keeps_the_rights(self, tmp_path):
        real, link, new = tmp_path / "real.json", tmp_path / "link.json", tmp_path / "new.json"
        real.write_text("{}")
        real.chmod(0o640)
        link.symlink_to(real)
        write_whole(link, "[1]")
        assert link.is_symlink() and real.read_text() == "[1]"
        write_whole(new, "é")
        (tmp_path / "plain").write_text("")
        assert new.read_bytes() == "é".encode() and new.stat().st_mode == (tmp_path / "plain").stat().st_mode
        if os.name != "nt":
            assert real.stat().st_mode & 0o777 == 0o640

    @pytest.mark.skipif(os.name == "nt", reason="POSIX pipes")
    def test_a_pipe_is_written_to(self, tmp_path):
        """--json >(jq .) names a pipe."""
        import threading

        os.mkfifo(tmp_path / "p")
        got = []
        t = threading.Thread(target=lambda: got.append((tmp_path / "p").read_text()), daemon=True)
        t.start()
        write_whole(tmp_path / "p", "[1]")
        t.join(10)
        assert got == ["[1]"]

    @pytest.mark.skipif(os.name == "nt" or not hasattr(os, "geteuid") or os.geteuid() == 0, reason="POSIX rights")
    def test_a_file_you_may_write_in_a_folder_you_may_not(self, tmp_path):
        (tmp_path / "d").mkdir()
        (tmp_path / "d/r.json").write_text("old")
        (tmp_path / "d").chmod(0o555)
        try:
            write_whole(tmp_path / "d/r.json", "new")
        finally:
            (tmp_path / "d").chmod(0o755)
        assert (tmp_path / "d/r.json").read_text() == "new"
        (tmp_path / "d/r.json").chmod(0o444)
        with pytest.raises(PermissionError):
            write_whole(tmp_path / "d/r.json", "newer")
        assert (tmp_path / "d/r.json").read_text() == "new"

    def test_a_recording_is_refused_from_python_too(self, tmp_path):
        from resurrector.core.contract import Contract, save_contract
        from resurrector.core.report import generate_incident_report

        bag = generate_bag(tmp_path / "a.mcap", BagConfig(duration_sec=0.2))
        before = bag.read_bytes()
        with pytest.raises(ValueError, match="is a recording"):
            save_contract(Contract(), bag)
        with pytest.raises(ValueError, match="is a recording"):
            generate_incident_report(generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=0.2)), 0, 0.1, output_path=bag)
        assert bag.read_bytes() == before
