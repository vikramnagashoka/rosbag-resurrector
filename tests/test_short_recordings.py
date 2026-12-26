"""A recording of 40 ms, and a window of 2 ms, on every surface that writes
how long something is. One decimal made them 0.0s long, and two made a window
start and end at the same time."""

from __future__ import annotations

import re

import pytest
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.core.bag_frame import BagFrame
from resurrector.core.bag_text import length_text, sec_text, time_text
from resurrector.core.concatenated import ConcatenatedBagFrame
from resurrector.core.copilot import gather_evidence, summarize_rule_based
from resurrector.core.exceptions import SyncOutOfOrderError
from resurrector.core.report import generate_incident_report
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import health_check
from tests.test_health_detection import write_bag

NOTHING = re.compile(r"(?<![\d.])0\.0+ ?s\b")


@pytest.fixture(scope="module")
def short(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("short") / "short.mcap", BagConfig(duration_sec=0.04, imu_hz=1000, joint_hz=1000))


@pytest.mark.parametrize("sec, text", [
    (0, "0.0s"), (0.0000004, "0.0000004s"), (0.039, "0.039s"), (0.5, "0.5s"), (0.94, "0.94s"), (0.96, "1.0s"), (4.23, "4.2s"),
    (3661.2, "3661.2s"),
])
def test_a_length(sec, text):
    assert length_text(sec) == text


@pytest.mark.parametrize("span, text", [(10, "1.23s"), (0.5, "1.235s"), (0.05, "1.2346s"), (0.002, "1.234568s")])
def test_a_time_has_the_digits_its_window_needs(span, text):
    assert time_text(1.23456789, span) == text


@pytest.mark.parametrize("sec, decimals, text", [
    (0, 2, "0.00"), (0.003, 2, "0.0030"), (0.0000004, 2, "0.00000040"), (4e-10, 2, "0.000000000"), (-0.003, 2, "-0.0030"),
    (0.5, 2, "0.50"), (12.345, 2, "12.35"), (0.0392, 3, "0.039"), (0.00012, 3, "0.00012"),
])
def test_a_small_number_of_seconds_isnt_nothing(sec, decimals, text):
    assert sec_text(sec, decimals) == text


@pytest.mark.parametrize("ms, text", [(0, "0.0ms"), (0.0004, "0.0004ms"), (0.06, "0.06ms"), (3, "3.0ms"), (512.34, "512.3ms")])
def test_a_gap_or_a_jump_of_less_than_a_tenth_of_a_millisecond(ms, text):
    # Would catch: "jumped backwards by 0.0ms".
    assert health_check._ms(ms * 1e6) == text
    said = str(SyncOutOfOrderError("/imu", 10**9, 10**9 - round(ms * 1e6)))
    assert ms == 0 or "(0.00 ms" not in said, said


def test_jumps_back_in_a_bag_of_40_ms_say_where_they_are(tmp_path):
    # Would catch: "Log time jumped backwards 2 times, by up to 1.5ms at 0.00s".
    times = [i * 1_000_000 for i in range(40)]
    for i in (4, 30):
        times[i] = times[i - 1] - 1_500_000
    path = write_bag(tmp_path / "back.mcap", [("/n", t, None) for t in times])
    said = " ".join(i.message for i in BagFrame(path).health_report().issues_by_check())
    assert "by up to 1.5ms at 0.0030s" in said, said


def test_a_window_outside_a_bag_of_400_ns(tmp_path):
    # Would catch: "after the bag ends (0.000 s)".
    path = write_bag(tmp_path / "tiny.mcap", [("/n", t, None) for t in (0, 200, 400)])
    out = CliRunner().invoke(app, ["report", str(path), "--start", "1", "--end", "2", "-o", str(tmp_path / "r.md")], env={"COLUMNS": "300"}).output
    assert "(0.00000040 s)" in " ".join(out.split()), out


@pytest.mark.parametrize("command", [["info", "{bag}"], ["list"], ["qc", "{bag}"], ["diff", "{bag}", "{bag}"]], ids=lambda c: c[0])
def test_no_command_gives_it_no_length(short, command, tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "i.db"))
    monkeypatch.setenv("COLUMNS", "200")
    assert CliRunner().invoke(app, ["scan", str(short)]).exit_code == 0
    out = CliRunner().invoke(app, [a.format(bag=short) for a in command]).output
    assert "0.039s" in out and not NOTHING.search(out), out


def test_nor_does_python(short, capsys):
    bf = BagFrame(short)
    bf.info()
    for text in (repr(bf), capsys.readouterr().out, bf._repr_html_(), repr(ConcatenatedBagFrame([short]))):
        assert "0.039s" in text and not NOTHING.search(text), text


def test_a_window_of_2_ms_is_the_one_asked_for(short, tmp_path):
    evidence = gather_evidence(short, 0.0104, 0.0124)
    assert evidence["window"] == {"start_sec": 0.0104, "end_sec": 0.0124, "duration_sec": 0.002, "bag_duration_sec": 0.039}
    assert "In the window 0.010400s–0.012400s (0.002000s of a 0.039s bag)" in summarize_rule_based(evidence)
    for name in ("r.md", "r.html"):
        generate_incident_report(short, 0.0104, 0.0124, output_path=tmp_path / name, fmt=name[2:])
        text = re.sub(r"<[^>]*>|data:[^'\"]*", "", (tmp_path / name).read_text(encoding="utf-8"))
        assert re.search(r"0\.010400s–0\.012400s\s+of 0\.039s", text) and not NOTHING.search(text), text
