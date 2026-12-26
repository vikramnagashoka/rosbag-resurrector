"""Tests for the Incident Report Generator — v0.7.1 Feature.

Covers:
- build_incident_report assembles evidence + health + probable cause
- HTML render is self-contained (no external asset refs) + has the chart
- Markdown render has the expected sections
- probable_cause classification (known on error finding, unknown on clean)
- diff section when a baseline is given
- generate_incident_report writes the file + honors fmt
"""

from __future__ import annotations

import re
import tempfile
from pathlib import Path

import pytest

from resurrector.core.report import (
    _activity_svg,
    build_incident_report,
    generate_incident_report,
    render_html,
    render_markdown,
)
from resurrector.demo.sample_bag import generate_bag, BagConfig


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def clean_bag(tmp_dir):
    p = tmp_dir / "clean.mcap"
    generate_bag(p, BagConfig(duration_sec=3.0, imu_hz=100.0))
    return p


@pytest.fixture
def gappy_bag(tmp_dir):
    """A bag with an injected /imu/data gap from 1.0s for 1.0s."""
    p = tmp_dir / "gappy.mcap"
    generate_bag(p, BagConfig(
        duration_sec=4.0, imu_hz=100.0,
        time_gap=True, gap_topic="/imu/data",
        gap_start_sec=1.0, gap_duration_sec=1.0,
    ))
    return p


class TestBuild:
    def test_assembles_core_sections(self, clean_bag):
        data = build_incident_report(clean_bag, 0.0, 3.0, include_thumbnail=False)
        assert data["bag_path"] == str(clean_bag)
        assert data["narrative"]
        assert data["window"]["duration_sec"] > 0
        assert isinstance(data["topics"], list)
        assert "probable_cause" in data

    def test_probable_cause_known_on_gap(self, gappy_bag):
        # Brushing the gap should surface an error-severity health finding.
        data = build_incident_report(gappy_bag, 0.5, 2.5, include_thumbnail=False)
        # A time gap is an error-severity finding → probable cause "known".
        assert data["probable_cause"] in ("known", "likely")
        assert data["probable_cause_reasons"]

    def test_clean_window_cause_unknown_or_likely(self, clean_bag):
        data = build_incident_report(clean_bag, 0.0, 3.0, include_thumbnail=False)
        # No injected fault; should not be "known".
        assert data["probable_cause"] in ("unknown", "likely")

    def test_diff_section_when_baseline_given(self, clean_bag, gappy_bag):
        data = build_incident_report(
            gappy_bag, 0.0, 4.0, baseline_bag=clean_bag, include_thumbnail=False,
        )
        assert data["diff"] is not None
        assert "summary" in data["diff"]


class TestRenderHtml:
    def test_self_contained(self, clean_bag):
        data = build_incident_report(clean_bag, 0.0, 3.0, include_thumbnail=False)
        html = render_html(data)
        assert "<!doctype html>" in html.lower()
        assert "Incident Report" in html
        assert "</svg>" in html  # inline chart
        # No external asset references.
        assert 'src="http' not in html
        assert "<script" not in html.lower()  # no JS

    @pytest.mark.parametrize("count, rate", [(242, 100.0), (12_345_678, 10_000.0), (3, None)])
    def test_the_longest_bars_label_fits(self, count, rate):
        """Catches '242 (100' : the count after the longest bar ran off the chart."""
        svg = _activity_svg([
            {"topic": "/imu/data", "count_in_window": count, "rate_in_window_hz": rate},
            {"topic": "/odom", "count_in_window": 1, "rate_in_window_hz": 1.0},
        ], width=520)
        for x, label in re.findall(r"<text x='(\d+)'[^>]*>([^<]*)</text>", svg):
            assert int(x) + 6.6 * len(label) <= 520, label  # 11 px monospace: 6.6 px a character

    def test_attribution_footer(self, clean_bag):
        data = build_incident_report(clean_bag, 0.0, 3.0, include_thumbnail=False)
        html = render_html(data)
        assert "RosBag Resurrector" in html


    def test_chart_says_what_it_leaves_out(self):
        """Would catch: 12 bars for 30 topics and no word of it, and two cameras with one name."""
        def topics(n):
            return [{"topic": f"/robot/camera_{i:02d}/color/image_raw/compressed", "count_in_window": 9,
                     "rate_in_window_hz": 9.0} for i in range(n)]
        svg = _activity_svg(topics(30))
        assert svg.count("<rect") == 12 and "12 of 30 topics. The table has all." in svg
        assert "The table has all" not in _activity_svg(topics(12))
        pair = [{**t, "topic": f"/warehouse/robot_number_1/arm/{side}/joint"} for t, side in zip(topics(2), ("left", "right"))]
        names = [part.split("</text>")[0] for part in _activity_svg(pair).split("fill='#8b949e'>")[1:]]
        assert len(set(names)) == 2 and all(n.startswith("…") and len(n) == 28 for n in names), names


class TestRenderMarkdown:
    def test_sections(self, clean_bag):
        data = build_incident_report(clean_bag, 0.0, 3.0, include_thumbnail=False)
        md = render_markdown(data)
        assert md.startswith("# Incident Report")
        assert "## Summary" in md
        assert "## Topic activity in window" in md
        assert "## Health findings" in md


class TestGenerate:
    def test_writes_html_file(self, clean_bag, tmp_dir):
        out = tmp_dir / "r.html"
        res = generate_incident_report(clean_bag, 0.0, 3.0, output_path=out, fmt="html")
        assert out.exists()
        assert res.format == "html"
        assert out.read_text().lower().startswith("<!doctype html>")

    def test_writes_markdown_file(self, clean_bag, tmp_dir):
        out = tmp_dir / "r.md"
        res = generate_incident_report(clean_bag, 0.0, 3.0, output_path=out, fmt="md")
        assert out.exists()
        assert res.format == "md"
        assert out.read_text().startswith("# Incident Report")

    def test_invalid_format_raises(self, clean_bag):
        with pytest.raises(ValueError):
            generate_incident_report(clean_bag, 0.0, 3.0, fmt="pdf")

    def test_window_clamped_to_bag(self, clean_bag):
        # Asking past the bag end shouldn't blow up — gather_evidence clamps.
        res = generate_incident_report(clean_bag, 0.0, 9999.0, fmt="md")
        assert res.content


class TestCauseInWords:
    def test_says_the_cause_and_how_sure_it_is(self, gappy_bag, clean_bag):
        """It said "PROBABLE CAUSE KNOWN" and never which."""
        data = build_incident_report(gappy_bag, 0.5, 2.5, include_thumbnail=False)
        assert data["probable_cause"] == "known"
        assert data["probable_cause_text"].startswith("/imu/data: ") and "ap of " in data["probable_cause_text"]
        for text in (render_html(data), render_markdown(data)):
            assert data["probable_cause_text"].split(",")[0].split("(")[0].strip() in text
            assert "certainty: known" in text.lower() and "PROBABLE CAUSE KNOWN" not in text
        data = {**data, "probable_cause": "unknown", "probable_cause_text": None}
        for text in (render_html(data), render_markdown(data)):
            assert "none found" in text and "certainty: unknown" in text.lower()


class TestWhatIsListedFirst:
    def test_the_error_comes_before_the_warnings_that_came_first(self, tmp_dir):
        """The summary listed five camera warnings, not the error given as the cause, and no "and 8 more"."""
        from tests.fixtures.typed_bag import FLOAT, write_typed_bag

        cam = [i * 33_000_000 + (150_000_000 * (i // 20)) for i in range(150)]  # a short gap every 20 frames
        joints = [i * 10_000_000 for i in range(600) if not 200 < i < 450]
        bag = write_typed_bag(tmp_dir / "f.mcap", {"/cam": FLOAT, "/joints": FLOAT},
                              [(t, "/cam", {"data": 1.0}) for t in cam] + [(t, "/joints", {"data": 1.0}) for t in joints])
        data = build_incident_report(bag, 0.0, 9.0, include_thumbnail=False)
        found = [i["severity"] for i in data["health_issues"]]
        assert found.count("error") == 1 and found[0] == "error" and len(found) > 6
        lines = data["narrative"].splitlines()
        first = next(i for i, line in enumerate(lines) if "health finding" in line)
        assert "ERROR time_gaps [/joints]" in lines[first + 1]
        assert lines[-1] == f"  - and {len(found) - 5} more"

    def test_a_long_list_of_topics_says_how_many_more(self):
        from resurrector.core.copilot import summarize_rule_based

        slow = [{"topic": f"/t{k}", "count_in_window": 1, "rate_in_window_hz": 1.0, "overall_rate_hz": 9.0} for k in range(5)]
        text = summarize_rule_based({
            "window": {"start_sec": 0, "end_sec": 1, "duration_sec": 1, "bag_duration_sec": 9}, "topics": slow,
            "totals": {"messages_in_window": 5, "active_topics": 5, "silent_topics": [f"/s{k}" for k in range(7)]},
            "health_issues": []})
        assert "2 more ran at under half" in text and "/s4 and 2 more." in text


class TestDiffNames:
    @staticmethod
    def bags(folder: Path, added: int) -> tuple[Path, Path]:
        from tests.fixtures.typed_bag import BOOL, FLOAT, write_typed_bag

        steps = [i * 10_000_000 for i in range(50)]
        now = {"/kept": FLOAT, "/mode": BOOL, **{f"/new/{k:02d}<b>": FLOAT for k in range(added)}}
        then = {"/kept": FLOAT, "/mode": FLOAT, "/gone": FLOAT}
        kept = [(t, "/kept", {"data": 1.0}) for t in steps]
        run = write_typed_bag(folder / "run.mcap", now, kept + [(k, t, {"data": 1}) for k, t in enumerate(now)])
        base = write_typed_bag(folder / "base.mcap", then, kept + [(k, t, {"data": 1.0}) for k, t in enumerate(then)])
        return run, base

    def test_names_the_topics_that_were_counted(self, tmp_dir):
        """GAP-08: "Topics: 1 added, 1 removed, 1 changed", and nowhere which."""
        run, base = self.bags(tmp_dir, 1)
        data = build_incident_report(run, 0.0, 0.4, baseline_bag=base, include_thumbnail=False)
        md, html = render_markdown(data), render_html(data)
        assert "- **Added** /new/00<b>" in md and "- **Removed** /gone" in md
        assert "- **Changed** /mode: " in md and "std_msgs/msg/Bool" in md
        assert "<strong>Added</strong> /new/00&lt;b&gt;</li>" in html and "<b>" not in html
        assert "<strong>Removed</strong> /gone</li>" in html and "<strong>Changed</strong> /mode: " in html

    def test_names_the_baseline(self, tmp_dir):
        run, base = self.bags(tmp_dir, 1)
        data = build_incident_report(run, 0.0, 0.4, baseline_bag=base, include_thumbnail=False)
        assert "## Diff vs baseline base.mcap\n" in render_markdown(data)
        assert "<h3>Diff vs baseline base.mcap</h3>" in render_html(data)

    def test_a_long_list_ends_with_how_many_more(self, tmp_dir):
        from resurrector.core.report import DIFF_CAP

        run, base = self.bags(tmp_dir, DIFF_CAP + 7)
        data = build_incident_report(run, 0.0, 0.4, baseline_bag=base, include_thumbnail=False)
        for text in (render_markdown(data), render_html(data)):
            diff = text.split("Diff vs baseline")[1].split("Generated by")[0]
            assert diff.count("/new/") == DIFF_CAP and ", and 7 more" in diff

    def test_changed_topics_are_capped_too(self, tmp_dir):
        from resurrector.core.report import DIFF_CAP
        from tests.fixtures.typed_bag import BOOL, FLOAT, write_typed_bag

        names = [f"/t/{k:02d}" for k in range(DIFF_CAP + 4)]
        made = [write_typed_bag(tmp_dir / f"{k}.mcap", {t: kind for t in names},
                                [(i * 10_000_000, t, {"data": 1}) for i in range(5) for t in names])
                for k, kind in (("run", BOOL), ("base", FLOAT))]
        data = build_incident_report(made[0], 0.0, 0.04, baseline_bag=made[1], include_thumbnail=False)
        for text in (render_markdown(data), render_html(data)):
            diff = text.split("Diff vs baseline")[1].split("Generated by")[0]
            assert diff.count("/t/") == DIFF_CAP and "and 4 more (" in diff


class TestCameraFrame:
    """Would catch: the report for 100-108 s with a picture from 0.4 s and no
    word of when it is from, and none at all when the first camera can't be read."""

    FRAMES = [  # seconds, topic, encoding, colour; None is a frame cut short
        (0.4, "/front", "rgb8", (220, 20, 10)),
        (50.0, "/left", "rgb8", (15, 200, 25)),
        (60.0, "/left", "rgb8", None),
        (110.0, "/left", "rgb8", (10, 30, 230)),
        *((float(t), "/a_first", "nv21", (0, 0, 0)) for t in range(121)),
    ]

    @pytest.fixture(params=["first camera unreadable", "all readable"])
    def bag(self, request, tmp_dir):
        from mcap.writer import Writer

        from tests.fixtures.ros2_definitions import DEFINITIONS
        from tests.test_images import raw_msg

        start = 1_700_000_000_000_000_000
        path = tmp_dir / "cameras.mcap"
        with open(path, "wb") as f:
            w = Writer(f)
            w.start()
            image = w.register_schema("sensor_msgs/msg/Image", "ros2msg", DEFINITIONS["sensor_msgs/msg/Image"].encode())
            text = w.register_schema("std_msgs/msg/String", "ros2msg", b"string data")
            clock = w.register_channel("/clock", "cdr", text)
            channels = {}
            for i in range(121):
                w.add_message(clock, start + i * 10**9, b"\0\1\0\0\1\0\0\0\0", start + i * 10**9)
            for at, topic, encoding, colour in self.FRAMES:
                if encoding == "nv21" and request.param == "all readable":
                    continue
                if topic not in channels:
                    channels[topic] = w.register_channel(topic, "cdr", image)
                pixels = bytes(colour) * 64 if colour else b"\0"
                t = start + round(at * 1e9)
                w.add_message(channels[topic], t, raw_msg(encoding, pixels, 24, h=8, w=8), t)
            w.finish()
        return path

    @pytest.mark.parametrize("start, end, topic, at, colour", [
        (0, 1, "/front", 0.4, (220, 20, 10)),
        (100, 108, None, None, None),
        (100, 110, None, None, None),  # a message exactly at the end isn't in the window
        (100, 110.5, "/left", 110.0, (10, 30, 230)),
        (110, 115, "/left", 110.0, (10, 30, 230)),
        (0, 120, "/left", 50.0, (15, 200, 25)),  # the damaged one at 60 is nearer
        (59, 61, None, None, None),
    ])
    def test_is_from_the_window_and_says_which_and_when(self, bag, start, end, topic, at, colour):
        import base64
        import io

        from PIL import Image

        data = build_incident_report(bag, start, end)
        shown = None
        if data["thumbnail"]:
            shown = Image.open(io.BytesIO(base64.b64decode(data["thumbnail"].partition("base64,")[2]))).getpixel((4, 4))
        assert shown == colour
        assert data["camera_frame"] == (topic and {"topic": topic, "time_sec": at})
        page = render_html(data)
        assert ("Camera frame" in page) == bool(topic)
        assert topic is None or f"{topic} at {at:.2f}s" in page and data["thumbnail"] in page
        assert build_incident_report(bag, start, end, include_thumbnail=False)["camera_frame"] is None


class TestInTheTerminal:
    @staticmethod
    def _run(*args):
        from typer.testing import CliRunner

        from resurrector.cli.main import app

        return CliRunner().invoke(app, ["report", *map(str, args)], env={"COLUMNS": "300", "NO_COLOR": "1"})

    def test_a_file_that_is_there_stays_until_told(self, clean_bag, tmp_dir):
        """`report -o notes.md` wrote over the notes."""
        mine = tmp_dir / "notes.md"
        mine.write_text("my notes")
        r = self._run(clean_bag, "-o", mine)
        assert r.exit_code == 1 and f"{mine} already exists. Pass --overwrite to replace it" in r.stderr
        assert mine.read_text() == "my notes"
        r = self._run(clean_bag, "-o", mine, "--overwrite")
        assert r.exit_code == 0 and "# Incident Report" in mine.read_text(), r.output

    def test_overwrite_with_nothing_to_replace(self, clean_bag, tmp_dir, monkeypatch):
        monkeypatch.chdir(tmp_dir)
        for name in ("clean_incident.html", "clean_incident-2.html"):
            r = self._run(clean_bag)
            assert r.exit_code == 0 and (tmp_dir / name).is_file(), r.output
        r = self._run(clean_bag, "--overwrite")
        assert "--overwrite only applies with -o" in r.stderr and (tmp_dir / "clean_incident-3.html").is_file()

    def test_health_that_wasnt_checked_is_no_clean_bill(self, tmp_dir):
        """The terminal said "no health finding overlaps this window" of a damaged bag; the file said why."""
        from mcap.reader import make_reader

        from tests.fixtures.typed_bag import FLOAT, write_typed_bag

        bag = write_typed_bag(tmp_dir / "damaged.mcap", {"/x": FLOAT},
                              [(i * 10**6, "/x", {"data": i * .37}) for i in range(60_000)])
        with open(bag, "rb") as f:
            chunk = make_reader(f).get_summary().chunk_indexes[-1]
        data = bytearray(bag.read_bytes())
        middle = chunk.chunk_start_offset + chunk.chunk_length // 2
        data[middle:middle + 200] = bytes(b ^ 0x5A for b in data[middle:middle + 200])
        bag.write_bytes(data)
        out = tmp_dir / "r.md"
        r = self._run(bag, "--start", 1, "--end", 2, "-o", out)
        assert "health wasn't checked" in out.read_text() and "health wasn't checked" in r.stdout, r.output
        assert "no health finding" not in r.stdout
