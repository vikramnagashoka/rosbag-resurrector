"""How a BagFrame shows itself, and its DataFrame-like behaviour."""

from __future__ import annotations

import re
import sys
from html.parser import HTMLParser

import pytest
from mcap.writer import Writer
from typer.testing import CliRunner

from resurrector import BagFrame, concatenate_bags
from resurrector.cli.main import app
from resurrector.core.export import Exporter
from resurrector.demo.sample_bag import BagConfig, generate_bag

TOPICS = ["/camera/compressed", "/camera/rgb", "/imu/data", "/joint_states", "/lidar/scan", "/tf"]


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("show") / "run.mcap", BagConfig(duration_sec=1.0))


@pytest.fixture
def bf(bag):
    return BagFrame(bag)


def bag_with_topics(path, names):
    """One Float64 message per topic name."""
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="test")
        schema = w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data")
        for i, name in enumerate(names):
            channel = w.register_channel(name, "cdr", schema)
            w.add_message(channel, 10**9 + i, b"\0\1\0\0" + b"\0" * 8, 10**9 + i)
        w.finish()
    return path


# -- info() --


def test_info_columns_line_up(bf, capsys):
    # Would have caught: sensor_msgs/msg/CompressedImage pushing Count, Freq and Health right.
    bf.info()
    lines = capsys.readouterr().out.splitlines()
    table = lines[next(i for i, line in enumerate(lines) if line.startswith("Topic")):]
    assert len({len(line) for line in table}) == 1
    type_at, count_end = table[0].index("Type"), table[0].index("Count") + len("Count")
    for line in table[2:]:
        assert line[type_at - 1] == " " and line[type_at] != " "
        assert line[count_end - 1].isdigit() and line[count_end] == " "


def test_info_with_no_topics(tmp_path, capsys):
    BagFrame(bag_with_topics(tmp_path / "none.mcap", [])).info()
    assert "Topics: 0" in capsys.readouterr().out


def test_info_is_shown_once_and_still_returns_its_text(bf, capsys):
    # Would have caught: the table printed again as an escaped string after a cell or at >>>.
    text = bf.info()
    assert capsys.readouterr().out == text + "\n"
    sys.displayhook(text)
    assert capsys.readouterr().out.strip() == ""
    assert text._ipython_display_() is None and capsys.readouterr().out == ""  # IPython's hook
    assert isinstance(text, str) and str(text).startswith("RosBag Resurrector")
    assert f"{text}" == text and "/imu/data" in text


def test_a_topic_with_an_error_is_not_ok(tmp_path, capsys):
    """Would have caught: "96/100 (0 warnings)" and OK for a topic that was silent for
    two seconds, an ERROR in ``resurrector health``."""
    path = tmp_path / "gap.mcap"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start()
        schema = w.register_schema("std_msgs/msg/Float64", "ros2msg", b"float64 data")
        ids = {t: w.register_channel(t, "cdr", schema) for t in ("/a", "/ref")}
        for i in range(3000):
            t = 1_700_000_000 * 10**9 + i * 10**7
            for topic in (["/a"] if not 1000 <= i < 1200 else []) + (["/ref"] if i % 10 == 0 else []):
                w.add_message(ids[topic], t, b"\0\1\0\0" + bytes(8), t)
        w.finish()
    bf = BagFrame(path)
    text = bf.info()
    assert "Health Score: 96/100 (1 error, 0 warnings)" in text
    (a, ref) = text.splitlines()[-2:]
    assert a.endswith(" ERROR(93)") and ref.endswith(" OK")
    rows = {r[0]: r[-1] for r in Cells(bf._repr_html_()).rows[1:]}
    assert "93" in rows["/a"] and "93" not in rows["/ref"]
    capsys.readouterr()
    for command, shown in (("info", "ERROR(93)"), ("quicklook", "93")):
        out = CliRunner().invoke(app, [command, str(path)], env={"COLUMNS": "120"}).output
        a, ref = (next(line for line in out.splitlines() if f"{t} " in line) for t in ("/a", "/ref"))
        assert shown in a and "OK" not in a and "OK" in ref, command


# -- The notebook table --


class Cells(HTMLParser):
    """The text and style of each table cell, and every tag seen."""

    def __init__(self, page):
        super().__init__()
        self.rows, self.styles, self.tags, self._in = [], [], set(), False
        self.feed(page)

    def handle_starttag(self, tag, attrs):
        self.tags.add(tag)
        if tag == "tr":
            self.rows.append([])
        if tag in ("td", "th"):
            self.rows[-1].append("")
            self.styles.append(dict(attrs)["style"])
            self._in = True

    def handle_endtag(self, tag):
        if tag in ("td", "th"):
            self._in = False

    def handle_data(self, data):
        if self._in:
            self.rows[-1][-1] += data


def test_notebook_table_reads_in_light_and_dark_themes(bf):
    # Would have caught: a light header background under the dark theme's white text.
    page = bf._repr_html_()
    for style in re.findall(r'style="([^"]*)"', page):
        background = re.search(r"background:", style)
        assert not background or re.search(r"(^|;)color:", style), style
    colors = re.findall(r"(?:^|[;\"])color:", page)
    assert len(colors) == 1  # the badge; all other text keeps the theme's color


def test_notebook_table_never_overlaps(bf):
    # Would have caught: /camera/compressed printed over its type: Jupyter's CSS
    # gives columns equal widths and right-aligns cells unless each says otherwise.
    page = bf._repr_html_()
    cells = Cells(page)
    assert "table-layout:auto" in page
    assert cells.rows[0] == ["Topic", "Type", "Group", "Count", "Hz", "Health"]
    assert [r[0] for r in cells.rows[1:]] == TOPICS
    assert cells.rows[1][1:3] == ["sensor_msgs/msg/CompressedImage", "Perception"]
    assert all("text-align:" in s for s in cells.styles)
    assert all("overflow-wrap:anywhere" in s for s in cells.styles[6::6] + cells.styles[7::6])


def test_names_from_the_bag_are_escaped(tmp_path):
    # Would have caught: a topic or file name running as HTML in the reader's notebook.
    name = "/<script>alert(1)</script>&x"
    path = bag_with_topics(tmp_path / "<b>bold.mcap", [name])
    cells = Cells(BagFrame(path)._repr_html_())
    assert cells.rows[1][0] == name
    assert not {"script", "b>bold.mcap"} & cells.tags
    assert "&lt;b&gt;bold.mcap" in BagFrame(path)._repr_html_()


def test_a_slice_shows_its_range(bf):
    page = bf.time_slice(0.2, 0.7)._repr_html_()
    assert "t=[0.2s, 0.7s] of 1.0s" in page and "(whole file)" in page
    assert ["/imu/data", "100"] in [[r[0], r[3]] for r in Cells(page).rows]


# -- Like a DataFrame's columns --


@pytest.mark.parametrize("make", [
    BagFrame, lambda p: BagFrame(p).time_slice(0, 0.5), lambda p: concatenate_bags([p, p]),
], ids=["bag", "slice", "concatenated"])
def test_topics_work_like_columns(bag, make):
    # Would have caught: `"/imu/data" in bf` and `for t in bf` raising KeyError: Topic '0' not found.
    bags = make(bag)
    assert "/imu/data" in bags and "/nope" not in bags and 0 not in bags
    assert list(bags) == TOPICS and len(bags) == 6
    assert {t: bags[t].message_type for t in bags}["/imu/data"] == "sensor_msgs/msg/Imu"


def test_a_bag_with_no_topics_is_still_true(tmp_path):
    # Would have caught: len() == 0 making `if bf:` false for code that means "was it opened".
    empty = BagFrame(bag_with_topics(tmp_path / "none.mcap", []))
    assert len(empty) == 0 and bool(empty)


def test_one_name_where_a_list_belongs(bf, tmp_path):
    # Would have caught: "Topic '/' not found", from reading the name letter by letter.
    message = r"topics must be a list of topic names, not one string: pass \['/imu/data'\]"
    with pytest.raises(TypeError, match=message):
        bf.export("/imu/data", output=str(tmp_path / "out"))
    with pytest.raises(TypeError, match=message):
        Exporter().export(bf, "/imu/data", output_dir=str(tmp_path / "out"))
    assert not (tmp_path / "out").exists()


def test_ipc_cache_of_a_topic_with_a_long_name(tmp_path):
    # Would have caught: OSError "File name too long" from putting the whole name in the temp file's.
    name = "/" + "x" * 240
    bf = BagFrame(bag_with_topics(tmp_path / "long.mcap", [name]))
    with bf[name].materialize_ipc_cache() as cache:
        assert cache.scan().collect().height == 1


def test_a_result_shows_its_size_not_everything_in_it(bag, tmp_path):
    """Would have caught: a cell ending in ``run_qc(...)``, ``bf.metadata`` or a message of a camera topic
    printing 50,000 to 400,000 characters."""
    from resurrector import check_contract, diff_bags, explain_time_range, generate_incident_report, infer_contract
    from resurrector.core.anomaly import detect_fleet_anomalies
    from resurrector.core.publish import PublishResult
    from resurrector.core.qc import run_qc

    many = bag_with_topics(tmp_path / "many.mcap", [f"/robot/joint_{i:04d}/state" for i in range(400)])
    bf = BagFrame(many)
    message = next(BagFrame(bag)["/camera/rgb"].iter_messages())
    qc = run_qc([many, bag, bag, bag])
    results = [
        bf.metadata, bf.metadata.topics[0], message, qc, qc.bags[0], infer_contract([many]),
        check_contract(bag, infer_contract([many])), diff_bags(bag, many), detect_fleet_anomalies([(str(many), bf.metadata)]),
        explain_time_range(many, 0, 1e-6), generate_incident_report(many, 0, 1e-6),
        PublishResult("me/x", "https://example.org", "README.md", 900, True, files=[f"a/{i}.parquet" for i in range(900)]),
    ]
    for result in results:
        shown = repr(result)
        assert shown.startswith(type(result).__name__ + "(") and len(shown) < 5000, shown[:3000]
    assert "topics=<400 items>" in repr(bf.metadata) and str(many) in repr(bf.metadata)
    assert "'height': 48" in repr(message) and "'frame_id'" in repr(message)
