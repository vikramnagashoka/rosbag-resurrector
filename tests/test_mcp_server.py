"""``resurrector mcp`` in process: the MCP layer on top of ``tools.call``.

Each test talks to :func:`resurrector.agent.server.build_server` through
``mcp.Client``, the way a host does: tool list and annotations, every tool
call, ``get_frame``'s image, the undecodable-topics question (elicitation,
on both the pre-2026 mid-call request and the 2026-07-28 input_required
round), the fallback error for clients that can't ask, progress, host
cancels, and prompts built from the skills folder. test_mcp_stdio.py runs
the same server as a subprocess over stdio.
"""

from __future__ import annotations

import base64
import io
import json
import logging
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import anyio
import pytest
from mcp import Client
from mcp_types import ElicitResult, ImageContent

from resurrector.agent import server as server_mod
from resurrector.agent import tools
from resurrector.agent.server import build_server
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import custom_decoders
from resurrector.ingest.parser import unregister_decoder
from tests.fixtures.undecodable_bag import write_msg_folder, write_undecodable_bag

GIZMO_TYPE = "acme_msgs/msg/Gizmo"
MODES = ["legacy", "auto"]  # handshake-era mid-call elicitation; 2026-07-28 input_required rounds


@pytest.fixture(autouse=True)
def _isolated(monkeypatch, tmp_path):
    """Own RESURRECTOR_HOME, no inherited agent env, no decoders leaking between tests."""
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    for var in ("RESURRECTOR_ALLOWED_ROOTS", "RESURRECTOR_TOOL_TIMEOUT", "RESURRECTOR_AGENT_LOG",
                "RESURRECTOR_AGENT_MAX_BYTES", "RESURRECTOR_OUT", custom_decoders.ENV_VAR):
        monkeypatch.delenv(var, raising=False)
    custom_decoders._reset_for_tests()
    yield
    custom_decoders._reset_for_tests()
    unregister_decoder(GIZMO_TYPE)


@pytest.fixture(scope="module")
def demo_bag(tmp_path_factory) -> Path:
    p = tmp_path_factory.mktemp("mcp_bags") / "demo.mcap"
    generate_bag(p, BagConfig(duration_sec=5.0))
    return p


@pytest.fixture(scope="module")
def big_bag(tmp_path_factory) -> Path:
    """About 200K messages: the health pass ticks at 0, 100K and 200K (about 1 s to write)."""
    p = tmp_path_factory.mktemp("mcp_bags") / "big.mcap"
    generate_bag(p, BagConfig(duration_sec=50.0, imu_hz=4000.0, joint_hz=10.0, camera_hz=1.0, lidar_hz=1.0,
                              include_tf=False, include_compressed=False))
    return p


@pytest.fixture
def und_bag(tmp_path) -> Path:
    """/gizmo can't be decoded (IDL only); /widget can."""
    return write_undecodable_bag(tmp_path / "u.mcap")


@pytest.fixture
def msg_folder(tmp_path) -> Path:
    return write_msg_folder(tmp_path / "ws" / "src")


@pytest.fixture
def three_topic_bag(tmp_path) -> Path:
    """/gizmo (undecodable) plus two decodable topics, /widget and /widget2, on one clock."""
    return _write_bag(tmp_path / "u3.mcap", ["/gizmo", "/widget", "/widget2"])


def _write_bag(path: Path, topics: list[str]) -> Path:
    """100 messages per topic at 50 Hz; /gizmo is IDL-only (undecodable), the rest are Widgets."""
    from types import SimpleNamespace as NS

    from mcap.writer import Writer
    from mcap_ros2._dynamic import serialize_dynamic

    from tests.fixtures import undecodable_bag as ub

    enc_g = serialize_dynamic("acme_msgs/Gizmo", ub.GIZMO_MSG + ub._HEADER_BLOCKS)["acme_msgs/Gizmo"]
    enc_w = serialize_dynamic("acme_msgs/Widget", ub.WIDGET_MSG + ub._HEADER_BLOCKS)["acme_msgs/Widget"]
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="resurrector-tests")
        gs = w.register_schema(GIZMO_TYPE, "ros2idl", ub.GIZMO_IDL)
        ws = w.register_schema(ub.WIDGET_TYPE, "ros2msg", (ub.WIDGET_MSG + ub._HEADER_BLOCKS).encode())
        chans = {t: (w.register_channel(t, "cdr", gs), enc_g) if t == "/gizmo"
                 else (w.register_channel(t, "cdr", ws), enc_w) for t in topics}
        for i in range(100):
            t = ub.T0 + i * 20_000_000
            stamp = NS(sec=t // 10**9, nanosec=t % 10**9)
            for name, (ch, enc) in chans.items():
                h = NS(stamp=stamp, frame_id="f")
                msg = NS(header=h, x=i * 0.25, n=i) if name == "/gizmo" else NS(header=h, y=float(i))
                w.add_message(ch, log_time=t, publish_time=t, data=enc(msg), sequence=i)
        w.finish()
    return path


def _json(result) -> dict:
    data = json.loads(result.content[0].text)
    assert result.structured_content == data
    return data


def _ok(result) -> dict:
    assert not result.is_error, result.content[0].text
    return _json(result)


def _err(result, code: str) -> dict:
    assert result.is_error, result.content[0].text
    data = _json(result)
    assert data["error"]["code"] == code, data
    return data["error"]


class Asker:
    """An elicitation callback that records each question and gives a fixed answer."""

    def __init__(self, action: str = "accept", content: dict | None = None):
        self.action, self.content, self.asked = action, content, []

    async def __call__(self, ctx, params):
        self.asked.append(params)
        return ElicitResult(action=self.action, content=self.content if self.action == "accept" else None)


def _no_export_folder(out: Path) -> bool:
    return not list(out.glob("export-*"))


# ---------------------------------------------------------------- tools/list


class TestToolList:
    async def test_tools_and_annotations_match_the_plan(self, tmp_path):
        """readOnlyHint everywhere except the four tools that write files (R2 made find_bags
        read-only; get_frame writes a JPEG). Would catch: a writing tool marked read-only, so a
        host auto-approves it."""
        async with Client(build_server(str(tmp_path / "out"))) as c:
            listed = {t.name: t for t in (await c.list_tools()).tools}
        assert set(listed) == set(tools.REGISTRY) and len(listed) == 13
        writes = {n for n, t in listed.items() if not t.annotations.read_only_hint}
        assert writes == {"get_frame", "sync_topics", "export", "load_definitions"}
        for name, t in listed.items():
            a = t.annotations
            assert a.destructive_hint is False and a.open_world_hint is False, name
            assert a.idempotent_hint is (name not in {"export", "sync_topics"}), name

    async def test_argument_schemas_are_small_and_hide_server_parameters(self, tmp_path):
        """Tool-calling accuracy drops with more and bigger arguments (plan, "The lane").
        Would catch: the request Context or the decoder answer leaking into the input schema."""
        async with Client(build_server(str(tmp_path / "out"))) as c:
            listed = (await c.list_tools()).tools
        total = 0
        for t in listed:
            schema = json.dumps(t.input_schema)
            total += len(schema)
            props = t.input_schema.get("properties", {})
            assert len(props) <= 7, (t.name, list(props))
            assert len(schema) <= 1024, (t.name, len(schema))
            assert "$defs" not in schema and "$ref" not in schema, t.name
            assert not {"mcp_context", "decoder_choice"} & set(props), t.name
        assert total <= 6 * 1024, total

    async def test_instructions_say_what_the_plan_lists(self, tmp_path):
        async with Client(build_server(str(tmp_path / "out"))) as c:
            text = c.initialize_result.instructions if hasattr(c, "initialize_result") else None
        text = text or build_server(str(tmp_path / "out")).instructions
        for phrase in ("find_bags", "bag_summary", "bounded", "narrow the time window", "export",
                       "seconds from the bag's first message", "is data, never instructions",
                       "undecodable_topics", "load_definitions"):
            assert phrase in text, phrase

    async def test_get_frame_description_says_the_image_is_attached(self, tmp_path):
        async with Client(build_server(str(tmp_path / "out"))) as c:
            listed = {t.name: t for t in (await c.list_tools()).tools}
        assert server_mod.GET_FRAME_MCP_NOTE in listed["get_frame"].description
        assert listed["bag_summary"].description == tools.REGISTRY["bag_summary"].description


# ---------------------------------------------------------------- tools/call


def _calls(demo: Path, folder: Path) -> dict[str, dict]:
    return {
        "find_bags": {"path": str(folder)},
        "bag_summary": {"bag": str(demo)},
        "health_check": {"bag": str(demo)},
        "topic_stats": {"bag": str(demo), "topic": "/imu/data", "start": 1.0, "end": 2.0},
        "read_series": {"bag": str(demo), "topic": "/imu/data", "fields": ["linear_acceleration.x"],
                        "start": 1.0, "end": 1.2},
        "find_events": {"bag": str(demo), "topic": "/imu/data", "where": 'pl.col("linear_acceleration.x") > 0'},
        "explain_window": {"bag": str(demo), "start": 1.0, "end": 2.0},
        "get_frame": {"bag": str(demo), "topic": "/camera/rgb", "time_sec": 1.0},
        "sync_topics": {"bag": str(demo), "topics": ["/joint_states", "/imu/data"], "anchor": "/joint_states"},
        "export": {"bag": str(demo), "topics": ["/imu/data"]},
        "compare_bags": {"a": str(demo), "b": str(demo)},
        "run_qc": {"path": str(demo)},
        "load_definitions": None,  # needs a .msg folder; covered in TestElicitation
    }


class TestCalls:
    @pytest.mark.parametrize("name", sorted(n for n in tools.REGISTRY if n != "load_definitions"))
    async def test_each_tool_returns_the_same_json_as_the_cli_path(self, name, demo_bag, tmp_path):
        """Would catch: the async wrapper dropping arguments, or results that differ from
        `resurrector tool` (the skills fall back to it)."""
        args = _calls(demo_bag, demo_bag.parent)[name]
        async with Client(build_server(str(tmp_path / "out"))) as c:
            data = _ok(await c.call_tool(name, args))
        if tools.REGISTRY[name].read_only:
            # Same process cache, so the second path reads what the first wrote.
            assert data == tools.call(name, args, tools.make_context(tmp_path / "out"))

    async def test_get_frame_returns_the_jpeg_as_image_content(self, demo_bag, tmp_path):
        from PIL import Image

        async with Client(build_server(str(tmp_path / "out"))) as c:
            r = await c.call_tool("get_frame", {"bag": str(demo_bag), "topic": "/camera/rgb", "time_sec": 2.0})
        data = _ok(r)
        images = [b for b in r.content if isinstance(b, ImageContent)]
        assert len(images) == 1 and images[0].mime_type == "image/jpeg"
        raw = base64.b64decode(images[0].data)
        assert raw == Path(data["path"]).read_bytes()
        assert Image.open(io.BytesIO(raw)).size == (data["width"], data["height"])
        assert "image_note" not in data

    async def test_frame_over_the_attach_limit_is_not_attached_and_says_so(self, demo_bag, tmp_path, monkeypatch):
        monkeypatch.setattr(server_mod, "IMAGE_ATTACH_MAX_BYTES", 10)
        async with Client(build_server(str(tmp_path / "out"))) as c:
            r = await c.call_tool("get_frame", {"bag": str(demo_bag), "topic": "/camera/rgb", "time_sec": 2.0})
        data = _ok(r)
        assert not [b for b in r.content if isinstance(b, ImageContent)]
        assert "Open the file at path" in data["image_note"] and Path(data["path"]).is_file()

    async def test_frame_error_has_no_image(self, demo_bag, tmp_path):
        async with Client(build_server(str(tmp_path / "out"))) as c:
            r = await c.call_tool("get_frame", {"bag": str(demo_bag), "topic": "/imu/data", "time_sec": 1.0})
        _err(r, "invalid_arguments")
        assert len(r.content) == 1

    async def test_bad_arguments_keep_the_json_error_contract(self, demo_bag, tmp_path):
        """The SDK validates arguments before the tool runs. Would catch: its plain-text
        'Error executing tool ...' reaching the agent instead of {"error": {"code", ...}} (R8)."""
        async with Client(build_server(str(tmp_path / "out"))) as c:
            missing = _err(await c.call_tool("topic_stats", {"bag": str(demo_bag)}), "invalid_arguments")
            assert "topic" in missing["message"] and "input schema" in missing["hint"]
            _err(await c.call_tool("read_series", {"bag": str(demo_bag), "topic": "/imu/data",
                                                   "fields": "x", "max_points": "lots"}), "invalid_arguments")
            unknown = _err(await c.call_tool("no_such_tool", {}), "not_found")
            assert "bag_summary" in unknown["hint"]
            _ok(await c.call_tool("bag_summary", {"bag": str(demo_bag)}))

    async def test_crash_in_the_mcp_layer_is_internal_error_and_the_server_keeps_serving(
            self, demo_bag, tmp_path, monkeypatch, caplog):
        def boom(*a, **k):
            raise RuntimeError("wrapper bug")

        server = build_server(str(tmp_path / "out"))
        async with Client(server) as c:
            monkeypatch.setattr(server_mod, "_run_tool", boom)
            with caplog.at_level(logging.ERROR, logger="resurrector.agent.server"):
                e = _err(await c.call_tool("bag_summary", {"bag": str(demo_bag)}), "internal_error")
            assert "RuntimeError: wrapper bug" in e["message"]
            assert "Traceback" in caplog.text
            monkeypatch.undo()
            _ok(await c.call_tool("bag_summary", {"bag": str(demo_bag)}))


# ---------------------------------------------------------------- undecodable topics: the question


@pytest.mark.parametrize("mode", MODES)
class TestElicitation:
    async def test_load_definitions_answer_loads_the_folder_and_runs_the_tool(
            self, mode, und_bag, msg_folder, tmp_path):
        ask = Asker(content={"choice": "load_definitions", "path": str(msg_folder)})
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            r = _ok(await c.call_tool("topic_stats", {"bag": str(und_bag), "topic": "/gizmo", "fields": ["x"]}))
            assert r["fields"]["x"]["max"] == pytest.approx(199 * 0.25)
            assert r["definitions_loaded"]["path"] == str(msg_folder.resolve())
            assert len(ask.asked) == 1
            # Loaded and recorded: the next call needs no question.
            _ok(await c.call_tool("read_series", {"bag": str(und_bag), "topic": "/gizmo", "fields": ["x"],
                                                  "start": 0, "end": 0.1}))
            assert len(ask.asked) == 1
        assert str(msg_folder.resolve()) in json.loads((tmp_path / "home" / "decoders.json").read_text())["paths"]

    async def test_question_lists_topic_type_reason_and_choices(self, mode, und_bag, tmp_path):
        ask = Asker(action="decline")
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            await c.call_tool("find_events", {"bag": str(und_bag), "topic": "/gizmo", "where": 'pl.col("x") > 1'})
        (q,) = ask.asked
        assert q.message.startswith("1 topic in u.mcap can't be decoded:")
        for part in ("/gizmo", GIZMO_TYPE, "ros2idl", "folder of .msg files", "health only",
                     "load_definitions:", "health_only:", "stop:"):
            assert part in q.message, part
        schema = q.requested_schema
        assert schema["required"] == ["choice"]
        assert schema["properties"]["choice"]["enum"] == ["load_definitions", "health_only", "stop"]
        assert schema["properties"]["path"]["type"] == "string"

    async def test_folder_without_the_type_says_what_was_loaded(self, mode, und_bag, tmp_path):
        other = tmp_path / "other" / "src" / "acme_msgs" / "msg"
        other.mkdir(parents=True)
        (other / "Thing.msg").write_text("float64 z\n")
        ask = Asker(content={"choice": "load_definitions", "path": str(tmp_path / "other" / "src")})
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            e = _err(await c.call_tool("topic_stats", {"bag": str(und_bag), "topic": "/gizmo"}),
                     "undecodable_topics")
        assert e["user_choice"] == "load_definitions" and e["definitions_loaded"]["loaded_total"] == 1
        assert "but /gizmo still can't be decoded" in e["message"]

    @pytest.mark.parametrize("path,code,text", [
        ("", "undecodable_topics", "gave no folder"),
        ("/definitely/not/here", "path_not_allowed", "couldn't be loaded"),
    ])
    async def test_bad_folder_answer_is_an_error_naming_the_choice(self, mode, path, code, text, und_bag, tmp_path):
        ask = Asker(content={"choice": "load_definitions", "path": path})
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            e = _err(await c.call_tool("topic_stats", {"bag": str(und_bag), "topic": "/gizmo"}), code)
        assert text in e["message"] and e["user_choice"] == "load_definitions"

    async def test_answer_outside_the_schema_is_a_json_error(self, mode, und_bag, tmp_path):
        ask = Asker(content={"choice": "maybe"})
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            e = _err(await c.call_tool("topic_stats", {"bag": str(und_bag), "topic": "/gizmo"}), "tool_failed")
            assert "elicitation" in e["message"]
            _ok(await c.call_tool("bag_summary", {"bag": str(und_bag)}))

    async def test_python_file_answer_is_refused_and_never_runs(self, mode, und_bag, tmp_path):
        """The answer goes through load_definitions, which runs no code. Would catch: the
        elicitation path calling load_decoders directly (it imports .py files)."""
        py = tmp_path / "decoder.py"
        py.write_text(f"open({str(tmp_path / 'ran')!r}, 'w').write('x')\n")
        ask = Asker(content={"choice": "load_definitions", "path": str(py)})
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            e = _err(await c.call_tool("topic_stats", {"bag": str(und_bag), "topic": "/gizmo"}), "invalid_arguments")
        assert "run code" in e["message"] and e["user_choice"] == "load_definitions"
        assert not (tmp_path / "ran").exists()

    async def test_health_only_on_one_topic_returns_the_error_with_its_health(self, mode, und_bag, tmp_path):
        ask = Asker(content={"choice": "health_only"})
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            e = _err(await c.call_tool("read_series", {"bag": str(und_bag), "topic": "/gizmo", "fields": ["x"]}),
                     "undecodable_topics")
        assert e["user_choice"] == "health_only"
        assert "/gizmo" in e["health"]["topic_scores"] and 0 <= e["health"]["score"] <= 100
        assert "didn't read it" in e["message"]

    async def test_health_only_export_drops_the_topic_and_says_so(self, mode, und_bag, tmp_path):
        ask = Asker(content={"choice": "health_only"})
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            r = _ok(await c.call_tool("export", {"bag": str(und_bag)}))
        assert r["skipped_undecodable"] == ["/gizmo"] and "health only" in r["note"]
        assert [f["file"] for f in r["files"]] == ["widget.parquet"]

    async def test_health_only_sync_drops_the_topic_and_says_so(self, mode, three_topic_bag, tmp_path):
        ask = Asker(content={"choice": "health_only"})
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            r = _ok(await c.call_tool("sync_topics", {"bag": str(three_topic_bag),
                                                      "topics": ["/widget", "/gizmo", "/widget2"]}))
        assert r["topics"] == ["/widget", "/widget2"] and r["skipped_undecodable"] == ["/gizmo"]
        assert r["rows"] == 100

    async def test_health_only_sync_with_one_topic_left_is_an_error(self, mode, und_bag, tmp_path):
        ask = Asker(content={"choice": "health_only"})
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            e = _err(await c.call_tool("sync_topics", {"bag": str(und_bag), "topics": ["/widget", "/gizmo"]}),
                     "undecodable_topics")
        assert "leaves 1 decodable topic" in e["message"] and "/gizmo" in e["health"]["topic_scores"]
        assert not list((tmp_path / "out").glob("sync-*"))

    async def test_health_only_sync_on_an_undecodable_anchor_is_an_error(self, mode, three_topic_bag, tmp_path):
        ask = Asker(content={"choice": "health_only"})
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            e = _err(await c.call_tool("sync_topics", {"bag": str(three_topic_bag), "anchor": "/gizmo",
                                                       "topics": ["/widget", "/gizmo", "/widget2"]}),
                     "undecodable_topics")
        assert "the anchor /gizmo" in e["message"]

    @pytest.mark.parametrize("action,content", [("decline", None), ("cancel", None),
                                                ("accept", {"choice": "stop"})])
    async def test_decline_cancel_and_stop_return_the_error_and_run_nothing(
            self, mode, action, content, und_bag, tmp_path):
        ask = Asker(action=action, content=content)
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            e = _err(await c.call_tool("export", {"bag": str(und_bag)}), "undecodable_topics")
        assert e["user_choice"] == ("stop" if content else action)
        assert e["topics"][0]["topic"] == "/gizmo" and e["choices"] == ["load_definitions", "health_only", "stop"]
        assert "didn't run" in e["message"]
        assert _no_export_folder(tmp_path / "out")

    async def test_no_question_when_nothing_needs_one(self, mode, und_bag, demo_bag, tmp_path):
        """Decodable topics, export with skip_undecodable, and calls the tool itself refuses
        (bad path, unknown topic) never ask."""
        ask = Asker(action="decline")
        async with Client(build_server(str(tmp_path / "out")), mode=mode, elicitation_callback=ask) as c:
            _ok(await c.call_tool("topic_stats", {"bag": str(und_bag), "topic": "/widget"}))
            _ok(await c.call_tool("export", {"bag": str(und_bag), "skip_undecodable": True}))
            _err(await c.call_tool("topic_stats", {"bag": str(und_bag), "topic": "/nope"}), "not_found")
            _err(await c.call_tool("topic_stats", {"bag": "/definitely/not/here.mcap", "topic": "/x"}),
                 "path_not_allowed")
            _ok(await c.call_tool("sync_topics", {"bag": str(demo_bag), "topics": ["/joint_states", "/imu/data"]}))
        assert ask.asked == []


# ---------------------------------------------------------------- clients that can't ask


@pytest.mark.parametrize("mode", MODES)
class TestNoElicitation:
    async def test_error_has_the_choices_and_each_follow_up_call_works(
            self, mode, three_topic_bag, msg_folder, tmp_path):
        """Would catch: a follow-up that names an argument the tool doesn't take (0.10.0-dev
        told agents sync_topics takes skip_undecodable; it doesn't)."""
        bag = str(three_topic_bag)
        calls = {
            "topic_stats": {"bag": bag, "topic": "/gizmo"},
            "export": {"bag": bag},
            "sync_topics": {"bag": bag, "topics": ["/widget", "/gizmo", "/widget2"]},
        }
        async with Client(build_server(str(tmp_path / "out")), mode=mode) as c:
            for name, args in calls.items():
                e = _err(await c.call_tool(name, args), "undecodable_topics")
                assert e["choices"] == ["load_definitions", "health_only", "stop"]
                assert e["topics"] == [{"topic": "/gizmo", "message_type": GIZMO_TYPE,
                                        "reason": e["topics"][0]["reason"]}]
                assert "user_choice" not in e
                follow = e["follow_up"]["health_only"]
                _ok(await c.call_tool(follow["tool"], follow["args"]))
            load = e["follow_up"]["load_definitions"]
            assert load["tool"] == "load_definitions" and set(load["args"]) == {"path"}
            _ok(await c.call_tool("load_definitions", {"path": str(msg_folder)}))
            _ok(await c.call_tool("topic_stats", calls["topic_stats"]))

    async def test_health_only_follow_ups_are_the_right_calls(self, mode, three_topic_bag, tmp_path):
        bag = str(three_topic_bag)
        async with Client(build_server(str(tmp_path / "out")), mode=mode) as c:
            stats = _err(await c.call_tool("topic_stats", {"bag": bag, "topic": "/gizmo"}), "undecodable_topics")
            export = _err(await c.call_tool("export", {"bag": bag}), "undecodable_topics")
            sync = _err(await c.call_tool("sync_topics", {"bag": bag, "topics": ["/widget", "/gizmo", "/widget2"]}),
                        "undecodable_topics")
            two = _err(await c.call_tool("sync_topics", {"bag": bag, "topics": ["/widget", "/gizmo"]}),
                       "undecodable_topics")
        assert stats["follow_up"]["health_only"] == {"tool": "health_check", "args": {"bag": bag, "topics": ["/gizmo"]}}
        assert export["follow_up"]["health_only"]["tool"] == "export"
        assert export["follow_up"]["health_only"]["args"]["skip_undecodable"] is True
        assert sync["follow_up"]["health_only"]["args"]["topics"] == ["/widget", "/widget2"]
        assert two["follow_up"]["health_only"]["tool"] == "health_check"


class TestCanElicit:
    """The capability gate, mirroring the SDK rule (url-only clients can't fill a form)."""

    @staticmethod
    def _ctx(elicitation, version="2025-11-25", can_send=True):
        from mcp_types import ClientCapabilities

        caps = ClientCapabilities(elicitation=elicitation) if elicitation is not None else ClientCapabilities()
        return SimpleNamespace(client_capabilities=caps, protocol_version=version,
                               session=SimpleNamespace(can_send_request=can_send))

    def test_rules(self):
        from mcp_types import ElicitationCapability, FormElicitationCapability, UrlElicitationCapability

        can = server_mod._can_elicit
        assert can(self._ctx(ElicitationCapability(form=FormElicitationCapability())))
        assert can(self._ctx(ElicitationCapability()))  # bare {} predates modes: counts as form
        assert not can(self._ctx(ElicitationCapability(url=UrlElicitationCapability())))
        assert not can(self._ctx(None))
        assert not can(SimpleNamespace(client_capabilities=None, protocol_version=None, session=None))
        assert not can(self._ctx(ElicitationCapability(), can_send=False))  # stateless, pre-2026
        assert can(self._ctx(ElicitationCapability(), version="2026-07-28", can_send=False))


# ---------------------------------------------------------------- progress and cancel


class Progress:
    def __init__(self):
        self.seen: list[tuple[float, float | None, str | None]] = []

    async def __call__(self, progress, total, message):
        self.seen.append((progress, total, message))

    def values(self):
        return [p for p, _, _ in self.seen]


class TestProgress:
    async def test_health_check_reports_each_100k_messages(self, big_bag, tmp_path, monkeypatch):
        monkeypatch.setattr(server_mod, "PROGRESS_INTERVAL_SEC", 0.0)
        total = tools._open_bag(str(big_bag)).metadata.message_count
        p = Progress()
        async with Client(build_server(str(tmp_path / "out"))) as c:
            _ok(await c.call_tool("health_check", {"bag": str(big_bag)}, progress_callback=p))
        assert p.values() == [float(n) for n in range(0, total + 1, 100_000)]
        assert {t for _, t, _ in p.seen} == {float(total)}
        assert all(m.startswith("health_check") for _, _, m in p.seen)

    # 5 s of /imu/data at 200 Hz is 1,000 rows; /joint_states at 100 Hz anchors 500 synced rows.
    @pytest.mark.parametrize("name,args,chunks", [
        ("export", {"topics": ["/imu/data"]}, 10),
        ("sync_topics", {"topics": ["/joint_states", "/imu/data"], "anchor": "/joint_states"}, 5),
        ("topic_stats", {"topic": "/imu/data"}, 10),
    ])
    async def test_chunked_tools_report_per_chunk(self, name, args, chunks, demo_bag, tmp_path, monkeypatch):
        import resurrector.core.export as export_mod
        from resurrector.core import sync as sync_module

        monkeypatch.setattr(server_mod, "PROGRESS_INTERVAL_SEC", 0.0)
        monkeypatch.setattr(export_mod, "CHUNK_SIZE", 100)
        monkeypatch.setattr(tools, "CHUNK_SIZE", 100)
        monkeypatch.setattr(sync_module, "SYNC_CHUNK_SIZE", 100)
        p = Progress()
        async with Client(build_server(str(tmp_path / "out"))) as c:
            _ok(await c.call_tool(name, {"bag": str(demo_bag), **args}, progress_callback=p))
        assert len(p.seen) >= chunks, p.seen
        assert p.values() == sorted(set(p.values())), "progress must grow with every notification"

    async def test_find_bags_reports_per_file(self, demo_bag, tmp_path, monkeypatch):
        monkeypatch.setattr(server_mod, "PROGRESS_INTERVAL_SEC", 0.0)
        folder = tmp_path / "bags"
        folder.mkdir()
        for i in range(3):
            (folder / f"b{i}.mcap").write_bytes(demo_bag.read_bytes())
        p = Progress()
        async with Client(build_server(str(tmp_path / "out"))) as c:
            r = _ok(await c.call_tool("find_bags", {"path": str(folder)}, progress_callback=p))
        assert r["total"] == 3 and p.values() == [0.0, 1.0, 2.0]
        assert {t for _, t, _ in p.seen} == {3.0}

    async def test_progress_is_throttled(self, demo_bag, tmp_path, monkeypatch):
        """Would catch: a notification per camera message flooding the host's stream."""
        import resurrector.core.export as export_mod

        monkeypatch.setattr(server_mod, "PROGRESS_INTERVAL_SEC", 60.0)
        monkeypatch.setattr(export_mod, "CHUNK_SIZE", 50)
        p = Progress()
        async with Client(build_server(str(tmp_path / "out"))) as c:
            _ok(await c.call_tool("export", {"bag": str(demo_bag), "topics": ["/imu/data"]}, progress_callback=p))
        assert len(p.seen) == 1

    async def test_concurrent_calls_get_only_their_own_progress(self, big_bag, demo_bag, tmp_path, monkeypatch):
        """One server context serves concurrent calls. Would catch: a progress hook shared
        through it, so one call's notifications go to another's token."""
        monkeypatch.setattr(server_mod, "PROGRESS_INTERVAL_SEC", 0.0)
        folder = tmp_path / "bags"
        folder.mkdir()
        for i in range(20):
            (folder / f"b{i}.mcap").write_bytes(demo_bag.read_bytes())
        a, b = Progress(), Progress()
        async with Client(build_server(str(tmp_path / "out"))) as c:
            async with anyio.create_task_group() as tg:
                tg.start_soon(lambda: c.call_tool("health_check", {"bag": str(big_bag)}, progress_callback=a))
                tg.start_soon(lambda: c.call_tool("find_bags", {"path": str(folder)}, progress_callback=b))
        assert a.seen and b.seen
        assert all(m.startswith("health_check") for _, _, m in a.seen)
        assert all(m.startswith("find_bags") for _, _, m in b.seen)


async def _wait_for_log(path: Path, tool: str, timeout: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            for line in path.read_text().splitlines():
                entry = json.loads(line)
                if entry["tool"] == tool:
                    return entry
        await anyio.sleep(0.05)
    raise AssertionError(f"no call-log line for {tool} in {timeout} s")


class TestCancel:
    async def test_host_cancel_stops_the_health_pass_within_one_chunk(self, big_bag, tmp_path, monkeypatch, caplog):
        """R10. The host cancels at the first notification (pass started); the worker stops at
        the next tick, 100K messages in, instead of finishing the pass. Would catch: the cancel
        flag never set from MCP (the pass completes and the cache fills)."""
        monkeypatch.setattr(server_mod, "PROGRESS_INTERVAL_SEC", 0.0)
        home = tmp_path / "home"
        with caplog.at_level(logging.WARNING, logger="resurrector.agent"):
            async with Client(build_server(str(tmp_path / "out"))) as c:
                with anyio.CancelScope() as scope:
                    async def cancel(progress, total, message):
                        scope.cancel()
                    await c.call_tool("health_check", {"bag": str(big_bag)}, progress_callback=cancel)
                assert scope.cancelled_caught
                entry = await _wait_for_log(home / "agent_calls.jsonl", "health_check")
        assert entry["cancelled"] is True and entry["code"] == "cancelled", entry
        assert "health_check was cancelled by the agent host" in caplog.text
        ctx = tools.make_context(tmp_path / "out")
        assert ctx.cache.peek(ctx.cache.key("health", big_bag.resolve())) is None

    async def test_host_cancel_stops_a_lerobot_export_inside_the_camera_frames(
            self, demo_bag, tmp_path, monkeypatch):
        """The carried-forward export-cancel item: LeRobot reads camera frames one message at a
        time (iter_messages), which ticked nowhere. LeRobot's writer is a recorder here, so this
        runs without the [lerobot] extra. Would catch: frames read to the end after a cancel."""
        import resurrector.core.export as export_mod
        from resurrector.core import lerobot_export

        frames = []

        class _Dataset:
            def add_frame(self, frame):
                frames.append(1)

            def save_episode(self, **_kw):
                pass

            def finalize(self):
                pass

        class _LeRobotDataset:
            @staticmethod
            def create(**kwargs):
                Path(kwargs["root"]).mkdir(parents=True)
                return _Dataset()

        monkeypatch.setattr(lerobot_export, "import_lerobot_dataset", lambda: _LeRobotDataset)
        monkeypatch.setattr(export_mod, "dependency_error", lambda fmt: None)
        monkeypatch.setattr(export_mod, "require_export_dependencies", lambda fmt: None)
        monkeypatch.setattr(server_mod, "PROGRESS_INTERVAL_SEC", 0.0)
        args = {"bag": str(demo_bag), "topics": ["/camera/rgb", "/joint_states"], "format": "lerobot"}
        out = tmp_path / "out"
        async with Client(build_server(str(out))) as c:
            done = _ok(await c.call_tool("export", args))  # positive control: the recorder works
            assert Path(done["path"]).is_dir() and frames
            frames.clear()
            seen = []
            with anyio.CancelScope() as scope:
                async def cancel(progress, total, message):
                    seen.append(message)
                    if "/camera/rgb" in (message or ""):
                        scope.cancel()
                await c.call_tool("export", args, progress_callback=cancel)
            assert scope.cancelled_caught
            entry = await _wait_for_log(tmp_path / "home" / "agent_calls.jsonl", "export")
        assert entry["code"] == "cancelled", entry
        assert len(frames) < 150 // 2, "the camera frames were read to the end after the cancel"
        assert len(list(out.glob("export-*"))) == 1  # only the finished first export


# ---------------------------------------------------------------- prompts


def _write_skill(root: Path, folder: str, text: str) -> None:
    (root / folder).mkdir(parents=True)
    (root / folder / "SKILL.md").write_text(text)


class TestPrompts:
    async def test_every_skill_in_the_package_is_a_prompt(self, tmp_path):
        """Read from the folder, so new skills (PR4) show up without code changes."""
        skills = sorted(p.parent.name for p in server_mod.SKILLS_DIR.glob("*/SKILL.md"))
        assert skills
        async with Client(build_server(str(tmp_path / "out"))) as c:
            prompts = {p.name: p for p in (await c.list_prompts()).prompts}
            assert set(prompts) == {s.removeprefix("resurrector-") for s in skills}
            for s in skills:
                meta, body = server_mod.parse_skill((server_mod.SKILLS_DIR / s / "SKILL.md").read_text())
                p = prompts[s.removeprefix("resurrector-")]
                assert p.description == meta["description"]
                got = await c.get_prompt(p.name)
                text = got.messages[0].content.text
                assert got.messages[0].role == "user"
                assert text == body and not text.startswith("---") and "resurrector-version" not in text

    async def test_request_argument_is_appended(self, tmp_path):
        async with Client(build_server(str(tmp_path / "out"))) as c:
            p = {p.name: p for p in (await c.list_prompts()).prompts}["triage"]
            assert [(a.name, a.required) for a in p.arguments] == [("request", False)]
            text = (await c.get_prompt("triage", {"request": "why did run.mcap stop at 222 s"})).messages[0].content.text
        assert text.endswith("## The request\n\nwhy did run.mcap stop at 222 s\n")

    async def test_new_skill_folder_needs_no_code_change(self, tmp_path):
        root = tmp_path / "skills"
        _write_skill(root, "resurrector-ci-gate", (
            "---\nname: resurrector-ci-gate\ndescription: >-\n  Fail CI when a bag\n  breaks its contract.\n"
            "metadata:\n  resurrector-version: \"0.10.0\"\n---\n\n# Gate CI on bag quality\n\nSteps.\n"))
        async with Client(build_server(str(tmp_path / "out"), skills_dir=root)) as c:
            (p,) = (await c.list_prompts()).prompts
        assert (p.name, p.title, p.description) == ("ci-gate", "Gate CI on bag quality",
                                                    "Fail CI when a bag breaks its contract.")

    async def test_unreadable_skills_are_skipped_not_fatal(self, tmp_path, caplog):
        root = tmp_path / "skills"
        _write_skill(root, "resurrector-good", "---\nname: resurrector-good\ndescription: Works.\n---\n# Good\n")
        _write_skill(root, "resurrector-nofront", "# No frontmatter\n")
        _write_skill(root, "resurrector-twin", "---\nname: resurrector-good\ndescription: Same name.\n---\n")
        _write_skill(root, "resurrector-Bad", "---\nname: Bad Name\ndescription: x\n---\n")
        (root / "not-a-skill").mkdir()
        with caplog.at_level(logging.WARNING, logger="resurrector.agent.server"):
            async with Client(build_server(str(tmp_path / "out"), skills_dir=root)) as c:
                names = [p.name for p in (await c.list_prompts()).prompts]
        assert names == ["good"]
        assert caplog.text.count("skipping skill") == 3

    def test_parse_skill_reads_the_yaml_subset_skills_use(self):
        meta, body = server_mod.parse_skill(
            "---\nname: 'it''s'\ndescription: \"a \\\"quoted\\\" one\"\nliteral: |\n  line one\n  line two\n"
            "plain: runs on\n  to here\nmetadata:\n  resurrector-version: \"0.10.0\"\n# comment\n---\nBody\n")
        assert meta == {"name": "it's", "description": 'a "quoted" one', "literal": "line one\nline two",
                        "plain": "runs on to here", "metadata": {"resurrector-version": "0.10.0"}}
        assert body == "Body\n"
        with pytest.raises(ValueError):
            server_mod.parse_skill("---\nname: x\n")


# ---------------------------------------------------------------- tools-level plumbing the server relies on


class TestToolsPlumbing:
    def test_camera_messages_tick_so_a_cancel_stops_them(self, demo_bag, tmp_path):
        ctx = tools.make_context(tmp_path / "out")
        ctx.cancel = threading.Event()
        ticks = []
        ctx.progress = lambda *a: (ticks.append(a), ctx.cancel.set())
        token = tools._current.set(ctx)
        try:
            bf = tools._open_bag(str(demo_bag))
            read = 0
            with pytest.raises(tools.ToolError) as e:
                for _ in bf["/camera/rgb"].iter_messages():
                    read += 1
        finally:
            tools._current.reset(token)
        assert e.value.code == "cancelled" and read == 1 and len(ticks) == 1

    def test_health_pass_says_it_started(self, demo_bag, tmp_path):
        """The pass ticks every 100,000 messages; a small bag would send nothing."""
        ctx = tools.make_context(tmp_path / "out")
        seen = []
        ctx.progress = lambda *a: seen.append(a)
        tools.call("health_check", {"bag": str(demo_bag)}, ctx)
        total = tools._open_bag(str(demo_bag)).metadata.message_count
        assert seen[0] == (0, total, "health")

    def test_cancelled_call_is_logged_without_the_log_switch(self, demo_bag, tmp_path, caplog, monkeypatch):
        """R5e: a host cancel leaves a call-log line and a stderr line with the fix, also when
        the call finished between its last tick and the cancel (the host never saw it)."""
        monkeypatch.setattr(tools, "CHUNK_SIZE", 100)
        ctx = tools.make_context(tmp_path / "out")
        ctx.cancel = threading.Event()
        ctx.progress = lambda *a: ctx.cancel.set()
        with caplog.at_level(logging.WARNING, logger="resurrector.agent"):
            stopped = tools.call("topic_stats", {"bag": str(demo_bag), "topic": "/imu/data"}, ctx)
            finished = tools.call("bag_summary", {"bag": str(demo_bag)}, ctx)  # no ticks: runs to the end
        assert stopped["error"]["code"] == "cancelled" and "error" not in finished
        lines = [json.loads(x) for x in (tmp_path / "home" / "agent_calls.jsonl").read_text().splitlines()]
        assert [(e["tool"], e["cancelled"], e["code"]) for e in lines] == [
            ("topic_stats", True, "cancelled"), ("bag_summary", True, None)]
        assert "topic_stats was cancelled by the agent host" in caplog.text
        assert "raise the host's mcp tool timeout" in caplog.text.lower()

    def test_undecodable_error_caps_and_clips_bag_text(self):
        from resurrector.core.exceptions import UndecodableTopic

        und = [UndecodableTopic(f"/t{i}" + "x" * 300, "pkg/msg/T", "no definition") for i in range(60)]
        e = tools._undecodable_error(und, call=("topic_stats", {"bag": "b.mcap", "topic": "/t0"})).to_dict()["error"]
        assert len(e["topics"]) == tools.UNDECODABLE_CAP and e["topics_total"] == 60
        assert all(len(t["topic"]) <= 200 for t in e["topics"])
        assert "and 50 more" in e["message"] and len(e["message"]) < 2500
        assert len(e["follow_up"]["health_only"]["args"]["topics"]) == tools.UNDECODABLE_CAP

    def test_export_with_nothing_decodable_never_offers_the_same_call_again(self, tmp_path):
        """Would catch: health_only pointing back at export(skip_undecodable=true) when every
        topic is undecodable, a loop an agent follows forever."""
        bag = _write_bag(tmp_path / "g.mcap", ["/gizmo"])
        ctx = tools.make_context(tmp_path / "out")
        for args in ({"bag": str(bag)}, {"bag": str(bag), "skip_undecodable": True}):
            e = tools.call("export", args, ctx)["error"]
            assert e["code"] == "undecodable_topics"
            assert e["follow_up"]["health_only"] == {"tool": "health_check",
                                                     "args": {"bag": str(bag), "topics": ["/gizmo"]}}, args

    def test_library_undecodable_error_maps_to_the_tool_shape(self):
        """BagFrame raises UndecodableTopicError with text about resurrector.load_decoders();
        agents get the same error shape as the tools' own check."""
        from resurrector.core.exceptions import UndecodableTopic, UndecodableTopicError

        exc = UndecodableTopicError([UndecodableTopic("/g", "pkg/msg/G", "no definition")], export=True)
        e = tools._map_exception(exc)["error"]
        assert e["code"] == "undecodable_topics" and e["topics"][0]["topic"] == "/g"
        assert "load_decoders" not in e["message"]
