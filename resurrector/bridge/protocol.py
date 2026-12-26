"""The bridge's own WebSocket messages: flat JSON, one object per message.

    {"timestamp": 1700000001.005, "/imu/data/orientation/x": 0.001, ...}

The built-in viewer reads these, and so does anything else that connects to
``/ws`` and sends no PlotJuggler command. (PlotJuggler itself talks its own
protocol on the same address: :mod:`resurrector.bridge.plotjuggler`. The flat
form is also what its "WebSocket Server" streamer parses.)

Keys use "/" as separator. Numeric lists become indexed keys under the same
limits as DataFrame columns: up to 128 values, 20 for a covariance. Internal
keys (starting with "_") are left out, and :func:`stream_note` says in words
what else is.
"""

from __future__ import annotations

import json
import math
from typing import Any

from resurrector.ingest.parser import left_out
from resurrector.ingest.ros2msg import row_list_max


def flatten_to_plotjuggler(
    topic: str,
    data: dict[str, Any],
    timestamp_sec: float,
) -> dict[str, Any]:
    """Convert a parsed Message.data dict to PlotJuggler flat format.

    Args:
        topic: ROS topic name (e.g., "/imu/data").
        data: The Message.data dict from the parser.
        timestamp_sec: Message timestamp as float seconds.

    Returns:
        Flat dict with "timestamp" key and "{topic}/{field/path}" keys.
    """
    result: dict[str, Any] = {"timestamp": timestamp_sec}
    _flatten_slash(data, topic, result)
    return result


def _flatten_slash(d: dict[str, Any], prefix: str, out: dict[str, Any]) -> None:
    """Recursively flatten a nested dict using "/" separator.

    Skips internal keys ("_"), the header (timestamp is top-level), strings,
    and lists :func:`~resurrector.ingest.ros2msg.row_list_max` rules out.
    """
    for key, value in d.items():
        if key.startswith("_") or key == "header":
            continue
        full_key = f"{prefix}/{key}"
        if isinstance(value, dict):
            _flatten_slash(value, full_key, out)
        elif isinstance(value, list):
            if len(value) <= row_list_max(key) and all(isinstance(v, (int, float)) for v in value):
                for i, v in enumerate(value):
                    out[f"{full_key}/{i}"] = v
        elif isinstance(value, (int, float, bool)):
            out[full_key] = value


def encode_message(topic: str, data: dict[str, Any], timestamp_sec: float) -> str:
    """One message as the JSON text a client receives.

    NaN and infinity become ``null``. ``json.dumps`` would write them as
    ``NaN``, which isn't JSON: a browser's ``JSON.parse`` rejects the whole
    message, so one unused effort field hid a robot's every joint.
    """
    flat = flatten_to_plotjuggler(topic, data, timestamp_sec)
    try:
        return json.dumps(flat, allow_nan=False)
    except ValueError:
        return json.dumps({
            k: None if isinstance(v, float) and not math.isfinite(v) else v
            for k, v in flat.items()
        })


def stream_note(data: dict[str, Any]) -> str:
    """What the JSON stream leaves out of a message like ``data``, or "".

    For people: the server logs it once per topic and the viewer shows it
    under the topic's name. ``data`` is one message, so a list that is empty
    in it isn't named.
    """
    if data.get("_unparsed"):
        return "Can't be decoded, so there is nothing to plot."
    if data.get("_parse_error"):
        return "No message has decoded so far, so there is nothing to plot."
    body = {k: v for k, v in data.items() if k != "header"}
    missing = [f"{name} ({what.split(':')[0].split(' with ')[0]})"
               for name, (_, what) in left_out(body).items()]
    note = f"Left out: {', '.join(missing[:6])}{' ...' if len(missing) > 6 else ''}." if missing else ""
    if len(flatten_to_plotjuggler("", data, 0.0)) == 1:
        note = f"No numbers to plot. {note}".strip()
    return note


def encode_status_message(
    mode: str,
    state: str,
    speed: float = 1.0,
    timestamp_sec: float = 0.0,
    progress: float = 0.0,
    **extra: Any,
) -> dict[str, Any]:
    """Encode a server status message."""
    return {
        "type": "status",
        "mode": mode,
        "state": state,
        "speed": speed,
        "timestamp": timestamp_sec,
        "progress": progress,
        **extra,
    }


def encode_topics_message(
    topics: list[dict[str, Any]],
) -> dict[str, Any]:
    """Encode a topic discovery message."""
    return {
        "type": "topics",
        "available": topics,
    }


def encode_dropped_message(dropped: dict[str, int], total: int) -> dict[str, Any]:
    """Messages this client was too slow to receive since the last such note."""
    return {
        "type": "dropped",
        "count": sum(dropped.values()),
        "total": total,
        "topics": dropped,
    }
