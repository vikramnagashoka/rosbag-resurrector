"""'Ask your bag' — grounded time-range explanation (v0.7 — Feature B).

The wedge is deliberately NOT open-ended chat. It's one bounded operation:
**"explain what happened in this time window"**. The user brushes a range on
a plot; the tool gathers *real facts* from the bag for that window and turns
them into a narrative.

The non-negotiable design rule: **the narrative may only state facts that were
queried from the bag.** We never hand a model the raw bag and ask it to
free-associate. Instead:

1. ``gather_evidence`` runs deterministic queries (per-topic activity in the
   window, health issues overlapping it, drops/gaps) and returns a structured
   fact base. Pure, no network, fully testable.
2. The narrative is generated *from that fact base*:
   - ``summarize_rule_based`` — a deterministic template summary. Always
     available, always grounded, no dependencies. This is the floor.
   - When the ``[copilot]`` extra (anthropic) is installed and a key is
     present, the same evidence is handed to the model with strict
     "only use these facts" instructions for a more fluent narrative. The
     evidence is all that leaves the machine: no messages, no images, and
     the bag's file name rather than its path.

Either way the returned result carries the raw ``evidence`` so the UI can show
the citations behind every claim. If the model can't write the narrative, the
user still gets a correct (if drier) answer, and ``ExplainResult.note`` says why.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from resurrector.core.bag_text import length_text, rate_text, rates_apart, short_repr, time_text, window_text
from resurrector.core.capabilities import load_extra
from resurrector.core.exceptions import DamagedBagError, InvalidTimeWindowError, bag_problem
from resurrector.core.units import sec_to_ns

logger = logging.getLogger("resurrector.core.copilot")

# Model used when the anthropic SDK + key are available.
_DEFAULT_MODEL = "claude-sonnet-4-6"

# Someone is waiting on the panel or the command; the SDK's own limit is 10 minutes, tried three times.
_LLM_TIMEOUT_SEC = 60.0


@dataclass
class ExplainResult:
    """A grounded explanation of a time window."""
    narrative: str
    source: str  # "llm" | "rule_based"
    start_sec: float
    end_sec: float
    evidence: dict[str, Any] = field(default_factory=dict)
    note: str | None = None  # why there's no AI narrative although one was due, or what the AI one doesn't say

    __repr__ = short_repr

    def to_dict(self) -> dict[str, Any]:
        return {
            "narrative": self.narrative,
            "source": self.source,
            "note": self.note,
            "start_sec": self.start_sec,
            "end_sec": self.end_sec,
            "evidence": self.evidence,
        }


def gather_evidence(
    bag_path: str | Path,
    start_sec: float,
    end_sec: float,
) -> dict[str, Any]:
    """Collect grounded facts about ``[start_sec, end_sec]`` (relative to bag start).

    Pure: opens the bag, runs deterministic queries, returns a JSON-able fact
    base. No LLM. The facts:

    - ``window``: the requested + clamped bounds
    - ``topics``: what each topic did in the window, see :func:`window_activity`
    - ``health_issues``: health findings whose time range overlaps the window, errors first,
      with ``start_sec`` (seconds into the bag) for those that have a time
    - ``health_note``: only when health couldn't be checked, why
    - ``bag_note``: only for a recording that lacks one of its files, which one: true of the
      whole recording, so not a finding of this window
    - ``totals``: window message count, most/least active topic

    Memory-bounded: per-topic counting streams message timestamps
    (``iter_sizes``, no decoding, so topics of any type count); nothing is
    materialized whole.
    """
    from resurrector.core.bag_frame import BagFrame

    bf = BagFrame(bag_path)
    meta = bf.metadata
    bag_dur = meta.duration_sec

    start_sec, end_sec, win_dur, topic_activity, total_in_window = window_activity(
        bf, start_sec, end_sec,
    )
    for t in topic_activity:
        for key in ("starts_sec", "ends_sec", "silent_from_sec", "silent_for_sec"):
            if key in t:
                t[key] = round(t[key], 6)
        for key in ("rate_in_window_hz", "overall_rate_hz"):
            if t[key] is not None:
                t[key] = float(f"{t[key]:.6g}")

    # Health issues overlapping the window.
    overlapping: list[dict[str, Any]] = []
    health_note = bag_note = None
    try:
        report = bf.health_report()
        for issue in report.issues:
            if issue.check_name == "missing_file":
                bag_note = issue.message
                continue
            s = issue.start_time_sec
            e = issue.end_time_sec
            # An issue with no time range is bag-global → include it, unless
            # it's a topic that recorded nothing: no news about this window.
            if s is None and e is None:
                in_range = issue.severity.value != "info"
            else:
                # Issue times are absolute seconds (bag epoch); the window in the same basis.
                abs_start, abs_stop = (ns / 1e9 for ns in window_ns(meta, start_sec, end_sec))
                iss_s = s if s is not None else abs_start
                iss_e = e if e is not None else abs_stop
                in_range = iss_e >= abs_start and (iss_s < abs_stop or end_sec >= bag_dur)
            if in_range:
                overlapping.append({
                    "check": issue.check_name,
                    "severity": (
                        issue.severity.value
                        if hasattr(issue.severity, "value") else str(issue.severity)
                    ),
                    "topic": issue.topic,
                    "message": issue.message,
                    **({} if s is None else {"start_sec": round(s - meta.start_time_ns / 1e9, 6)}),
                })
        rank = {"critical": 0, "error": 1, "warning": 2}
        overlapping.sort(key=lambda i: rank.get(i["severity"], 3))
    except Exception as e:
        # It reads the whole bag, and this window was read above: say so and go on.
        why = e.what if isinstance(e, DamagedBagError) else bag_problem(e)  # the window needs no other time range
        report, health_note = None, f"Health wasn't checked: that takes the whole bag, and {why}"

    # Flag topics that went quiet: present overall but absent in-window.
    silent_topics = [
        ti.name for ti in meta.topics
        if ti.message_count > 0
        and ti.name not in {t["topic"] for t in topic_activity}
    ]

    return {
        "bag_path": str(bag_path),
        "window": {
            "start_sec": round(start_sec, 6),
            "end_sec": round(end_sec, 6),
            "duration_sec": round(win_dur, 6),
            "bag_duration_sec": round(bag_dur, 6),
        },
        "totals": {
            "messages_in_window": total_in_window,
            "active_topics": len(topic_activity),
            "silent_topics": silent_topics,
        },
        "topics": topic_activity,
        "health_issues": overlapping,
        "health_score": (report.score if report is not None else None),
        **({"health_note": health_note} if health_note else {}),
        **({"bag_note": bag_note} if bag_note else {}),
    }


def window_ns(meta, start_sec: float, end_sec: float) -> tuple[int, int]:
    """The messages of a window as ``start_ns <= t < stop_ns``.

    The rule of :meth:`BagFrame.time_slice` and trim: ``start_sec`` is
    included and ``end_sec`` isn't, so windows that meet share no message,
    except that a window ending at the bag's end keeps the last message.
    """
    start = meta.start_time_ns + sec_to_ns(start_sec)
    stop = meta.start_time_ns + sec_to_ns(end_sec)
    return start, (meta.end_time_ns + 1 if stop >= meta.end_time_ns else stop)


def window_activity(bf, start_sec: float, end_sec: float):
    """What each topic did from ``start_sec`` up to ``end_sec`` of an open bag.

    The window is clamped to the bag; see :func:`window_ns` for its end. Streams message timestamps
    (``iter_sizes``, no decoding), so memory stays bounded and topics of
    any type count. Shared by :func:`gather_evidence` and the agent's
    ``explain_window`` tool.

    Returns:
        ``(start_sec, end_sec, duration_sec, topics, total)``: the clamped
        window, its length, one dict per active topic (most active first),
        and the total message count in the window. A topic has

        - ``count_in_window`` and ``overall_rate_hz``
        - ``rate_in_window_hz``: its messages over the time they cover, from
          the first to one interval past the last. A silence at the window's
          start or end counts, unless the topic starts or ends there: one that
          starts late isn't slow. None in a window of no length.
        - ``starts_sec``, ``ends_sec``: only when its first or last message
          in the bag lies inside the window, two intervals or more from its edge
        - ``silent_from_sec``, ``silent_for_sec``: its longest silence there,
          only when that is a second or more and five of its intervals
    """
    meta = bf.metadata
    bag_dur = meta.duration_sec

    # Clamp the window to the bag.
    start_sec = max(0.0, min(start_sec, bag_dur))
    end_sec = max(start_sec, min(end_sec, bag_dur))
    win_start_ns, win_stop_ns = window_ns(meta, start_sec, end_sec)
    win_dur = end_sec - start_sec

    infos = {ti.name: ti for ti in meta.topics}
    seen: dict[str, list[int]] = {}  # topic -> [messages, latest time, longest silence, when it began, first time]
    for topic, ts, _size in bf._parser.iter_sizes(
        start_time_ns=win_start_ns, end_time_ns=win_stop_ns,
    ):
        if not win_start_ns <= ts < win_stop_ns:
            continue
        state = seen.get(topic)
        if state is None:
            began = infos[topic].first_time_ns
            # Silent since the window began, if the topic had started by then.
            state = seen[topic] = [0, win_start_ns if began is not None and began < win_start_ns else ts, 0, 0, ts]
        state[0] += 1
        if ts > state[1]:
            if ts - state[1] > state[2]:
                state[2:4] = ts - state[1], state[1]
            state[1] = ts

    topic_activity: list[dict[str, Any]] = []
    for ti in meta.topics:
        if ti.name not in seen:
            continue
        count, latest, silence, since, earliest = seen[ti.name]
        interval = bf._parser.usual_interval_ns(ti.name) or 0.0  # an outage elsewhere in the bag isn't part of it
        # Each message counts for the time up to the next one. Without that a
        # 1 Hz topic has two messages in the bag's last second. Half a step of
        # jitter at the window's edges is no silence.
        step = ((latest - earliest) / (count - 1) if count > 1 else 0.0) or interval
        starts, ends = earliest == ti.first_time_ns, latest == ti.last_time_ns
        first, last = win_start_ns, win_stop_ns
        if interval and (starts or earliest - first <= 1.5 * step):
            first = earliest
        if interval and (ends or last - latest <= 1.5 * step):
            last = latest + step
        activity: dict[str, Any] = {
            "topic": ti.name,
            "message_type": ti.types,
            "count_in_window": count,
            "rate_in_window_hz": None,
            "overall_rate_hz": ti.frequency_hz or None,
        }
        if interval and starts and earliest > win_start_ns + 2 * interval:
            activity["starts_sec"] = (earliest - meta.start_time_ns) / 1e9
        if interval and ends and latest + interval < win_stop_ns:
            if latest + 2 * interval < win_stop_ns:
                activity["ends_sec"] = (latest - meta.start_time_ns) / 1e9
        elif win_stop_ns - latest > silence:
            silence, since = win_stop_ns - latest, latest
        if win_dur > 0:
            activity["rate_in_window_hz"] = count * 1e9 / (last - first)
        if interval and silence >= max(1e9, 5 * interval):
            activity["silent_from_sec"] = (since - meta.start_time_ns) / 1e9
            activity["silent_for_sec"] = silence / 1e9
        topic_activity.append(activity)

    topic_activity.sort(key=lambda t: -t["count_in_window"])
    return start_sec, end_sec, win_dur, topic_activity, sum(n for n, *_ in seen.values())


def issue_text(issue: dict[str, Any]) -> str:
    """A health finding of :func:`gather_evidence` with when it happened. Those
    about a whole topic, and how late it starts, say so themselves."""
    timed = issue["check"] in ("time_gaps", "timestamp_ordering", "message_rate_stability", "message_size_anomalies")
    at = issue.get("start_sec")
    return issue["message"] + (f", at {time_text(at)}" if timed and at is not None and ", from " not in issue["message"] else "")


def _in_this_window(topics: list[dict[str, Any]], window: dict[str, float]) -> list[str]:
    """A line for each topic that started, stopped, went quiet or slowed down
    in the window, at most three of a kind."""
    def well_inside(t: dict[str, Any], away: float) -> bool:
        return away >= max(0.5, 5 / t["overall_rate_hz"])

    def slow(t: dict[str, Any]) -> bool:
        rate, usual = t["rate_in_window_hz"], t["overall_rate_hz"]
        if not usual or rate is None:
            return False
        # A silence is named as one; is the topic slow outside of it too?
        there = t["count_in_window"] / rate if rate else 0.0
        return t["count_in_window"] < 0.5 * usual * (there - t.get("silent_for_sec", 0.0))

    silent = sorted((t for t in topics if "silent_for_sec" in t), key=lambda t: -t["silent_for_sec"])
    kinds = [
        ([f"{t['topic']} starts at {time_text(t['starts_sec'])}; it has no messages before that."
          for t in topics if "starts_sec" in t and well_inside(t, t["starts_sec"] - window["start_sec"])], "start in this window"),
        ([f"⚠ {t['topic']} ends at {time_text(t['ends_sec'])}; it has no messages after that."
          for t in topics if "ends_sec" in t and well_inside(t, window["end_sec"] - t["ends_sec"])], "end in this window"),
        ([f"⚠ {t['topic']} was silent for {time_text(t['silent_for_sec'])}, from {time_text(t['silent_from_sec'])}."
          for t in silent], "went silent for a second or more"),
        (["⚠ {} ran at {} Hz here vs {} Hz overall".format(
            t['topic'], *rates_apart(t['rate_in_window_hz'], t['overall_rate_hz'])) + " — a slowdown in this window."
          for t in topics if slow(t)], "ran at under half their overall rate here"),
    ]
    lines = []
    for found, what in kinds:
        lines += found[:3]
        if len(found) > 3:
            lines.append(f"{'⚠ ' if found[0].startswith('⚠') else ''}{len(found) - 3} more {what}.")
    return lines


def _counted(n: int, noun: str) -> str:
    return f"{n:,} {noun}{'' if n == 1 else 's'}"


def summarize_rule_based(evidence: dict[str, Any]) -> str:
    """Deterministic, fully-grounded narrative built from the evidence dict.

    The floor that's always available — no LLM, no network. Every sentence is
    a direct restatement of a queried fact.
    """
    w = evidence["window"]
    totals = evidence["totals"]
    lines = [
        f"In the window {window_text(w)} "
        f"({time_text(w['duration_sec'], w['duration_sec'])} of a {length_text(w['bag_duration_sec'])} bag), "
        f"{_counted(totals['messages_in_window'], 'message')} "
        f"{'was' if totals['messages_in_window'] == 1 else 'were'} recorded across "
        f"{_counted(totals['active_topics'], 'topic')}."
    ]

    topics = evidence["topics"]
    if topics:
        top = topics[0]
        rate = top["rate_in_window_hz"]
        lines.append(
            f"Most active: {top['topic']} ({_counted(top['count_in_window'], 'msg')}"
            + ("" if rate is None else f", {rate_text(rate)} Hz") + ")."
        )
        lines += _in_this_window(topics, w)

    if totals["silent_topics"]:
        st = totals["silent_topics"]
        lines.append(
            f"Silent in this window (no messages): "
            f"{', '.join(st[:5])}{f' and {len(st) - 5} more' if len(st) > 5 else ''}."
        )

    issues = evidence["health_issues"]
    if issues:
        lines.append(f"{_counted(len(issues), 'health finding')} in this window:")
        for iss in issues[:5]:
            topic_str = f" [{iss['topic']}]" if iss.get("topic") else ""
            lines.append(f"  - {iss['severity'].upper()} {iss['check']}{topic_str}: {issue_text(iss)}")
        if len(issues) > 5:
            lines.append(f"  - and {len(issues) - 5} more")
    else:
        lines.append(evidence.get("health_note") or "No health findings overlap this window.")
    if evidence.get("bag_note"):
        lines.append(evidence["bag_note"])

    return "\n".join(lines)


class _NoNarrative(Exception):
    """The model answered without a narrative; the message says why."""


def _llm_narrative(evidence: dict[str, Any], model: str, client: Any = None) -> tuple[str, str | None]:
    """Ask the model to narrate the window using ONLY the provided evidence.

    Returns the narrative and, when it's cut short, a note that says so.
    Raises MissingExtraError if anthropic isn't installed and no client is
    injected, _NoNarrative if the answer holds no narrative, and the SDK's
    errors.
    """
    if client is None:
        anthropic = load_extra("anthropic", "copilot", "The AI summary", "the anthropic SDK")
        client = anthropic.Anthropic(timeout=_LLM_TIMEOUT_SEC, max_retries=1)

    import json as _json
    system = (
        "You are a robotics data analyst. You will be given a JSON 'evidence' "
        "object describing what was recorded in a time window of a ROS 2 bag. "
        "Write a concise (3-6 sentence) explanation of what happened in this "
        "window for an engineer debugging the run. STRICT RULE: only state "
        "facts present in the evidence JSON. Do not invent topics, rates, "
        "causes, or events that aren't in the data. If the evidence is "
        "insufficient to explain a cause, say so. Reference concrete numbers "
        "(rates, counts, topic names) from the evidence."
    )
    # A path names the user, the machine or the customer; the file name is enough here.
    sent = {**evidence, "bag_path": Path(evidence["bag_path"]).name}
    folder = str(Path(evidence["bag_path"]).parent)
    if sent.get("health_note") and folder not in ("", ".", "/"):
        sent["health_note"] = sent["health_note"].replace(folder + os.sep, "")
    user = (
        "Evidence JSON:\n```json\n"
        + _json.dumps(sent, indent=2)
        + "\n```\nExplain this window, grounded only in the evidence above."
    )
    resp = client.messages.create(
        model=model,
        max_tokens=600,
        system=system,
        messages=[{"role": "user", "content": user}],
    )
    stop = getattr(resp, "stop_reason", None)
    if stop == "refusal":  # HTTP 200; any text that came with it is no summary
        raise _NoNarrative(f"{model} declined to write one for this window.")
    # Anthropic returns a list of content blocks; concatenate text blocks.
    parts = []
    for block in resp.content:
        text = getattr(block, "text", None)
        if text:
            parts.append(text)
    narrative = "".join(parts).strip()
    if not narrative:
        raise _NoNarrative(f"{model} sent an empty answer.")
    return narrative, ("The AI summary is cut off: it reached its length limit." if stop == "max_tokens" else None)


def _llm_problem(e: Exception, model: str) -> str:
    """Why there's no AI narrative and what to do, without the API key."""
    if isinstance(e, (ImportError, _NoNarrative)):
        return str(e)
    try:
        import anthropic
    except ImportError:  # an injected client
        return f"the request failed ({type(e).__name__})."
    # Most specific first: each is a subclass of one below it.
    if isinstance(e, anthropic.AuthenticationError):
        return "Anthropic didn't accept the API key. Check ANTHROPIC_API_KEY."
    if isinstance(e, anthropic.PermissionDeniedError):
        return f"this API key isn't allowed to use {model}."
    if isinstance(e, anthropic.NotFoundError):
        return f"{model} isn't available to this API key."
    if isinstance(e, anthropic.RateLimitError):
        return "your Anthropic rate limit is used up for now. Try again in a minute."
    if isinstance(e, anthropic.APIStatusError):
        if e.status_code >= 500:
            return f"Anthropic's API has a problem (HTTP {e.status_code}). Try again in a few minutes."
        body = e.body if isinstance(e.body, dict) else {}
        said = (body.get("error") or {}).get("message") if isinstance(body.get("error"), dict) else None
        return f"Anthropic refused the request (HTTP {e.status_code})" + (f": {said}" if said else ".")
    if isinstance(e, anthropic.APITimeoutError):
        return f"Anthropic's API didn't answer within {_LLM_TIMEOUT_SEC:.0f} s."
    if isinstance(e, anthropic.APIConnectionError):
        return "Anthropic's API couldn't be reached. Check the internet connection."
    if isinstance(e, (TypeError, anthropic.AnthropicError)) and not os.environ.get("ANTHROPIC_API_KEY"):
        return "set ANTHROPIC_API_KEY to your Anthropic API key."  # the SDK's own error is about headers
    return f"the request failed ({type(e).__name__})."


def explain_time_range(
    bag_path: str | Path,
    start_sec: float,
    end_sec: float,
    use_llm: bool | None = None,
    model: str = _DEFAULT_MODEL,
    client: Any = None,
) -> ExplainResult:
    """Explain a time window, grounded in queried evidence.

    Gathers evidence, then narrates it: by a Claude model, or by the
    deterministic rule-based summary. The result always includes the raw
    evidence.

    Args:
        use_llm: None (the default) uses the model when it's set up
            (anthropic installed and ``ANTHROPIC_API_KEY`` set, or an
            injected ``client``). True asks for it: when it isn't set up,
            ``note`` says what's missing. False never uses it.

    Whenever the model was due and the narrative is rule-based all the same
    (not set up, no connection, a rejected key, a refusal), ``note`` says why.
    Beside the model's narrative it says what the evidence lacks: health that
    couldn't be checked, a file the recording is missing.

    Raises:
        InvalidTimeWindowError: the window ends at or before its start, or
            holds no part of the bag: it has no rates and no story. One that
            runs past the bag is cut to it.
    """
    from resurrector.core.bag_frame import BagFrame

    duration = BagFrame(bag_path).metadata.duration_sec
    lo, hi = max(start_sec, 0.0), min(end_sec, duration)  # NaN stays NaN and fails both tests
    # A bag of one message has no length; any window that covers it is fine.
    if not (lo < hi or (duration == 0 and lo <= hi)):
        raise InvalidTimeWindowError(start_sec, end_sec, duration)
    evidence = gather_evidence(bag_path, start_sec, end_sec)

    if use_llm is None:
        use_llm = client is not None or (bool(os.environ.get("ANTHROPIC_API_KEY")) and _sdk_installed())
    narrative, source, note = None, "rule_based", None
    if use_llm:
        try:
            narrative, note = _llm_narrative(evidence, model=model, client=client)
            source = "llm"
        except Exception as e:
            note = f"No AI summary: {_llm_problem(e, model)}"
            logger.warning(note)

    if source == "llm":  # the rule-based summary has these in it
        note = " ".join(filter(None, (note, evidence.get("health_note"), evidence.get("bag_note")))) or None

    return ExplainResult(
        narrative=summarize_rule_based(evidence) if narrative is None else narrative,
        source=source,
        start_sec=evidence["window"]["start_sec"],
        end_sec=evidence["window"]["end_sec"],
        evidence=evidence,
        note=note,
    )


def _sdk_installed() -> bool:
    from importlib.util import find_spec
    return find_spec("anthropic") is not None
