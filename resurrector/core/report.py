"""Incident Report Generator (v0.7.1 — demand-validated from outreach).

Brush a bad time window (or pick an anomaly), generate a single shareable
report: the grounded evidence from the copilot, the health findings in that
window, a self-contained activity chart, an optional camera thumbnail, an
optional diff against a known-good baseline, and a probable-cause verdict.

Design goals:
- **Self-contained output.** One HTML file — inline CSS, inline SVG, base64
  images. No external assets, no JS. It survives being dropped into a Slack
  message, a GitHub issue, or an email attachment. That portability is the
  whole point: every shared report carries attribution and travels on its own.
- **Composition, not new analysis.** Everything here is assembled from
  primitives that already exist (copilot evidence, health, bag diff). This
  module is a renderer, not an analyzer.

Two render targets: HTML (the shareable artifact) and Markdown (for pasting
into issue trackers / PR descriptions).
"""

from __future__ import annotations

import base64
import html as _html
import io
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np

from resurrector.core.bag_text import length_text, rate_text, short_names, short_repr, time_text, window_text
from resurrector.core.copilot import explain_time_range, issue_text
from resurrector.core.exceptions import ResurrectorError, UnreadableBagError
from resurrector.core.small_file import write_whole


@dataclass
class IncidentReportResult:
    """Outcome of generating a report."""
    content: str
    format: str  # "html" | "md"
    probable_cause: str  # how sure: "known" | "likely" | "unknown" (sections["probable_cause_text"] is the cause)
    output_path: str | None = None
    sections: dict[str, Any] = field(default_factory=dict)

    __repr__ = short_repr


# ---------------------------------------------------------------------------
# Assembly
# ---------------------------------------------------------------------------


def _probable_cause(evidence: dict[str, Any]) -> tuple[str, list[str]]:
    """Classify the window. 'known' if any error-severity health finding,
    'likely' if warnings, else 'unknown'. Returns (verdict, reasons)."""
    issues = evidence.get("health_issues", [])
    errors = [i for i in issues if i.get("severity") == "error"]
    warnings = [i for i in issues if i.get("severity") == "warning"]
    if errors:
        return "known", [f"{i['check']}: {issue_text(i)}" for i in errors]
    if warnings:
        return "likely", [f"{i['check']}: {issue_text(i)}" for i in warnings]
    return "unknown", []


def _cause_text(evidence: dict[str, Any]) -> str | None:
    """The finding the verdict rests on, in words: the first error in the window, else the first warning."""
    issues = evidence.get("health_issues", [])
    for severity in ("error", "warning"):
        found = [i for i in issues if i.get("severity") == severity]
        if found:
            first = found[0]
            text = (f"{first['topic']}: " if first.get("topic") else "") + issue_text(first)
            more = len(found) - 1
            return text + (f", and {more} more {severity}{'s' if more > 1 else ''}" if more else "")
    return None


def _camera_frame(bag_path: str | Path, start_sec: float, end_sec: float) -> tuple[str, float, np.ndarray] | None:
    """Topic, time and pixels of the frame nearest the middle of the window,
    from whichever camera has it, or None when none in the window can be read."""
    from resurrector.core.bag_frame import BagFrame

    bf = BagFrame(bag_path)
    cameras = [t.name for t in bf.metadata.topics if bf[t.name].is_image_topic]
    mid = (start_sec + end_sec) / 2
    reach = 0.1  # widened until a frame is found, so a long window isn't read for one picture
    while cameras:
        lo, hi = max(start_sec, mid - reach), min(end_sec, mid + reach)
        part, best = bf.time_slice(lo, hi), None
        for name in list(cameras):
            try:
                for t_ns, pixels in part[name].iter_images():
                    at = (t_ns - bf.metadata.start_time_ns) / 1e9
                    if best is None or abs(at - mid) < abs(best[1] - mid):
                        best = name, at, pixels
            except ResurrectorError:  # an encoding or a type that can't be read
                cameras.remove(name)
        if best or (lo, hi) == (start_sec, end_sec):
            return best
        reach *= 4
    return None


def _thumbnail(pixels: np.ndarray) -> str:
    """A small PNG of a decoded frame as a ``data:`` URI."""
    from PIL import Image

    from resurrector.ingest.images import to_display

    im = Image.fromarray(to_display(pixels))
    im.thumbnail((320, 240))
    buf = io.BytesIO()
    im.save(buf, format="PNG")
    return "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode("ascii")


def build_incident_report(
    bag_path: str | Path,
    start_sec: float,
    end_sec: float,
    *,
    baseline_bag: str | Path | None = None,
    use_llm: bool | None = False,
    include_thumbnail: bool = True,
) -> dict[str, Any]:
    """Assemble all report sections from existing primitives. Pure data.

    ``use_llm`` as in :func:`explain_time_range`, but off by default.
    """
    explain = explain_time_range(bag_path, start_sec, end_sec, use_llm=use_llm)
    evidence = explain.evidence
    verdict, reasons = _probable_cause(evidence)

    diff_data = diff_note = None
    if baseline_bag is not None:
        from resurrector.core.bag_diff import diff_bags
        # Baseline = A (good), candidate = B (the incident bag).
        try:
            diff_data = diff_bags(baseline_bag, bag_path).to_dict()
        except UnreadableBagError as e:  # damaged outside the window, or a file is missing: the rest of the report stands
            diff_note = f"Not compared with the baseline {baseline_bag}. {e}"

    frame = _camera_frame(bag_path, explain.start_sec, explain.end_sec) if include_thumbnail else None

    return {
        "bag_path": str(bag_path),
        "narrative": explain.narrative,
        "narrative_source": explain.source,
        "narrative_note": explain.note,
        "window": evidence.get("window", {}),
        "totals": evidence.get("totals", {}),
        "topics": evidence.get("topics", []),
        "health_issues": evidence.get("health_issues", []),
        "health_score": evidence.get("health_score"),
        "health_note": evidence.get("health_note"),
        "probable_cause": verdict,  # how sure; the cause itself is probable_cause_text
        "probable_cause_text": _cause_text(evidence),
        "probable_cause_reasons": reasons,
        "diff": diff_data,
        "diff_note": diff_note,
        "camera_frame": {"topic": frame[0], "time_sec": round(frame[1], 6)} if frame else None,
        "thumbnail": _thumbnail(frame[2]) if frame else None,
    }


# ---------------------------------------------------------------------------
# Activity chart (self-contained inline SVG — no JS, no deps)
# ---------------------------------------------------------------------------


def _hz(rate: float | None) -> str:
    """A rate, or a dash for a window too short to have one."""
    return "—" if rate is None else f"{rate_text(rate)} Hz"


def _window_rate(topic: dict[str, Any], window: dict[str, float]) -> str:
    """A topic's rate in the window, and the part of it that rate is for."""
    part = [f"{word} {time_text(topic[key], window['duration_sec'])}" for word, key in (("from", "starts_sec"), ("until", "ends_sec")) if key in topic]
    return _hz(topic["rate_in_window_hz"]) + (f" ({', '.join(part)})" if part else "")


def _activity_svg(topics: list[dict[str, Any]], width: int = 520) -> str:
    """Horizontal bar chart of per-topic in-window message counts."""
    if not topics:
        return "<p style='color:#8b949e'>No topic activity in this window.</p>"
    rows = topics[:12]
    max_count = max((t["count_in_window"] for t in rows), default=1) or 1
    bar_h, gap, label_w = 18, 8, 200
    counts = [f"{t['count_in_window']:,} ({_hz(t['rate_in_window_hz'])})" for t in rows]
    # The longest bar's own count still fits after it, at 6.7 px a character.
    chart_w = width - label_w - 6 - int(6.7 * max(map(len, counts))) - 1
    height = len(rows) * (bar_h + gap) + gap
    parts = [f"<svg width='{width}' height='{height}' xmlns='http://www.w3.org/2000/svg' font-family='monospace' font-size='11'>"]
    y = gap
    for t, count in zip(rows, counts):
        w = max(1, int(chart_w * t["count_in_window"] / max_count))
        # 28 characters fit. Names that are alike differ at the end.
        name = t["topic"] if len(t["topic"]) <= 28 else "…" + t["topic"][-27:]
        parts.append(
            f"<text x='0' y='{y + bar_h - 5}' fill='#8b949e'>{_html.escape(name)}</text>"
            f"<rect x='{label_w}' y='{y}' width='{w}' height='{bar_h}' fill='#1f6feb' rx='2'/>"
            f"<text x='{label_w + w + 6}' y='{y + bar_h - 5}' fill='#e1e4e8'>{count}</text>"
        )
        y += bar_h + gap
    parts.append("</svg>")
    if len(topics) > len(rows):
        parts.append(f"<p class='meta'>{len(rows)} of {len(topics)} topics. The table has all.</p>")
    return "".join(parts)


# ---------------------------------------------------------------------------
# Renderers
# ---------------------------------------------------------------------------


_CAUSE_BADGE = {
    "known": ("#f85149", "CERTAINTY: KNOWN"),
    "likely": ("#d29922", "CERTAINTY: LIKELY"),
    "unknown": ("#8b949e", "CERTAINTY: UNKNOWN"),
}


DIFF_CAP = 30  # names per list in "Diff vs baseline"; `resurrector diff` has all of them


def _diff_lines(d: dict[str, Any]) -> list[tuple[str, str]]:
    """What the baseline diff counted, by name: ("Added", "/imu/data, /tf"), ..., one pair per changed topic."""
    def some(items: list[str]) -> str:
        more = len(items) - DIFF_CAP
        return ", ".join(items[:DIFF_CAP]) + (f", and {more} more" if more > 0 else "")

    out = [(title, some(d[key])) for title, key in (("Added", "topics_added"), ("Removed", "topics_removed")) if d[key]]
    changes = d["topic_changes"]
    out += [("Changed", f"{c['topic']}: {c['detail']}") for c in changes[:DIFF_CAP]]
    if len(changes) > DIFF_CAP:
        out.append(("Changed", f"and {len(changes) - DIFF_CAP} more (`resurrector diff` lists them all)"))
    return out


_SOURCE = {"llm": "AI narrative", "rule_based": "rule-based"}


def probable_cause(data: dict[str, Any]) -> str:
    """The finding the report rests on, or why there is none, in words."""
    if data.get("probable_cause_text"):
        return data["probable_cause_text"]
    return "none found; " + ("health wasn't checked" if data.get("health_note") else "no health finding overlaps this window")


def _bag_names(data: dict[str, Any]) -> tuple[str, str]:
    """What to call the bag and its baseline, which often share a file name."""
    bag, baseline = data["bag_path"], (data.get("diff") or {}).get("bag_a", data["bag_path"])
    names = short_names((bag, baseline))
    return names[bag], names[baseline]


def _no_findings(data: dict[str, Any]) -> str:
    return data.get("health_note") or "No health findings overlap this window."


def render_html(data: dict[str, Any]) -> str:
    e = _html.escape
    win = data["window"]
    bag, baseline = _bag_names(data)
    color, label = _CAUSE_BADGE[data["probable_cause"]]

    topic_rows = "".join(
        f"<tr><td style='font-family:monospace;color:#58a6ff'>{e(t['topic'])}</td>"
        f"<td style='text-align:right'>{t['count_in_window']:,}</td>"
        f"<td style='text-align:right'>{_window_rate(t, win)}</td>"
        f"<td style='text-align:right;color:#8b949e'>"
        f"{_hz(t.get('overall_rate_hz'))}</td></tr>"
        for t in data["topics"]
    )

    health_rows = "".join(
        f"<li><strong style='color:"
        f"{'#f85149' if h['severity']=='error' else '#d29922'}'>{e(h['severity'].upper())}</strong> "
        f"{e(h['check'])}{(' [' + e(h['topic']) + ']') if h.get('topic') else ''}: {e(issue_text(h))}</li>"
        for h in data["health_issues"]
    ) or f"<li style='color:#8b949e'>{e(_no_findings(data))}</li>"

    reasons_html = ""
    if data["probable_cause_reasons"]:
        items = "".join(f"<li>{e(r)}</li>" for r in data["probable_cause_reasons"])
        reasons_html = f"<ul>{items}</ul>"

    note_html = f"<p class='meta'>{e(data['narrative_note'])}</p>\n" if data.get("narrative_note") else ""

    thumb_html = ""
    if frame := data.get("camera_frame"):
        thumb_html = (
            f"<h3>Camera frame</h3><p class='meta'>{e(frame['topic'])} at {time_text(frame['time_sec'], win['duration_sec'])}</p>"
            f"<img src='{data['thumbnail']}' style='max-width:320px;border:1px solid #30363d;border-radius:6px'/>"
        )

    diff_html = f"<h3>Diff vs baseline</h3><p>{e(data['diff_note'])}</p>" if data.get("diff_note") else ""
    if data.get("diff"):
        d = data["diff"]
        s = d["summary"]
        diff_html = (
            f"<h3>Diff vs baseline {e(baseline)}</h3>"
            f"<p>{s['topics_added']} topic(s) added, {s['topics_removed']} removed, "
            f"{s['topic_changes']} changed. "
            f"Duration {d['duration_delta_sec']:+.2f}s, "
            f"messages {d['message_count_delta']:+,}.</p>"
        )
        if named := _diff_lines(d):
            diff_html += "<ul>" + "".join(f"<li><strong>{k}</strong> {e(v)}</li>" for k, v in named) + "</ul>"

    return f"""<!doctype html>
<html><head><meta charset="utf-8"><title>Incident Report — {e(bag)}</title>
<style>
body{{background:#0d1117;color:#e1e4e8;font-family:-apple-system,system-ui,sans-serif;max-width:780px;margin:32px auto;padding:0 16px;line-height:1.5}}
h1{{font-size:22px}} h3{{font-size:15px;color:#e1e4e8;margin-top:24px}}
.badge{{display:inline-block;padding:4px 12px;border-radius:12px;font-size:12px;font-weight:600;color:#fff;background:{color}}}
.meta{{color:#8b949e;font-size:13px}}
.card{{background:#161b22;border:1px solid #30363d;border-radius:8px;padding:16px;margin:12px 0}}
table{{width:100%;border-collapse:collapse;font-size:13px}}
th{{text-align:left;color:#8b949e;font-weight:500;padding:4px 8px}} td{{padding:4px 8px;border-top:1px solid #21262d}}
.narrative,.meta,h3,p,li,td:first-child{{overflow-wrap:anywhere}}
.narrative{{white-space:pre-wrap;background:#0d1117;border:1px solid #30363d;border-radius:8px;padding:14px}}
footer{{color:#6e7681;font-size:12px;margin-top:28px;border-top:1px solid #21262d;padding-top:12px}}
a{{color:#58a6ff}}
</style></head><body>
<h1>Incident Report</h1>
<p class="meta">{e(bag)} &middot; window {window_text(win)}
of {length_text(win['bag_duration_sec'])} &middot; health score {data.get('health_score') if data.get('health_score') is not None else '—'}</p>
<p><strong>Probable cause:</strong> {e(probable_cause(data))} <span class="badge">{label}</span></p>
{reasons_html}
<div class="card"><h3 style="margin-top:0">Summary <span class="meta">({_SOURCE[data['narrative_source']]})</span></h3>
{note_html}<div class="narrative">{e(data['narrative'])}</div></div>
<h3>Topic activity in window</h3>
{_activity_svg(data['topics'])}
<table><thead><tr><th>Topic</th><th style="text-align:right">Count</th><th style="text-align:right">Rate (window)</th><th style="text-align:right">Rate (overall)</th></tr></thead>
<tbody>{topic_rows}</tbody></table>
<h3>Health findings</h3><ul>{health_rows}</ul>
{diff_html}
{thumb_html}
<footer>Generated by <a href="https://github.com/vikramnagashoka/rosbag-resurrector">RosBag Resurrector</a> — <code>resurrector report</code></footer>
</body></html>"""


def render_markdown(data: dict[str, Any]) -> str:
    win = data["window"]
    bag, baseline = _bag_names(data)
    _, label = _CAUSE_BADGE[data["probable_cause"]]
    lines = [
        f"# Incident Report — {bag}",
        "",
        f"**Window:** {window_text(win)} "
        f"of {length_text(win['bag_duration_sec'])}  |  "
        f"**Health score:** {data.get('health_score') if data.get('health_score') is not None else '—'}",
        "",
        f"**Probable cause:** {probable_cause(data)} ({label.lower()})",
    ]
    for r in data["probable_cause_reasons"]:
        lines.append(f"- {r}")
    lines += ["", f"## Summary ({_SOURCE[data['narrative_source']]})", ""]
    if data.get("narrative_note"):
        lines += [f"*{data['narrative_note']}*", ""]
    lines += [data["narrative"], ""]
    lines += ["## Topic activity in window", "", "| Topic | Count | Rate (window) | Rate (overall) |", "|---|---:|---:|---:|"]
    for t in data["topics"]:
        lines.append(f"| `{t['topic']}` | {t['count_in_window']:,} | {_window_rate(t, win)} | {_hz(t.get('overall_rate_hz'))} |")
    lines += ["", "## Health findings", ""]
    if data["health_issues"]:
        for h in data["health_issues"]:
            topic = f" [{h['topic']}]" if h.get("topic") else ""
            lines.append(f"- **{h['severity'].upper()}** {h['check']}{topic}: {issue_text(h)}")
    else:
        lines.append(f"- {_no_findings(data)}")
    if data.get("diff_note"):
        lines += ["", "## Diff vs baseline", "", data["diff_note"]]
    if data.get("diff"):
        d = data["diff"]; s = d["summary"]
        lines += ["", f"## Diff vs baseline {baseline}", "",
                  f"{s['topics_added']} added, {s['topics_removed']} removed, "
                  f"{s['topic_changes']} changed; duration {d['duration_delta_sec']:+.2f}s, "
                  f"messages {d['message_count_delta']:+,}."]
        if named := _diff_lines(d):
            lines += ["", *(f"- **{k}** {v}" for k, v in named)]
    lines += ["", "---", "*Generated by [RosBag Resurrector](https://github.com/vikramnagashoka/rosbag-resurrector) — `resurrector report`*"]
    return "\n".join(lines)


def generate_incident_report(
    bag_path: str | Path,
    start_sec: float,
    end_sec: float,
    *,
    output_path: str | Path | None = None,
    fmt: str = "html",
    baseline_bag: str | Path | None = None,
    use_llm: bool | None = False,
    include_thumbnail: bool = True,
) -> IncidentReportResult:
    """Build + render an incident report. Writes to ``output_path`` if given,
    in place of a file that is there."""
    if fmt not in ("html", "md"):
        raise ValueError("fmt must be 'html' or 'md'")
    if output_path is not None:
        from resurrector.core.export import refuse_to_overwrite_source

        refuse_to_overwrite_source(output_path, *filter(None, (bag_path, baseline_bag)))
    data = build_incident_report(
        bag_path, start_sec, end_sec,
        baseline_bag=baseline_bag, use_llm=use_llm,
        include_thumbnail=include_thumbnail,
    )
    content = render_html(data) if fmt == "html" else render_markdown(data)
    out = None
    if output_path is not None:
        out = str(write_whole(output_path, content))
    return IncidentReportResult(
        content=content, format=fmt,
        probable_cause=data["probable_cause"],
        output_path=out, sections=data,
    )
