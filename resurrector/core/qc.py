"""Bag-side QC tool (v0.6.0 — Sub-feature B.3).

Upstream-side data quality checks for ROS 2 bag files. Complements
``lerobot-doctor`` (which works on already-converted LeRobot datasets)
by catching problems before conversion / training. Distinct lane.

Two surfaces:

- **Single-bag QC** — wraps `bf.health_report()` plus a few extra
  checks (filename plausibility, file age, etc.). One bag at a time.

- **Fleet QC** — N bags treated as a logical campaign. Detects:
  - **Schema drift**: same topic name, different message_type or
    schema_data across bags
  - **Topic-set divergence**: bag A has /topic_x but bag B doesn't
  - **Rate anomaly**: same topic at very different frequencies
    (>50% deviation from the median)
  - **Coverage**: total time covered, time gaps between bags,
    overlapping time ranges

Output is a :class:`QCReport` dict-of-issues that can be rendered as
a console table OR serialized as JSON for CI use.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Literal, Sequence

from resurrector.core.bag_frame import BagFrame
from resurrector.core.bag_text import length_text, no_rate_text, rate_text, rates_apart, short_names, short_repr
from resurrector.core.contract import most_have_a_typical_rate
from resurrector.core.exceptions import bag_problem
from resurrector.core.export_listing import some
from resurrector.core.paths import user_path
from resurrector.ingest.health_check import HealthConfig, HealthIssue
from resurrector.ingest.parser import parse_bag
from resurrector.ingest.scanner import _log_unreadable, bags_at, is_bag_path


Severity = Literal["info", "warning", "error"]


@dataclass
class QCIssue:
    """A single QC finding on a bag or across bags."""
    severity: Severity
    code: str  # short machine-readable identifier
    bag: str | None  # bag path; None for cross-bag issues
    topic: str | None  # topic name; None if not topic-specific
    message: str  # human-readable detail

    def to_dict(self) -> dict[str, Any]:
        return {
            "severity": self.severity,
            "code": self.code,
            "bag": self.bag,
            "topic": self.topic,
            "message": self.message,
        }


@dataclass
class BagQCResult:
    """Per-bag QC summary."""
    bag_path: str
    health_score: int
    duration_sec: float
    message_count: int
    n_topics: int
    issues: list[QCIssue] = field(default_factory=list)
    # The same with one line per topic and check, for the console: a topic
    # with 80 gaps has 80 issues.
    lines: list[QCIssue] = field(default_factory=list, repr=False)

    __repr__ = short_repr

    def __post_init__(self) -> None:
        self.lines = self.lines or list(self.issues)

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_path": self.bag_path,
            "health_score": self.health_score,
            "duration_sec": self.duration_sec,
            "message_count": self.message_count,
            "n_topics": self.n_topics,
            "issues": [i.to_dict() for i in self.issues],
        }


@dataclass
class QCReport:
    """Full QC report — per-bag + cross-bag findings."""
    bags: list[BagQCResult] = field(default_factory=list)
    fleet_issues: list[QCIssue] = field(default_factory=list)
    ignored_topics: list[str] = field(default_factory=list)  # those of run_qc's ignore_topics that a bag has
    # Populated only when run_qc(..., detect_anomalies=True). Holds the
    # ranked "most suspicious bag" list from the relative outlier pass.
    anomaly_ranking: list[dict[str, Any]] = field(default_factory=list)

    __repr__ = short_repr

    @property
    def n_bags(self) -> int:
        return len(self.bags)

    @property
    def all_issues(self) -> list[QCIssue]:
        out: list[QCIssue] = []
        for r in self.bags:
            out.extend(r.issues)
        out.extend(self.fleet_issues)
        return out

    @property
    def n_errors(self) -> int:
        return sum(1 for i in self.all_issues if i.severity == "error")

    @property
    def n_warnings(self) -> int:
        return sum(1 for i in self.all_issues if i.severity == "warning")

    def to_dict(self) -> dict[str, Any]:
        return {
            "bags": [b.to_dict() for b in self.bags],
            "fleet_issues": [i.to_dict() for i in self.fleet_issues],
            "anomaly_ranking": self.anomaly_ranking,
            "summary": {
                "n_bags": self.n_bags,
                "n_errors": self.n_errors,
                "n_warnings": self.n_warnings,
            },
            **({"ignored_topics": self.ignored_topics} if self.ignored_topics else {}),
        }

    def to_json(self, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)


# ---------------------------------------------------------------------------
# Single-bag checks
# ---------------------------------------------------------------------------


def qc_single_bag(
    bag_path: str | Path, health: Callable[[BagFrame], Any] | None = None,
    ignore_topics: Sequence[str] = (),
) -> BagQCResult:
    """Run QC on one bag. Wraps health_report + adds bag-level checks.

    ``health``, ``ignore_topics``: see :func:`run_qc`.
    """
    bag_path = user_path(bag_path)
    if not bag_path.exists():
        # Encode the missing-file as an issue rather than raising — fleet
        # QC continues with the other bags.
        return BagQCResult(
            bag_path=str(bag_path),
            health_score=0,
            duration_sec=0,
            message_count=0,
            n_topics=0,
            issues=[QCIssue(
                severity="error",
                code="bag_missing",
                bag=str(bag_path),
                topic=None,
                message="Bag file does not exist",
            )],
        )

    try:
        bf = BagFrame(bag_path)
        report = bf.health_report(HealthConfig(ignore_topics=ignore_topics)) if health is None else health(bf)
        meta = bf.metadata
    except Exception as e:
        return BagQCResult(
            bag_path=str(bag_path),
            health_score=0,
            duration_sec=0,
            message_count=0,
            n_topics=0,
            issues=[QCIssue(
                severity="error",
                code="bag_unreadable",
                bag=str(bag_path),
                topic=None,
                message=f"Could not read the bag: {bag_problem(e)}",
            )],
        )

    # Convert health_report's per-issue findings into QCIssues. The
    # health report exposes a flat issues list at the top level plus
    # per-topic TopicHealth entries — we convert the flat list since
    # it dedupes already.
    def converted(issue: HealthIssue) -> QCIssue:
        # HealthIssue.severity is a Severity enum with values "info",
        # "warning", "error" — the strings already match our typing.
        sev_value = (
            issue.severity.value
            if hasattr(issue.severity, "value")
            else str(issue.severity)
        )
        sev: Severity = sev_value if sev_value in (
            "info", "warning", "error",
        ) else "warning"
        return QCIssue(
            severity=sev,
            code=issue.check_name,
            bag=str(bag_path),
            topic=issue.topic,
            message=issue.message,
        )

    issues: list[QCIssue] = []  # what the health report doesn't check

    # Empty bag check
    if meta.message_count == 0:
        issues.append(QCIssue(
            severity="error",
            code="empty_bag",
            bag=str(bag_path),
            topic=None,
            message="Bag has zero messages",
        ))

    # Very-short-duration check (< 1 second)
    if 0 < meta.duration_sec < 1.0:
        issues.append(QCIssue(
            severity="warning",
            code="very_short_bag",
            bag=str(bag_path),
            topic=None,
            message=f"Bag duration only {length_text(meta.duration_sec)} — likely incomplete recording",
        ))

    return BagQCResult(
        bag_path=str(bag_path),
        health_score=report.score,
        duration_sec=meta.duration_sec,
        message_count=meta.message_count,
        n_topics=len(meta.topics),
        # An empty bag has just the one issue from above.
        issues=[converted(i) for i in report.issues if meta.message_count] + issues,
        # A caller's own health result has no such lines; it reads the issues.
        lines=[] if health else [converted(i) for i in report.issues_by_check() if meta.message_count] + issues,
    )


# ---------------------------------------------------------------------------
# Cross-bag checks
# ---------------------------------------------------------------------------


_RATE_DRIFT_THRESHOLD = 0.5  # 50% deviation from median is a warning


def _check_schema_drift(bag_metas: list[tuple[str, Any]]) -> list[QCIssue]:
    """Detect topics whose message_type or schema_data differs across bags."""
    issues: list[QCIssue] = []
    seen: dict[str, tuple[str, Any]] = {}  # topic name -> the first bag with it, and its TopicInfo
    for path, meta in bag_metas:
        for ti in meta.topics:
            if ti.name not in seen:
                seen[ti.name] = (path, ti)
                continue
            first_path, first = seen[ti.name]
            if ti.types != first.types:
                issues.append(QCIssue(
                    severity="error",
                    code="schema_drift_type",
                    bag=path, topic=ti.name,
                    message=(
                        f"message_type mismatch: this bag has "
                        f"{ti.types!r} but {first_path} has "
                        f"{first.types!r}"
                    ),
                ))
            elif ti.definitions != first.definitions:
                here, there = (all(text for _, text in t.definitions) for t in (ti, first))
                issues.append(QCIssue(
                    severity="warning",
                    code="schema_drift_data",
                    bag=path, topic=ti.name,
                    message=(
                        f"schema_data differs from {first_path} (same type "
                        f"{ti.types}, but the .msg definition strings "
                        f"don't match — possible message-version drift)"
                    ) if here == there else (
                        f"this bag has {'the' if here else 'no'} message definition of {ti.types}, "
                        f"and {first_path} has {'the definition' if there else 'none'}"
                    ),
                ))
    return issues


def _check_topic_set_divergence(bag_metas: list[tuple[str, Any]]) -> list[QCIssue]:
    """Find topics present in some bags but not others."""
    if len(bag_metas) < 2:
        return []
    # bag_path -> set of topic names
    per_bag = {p: {ti.name for ti in m.topics} for p, m in bag_metas}
    union = set().union(*per_bag.values())
    issues: list[QCIssue] = []
    for topic in sorted(union):
        present_in = [p for p, topics in per_bag.items() if topic in topics]
        missing_from = [p for p, topics in per_bag.items() if topic not in topics]
        if missing_from and present_in:
            sev: Severity = "info" if len(missing_from) < len(per_bag) // 2 else "warning"
            issues.append(QCIssue(
                severity=sev,
                code="topic_set_divergence",
                bag=None, topic=topic,
                message=(
                    f"Topic present in {len(present_in)}/{len(per_bag)} bags. "
                    f"Missing from: {some(missing_from, 3)}"
                ),
            ))
    return issues


def _check_rate_anomaly(bag_metas: list[tuple[str, Any]]) -> list[QCIssue]:
    """Find topics whose recording rate differs >50% from the cross-bag median."""
    if len(bag_metas) < 2:
        return []
    # topic_name -> list of (bag_path, the topic there)
    rates: dict[str, list[tuple[str, Any]]] = {}
    for path, meta in bag_metas:
        for ti in meta.topics:
            if ti.message_count:  # one without a rate too: a camera that stopped after a frame
                rates.setdefault(ti.name, []).append((path, ti))

    issues: list[QCIssue] = []
    for topic, observations in rates.items():
        if len(observations) < 2 or not most_have_a_typical_rate([ti for _, ti in observations]):
            continue
        sorted_rates = sorted(ti.frequency_hz for _, ti in observations if ti.frequency_hz)
        n = len(sorted_rates)
        median = (
            sorted_rates[n // 2]
            if n % 2 else (sorted_rates[n // 2 - 1] + sorted_rates[n // 2]) / 2
        )
        if median <= 0:
            continue
        for path, ti in observations:
            hz = ti.frequency_hz
            if not hz:
                issues.append(QCIssue(
                    severity="warning",
                    code="rate_anomaly",
                    bag=path, topic=topic,
                    message=f"Its rate is {no_rate_text(ti.message_count)}; the cross-bag median is {rate_text(median)} Hz "
                            f"(across {n} bags)",
                ))
                continue
            deviation = abs(hz - median) / median
            if deviation > _RATE_DRIFT_THRESHOLD:
                rate, usual = rates_apart(hz, median)
                issues.append(QCIssue(
                    severity="warning",
                    code="rate_anomaly",
                    bag=path, topic=topic,
                    message=(
                        f"Frequency {rate} Hz deviates {deviation * 100:.0f}% "
                        f"from cross-bag median {usual} Hz "
                        f"(across {n} bags)"
                    ),
                ))
    return issues


def _check_coverage_gaps(bag_metas: list[tuple[str, Any]]) -> list[QCIssue]:
    """The times no bag covers, and the bags that cover the same time.

    Goes through the bags by start time. A gap is what lies between the
    latest end so far and the next start, whichever bag that end belongs to.
    A bag that overlaps several earlier ones is one issue, about the longest
    overlap: 100 bags of one simulated clock are 99 issues, not 4,950.
    """
    # A bag without messages covers no time; its start and end say 1970.
    bags = sorted(((m.start_time_ns, m.end_time_ns, p) for p, m in bag_metas if m.message_count))
    names = short_names(p for _, _, p in bags)  # robots reuse file names
    issues: list[QCIssue] = []
    running: list[tuple[int, str]] = []  # (end, path) of the earlier bags that go on past this one's start
    latest: tuple[int, str] | None = None
    for start, end, path in bags:
        gap_sec = (start - latest[0]) / 1e9 if latest else 0
        if gap_sec > 0:
            issues.append(QCIssue(
                severity="info" if gap_sec < 60 else "warning",
                code="coverage_gap",
                bag=None, topic=None,
                message=f"Gap of {length_text(gap_sec)} between {names[latest[1]]} and {names[path]}",
            ))
        running = [(e, p) for e, p in running if e > start]
        if running and end > start:
            length, other = max(((min(end, e) - start, p) for e, p in running), key=lambda o: o[0])
            more = f". {names[path]} overlaps {len(running)} earlier bags" if len(running) > 1 else ""
            issues.append(QCIssue(
                severity="warning",
                code="coverage_overlap",
                bag=None, topic=None,
                message=(
                    f"Overlap of {length_text(length / 1e9)} between {names[other]} and "
                    f"{names[path]} — bags share a wall-clock window{more}"
                ),
            ))
        running.append((end, path))
        latest = max(latest or running[-1], running[-1], key=lambda e: e[0])
    return issues


def bag_files(bags: list[str | Path]) -> list[Path]:
    """The bags :func:`run_qc` checks: ``bags``, with every bag under a folder
    in the folder's place, as ``resurrector scan`` finds them."""
    files: list[Path] = []
    for b in bags:
        p = user_path(b)
        if not p.is_dir():
            files.append(p)
            continue
        unread: list[Path] = []  # listed too: the check says what's wrong with each

        def skipped(path: Path, error: OSError) -> None:
            if is_bag_path(path):
                unread.append(path)
            else:
                _log_unreadable(path, error)

        found = bags_at(p, skipped)
        files.extend(sorted({*found, *unread}))
    return files


def run_qc(
    bags: list[str | Path],
    detect_anomalies: bool = False,
    progress: Callable[[Path, int], None] | None = None,
    health: Callable[[BagFrame], Any] | None = None,
    ignore_topics: Sequence[str] = (),
) -> QCReport:
    """Run bag-side QC across N bags.

    Args:
        bags: List of bag paths (or directory paths — directories are
            recursed for bags in every format).
        detect_anomalies: When True, additionally run the relative
            cross-bag outlier pass (``resurrector.core.anomaly``) and
            attach its issues + ranked "most suspicious bag" list. No-op
            for fewer than 3 bags.
        progress: Called with each bag's path and position before it is
            checked. An exception it raises stops the run.
        health: Called instead of ``BagFrame.health_report()``, for a
            caller with a cached report or progress of its own. Returns
            an object with ``score`` and ``issues``. An exception it raises
            counts as a bag that can't be read.
        ignore_topics: Topics to leave out of every check, such as one that
            publishes only on events. A caller's own ``health`` has to leave
            them out itself.

    Returns:
        :class:`QCReport` with per-bag results + fleet-level findings.

    The function never raises for missing/unreadable bags — those become
    `bag_missing`/`bag_unreadable` issues so a partial fleet still yields
    a useful report.
    """
    HealthConfig(ignore_topics=ignore_topics)  # refuses one string, before every bag does
    resolved = bag_files(bags)

    # Per-bag QC
    bag_results = []
    for i, p in enumerate(resolved):
        if progress is not None:
            progress(p, i)
        bag_results.append(qc_single_bag(p, health, ignore_topics))

    # Cross-bag QC — only on bags that opened cleanly
    bag_metas: list[tuple[str, Any]] = []
    ignored: set[str] = set()
    for p, result in zip(resolved, bag_results):
        if any(i.code in ("bag_missing", "bag_unreadable") for i in result.issues):
            continue
        try:
            parser = parse_bag(p)
            meta = parser.get_metadata()
        except Exception:
            continue
        ignored |= {ti.name for ti in meta.topics if ti.name in ignore_topics}
        bag_metas.append((str(p), replace(meta, topics=[ti for ti in meta.topics if ti.name not in ignored])))

    fleet_issues: list[QCIssue] = []
    fleet_issues.extend(_check_schema_drift(bag_metas))
    fleet_issues.extend(_check_topic_set_divergence(bag_metas))
    fleet_issues.extend(_check_rate_anomaly(bag_metas))
    fleet_issues.extend(_check_coverage_gaps(bag_metas))

    report = QCReport(bags=bag_results, fleet_issues=fleet_issues, ignored_topics=sorted(ignored))

    if detect_anomalies:
        # Imported lazily so the QC fast path doesn't pull the anomaly
        # module unless asked.
        from resurrector.core.anomaly import detect_fleet_anomalies
        anomaly_report = detect_fleet_anomalies(bag_metas)
        report.fleet_issues.extend(anomaly_report.issues)
        report.anomaly_ranking = [r.to_dict() for r in anomaly_report.ranking]

    return report
