"""Health checks — automatic 0–100 quality score per bag.

Demonstrates: ``BagFrame.health_report()``, and
``health_report(config=HealthConfig(...))`` for per-robot threshold tuning.

Run:
    python examples/02_health_checks.py

What you'll see: a healthy bag's report, its issues categorized by
severity, then the same bag scored with stricter thresholds.
"""

from __future__ import annotations

from _common import ensure_sample_bag, header, section

from resurrector import BagFrame
from resurrector.ingest.health_check import HealthConfig


def main() -> None:
    header("02 — Health checks")
    bag_path = ensure_sample_bag()
    bf = BagFrame(bag_path)

    section("Default health report")
    report = bf.health_report()
    print(f"  Overall score: {report.score}/100")
    print(f"  Issues:        {len(report.issues)}")
    print(f"  Warnings:      {len(report.warnings)}")
    print(f"  Topic scores:  {len(report.topic_scores)} topics analyzed")

    if report.recommendations:
        print(f"\n  Recommendations:")
        for r in report.recommendations[:3]:
            print(f"    • {r}")

    section("Per-topic scores")
    for topic_name, topic_score in sorted(
        report.topic_scores.items(), key=lambda kv: kv[1].score,
    )[:5]:
        # A topic that recorded nothing has no score to speak of.
        score = "  empty" if topic_score.empty else f"{topic_score.score:>3}/100"
        print(f"  {score}  {topic_name:<30}  "
              f"{len(topic_score.issues)} issue(s)")

    section("Issues by severity")
    by_severity: dict[str, list] = {}
    for issue in report.issues:
        by_severity.setdefault(issue.severity.value, []).append(issue)
    for sev in ("critical", "error", "warning", "info"):
        items = by_severity.get(sev, [])
        if items:
            print(f"  {sev.upper()}: {len(items)}")
            for i in items[:3]:
                print(f"    • {i.check_name}: {i.message[:70]}")

    section("Custom thresholds — be stricter about gaps")
    # Default lists a gap when two or more messages in a row are missing.
    # Under 2, every single missing message is listed too.
    strict_config = HealthConfig(
        rate_drop_threshold=0.10,      # 10% drop is suspicious (default 25%)
        gap_multiplier=1.5,            # 1.5x the typical interval (default 2x)
        completeness_threshold=0.02,   # only 2% start/end delay tolerated
        size_deviation_threshold=0.3,  # 30% size variance flags it
    )
    strict_report = bf.health_report(config=strict_config)

    print(f"  Default score:  {report.score}/100  ({len(report.issues)} issues)")
    print(f"  Strict score:   {strict_report.score}/100  ({len(strict_report.issues)} issues)")

    print(
        "\n  ✓ Use HealthConfig to tune thresholds for your robot platform.\n"
        "    A 200Hz IMU on a quadruped is different from a 10Hz lidar on\n"
        "    a logistics bot; one set of defaults can't fit both.\n"
    )


if __name__ == "__main__":
    main()
