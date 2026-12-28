"""CI-for-robots: metric extraction + regression gating (v0.7 — Feature D).

Turns a bag into a set of scalar metrics, compares them against a committed
baseline, and flags regressions — so a robotics PR can gate on "did this
change make the robot measurably worse?" the way a software PR gates on tests.

Metric grammar (a metric id is a string):

- ``duration``                — bag duration (seconds)
- ``message_count``           — total messages
- ``health_score``            — overall health 0-100
- ``rate:<topic>``            — recording frequency (Hz) from metadata
- ``count:<topic>``           — per-topic message count
- ``mean:<topic>:<col>``      — mean of a numeric column
- ``min:<topic>:<col>``       — min of a numeric column
- ``max:<topic>:<col>``       — max of a numeric column

The column aggregates stream the topic via ``iter_chunks`` and accumulate
running sum/count/min/max — bounded memory, no full materialization, per the
project's performance contract.

A metric spec adds a *direction* and *tolerance*:

- ``lower_is_better``  — a regression is the metric going UP beyond tolerance
- ``higher_is_better`` — a regression is the metric going DOWN beyond tolerance
- ``stable``           — a regression is any change beyond tolerance (either way)

Tolerance is a fraction of the baseline (default 0.10 = 10%). A metric with a
baseline of 0 uses an absolute epsilon to avoid divide-by-zero.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

from resurrector.core.exceptions import BenchmarkFileError, IncompleteBagError
from resurrector.core.export_listing import some
from resurrector.core.paths import user_path
from resurrector.core.units import at_most, limit_as_json
from resurrector.ingest.scanner import missing_note, say_missing

Direction = Literal["lower_is_better", "higher_is_better", "stable"]

_DEFAULT_TOLERANCE = 0.10
_ZERO_EPS = 1e-9


@dataclass
class MetricSpec:
    """How to evaluate one metric: its id, what direction is good, tolerance."""
    name: str
    direction: Direction = "stable"
    tolerance: float = _DEFAULT_TOLERANCE

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "MetricSpec":
        """Raises :class:`BenchmarkFileError` when the entry has no name, or a
        direction or tolerance that can't be used."""
        name = d.get("name") if isinstance(d, dict) else None
        if not isinstance(name, str) or not name:
            raise BenchmarkFileError(
                f'each metric needs a "name", such as {{"name": "health_score"}}; got {json.dumps(d)}')
        direction = d.get("direction", "stable")
        if direction not in ("lower_is_better", "higher_is_better", "stable"):
            raise BenchmarkFileError(f"metric {name!r}: invalid direction {direction!r}. Use lower_is_better, "
                                     f"higher_is_better or stable.")
        try:
            tolerance = float(d.get("tolerance", _DEFAULT_TOLERANCE))
        except (TypeError, ValueError):
            tolerance = math.nan
        # Nothing is past a tolerance of NaN or infinity, so the gate would always pass.
        if not (math.isfinite(tolerance) and tolerance >= 0):
            raise BenchmarkFileError(f"metric {name!r}: tolerance {d.get('tolerance')!r} isn't a fraction "
                                     f"of 0 or more (0.1 is 10%).")
        return cls(name=name, direction=direction, tolerance=tolerance)


@dataclass
class MetricCheck:
    """The evaluation of one metric: current vs baseline + regression verdict."""
    name: str
    current: float
    baseline: float | None
    direction: Direction
    tolerance: float
    regressed: bool
    delta: float
    delta_pct: float | None
    note: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "current": self.current if math.isfinite(self.current) else None,
            "baseline": self.baseline if self.baseline is None or math.isfinite(self.baseline) else None,
            "direction": self.direction,
            "tolerance": limit_as_json(self.tolerance),
            "regressed": self.regressed,
            "delta": self.delta if math.isfinite(self.delta) else None,
            "delta_pct": self.delta_pct,
            "note": self.note,
        }


@dataclass
class BenchmarkReport:
    """Full benchmark run: every metric check + whether anything regressed.

    ``missing_part`` names the file a split recording lacks. The metrics are
    then those of one part of it, so the run hasn't ``passed``."""
    bag_path: str
    checks: list[MetricCheck] = field(default_factory=list)
    missing_part: str | None = None

    @property
    def passed(self) -> bool:
        return not self.regressed and self.missing_part is None

    @property
    def regressed(self) -> bool:
        return any(c.regressed for c in self.checks)

    @property
    def n_regressions(self) -> int:
        return sum(1 for c in self.checks if c.regressed)

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_path": self.bag_path,
            **({"missing_part": self.missing_part} if self.missing_part else {}),
            "checks": [c.to_dict() for c in self.checks],
            "summary": {
                "n_metrics": len(self.checks),
                "n_regressions": self.n_regressions,
                "regressed": self.regressed,
                **({"passed": False} if self.missing_part else {}),  # though nothing regressed
            },
        }

    def to_json(self, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)


# ---------------------------------------------------------------------------
# Metric extraction
# ---------------------------------------------------------------------------


class UnknownMetricError(ValueError):
    """Raised when a metric id can't be parsed or its target isn't in the bag."""


def _column_aggregate(bf, topic: str, column: str, agg: str) -> float:
    """Stream a topic and compute mean/min/max of one numeric column.

    NaN when a message holds NaN, for each of them: polars' min and max skip
    it, and a field that is NaN in most messages would pass its gate.
    Bounded memory: accumulates running sum/count/min/max over chunks rather
    than materializing the topic.
    """
    try:
        view = bf[topic]
    except KeyError:
        raise UnknownMetricError(f"topic {topic!r} not in bag")

    import polars as pl

    total = 0
    n = 0
    lows, highs = [], []
    seen_columns: list[str] = []

    for chunk in view.iter_chunks():
        if column not in chunk.columns:
            # A variable-length array can be empty for an entire chunk
            # and resume later. The peak can be in that later chunk.
            seen_columns = list(chunk.columns)
            continue
        col = chunk[column].drop_nulls()
        if not len(col):
            continue
        if not (col.dtype.is_numeric() or col.dtype == pl.Boolean):
            raise UnknownMetricError(f"column {column!r} of topic {topic!r} is "
                                     f"{'text' if col.dtype == pl.String else col.dtype}, not numbers")
        if col.dtype.is_float() and col.is_nan().any():
            return math.nan
        # Cast before adding. Even six nanosecond timestamps can overflow
        # a signed 64-bit sum. Widen integers without losing low bits.
        total += col.cast(pl.Int128).sum() if col.dtype.is_integer() else col.sum()
        n += len(col)
        lows = [min([*lows, col.min()])]
        highs = [max([*highs, col.max()])]

    if n == 0:
        if seen_columns:
            raise UnknownMetricError(
                f"column {column!r} not found in topic {topic!r}. "
                f"Available: {some(seen_columns, 12)}"
            )
        raise UnknownMetricError(
            f"topic {topic!r} produced no rows for column {column!r}"
        )

    if agg == "mean":
        return total / n
    value = lows[0] if agg == "min" else highs[0]
    return _count_value(value)


def _count_value(value: float) -> float:
    """Keep the existing JSON number format while floats can represent every tick."""
    return value if isinstance(value, int) and abs(value) > 2**53 else float(value)


def compute_metric(bf, meta, report, metric_id: str) -> float:
    """Compute one metric id against an open BagFrame + cached metadata/report."""
    if metric_id == "duration":
        return float(meta.duration_sec)
    if metric_id == "message_count":
        return _count_value(meta.message_count)
    if metric_id == "health_score":
        return float(report.score)

    parts = metric_id.split(":")
    kind = parts[0]

    if kind in ("rate", "count") and len(parts) == 2:
        topic = parts[1]
        ti = next((t for t in meta.topics if t.name == topic), None)
        if ti is None:
            raise UnknownMetricError(f"topic {topic!r} not in bag")
        if kind == "rate":
            return float(ti.frequency_hz or 0.0)
        return _count_value(ti.message_count)

    if kind in ("mean", "min", "max") and len(parts) == 3:
        _, topic, column = parts
        return _column_aggregate(bf, topic, column, kind)

    raise UnknownMetricError(f"unrecognized metric id: {metric_id!r}")


def compute_metrics(bag_path: str | Path, metric_ids: list[str]) -> dict[str, float]:
    """Compute a set of metric ids for a bag. Opens the bag once.

    Raises:
        UnknownMetricError: if any metric id is malformed or its target is
            absent. (Benchmarks should fail loud on a typo'd metric, not
            silently skip it.)
        UnreadableBagError: if a part of the bag is damaged.
    """
    from resurrector.core.bag_frame import BagFrame

    bf = BagFrame(bag_path)
    meta = bf.metadata
    # Both read the whole bag: a rate or a count comes from the summary, where a damaged part doesn't show.
    report = bf.health_report() if "health_score" in metric_ids else bf._parser.read_through()
    return {mid: compute_metric(bf, meta, report, mid) for mid in metric_ids}


# ---------------------------------------------------------------------------
# Benchmark evaluation
# ---------------------------------------------------------------------------


def _evaluate(spec: MetricSpec, current: float, baseline: float | None) -> MetricCheck:
    # An unordered comparison with NaN would otherwise count as no change
    # in the zero-baseline branch. Neither infinity is a usable reading.
    if not math.isfinite(current):
        return MetricCheck(
            name=spec.name, current=current, baseline=baseline,
            direction=spec.direction, tolerance=spec.tolerance,
            regressed=baseline is not None, delta=math.nan, delta_pct=None,
            note="The current metric is not finite and cannot be compared.",
        )
    if baseline is None:
        return MetricCheck(
            name=spec.name, current=current, baseline=None,
            direction=spec.direction, tolerance=spec.tolerance,
            regressed=False, delta=0.0, delta_pct=None,
            note="no baseline — recorded current value",
        )
    if not math.isfinite(baseline):
        raise UnknownMetricError(f"{spec.name} has a non-finite baseline")

    # A baseline of 2**53 stored as a JSON float can round the next
    # reading in a mixed subtraction. Keep float deltas for float reports.
    whole = int(current) == current and int(baseline) == baseline
    integral_delta = int(current) - int(baseline) if whole else None
    delta = (integral_delta if whole and (isinstance(current, int) or isinstance(baseline, int))
             else current - baseline)
    if abs(baseline) > _ZERO_EPS:
        delta_pct = delta / abs(baseline)
    else:
        # Baseline ~0: treat any movement past the absolute tolerance as a
        # full deviation, up or down, so we don't divide by zero.
        delta_pct = math.copysign(math.inf, delta) if abs(delta) > spec.tolerance else 0.0

    def worse(change: float) -> float:
        if spec.direction == "lower_is_better":
            return change
        if spec.direction == "higher_is_better":
            return -change
        return abs(change)

    if integral_delta is not None and baseline and math.isfinite(spec.tolerance):
        # Compare counts against the specified decimal fraction exactly.
        # A float epsilon on a trillion-tick counter can hide many ticks.
        num, den = Decimal(str(spec.tolerance)).as_integer_ratio()
        regressed = worse(integral_delta) * den > abs(int(baseline)) * num
    else:
        regressed = not at_most(worse(delta_pct), spec.tolerance)

    return MetricCheck(
        name=spec.name, current=current, baseline=baseline,
        direction=spec.direction, tolerance=spec.tolerance,
        regressed=regressed, delta=delta,
        delta_pct=delta_pct if math.isfinite(delta_pct) else None,
    )


def run_benchmark(
    bag_path: str | Path,
    specs: list[MetricSpec],
    baseline: dict[str, float] | None = None,
) -> BenchmarkReport:
    """Compute each spec's metric and evaluate it against the baseline.

    Args:
        bag_path: Bag to benchmark.
        specs: Metric specs (id + direction + tolerance).
        baseline: Map of metric name -> baseline value. Missing entries are
            treated as "no baseline" (recorded, never a regression).

    Returns:
        :class:`BenchmarkReport`.
    """
    baseline = baseline or {}
    metric_ids = [s.name for s in specs]
    current = compute_metrics(bag_path, metric_ids)
    checks = [
        _evaluate(spec, current[spec.name], baseline.get(spec.name))
        for spec in specs
    ]
    return BenchmarkReport(bag_path=str(bag_path), checks=checks, missing_part=missing_note(user_path(bag_path)))


def capture_baseline(bag_path: str | Path, specs: list[MetricSpec]) -> dict[str, float]:
    """Compute current metric values to use as a baseline. Returns {name: value}.

    Raises:
        UnknownMetricError: also for a metric that isn't a finite number (a
            column holding NaN), which nothing could be compared with.
        IncompleteBagError: for a split recording with a file missing, whose
            metrics are those of the files that are there.
    """
    check_whole(bag_path)
    return as_baseline(compute_metrics(bag_path, [s.name for s in specs]))


def check_whole(bag_path: str | Path) -> None:
    """Raise what :func:`capture_baseline` does for a split recording with a file missing."""
    if note := say_missing(user_path(bag_path), log=False):
        raise IncompleteBagError(str(bag_path), note, baseline=True)


def as_baseline(values: dict[str, float]) -> dict[str, float]:
    """``values``, once every one is a finite number (see :func:`capture_baseline`)."""
    for name, value in values.items():
        if not math.isfinite(value):
            raise UnknownMetricError(f"{name} is {value} in this bag, so it can't be a baseline")
    return values


def load_specs(path: str | Path) -> list[MetricSpec]:
    """Load a metric-spec file (JSON list of {name, direction, tolerance}).

    Raises:
        BenchmarkFileError: not valid JSON, no metric in it, or a bad entry.
    """
    data = _load_json(path)
    if isinstance(data, dict) and "metrics" in data:
        data = data["metrics"]
    if not isinstance(data, list):
        raise BenchmarkFileError("metrics spec must be a JSON list of metric objects", path)
    if not data:
        raise BenchmarkFileError("it lists no metrics, so nothing would be checked", path)
    try:
        return [MetricSpec.from_dict(d) for d in data]
    except BenchmarkFileError as e:
        raise BenchmarkFileError(e.problem, path) from None


def load_baseline(path: str | Path) -> dict[str, float]:
    """Load a baseline file (JSON object of metric name -> value).

    Raises:
        BenchmarkFileError: not valid JSON, not an object, or a value that
            isn't a finite number.
    """
    data = _load_json(path)
    if not isinstance(data, dict):
        raise BenchmarkFileError('it isn\'t a baseline, which is a JSON object such as {"health_score": 100}', path)
    for name, value in data.items():
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise BenchmarkFileError(f"the value of {name!r} is {json.dumps(value)}, not a number", path)
    return data


def _load_json(path: str | Path) -> Any:
    try:
        # -sig: PowerShell 5 writes a BOM.
        return json.loads(user_path(path).read_text(encoding="utf-8-sig"))
    except ValueError as e:  # JSONDecodeError and UnicodeDecodeError
        raise BenchmarkFileError(f"not valid JSON: {e}", path) from None
