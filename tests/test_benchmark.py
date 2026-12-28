"""Tests for CI-for-robots benchmark / regression gating — v0.7 Feature D.

Covers:
- Metric extraction: scalar (duration/message_count/health_score),
  metadata (rate/count), and streaming column aggregates (mean/min/max)
- Direction logic: lower_is_better / higher_is_better / stable
- Tolerance boundary (just-within vs just-over)
- No-baseline metrics are recorded, never regressions
- Baseline-of-zero divide-by-zero guard
- Unknown metric ids raise
- capture_baseline round-trip + spec loading
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pytest

from resurrector.core.benchmark import (
    MetricSpec,
    UnknownMetricError,
    capture_baseline,
    compute_metrics,
    load_baseline,
    load_specs,
    run_benchmark,
    _evaluate,
)
from resurrector.core.exceptions import BenchmarkFileError
from resurrector.demo.sample_bag import generate_bag, BagConfig


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def bag(tmp_dir):
    p = tmp_dir / "b.mcap"
    generate_bag(p, BagConfig(duration_sec=2.0, imu_hz=100.0))
    return p


# ---------------------------------------------------------------------------
# Metric extraction
# ---------------------------------------------------------------------------


class TestComputeMetrics:
    def test_scalar_metrics(self, bag):
        m = compute_metrics(bag, ["duration", "message_count", "health_score"])
        assert m["duration"] > 1.5
        assert m["message_count"] > 0
        assert 0 <= m["health_score"] <= 100

    def test_rate_and_count(self, bag):
        m = compute_metrics(bag, ["rate:/imu/data", "count:/imu/data"])
        assert m["rate:/imu/data"] > 0
        assert m["count:/imu/data"] > 0

    def test_column_aggregate_mean(self, bag):
        # /imu/data has a timestamp_ns column at minimum; mean should compute.
        from resurrector.core.bag_frame import BagFrame
        cols = BagFrame(bag)["/imu/data"].iter_chunks().__next__().columns
        # pick a numeric column present in the chunk
        numeric = [c for c in cols if c == "timestamp_ns"]
        assert numeric, f"expected timestamp_ns in {cols}"
        m = compute_metrics(bag, [f"mean:/imu/data:{numeric[0]}"])
        assert m[f"mean:/imu/data:{numeric[0]}"] > 0

    def test_unknown_topic_raises(self, bag):
        with pytest.raises(UnknownMetricError):
            compute_metrics(bag, ["rate:/nope"])

    def test_unknown_column_raises(self, bag):
        with pytest.raises(UnknownMetricError):
            compute_metrics(bag, ["mean:/imu/data:not_a_column"])

    def test_the_columns_there_are_end_with_how_many_more(self, tmp_path):
        """Would catch: 12 of 20 columns listed as if they were all."""
        from tests.fixtures.typed_bag import write_typed_bag
        names = [f"f{i:02d}" for i in range(20)]
        wide = write_typed_bag(tmp_path / "w.mcap", {"/w": ("robot_msgs/msg/W", "".join(f"float64 {n}\n" for n in names))},
                               [(i, "/w", dict.fromkeys(names, 1.0)) for i in range(3)])
        with pytest.raises(UnknownMetricError, match=r"Available: timestamp_ns, f00.* and 9 more"):
            compute_metrics(wide, ["mean:/w:nope"])

    def test_malformed_metric_id_raises(self, bag):
        with pytest.raises(UnknownMetricError):
            compute_metrics(bag, ["frobnicate"])


# ---------------------------------------------------------------------------
# Direction + tolerance logic (pure _evaluate)
# ---------------------------------------------------------------------------


class TestEvaluate:
    @pytest.mark.parametrize("direction,sign", [("lower_is_better", 1), ("higher_is_better", -1), ("stable", -1)])
    def test_one_tick_past_the_limit(self, direction, sign):
        from resurrector.cli.main import _regression

        spec = MetricSpec("max:/arm:ticks", tolerance=0.1, direction=direction)
        before = 10**18
        limit = before + sign * (before // 10)
        assert not _evaluate(spec, limit, before).regressed
        result = _evaluate(spec, limit + sign, before)
        assert result.regressed
        assert (">+10%" if sign > 0 else "<-10%") in _regression(result)

    def test_an_old_float_baseline_cannot_round_the_next_tick(self):
        result = _evaluate(MetricSpec("max:/arm:ticks", tolerance=0), 2**53 + 1, float(2**53))
        assert result.regressed and result.delta == 1

    def test_lower_is_better_regresses_when_up(self):
        spec = MetricSpec("latency", "lower_is_better", 0.1)
        check = _evaluate(spec, current=120.0, baseline=100.0)  # +20%
        assert check.regressed

    def test_lower_is_better_ok_when_down(self):
        spec = MetricSpec("latency", "lower_is_better", 0.1)
        check = _evaluate(spec, current=80.0, baseline=100.0)
        assert not check.regressed

    def test_higher_is_better_regresses_when_down(self):
        spec = MetricSpec("coverage", "higher_is_better", 0.1)
        check = _evaluate(spec, current=80.0, baseline=100.0)  # -20%
        assert check.regressed

    def test_stable_regresses_either_direction(self):
        spec = MetricSpec("rate", "stable", 0.1)
        assert _evaluate(spec, 120.0, 100.0).regressed
        assert _evaluate(spec, 80.0, 100.0).regressed
        assert not _evaluate(spec, 105.0, 100.0).regressed  # within 10%

    def test_a_report_is_json_whatever_the_tolerance(self):
        """Would catch: Infinity, which only Python reads as JSON."""
        check = _evaluate(MetricSpec("duration", tolerance=float("inf")), 2.0, 1.0).to_dict()
        assert check["tolerance"] == "no limit" and json.dumps(check, allow_nan=False)
        ticks = _evaluate(MetricSpec("max:/arm:ticks", tolerance=float("inf")), 2**63 + 1, 2**63)
        assert not ticks.regressed and ticks.delta == 1
        assert json.loads(json.dumps(ticks.to_dict(), allow_nan=False))["tolerance"] == "no limit"

    def test_tolerance_boundary(self):
        spec = MetricSpec("x", "lower_is_better", 0.10)
        # exactly +10% is NOT over tolerance (strict >)
        assert not _evaluate(spec, 110.0, 100.0).regressed
        # +10.1% is over
        assert _evaluate(spec, 110.1, 100.0).regressed

    def test_no_baseline_never_regresses(self):
        spec = MetricSpec("x", "lower_is_better", 0.1)
        check = _evaluate(spec, 999.0, None)
        assert not check.regressed
        assert check.baseline is None
        assert "no baseline" in check.note

    def test_zero_baseline_guard(self):
        spec = MetricSpec("x", "stable", 0.1)
        # baseline 0, current 0.05 within abs tolerance -> ok
        assert not _evaluate(spec, 0.05, 0.0).regressed
        # baseline 0, current 5 -> regressed (no divide-by-zero crash)
        assert _evaluate(spec, 5.0, 0.0).regressed


# ---------------------------------------------------------------------------
# run_benchmark + baseline round-trip
# ---------------------------------------------------------------------------


class TestRunBenchmark:
    def test_no_regression_against_self(self, bag):
        specs = [MetricSpec("duration", "stable", 0.1),
                 MetricSpec("rate:/imu/data", "stable", 0.1)]
        base = capture_baseline(bag, specs)
        report = run_benchmark(bag, specs, base)
        assert not report.regressed
        assert report.n_regressions == 0

    def test_regression_detected(self, tmp_dir):
        good = tmp_dir / "good.mcap"
        bad = tmp_dir / "bad.mcap"
        generate_bag(good, BagConfig(duration_sec=2.0, imu_hz=100.0))
        generate_bag(bad, BagConfig(duration_sec=2.0, imu_hz=300.0))
        specs = [MetricSpec("rate:/imu/data", "stable", 0.1)]
        base = capture_baseline(good, specs)
        report = run_benchmark(bad, specs, base)
        assert report.regressed
        assert report.to_dict()["summary"]["n_regressions"] == 1

    def test_report_json_round_trip(self, bag):
        specs = [MetricSpec("duration", "stable", 0.1)]
        report = run_benchmark(bag, specs, {"duration": 1.0})
        parsed = json.loads(report.to_json())
        assert parsed["summary"]["n_metrics"] == 1
        assert "checks" in parsed


class TestLoadSpecs:
    def test_load_list_form(self, tmp_dir):
        p = tmp_dir / "m.json"
        p.write_text(json.dumps([
            {"name": "duration", "direction": "stable", "tolerance": 0.2},
            {"name": "health_score", "direction": "higher_is_better"},
        ]))
        specs = load_specs(p)
        assert len(specs) == 2
        assert specs[0].tolerance == 0.2
        assert specs[1].direction == "higher_is_better"
        assert specs[1].tolerance == 0.1  # default

    def test_load_wrapped_form(self, tmp_dir):
        p = tmp_dir / "m.json"
        p.write_text(json.dumps({"metrics": [{"name": "duration"}]}))
        specs = load_specs(p)
        assert len(specs) == 1

    def test_invalid_direction_raises(self, tmp_dir):
        p = tmp_dir / "m.json"
        p.write_text(json.dumps([{"name": "x", "direction": "sideways"}]))
        with pytest.raises(ValueError):
            load_specs(p)

    @pytest.mark.parametrize("text,says", [
        ("", "not valid JSON"),
        ("[]", "it lists no metrics, so nothing would be checked"),
        ('{"health_score": 1}', "must be a JSON list"),
        ('["health_score"]', 'each metric needs a "name"'),
        ('[{"metric": "health_score"}]', 'each metric needs a "name"'),
        ('[{"name": "health_score", "tolerance": "10%"}]', "tolerance '10%' isn't a fraction"),
        ('[{"name": "health_score", "tolerance": -1}]', "tolerance -1 isn't a fraction"),
        ('[{"name": "health_score", "tolerance": NaN}]', "tolerance nan isn't a fraction"),
    ])
    def test_a_spec_that_cant_be_used_names_the_problem(self, tmp_dir, text, says):
        # Would catch: KeyError and TypeError tracebacks, a NaN tolerance no
        # change exceeds, and a list with no metrics passing every bag.
        p = tmp_dir / "m.json"
        p.write_text(text)
        with pytest.raises(BenchmarkFileError) as e:
            load_specs(p)
        assert says in str(e.value) and str(p) in str(e.value)

    @pytest.mark.parametrize("text", ["[1]", '{"duration": "10"}', '{"duration": NaN}', '{"duration": true}', "{"])
    def test_a_baseline_that_cant_be_used(self, tmp_dir, text):
        # Would catch: a NaN baseline, which nothing regresses from.
        p = tmp_dir / "b.json"
        p.write_text(text)
        with pytest.raises(BenchmarkFileError):
            load_baseline(p)


class TestValuesThatDontCompare:
    def test_nan_is_a_regression(self):
        # Would catch: a metric that is NaN in the candidate (a column of
        # NaNs) passing, because NaN > tolerance is false.
        assert _evaluate(MetricSpec("x", "stable", 0.1), float("nan"), 1.0).regressed

    @pytest.mark.parametrize("direction,better,worse", [("higher_is_better", 5.0, -5.0), ("lower_is_better", -5.0, 5.0)])
    def test_baseline_zero_keeps_the_direction(self, direction, better, worse):
        # Would catch: 0 -> 5 failing a higher_is_better metric.
        spec = MetricSpec("x", direction, 0.1)
        assert not _evaluate(spec, better, 0.0).regressed
        assert _evaluate(spec, worse, 0.0).regressed


class TestCommand:
    """`resurrector benchmark` as a CI step."""

    @pytest.fixture
    def run(self, bag, tmp_dir):
        from typer.testing import CliRunner

        from resurrector.cli.main import app

        (tmp_dir / "m.json").write_text(
            '[{"name": "message_count"}, {"name": "rate:/imu/data", "direction": "higher_is_better"}]')

        def run(*args):
            return CliRunner().invoke(app, ["benchmark", str(bag), "--metrics", str(tmp_dir / "m.json"),
                                            *[str(a) for a in args]])
        return run

    def test_the_gate_needs_its_baseline(self, run, tmp_dir):
        # Would catch: --fail-on-regression passing with no --baseline, and
        # with one whose path is mistyped: it wrote the file and exited 0.
        r = run("--fail-on-regression")
        assert r.exit_code == 2 and "needs --baseline FILE" in r.stderr
        r = run("--baseline", tmp_dir / "typo.json", "--fail-on-regression")
        assert r.exit_code == 2 and "Baseline not found" in r.stderr
        assert not (tmp_dir / "typo.json").exists()

    def test_the_gate_needs_every_metric_in_the_baseline(self, run, tmp_dir):
        # Would catch: a metric added to the spec but not the baseline
        # showing as "ok" and never compared.
        (tmp_dir / "b.json").write_text('{"message_count": 1}')
        r = run("--baseline", tmp_dir / "b.json", "--fail-on-regression")
        assert r.exit_code == 2 and "has no value for rate:/imu/data" in r.stderr

    def test_a_baseline_that_isnt_there_is_written_and_said(self, run, tmp_dir):
        # Would catch: "No regressions" after a run that compared nothing.
        base = tmp_dir / "b.json"
        r = run("--baseline", base)
        assert r.exit_code == 0 and base.exists()
        assert "Nothing was compared" in r.stdout and "No regressions" not in r.stdout
        r = run("--baseline", base, "--fail-on-regression")
        assert r.exit_code == 0 and "No regressions" in r.stdout

    def test_update_baseline_and_the_gate_exclude_each_other(self, run, tmp_dir):
        # Would catch: both flags together overwriting the baseline and passing.
        base = tmp_dir / "b.json"
        base.write_text('{"message_count": 1, "rate:/imu/data": 1}')
        r = run("--baseline", base, "--update-baseline", "--fail-on-regression")
        assert r.exit_code == 2 and "not both" in r.stderr
        assert json.loads(base.read_text())["message_count"] == 1

    def test_a_regression_reads_as_numbers(self, run, tmp_dir):
        # Would catch: message counts as 7e+03, and a failed gate that with
        # --json FILE says only "saved to".
        base = tmp_dir / "b.json"
        base.write_text('{"message_count": 7000, "rate:/imu/data": 200}')
        r = run("--baseline", base, "--fail-on-regression")
        assert r.exit_code == 1 and "7,000" in r.stdout and "REGRESSED" in r.stdout
        r = run("--baseline", base, "--fail-on-regression", "--json", tmp_dir / "r.json")
        assert r.exit_code == 1
        assert "FAIL b.mcap: rate:/imu/data is 100, was 200 (-50.0%, allowed 10%)" in r.stderr.splitlines()

    @pytest.mark.parametrize("which", ["m.json", "b.json"])
    def test_a_broken_file_is_one_line_and_exit_2(self, run, tmp_dir, which):
        # Would catch: a traceback, and exit 1, which means "regressed".
        (tmp_dir / "b.json").write_text('{"message_count": 1}')
        (tmp_dir / which).write_text("{nope")
        r = run("--baseline", tmp_dir / "b.json")
        assert r.exit_code == 2 and len(r.stderr.strip().splitlines()) == 1 and which in r.stderr
