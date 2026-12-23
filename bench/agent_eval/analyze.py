"""Results table, the pilot's decision rules, and the spend estimate.

Decision rules (design doc "Decision rules"). A rule fires only when it
holds in both Resurrector arms; when it holds in one, the table says so
and the current shape stays.

| Rule | Holds in an arm when |
|---|---|
| merge sync_topics into export | in t05 or t06, in at least 2/3 of runs, the agent makes more successful sync_topics/export calls than prescribed, or calls the other one first |
| single triage tool | t03's median registry calls exceed the prescribed count plus 3 |
| lower read_series sizes | over 20% of logged read_series calls were cut by the budget guard (``truncated``) |
| rename or re-default an argument | in some task, the same value of one prescribed argument, other than tasks.yaml's, shows up in at least 2/3 of runs |

Registry calls come from the call log only; off-registry commands
(``resurrector export``, Python scripts) are reported next to them and
never feed a rule. Arm 3's share of calls made over MCP answers R3-18.

A prescribed argument the tool doesn't have yet (``not_in_registry``,
t06's ``export.fps``) feeds neither rule: it is reported as a missing
argument, and the extra-call count of the merge rule is off for that
task, since the retries it causes say nothing about sync vs export.
"""

from __future__ import annotations

import json
import math
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from bench.results_table import markdown_table, median, write_csv

MERGE_TASKS = ("t05_sync", "t06_lerobot")
TRIAGE_TASK = "t03_stall"
SYNC_EXPORT = ("sync_topics", "export")


def _b(v) -> bool:
    return v is True or str(v).lower() == "true"


def _i(v) -> int:
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return 0


def _majority(hits: int, n: int) -> bool:
    """At least 2 of 3 runs, generalised: at least two thirds, and at least 2."""
    return n > 0 and hits >= max(2, math.ceil(2 * n / 3))


def runs_by(rows: list[dict], *keys: str) -> dict[tuple, list[dict]]:
    out: dict[tuple, list[dict]] = defaultdict(list)
    for r in rows:
        out[tuple(str(r[k]) for k in keys)].append(r)
    return out


def calls_by_slot(calls: list[dict]) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = defaultdict(list)
    for c in calls:
        out[c["slot"]].append(c)
    for v in out.values():
        v.sort(key=lambda c: _i(c["seq"]))
    return out


def _ok(c: dict) -> bool:
    """A logged call succeeded (a blank ``ok`` counts as success: older logs had none)."""
    v = c.get("ok")
    return v in (None, "") or _b(v)


def _args(c: dict) -> dict:
    a = c.get("args")
    if isinstance(a, dict):
        return a
    try:
        return json.loads(a) if a else {}
    except ValueError:
        return {}


# ---------------------------------------------------------------- rules


def rule_merge(rows, calls, tasks) -> dict[str, Any]:
    by_slot = calls_by_slot(calls)
    by_id = {t["id"]: t for t in tasks}
    prescribed = {t["id"]: [p["tool"] for p in t.get("prescribed", []) if p["tool"] in SYNC_EXPORT] for t in tasks}
    per_arm: dict[str, dict] = {}
    for arm in ("2", "3"):
        detail = {}
        for tid in MERGE_TASKS:
            runs = [r for r in rows if r["task"] == tid and str(r["arm"]) == arm]
            want = prescribed.get(tid, [])
            gap = sorted(t for t in (by_id.get(tid, {}).get("not_in_registry") or {}) if t in SYNC_EXPORT)
            hits = 0
            for r in runs:
                se = [c for c in by_slot.get(r["slot"], []) if c["tool"] in SYNC_EXPORT]
                beyond = not gap and sum(1 for c in se if _ok(c)) > len(want)
                wrong_first = bool(se and want and se[0]["tool"] != want[0])
                if beyond or wrong_first:
                    hits += 1
            detail[tid] = {"runs": len(runs), "hits": hits, "holds": _majority(hits, len(runs)),
                           **({"extra_calls_off": f"{', '.join(gap)} lacks a prescribed argument"} if gap else {})}
        per_arm[arm] = {"holds": any(d["holds"] for d in detail.values()), "tasks": detail}
    return _verdict("merge sync_topics into export", per_arm)


def rule_triage(rows, calls, tasks) -> dict[str, Any]:
    t = next((t for t in tasks if t["id"] == TRIAGE_TASK), None)
    limit = len(t.get("prescribed", [])) + 3 if t else 8
    per_arm = {}
    for arm in ("2", "3"):
        runs = [r for r in rows if r["task"] == TRIAGE_TASK and str(r["arm"]) == arm]
        med = median(_i(r["registry_calls"]) for r in runs)
        per_arm[arm] = {"runs": len(runs), "median_calls": med, "limit": limit,
                        "holds": med is not None and med > limit}
    return _verdict("single triage tool", per_arm)


def rule_read_series(rows, calls, tasks) -> dict[str, Any]:
    per_arm = {}
    for arm in ("2", "3"):
        rs = [c for c in calls if str(c["arm"]) == arm and c["tool"] == "read_series"]
        cut = sum(1 for c in rs if _b(c["truncated"]))
        share = cut / len(rs) if rs else None
        per_arm[arm] = {"calls": len(rs), "truncated": cut, "share": share,
                        "holds": share is not None and share > 0.2}
    return _verdict("lower read_series sizes", per_arm)


def _norm(v: Any) -> Any:
    if isinstance(v, list):
        return sorted(json.dumps(_norm(x), sort_keys=True) for x in v)
    if isinstance(v, float) and v.is_integer():
        return int(v)
    if isinstance(v, str):
        s = v.strip()
        try:
            f = float(s)
            return int(f) if f.is_integer() else f
        except ValueError:
            pass
        return s.rstrip("/")
    return v


def _same(arg: str, got: Any, want: Any) -> bool:
    """A relative bag or definitions path may match. Never suffix-match ROS topic names."""
    if _norm(got) == _norm(want):
        return True
    if arg not in ("bag", "path") or not isinstance(got, str) or not isinstance(want, str):
        return False
    path = Path(got)
    return bool(path.parts) and not path.is_absolute() and Path(want).parts[-len(path.parts):] == path.parts


MISSING = "<missing>"   # left out, and the tool has no default (the call can't have worked)
UNKNOWN = "<default>"   # left out, and the tool's defaults weren't recorded


def _effective(args: dict, k: str, defaults: dict | None) -> tuple[Any, bool]:
    """The value a call used for ``k``: what it passed, else the tool's default. And whether it was left out."""
    if k in args:
        return args[k], False
    if defaults is None:
        return UNKNOWN, True
    return defaults.get(k, MISSING), True


def match_calls(presc: list[dict], made: list[dict], defaults: dict[str, dict] | None = None,
                skip: dict[str, list[str]] | None = None) -> list[tuple[dict, dict]]:
    """Pair prescribed calls with the agent's calls of the same tool, by content, not position.

    Each pair scores the prescribed arguments the call matches (left-out
    arguments at the tool's default), then success, then the earlier call;
    the best pairs are taken first, each call used once. t10's two
    topic_stats calls pair by topic in whichever order the agent made them.
    """
    pairs = []
    for i, p in enumerate(presc):
        args = {k: v for k, v in p.get("args", {}).items()
                if k not in (skip or {}).get(p["tool"], []) and not (isinstance(v, str) and "{" in v)}
        for j, c in enumerate(made):
            if c["tool"] != p["tool"]:
                continue
            got = _args(c)
            d = None if defaults is None else defaults.get(p["tool"], {})
            score = sum(1 for k, want in args.items() if _same(k, _effective(got, k, d)[0], want))
            pairs.append((-score, not _ok(c), _i(c.get("seq", j)), i, j))
    used_p, used_c, out = set(), set(), []
    for _neg, _bad, _seq, i, j in sorted(pairs):
        if i in used_p or j in used_c:
            continue
        used_p.add(i)
        used_c.add(j)
        out.append((presc[i], made[j]))
    return out


def rule_args(rows, calls, tasks, expanded: dict[str, list[dict]] | None = None,
              defaults: dict[str, dict] | None = None) -> dict[str, Any]:
    """Per task, prescribed tool and argument: values agents used that differ from tasks.yaml.

    ``expanded`` maps a slot to its prescribed calls with ``{bag}`` and
    ``{msg_dir}`` filled in (the runner knows the workspace paths); without
    it those arguments are skipped. ``defaults`` is each tool's argument
    defaults from the tree under test (run.json ``tool_defaults``): an
    argument the agent left out counts as that default, so leaving out
    ``method`` when the prescription says ``nearest`` and the default is
    ``nearest`` matches. Without defaults a left-out argument counts as
    ``"<default>"``. Arguments in a task's ``not_in_registry`` are reported
    under ``missing_args`` (how many runs tried to pass them), not here.
    """
    by_slot = calls_by_slot(calls)
    tally: dict[tuple, dict[str, Counter]] = defaultdict(lambda: defaultdict(Counter))
    omitted: dict[tuple, Counter] = defaultdict(Counter)
    tried: dict[tuple, Counter] = defaultdict(Counter)
    nruns: Counter = Counter()
    by_id = {t["id"]: t for t in tasks}
    for r in rows:
        arm = str(r["arm"])
        if arm not in ("2", "3") or r["task"] not in by_id:
            continue
        task = by_id[r["task"]]
        skip = task.get("not_in_registry") or {}
        nruns[(r["task"], arm)] += 1
        presc = (expanded or {}).get(r["slot"]) or task.get("prescribed", [])
        made = by_slot.get(r["slot"], [])
        for tool, names in skip.items():
            for k in names:
                if any(c["tool"] == tool and k in _args(c) for c in made):
                    tried[(r["task"], tool, k)][arm] += 1
        # The threshold counts runs, not calls. A t10 agent using a wrong
        # window on both topics casts one vote for that window.
        disagreements, omissions = set(), set()
        for p, c in match_calls(presc, made, defaults, skip):
            got_args = _args(c)
            d = None if defaults is None else defaults.get(p["tool"], {})
            for k, want in p.get("args", {}).items():
                if k in skip.get(p["tool"], []) or (isinstance(want, str) and "{" in want):
                    continue  # not an argument yet, or a placeholder not expanded
                got, left_out = _effective(got_args, k, d)
                if not _same(k, got, want):
                    vote = (p["tool"], k, json.dumps(_norm(got), sort_keys=True))
                    disagreements.add(vote)
                    if left_out:
                        omissions.add(vote)
        for tool, arg, value in disagreements:
            tally[(r["task"], tool, arg)][arm][value] += 1
        for tool, arg, value in omissions:
            omitted[(r["task"], tool, arg)][value] += 1
    candidates = []
    for (task, tool, arg), arms_ in tally.items():
        for value in {v for c in arms_.values() for v in c}:
            holds = {a: _majority(arms_[a][value], nruns[(task, a)]) for a in ("2", "3")}
            if any(holds.values()):
                candidates.append({"task": task, "tool": tool, "arg": arg, "value": json.loads(value),
                                   "left_out": omitted[(task, tool, arg)][value],
                                   "runs": {a: f"{arms_[a][value]}/{nruns[(task, a)]}" for a in ("2", "3")},
                                   "holds": holds, "fires": all(holds.values())})
    missing = []
    for t in tasks:
        for tool, names in (t.get("not_in_registry") or {}).items():
            for k in names:
                value = next((p.get("args", {}).get(k) for p in t.get("prescribed", []) if p["tool"] == tool), None)
                missing.append({"task": t["id"], "tool": tool, "arg": k, "value": value,
                                "tried": {a: f"{tried[(t['id'], tool, k)][a]}/{nruns[(t['id'], a)]}"
                                          for a in ("2", "3")}})
    return {"rule": "rename or re-default an argument", "fires": any(c["fires"] for c in candidates),
            "split": any(any(c["holds"].values()) and not c["fires"] for c in candidates),
            "candidates": candidates, "missing_args": missing}


def _verdict(name: str, per_arm: dict) -> dict[str, Any]:
    holds = {a: bool(v["holds"]) for a, v in per_arm.items()}
    return {"rule": name, "fires": all(holds.values()), "split": any(holds.values()) and not all(holds.values()),
            "arms": per_arm}


def _invalid_for_decisions(row: dict) -> bool:
    """Setup and host failures do not measure how agents use the tools."""
    return row.get("status") in ("host_error", "harness_error") or any(
        row.get(key) for key in ("init_problems", "isolation_problems", "leak_suspects")
    )


def decision_rules(rows, calls, tasks, expanded=None, defaults=None) -> list[dict]:
    res_rows = [r for r in rows if str(r["arm"]) in ("2", "3")]
    if not res_rows:
        return []
    valid = [r for r in res_rows if not _invalid_for_decisions(r)]
    slots = {r["slot"] for r in valid}
    calls = [c for c in calls if c["slot"] in slots]
    # Merge and argument votes come only from calls. Keep all rows in their
    # denominator so invalidating a run cannot lower the two-thirds threshold.
    return [rule_merge(res_rows, calls, tasks), rule_triage(valid, calls, tasks),
            rule_read_series(valid, calls, tasks), rule_args(res_rows, calls, tasks, expanded, defaults)]


# ---------------------------------------------------------------- summaries


def summarize(rows: list[dict]) -> list[dict]:
    """Medians per host, task and arm."""
    out = []
    for (host, task, arm), rs in sorted(runs_by(rows, "host", "task", "arm").items()):
        out.append({
            "host": host, "task": task, "arm": int(arm), "runs": len(rs),
            "correct": sum(1 for r in rs if _b(r["correct"])),
            "statuses": " ".join(f"{k}:{v}" for k, v in sorted(Counter(r["status"] for r in rs).items())),
            "median_wall_s": median(r["wall_s"] for r in rs),
            "median_tokens": median(r["total_tokens"] for r in rs),
            "median_output_tokens": median(r["output_tokens"] for r in rs),
            "median_cost_usd": median(r["cost_usd"] for r in rs),
            "median_registry_calls": median(r["registry_calls"] for r in rs),
            "median_off_registry": median(_i(r["human_cli_cmds"]) + _i(r["script_cmds"]) for r in rs),
            "peak_rss_mb_max": max((float(r["peak_rss_mb"] or 0) for r in rs), default=0.0),
        })
    return out


def by_arm(rows: list[dict]) -> list[dict]:
    out = []
    for (host, arm), rs in sorted(runs_by(rows, "host", "arm").items()):
        reg = sum(_i(r["registry_calls"]) for r in rs)
        mcp = sum(_i(r["registry_calls_mcp"]) for r in rs)
        out.append({
            "host": host, "arm": int(arm), "runs": len(rs),
            "correct": f"{sum(1 for r in rs if _b(r['correct']))}/{len(rs)}",
            "median_tokens": median(r["total_tokens"] for r in rs),
            "median_cost_usd": median(r["cost_usd"] for r in rs),
            "total_cost_usd": round(sum(float(r["cost_usd"] or 0) for r in rs), 2),
            "median_wall_s": median(r["wall_s"] for r in rs),
            "registry_calls": reg, "mcp_share": f"{mcp / reg:.0%}" if reg and int(arm) == 3 else "",
            "off_registry_cmds": sum(_i(r["human_cli_cmds"]) + _i(r["script_cmds"]) for r in rs),
            "install_attempts": sum(_i(r["install_attempts"]) for r in rs),
            "flags": sum(1 for r in rs if r["init_problems"] or r["isolation_problems"] or r["leak_suspects"]),
        })
    return out


# ---------------------------------------------------------------- estimate (R3-38)


def estimate(rows: list[dict], prices: dict, pilot_runs: int = 90, full_runs_per_host: int = 275,
             cap_usd: float | None = None, timeout_sec: float = 900.0) -> dict[str, Any]:
    """Project measured per-run tokens, cost and wall time onto the pilot and the full eval.

    Uses the mean per arm (the pilot runs a third of its runs in each arm)
    and reprices the measured token mix at each model in ``prices``, so the
    estimate covers the model the user hasn't picked yet. The ceiling is the
    per-run budget cap times the run count; the machine-time ceiling is the
    15-minute timeout times the run count.
    """
    # A harness_error row measured nothing; its blank cells would only thin the means.
    real = [r for r in rows if r.get("model") != "fake" and r.get("status") != "harness_error"]
    out: dict[str, Any] = {"measured_runs": len(real), "per_host": {}}
    for host, rs in runs_by(real, "host").items():
        host = host[0]
        arms_ = runs_by(rs, "arm")

        def mean(key, group):
            vals = [float(r[key]) for r in group if r[key] not in ("", None)]
            return sum(vals) / len(vals) if vals else None

        per_arm = {a[0]: {k: mean(k, g) for k in ("input_tokens", "cache_write_tokens", "cache_read_tokens",
                                                   "output_tokens", "total_tokens", "cost_usd", "wall_s")}
                   for a, g in arms_.items()}
        # Average over arms equally: the pilot and the full eval split runs evenly across arms.
        avg = {}
        for k in next(iter(per_arm.values())):
            vals = [v[k] for v in per_arm.values() if v[k] is not None]
            avg[k] = sum(vals) / len(vals) if vals else None
        reprice = {}
        for model, p in prices.items():
            # Aliases repeat a model; another host's prices say nothing about this host's tokens.
            if "resolves_to" in p or p.get("host", "claude") != host:
                continue
            from bench.agent_eval.transcript import price_tokens

            per_run = price_tokens(avg["input_tokens"], avg["cache_write_tokens"], avg["cache_read_tokens"],
                                   avg["output_tokens"], p)
            reprice[model] = {"per_run": per_run, "pilot": round(per_run * pilot_runs, 2),
                              "full_host": round(per_run * full_runs_per_host, 2)}
        out["per_host"][host] = {
            "runs": len(rs), "per_arm": per_arm, "per_run": avg, "repriced": reprice,
            "pilot_runs": pilot_runs, "full_runs": full_runs_per_host,
            "pilot_cost_usd": None if avg["cost_usd"] is None else round(avg["cost_usd"] * pilot_runs, 2),
            "full_cost_usd": None if avg["cost_usd"] is None else round(avg["cost_usd"] * full_runs_per_host, 2),
            "pilot_tokens": round(avg["total_tokens"] * pilot_runs),
            "full_tokens": round(avg["total_tokens"] * full_runs_per_host),
            "pilot_hours": round(avg["wall_s"] * pilot_runs / 3600, 1),
            "full_hours": round(avg["wall_s"] * full_runs_per_host / 3600, 1),
            "pilot_hours_cap": round(timeout_sec * pilot_runs / 3600, 1),
            "full_hours_cap": round(timeout_sec * full_runs_per_host / 3600, 1),
            "pilot_cost_cap_usd": None if cap_usd is None else round(cap_usd * pilot_runs, 2),
        }
    return out


# ---------------------------------------------------------------- report


def _rule_line(r: dict) -> str:
    state = "FIRES" if r["fires"] else ("split (one arm only: keep the shape, record it)" if r["split"] else "doesn't fire")
    if r["rule"].startswith("rename"):
        cands = "; ".join(f"{c['task']} {c['tool']}.{c['arg']}={json.dumps(c['value'])}"
                          f"{' (left out, tool default)' if c.get('left_out') else ''} "
                          f"(arm 2 {c['runs']['2']}, arm 3 {c['runs']['3']})" for c in r["candidates"]) or "none"
        miss = "; ".join(f"{m['task']} {m['tool']}.{m['arg']}={json.dumps(m['value'])} "
                         f"(passed anyway: arm 2 {m['tried']['2']}, arm 3 {m['tried']['3']})"
                         for m in r.get("missing_args", []))
        return (f"- **{r['rule']}**: {state}. Candidates: {cands}"
                + (f". Prescribed arguments the tool doesn't have: {miss}" if miss else ""))
    parts = []
    for a, v in r["arms"].items():
        if "median_calls" in v:
            parts.append(f"arm {a} median {v['median_calls']} calls (limit {v['limit']})" if v["runs"]
                         else f"arm {a} no runs")
        elif "share" in v:
            parts.append(f"arm {a} {v['truncated']}/{v['calls']} truncated")
        else:
            parts.append(f"arm {a} " + ", ".join(
                f"{t} {d['hits']}/{d['runs']}" + (f" (extra-call count off: {d['extra_calls_off']})"
                                                  if d.get("extra_calls_off") else "")
                for t, d in v["tasks"].items()))
    return f"- **{r['rule']}**: {state}. " + "; ".join(parts)


def tree_note(git: dict) -> str:
    """What the header says about the tree measured: tool outputs change between commits (result
    fields, hints, caps), so numbers from an untagged or modified tree aren't the release's."""
    tag, dirty = str(git.get("tag") or ""), bool(git.get("dirty"))
    if tag.startswith("v") and not dirty:
        return f"Release tree: tag `{tag}`.\n"
    why = "a modified tree" if dirty else "an untagged tree"
    return (f"**Not a release build** ({why}{', tag ' + tag if tag else ''}): the tool outputs these agents saw "
            f"can differ from what ships. Quote numbers from a run on the release candidate.\n")


def write_report(out_dir: Path, rows: list[dict], calls: list[dict], tasks: list[dict], doc: dict,
                 expanded: dict | None = None, details: bool = True) -> str:
    """summary.csv, decisions.json and table.md for one results folder; returns the Markdown.

    ``details=False`` leaves out why each wrong answer was wrong (the
    checker's "got vs expected"), for the copy under bench/results, which
    agents could find while later runs are going.
    """
    meta = {}
    try:
        meta = json.loads((out_dir / "run.json").read_text())
    except (OSError, ValueError):
        pass
    summary = summarize(rows)
    write_csv(out_dir / "summary.csv", summary)
    rules = decision_rules(rows, calls, tasks, expanded, meta.get("tool_defaults"))
    (out_dir / "decisions.json").write_text(json.dumps(rules, indent=2, default=str))
    md = [f"# Agent eval {out_dir.name}\n"]
    if meta:
        md.append(f"{meta.get('resurrector', 'resurrector ?')} at `{str(meta.get('git', {}).get('commit', ''))[:9]}`, "
                  f"hosts {', '.join(f'{h} {v}' for h, v in meta.get('host_versions', {}).items()) or meta.get('hosts')}, "
                  f"settings {json.dumps(meta.get('settings', {}))}. "
                  f"{'Dry run with the fake agent: no model calls.' if meta.get('dry_run') else ''}\n")
        md.append(tree_note(meta.get("git") or {}))
    limits = meta.get("per_call_limits")
    if limits:
        md.append(f"Per-call time limits: Claude Bash and MCP {limits['claude']['mcp_tool_s']:g} s each; Codex MCP "
                  f"{limits['codex']['mcp_tool_s']:g} s, Codex shell {limits['codex']['shell']}. Run limit "
                  f"{limits['run_s']:g} s.\n")
    md.append("## By arm\n")
    md.append(markdown_table(by_arm(rows), [("host", "Host"), ("arm", "Arm"), ("runs", "Runs"), ("correct", "Correct"),
                                            ("median_tokens", "Median tokens"), ("median_cost_usd", "Median $"),
                                            ("total_cost_usd", "Total $"), ("median_wall_s", "Median s"),
                                            ("registry_calls", "Registry calls"), ("mcp_share", "Over MCP"),
                                            ("off_registry_cmds", "Off-registry cmds"),
                                            ("install_attempts", "Installs tried"), ("flags", "Flagged runs")]))
    md.append("\n## By task\n")
    md.append(markdown_table(summary, [("host", "Host"), ("task", "Task"), ("arm", "Arm"), ("runs", "Runs"),
                                       ("correct", "Correct"), ("statuses", "Statuses"),
                                       ("median_tokens", "Median tokens"), ("median_cost_usd", "Median $"),
                                       ("median_wall_s", "Median s"), ("median_registry_calls", "Registry calls"),
                                       ("median_off_registry", "Off-registry"), ("peak_rss_mb_max", "Peak MB")]))
    agree = [f"{t['id']} ({t['agrees_with']})" for t in tasks if t.get("agrees_with")]
    if agree:
        md.append(f"\nTask definitions chosen to agree with a tool's output on their bag (tasks.yaml "
                  f"`agrees_with`): {', '.join(agree)}. A Resurrector-arm win there is partly by construction.\n")
    if rules:
        md.append("\n## Decision rules\n")
        excluded = sum(_invalid_for_decisions(r) for r in rows if str(r["arm"]) in ("2", "3"))
        if excluded:
            md.append(f"Excluded {excluded} runs in arms 2 and 3 from decision evidence due to host or harness "
                      "errors, setup or isolation problems, or suspected leaks. The tables above still include "
                      "every run. The two-thirds voting threshold still uses the full run count.\n")
        md += [_rule_line(r) for r in rules]
        md.append("")
    flagged = [r for r in rows if r["init_problems"] or r["isolation_problems"] or r["leak_suspects"]
               or r["status"] not in ("correct", "wrong")]
    if flagged:
        md.append("\n## Runs to look at\n")
        for r in flagged:
            why = "; ".join(x for x in (r["status"] if r["status"] not in ("correct", "wrong") else "",
                                        r["init_problems"], r["isolation_problems"],
                                        f"touched {r['leak_suspects']}" if r["leak_suspects"] else "",
                                        r["error"]) if x)
            md.append(f"- `{r['slot']}`: {why}")
        md.append("")
    wrong = [r for r in rows if r["status"] == "wrong"]
    if wrong:
        md.append("\n## Wrong answers\n")
        if details:
            md += [f"- `{r['slot']}`: {r.get('check_detail', '')}" for r in wrong]
        else:
            md.append("Why each was wrong is in the local record (`~/agent-eval-runs/runs/<run id>/table.md`), "
                      "not here: it names expected values.\n")
            md += [f"- `{r['slot']}`" for r in wrong]
        md.append("")
    text = "\n".join(md)
    (out_dir / "table.md").write_text(text)
    return text


def estimate_markdown(est: dict) -> str:
    lines = []
    for host, e in est["per_host"].items():
        pr = e["per_run"]
        lines.append(f"**{host}** ({e['runs']} runs measured): per run (mean over arms): {pr['total_tokens']:,.0f} tokens "
                     f"({pr['input_tokens']:,.0f} input, {pr['cache_write_tokens']:,.0f} cache write, "
                     f"{pr['cache_read_tokens']:,.0f} cache read, {pr['output_tokens']:,.0f} output), "
                     f"{'$%.2f' % pr['cost_usd'] if pr['cost_usd'] is not None else 'cost not reported'}, "
                     f"{pr['wall_s']:.0f} s.\n")
        rows = [{"what": f"pilot ({e['pilot_runs']} runs)", "tokens": e["pilot_tokens"], "cost": e["pilot_cost_usd"],
                 "hours": e["pilot_hours"], "hours_cap": e["pilot_hours_cap"]},
                {"what": f"full eval, this host ({e['full_runs']} runs)", "tokens": e["full_tokens"],
                 "cost": e["full_cost_usd"], "hours": e["full_hours"], "hours_cap": e["full_hours_cap"]}]
        lines.append(markdown_table(rows, [("what", ""), ("tokens", "Tokens"), ("cost", "Cost $ (as measured)"),
                                           ("hours", "Machine h"), ("hours_cap", "Machine h at the 15 min cap")]))
        if e["repriced"]:
            rp = [{"model": m, **v} for m, v in e["repriced"].items()]
            lines.append("\nThe same token mix at other models' list prices:\n")
            lines.append(markdown_table(rp, [("model", "Model"), ("per_run", "$ per run"), ("pilot", "Pilot $"),
                                             ("full_host", "Full eval $ (this host)")]))
    return "\n".join(lines)


def load_results(out_dir: Path) -> tuple[list[dict], list[dict]]:
    """Rows and calls of a results folder, from the full local record when it exists.

    bench/results/agent_eval/<run id>/ holds the public copy (no answers,
    no call arguments); ``<runs_home>/runs/<run id>/`` holds the full one.
    """
    import csv

    from bench.agent_eval import runs_home

    local = runs_home() / "runs" / out_dir.name
    src = local if (local / "runs.csv").is_file() else out_dir

    def rd(name):
        p = src / name
        if not p.is_file():
            return []
        with open(p, newline="") as f:
            return list(csv.DictReader(f))

    return rd("runs.csv"), rd("calls.csv")
