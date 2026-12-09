"""Results table, the pilot's decision rules, and the spend estimate.

Decision rules (design doc "Decision rules"). A rule fires only when it
holds in both Resurrector arms; when it holds in one, the table says so
and the current shape stays.

| Rule | Holds in an arm when |
|---|---|
| merge sync_topics into export | in t05 or t06, in at least 2/3 of runs, the agent makes more sync_topics/export calls than prescribed, or calls the other one first |
| single triage tool | t03's median registry calls exceed the prescribed count plus 3 |
| lower read_series sizes | over 20% of logged read_series calls were cut by the budget guard (``truncated``) |
| rename or re-default an argument | in some task, the same non-prescribed value of one argument shows up in at least 2/3 of runs |

Registry calls come from the call log only; off-registry commands
(``resurrector export``, Python scripts) are reported next to them and
never feed a rule. Arm 3's share of calls made over MCP answers R3-18.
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
    prescribed = {t["id"]: [p["tool"] for p in t.get("prescribed", []) if p["tool"] in SYNC_EXPORT] for t in tasks}
    per_arm: dict[str, dict] = {}
    for arm in ("2", "3"):
        detail = {}
        for tid in MERGE_TASKS:
            runs = [r for r in rows if r["task"] == tid and str(r["arm"]) == arm]
            hits = 0
            for r in runs:
                se = [c["tool"] for c in by_slot.get(r["slot"], []) if c["tool"] in SYNC_EXPORT]
                want = prescribed.get(tid, [])
                if len(se) > len(want) or (se and want and se[0] != want[0]):
                    hits += 1
            detail[tid] = {"runs": len(runs), "hits": hits, "holds": _majority(hits, len(runs))}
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


def _norm(v: Any, ws_hint: str = "") -> Any:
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


def _same_path(got: Any, want: Any) -> bool:
    """A relative path the agent passed names the same file as the prescribed absolute one."""
    return isinstance(got, str) and isinstance(want, str) and want.endswith(got.lstrip("./")) and bool(got)


def rule_args(rows, calls, tasks, expanded: dict[str, list[dict]] | None = None) -> dict[str, Any]:
    """Per task, prescribed tool and argument: values agents passed that differ from tasks.yaml.

    ``expanded`` maps a slot to its prescribed calls with ``{bag}`` and
    ``{msg_dir}`` filled in (the runner knows the workspace paths); without
    it those arguments are skipped. An argument the agent left out counts
    as the value ``"<default>"``.
    """
    by_slot = calls_by_slot(calls)
    tally: dict[tuple, dict[str, Counter]] = defaultdict(lambda: defaultdict(Counter))
    nruns: Counter = Counter()
    for r in rows:
        arm = str(r["arm"])
        if arm not in ("2", "3"):
            continue
        task = next((t for t in tasks if t["id"] == r["task"]), None)
        if task is None:
            continue
        nruns[(r["task"], arm)] += 1
        presc = (expanded or {}).get(r["slot"]) or task.get("prescribed", [])
        made = by_slot.get(r["slot"], [])
        seen: Counter = Counter()
        for p in presc:
            # The i-th prescribed call of a tool against the agent's i-th call of it.
            same = [c for c in made if c["tool"] == p["tool"]]
            i = seen[p["tool"]]
            seen[p["tool"]] += 1
            if i >= len(same):
                continue
            got_args = _args(same[i])
            for k, want in p.get("args", {}).items():
                if isinstance(want, str) and "{" in want:
                    continue  # placeholder not expanded: nothing to compare against
                got = got_args.get(k, "<default>")
                if got == "<default>" or (_norm(got) != _norm(want) and not _same_path(got, want)):
                    tally[(r["task"], p["tool"], k)][arm][json.dumps(_norm(got), sort_keys=True)] += 1
    candidates = []
    for (task, tool, arg), arms_ in tally.items():
        for value in {v for c in arms_.values() for v in c}:
            holds = {a: _majority(arms_[a][value], nruns[(task, a)]) for a in ("2", "3")}
            if any(holds.values()):
                candidates.append({"task": task, "tool": tool, "arg": arg, "value": json.loads(value),
                                   "runs": {a: f"{arms_[a][value]}/{nruns[(task, a)]}" for a in ("2", "3")},
                                   "holds": holds, "fires": all(holds.values())})
    return {"rule": "rename or re-default an argument", "fires": any(c["fires"] for c in candidates),
            "split": any(any(c["holds"].values()) and not c["fires"] for c in candidates),
            "candidates": candidates}


def _verdict(name: str, per_arm: dict) -> dict[str, Any]:
    holds = {a: bool(v["holds"]) for a, v in per_arm.items()}
    return {"rule": name, "fires": all(holds.values()), "split": any(holds.values()) and not all(holds.values()),
            "arms": per_arm}


def decision_rules(rows, calls, tasks, expanded=None) -> list[dict]:
    res_rows = [r for r in rows if str(r["arm"]) in ("2", "3")]
    if not res_rows:
        return []
    return [rule_merge(rows, calls, tasks), rule_triage(rows, calls, tasks),
            rule_read_series(rows, calls, tasks), rule_args(rows, calls, tasks, expanded)]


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
    real = [r for r in rows if r.get("model") != "fake"]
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
        cands = "; ".join(f"{c['task']} {c['tool']}.{c['arg']}={json.dumps(c['value'])} "
                          f"(arm 2 {c['runs']['2']}, arm 3 {c['runs']['3']})" for c in r["candidates"]) or "none"
        return f"- **{r['rule']}**: {state}. Candidates: {cands}"
    parts = []
    for a, v in r["arms"].items():
        if "median_calls" in v:
            parts.append(f"arm {a} median {v['median_calls']} calls (limit {v['limit']})" if v["runs"]
                         else f"arm {a} no runs")
        elif "share" in v:
            parts.append(f"arm {a} {v['truncated']}/{v['calls']} truncated")
        else:
            parts.append(f"arm {a} " + ", ".join(f"{t} {d['hits']}/{d['runs']}" for t, d in v["tasks"].items()))
    return f"- **{r['rule']}**: {state}. " + "; ".join(parts)


def write_report(out_dir: Path, rows: list[dict], calls: list[dict], tasks: list[dict], doc: dict,
                 expanded: dict | None = None) -> str:
    """summary.csv, decisions.json and table.md for one results folder; returns the Markdown."""
    summary = summarize(rows)
    write_csv(out_dir / "summary.csv", summary)
    rules = decision_rules(rows, calls, tasks, expanded)
    (out_dir / "decisions.json").write_text(json.dumps(rules, indent=2, default=str))
    meta = {}
    try:
        meta = json.loads((out_dir / "run.json").read_text())
    except (OSError, ValueError):
        pass
    md = [f"# Agent eval {out_dir.name}\n"]
    if meta:
        md.append(f"{meta.get('resurrector', 'resurrector ?')} at `{str(meta.get('git', {}).get('commit', ''))[:9]}`, "
                  f"hosts {', '.join(f'{h} {v}' for h, v in meta.get('host_versions', {}).items()) or meta.get('hosts')}, "
                  f"settings {json.dumps(meta.get('settings', {}))}. "
                  f"{'Dry run with the fake agent: no model calls.' if meta.get('dry_run') else ''}\n")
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
    if rules:
        md.append("\n## Decision rules\n")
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
        md += [f"- `{r['slot']}`: {r['check_detail']}" for r in wrong]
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
    import csv

    def rd(name):
        p = out_dir / name
        if not p.is_file():
            return []
        with open(p, newline="") as f:
            return list(csv.DictReader(f))

    return rd("runs.csv"), rd("calls.csv")
