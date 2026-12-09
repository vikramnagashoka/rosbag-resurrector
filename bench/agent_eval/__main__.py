"""``python -m bench.agent_eval``: set up, dry-run, run, and analyze the agent eval.

Run from the repo root with the dev venv (README.md has the full recipe)::

    PY=~/.venvs/resurrector/bin/python
    $PY -m bench.agent_eval setup                     # bags, arm venvs, expected answers
    $PY -m bench.agent_eval run --dry-run             # every pilot task, fake agent, no model calls
    $PY -m bench.agent_eval run --tasks t01 --reps 1  # one task, three arms, Claude Code
    $PY -m bench.agent_eval report bench/results/agent_eval/<run>
    $PY -m bench.agent_eval estimate bench/results/agent_eval/<run>
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from bench.agent_eval import REPO, RESULTS_DIR


def _hosts_settings(a):
    from bench.agent_eval import arms

    hs = arms.HostSettings()
    for k in ("claude_model", "claude_effort", "max_budget_usd", "codex_model", "codex_effort"):
        v = getattr(a, k, None)
        if v is not None:
            setattr(hs, k, v)
    return hs


def cmd_setup(a) -> int:
    from bench.agent_eval import arms, bags, runner, truth

    print("bags:")
    all_ = bags.all_bags()
    for k, b in all_.items():
        print(f"  {k:<20} {b.kind:<9} {b.size / 1e9:8.3f} GB  {b.problem or b.path}")
    if not a.no_envs:
        envs = arms.build_envs(a.src.resolve())
        print(f"venvs: {envs.shell}, {envs.resurrector} ({envs.resurrector_version})")
    doc, tasks = runner.load_tasks(a.set)
    print("expected answers:")
    for t in tasks:
        if all_[t["bag"]].problem:
            print(f"  {t['id']:<18} SKIPPED: bag {t['bag']} unavailable")
            continue
        ans = truth.answer(t, all_)
        print(f"  {t['id']:<18} {json.dumps({k: v for k, v in ans.items() if k != 'values'})[:110]}")
        if a.crosscheck and all_[t["bag"]].kind == "real":
            cc = truth.crosscheck(t, all_)
            print(f"  {'':<18} rosbags cross-check: {'ok' if cc['ok'] else 'MISMATCH'} {cc}")
    return 0


def cmd_run(a) -> int:
    from bench.agent_eval import runner

    hosts = [h.strip() for h in a.hosts.split(",") if h.strip()]
    if a.dry_run:
        hosts = ["claude"]  # the fake agent writes Claude's transcript format
    elif not a.yes:
        n = len(runner.plan(runner.load_tasks(a.set, a.tasks)[1], a.arms, a.reps, hosts))
        print(f"This starts {n} real agent runs on {', '.join(hosts)} and spends API money "
              f"(up to ${a.max_budget_usd:g} per Claude run). Re-run with --yes to start.", file=sys.stderr)
        return 2
    runner.run_session(set_name=a.set, task_ids=a.tasks, arm_list=a.arms, reps=a.reps, hosts=hosts,
                       dry_run=a.dry_run, hs=_hosts_settings(a), src=a.src.resolve(), label=a.label,
                       out_root=a.out, timeout=a.timeout, rss_limit=int(a.rss_limit_gb * 1024**3),
                       build_envs=not a.no_build_envs, keep_workspaces=not a.discard_workspaces)
    return 0


def cmd_report(a) -> int:
    from bench.agent_eval import analyze, runner

    rows, calls = analyze.load_results(a.results)
    meta = json.loads((a.results / "run.json").read_text())
    doc, tasks = runner.load_tasks("all", meta.get("tasks"))
    pres = a.results / "prescribed.json"
    expanded = json.loads(pres.read_text()) if pres.is_file() else None
    print(analyze.write_report(a.results, rows, calls, tasks, doc, expanded))
    return 0


def cmd_rescore(a) -> int:
    from bench.agent_eval import runner

    runner.rescore(a.results)
    print((a.results / "table.md").read_text())
    return 0


def cmd_estimate(a) -> int:
    from bench.agent_eval import analyze, runner

    rows, _ = analyze.load_results(a.results)
    meta = json.loads((a.results / "run.json").read_text())
    est = analyze.estimate(rows, runner.load_prices(), a.pilot_runs, a.full_runs,
                           cap_usd=meta.get("settings", {}).get("max_budget_usd"),
                           timeout_sec=meta.get("timeout_sec", 900))
    (a.results / "estimate.json").write_text(json.dumps(est, indent=2))
    md = analyze.estimate_markdown(est)
    (a.results / "estimate.md").write_text(md)
    print(md)
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m bench.agent_eval", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("setup", help="write the bags, build the arm venvs, print the expected answers")
    p.add_argument("--set", default="all", choices=("pilot", "full", "all"))
    p.add_argument("--src", type=Path, default=REPO, help="Resurrector source tree to install in arms 2 and 3")
    p.add_argument("--no-envs", action="store_true", help="skip building the venvs")
    p.add_argument("--crosscheck", action="store_true", help="re-read a window of each real bag with rosbags")
    p.set_defaults(fn=cmd_setup)

    p = sub.add_parser("run", help="run tasks x arms x reps (real hosts need --yes)")
    p.add_argument("--set", default="pilot", choices=("pilot", "full", "all"))
    p.add_argument("--tasks", nargs="*", help="task ids or prefixes (t01 t03 ...); default: the whole set")
    p.add_argument("--arms", type=lambda s: [int(x) for x in s.split(",")], default=[1, 2, 3])
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--hosts", default="claude", help="claude, codex or claude,codex")
    p.add_argument("--dry-run", action="store_true", help="fake agent, no model calls")
    p.add_argument("--yes", action="store_true", help="confirm real runs (they cost money)")
    p.add_argument("--claude-model", dest="claude_model")
    p.add_argument("--claude-effort", dest="claude_effort")
    p.add_argument("--max-budget-usd", dest="max_budget_usd", type=float, default=5.0,
                   help="per Claude run; Claude Code stops the run past it (counted as status budget)")
    p.add_argument("--codex-model", dest="codex_model")
    p.add_argument("--codex-effort", dest="codex_effort")
    p.add_argument("--timeout", type=float, default=900.0, help="seconds per run (design: 15 min)")
    p.add_argument("--rss-limit-gb", type=float, default=8.0, help="process-tree memory cap per run")
    p.add_argument("--src", type=Path, default=REPO)
    p.add_argument("--out", type=Path, default=RESULTS_DIR)
    p.add_argument("--label", default="")
    p.add_argument("--no-build-envs", action="store_true", help="reuse the venvs as they are")
    p.add_argument("--discard-workspaces", action="store_true", help="don't keep each run's workspace")
    p.set_defaults(fn=cmd_run)

    p = sub.add_parser("report", help="rewrite summary.csv, decisions.json and table.md for a results folder")
    p.add_argument("results", type=Path)
    p.set_defaults(fn=cmd_report)

    p = sub.add_parser("rescore", help="grade a results folder again from its transcripts (after a harness fix)")
    p.add_argument("results", type=Path)
    p.set_defaults(fn=cmd_rescore)

    p = sub.add_parser("estimate", help="project a results folder's per-run cost onto the pilot and full eval")
    p.add_argument("results", type=Path)
    p.add_argument("--pilot-runs", type=int, default=90)
    p.add_argument("--full-runs", type=int, default=275, help="per host (design: 225 cold + 50 warm)")
    p.set_defaults(fn=cmd_estimate)

    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
