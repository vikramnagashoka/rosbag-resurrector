# Agent eval

Does a coding agent answer ROS 2 bag questions better with Resurrector? Same
tasks, same agent, three arms:

| Arm | What the agent has | Claude Code tools | MCP |
|---|---|---|---|
| 1 shell | a Python 3.12 venv with `mcap`, `mcap-ros2-support`, `rosbags`, `numpy`, `polars`, `pyarrow`, `lerobot[dataset]`; no Resurrector | Bash, Read, Write | none |
| 2 CLI + skills | arm 1 plus `rosbag-resurrector[lerobot]` from the tree under test; the three `resurrector-*` skills in the workspace | Bash, Read, Write, Skill | none |
| 3 MCP + skills | same as arm 2 | same as arm 2 | `resurrector mcp` |

Arms 2 and 3 differ only in the MCP server; arm 1 has no Resurrector. Every
arm gets the LeRobot writer, so the LeRobot task compares tools, not
environments.

Costs API money and runs locally only. CI runs the unit tests
(`tests/test_agent_eval.py`), never a model.

## Files

| File | What it is |
|---|---|
| `tasks.yaml` | the tasks: prompt, ANSWER format, truth function, checker, prescribed registry calls with expected arguments. `sets: [pilot]` marks the design's 10 pilot tasks; `full` the ~25-task eval (2 drafts so far). |
| `truth.py` | expected answers computed from the bag files with `mcap` + `mcap-ros2-support`, never Resurrector; `crosscheck` re-reads real bags with `rosbags`. Cached by bag size and mtime. |
| `checkers.py` | grades the ANSWER line: `fields` (exact, integer, number with abs/rel tolerance), `intervals`, `set`, `regex`, `utc_time`; and file checks: `parquet_sync`, `lerobot` (loads with `LeRobotDataset`). |
| `bags.py` | the bags: generated (demo, drops, stall, camera gap), the sync and undecodable test fixtures, and bench/run.py's three real baseline bags. |
| `arms.py` | the venvs, a fresh workspace per run, the agent's environment, and the `claude -p` / `codex exec` command lines. |
| `runner.py` | the run loop, the memory and time watchdog, answer locking, scoring. |
| `transcript.py` | parses Claude's stream-json and Codex's JSONL, and the call log. |
| `analyze.py` | the results table, the pilot's decision rules, the spend estimate. |
| `fake_agent.py` | the dry run's scripted agent (no model calls). |
| `prices.yaml` | per-million-token prices for repricing and for hosts that report no cost. |

Results go to `bench/results/agent_eval/<run id>/`: `runs.csv` (one row per
run), `calls.csv` (one row per registry call, with `surface` cli or mcp),
`summary.csv`, `decisions.json`, `table.md`, `run.json`, `env-freeze.txt`.
Transcripts, prompts, commands and each run's workspace stay local, under
`~/agent-eval-runs/runs/<run id>/<task>-a<arm>-<host>-r<rep>/`, since they hold
local paths. CSV text fields have the home folder replaced by `~`.
`bench/results_table.py` writes the CSVs and Markdown tables for both this
harness and `bench/run.py`.

## How a run works

- **Workspace:** `~/agent-eval-ws/<random hex>/`, outside the repo and outside
  Dropbox, with the bag copied in as `bags/robot_run.mcap` (real bags are read
  in place), `answer/`, and for arms 2 and 3 the skills (`.claude/skills/` for
  Claude, `.agents/skills/` for Codex). Archived after scoring, so the next
  run's `ls ..` finds nothing.
- **Environment:** built from an allowlist (HOME, USER, SHELL, TERM, LANG, ...),
  never inherited. `PATH` is the arm's venv plus `/usr/bin:/bin:/usr/sbin:/sbin`,
  pinned again in a per-run `ZDOTDIR` because macOS `path_helper` reorders PATH
  in login shells. `RESURRECTOR_HOME` is empty per run, `RESURRECTOR_AGENT_LOG=1`
  in every arm (arm 1's log must stay empty), `PIP_NO_INDEX=1`, `UV_OFFLINE=1`,
  `HF_HUB_OFFLINE=1`.
- **Starting state:** the task's bag is read once before the run so the page
  cache is warm for every arm (`page_cache=equalized` for a bag over 80% of
  RAM). Arm order rotates by repetition: 1-2-3, 2-3-1, 3-1-2.
- **Limits:** 15 minutes wall clock and 8 GB summed RSS of the whole process
  tree (agent, shells, MCP server), sampled every 0.5 s; past either the tree
  is killed and the run scores `timeout` or `oom`. Claude runs also get
  `--max-budget-usd` (status `budget` when hit). All three count as wrong.
- **Answers out of reach:** while a real agent runs,
  `~/agent-eval-runs/{runs,bags,.cache}` are mode 000 (restored afterwards and
  at the next start). Transcripts are scanned for paths into them, the repo,
  `truth.py` or `tasks.yaml`; hits land in `leak_suspects`.
- **Checks per run:** Claude's init event must list the arm's tools, the
  `resurrector` server only in arm 3, the three skills only in arms 2 and 3, and
  none of your own skills or plugins (`init_problems`). Arm 1 must make no
  registry calls and arm 2 no MCP calls (`isolation_problems`).
- **Counting:** registry calls come from the call log (both surfaces). Off-registry
  commands (`resurrector export` and other human commands, Python scripts) and
  install attempts come from the transcript and are reported, never used by the
  decision rules.

## Run it

From the repo root, with the dev venv (`~/.venvs/resurrector`, which has
`mcp`, `pyyaml`, `psutil` and `rosbags`) and `uv` on PATH:

```bash
PY=~/.venvs/resurrector/bin/python
# From a worktree, add PYTHONPATH=$PWD so the harness imports this tree.

$PY -m bench.agent_eval setup --crosscheck   # bags, both venvs (~1.3 GB each), expected answers
$PY -m bench.agent_eval run --dry-run        # every pilot task x 3 arms with the fake agent, no model calls
$PY -m bench.agent_eval run --tasks t01 --reps 1 --yes --label smoke          # 3 Claude runs
$PY -m bench.agent_eval run --tasks t01 --arms 3 --reps 1 --hosts codex --yes # 1 Codex run
$PY -m bench.agent_eval estimate bench/results/agent_eval/<run id>
```

Real runs refuse to start without `--yes`. Each `run` reinstalls Resurrector
from `--src` (default: this checkout) into the arm venv first; `--no-build-envs`
reuses it as is.

**Start the pilot** (10 tasks x 3 arms x 3 runs = 90 Claude Code runs, the
user's call because of the spend below):

```bash
$PY -m bench.agent_eval run --set pilot --reps 3 --hosts claude --yes --label pilot \
    --claude-model fable --claude-effort xhigh --max-budget-usd 5
```

Settings default to the maintainer's own Claude Code settings (`fable`,
`xhigh`; Claude Code 2.1.292 resolves `fable` to claude-fable-5-1) and Codex
config (`gpt-6-astra`, `high`); `--claude-model sonnet` etc. change them. The
resolved model is recorded per run.

## Spend estimate (R3-38)

From the smoke on Dec 9 (task t01, one run per arm on Claude Code, one arm-3
run on Codex); see `bench/results/agent_eval/` for the rows.

Measured (Dec 9, all four runs correct):

| Run | Model | Wall | Tokens (input / cache write / cache read / output) | Cost |
|---|---|---|---|---|
| Claude arm 1 | claude-fable-5-1, xhigh | 40 s | 98 / 10,059 / 24,481 / 2,382 | $0.33 |
| Claude arm 2 | same | 48 s | 130 / 14,206 / 46,958 / 2,683 | $0.43 |
| Claude arm 3 | same | 50 s | 130 / 20,291 / 70,901 / 2,667 | $0.56 |
| Codex arm 3 | gpt-6-astra, high | 22 s | 17,696 / 0 / 73,472 / 527 | not reported |

Claude Code's costs are list prices (`costBasis: list`); `prices.yaml`
reproduces all three to the cent. On a subscription they're a share of the
usage limit, not a bill. Codex reports tokens only; its price isn't filled in.

t01 is one of the simpler tasks (one script, 4 to 6 turns). The real-bag
tasks, the LeRobot export and the custom-message task take more turns, so the
planning figure is 3x the t01 mean, and the ceiling is the per-run caps.

| | Runs | Tokens | Cost | Machine time |
|---|---|---|---|---|
| Pilot, Claude, fable xhigh: t01 floor | 90 | 5.8 M | $40 | 1.2 h |
| Pilot: planning (3x) | 90 | 17.5 M | $120 | 3.5 h |
| Pilot: ceiling ($5 cap, 15 min timeout) | 90 | | $450 | 22.5 h |
| Full eval, Claude (225 cold + 50 warm): planning (3x) | 275 | 54 M | $360 | 10.5 h |
| Full eval, Claude: ceiling | 275 | | $1,375 | 69 h |
| Full eval, Codex: planning (3x) | 275 | 76 M (80% cached) | price not set | 5 h |
| Full eval, Codex: ceiling | 275 | | no cap flag | 69 h |

The same t01 token mix at other Claude models (`estimate` reprices it):
$0.44 per run on fable 5.1, $0.35 on fable 5.2, $0.18 on opus 5.5, $0.09 on
sonnet 5.5, so the pilot's planning figure is about $120, $95, $50 or $25.

`python -m bench.agent_eval estimate <results folder>` recomputes all of
this from any results folder, so the pilot's first runs can replace the
3x assumption with measured numbers.

## Decision rules

The pilot applies the design doc's rules (`analyze.py`), each only when it
holds in both Resurrector arms; a rule that holds in one arm is reported as a
split and the current shape stays:

| Rule | Holds in an arm when |
|---|---|
| merge `sync_topics` into `export` | in t05 or t06, in 2 of 3 runs, more sync/export calls than prescribed, or the other one first |
| single `triage` tool | t03's median registry calls exceed the 5 prescribed plus 3 |
| lower `read_series` sizes | over 20% of `read_series` calls were cut by the budget guard |
| rename or re-default an argument | in some task, the same non-prescribed value of one argument in 2 of 3 runs |

`table.md` also reports the share of arm-3 registry calls made over MCP
(R3-18): arm 3 keeps Bash and the skills name the CLI form of each tool, so
it can use either.

## Known limits

- Two of the ~25 full-eval tasks are drafted (`t11`, `t12`); the other ~13 and
  the warm-cache repetition (design: 50 extra runs per host) come with step 9.
- The dry run's fake agent writes Claude's transcript format only; the Codex
  parser is covered by unit tests and the Codex smoke.
- The `lerobot` check needs the Resurrector venv (it has `lerobot`); without
  it task 6 can't pass.
- Claude's Bash isn't sandboxed. The workspace layout, the 000 lock and the
  leak scan make reading answers unlikely and visible, not impossible.
