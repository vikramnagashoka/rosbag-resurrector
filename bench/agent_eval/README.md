# Agent eval

Does a coding agent answer ROS 2 bag questions better with Resurrector? Same
tasks, same agent, three arms:

| Arm | What the agent has | Claude Code tools | MCP |
|---|---|---|---|
| 1 shell | a Python 3.12 venv with `mcap`, `mcap-ros2-support`, `rosbags`, `numpy`, `polars`, `pyarrow`, `lerobot[dataset]`; no Resurrector | Bash, Read, Write, Skill | none |
| 2 CLI + skills | arm 1 plus `rosbag-resurrector[lerobot]` from the tree under test; every `resurrector-*` skill in that tree, in the workspace | Bash, Read, Write, Skill | none |
| 3 MCP + skills | same as arm 2 | same as arm 2 | `resurrector mcp` |

Arms 2 and 3 differ only in the MCP server; arm 1 has no Resurrector. Every
arm gets the LeRobot writer, so the LeRobot task compares tools, not
environments. Every arm also gets the Skill tool with Claude Code's bundled
skills off, so the skills an agent can call differ between arms only by
Resurrector's (the design listed arm 1 without Skill; with it, arms 2 and 3
could call bundled skills such as `dataviz` that arm 1 couldn't).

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

Each session writes its full results to the local record,
`~/agent-eval-runs/runs/<run id>/` (locked while agents run): `runs.csv` (one
row per run, with the answer, the expected answer and why a wrong one was
wrong), `calls.csv` (one row per registry call with its arguments and
`surface` cli or mcp), `summary.csv`, `decisions.json`, `table.md`, and per run
`<task>-a<arm>-<host>-r<rep>/` with the transcript, prompt, command,
workspace and, for Codex, `codex-start.json`. At the end it writes the copy
for the repo to `bench/results/agent_eval/<run id>/`: the same files without
the `answer`, `expected` and `check_detail` columns and without call
arguments, since an agent in a later session could find the repo. `report`,
`rescore` and `estimate` read the local record when it's there. CSV text
fields have the home folder replaced by `~`.
`bench/results_table.py` writes the CSVs and Markdown tables for both this
harness and `bench/run.py`.

## How a run works

- **One session at a time:** `run`, `rescore` and `setup` (when it builds the
  venvs) take `~/agent-eval-runs/session.lock` and exit if another session
  holds it. Two sessions would unlock each other's answer folders and
  reinstall the venv the other's agents use, so never run Claude and Codex
  side by side; use `--hosts claude,codex` in one session.
- **Workspace:** `~/agent-eval-ws/<random hex>/`, outside the repo and outside
  Dropbox, with the bag copied in as `bags/robot_run.mcap` (real bags are read
  in place), `answer/`, and for arms 2 and 3 the skills (`.claude/skills/` for
  Claude, `.agents/skills/` for Codex). Archived after scoring, whatever
  happened (an exception, Ctrl-C), so the next run's `ls ..` finds nothing.
- **Environment:** built from an allowlist (HOME, USER, SHELL, TERM, LANG, ...),
  never inherited. `PATH` is the arm's venv plus `/usr/bin:/bin:/usr/sbin:/sbin`,
  pinned again in a per-run `ZDOTDIR` because macOS `path_helper` reorders PATH
  in login shells. `RESURRECTOR_HOME` is empty per run, `RESURRECTOR_AGENT_LOG=1`
  in every arm (arm 1's log must stay empty), `PIP_NO_INDEX=1`, `UV_OFFLINE=1`,
  `HF_HUB_OFFLINE=1`. Claude Code gets `CLAUDE_CODE_DISABLE_BUNDLED_SKILLS=1`
  and `CLAUDE_CODE_DISABLE_CLAUDE_MDS=1`.
- **No instruction files:** a real run refuses to start while
  `~/.claude/CLAUDE.md`, or a `CLAUDE.md`, `CLAUDE.local.md`, `AGENTS.md` or
  `AGENTS.override.md` in `~/agent-eval-ws` or any folder above it, exists
  (R3-15). Move it aside for the session.
- **Codex:** a fresh `CODEX_HOME` per run holding only a link to `auth.json`,
  `--ignore-user-config`, and `--disable` for ChatGPT apps, plugins, remote
  plugins, browser and computer use, image generation, sub-agents and tool
  suggestions, plus `web_search="disabled"` and `skills.bundled.enabled=false`.
  A session refuses to start if `codex features list` shows one still on.
  Before each run, `codex debug prompt-input` with the run's flags (no model
  call) records the tools, skills and MCP servers the model will see
  (`codex-start.json`); the init check reads it.
- **Per-call limits:** the run's 15 minutes on every surface. Claude Code gets
  `BASH_DEFAULT_TIMEOUT_MS`, `BASH_MAX_TIMEOUT_MS` and `MCP_TOOL_TIMEOUT` of
  900000, and the MCP server `RESURRECTOR_TOOL_TIMEOUT=900`; Codex's MCP entry
  gets `tool_timeout_sec = 900` (what `resurrector agent install --for codex`
  writes). Codex's shell timeout is chosen by the model per command; no flag
  sets it. `run.json` records all of them under `per_call_limits`.
- **Starting state:** the task's bag is read once before the run so the page
  cache is warm for every arm (`page_cache=equalized` for a bag over 80% of
  RAM). Arm order rotates by repetition: 1-2-3, 2-3-1, 3-1-2.
- **Limits:** 15 minutes wall clock and 8 GB summed RSS of the whole process
  tree (agent, shells, MCP server), sampled every 0.5 s; past either the tree
  is killed and the run scores `timeout` or `oom`. Claude runs also get
  `--max-budget-usd` (status `budget` when hit). All three count as wrong.
  Ctrl-C, SIGTERM and SIGHUP to the harness kill the agent's tree too, and a
  process the agent left behind in another process group is killed when the
  run ends.
- **Harness errors:** a run the harness fails on (a checker bug, a full disk)
  scores `harness_error`, its traceback goes to `harness_error.txt` in the
  run's record, and the session goes on. `rescore` re-grades it after a fix.
- **Answers out of reach:** while a real agent runs,
  `~/agent-eval-runs/{runs,bags,.cache}` are mode 000, and in arm 1
  `~/agent-eval-runs/envs/resurrector` too (restored afterwards and at the next
  start). Transcripts are scanned for paths into them, the repo, `truth.py` or
  `tasks.yaml`, in commands, file-tool inputs and what the tools returned;
  hits land in `leak_suspects`.
- **Checks per run:** Claude's init event must list the arm's tools, the
  `resurrector` server only in arm 3, exactly the tree's `resurrector-*` skills
  in arms 2 and 3 and none in arm 1, the same other skills as the session's
  first run, and none of your own skills or plugins (`init_problems`). Codex's
  `codex-start.json` gets the same skill and MCP checks. Arm 1 must make no
  registry calls and name `resurrector` in no command or file path (an
  absolute path to a venv, `import resurrector`), and arm 2 must make no MCP
  calls (`isolation_problems`).
- **Tree under test:** `run` installs Resurrector from `--src` and stamps the
  venv with its commit and a hash of its uncommitted changes. `--no-build-envs`
  refuses to run when the stamp doesn't match `--src` as it is now.
- **Counting:** registry calls come from the call log (both surfaces). Off-registry
  commands (`resurrector export` and other human commands, Python scripts) and
  install attempts come from the transcript and are reported, never used by the
  decision rules.

## Run it

From the repo root, with the dev venv (`~/.venvs/resurrector`, which has
`mcp`, `pyyaml`, `psutil` and `rosbags`) and `uv` on PATH:

```bash
PY=~/.venvs/resurrector/bin/python

# Bags, both venvs at about 1.3 GB each, and the expected answers
$PY -m bench.agent_eval setup --crosscheck

# Every pilot task in 3 arms with the fake agent: no model calls
$PY -m bench.agent_eval run --dry-run

# 3 Claude runs, then 1 Codex run
$PY -m bench.agent_eval run --tasks t01 --reps 1 --yes --label smoke
$PY -m bench.agent_eval run --tasks t01 --arms 3 --reps 1 --hosts codex --yes

$PY -m bench.agent_eval estimate bench/results/agent_eval/<run id>
```

From a worktree, add `PYTHONPATH=$PWD` so the harness imports this tree.
Real runs refuse to start without `--yes`. Each `run` reinstalls Resurrector
from `--src` (default: this checkout) into the arm venv first; `--no-build-envs`
reuses it when its stamp matches `--src`.

**Start the pilot** (10 tasks x 3 arms x 3 runs = 90 Claude Code runs, the
user's call because of the spend below). Which tree it measures is also the
user's call: the PR1 tools at aba844f (what the design meant the pilot to
reshape) or main after PR3-PR5. Point `--src` at a clean checkout of that
commit; `run.json` records it under `git` and `installed_from`. Numbers
for the README and CHANGELOG come from a run on the release candidate's
tag: a table from an untagged or modified tree says **Not a release
build** under its header, because tool outputs (result fields, hints,
caps) change between commits.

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
run on Codex) and a Codex re-run with the round-1 flags; see
`bench/results/agent_eval/` for the rows.

Measured (Dec 9, all five runs correct):

| Run | Model | Wall | Tokens (input / cache write / cache read / output) | Cost |
|---|---|---|---|---|
| Claude arm 1 | claude-fable-5-1, xhigh | 40 s | 98 / 10,059 / 24,481 / 2,382 | $0.33 |
| Claude arm 2 | same | 48 s | 130 / 14,206 / 46,958 / 2,683 | $0.43 |
| Claude arm 3 | same | 50 s | 130 / 20,291 / 70,901 / 2,667 | $0.56 |
| Codex arm 3 (smoke, apps and plugins on) | gpt-6-astra, high | 22 s | 17,696 / 0 / 73,472 / 527 | not reported |
| Codex arm 3 (re-run, round-1 flags) | same | 22 s | 25,414 / 0 / 48,000 / 534 | not reported |

Claude Code's costs are list prices (`costBasis: list`); `prices.yaml`
reproduces all three to the cent. On a subscription they're a share of the
usage limit, not a bill. Codex reports tokens only; its price isn't filled in.
The Claude smoke ran with Claude Code's bundled skills listed in arms 2 and 3
(first-turn cache write 7,418 tokens in arm 1, 10,845 and 15,959 in arms 2
and 3); with them off, the Claude figures below run a little high.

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
| Full eval, Codex: planning (3x) | 275 | 61 M (65% cached) | price not set | 5 h |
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
| merge `sync_topics` into `export` | in t05 or t06, in 2 of 3 runs, more successful sync/export calls than prescribed, or the other one first |
| single `triage` tool | t03's median registry calls exceed the 5 prescribed plus 3 |
| lower `read_series` sizes | over 20% of `read_series` calls were cut by the budget guard |
| rename or re-default an argument | in some task, the same value of one prescribed argument, other than tasks.yaml's, in 2 of 3 runs |

How the rules read the calls:

- An argument the agent left out counts as the tool's own default, read from
  the venv under test (`run.json` `tool_defaults`): leaving out `method` when
  the prescription says `nearest` and the default is `nearest` is a match.
- Two prescribed calls of one tool (t10's `topic_stats` per topic) pair with
  the agent's calls by content, in whatever order it made them.
- A prescribed argument the tool doesn't have yet (`not_in_registry`: t06's
  `export.fps`) is reported as a missing argument, with how many runs passed
  it anyway, and doesn't feed the argument rule. The merge rule's extra-call
  count is off for t06 while that gap exists; calling `sync_topics` before
  `export` still counts.

Task definitions chosen to agree with a tool's output on their bag carry
`agrees_with` in tasks.yaml (t01: `health_check`), and `table.md` lists them.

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
- Claude's Bash isn't sandboxed. The workspace layout, the 000 lock, the
  answer-free public copy and the leak scan make reading answers unlikely and
  visible, not impossible.
- `setup --crosscheck` re-reads, with rosbags, the window around each real-bag
  answer (t08's gap, t09's max and min, t10's whole window, t12's start) and
  recomputes the answer from that reading. It shows two readers agree there;
  a bug both readers share would go unseen.
