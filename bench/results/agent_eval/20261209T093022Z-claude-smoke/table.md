# Agent eval 20261209T093022Z-claude-smoke

resurrector 0.9.0 at `aba844f10`, hosts claude 2.1.292 (Claude Code), settings {"claude_model": "fable", "claude_effort": "xhigh", "max_budget_usd": 5.0, "codex_model": "gpt-6-astra", "codex_effort": "high", "codex_tool_timeout_sec": 300}. 

**Not a release build** (a modified tree): the tool outputs these agents saw can differ from what ships. Quote numbers from a run on the release candidate.

## By arm

| Host | Arm | Runs | Correct | Median tokens | Median $ | Total $ | Median s | Registry calls | Over MCP | Off-registry cmds | Installs tried | Flagged runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| claude | 1 | 1 | 1/1 | 37,020 | 0.327 | 0.33 | 40.40 | 0 |  | 2 | 0 | 1 |
| claude | 2 | 1 | 1/1 | 63,977 | 0.431 | 0.43 | 48.10 | 0 |  | 3 | 0 | 0 |
| claude | 3 | 1 | 1/1 | 93,989 | 0.558 | 0.56 | 50.40 | 2 | 100% | 2 | 0 | 0 |


## By task

| Host | Task | Arm | Runs | Correct | Statuses | Median tokens | Median $ | Median s | Registry calls | Off-registry | Peak MB |
|---|---|---|---|---|---|---|---|---|---|---|---|
| claude | t01_drops | 1 | 1 | 1 | correct:1 | 37,020 | 0.327 | 40.40 | 0 | 2 | 311 |
| claude | t01_drops | 2 | 1 | 1 | correct:1 | 63,977 | 0.431 | 48.10 | 0 | 3 | 327 |
| claude | t01_drops | 3 | 1 | 1 | correct:1 | 93,989 | 0.558 | 50.40 | 2 | 2 | 465 |


Task definitions chosen to agree with a tool's output on their bag (tasks.yaml `agrees_with`): t01_drops (health_check). A Resurrector-arm win there is partly by construction.


## Decision rules

- **merge sync_topics into export**: doesn't fire. arm 2 t05_sync 0/0, t06_lerobot 0/0; arm 3 t05_sync 0/0, t06_lerobot 0/0
- **single triage tool**: doesn't fire. arm 2 no runs; arm 3 no runs
- **lower read_series sizes**: doesn't fire. arm 2 0/0 truncated; arm 3 0/0 truncated
- **rename or re-default an argument**: doesn't fire. Candidates: none


## Runs to look at

- `t01_drops-a1-claude-r1`: built-in tools ['Bash', 'Read', 'Write'] != ['Bash', 'Read', 'Skill', 'Write']
