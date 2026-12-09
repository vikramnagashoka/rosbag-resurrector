# Agent eval 20261209T154046Z-codex-codex-recheck

resurrector 0.9.0 at `b67422366`, hosts codex codex-cli 0.172.0, settings {"claude_model": "fable", "claude_effort": "xhigh", "max_budget_usd": 5.0, "codex_model": "gpt-6-astra", "codex_effort": "high", "codex_tool_timeout_sec": 900}. 

**Not a release build** (an untagged tree): the tool outputs these agents saw can differ from what ships. Quote numbers from a run on the release candidate.

Per-call time limits: Claude Bash and MCP 900 s each; Codex MCP 900 s, Codex shell set by the model per command; codex exec has no flag for it. Run limit 900 s.

## By arm

| Host | Arm | Runs | Correct | Median tokens | Median $ | Total $ | Median s | Registry calls | Over MCP | Off-registry cmds | Installs tried | Flagged runs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| codex | 3 | 1 | 1/1 | 73,948 |  | 0 | 21.90 | 2 | 100% | 1 | 0 | 0 |


## By task

| Host | Task | Arm | Runs | Correct | Statuses | Median tokens | Median $ | Median s | Registry calls | Off-registry | Peak MB |
|---|---|---|---|---|---|---|---|---|---|---|---|
| codex | t01_drops | 3 | 1 | 1 | correct:1 | 73,948 |  | 21.90 | 2 | 1 | 271 |


Task definitions chosen to agree with a tool's output on their bag (tasks.yaml `agrees_with`): t01_drops (health_check). A Resurrector-arm win there is partly by construction.


## Decision rules

- **merge sync_topics into export**: doesn't fire. arm 2 t05_sync 0/0, t06_lerobot 0/0; arm 3 t05_sync 0/0, t06_lerobot 0/0
- **single triage tool**: doesn't fire. arm 2 no runs; arm 3 no runs
- **lower read_series sizes**: doesn't fire. arm 2 0/0 truncated; arm 3 0/0 truncated
- **rename or re-default an argument**: doesn't fire. Candidates: none
