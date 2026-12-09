"""Agent eval: does an agent answer bag questions better with Resurrector?

Three arms on the same tasks (design doc "Pilot design"): a shell with
mcap/rosbags and no Resurrector, Resurrector's CLI plus skills, and
Resurrector's MCP server plus skills. See README.md for how to run it.

Run from the repo root: ``python -m bench.agent_eval --help``.
"""

from __future__ import annotations

import os
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
EVAL_DIR = Path(__file__).resolve().parent
TASKS_FILE = EVAL_DIR / "tasks.yaml"
RESULTS_DIR = REPO / "bench" / "results" / "agent_eval"


def runs_home() -> Path:
    """Where bags, environments, workspaces and transcripts live.

    ``AGENT_EVAL_HOME``, default ``~/agent-eval-runs``: outside the repo (no
    project CLAUDE.md or AGENTS.md applies to a run) and outside synced
    folders (Dropbox would upload every transcript and export).
    """
    return Path(os.environ.get("AGENT_EVAL_HOME", "~/agent-eval-runs")).expanduser()
