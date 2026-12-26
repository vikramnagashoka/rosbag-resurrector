# Architecture

*How RosBag Resurrector is built, and why it's built that way. A five-minute
read covering the system shape, the decisions that carry load, and what I'd do
differently. Last updated for v0.10.0 (December 2026).*

## The problem and its constraints

Robotics teams record terabytes of ROS 2 bags and analyze almost none of them.
The tooling gap isn't visualization — Foxglove and PlotJuggler are excellent —
it's the *data platform* layer: treating a bag like a queryable dataset,
validating it, comparing runs, and turning it into ML training data without a
graveyard of throwaway scripts.

Three constraints shaped everything:

1. **Bags are bigger than RAM.** A single topic can hold tens of millions of
   messages. Any code path that materializes "the whole topic" will eventually
   OOM on a real bag.
2. **No ROS install.** The audience includes ML engineers who have never
   sourced a ROS workspace. Everything must work from `pip install` — parsing
   CDR bytes directly rather than shelling out to ROS tooling. Two things
   can't: a SQLite recording (`.db3`) is converted to MCAP once by `ros2 bag
   convert`, and live bridging needs `rclpy`, which only a ROS 2 install has.
3. **Single-user, localhost.** This is a developer workbench, not a team SaaS.
   The security model is bind-to-127.0.0.1 plus path validation — deliberately
   not auth/RBAC/multi-tenancy, which would be a different project.

## System shape

```mermaid
flowchart LR
    subgraph ingest["ingest/"]
        SC[scanner<br/>discovery + fingerprint] --> IX[(DuckDB index<br/>bags · topics · tags<br/>CLIP embeddings)]
        PA[parser<br/>indexed MCAP read<br/>schema-built decoders]
        HC[health checks<br/>streaming, 5 dimensions]
    end
    subgraph core["core/"]
        BF[BagFrame / TopicView<br/>iter_chunks 50k]
        SY[sync engines<br/>eager + streaming]
        EX[exporters<br/>Parquet · HDF5 · CSV · NumPy<br/>Zarr · LeRobot · RLDS]
        QC[contracts + QC + reports]
    end
    subgraph surfaces["surfaces"]
        CLI[Typer CLI]
        API[FastAPI dashboard]
        NB[React notebook UI<br/>ten cell types]
        BR[PlotJuggler WS bridge]
        AG[agent tools<br/>MCP server · resurrector tool<br/>skills]
    end
    BAG[(.mcap / .bag / .db3)] --> PA --> BF
    BAG --> SC
    BF --> SY --> EX
    BF --> HC --> IX
    BF --> EX
    BF --> QC
    IX --> API
    BF --> API --> NB
    CLI --> BF
    BR --> BAG
    BF --> AG
    HC --> AG
```

One mental model: **`BagFrame` is the front door, chunks are the currency.**
Everything downstream — health, sync, export, plotting — consumes bounded
chunks from `iter_chunks()`, never whole topics.

## The decisions that carry load

### 1. Memory is bounded by chunk size, not bag size — and CI enforces it

The performance contract, stated once and policed everywhere: memory scales
with the configured chunk size (default 50,000 rows), not with bag size, topic
size, or export size. Aggregations that look batch-shaped are implemented as
running state — Welford accumulators for statistics, per-topic bin counters
for density, bounded lookahead buffers for sync.

The part that makes this an architecture rather than an aspiration: a
dedicated **memory-regression suite** (`tests/test_streaming_oom.py`, its own
CI job) measures peak RSS on synthetic bags and fails on regressions. Every
new hot path is required to add a case. Two escape hatches exist and are
documented as exceptions: eager `to_polars()`-style calls refuse topics over
`LARGE_TOPIC_THRESHOLD` (1M messages) unless forced, and the NumPy exporter
hard-caps at 1M rows with a typed error naming the alternative. LeRobot
export is a softer third: it streams its input but holds one episode's frame
grid, because LeRobot's own writer buffers an episode before saving it.

*Tradeoff:* streaming implementations of everything cost real complexity —
the streaming health checker and sync engine are the hardest code in the repo.
The compensation is that "works on the demo bag" and "works on the 100GB
field-test bag" are the same claim.

### 2. Two sync engines, tested against each other

Time-aligning topics recorded at different rates is the workhorse operation
behind cross-topic analysis and ML export. There are two implementations
behind one API: an **eager** engine (vectorized `np.searchsorted`, fastest
when topics fit the 1M-message threshold) and a **streaming** engine
(per-topic lookahead buffers bounded at `max_topic_rate × 2 × tolerance`
for `nearest`, default tolerance 50ms, and two samples for the other
methods). `engine="auto"` picks per-bag.

Two engines invite drift, so the test suite runs both against nine edge-case
fixture bags and random topics with gaps, late starts and early ends, and
asserts identical output for every method, with and without a tolerance,
dtypes included — covering the subtle cases (tie-breaking prefers
the later sample to match `searchsorted` semantics; out-of-order handling is
tested at the row-iterator level because MCAP readers re-sort on read).
`nearest` and `sample_and_hold` are also checked against
`pandas.merge_asof`, so both engines can't be wrong together. The
differences that remain (mainly columns and dtypes fixed from each topic's
first 50,000 messages) are listed in `sync.py`'s module docstring.

*Tradeoff:* double maintenance. Accepted because each engine wins its regime
by a wide margin, and the equivalence tests turn "two implementations" from a
correctness risk into mutual verification.

### 3. DuckDB as the fleet index — with append-only migrations

Bag discovery writes to a single-file DuckDB database: bag metadata, topics,
tags, health scores, and CLIP frame embeddings (searched with
`list_cosine_similarity` at query time — no vector database dependency).
DuckDB fits the localhost-workbench shape: zero-ops, columnar, fast analytical
scans, one file to delete.

Schema changes go through a forward-only migration list — append new
migrations, never edit or reorder past ones — with a CI test that upgrades a
frozen old-format database. This discipline came from a real incident: an
early field was named `sha256` while only hashing the first megabyte. The fix
(honest `fingerprint` vs. opt-in `sha256_full`) shipped as migration #1, and
existing indexes upgraded transparently.

### 4. Optional heaviness behind capability gates

The heavy dependencies — CLIP/torch for semantic search, TensorFlow for RLDS,
LeRobot (torch, Python 3.12+) for LeRobot export — live behind pip extras, and
`rclpy` for live bridging comes from a sourced ROS 2. The architecture-level
piece is a **runtime capability registry**: one module probes what's importable
and every surface (CLI `doctor`, dashboard cells, export dialog) renders the
same honest state — available, or a copy-pasteable install command. The search
cell, for example, pre-checks both the vision extra and the bag's frame-index
status the moment it's added, instead of letting a 500 surface after the user
types a query.

*Why it matters:* the difference between "the tool feels broken" and "the tool
told me exactly what to install" is most of the difference between a dropped
and a retained first-time user.

### 5. The notebook UI: a new view of the data is a cell

The v0.8 frontend rebuilt the dashboard around one rule: a new view of the data
ships as a **cell type**, not as a page. There are ten (plot, transform,
statistics, health, sync, cross-bag compare, camera, 3D scene, semantic search,
free-form Polars query). The classic pages remain for what has no cell yet:
trim, bookmarks, the density ribbon, search across all bags. Cells share
infrastructure — a linked time cursor, collapse/guide/delete chrome, a command
palette that falls back to "run as query" for unrecognized input. The claim
this makes about scaling: the surface grows by adding cell renderers, and the
Playwright e2e suite (behavioral + visual baselines) grows a spec per cell.

### 6. Agent tools: one implementation, bounded output

`resurrector/agent/` gives coding agents (Claude Code, Codex, Cursor, VS Code
Copilot) thirteen tools over the same core: `bag_summary`, `health_check`,
`topic_stats`, `read_series`, `find_events`, `explain_window`, `get_frame`,
`sync_topics`, `export`, `compare_bags`, `run_qc`, `find_bags` and
`load_definitions`.

```
            resurrector/agent/tools.py   (registry: typed args in, JSON-able dicts out)
               |                    |                       |
   resurrector mcp (server.py)   resurrector tool NAME   --json on info, health, list, ...
   stdio, or HTTP on 127.0.0.1   same JSON on stdout     (the tool's dict where one exists)
               |
   skills/*/SKILL.md (also served as MCP prompts) call the tools, or the CLI without MCP
               |
   installed by: resurrector agent install (install.py) | Claude Code plugin | npx skills add
```

- **One implementation.** `tools.py` holds every tool and its registry entry
  (description, argument schema, read-only flag). The MCP server, `resurrector
  tool` and the read commands' `--json` all call it, so an agent gets the same
  result whichever surface it reaches. `scripts/gen_agent_docs.py` writes each
  skill's `references/tools.md` from the registry, and a test fails when it's
  stale.
- **The output contract, next to the memory contract.** A tool's output is
  bounded by a configured size, not by bag, topic or export size: 24 KB of
  JSON per result (`RESURRECTOR_AGENT_MAX_BYTES`). Each tool caps its own lists
  (topics 200, issues 50, events 50, series 2000 points); `budget.finalize`
  measures the result as sent (`json.dumps`, so a CJK character costs 6
  bytes) and halves the biggest list or topic mapping until it fits, then
  lists nested inside entries. A list `x` that was cut has `x_total`,
  `x_truncated` and `x_hint`, which names the argument that gets the rest; a
  test checks every hint against the tool's signature. Fewer entries, never
  fewer digits: samples, extremes and integers are exact. Anything bigger (synced tables, exports, frames) goes to a file under
  the output folder and the result returns the path and a five-row preview.
  The memory-regression job runs each streaming tool on a 100 s and an 800 s
  synthetic bag and checks both bounds: bytes under budget, and peak memory
  under a cap that doesn't grow with the bag. A new tool adds a case.
- **Errors are data.** Every failure comes back as JSON with a `code`
  (`undecodable_topics`, `large_topic`, `path_not_allowed`, `timeout_risk`,
  ...) and a hint naming the follow-up call. A topic with no usable message
  definition is asked about through MCP elicitation where the host supports
  it (load `.msg` definitions, health only, or stop), and returned as that
  error otherwise.
- **The localhost model, unchanged.** Tools read only under the allowed roots
  and write only under the output folder. `load_definitions` takes `.msg`
  folders, never Python. Strings from the bag are cut to 200 characters and
  the server's instructions call them data. stdout carries only the protocol:
  `tools.call` runs each tool with stdout pointed at stderr.
- **Long calls.** Hosts cut tool calls off (Codex at 60 s by default).
  `agent install` sets `RESURRECTOR_TOOL_TIMEOUT` to the timeout it writes for
  the host, and a call estimated to run past it is refused up front with
  `timeout_risk` and the terminal command that does the same work. Long tools
  report MCP progress and stop at the next chunk when the host cancels.

*Tradeoff:* the agent never writes the DuckDB index. DuckDB lets only one
process open a file read-write, and the dashboard may hold it, so
`find_bags` reads the index read-only and falls back to walking the folder.
That costs a scan on big folders; it buys an MCP server that never blocks or
corrupts the dashboard's index.

## Numbers that keep it honest

- 8,103 backend tests · 498 frontend unit tests · 240 Playwright e2e (232
  behavioral, 8 visual), plus a 54-test memory-regression CI job
- CI matrix: Python 3.10–3.14 · 8 optional-extra installs (LeRobot
  exports round-tripped through the real library) · wheel-install
  smoke test · frontend build · e2e
- 20 releases on PyPI; exporters to 7 formats (5 chunk-streamed, synced or not)
- Benchmarked on three public ROS 2 datasets up to 55.7 GB (`bench/`):
  streaming every topic peaks at 242 to 288 MB from a 17.5 GB to a
  55.7 GB bag
- 5 streaming health dimensions: rate stability, size anomalies, missing
  messages and time gaps, timestamp ordering, topic completeness

## What I'd do differently

- **Exports are still request-bound.** The dashboard scans in a background
  job (`POST /api/jobs/scan`) with progress and a stop button, but its exports
  run inside HTTP requests. Moving them to jobs is the next structural change.
- **`dashboard/api.py` is a 4,100-line monolith.** Splitting it is cosmetic
  next to the streaming work, which is exactly why it hasn't happened — but it
  taxes every new endpoint now.
- **Expressions are per-topic.** They are Polars expressions limited to a list
  (numbers, text, operators, methods on columns; `validate_polars_expression`)
  and operate on one topic's frame; cross-topic joins still route through `sync()`. A
  multi-topic query surface is the natural next extension.
- **Visual baselines are macOS-only.** The e2e visual suite runs locally, not
  in CI, until Linux baselines land — so the maintainer is the gate for pixel
  regressions. Honest, but a bus-factor of one.
- **Lint/typing came late.** CI checks syntax, undefined names and unused
  imports (`ruff check`, pyflakes' rules only); style rules and mypy on
  a codebase this size are now a chore instead of a habit.
