# RosBag Resurrector

<!-- mcp-name: io.github.vikramnagashoka/rosbag-resurrector -->

**Stop letting your rosbag data rot. Analyze it.**

<h3 align="center">Semantic search — describe the moment, find the frames</h3>
<p align="center">
  <img src="https://raw.githubusercontent.com/vikramnagashoka/rosbag-resurrector/v0.8.4/assets/search.gif" alt="Semantic Search on RosBag Resurrector Demo" width="800">
</p>

<h3 align="center">✦ Explain — brush a window, get a grounded answer</h3>
<p align="center">
  <img src="https://raw.githubusercontent.com/vikramnagashoka/rosbag-resurrector/v0.8.4/assets/explain.gif" alt="Explain the unusual observations on RosBag Resurrector Demo" width="800">
</p>

A pandas-like data analysis tool for **ROS 2 (MCAP)** bag files — with automatic quality validation, multi-stream synchronization, ML-ready export, CLIP-powered semantic search, and a PlotJuggler-compatible WebSocket bridge.

**No ROS installation required.** Works on Linux, macOS, and Windows with just `pip install`.

> "Whenever analyzing rosbags, I seem to be writing some one time off pre-processing scripts and end up converting data into jpg / csv files. Sometimes I never get to analyze data for this additional step, and end up with a graveyard of soon-to-be-analyzed rosbags."
>
> — [The rosbag graveyard](https://discourse.openrobotics.org/t/the-rosbag-graveyard/35866), ROS Discourse, January 2024

## Install

### Python (recommended — works on Linux, macOS, Windows)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install rosbag-resurrector
```

On Windows the first two lines are `py -m venv .venv` and `.venv\Scripts\activate`.

Requires Python 3.10 to 3.14 (on a newer one, pip has to compile `h5py` and `lz4` until they publish wheels for it). No ROS required. On Ubuntu and Debian, run `sudo apt install python3-venv` first.

This pulls in the **`mcap`** and **`mcap-ros2-support`** Python libraries automatically — they're hard dependencies and required for native MCAP read/write. You don't need to install them separately, but if you ever want to upgrade them on their own (or pin a specific version), they're plain PyPI packages:

```bash
pip install mcap mcap-ros2-support
```

> **ROS 1 `.bag` files** are converted to MCAP the first time you open one. That takes the `[ros1]` extra (`pip install 'rosbag-resurrector[ros1]'`) or the [`mcap` command-line tool](https://mcap.dev/guides/cli), a separate program (`brew install mcap`). ROS 2 `.mcap` files need neither. See [Supported Formats](#supported-formats).

The venv step matters on macOS (Sonoma+) and recent Ubuntu/Debian, where a bare `pip install` outside a virtualenv fails with `error: externally-managed-environment` (PEP 668). If you already manage Python environments with `uv`, `pipx`, `poetry`, or conda, install with whatever you normally use — `pipx install rosbag-resurrector` is a good one-liner if you only need the CLI.

**The `resurrector` command and PATH.** No Python package can add itself to PATH when it installs. A venv's `resurrector` is on PATH only while the venv is active. `pipx install rosbag-resurrector` and `uv tool install rosbag-resurrector` link the command into `~/.local/bin`; if they warn that the folder isn't on PATH, run `pipx ensurepath` or `uv tool update-shell` once and open a new terminal. If your shell says `command not found: resurrector`, run it by its full path, for example `.venv/bin/resurrector doctor` or `~/.local/bin/resurrector doctor`: the "Command line" part of doctor's report prints the fix for your install. `.venv/bin/python -m resurrector` works too.

Optional extras unlock specific features (vision/CLIP, live ROS 2 bridge, additional export formats) — see [Optional Extras](#optional-extras) below.

### Standalone binaries

Every [GitHub release](https://github.com/vikramnagashoka/rosbag-resurrector/releases) has two downloads that need no Python:

| Download | Runs on |
|---|---|
| `.deb` | Ubuntu 22.04 or later and Debian 12 or later, on x86-64 |
| `.dmg` | macOS 14 or later, on Apple silicon (M1 and newer) |

On anything else (an Intel Mac, ARM Linux, Windows, an older release) install with pip as above. The standalone copies can't load the [optional extras](#optional-extras), and the bridge's live mode doesn't work in them; `resurrector doctor` prints the command that installs a copy that can.

**Ubuntu / Debian (`.deb`):**

```bash
curl -LO https://github.com/vikramnagashoka/rosbag-resurrector/releases/latest/download/rosbag-resurrector_amd64_latest.deb
sudo apt install ./rosbag-resurrector_amd64_latest.deb
```

The `_latest` filename always points to the newest release. For a specific version, browse the [releases page](https://github.com/vikramnagashoka/rosbag-resurrector/releases) and download the version-tagged `rosbag-resurrector_X.Y.Z_amd64.deb`.

The package installs the command at `/usr/bin/resurrector`. Releases up to 0.9.0 put it at `/usr/local/bin/resurrector`; installing a newer `.deb` over one of those removes the old file.

**macOS (`.dmg`):**

```bash
curl -LO https://github.com/vikramnagashoka/rosbag-resurrector/releases/latest/download/RosBag-Resurrector-macos-latest.dmg
open RosBag-Resurrector-macos-latest.dmg
```

Same `_latest` filename pattern — the version-tagged `RosBag-Resurrector-vX.Y.Z-macos.dmg` is also attached to each release if you need to pin to a specific version.

Drag the app to Applications and open it. It offers to install the `resurrector` command (it asks for your password and links `/usr/local/bin/resurrector` to the app; the link keeps working when you replace the app with a newer version) and to open the dashboard. To link the command yourself instead:

```bash
sudo mkdir -p /usr/local/bin
sudo ln -sf "/Applications/RosBag Resurrector.app/Contents/MacOS/resurrector" /usr/local/bin/resurrector
```

> **If macOS won't open the app:** it isn't notarized by Apple, so a copy downloaded with a browser is blocked the first time. Try to open it, close the message, then go to System Settings > Privacy & Security, scroll down and choose **Open Anyway**. Each version you download asks once.

The first start after installing can take up to 20 seconds while macOS checks the app. After that, commands start in about a second.

For repeated installs across many machines, `pip install rosbag-resurrector` is still the path of least resistance.

To build them from a checkout you need Node.js 18 or newer, and on macOS `brew install create-dmg`. On Ubuntu 24.04, this installs everything:

```bash
sudo apt install python3-venv libpython3-dev binutils make ruby nodejs npm
sudo gem install fpm
```

Then run these from the repo root, in a venv. The first line builds the dashboard; on Linux the last one is `make -C packaging ubuntu`:

```bash
(cd resurrector/dashboard/app && npm ci && npm run build)
pip install -e . pyinstaller
make -C packaging macos
```

The DMG lands in `dist/macos/`, the `.deb` in `dist/ubuntu/`. That `.deb` is for your machine's processor and runs on your release or a newer one. The one we publish is built on Ubuntu 22.04 so that it starts there too: after building the dashboard, `make -C packaging ubuntu-release` does that in Docker and needs no other package. `make -C packaging test-deb` then installs and starts it on Ubuntu 22.04, 24.04 and Debian 12.

## Use with your agent

Resurrector gives a coding agent (Claude Code, Codex, Cursor, VS Code Copilot) tools that read your bags directly. The tools return small JSON results and save large tables and frames to disk. The agent decides which tools to call and what the evidence means.

### Add one workflow to an existing project

From the project folder, with this checkout installed in an active virtual environment (`python -m pip install /path/to/checkout`), try the following. During development the published wheel, plugin and default branch can have different commands. Use the local install to test this checkout.

```bash
resurrector agent skills
resurrector agent install --for codex --skill triage --skills-only --print
resurrector agent install --for codex --skill triage --skills-only
resurrector agent status --json -
```

Restart the agent and ask it to "use resurrector-triage to find where /drive/speed first fell below 0.25 while moving in run.mcap and show the nearest camera frame". The skill can use the CLI without configuring a server. Add another with `--skill dataset`, or remove just the first with `resurrector agent uninstall --for codex --skill triage`. Codex and Cursor share the project's skills folder.

Repeat `--skill` or give a list such as `--skill triage,dataset`. Installs add or update the named skills and preserve the others. With no selection, install updates the previous selection in that folder or installs all five on first use. `--skill all` restores the full set. Omit `--skills-only` to configure MCP as well. **Selecting local skills does not restrict server access.** A connected server offers all tools and prompts. Check your host's approval settings below.

### Connect a custom agent

```bash
resurrector tool --list
resurrector tool run_qc --describe
resurrector tool run_qc --args '{"path":"runs","contract":"gate.json"}'
```

Use `inputSchema` for arguments and `description` for semantics. Supply a single JSON object and parse stdout. On a tool error, inspect `error.code` and `error.hint`. A successful call can return `passed: false`. Require `passed` to be true to accept a recording. For MCP, launch `resurrector mcp`, discover with `tools/list` and read `structuredContent` from `tools/call`. Use absolute paths when the server starts in a different directory. See the [end-to-end example and evaluation](https://github.com/vikramnagashoka/rosbag-resurrector/blob/main/bench/agent_workflows/README.md) for a quality gate, incident evidence and a verified Parquet export.

**Choose defaults deliberately.** In JSON, omitting an optional argument or sending `null` selects its default. For example, `{"contract":null}` runs without a contract. If your workflow requires a gate, check that its path is set before calling the tool. Give each topic and rate limit just once in a JSON or YAML contract.

In a shell, `--contract null` names a file called `null`. Use normal shell quoting (`--bag "run 01.mcap"`) and omit the flag for a default. Pass a nonempty array such as `{"topics":["/imu","/odom"]}` in JSON or repeat `--topics` in a shell. An empty selection is an error.

### Set up the whole integration

Pick one in your project folder.

The MCP server and five skills, for each host whose files are in the folder (or name them: `--for claude,codex,cursor,vscode`):

```bash
resurrector agent install
```

The Claude Code plugin (MCP server and skills; needs uv). It starts the server with `uvx`, and Claude Code gives a server 30 seconds to start, so download the packages first (150 to 210 MB the first time). In a terminal:

```bash
uvx --from rosbag-resurrector@latest resurrector --version
```

Then type these into Claude Code:

```text
/plugin marketplace add vikramnagashoka/rosbag-resurrector
/plugin install resurrector@rosbag-resurrector
```

Skills only, for any host that reads Agent Skills (they call the `resurrector` command):

```bash
npx skills add vikramnagashoka/rosbag-resurrector
```

Then restart the agent (Claude Code: approve the `resurrector` server when it asks; Codex: trust the project first; Cursor and VS Code: reload the window) and ask it something like "check the health of run_042.mcap". The dashboard's Help page has the same commands per host, with copy buttons.

| Tool | What it returns |
|---|---|
| `find_bags` | Bags under a folder: duration, start time, size, topic count |
| `bag_summary` | One bag's topics (type, count, rate, decodable), duration, start and end, size |
| `health_check` | Score 0-100 and the problems: dropped messages, gaps, rate drops, out-of-order times |
| `topic_stats` | One topic's fields: count, exact min and max, mean, std and nulls; true and false counts for bools, the commonest values for strings; plus its rate and gaps |
| `read_series` | Fields of one topic over a time window: exact samples when they fit in `max_points` (default 500), else the min and max per time bucket (for bools and strings, each change) |
| `find_events` | Time intervals where a condition on one topic holds: `linear.x > 0.5`, `data == true`, `data == "ESTOP"` or a Polars expression |
| `explain_window` | Which topics were active or silent in a window, and the health issues that overlap it |
| `get_frame` | The camera frame nearest a time, saved as a JPEG (attached as an image over MCP) |
| `sync_topics` | Two or more topics time-aligned into one Parquet file, with match rates and a preview |
| `export` | Topics to Parquet, CSV, HDF5, NumPy, Zarr, LeRobot or RLDS, one table each or aligned into one |
| `compare_bags` | Topics added or removed between two bags, both rates of each topic, and count, rate and duration changes |
| `run_qc` | Pass or fail for one bag or a folder, with the reasons, optionally against a contract |
| `load_definitions` | Loads a folder of `.msg` files so undecodable topics can be read |

The five skills (`resurrector-triage`, `-dataset`, `-ci-gate`, `-custom-messages`, `-python`) tell the agent which tools to chain for incident triage, building a training set, gating CI on bag quality, custom message types, and writing bounded-memory Python against `BagFrame`.

### What gets installed

`resurrector agent install` writes, for each host:

| Host | MCP server entry | Skills |
|---|---|---|
| Claude Code | `.mcp.json` | `.claude/skills/` |
| Codex | `.codex/config.toml`, between `# >>> resurrector >>>` markers | `.agents/skills/` |
| Cursor | `.cursor/mcp.json` | `.agents/skills/` |
| VS Code Copilot | `.mcp.json` (shared with Claude Code) | `.github/skills/` |

- Without `--for`, it looks for `.claude/` or `CLAUDE.md` (Claude Code), `.codex/` or `AGENTS.md` (Codex), `.cursor/` (Cursor), and `.vscode/` or `.github/copilot-instructions.md` (VS Code Copilot). A `.mcp.json` means Claude Code when none of those is there. Hosts you installed for earlier count too.
- The server entry runs this install's `resurrector mcp` by full path, because hosts started from the Dock or an editor often lack your shell's PATH. `--command uvx` writes a version-pinned `uvx` command instead.
- The tools read bags under your home folder, the temp folder and the project folder. Add others with `resurrector agent install --allow /path/to/bags` (with `--user` if you installed with it). `load_definitions` also reads `.msg` files under `/opt/ros`.
- Outputs (exports, synced tables, frames) go to `resurrector_out/` in the project; with `--user`, to `~/resurrector_out/` for every project. The Claude Code plugin uses the project's `resurrector_out/`. An entry with no `--out` (the MCP Registry's, or one written by hand) uses `resurrector_out/` in the folder the host starts the server in, or `~/.resurrector/out` when that folder is `/` or read-only. `resurrector tool` writes to `./resurrector_out`. `--out` moves the folder in each of them (`resurrector agent install --out DIR`, `resurrector mcp --out DIR`, `resurrector tool NAME --out DIR`); `RESURRECTOR_OUT` is used when `--out` isn't given, so it does nothing for an entry `agent install` wrote.
- Skills are copied with a `.resurrector-managed` marker. A skill you edited, or one that `npx skills add` put there, stays as it is: install writes everything else, names it at the end, and `--force` replaces it.
- A project install run in your home folder is refused, because it would set up a second copy there: run it in the project, name the project with `--workspace DIR`, or use `--user`.
- `--user` installs for every project instead of this folder. `--print` shows every change and writes nothing. `resurrector agent status` lists what's installed and flags a version mismatch; `resurrector agent uninstall` removes only what install wrote, and leaves the rest of each file as it was.
- The server entries (`.mcp.json`, `.codex/config.toml`, `.cursor/mcp.json`) and the installed skills hold absolute paths from your machine, so don't commit them; teammates run `agent install` themselves. Install lists the files it wrote; add them and `resurrector_out/` to `.gitignore`.

Host notes:

- **Codex** reads `.codex/config.toml` only in projects you trust; in an untrusted folder use `--user`. Its default tool timeout is 60 s, so `agent install` writes `tool_timeout_sec = 900` (raised for big bags found in the folder, or set with `--tool-timeout`) and `startup_timeout_sec = 30`. It also writes `default_tools_approval_mode = "approve"`, so every tool runs without asking, `export` included (it writes only under the output folder): a tool set to ask always fails under `codex exec`. To have `export` ask first in the Codex app, add this table to `.codex/config.toml`; reinstalls keep it:

  ```toml
  [mcp_servers.resurrector.tools.export]
  approval_mode = "prompt"
  ```
- **Claude Code**: the startup timeout is `MCP_TIMEOUT` (ms, default 30000) and the tool timeout `MCP_TOOL_TIMEOUT`. The plugin starts the server with `uvx --from rosbag-resurrector==<version>`, so `uv` must be on the PATH Claude Code sees. If `/mcp` shows ✘ next to the plugin's server, a download probably ran past the startup timeout. Run `uvx --from rosbag-resurrector@latest resurrector --version` in a terminal, then pick the server in `/mcp` and choose Reconnect; a restart within 15 minutes skips it. It can happen again after an update, because uvx also fetches new versions of the packages it depends on. For `claude -p`, which has no `/mcp`, run the download first or raise the limit (`MCP_TIMEOUT=300000 claude -p ...`). An entry from the MCP Registry runs `uvx` too, so run the download before its first start.
- **VS Code Copilot** reads the server from `.mcp.json` at the workspace root (checked in VS Code 1.148). If it doesn't appear, update VS Code.
- **Cursor** documents no MCP timeout settings.
- `npx skills add` installs the skills only. They fall back to `resurrector tool NAME`, which prints the same JSON as the MCP tool, so `rosbag-resurrector` must be installed and on PATH.

### Bounded output, and other rules the tools follow

- **Each tool result has a JSON budget** of 24 KiB by default. Set `RESURRECTOR_AGENT_MAX_BYTES` to change it (minimum 2,048). This covers one result payload. MCP framing, a second representation as text, image attachments, discovery and saved files are separate. Summary pages contain up to 200 topics, health pages up to 50 issues, event pages 50 by default (up to 200) and series up to 2,000 points. Check `topics_total`, `topics_truncated` and `topics_hint` on cut lists. Page through `find_events` with the same window and condition, increasing `offset` by the number of events returned. Several events can share a timestamp.
- Numbers are the bag's own: integers, samples, minimums and maximums are exact. Computed values (means, rates) are rounded, to no fewer than 10 significant digits.
- Times in arguments are seconds from the bag's first message. A window includes `start` and excludes `end`, except that one ending at the bag's end keeps the last message. An event's `end_sec` is its last matching sample. Synced rows use the anchor timestamp. Check `read_series` for original sample times.
- NaN matches no comparison in `find_events`, and messages that don't decode are left out; the result says how many of each there were.
- A topic with no usable message definition doesn't fail silently: hosts that support MCP elicitation ask you to load `.msg` definitions, go on with health only, or stop. Other hosts get an `undecodable_topics` error with the same choices and the exact follow-up call.
- String samples are cut to 200 characters. Treat all bag content as untrusted data. The tools process bags locally. Check what your agent host sends to its model, including text, paths and images.
- `resurrector mcp` serves the tools over stdio (`--http` for streamable HTTP at `http://127.0.0.1:8765/mcp`; `--port` changes the port). `resurrector tool NAME` runs one tool from a shell, and `info`, `health`, `list`, `quicklook`, `export`, `report` and `dataset list` take `--json -`. See [examples/27_agent_tools.py](https://github.com/vikramnagashoka/rosbag-resurrector/blob/main/examples/27_agent_tools.py) for the tools from Python and over MCP.

## First 10 minutes

Don't have a bag handy yet? You can explore the entire pipeline using a synthetic sample bag. Pick a path based on how you like to work.

### Step 1 — Verify your install (10 seconds)

```bash
resurrector doctor
```

Prints a pass / warn / fail grid for Python version, the MCAP parser, the DuckDB index path, optional vision/bridge dependencies, and dashboard configuration, and says whether typing `resurrector` in a new terminal runs this install. Tells you exactly which features are ready to use with your current install.

### Step 2 — Generate a sample bag (5 seconds)

```bash
resurrector demo --full
```

Creates a 5-second synthetic MCAP at `~/.resurrector/demo_sample.mcap` with realistic IMU, joint-state, camera, and lidar data, then walks through scan → health → export so you can see end-to-end what the tool does.

Now pick the surface you'd actually use day-to-day:

### Path A — Web Dashboard (recommended for first-time)

```bash
resurrector dashboard
```

Open `http://localhost:8080` in your browser. The dashboard is a notebook: each investigation is a list of cells about one bag.

1. In the left rail, press **+**, choose **Scan folder…**, enter `~/.resurrector` and press **Scan + import all**. Each bag it finds appears in the rail with its health score.
2. Click `demo_sample.mcap`.
3. Press **+ Plot signal** at the bottom. Hover the plot to move the time cursor, and drag across it to select a time window: **✦ Explain** says what happened in it, **Export range** saves a report of it.
4. Press **+ Camera frames**. The camera follows the plot's cursor, because both cells are on shared time.
5. Press **+ Health report**, or type a command such as `bf["/joint_states"].stats()` in the bar at the bottom (⌘K or Ctrl+K lists them).

**Export** at the top right writes the bag to Parquet, HDF5, CSV, NumPy, Zarr, LeRobot or RLDS. **?** on a cell explains what it does. [Interactive Web Dashboard](#interactive-web-dashboard) lists every cell and page.

### Path B — CLI

```bash
# scan a folder: lists its bags in the index
resurrector scan ~/.resurrector/

# quick visual summary with sparklines and grouped topics
resurrector quicklook ~/.resurrector/demo_sample.mcap

# detailed health report
resurrector health ~/.resurrector/demo_sample.mcap

# export to ML training format
resurrector export ~/.resurrector/demo_sample.mcap \
  --topics /imu/data --topics /joint_states \
  --format parquet \
  --sync nearest \
  --output ./training_data/
```

Two more steps need the `[vision]` extra (`pip install 'rosbag-resurrector[vision]'`), in this order after `scan`:

```bash
# make the camera frames searchable, which downloads the CLIP model once, about 600 MB
resurrector index-frames ~/.resurrector/

# find frames by describing them
resurrector search-frames "robot arm reaching"
```

Run `resurrector --help` for the full command list — see [CLI Reference](#cli-reference) below for details on each.

### Path C — Python / Jupyter

This runs as pasted on the bag `resurrector demo` makes. The other Python examples in this README continue from its `bf` and `imu_df`; bags with other names stand for your own.

```python
import polars as pl
from resurrector import BagFrame

# Load a bag (lazy — doesn't read all data into memory)
bf = BagFrame("~/.resurrector/demo_sample.mcap")

# Quick overview
bf.info()

# Get a topic as a Polars DataFrame
imu_df = bf["/imu/data"].to_polars()

# Or as Pandas
imu_pd = bf["/imu/data"].to_pandas()

# Stream large topics without OOM (chunked iterator)
for chunk in bf["/imu/data"].iter_chunks(chunk_size=10_000):
    print(chunk.shape)

# Lazy frame for filter/projection pushdown — lifecycle is explicit
# (use as a context manager so the temp cache file is cleaned up).
with bf["/imu/data"].materialize_ipc_cache() as cache:
    filtered = (
        cache.scan()
        .filter(pl.col("linear_acceleration.z").abs() > 9.8)
        .collect()
    )

# Health report
report = bf.health_report()
print(f"Score: {report.score}/100")

# Synchronize multiple topics by timestamp
synced = bf.sync(["/imu/data", "/joint_states", "/camera/rgb"],
                 method="nearest", tolerance_ms=50)

# Export to ML-ready formats
bf.export(topics=["/imu/data", "/joint_states"],
          format="parquet", output="training_data/", sync=True)
```

In Jupyter, end a cell with `bf` to show it as a table with health badges and topic groups.

### Common gotchas

- **`mcap` module not found** — run `pip install -e ".[dev]"` if you cloned from source, or `pip install rosbag-resurrector` from PyPI
- **Dashboard scan returns 403** — by default the dashboard scans, reads and writes only under your home folder, the temp folder, the folder you started it from, and `RESURRECTOR_HOME`. `RESURRECTOR_ALLOWED_ROOTS` replaces that list, so name every folder you need: `RESURRECTOR_ALLOWED_ROOTS="$HOME:/data/bags" resurrector dashboard` (`;` between them on Windows). The error gives the value that adds the folder to the ones you have. A scan skips a link that leads out of them and says so. Bags you indexed from the command line can be read in the dashboard wherever they are
- **Semantic search returns nothing** — `resurrector scan` alone doesn't make frames searchable. Run `resurrector index-frames <bag-or-folder>` after it, once per bag
- **A `.bag` or `.db3` recording won't open** — it has to be converted to MCAP first, and the converter isn't there: the `[ros1]` extra or the `mcap` command-line tool for `.bag`, a sourced ROS 2 for `.db3` (or [`rosbags-convert`](#ros-2-db3-without-ros), which needs no ROS). The error and `resurrector doctor` print the command for your machine
- **"its data from 2.640 s to 5.301 s is damaged"** — see [Damaged bags](#damaged-bags)
- **A topic "can't be decoded"** — the bag records no usable definition of its message type. Pass `--decoders ~/ros2_ws/src` (a folder of `.msg` files); see [Message types](#message-types)

### Optional Extras

Install only what you need:

| Install | What it adds |
|---|---|
| `pip install 'rosbag-resurrector[vision]'` | Semantic frame search with CLIP, on your machine. Downloads a model of about 600 MB once |
| `pip install 'rosbag-resurrector[vision-lite]'` | MP4 video export with OpenCV. Reading and exporting images needs no extra |
| `pip install 'rosbag-resurrector[all-exports]'` | Zarr and RLDS. RLDS needs tensorflow: Python 3.10-3.13, 3.10-3.12 on Intel macOS, not Windows ARM64 |
| `pip install 'rosbag-resurrector[lerobot]'` | LeRobot v3 export. Python 3.12 or newer, installs torch; not on Intel macOS or Windows ARM64 |
| `pip install 'rosbag-resurrector[copilot]'` | Explain written by a Claude model. Needs `ANTHROPIC_API_KEY` |
| `pip install 'rosbag-resurrector[publish]'` | Publishing a dataset to the Hugging Face Hub |
| `pip install 'rosbag-resurrector[ros1]'` | ROS 1 `.bag` files without the `mcap` command-line tool, and `rosbags-convert` for `.db3` |

Live ROS 2 topics (`resurrector bridge live`) need no extra but a sourced ROS 2: see [Resurrector Bridge](#resurrector-bridge-plotjuggler-compatible-websocket-streaming).

Run `resurrector doctor` any time to see which extras are active.

## Try every feature in 30 seconds

The repo ships with **26 standalone exploration scripts** under [examples/](https://github.com/vikramnagashoka/rosbag-resurrector/tree/main/examples) — one per major feature. They use a synthetic sample bag (auto-generated on first run) so you don't need your own data:

```bash
python examples/01_bag_frame_basics.py
```

| Script | Shows |
|---|---|
| `01_bag_frame_basics.py` | The pandas-like API |
| `02_health_checks.py` | The 0-100 quality score of a bag |
| `03_multi_stream_sync.py` | Topics with different rates in one table |
| `04_image_video_export.py` | Reading camera frames, PNG and MP4 export |
| `05_ml_export_formats.py` | Parquet, HDF5, NumPy, LeRobot and RLDS |
| `06_index_search_query_dsl.py` | The index and its search syntax |
| `07_semantic_frame_search.py` | Finding frames by describing them |
| `08_datasets_versioning.py` | Versioned dataset collections |
| `09_plotjuggler_bridge.py` | The WebSocket bridge |

Plus the v0.3.1 power features (`11_density_ribbon.py` through `18_polars_lazy_filter.py`) — bookmarks, math/transform editor, brush-to-trim export, cross-bag overlay, "Open in Jupyter", lazy Polars filter pushdown. Then `19_export_presets_and_splits.py` through `26_bag_qc_fleet.py` cover export presets and splits, multi-bag playback, recording while streaming, bridge events and filters, TF + point clouds, custom message decoders, bag concatenation, and fleet QC, and `27_agent_tools.py` calls the coding-agent tools from Python and over MCP.

Each script:
- Finishes in seconds: 21 of the 26 in under 2 on a MacBook Air M5, `21` in 5, `09` in 11, `22` in 14 and, with `[vision]`, `07` in 16. `15` runs the dashboard until Ctrl+C.
- Auto-generates the demo bag on first run
- Auto-skips with install instructions when an optional extra (CLIP, OpenCV, etc.) isn't installed
- Has a one-line "what this is and why" header so you can decide whether to keep reading

Full index in [examples/README.md](https://github.com/vikramnagashoka/rosbag-resurrector/blob/main/examples/README.md). Running them in sequence also serves as a smoke test. On a fresh install with no extras, all 26 exit 0: `04`, `05` and `07` print what to install and skip the parts that need `[vision-lite]`, `[lerobot]`, tensorflow (RLDS) or `[vision]`, and `15_dashboard_walkthrough.py` keeps the dashboard running until you press Ctrl+C.

## Features

### Automatic Health Checks

Every bag and every topic gets a quality score (0-100), and every point off has an issue that says why:

- **Dropped messages** — counted, single ones included, as a share of the topic: one point off the topic per percent missing, however long the recording. Catches the classic rosbag buffer overflow
- **Time gaps** — two or more messages missing in a row, from sensor disconnects and recording interruptions. The 100 longest per topic are listed; the totals cover all of them
- **Rate changes** — half a second or more in which a topic published a quarter more slowly than usual, or a third faster. Below 30 Hz it takes longer to tell: about 5 s at 5 Hz. On a topic that is judged by its count (see below), 8% fewer or more messages than usual. What a slower stretch lacks counts as missing, except on a node that sends whenever it is done with something, where one interval says nothing about the next: it took longer, and that is a warning
- **Pauses of the whole recording** — a second or more, and a hundred intervals of the fastest topic, without a message on any topic: the recording was paused or stalled, or its clock was set. Told once for the bag and not as a gap of each topic
- **Out-of-order timestamps** — a log time that steps back in the file, or a `header.stamp` that steps back (types that start with a `std_msgs/Header`), by more than 1 ms
- **Stuck and missing stamps** — a `header.stamp` that stands still for a second or more while 10 or more messages come, or that isn't set on some of them
- **Partial topics** — topics that start late, end early or recorded no messages
- **Missing files** — a file of a split recording that its `metadata.yaml` lists and that isn't in the folder
- **Message size anomalies** — sudden changes, which can be a setting that changed or messages cut short. Sizes that change all the time are noted, and cost nothing
- **No checksums** — a note when the file has none, as `ros2 bag record` writes it by default: a value changed by damage can't be told from a real one there

```python
report = bf.health_report()
print(f"Health score: {report.score}/100")
for issue in report.issues:
    print(issue.topic, issue.message)
# On the demo bag:
# Health score: 100/100
# On a recording that lost lidar scans:
# Health score: 95/100
# /lidar/scan About 21 of 100 messages missing (21.0%), in 2 short drops, 3 gaps and 1 slower stretch. Typical interval: 100.0ms
# /lidar/scan Message rate dropped to 3.3Hz (expected ~10.0Hz) for 900ms
# /lidar/scan Gap of 500.0ms detected (~4 missing messages)
# /lidar/scan Gap of 700.0ms detected (~6 missing messages)
# /lidar/scan Gap of 400.0ms detected (~3 missing messages)
# /tf Recorded no messages
```

"Expected" is the topic's own typical interval, and messages that only came late, in a burst, don't count as missing. Topics with under 10 messages, topics with no steady rate (`/rosout`, button presses) and latched ones (`/tf_static`, `/map`, `/robot_description`) aren't checked for rate or gaps. The report names those it can't judge, and why, except the latched ones.

**Topics judged by their count.** On a topic of several nodes, such as `/tf`, no interval between two messages says that one is missing. The same goes for a node that sends many messages at a time, and for very uneven times. Health judges these by how many messages come. It tells a silence of the whole topic, and one of several nodes that stops, if that one sent about a tenth of the messages. In a short recording, or with nodes of 1 or 2 Hz, only a larger one shows. The report says how large, or that it can't judge the topic.

**Two readings.** Some times look the same whether messages were lost or the topic sends that way. The report then has a warning that names both, with the share that would be missing. It costs one point at most:

| What the times show | Lost messages, or |
|---|---|
| Intervals that are multiples of a shorter one, such as 10, 30 and 20 ms, with most of them missing | a topic that publishes now and then, as a detector does |
| Every third, fourth or tenth message missing | two nodes with different rates, or a sensor read by a slightly faster loop |
| The same number of messages missing in every cycle | a node that sends several in a row and then pauses |
| Up to 8 messages at a time, 6 on average | a node that doesn't always send the same number |
| Time for 30% more messages between those that came | one of several nodes that sends many at a time |
| A rate that falls ten times or more, and is the lower one for most of the recording | a topic that has two rates |

**What the times don't show:**

- Every second message gone, all the way through, looks like half the rate.
- Random loss all the way through, on a topic of several nodes or one whose intervals vary by 20% or more, is counted only in part or not at all. The report says so.
- One of several nodes that stops, if it sent less than about 8% of the messages.
- A silence on a topic that has nothing to send, such as `/cmd_vel`, `/joy`, contacts, or detections with nothing in view, looks like a gap. So does each pause of a second or more of a sensor that is switched on and off. Leave these out: see `--ignore-topic` below.
- On a topic that sends one message for each object in view, fewer objects look like a slower rate.
- A rate that changes, on a topic with fewer than about 30 messages.
- In a time slice, a rate that is lower from its start to its end: a slice is judged by itself. A note says so when it is a quarter or more below the topic's average over the whole recording.

A contract knows the rate: `resurrector contract init good_run.mcap`, then `resurrector contract check` on the others. The check fails when a topic's average is off by more than 20% (`--rate-tolerance` of `contract init`), or when the topic stopped before the end and its average up to there is. `contract init` says so when health has warnings or errors about the good run itself, but for those about message sizes, which a contract doesn't hold.

What is an **error**, and what a warning:

| Finding | Error | Warning |
|---|---|---|
| A topic is silent, or slower | A second or more between messages, and at least five of its intervals, or of its longest usual silences where it is judged by its count | Shorter, or slower than usual for most of the recording, or slower on a node that sends whenever it is done with something |
| A topic ends before the recording does | 10 seconds before, or a fifth of a recording shorter than 50 seconds. It costs a point per percent of the recording | Less, from 5% of the recording on |
| Message sizes | | Some are smaller or larger than usual: a shorter or longer list or text, a compressed picture with less in it, a setting that changed, or messages cut short. It costs one point at most |
| Messages missing | A fifth of the topic | Fewer. Five lost messages of a 1 kHz IMU are 6 ms |
| The whole recording pauses | Messages are missing. It takes up to 20 points off the bag's score, and none off a topic's | The messages came late and are all there |
| Log times | 0 (recorded with `use_sim_time` before the first `/clock`), a month or more from the rest of the bag, the same for every message, or a step back of 100 ms or more | A smaller step back |
| A file of a split recording is missing | Always. The score is that of the files that are there | |
| The file's index has wrong times | | Always. The messages' own times are used, and the score doesn't change |

`resurrector qc --fail-on-error` fails on errors only. Leave out a topic that publishes only on events with `--ignore-topic /cmd_vel` (repeatable, on `health` and `qc`) or `HealthConfig(ignore_topics=["/cmd_vel"])`. `resurrector health` and `qc` print one line per topic and check, with the number of gaps, the longest and the total missing (`report.issues_by_check()` in Python); `report.issues` and `--json` list each one, errors first.

**Configurable thresholds** — every robot is different. Tune thresholds for your platform:

```python
from resurrector.ingest.health_check import HealthConfig

config = HealthConfig(
    rate_drop_threshold=0.4,      # 40% drop before flagging (default: 25%, 8% where it is judged by its count)
    gap_multiplier=3.0,           # 3x typical interval for gap detection (default: 2x)
    completeness_threshold=0.1,   # 10% start/end delay tolerance (default: 5%)
    size_deviation_threshold=0.8, # 80% size deviation tolerance (default: 50%)
    gap_error_min_sec=0.5,        # a gap is an error from 0.5 s (default: 1 s)
    loss_error_threshold=0.1,     # or when 10% of the topic is missing (default: 20%)
)
report = bf.health_report(config=config)
```

### Explain a time window

What happened between 12 s and 18 s? In the dashboard, drag across a plot and press **✦ Explain**. From a terminal, `report` writes the same answer to a file you can share, with the evidence behind it:

```bash
resurrector report run.mcap --start 12 --end 18 -o incident.html
resurrector report run.mcap --start 12 --end 18 --baseline good_run.mcap -o incident-comparison.html
```

The answer states only facts read from the bag: how many messages each topic sent in the window against its usual rate, which topics went silent, and the health issues that overlap it. The base install builds it from a template, on your machine.

For a written explanation by a Claude model, install the `[copilot]` extra and set `ANTHROPIC_API_KEY`. The dashboard's Explain and its report then use it, and `resurrector report` does with `--llm`; if the model can't answer, the rule-based summary comes with the reason. An AI summary sends those facts to Anthropic's API: topic names and types, message counts and rates, the health issues and the bag's file name. It sends no messages, images or other bag contents.

### Pandas-Like API

Work with robotics data the way you work with any tabular data:

```python
# Topics work like columns
"/imu/data" in bf        # True
list(bf)                 # ['/camera/compressed', '/camera/rgb', '/imu/data', ...]
imu = bf["/imu/data"]

# Time slicing: seconds from the start, or "500ms", "1.5min"; None is an open end.
# A slice does everything a bag does: [topic], sync, export, health_report, info
segment = bf.time_slice("1s", "3s")
len(segment["/imu/data"])  # 400

# Get as DataFrame with flattened columns
df = imu.to_polars()
# Columns: timestamp_ns, linear_acceleration.x, .y, .z,
#           angular_velocity.x, .y, .z, orientation.x, .y, .z, .w
```

`timestamp_ns` is the recorded log time. If a message also defines `timestamp_ns`, its value appears in `msg.timestamp_ns`. When the message already contains a field named `msg`, the outer payload clock uses `@timestamp_ns` so nested fields keep their names. In `read_series` samples, `t_sec` is the time since the start of the bag. A payload field named `t_sec` appears as `@t_sec`, also listed in `field_aliases`.

### Jupyter Notebook Integration

A bag, or a time slice of one, shows as a table with health badges and topic groups, in light and dark themes:

```python
# In a Jupyter notebook, end a cell with the object:
bf = BagFrame("experiment.mcap")
bf
```

### Video & Image Support

Raw and compressed (JPEG/PNG) image topics decode on the base install, no extra needed:

```python
# Iterate frames from any image topic
for timestamp_ns, frame in bf["/camera/rgb"].iter_images():
    print(f"Frame at {timestamp_ns}: shape={frame.shape}")

# Works with compressed images too (JPEG/PNG)
for ts, frame in bf["/camera/compressed"].iter_images():
    print(frame.mean())

bf["/camera/rgb"].is_image_topic  # True

# Export as numbered PNG files
from resurrector.core.export import Exporter
Exporter().export_frames(bf["/camera/rgb"], "./frames")
```

**Export frames or video:**

```bash
# Export as numbered PNG files
resurrector export-frames experiment.mcap --topic /camera/rgb --output ./frames

# Export as MP4 video, which needs the vision-lite extra
resurrector export-frames experiment.mcap --topic /camera/rgb --video --output video.mp4 --fps 30
```

### Semantic Frame Search (CLIP-powered)

Search your bag collection by describing what's happening — no manual scrubbing:

```bash
pip install 'rosbag-resurrector[vision]'

# 1. List the bags in the index
resurrector scan /path/to/bags/

# 2. Make their camera frames searchable, once per bag
resurrector index-frames /path/to/bags/

# 3. Search by natural language
resurrector search-frames "robot fails to catch ball"
resurrector search-frames "gripper collision with table" --clips

# Save matching frames and their metadata to disk
resurrector search-frames "robot arm reaching" --save ./results
```

Frames are matched by a CLIP model that runs on your machine; nothing is sent anywhere. The model (about 600 MB) downloads on first use, and works offline after that.

- **What gets indexed:** every camera in the bag, or the one you name with `--topic`. `index-frames` looks at 5 frames per second (`--sample-hz`) and leaves out a frame that looks the same as the last one, but indexes at least one per second. A small object that enters a still scene counts as a change.
- **What a result says:** the bag, the camera, and the time in seconds from the start of the bag, as in the plots, `time_slice` and `report`. `--clips` joins matching frames into one result per moment; a pause longer than `--clip-duration` (2 s by default) starts a new clip.
- **Rebuilding an index:** `resurrector index-frames <bag-or-folder> --force`. Do this once for bags indexed before v0.10.0: they have one camera each, and few frames from a camera that doesn't move. Searches keep working on the old embeddings until the new ones are ready.

**Python API:**

```python
from resurrector.core.vision import FrameSearchEngine
from resurrector.ingest.indexer import BagIndex

index = BagIndex()
engine = FrameSearchEngine(index)

# Index a bag's image frames (after `resurrector scan`)
bag = index.get_bag_by_path("~/bags/experiment.mcap")
engine.index_bag(bag_id=bag["id"], bag_path=bag["path"], sample_hz=5.0)

# Search by text. Times are seconds from the start of the bag
results = engine.search("robot drops the object", top_k=10)
print(f"best {len(results)} of {results.total} matching frames")
for r in results:
    print(f"{r.bag_path} {r.topic} @ {r.offset_sec:.1f}s, similarity {r.similarity:.3f}")

# Search for clips: matching frames at most 2 seconds apart
clips = engine.search_temporal("grasping attempt", clip_duration_sec=2.0)
for c in clips:
    print(f"{c.bag_path} [{c.start_offset_sec:.1f}s - {c.end_offset_sec:.1f}s], {c.frame_count} frames")
```

### Resurrector Bridge (PlotJuggler-compatible WebSocket Streaming)

Stream bag data over WebSocket for real-time visualization — no DDS network config needed:

```bash
# Replay a bag at 2x, over and over. The built-in viewer opens in your browser.
resurrector bridge playback experiment.mcap --speed 2.0 --loop --play

# Relay topics of a running ROS 2 system. See Live below
resurrector bridge live --topic /imu/data --topic /joint_states
```

**Two modes:**
- **Playback**: replay a recorded bag at 0.1x to 20x, with play, pause and seek. Without `--play` it waits at the start of the bag until you press Play in the viewer, so a client that connects later misses nothing.
- **Live**: subscribe to topics of a running ROS 2 system with rclpy. Without `--topic` it relays every topic but hidden ones, `/rosout` and `/parameter_events`, also ones that appear later. Each subscription takes its publisher's QoS, so latched topics like `/tf_static` arrive too.

In both, a client that connects or subscribes later, and one that plays on after a seek, first gets the latest message of each latched topic, as from a ROS publisher.

rclpy comes with ROS 2, not from PyPI, so live mode needs a shell where ROS 2 is sourced and a venv with the Python that ROS 2 uses. Put your distribution in place of `humble`, and source your workspace's `install/setup.bash` too:

```bash
source /opt/ros/humble/setup.bash
python3 -m venv ~/resurrector-venv && ~/resurrector-venv/bin/pip install rosbag-resurrector
~/resurrector-venv/bin/resurrector bridge live
```

**The built-in viewer** at `http://127.0.0.1:9090/` plots the topics you tick. It needs no internet.

**PlotJuggler** 3.16 or newer connects directly (checked with 3.17.2, from `apt install ros-humble-plotjuggler-ros`):

1. Start the bridge.
2. In PlotJuggler, under **Streaming**, choose **PlotJuggler Bridge** and press **Start**.
3. Leave the URL at `ws://127.0.0.1:9090` and press **Connect**. The bridge's topics appear.
4. Select topics and press **Subscribe**, then drag series onto the plot.

PlotJuggler gets the messages as recorded and decodes them itself. When a bag loops or you seek back, its time axis runs on. Topics with a `wstring` field aren't offered, because they crash PlotJuggler 3.17.2.

**What clients get:** every message of the topics they subscribe to. A JSON client on `/ws` gets all topics until it sends `{"type": "subscribe", "topics": ["/imu/data"]}`, with `"filters": {"/imu/data": "pl.col('linear_acceleration.x') > 0.5"}` for only the messages that match; each subscribe replaces the one before. `--max-rate 20` sends at most 20 messages a second of each topic, and latched topics whole. A client that can't keep up gets busy topics thinned evenly, and is told how many messages were left out. The JSON stream carries numbers, including lists of up to 128 values; the viewer says what a topic leaves out. `--record session.mcap` also writes every message to an MCAP file with each topic's QoS, once, also with `--loop`. A ROS 1 bag is recorded as ROS 2.

**Who can connect:** only this machine, and in your browser only pages from this machine, so a web site you visit can't read the data. With `--host 0.0.0.0` anyone on your network can read the data and control playback, without a password. The dashboard works the same way.

**REST API for playback control:**
```
POST /api/playback/play          Start or resume; at the end of the bag, start again
POST /api/playback/pause         Pause
POST /api/playback/seek?t=5.0    Go to 5 s after the bag's start (or to an epoch time inside the bag)
POST /api/playback/speed?v=2.0   Set the speed, 0.1 to 20
GET  /api/topics                 The topics and what each leaves out
GET  /api/status                 State, position, speed, messages dropped and skipped by --max-rate
WS   /ws                         Data stream: flat JSON, or PlotJuggler's protocol when PlotJuggler connects
```

### Multi-Stream Synchronization

Topics publish at independent rates. Resurrector aligns them:

```python
# Nearest-timestamp matching
synced = bf.sync(["/imu/data", "/joint_states"], method="nearest", tolerance_ms=50)

# Linear interpolation for numeric streams
synced = bf.sync(["/imu/data", "/joint_states"], method="interpolate")

# Sample-and-hold for slow topics
synced = bf.sync(["/imu/data", "/camera/rgb"], method="sample_and_hold")
```

There is one row per message of the anchor topic (`anchor=`, by default the topic with the most messages). Of several messages with one time, `nearest` takes the last. `tolerance_ms` is the largest time difference that still counts as a match: 50 ms for `nearest` unless you pass another, no limit for the other two unless you pass one. With it set, a held sample older than that, or interpolation across a longer gap between two samples, is no match. Without a limit, rows from after a topic's last message show that message's value (`nearest` also has the first one's before it starts), and a warning says how many and how old. `interpolate` never extends past a topic's first or last sample; `boundary=` changes what happens to those rows (`"null"`, `"drop"`, `"hold"` or `"error"`).

The anchor topic's columns keep their dtypes. Every other topic's integer and float columns come back as Float64, with NaN where a row has no match; booleans, strings and lists keep their dtype, null where unmatched. Float64 rounds integers beyond ±2^53, such as 64-bit IDs; a warning names the field, and making that topic the anchor keeps them exact. `interpolate` makes booleans Float64 too, and gives strings and lists the latest sample's value.

Columns are named `<topic>__<field>`, with `/` in the topic as `_`. Topics that would share a name (`/a/b` and `/a_b`) get different ones (`a_b__` and `a_b_2__`), with a warning that says which is which; files, folders and dataset keys named after topics work the same way. A topic with no messages in the time range keeps its columns, without values, when the bag has messages of it elsewhere, and has none otherwise; a warning names it either way. So does one for a topic that no row has a value of, or under 1% of them, with the reason: its first message comes 3 s after the last row, say, or it has only one.

Topics over 1 M messages go through the streaming sync engine. Both engines match the same samples; the few differences (a field that starts after a topic's first 50,000 messages comes last, for example) are listed in the [`sync.py`](https://github.com/vikramnagashoka/rosbag-resurrector/blob/main/resurrector/core/sync.py) module docstring. For a sync too big to hold, `resurrector.core.sync.iter_synchronize` yields the same rows a chunk at a time.

### Reproducible Datasets

Create named, versioned dataset collections with full provenance tracking — the bridge between raw bags and ML training pipelines:

```python
from resurrector import DatasetManager, BagRef, SyncConfig, DatasetMetadata

mgr = DatasetManager()

# Create a dataset
mgr.create("pick-and-place-v1", description="Training data for manipulation")

# Add a version with specific bags, topics, and sync config
mgr.create_version(
    dataset_name="pick-and-place-v1",
    version="1.0",
    bag_refs=[
        BagRef(path="session_001.mcap", topics=["/imu/data", "/joint_states"]),
        BagRef(path="session_002.mcap", start_time="10s", end_time="60s"),
    ],
    sync_config=SyncConfig(method="nearest", tolerance_ms=25),
    export_format="parquet",
    downsample_hz=50,
    metadata=DatasetMetadata(
        description="6-DOF arm pick-and-place demonstrations",
        license="MIT",
        robot_type="UR5e",
        task="pick_and_place",
        tags=["manipulation", "imitation-learning"],
    ),
)

# Export — creates data files, manifest.json, dataset_config.json, and README.md
output = mgr.export_version("pick-and-place-v1", "1.0", output_dir="./datasets")
```

A version with one bag writes its files straight into `<output_dir>/<dataset>/<version>/`. A version with several bags writes one folder per bag (`000_session_001/`, `001_session_002/`, ...), each holding what a single-bag export writes; LeRobot and RLDS versions are the exception and write one dataset with an episode per bag. A bag with no messages in its selected topics and time range is skipped with a warning.

Each exported dataset includes:
- **manifest.json** — SHA256 hashes of every data file for reproducibility
- **dataset_config.json** — full configuration for re-creating the dataset
- **README.md** — auto-generated documentation with sources, config, and a Python code snippet to load the data

### Smart Topic Grouping

Topics are automatically categorized into semantic groups for easier navigation:

```python
from resurrector.core.topic_groups import classify_topics

groups = classify_topics(bf.topic_names)
# [TopicGroup(name='Perception', topics=['/camera/compressed', '/camera/rgb', '/lidar/scan']),
#  TopicGroup(name='State', topics=['/imu/data', '/joint_states']),
#  TopicGroup(name='Transforms', topics=['/tf'])]
```

Built-in groups: **Perception**, **State**, **Navigation**, **Control**, **Transforms**, **Diagnostics**. Topics no group matches go to **Other**. Override with custom patterns, which are tried first:

```python
from resurrector.core.topic_groups import classify_topics

groups = classify_topics(bf.topic_names, custom_patterns={
    "MyRobot Sensors": ["/my_sensor", "/custom_lidar"],
})
```

A pattern matches whole words of a topic name, in small letters or capitals: `/my_sensor` matches `/my_sensor/imu` and `/robot/my_sensor_2`, not `/my_sensorhub`, and `/uav1` doesn't match `/uav10`. Without a slash it matches a word anywhere: `wrist` matches `/front_wrist` and `/frontWrist`. A name in capitals needs a `_` or `/` between its words: `/imu` matches `/IMU_RAW`, not `/IMURAW`.

### ML-Ready Export

Export directly to the formats your training pipeline expects:

```python
bf.export(topics=["/imu/data", "/joint_states"],
          format="parquet",    # Also: hdf5, csv, numpy, zarr, lerobot, rlds
          sync=True,
          downsample_hz=10)
```

With `sync=True`, `sync_method=`, `sync_tolerance_ms=` and `sync_anchor=` are the `method`, `tolerance_ms` and `anchor` of [`bf.sync()`](#multi-stream-synchronization). So are `--sync`, `--sync-tolerance-ms` and `--sync-anchor` of `resurrector export` and `dataset add-version`, and the fields in the dashboard's export dialogs. The export says which three it used, also when it picked the anchor. Time splits of a bag, and the bags of a dataset version, all get one anchor: of the topics with messages in every one, the one with the most.

`resurrector export run.mcap -t /imu/data -f hdf5 -o out` does the same from a terminal, and `--start 10s --end 1min` (or `bf.time_slice("10s", "1min").export(...)`) exports a part of the bag.

Every topic you name must be in the bag; an unknown one fails the export before anything is written, with the bag's topic list in the message. A topic with no messages (in the bag, or in the exported time range) gets no file in any format (with `--sync`, no values in the table), with a warning, and an export whose topics are all empty (with `--sync`, whose synced table has no rows) fails instead of reporting success.

The files appear in the output folder once all of them are written, so an export that fails, is stopped with Ctrl-C or fills the disk leaves nothing behind. One that is stopped while the files move to their names finishes that first and says so. If a `kill -9` or a power cut comes at that moment, the next export into the folder puts the earlier files back first. At any other moment it leaves a hidden `.resurrector-partial-...` folder, which the next export there removes (from another machine or container, once it is a day old).

Exports of one recording add up in a folder: the same export again replaces its files (also with other settings, which it says), and another topic or format goes beside them, with `--split` too when the splits are the same. You can run several at once. An RLDS or LeRobot dataset needs a folder of its own. The splits of one are made to be read by one model: in RLDS they have the same columns and types, and LeRobot, which has no missing values, refuses a split whose fields or image sizes differ from the others', before it encodes anything.

Anything else in the way stops the export before it writes: another recording's export, a file you put there or changed yourself, a synced table with a topic the new one doesn't have, or an earlier export that this one would replace only in part (some of its topics at another rate, an old `val` split), because old and new files would read as one dataset. `--overwrite` (`overwrite=True`) replaces and removes those. Your files under other names stay, and so do arrays you added to an exported Zarr store. If the store's rows would no longer be the ones you made the arrays for, that needs `--overwrite` too. A hidden `.resurrector-export.json` records what each export wrote, and holds in a copy of the folder as well.

Without `-o`, `resurrector export` writes to `./export`. When that holds another recording's export, a command you type in a terminal writes to `./export-<bag name>` instead and says so; in a script it stops.

**What a table holds.** Every format but LeRobot is a table: one column per number, string or bool of the message, and one per element of a numeric list of up to 128 values. Image pixels, point clouds, longer lists (a LaserScan's `ranges`), lists of strings (joint names) or messages (`/tf`'s transforms), an Imu's covariances and every 6x6 covariance (Odometry's) aren't in it; any other 3x3 covariance is, such as a NavSatFix's `position_covariance`, as nine columns. The export names the fields it left out and what gets them: `resurrector export-frames` or the LeRobot format for images, `iter_messages()` in Python for the rest.

`--split train=0.8 --split val=0.2` (or `split={"train": 0.8, "val": 0.2}`) writes one folder per split. The default `--split-strategy time` gives each split a contiguous time window, which `split_manifest.json` holds in seconds from the start of the recording; `random` sends each row (each synced row with `--sync`) to a split at random, the same way every run, reading the bag once per split. Both stream and honor the format, sync and downsample settings; `random` can't write LeRobot or RLDS, whose episodes are contiguous.

Parquet, HDF5, CSV, Zarr and RLDS exports write the output a chunk at a time. With `--sync` or a synced preset (`rlds`, `training-tabular`, `multimodal`), the sync engine streams the inputs if any selected topic exceeds 1 million messages. Otherwise it loads the inputs into memory first. NumPy `.npz` accumulates one topic at a time and has a limit of 1 million rows. For larger topics, prefer Parquet. LeRobot holds one episode's frame grid (duration × fps × numeric fields) in memory and writes camera frames to disk. See the [performance contract](#performance-contract) for details.

| Format | Best For | Streaming |
|--------|----------|-----------|
| Parquet | Tabular sensor data, Spark/Polars pipelines | Chunk-streamed |
| HDF5 | One array per column, MATLAB compatibility (no pixels) | Chunk-streamed |
| CSV | Quick inspection, sharing with non-technical team members | Chunk-streamed |
| Zarr | Cloud-native, chunked, very large datasets | Chunk-streamed |
| **LeRobot** | Hugging Face LeRobot training: v3 dataset written by LeRobot's own writer, cameras as video | Input streamed; holds one episode's frame grid |
| NumPy (.npz) | Jupyter notebook workflows | Bounded by total topic size — hard-capped at 1 M rows |
| **RLDS** | OpenX / RT-2 pipelines: a dataset `tfds.builder_from_directory(folder)` opens, one episode per bag (no pixels) | Chunk-streamed |

HDF5, Zarr and NumPy have no missing value for integers or booleans, so those columns are written as float64 with NaN marking a missing value (booleans as 1.0 / 0.0); `timestamp_ns` stays int64. Integers beyond ±2^53 lose precision there (a warning says so); Parquet writes each column's dtype unchanged, nulls included, and where joined bags have a field as an integer in one and a fraction in the other, it is float64 in the whole file (an integer beyond ±2^53 beside a fraction is an error that names the field; with `--sync` it is rounded, with a warning). With `--sync`, every format gets the other topics' numbers as float64 (only the anchor's keep their dtype), with the same warning.

String columns are written as text: variable-length UTF-8 in HDF5 and Zarr, fixed-width unicode in `.npz` (every row as wide as the column's longest string; a warning names any column over 256 MB). A missing string is written as an empty string. A Zarr array is a folder, so of two fields that differ only in case (`T` and `t` in a ROS 1 message) the second is written as `t_2`, with a warning. When a topic's fields change partway through, say a driver that starts publishing JointState velocity later, every format has its column, lined up with `timestamp_ns`: the rows where it is missing are null in Parquet, empty in CSV and filled in HDF5, Zarr and `.npz` (with `--sync`, a number of a topic other than the anchor is NaN there in all of them). A column that a format has no type for (a list in CSV, say) is left out of the file, and the export fails with `ExportError` naming it (CLI: exit 1) once that file is written (not where it would replace an earlier export, which then stays as it was); later topics, splits and bags are not exported. RLDS keeps each column's type, float64 and uint64 included; every step has every field, so a missing float is NaN, a missing string is empty, and an integer or boolean column with a missing value becomes float64 with NaN there. An episode is one TFRecord record, which can hold 2 GB; a bigger one is refused before it is written. Zarr 3.0.x and 3.1.0 print zarr's own warning that variable-length strings aren't in the Zarr v3 spec yet; later versions don't.

LeRobot needs `pip install 'rosbag-resurrector[lerobot]'` (Python 3.12+, LeRobot's own floor). Zarr and RLDS need `pip install 'rosbag-resurrector[all-exports]'`. RLDS writes TFRecords with tensorflow, which the extra installs only where tensorflow publishes stable wheels: Python 3.10-3.13 on Linux (x86_64, aarch64), Apple-silicon macOS, and Windows x64, and Python 3.10-3.12 on Intel macOS, where it installs tensorflow 2.16 (the last Intel-macOS release, which needs numpy below 2). Elsewhere (Python 3.14, for one) the extra installs Zarr only, and `resurrector doctor` says why RLDS is unavailable. Reading an RLDS dataset takes `pip install tensorflow-datasets` too.

**How LeRobot export maps a bag.** Every topic is resampled onto a uniform `fps` grid (default 30, set with `--downsample`; at most 240 with a camera topic) using the latest sample at or before each frame time, so no future data leaks into a frame. One exception, logged as a warning: a field missing from a topic's first frames (a driver that starts publishing JointState velocity late) holds its first value in those frames, since NaN would make LeRobot's statistics for that field NaN. The grid spans only the window where all selected topics overlap; a topic with one message, such as a latched map, holds from then on. A topic that cuts the window short is named in a warning. Numeric fields become `observation.state`, without the message header and PX4's `timestamp` fields; image topics become `observation.images.<topic>` videos, and `--action-topic /cmd_vel` routes a topic into `action`. Text has no place in a frame: the export names the text fields and the topics it left out. LeRobot keeps numbers as float32, about seven digits, so a GPS latitude moves in steps of 0.4 m, and a Unix time or a long id is rounded; a warning names such fields. NaN, infinity or a number beyond 3.4e38 becomes NaN or infinity in the dataset, with a warning that names the fields. `--task "pick up the cube"` sets the task label. A multi-bag dataset version exports one episode per bag; bags whose fields or image sizes differ are refused before anything is encoded, with the differences. CI round-trips test exports through `LeRobotDataset` and checks frame values against the source bag.

**The action has to have its data.** LeRobot and RLDS exports stop at an `--action-topic` with data that an action has no place for: a camera, a point cloud, a `JointTrajectory` or any other list of messages, a list of more than 128 numbers, and raw bytes such as those of a CAN frame. In LeRobot, also a message with only text. The action would be a picture's height and width, or nothing. The message says what would be left out and what the action would have. If that is the command, as in a message with joint targets and a debug list, or you want it anyway, `--allow-any-action` (`allow_any_action=True` in Python, a button in the dashboard) exports it. Messages before the first frame or after the last don't count, as they aren't exported; one between them that a low frame rate passes over does. They also stop when no frame or step has a value of any action topic: its numbers are missing or NaN, come before the first frame or after the last, or are further from every step than the tolerance. A time stamp is no value; in RLDS, text is one. The message says which it is, and names the changes that would give a value: a higher rate, a wider tolerance, another anchor or other topics. When a part lacks a value (one of several action topics, a split, a bag), an RLDS export goes on and names the part, except for an action topic whose messages never have any data; a LeRobot dataset needs the same fields in every episode. Three things can be missing without a stop, and the export names them: text beside numbers, a covariance, and bytes that their name says are an id or a checksum (`uuid`, `crc`, `reserve`).

```bash
resurrector export run.mcap --preset lerobot -o ./pick_cube \
    --task "pick up the red cube" --action-topic /arm/command
```

### Robotics Transforms

Common operations built in:

```python
from resurrector.core.transforms import add_euler_columns

# Add roll/pitch/yaw (radians) from quaternion columns
df = add_euler_columns(imu_df, prefix="orientation")

# Laser scan to Cartesian coordinates. Pass the message's angle_increment:
# full-circle scanners differ on whether the last ray is at angle_max
from resurrector.core.transforms import laser_scan_to_cartesian
scan = next(bf["/lidar/scan"].iter_messages()).data
points = laser_scan_to_cartesian(scan["ranges"], scan["angle_min"],
                                 scan["angle_max"], scan["angle_increment"])

# Temporal downsampling
from resurrector.core.transforms import downsample_temporal
df_10hz = downsample_temporal(df, target_hz=10)
```

### Interactive Web Dashboard

```bash
resurrector dashboard --port 8080
```

It opens on the notebook. Cells share one time cursor, so hovering a plot moves the camera frame and the synced table with it.

| Cell | What it shows |
|---|---|
| **Plot signal** | A topic's numeric fields over time. Drag to select a window, then explain it or save a report of it |
| **Transform** | A signal derived from one field: derivative, integral, moving average, low-pass, scale, absolute value, shift, or your own Polars expression |
| **Statistics** | Min, mean, max and standard deviation of every numeric field, from every message |
| **Health report** | The score, each check and the issues found |
| **Synchronize** | Two or more topics aligned in time, one row per message of the anchor: the topic with the most messages, or the one you pick, such as a camera |
| **Compare bags** | One topic from several bags on one chart, each from its own start |
| **Camera frames** | A camera topic, frame by frame or following the cursor |
| **3D scene** | A point cloud with TF frames |
| **Semantic search** | Camera frames that match a description. Needs the `[vision]` extra and `index-frames` |
| **Query** | A Polars expression over a topic, as a chart and a table |

The left rail also opens:

- **Library**: search and filter the indexed bags, for example `topic:/imu/data health:>=80`
- **Datasets**: create versioned datasets, add bags to them and export them
- **Bridge**: stream a bag to the browser viewer or PlotJuggler
- **Help & Docs**: setup commands for coding agents, the most used commands and a Python example
- **Classic pages** (`/classic`): the earlier page-per-feature dashboard, for what has no cell yet

The classic pages have:

- **Explorer**: plots with zoom and linked cursors, a density ribbon that shows when each topic was recording, searchable bookmarks on the timeline, and **Trim & export** of a time range to MCAP, Parquet, CSV, HDF5, NumPy, Zarr or MP4. An MCAP trim also keeps the latest `/tf_static`, `/map` or other latched message from before the range, as a recording started there would. **Open in Jupyter** saves the visible range as Parquet and copies the code that loads it
- **Search**: semantic frame search across every indexed bag, as frames or clips
- **Compare runs**: one topic from two or more bags with a time offset for each, the difference between two of them, and statistics per bag
- **Compare**: topics and health of two bags side by side

The scan endpoint supports **Server-Sent Events** for real-time progress streaming:

```
POST /api/scan?path=/data/bags&stream=true
```

It sends an event for each bag as it is indexed. A bag that hasn't changed since its last scan isn't read again.

### Searchable Index

DuckDB-powered index for fast queries across your entire bag collection:

```python
from resurrector import search

results = search("topic:/camera/rgb health:>80 after:2025-01")
results = search('tag:"note:night run"')   # quotes for a term with a space
```

**Moved bags** keep their tags and notes: scan the folder they're in now. **Deleted bags** stay in the index, with theirs, until you drop them. `resurrector list` marks them `missing`; `resurrector prune` names them, asks, and drops them. In Python:

```python
from resurrector.ingest.indexer import BagIndex

index = BagIndex()
gone = index.missing_bags()      # find missing files (changes nothing)
removed = index.remove_stale()   # drop them from the index
```

## CLI Reference

```bash
# Scan and index a directory. The next scan reads only new and changed bags
resurrector scan /path/to/bags/
resurrector scan /path/to/bags/ --verbose --log-file scan.log

# Quick summary with sparklines and grouped topics
resurrector quicklook experiment.mcap

# Show bag info
resurrector info experiment.mcap

# Health check
resurrector health experiment.mcap
resurrector health /path/to/bags/ --format json --output report.json

# Quality gate for CI: exits 1 on an error-level problem, or ranks the outliers of a folder
resurrector qc experiment.mcap --fail-on-error
resurrector qc /path/to/bags/ --anomalies --json qc.json

# A bag contract: write one from a good bag, then check others against it
resurrector contract init good_run.mcap
resurrector contract check experiment.mcap --fail-on-violation

# Metrics against a baseline: capture it once, then gate on regressions
resurrector benchmark good_run.mcap --metrics metrics.json --baseline baseline.json --update-baseline
resurrector benchmark experiment.mcap --metrics metrics.json --baseline baseline.json --fail-on-regression

# Explain a time window in a report you can share, .html or .md
resurrector report experiment.mcap --start 12 --end 18 -o incident.html

# List indexed bags with filtering: the newest 100, or all with --limit 0
resurrector list --after 2025-01-01 --has-topic /camera/rgb --min-health 70
resurrector list --tag task:pick_and_place

# Drop bags that were moved or deleted from the index. Asks first
resurrector prune

# Export
resurrector export experiment.mcap \
  --topics /imu/data --topics /joint_states \
  --format parquet \
  --sync nearest \
  --output ./training_data/

# Compare two bags
resurrector diff bag1.mcap bag2.mcap

# CI gates: exit non-zero on a problem, and on a bag, baseline or contract that is missing or unreadable.
# Write the contract and the baseline once, as above. resurrector benchmark --help shows a metrics.json
resurrector qc /path/to/bags/ --fail-on-error
resurrector contract check candidate.mcap --fail-on-violation
resurrector benchmark candidate.mcap --metrics metrics.json --baseline baseline.json --fail-on-regression

# Tag bags for organization
resurrector tag experiment.mcap --add "task:pick_and_place" --add "robot:digit"

# Watch a directory and index new bags as they arrive
resurrector watch /path/to/recording/dir/ --interval 5

# Dataset management
resurrector dataset create my-dataset --desc "Pick and place training"
resurrector dataset add-version my-dataset 1.0 \
  --bag session_001.mcap --bag session_002.mcap \
  --topic /imu/data --topic /joint_states \
  --format parquet
resurrector dataset export my-dataset 1.0 --output ./datasets
resurrector dataset list
# Takes it out of the index. Exported files stay
resurrector dataset delete my-dataset 1.0

# Publish an exported dataset to the Hugging Face Hub, with the publish extra. --dry-run only writes its card
resurrector publish ./datasets/my-dataset/1.0 --repo-id your-name/my-dataset --dry-run

# Camera frames: export them, or make them searchable and search, with the vision extra
resurrector export-frames experiment.mcap --topic /camera/rgb --output ./frames
resurrector index-frames experiment.mcap
resurrector search-frames "robot arm reaching"

# Launch web dashboard
resurrector dashboard --port 8080

# Bridge: stream bag data over WebSocket
resurrector bridge playback experiment.mcap --speed 2.0 --loop --port 9090
resurrector bridge live --topic /imu/data --port 9090

# Coding agents: install the MCP server and skills, see what is installed, remove it
resurrector agent install
resurrector agent status
resurrector agent uninstall

# Run one agent tool yourself, or start the server by hand
resurrector tool bag_summary --bag experiment.mcap
resurrector mcp

# Check the install, and make a sample bag
resurrector doctor
resurrector demo
```

Every command has `--help` with its options and examples.

## Where Resurrector fits

- **Treat a bag like a Pandas DataFrame.** `bf["/imu/data"].to_polars()` and you're in your normal data-analysis flow. No protobuf, no ROS imports.
- **Health checks built in.** Catch dropped messages, rate drops, and gaps without writing a custom validator. Configurable thresholds.
- **Multi-stream sync.** `bf.sync(["/imu", "/joint_states"], method="nearest")` returns one aligned DataFrame.
- **ML-ready export.** Parquet, HDF5, CSV, Zarr, NumPy, plus first-class **LeRobot** and **RLDS** writers for Hugging Face / OpenX-style training pipelines.
- **Cross-bag overlay.** Compare the same topic across multiple bags on one chart — the "did the new firmware change the gait?" question, with a per-bag time offset, the difference between two runs and statistics for each.
- **Memory bounds you can trust.** See [Performance contract](#performance-contract).
- **PlotJuggler-compatible WebSocket bridge.** When the ad-hoc analysis is done, hand the data straight to PlotJuggler for live plotting.

For interactive 3D scene viewing, TF tree visualization, marker rendering, and live ROS connection, **use Foxglove**. For super-fast OpenGL time-series plotting with millions of points, **use PlotJuggler**. For pure-Python rosbag1/rosbag2 read+write with custom message types, **use [rosbags](https://pypi.org/project/rosbags/)**.

How they compare on what Resurrector is built for (checked December 2026). Everything in the Resurrector column runs on your machine, free, without an account:

| Capability | Resurrector | Foxglove | PlotJuggler | rosbags |
|---|---|---|---|---|
| DataFrame API on a bag (Polars/Pandas) | Yes | No | No | Partial |
| Built-in health checks (dropped msgs, rate drops, gaps) | Yes | No | No | No |
| Multi-stream timestamp sync | Yes (3 methods) | Visual only | Visual only | No |
| ML-export to LeRobot / RLDS | Yes | No | No | No |
| Cross-bag overlay (same topic, multiple bags) | Yes | Yes | Yes | No |
| Semantic frame search | Yes, on your machine | Beta, on hosted sites | No | No |
| Versioned datasets | Yes, local files | Yes, hosted | No | No |
| Bounded-memory streaming (per the [contract](#performance-contract)) | Yes | N/A | N/A | Partial |

## Supported Formats

Built ROS 2 first. MCAP is the modern ROS 2 default format (recommended since ROS 2 Iron) and the format we optimize for — self-describing, cross-platform, and readable without a ROS installation.

| Format | Extension | Status |
|--------|-----------|--------|
| **MCAP (ROS 2 default)** | `.mcap` | **Fully supported** — primary format |
| ROS 2 MCAP (directory bag) | dir with `metadata.yaml` + `.mcap` | **Fully supported** — opened through the `.mcap` inside; a bag split into several files is one bag per file. When a file that `metadata.yaml` lists is missing, the others still read and export, and every result names it: the health report has it as an error, `list` and the dashboard mark the bag as incomplete, and what is made from it (an export's record, a dataset's README, a contract) says so. `diff` and `report --baseline` don't compare such a bag, `benchmark` writes no baseline from it, and `qc`, `contract check` and `benchmark` fail it as gates. Without the `metadata.yaml`, files numbered `trip_0.mcap`, `trip_2.mcap` get a warning that `trip_1.mcap` isn't there |
| ROS 2 SQLite (directory bag) | dir with `metadata.yaml` + `.db3` | Converted on first open by `ros2 bag convert`, split and compressed ones included; one bag per folder |
| ROS 2 SQLite (single file) | `.db3` | Converted on first open by `ros2 bag convert` |
| ROS 1 bag | `.bag` | Converted on first open by the `[ros1]` extra or the `mcap` command-line tool |
| Compressed as a whole file | `.mcap.zstd` | Decompress it first: `zstd -d run.mcap.zstd` (MCAP's own chunk compression needs nothing) |

The converted copy stays beside the recording under its whole name (`run.bag.mcap`, `trip.db3.mcap` for a folder `trip`), so the next open is instant. The recording itself is never changed. When it changes, it's converted again, and a folder scan lists it once.

- **ROS 1**: messages read as their ROS 2 types (`sensor_msgs/Imu` is `sensor_msgs/msg/Imu`, `Header.seq` is left out), so exports, plots, images, TF and sync work as they do on a ROS 2 bag.
- **ROS 2 `.db3`**: needs `ros2` on PATH and the `ros-<distro>-rosbag2-storage-mcap` package. Before Iron a `.db3` doesn't hold its message definitions, and the ROS 2 that recorded it has them all, your workspace's included.

#### ROS 2 `.db3` without ROS

`rosbags-convert`, from the pure-Python `rosbags` package in the `[ros1]` extra, converts a `.db3` file or its folder on any machine. The error you get when you open one prints the command with your paths:

```bash
pip install 'rosbag-resurrector[ros1]'
rosbags-convert --src trip --dst trip_mcap --dst-storage mcap --src-typestore ros2_humble
```

Then open `trip_mcap`. `--src-typestore` is for a recording from before Iron and names the ROS 2 that recorded it. `rosbags-convert` knows ROS's own message types only: a type of yours stops the conversion unless you leave it out with `--exclude-msgtype my_msgs/msg/Gizmo`. To keep it, open the recording once where that ROS 2 and your workspace are sourced, and bring back the `.mcap` beside it. After a conversion that stopped with an error, delete `trip_mcap` before you run it again. A recording from Iron or later holds its definitions, so every type converts.

### Damaged bags

Every read compares the data with the checksum the recorder stored. A mismatch is an error that names the bag and the damaged seconds; the rest still reads with a time range that leaves them out (`bf.time_slice(start, end)`). In a folder, the other bags go on. `info` and `quicklook` show the topics and counts of such a bag, then the error, and exit with 1. `scan` indexes it without a health score, and `list` and the dashboard mark it as damaged. A message that is missing, or whose time isn't the one the bag's index has for it, is an error with or without checksums. Where only the index or a chunk's header has wrong times, or none, the messages' own are used; wrong ones are a warning, which `health` lists too. A changed value inside a message can't be seen in a bag recorded without chunk checksums, as `ros2 bag record` does by default (`health` says so).

A recording that was cut off has no index. `mcap recover run.mcap -o fixed.mcap`, from the [`mcap` command-line tool](https://mcap.dev/guides/cli), rebuilds it. A `.db3` that was cut off says so when you open it, one with damage inside when its conversion fails.

### Message types

Every topic decodes from the message definition the bag records (rosbag2 embeds one per type), custom types included. When a type has no usable definition, for example a bag that recorded only an IDL definition, Resurrector names the topic up front:

- `info` and `quicklook` list it with the reason.
- `export`, `dataset export` and `bridge playback` ask what to do: load its definitions from a path, go on without it (the health checks still cover it), or stop. Without a terminal they exit and name the flags to pass.
- The dashboard notebook shows a notice with a field for a `.msg` folder and a **Health only** button.
- In Python, `to_polars()`, `iter_chunks()`, `sync()` and `export()` raise `UndecodableTopicError`; `bf.undecodable_topics()` lists them first.

Point Resurrector at a folder of `.msg` files (your ROS workspace's `src/`, or an installed `share/` folder) or at a Python file that calls `register_decoder()`:

```bash
resurrector export run.mcap --decoders ~/ros2_ws/src

# Or for every command, the dashboard and Python
export RESURRECTOR_DECODERS=~/ros2_ws/src
```

```python
import resurrector
resurrector.load_decoders("~/ros2_ws/src")
```

Types the `.msg` files use but don't define come from the bag's other definitions. `std_msgs/Header` and the plain `geometry_msgs` types (poses, twists, transforms, points) come with Resurrector, for a bag that doesn't have them. For any other, load the folder of its package too: `--decoders` can be given more than once. The dashboard loads `.msg` folders only: a Python decoder runs code, so load one with `--decoders` or `RESURRECTOR_DECODERS`.

A Python decoder replaces the bag's own definition, or Resurrector's decoder, for its type. A `.msg` file is for a type nothing else decodes, so a Python decoder comes before one wherever each is named. Of two Python decoders, or two `.msg` files, for a type, the one you name with `--decoders`, `load_decoders()` or `register_decoder()` comes before the one in `RESURRECTOR_DECODERS`, and of several paths the last one counts. In Python, a variable you change counts from the next read; a file you edit, once `load_decoders()` loads it again.

## Architecture

**Deep-dive: [ARCHITECTURE.md](https://github.com/vikramnagashoka/rosbag-resurrector/blob/main/ARCHITECTURE.md)** — the system shape, the
load-bearing design decisions and their tradeoffs, and what I'd do differently.
The short version:

```
resurrector/
  ingest/          # Scanner, parser, indexer, health checks
  core/            # BagFrame, sync, transforms, export, datasets, topic groups
  cli/             # Typer CLI with Rich formatting
  dashboard/       # FastAPI backend + React frontend
```

**Design principles:**
1. **Bounded memory** — see [Performance contract](#performance-contract) for the exact rule, enforced by tests
2. **Batteries included** — health checks, sync, transforms, export with zero config
3. **Escape hatches** — `.to_polars()` / `.to_pandas()` / `.to_numpy()` to drop into familiar tools
4. **ROS-aware but not ROS-dependent** — parses MCAP directly, no ROS installation needed
5. **Fast** — Polars for processing, DuckDB for queries, lazy evaluation
6. **Reproducible** — versioned datasets with manifests and auto-generated documentation

## Performance contract

> **For a large sync, stream both the inputs and the result.** Use `iter_synchronize(..., engine="streaming")` and process each chunk before requesting the next one.

Dashboard plotting, health checks, density, cross-bag overlay, `iter_chunks()` and `materialize_ipc_cache()` process data in chunks. Parquet, HDF5, CSV, Zarr and RLDS exports write chunks of output. For synced exports, the automatic engine loads the selected inputs into memory when each has at most 1 million messages. It streams the inputs when any selected topic exceeds that limit. Calling `bf.sync()` returns the full result as one DataFrame with either engine.

**LeRobot** buffers one episode's frame grid. **NumPy `.npz`** holds the converted arrays and raises `LargeTopicError` above 1 million rows. Use Parquet for larger topics. The eager **`bf["/topic"].to_polars()`** path materializes the full topic and refuses topics over 1 million messages unless you pass `force=True`.

The contract is verified by [tests/test_streaming_oom.py](https://github.com/vikramnagashoka/rosbag-resurrector/blob/main/tests/test_streaming_oom.py), which builds synthetic bags of 32,500 to 960,000 messages and checks each workflow's peak RSS against a fixed budget. Run it locally with `pytest -m slow`; CI runs it on every push in the `memory-regression` job.

### Tuning the bounds

Every knob below has a sensible default. Override per-call when you need to — there is no global config file or environment variable.

| Knob | Default | Where it applies | When to change it |
|---|---|---|---|
| `chunk_size=` | `50_000` | `iter_chunks()`, `materialize_ipc_cache()` | Lower for tighter RSS budgets on small machines; raise to reduce per-chunk overhead on fast NVMe |
| `chunk_size=` | `10_000` | `iter_synchronize()`: rows per chunk of the synced table | The streaming sync engine holds a chunk of rows per topic plus one of output, so memory follows this, plus up to 64 MB. Lower it for many-topic or wide syncs. It doesn't change the table's columns: that engine takes them from each topic's first 50,000 messages |
| `late_columns=` | `"drop"` | `iter_synchronize()`, streaming engine: a field that first appears after a topic's first 50,000 messages | `"drop"` leaves it out with a warning, so every chunk has the same columns. `"add"` adds it to the later chunks |
| `tolerance_ms=` | `None`: 50 ms for `nearest`, no limit for the others | `bf.sync()`, every method: the largest time difference that counts as a match, in milliseconds or `"no limit"`. Memory doesn't depend on it | Raise it for slow topics under `nearest`; set it under `sample_and_hold` or `interpolate` to get NaN instead of stale or bridged values |
| `boundary=` | `"null"` | `bf.sync(method="interpolate")`: rows before a topic's first sample or after its last | `"drop"` leaves those rows out, `"hold"` takes the nearest sample, `"error"` raises `SyncBoundaryError` |
| `out_of_order=`, `max_lateness_ms=`, `max_buffer_messages=` | `"error"`, `0.0`, `100_000` | `bf.sync()`, streaming engine: a topic whose timestamps go backwards. `"reorder"` holds up to that many messages back to sort them | Never needed for a bag: messages are read in log-time order, whatever order they were written in. They cover views of your own passed to `resurrector.core.sync.synchronize` |
| `engine=` | `"auto"` | `bf.sync()` engine selector | `"auto"` picks eager when each topic has at most 1 million messages. A larger topic triggers streaming. Force one explicitly to override |
| `force=True` | `False` | `to_polars()`, `to_pandas()`, `to_numpy()` on a topic > 1 M messages | Escape hatch to materialize a large topic eagerly — you accept the RSS cost |

### Hard limits (not configurable)

These are constants the test suite verifies. There is no env var or config file to override them — by design, since they're the *contract*, not a tuning knob.

| Constant | Value | Behavior past the limit |
|---|---|---|
| `LARGE_TOPIC_THRESHOLD` | 1,000,000 messages | `to_polars()` / `to_pandas()` / `to_numpy()` raise `LargeTopicError` unless you pass `force=True`. Also the cutoff `engine="auto"` uses to pick streaming over eager in `bf.sync()` |
| `NUMPY_HARD_CAP` | 1,000,000 rows | NumPy `.npz` export refuses entirely (no `force=` escape) and raises `LargeTopicError` pointing at Parquet |

If you want to raise these on a big-RAM machine, the only options today are forking or monkey-patching the constants. There is no user-facing override yet.

## Development

```bash
git clone https://github.com/vikramnagashoka/rosbag-resurrector.git
cd rosbag-resurrector
pip install -e ".[dev]"

# Run the tests, which build their own bags. The slow memory tests run with -m slow
pytest tests/

# Build dashboard frontend
cd resurrector/dashboard/app
npm install && npm run build
```

### Test Coverage

| Test Suite | Covers |
|-----------|--------|
| test_integration | Full pipeline: scan → index → health → sync → export |
| test_cli | All CLI commands including quicklook, watch, dataset |
| test_api | FastAPI endpoints: CRUD, health, sync, search, export |
| test_dataset | Dataset manager: create, version, export, manifest |
| test_bag_frame | BagFrame API, time slicing, conversions |
| test_ingest | Scanner, parser, indexer |
| test_sync | All 3 sync methods |
| test_health | Health checks, recommendations, caching |
| test_health_config | Configurable thresholds, edge cases |
| test_health_loss, test_health_patterns, test_health_count, test_health_mixtures | Lost messages, several nodes on a topic, rate changes, pauses of the whole recording |
| test_export | All export formats, downsampling |
| test_topic_groups | Topic classification, custom patterns |
| test_compressed_image | CompressedImage CDR parsing, decoding, iter_images |
| test_export_frames | PNG/JPEG sequences, MP4 video, subsampling |
| test_vision | FrameSampler, CLIPEmbedder, FrameSearchEngine with the real CLIP model (auto-skip) |
| test_frame_search | Which frames are indexed, clips, index-frames / search-frames, the dashboard's search (no CLIP needed) |
| test_bridge_protocol | Flat JSON encoding, key format, list expansion, NaN, what is left out |
| test_bridge_plotjuggler | PlotJuggler's bridge protocol: replies, schemas, binary frames, time over loops |
| test_bridge_buffer | Per-client queue: even thinning, drop counts, bounds, rate cap |
| test_bridge_playback | Playback engine: play, pause, resume, speed re-anchoring, topic filter, behind-schedule yielding, `--loop` with an empty filter, replay after a final-message pause |
| test_bridge_server | REST API: topics, metadata, status, playback controls |
| test_bridge_latched | Latched topics for late clients, after a seek and in recordings; each message recorded once |

## Contributing

Contributions welcome! Key extension points:

- **New export formats**: Add a method to `resurrector/core/export.py`
- **New health checks**: Add a `_..._result` function to `resurrector/ingest/health_check.py` and call it from `finalize_state`
- **New transforms**: Add to `resurrector/core/transforms.py`
- **New topic groups**: Add patterns to `resurrector/core/topic_groups.py`

## License

MIT
