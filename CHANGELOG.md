# Changelog

All notable changes to RosBag Resurrector are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres to [Semantic Versioning](https://semver.org/).

Each release has a **What's New** one-liner summary followed by feature lists grouped by category so readers can scan changes without reading diffs.

---

## [0.10.0] — 2027-01-02

### What's new

Use 13 tools and five installable skills to check ROS recordings, locate an
incident, retrieve the nearest camera frame and export synchronized data.

Run `resurrector tool --list` to discover the tools. To add just the triage
workflow to a Codex project, run
`resurrector agent install --for codex --skill triage --skills-only`.

**Upgrading from 0.9.0?** Rescan your recordings to refresh health scores.
Recheck rate thresholds for topics that start late or stop early. Explicit
sync tolerances now apply to every method. Use a fresh export folder when
you want to keep the previous files. See the upgrade notes below for details.

### Performance

In a benchmark with four 1 kHz topics of 1.05 million messages each,
streaming synchronization used about a fifth of the memory it used in
0.9.0. The table shows the memory added by each call on a MacBook Air M5
with Python 3.12.

| Operation | v0.9.0 | v0.10.0 |
|---|---|---|
| `iter_synchronize` | 730 MB | 140 MB |
| `export(sync=True)`, Parquet | 810 MB | 170 MB |
| `export(sync=True)`, HDF5 | 790 MB | 170 MB |
| `export(sync=True)`, Zarr | 770 MB | 200 MB |

- The streaming sync engine, which these topics use, works in chunks of
  10,000 rows (`SYNC_CHUNK_SIZE`, was 50,000). The rows and columns are the
  same; only the chunk boundaries move. Pass `chunk_size=` to
  `iter_synchronize` to change it. `nearest` holds two samples of a topic
  whatever the tolerance, so none is too wide.
- `resurrector scan` takes 1.5 s for a 1.6 GB camera bag (6.6 s in 0.9.0).
- A second scan of a folder reads only the bags that are new or changed.
- `health` on a 346 MB recording without chunks (ROS 2's `fastwrite`)
  adds 5 MB of memory (355 MB in 0.9.0).

### Coding agents

Claude Code, Codex, Cursor and VS Code Copilot can use the same bag tools.
Each JSON result has a default budget of 24 KiB. MCP framing, image
attachments and saved files are separate.

The measurements below compare 100 s and 800 s synthetic bags with IMU
and joint state data on a MacBook Air M5 with Python 3.12. The sync test
forces streaming. By default, sync loads the input topics into memory
unless at least one has more than 1 million messages.

| Tool | Peak memory, 100 s to 800 s bag | Result size |
|---|---|---|
| `health_check` | 3 MB to 4 MB | 0.7 KB |
| `explain_window` | 5 MB to 6 MB | 1.0 KB |
| `topic_stats` | 118 MB to 131 MB | 2.2 KB |
| `find_events` | 106 MB to 115 MB | 7.5 KB |
| `read_series` | 109 MB to 129 MB | 22 KB |
| `sync_topics` (streaming engine) | 91 MB to 114 MB | 4.0 KB |
| `export`, Parquet | 134 MB to 178 MB | 0.9 KB |

A topic with more fields takes more: `export` of joint states, 18 numbers each,
takes 219 MB for 240K messages, 255 MB for 720K and 243 MB for 1.4M.

- `resurrector agent install` adds the tools (an MCP server) and five
  skills to the project for each host it finds, or `--for
  claude,codex,cursor,vscode`; `--user` for every project. `agent status`
  shows what's installed and `agent uninstall` removes it.
- `agent skills` lists the workflows. Choose one with `agent install --for
  codex --skill triage --skills-only` to leave MCP settings alone.
  `agent uninstall --for codex --skill triage` removes just that workflow.
  A connected MCP server still offers the complete tool and prompt catalog.
- `tool NAME --describe` includes a JSON input schema. Use `offset` to
  page through `find_events` when several intervals share a timestamp.
- Also as a Claude Code plugin (`/plugin marketplace add
  vikramnagashoka/rosbag-resurrector`; the README has the download to run
  first), skills only with `npx skills add
  vikramnagashoka/rosbag-resurrector`, and in the MCP Registry as
  `io.github.vikramnagashoka/rosbag-resurrector`.
- Thirteen tools: `find_bags`, `bag_summary`, `health_check`,
  `topic_stats`, `read_series`, `find_events`, `explain_window`,
  `get_frame`, `sync_topics`, `export`, `compare_bags`, `run_qc` and
  `load_definitions`. Big results (synced tables, exports, frames) go to
  files; capped lists say how to get the rest. `sync_topics` puts a
  `result.json` with every list in full beside its table.
- Results carry `notes`: what was rounded, left out or guessed, in a
  sentence each. `find_bags` lists the bags it can't read and why.
- Set `RESURRECTOR_AGENT_MAX_BYTES` to change the budget. The minimum is 2,048 bytes.
- `resurrector mcp` serves them over stdio, or streamable HTTP on
  127.0.0.1 with `--http`. Hosts that support it ask you what to do
  about a topic with no message definition; long calls report progress
  and stop when the host cancels.
- `resurrector tool NAME` runs any tool from a shell with the same JSON.
  `info`, `health`, `list`, `quicklook`, `export`, `report` and
  `dataset list` take `--json PATH`, and `--json -` prints JSON alone on
  stdout.
- The dashboard's Help page has the install command for each host, with
  copy buttons that work over plain http too.
- `examples/27_agent_tools.py` calls the tools from Python and over MCP.

### Changes to know before upgrading

- **Agent arguments.** Leave out a flag to use its default. A flag value
  of `null` is literal text. In JSON, `null` still requests the default
  for optional arguments. This can select all topics or skip a contract.
  Pass topic and field names as nonempty lists and use whole numbers for
  offsets. A decoder retry preserves an unlimited sync tolerance.
- **Automated quality checks.** A successful `run_qc` call can return
  `passed: false`. Verify the contract path and require `passed: true`
  before accepting a recording.
- **Recording contracts.** JSON and YAML files with repeated keys now
  fail to load, including repeated topics and rate limits. Combine the
  requirements into a single rule per topic before running CI.
- **Bridge**: `bridge playback` and `bridge live` listen on this machine
  only. `--host 0.0.0.0` opens one to your network.
- **Web pages**: the dashboard and the bridge answer only pages from this
  machine, or from their own address once you open them with `--host`. Any
  other web site gets a 403. PlotJuggler, curl and Python clients connect
  as before.
- **Dashboard scans** skip a link that leads out of the folders the dashboard
  may read (`RESURRECTOR_ALLOWED_ROOTS`) and name it. Bags indexed from the
  command line can be read wherever they are.
- **Expressions** take numbers, text, operators and Polars methods on
  columns, in the Query cell, bridge filters, `find_events` and
  `apply_polars_expression`. Anything else, such as `map_elements` with a
  Python function, is refused.
- **Sync**: a tolerance you pass limits every method,
  `sample_and_hold` and `interpolate` too. Without one, `nearest` uses 50 ms and the others have
  no limit. `interpolate` has no value outside the time a topic was
  recorded, and takes in text and list fields. Of several messages with one
  time, `nearest` takes the last. Dataset versions made before
  0.10.0 keep the rules they were made with.
- **Topic rates** are measured from a topic's first message to its last. For
  topics that start late or end early, make contracts and benchmark
  baselines from 0.9.0 again.
- **Health scores**: weighted by how much of a topic is lost, so scores
  move. One gap is one issue; it's an error from 1 s of silence or a fifth
  of the topic. A pause of the whole recording is told once and takes up to
  20 points off the bag, none off its topics. An empty bag scores 0.
  Impossible log times, and one time for every message, are errors. Rescan
  to update the scores in your index.
- **Exports**: an export appears whole or not at all. Exporting the same
  recording again replaces its files, and another topic or format goes
  beside them, in the same splits too. RLDS and LeRobot datasets need a
  folder of their own. Another recording's export, or a file you put there
  or changed, stops it unless you pass `--overwrite`. So does a file that
  0.9.0 exported, the first time it is replaced: 0.9.0 left no record of
  what it wrote.
  Without `-o` at a terminal, a second recording goes to
  `./export-<bag name>`. The folder holds a hidden
  `.resurrector-export.json` that lists what was written.
- **`ExportError`**: no column fails for appearing late, so
  `FAILURE_LATE_COLUMN` and `ExportColumnFailure.array_storable` are gone.
  `ExportColumnFailure.in_file` says whether the file has the column, without
  its later values.
- **`publish`** stops when the folder has a `README.md` you wrote, or a card
  you edited, where the dataset card goes. Rename it, and it is uploaded
  beside the card. A `README.md` that 0.9.0 wrote is kept as
  `.resurrector-README-before-0.10.0.md`, and not uploaded.
- **Dataset and version names** that differ only in upper and lower case are
  refused: they are one folder on macOS and Windows.
- **LeRobot rate**: a whole number of frames per second.
- **`contract init`, `report -o` and `bridge --record`** need `--overwrite` to
  replace a file.
- **Filters** without a value (`health:`, an empty `--has-topic`) and scores
  over 100 are errors, in `list`, `search()` and the dashboard's search alike.
- **Contracts, benchmarks and `diff`** read the whole bag, about a second per
  GB, and fail on one with a damaged part or, as gates, on a split recording
  with a file missing, which `diff` doesn't compare. A contract whose version
  isn't 1, or with a rate under 0, is an error.
- **Limits**: a time or value exactly on a limit is within it, in sync,
  trims, health, contracts and benchmarks. NaN matches no comparison, and a
  benchmark metric over a field with NaN in it fails.
- **PointCloud2** tables have two more columns, `header.stamp` and
  `is_dense`.
- **RLDS and LeRobot**: an RLDS export is a dataset folder
  (`dataset_info.json`, `features.json`, `.tfrecord` shards) that
  `tensorflow_datasets` opens. Bags with different topics, fields or image
  sizes are refused before a LeRobot export starts encoding.
- **Dataset license**: empty unless you set one, in the dataset's metadata
  and in `publish`.
- **`--downsample`** keeps a topic's last message when the new rate has a row
  for it, so row counts can grow by one.
- **The derivative transform** has no value for a topic's first message.
- **Exit codes**: `qc`, `benchmark`, `contract check` and `diff` fail on
  input that's missing or can't be read. `health` and `qc` exit 1 when
  there is no bag; `benchmark --fail-on-regression` exits 2 without a
  usable baseline.
- **Time windows**: the start is included and the end isn't, except that a
  window ending where the bag ends keeps the last message. The dashboard
  shows seconds from the bag's start everywhere.
- **Minimum versions**: polars 1.33, duckdb 1.2.2, pyarrow 16, mcap 1.4 and
  typer 0.18. pip updates them with the upgrade; a project that pins an older
  one has to move the pin. PyYAML is installed too.
- **Extras**: `[watch]` and `[vision-openai]` still install, but aren't
  needed. `watch` works out of the box, and image search runs on your
  machine with `[vision]`.
- **Image search**: every camera is indexed, with many more frames of a
  fixed one. Run `resurrector index-frames BAG --force` for bags you
  indexed before.

### Dashboard

- Statistics cover every message, 64-bit integers included, and count
  infinite values apart from missing ones. Small topics are drawn exactly
  as recorded, and a missing value is a gap in the line. The value at the
  cursor is the one the bag recorded there, on a topic of any length.
- Expressions count in 128 bits, in the Query cell, bridge filters and
  `find_events`: a sum of clock times or a 64-bit counter times 16 is exact.
  Where 128 bits might not hold the result, as in the product of a whole
  column or a power of 3 and more, it is a float.
- Values have as many digits as tell them apart: a latitude of 47.3977120
  isn't 47.40. Tables keep every digit of a 64-bit counter or a clock, rows
  1 ms apart have different times, a rate under 1 Hz isn't 0, and a
  recording of 40 ms isn't 0.0 s long, on the command line too.
- Times and lengths under 0.1 s have the digits they need: 0.0030s, not 0.00s.
- Notebooks, cells and folders are kept in the browser, and can be renamed
  and filtered. The Share link holds the notebook, and the command bar runs
  what you type, arguments by name too, or names the one it can't use.
- Small print in the notebook has a contrast of 4.5:1 or better.
- The 3D view draws clouds, markers and the robot model where the bag's
  transforms had them, z up. A cloud or marker recorded at another time than
  the one shown says when, and is placed where it was then; a transform with
  NaN in it is left out, and named. Markers made of points are
  drawn (lines, triangles, dots, cubes, spheres, arrows), up to Max points.
  It says what it can't place or draw, and why, and names transforms on topics
  other than `/tf` and `/tf_static`, which it doesn't read. The last of 300 clouds of
  2 MB shows in 0.3 s, was 7.7 s. Of a cloud, marker or transform message
  that was cut short it draws what is there, and says so.
- Explorer has Reset zoom, a topic filter and keyboard selection, and adds
  a bookmark at the pointer (press B) or at a time you type. Sync tables
  show every column, exact timestamps and where a value is held.
- An export, a trim and a dataset export say which topics have no data and
  why, which fields a table can't hold and what to use for them, whether
  they replaced an earlier export or went beside one, and what was rounded.
- Message definitions loaded or corrected on the page apply to the open
  cells at once.
- Search shows whole pictures, and a search cell keeps its lowest
  similarity.
- Datasets are made, filled and exported on the page: pick bags and topics
  for a new version, and see what each version holds.
- A topic of text shows its messages, in the notebook and the Explorer.
- Plot lines break where a topic was silent, and so does a line around a
  damaged part of a bag; the rest is drawn, and the Explorer's strip of
  messages over time marks that part. A health finding's time opens a plot
  of that moment.
- Every point is at the time it was recorded, in overlays and with many fields
  too. What is drawn in part says so: 7,500 of 30,000 points of a cloud, or
  2,000 points for 20,002 messages.
- Charts, tables, overlays, the bridge and the agent tools count the messages
  that didn't decode, ones that were cut short included.
- After a reload or Back, the Library search, both Compare pages and the
  Explorer's scene and sync table are as you left them. A bag scanned in a
  terminal is there when you come back to the page.
- Derived series follow the zoom and can be removed. The Explorer's address
  keeps the topic and the zoom, and a drag on the message ribbon zooms. A
  zoom in value stays when you add a bookmark.
- Method, tolerance and anchor can be set wherever topics are aligned: the
  notebook's sync cell, whose table follows the cursor, the Explorer's Sync
  tab, the export dialogs and a dataset's new version. The notebook syncs
  camera topics too: with one as the anchor, a row per frame. The Sync tab
  shows rows of the settings on screen only. The memory for a synced
  table stops growing at 300,000 messages. The Library search is on the notebook too.
- A page that can't load says why: the file moved, another program has the
  index open, the dashboard stopped. Pages keep answering during a long
  scan, export or explanation.
- A scan says which bag it's on and can be stopped, and names each bag it
  couldn't read with the reason. Bags appear as they are read, and a scan
  reads only new and changed ones.
- A bag that moved, was renamed and scanned again keeps its tags, notes,
  dataset place and notebook. One that changed since its scan, or whose
  file is gone, is marked in lists, search results and datasets. Bags with the same file name show their folder
  too, and long lists have a filter.
- A page left open while its bag was recorded again shows the new recording,
  all of it, and keeps what you had typed or opened. A notebook and the
  Explorer offer to scan it. A bookmark made in the earlier recording is
  listed as such and stays off the new one's chart.
- A page left open while the index was deleted and built again says so. It
  never shows another recording under your bag's name.
- An export or trim asks before it replaces a file. A trim of one topic
  goes to the file you name.
- An empty library offers a folder scan, an upload or a demo bag. Old
  addresses lead to the new pages, and the pages fit a phone.
- Compare keeps bags with the same file name apart, and works out the
  difference from the recorded messages.
- With `RESURRECTOR_ALLOWED_ROOTS` set, "Open in Jupyter" works and the
  suggested output folders are ones the dashboard may write. An error about a
  folder that isn't allowed gives the value that allows it.
- Offsets, times and limits can be typed key by key, a minus sign and a
  decimal point included. Search says which query its results answer.
- When the AI summary can't be written, Explain and the report say why.
  Only the bag's file name and the findings are sent.
- Works offline: the fonts and the bridge viewer ship with the app.

### Exports and datasets

- RLDS exports hold one episode per bag and keep each field's type.
- `bf.export` takes `sync_tolerance_ms` and `sync_anchor`, for a split too.
  `resurrector export` and `dataset add-version` have `--sync-tolerance-ms`
  and `--sync-anchor`, and the agent's `export` tool takes all three as `sync`.
  A tolerance can be `"no limit"` everywhere. A synced export says which
  method, tolerance and anchor it used. Time splits, and the bags of a
  dataset version, share one anchor, and their RLDS or LeRobot datasets the
  same fields and types.
- A sync without a limit says how many rows show a topic's value from after
  its last message or before its first, and how old it is.
- A sync names a topic that no row has a value of, or under 1% of them, or that
  has no column, and says why: its first message comes 3 s after the last row,
  say. So do synced exports, splits, dataset versions, the dashboard and the
  agent tools.
- Parquet and CSV exports, and the agent's `sync_topics`, have the fields that
  first appear after a topic's first 50,000 messages, as the other formats do.
- A column that CSV has no text for, a list say, is named with the format that
  takes it.
- The dashboard and the agent tools show every note about a field that is in a
  table: one that has its text because no column type fits it, or a Zarr array
  under another name.
- `export --start` and `--end` export part of a bag. `--task` and
  `--action-topic` set the LeRobot and RLDS fields; at least one other topic
  has to be the observation. An action topic with data that an action has no
  place for (a camera, a point cloud, a trajectory, a CAN frame) is refused
  with the reason, and so are actions without a value in any frame or step of
  the dataset, with what would give them one. `--allow-any-action` exports
  them anyway. An RLDS export names a split, bag or action topic without a
  value.
- A LeRobot dataset skips a bag with no messages and names it, and names the
  fields with NaN or infinity in them.
- LeRobot export and splits by time don't take the result of
  `concatenate_bags`, and say what to use.
- NumPy export of `concatenate_bags` with `downsample_hz` works.
- `concatenate_bags` can be synced, with `.sync()` as one bag can: by time
  across the bags, in any order and at any size, with the rows in the order the
  bags are read. Where a row of one recording has a value of another, a warning
  counts the rows. A lower rate works in any order too, exports name the fields
  that have no column, and a field that is a whole number in one bag and a
  fraction in the other keeps both.
- A decoder of your own can give objects such as a UUID or an Enum: tables and
  every export have their text, with a warning. A field that it leaves null in
  the first 50,000 rows keeps its later values in Parquet.
- `export_lerobot` makes a camera that is only in `action_topics` an
  observation, as every other way to export does.
- LeRobot lists text fields and topics without numbers as left out, and
  refuses a rate over 240 with a camera before it reads the bag. What it says
  about a split or a slice names the split, in seconds from the bag's start.
- What is logged while several splits or bags are exported, overlaid, joined
  or indexed for search starts with the split's or bag's name, and a note on
  a column names its table.
- `split_manifest.json` gives each time split's range in seconds from the
  bag's start, also when a slice was split (`--start`, `bf.time_slice`), so
  `bf.time_slice(start_sec, end_sec)` cuts the same rows out again.
- A dataset version without bags, with an anchor its bags don't have, with
  nothing to export or with metadata of the wrong type is refused when it's
  made, and what will stop its export as things are is said. RLDS datasets carry
  the description, license and citation.
- 16-bit colour cameras keep their colours in JPEG, video, the dashboard and
  reports.
- A dataset version exports from any folder, also when its bags were added
  with relative paths or have moved since the last scan.
- `dataset delete`, `dataset export --overwrite` and
  `--skip-undecodable`. Topics and bags are checked when you add a version.
  A bag whose size or first megabyte changed since is refused, and one that
  was only modified, or put there again, gets a warning.
- Results, the dataset README and the Hub card say which topic each file
  holds. `export --json` counts the messages that didn't decode.
- Topics without fields (`std_msgs/Empty`) export, sync and play back.
  uint64 values of 2**63 and more export as they are, and a synced table,
  which rounds them, says so.
- Every field a table leaves out is named, covariances included. LeRobot
  names the fields whose whole numbers float32 rounds.
- No command writes over the recording it reads. Options that write a
  report, log or baseline refuse a recording's name, an exported table, the
  index and the command's own input, and write the file whole or not at all.
- `report` without `-o` takes a free name. `search-frames --save` keeps an
  earlier search's folder unless you pass `--overwrite`.
- Camera presets pick topics by message type, so any camera name works.
- `publish --dry-run` lists the files it would upload. The card has a
  loading example for each table. Local paths in it, and in any report saved
  beside the data, become names. The quality grade is left out when a bag
  isn't the one the dataset was made from.
  Publishing again removes the files an earlier publish put there that the
  dataset no longer has, and nothing else.
- A full disk, Ctrl-C or `kill` ends an export with a message and leaves no
  partial files. If a file can't be moved into place, the earlier export
  comes back, after a `kill -9` or a power cut too. A video is read back
  before it counts as written.
- Several exports of one recording can write to one folder at the same time.
- Arrays you add to an exported Zarr store stay when you export again, in
  the store's own Zarr format, and consolidated metadata is made again. If
  the rows are other ones than you made them for, the export says so and
  needs `--overwrite`.

### Bag files

- ROS 1 `.bag` files are read in full with `[ros1]` or the `mcap` tool.
  `.db3` files and folders convert through ROS 2, split and compressed ones
  too. Without ROS 2, the error prints the `rosbags-convert` command that
  converts yours.
- `--decoders` with only your workspace's `.msg` files is enough when they
  use `std_msgs/Header` or the plain `geometry_msgs` types: Resurrector has
  those definitions. For any other type, the message names the package to
  add.
- A Python decoder file in `RESURRECTOR_DECODERS` decodes every type it
  registers, before the bag's own definition, in all commands, Python and the
  dashboard. It comes before a `.msg` file; of two alike, what `--decoders`
  names comes before the variable.
- MCAP files written without chunks (ROS 2's `fastwrite`) are read in
  bounded memory.
- A damaged bag is reported with the seconds it affects. `scan` indexes one
  that reads in part, `list` and the dashboard mark it, and `info` and
  `quicklook` show its topics and counts with the error. A read of some
  topics of an uncompressed bag checks its checksums too. A missing message
  or a changed time is found in bags without checksums as well. Where the
  index or a chunk's header has wrong times, or none, reads go by the
  messages' own; wrong ones are a warning, and `health` lists it. Files
  without an index or statistics get the same checks.
- A `.db3` that was cut off says so, with or without ROS 2.
- Camera topics in a video codec (H.264, H.265) are refused with the reason.
- Trimmed MCAP files start with the latest latched messages, so `/tf_static`
  and maps work in the clip.
- A field that your bag's definition adds to a standard type is in tables,
  exports and `iter_messages()`. A topic recorded with more than one type
  has each of them in `info`, `diff`, `contract` and `qc`.
- `scan --full-hash` covers every file of a recording folder.
- `health` judges a topic of several nodes, such as `/tf`, or of a node that
  sends many messages at a time, by how many messages come: it tells a silence,
  and when one of the nodes stops. Where the times look the same for lost
  messages and for how a topic sends (most messages missing at random, every
  third one missing, the same ones missing in every cycle), one warning names
  both, with the share that would be missing. It costs one point at most.
- `health` finds a rate that rose during the recording, slower stretches of
  topics with uneven intervals, and header stamps that stand still or are
  missing. What a slower stretch lacks counts as missing, unless the node sends
  whenever it is done with something. A topic that ends 10 seconds before the
  recording is an error and costs a point per percent of it. Messages that only
  came late aren't counted as missing. It names the topics it can't judge, and
  why, and says when a file has no checksums to find damage with. A file
  without an index gets the same report as one with it.
- Messages smaller or larger than usual, such as a list that is empty for a
  while, are a warning in `health` and cost one point at most. The health of a
  time slice notes a topic that is a quarter or more slower there than on
  average.
- `contract check` fails for a topic that stopped before the end of the
  recording, if its average up to there is too low. `contract init` names what
  health found in the good run.
- A bag recorded with the `noRepeatedSchemas` storage option is decoded
  like any other, and `trim` keeps its message definitions. A definition that
  was in a damaged part isn't guessed: the topic says which seconds held it.
- `diff` shows both rates of each topic, in its table and its JSON. A rate or a
  message definition that only one of the bags has is a change, and a warning
  in a folder's `qc`.
- A recording in several files with one of them gone names it, in every
  command, the agent tools and what is made from it: `export --json`, an
  export's record, a dataset's README and card, a contract. It is an error in
  the health report and a violation in `contract check`, so `qc`, `contract
  check` and `benchmark` fail as gates, `diff` and `report --baseline` don't
  compare it, no baseline is written from it, and the library and `list` mark
  it and say which file. For a `.db3` folder the error has the `ros2 bag
  reindex` command that makes the rest readable. Files copied without their
  `metadata.yaml` get a warning when a number is skipped.
- `export --json` has the export's `notes`, as the agent tool does.
- A note about a dataset version's sync names the options of
  `dataset add-version`, where they are set.

### Bridge

- Works with PlotJuggler 3.16 and later through Streaming > PlotJuggler
  Bridge. Lists of up to 128 values are streamed.
- `--play` starts playback at once. Seek takes seconds from the bag's
  start, and play at the end starts over.
- `bridge playback` plays `.bag` and `.db3` files too, and says when a bag
  has no messages.
- `--record` keeps each topic's QoS and publish times, and starts with the
  latched messages. `--max-rate` is off unless you set it, leaves slower
  topics whole and reports what it skips.
- A client that connects late, or after a seek, gets the latched topics
  (`/tf_static`, a map). ROS 1 topics show in PlotJuggler.
- A filter names array values as the tables do (`position.0`).
- Long filters are fast: one with 990 conditions takes 6 ms a message, was
  250 ms.

### Command line

- One-line errors with what to do next. `RESURRECTOR_DEBUG=1` shows the
  traceback. Piped output is never cut to the terminal's width.
- `resurrector prune` removes bags that were moved or deleted from the
  index. `list` says how many bags there are, marks those that are gone or
  changed since their scan, says which ones a filter can't answer for, and
  takes `--tag` and `--limit`. A bag's name is found in upper or lower case.
- `scan`, `health`, `index-frames` and `watch` go on past a bag or folder
  they can't read and name it. Ctrl+C stops a scan.
- `scan` and `watch` open the index only while they write a bag, so they
  run beside the dashboard. A command that finds the index busy waits up to
  2 s for it.
- A full disk, a damaged index and one made by a newer DuckDB are each
  named, with what to do, in the CLI, `search()`, `doctor` and the
  dashboard. A `--db` that doesn't exist is an error where one is needed,
  and a file that is something else is refused. An index you may read but
  not write can still be listed and searched.
- An output file that can't be written is refused before the work starts. An
  option that does nothing in a run is named, and an empty path (a variable
  that isn't set) is an error, not the current folder. Topics joined with
  commas get a hint to give each on its own.
- `doctor` and each feature say when an extra is installed but doesn't load,
  and why.
- `watch` indexes the bags already in the folder, waits until a bag stops
  changing, and tries again once a failed one changes.
- `health` and `qc` print one line per topic and check, worst first, and
  take `--ignore-topic`. Over many bags they say which one they are at.
  `qc` reports true overlaps and gaps when one bag lies inside another.
  Issues in `health --json` have `start_sec` and `end_sec`, errors first.
- `report`, like Explain in the dashboard, says when a topic starts, stops or
  goes silent, and when a gap happened.
- Paths and commands to copy print on one line.
- Topic groups match whole words, in small letters or capitals: `/hand` and
  `/HANDS` are Control, `/handheld_cam` and `/HANDHELD_CAM` are Other. Thanks
  to muhammadrauf786 for the report and the fix (#64).
- `info` and `quicklook` take `--decoders`. `diff` lists the topics that
  changed. `demo -o` takes a folder too.
- `demo -o`, `bridge --record` and MCAP trims ask for a name that ends in
  `.mcap`, so what they write opens again.
- `RESURRECTOR_HOME` moves everything Resurrector stores.

### Python

- `~` works in every path. A slice is a full `BagFrame` with its own
  counts, health report and exports.
- `topic in bf`, `for topic in bf` and `len(bf)`.
- The low-pass and integral transforms go on after a missing value.
- `iter_synchronize(late_columns="add")` adds a field that starts late to
  the later chunks. The default leaves it out with a warning.
- `sync(boundary=...)` works on both engines. Columns of topics whose names
  look alike get `_2`, `_3`.
- `report.issues_by_check()` groups health issues, and new `HealthConfig`
  settings tune the gap and rate checks.
- `HealthConfig.ignore_topics` leaves topics out of the score.
- `scan_path()` and `scan()` take `on_error=` and go on past a file they
  can't read.
- A reversed time range, an unknown sync option or a negative tolerance is
  a `ValueError`. `ExplainResult.note` says why there's no AI summary.
- `topics=` takes any collection of names: a list, a set, a NumPy array or
  a Polars column. An empty one is a `ValueError`; leave it out for every topic.
- NaN or a negative number where a limit goes, a count (`chunk_size`,
  `max_points`, `every_n`, `top_k`, `limit`) that isn't a whole number, a
  parameter an operation doesn't take and a seek outside the bag are a
  `ValueError` too.
  `time_slice(-5)` says that it's the whole bag: times count from its start.
- `downsample_dataframe` takes `max_points` 1 and 2 for a frame with numbers
  too, and spreads the rows of one without over the whole frame.
- The overlay of several bags keeps a field called `bag_label` or
  `relative_t_sec`, as `@bag_label` and `@relative_t_sec`.
- `resurrector.core.sync.SYNC_METHODS` lists the sync methods. The dataset
  errors live in `resurrector.core.exceptions` and still import from
  `core.dataset`.

### Install and setup

- Install hints for optional extras (doctor, dashboard banners, error
  messages, agent tools) give the command for how Resurrector was
  installed: the venv's own pip, `uv pip`, `uv add`, a `uv tool install`
  that keeps the tool's current extras, `pipx runpip`, uvx / `pipx run` /
  `uv run --with`, `pixi add`, or a Python-package install for the
  desktop app.
- Commands the dashboard hands you to copy name this install by full path
  and keep the dashboard's index, so they run when `resurrector` isn't on
  PATH.
- The macOS app and the .deb start in about a second. The .deb runs on
  Ubuntu 22.04 and Debian 12 or later and installs the command at
  `/usr/bin/resurrector`. If you installed an earlier .deb with `sudo -E`,
  run `sudo chown -R "$USER" ~/.resurrector` once.
- The macOS app needs macOS 14 or later.
- `resurrector doctor` passes on a fresh install, fails on a damaged
  index, and suggests removing a second copy that shadows this one on PATH.
- `resurrector demo` bags embed whole message definitions and QoS
  profiles, so `mcap-ros2-support` and rosbags read them too.

### Dashboard API

- `GET /api/bags` returns every match, with `X-Total-Count`; `limit` and
  `offset` page through them. Bags have `label`, `missing`, `changed`,
  `fingerprint` and `scored_by`, and `DELETE /api/bags/{id}` takes one out of
  the index.
- `POST /api/jobs/scan` scans in the background, with progress, cancel and
  the number of `unchanged` bags. An index that can't be used is a 503.
- Exports and trims answer 409 with `kind: output_in_use` when they would
  replace another file; `overwrite` goes ahead. They return
  `skipped_topics`, `fields_left_out`, `replaced`, `beside` and `notes`.
- Health issues have `start_sec` and `end_sec` from the bag's start.
- `/api/system/paths` adds `cli_command` and `cli_shell`; capabilities add
  `install_note` and `restart_applies`; export presets add `install_fixes`.
- `GET /api/bags/{id}/value` is the message a topic recorded nearest to a
  time.
- Answers name the index they came from in `X-Index-Id`. A request that
  sends the ID of an earlier one gets a 409 with `kind: index_rebuilt`.
- Bad input is a 400, 404 or 422 that names the value. So is a parameter,
  a body field or a bridge command field that doesn't exist, with the name
  it's closest to. A body field that is null counts as not given.
- The scene routes take `t_sec`, seconds from the bag's start, and
  `/scene/markers` takes `max_points`. Clouds and markers come with their
  own `t_sec` and the `transforms` of that time. Exports take `sync_method`, and
  `/api/bridge/start` takes `topics` and `loop`.

### Test counts

- Python 3.14 on macOS ran 11,737 passing tests with 179 skips. Python 3.12
  with the LeRobot, RLDS and Zarr extras covered 148 of those skips and the
  71 memory checks.
- The dashboard passed 551 unit tests and 254 browser tests. One browser
  screenshot check was skipped.

## [0.9.0] — 2026-11-25

### What's new

Faster on real robot bags, and every message type decodes from the
definition the bag records, custom ones included. Measured on three
public ROS 2 datasets with a new benchmark harness in `bench/`.

### Benchmarks

MacBook Air M5 (24 GB), warm cache, median of 3 runs (2 for the 34 and
55.7 GB bags). Speedup over 0.8.7:

| Bag | DataFrame chunks | Health check | Parquet export |
|---|---|---|---|
| Manipulation (VLA_pick_and_place), 1.6 GB | 4.7x | 5.1x | 4.5x |
| Humanoid (Lidar-Tactile), 0.5 GB | 4.7x | 3.5x | 4.6x |
| Mobile robot (construction-rosbags), 17.5 GB | 3.2x | 4.3x | 3.0x |
| Mobile robot, 34 GB | 2.0x | 2.5x | 1.7x |
| Mobile robot, 55.7 GB | 1.8x | 2.3x | 1.7x |

Decoding every message in a bag, against other Python readers:

| Bag | Resurrector 0.9.0 | rosbags 0.11.10 | mcap-ros2-support 0.5.7 |
|---|---|---|---|
| Manipulation, 1.6 GB | 2.06 s | 3.65 s | 28.5 s |
| Humanoid, 0.5 GB | 2.84 s | 4.01 s | 36.8 s |
| Mobile robot, 17.5 GB | 3.12 s | 4.57 s | 22.8 s |
| Mobile robot, 55.7 GB | 7.87 s | 14.6 s | not run |

Peak memory stays flat as bags grow: 239, 255 and 264 MB streaming every
topic of the 17.5, 34 and 55.7 GB bags. Reproduce with
`bench/download_datasets.sh` and `bench/run.py`.

### Improved

- **Decoders for any message type.** Resurrector builds a decoder from
  the message definition embedded in each MCAP file, so
  `geometry_msgs/PoseStamped`, `nav_msgs/Odometry` and custom types come
  out as typed columns in DataFrames, exports, `sync()` and LeRobot
  export. Decoders registered with `register_decoder()` still take
  priority.
- **Your own message definitions, when a bag lacks them.** A topic whose
  type has no usable definition in the bag (an IDL-only one, say) is
  named up front: `info` lists it, `export` and the bridge ask whether to
  load its definitions or go on with health only, and the notebook shows
  the same choice. Definitions load from a folder of `.msg` files or a
  Python decoder, with `--decoders PATH`, `RESURRECTOR_DECODERS` or
  `resurrector.load_decoders()`. In Python, reading such a topic's fields
  raises `UndecodableTopicError`.
- **More robust decoding** of `Image`, `TFMessage`, `Imu`, `JointState`,
  `Marker` and `MarkerArray`, including the marker layout ROS 2 Iron and
  later record. Checked field for field against mcap-ros2-support on
  505,489 messages from the benchmark bags.
- **Faster reading.** MCAP files are read through their chunk and
  message indexes, and upcoming chunks are read ahead (in parallel for a
  bag bigger than RAM) on macOS and Linux. Health checks and density
  read only message headers.
- **ROS 2 recording folders open directly.** A folder `ros2 bag record`
  writes with MCAP storage (the default since Iron) can be passed to
  `scan`, `info`, `health`, `export`, the bridge and `BagFrame`; a
  recording split into several files is one bag per file.
- **`bench/`**: the benchmark harness, a pinned dataset download script
  and a before/after table generator.

The demo sample bags are regenerated the first time they're used after
upgrading.

### Fixed

- A query or bridge filter that isn't an expression (`import os`) is
  rejected as "not a valid expression"; the dashboard answered it with a
  500.
- The notebook's Export button keeps its color on hover.

### Test counts

- Backend: **1958 passed** (was 1799) with zarr and tensorflow
  installed and `tests/test_vision.py` excluded, plus a memory-regression
  tier of 21 (unchanged)
- Frontend unit: **109 passed** (was 101)
- E2E: **59 behavioural** (was 56) plus 7 visual

---

## [0.8.7] — 2026-10-11

### What's new

A multi-bag dataset version keeps every bag, a random split honors the
export format, and exports and CLI commands name what they couldn't read
instead of reporting success or ending in a traceback.

### Fixed

- A dataset version with two or more bags exported only the last one:
  every bag wrote the same file names into the version folder, so a
  two-bag version kept 400 of 600 IMU rows with no warning. Each bag now
  exports into its own folder (`000_<file name>/`, `001_<file name>/`,
  ...), named in the dataset README and manifest. Single-bag versions
  keep the flat layout, and LeRobot versions still write one dataset with
  an episode per bag. Re-exporting over a 0.8.6 export leaves its flat
  files in place but out of the manifest, with a warning naming them.
- `resurrector export -t /nope` printed "Exported to ..." and exited 0
  with nothing written. An unknown topic now fails the export before
  anything is written (exit 1), and the message lists the bag's topics.
  This covers `--sync`, splits, LeRobot (including `--action-topic`) and
  dataset versions, where every bag is checked before the first one is
  written.
- A topic with no messages got a 0-byte CSV and empty HDF5, Zarr and
  `.npz` files, and no Parquet file, all with exit 0. It now gets no
  file in any format and a warning; an export whose topics are all empty
  (with `--sync`: whose synced table has no rows) fails with exit 1. A
  time split whose window holds no messages is skipped with a warning,
  LeRobot included, and so is a dataset bag with no messages.
- `--split-strategy random` ignored `-f`, `--sync` and `--downsample`
  and always wrote unsynced Parquet, and it loaded each whole topic into
  memory. It now streams one pass per split (memory bounded by the chunk
  size, the bag read once per split), writes the requested format, and
  assigns synced or downsampled rows. Every row lands in exactly one
  split, the same way each run. A random split refuses LeRobot, whose
  episodes are contiguous.
- A failed dataset export left an empty `<output>/<dataset>` folder.
  Dataset and bag exports now remove the empty folders they created when
  they fail; a folder that existed before is kept (an empty one that a
  failed LeRobot export removed is put back).
- LeRobot export filled the rest of an episode with copies of the last
  good frame when a camera topic switched to an encoding it can't read
  (rgb8 frames, then mono16). That now fails with the frame's timestamp
  and encoding, and removes the partial dataset. A damaged frame (cut
  off, or a JPEG that doesn't decode) still takes the frame before it,
  and the export logs how many did.
- `resurrector export`, `info`, `health`, `quicklook`, `export-frames`,
  `diff` and `report` ended in a traceback for a missing path, a file
  that isn't an MCAP, or one cut off mid-write. Each now prints one line
  to stderr saying which, and exits 1. `health` on a directory reports
  the readable bags and exits 1 if any weren't.
- A preset whose topic filter matches nothing (`camera-only` on a bag
  without cameras) exported nothing and reported success; it now says
  the bag has no such topics.

### Changed

- `BagFrame.export` and `Exporter.export` raise `TopicNotFoundError` for
  a topic that isn't in the bag, instead of logging and skipping it, and
  `EmptyExportError` when every topic is empty. Both are in
  `resurrector.core.exceptions`; `TopicNotFoundError` is also a
  `KeyError` and a `ValueError`, and `EmptyExportError` a `ValueError`.
  The dashboard answers both with 400.
- A synced export with no rows raises `EmptyExportError` instead of
  writing an empty `synced.<ext>`, the same rule as unsynced exports.
- Dataset-version export in the dashboard answers a `ValueError` about
  the bags (a LeRobot frame error, for one) with 400; it answered 404, as
  if the version were missing.
- An unknown export format is reported before anything else is checked.
- The random split's per-topic seeds changed (each stream draws from
  seed 42 and its own name), so the same bag splits differently than in
  0.8.6; the manifest still records `seed: 42`.
- The dataset README's Parquet snippet loads one file instead of
  globbing `*.parquet` (which failed for topics with different columns).

### Test counts

- Backend: **1799 passed** (was 1715) with zarr and tensorflow installed
  and `tests/test_vision.py` excluded, plus a memory-regression tier of 21
  (was 20)
- Frontend unit: **101 passed** (unchanged)
- E2E: **56 behavioural** plus 7 visual (unchanged)

## [0.8.6] — 2026-10-09

### What's new

Zarr export works on real bags, exports keep every column lined up with its
timestamps when a topic's fields change partway through, a failed export
says which columns failed and why, and a plain `pip install` shows camera
frames in the dashboard.

### Fixed

**Exports**

- Zarr export writes string columns (`header.frame_id`, `format`,
  `encoding`) as variable-length UTF-8, on zarr 2 and zarr 3. Before,
  `-f zarr` failed on every stamped topic and the `multimodal` preset
  always failed.
- Rows stay aligned when a topic's fields change between chunks (a
  JointState driver that starts or stops publishing velocity). HDF5 and
  `.npz` wrote such a column shorter than the rest, so its values sat
  against the wrong timestamps; CSV wrote them under the wrong header; and
  Parquet failed with a raw pyarrow schema error. HDF5, Zarr and `.npz` now
  fill the missing rows (NaN, or `""` for text). CSV and Parquet keep the
  first chunk's columns; a column that first appears later is left out and
  the export fails, naming it (see below).
- `iter_chunks()`, which every export and `to_polars()` read through, no
  longer drops a field first seen after row 100 of a chunk, or truncates a
  field that is an integer in the first 100 rows and a float later (2.5
  became 2). `materialize_ipc_cache()` no longer fails with "Tried to write
  record batch with different schema" on such topics, and a random
  train/val split no longer fails with `ShapeError`.
- A missing string is written as `""` in HDF5, Zarr and `.npz`; HDF5 wrote
  the text `"None"`. `.npz` string columns load with `np.load`'s default
  `allow_pickle=False`.
- A float column whose first chunk is all null stays float64 in HDF5 and
  Zarr (it became float32, so 16777217.0 read back as 16777216.0).
- A column that fails in HDF5 or Zarr is removed from the file instead of
  being left shorter than the others.
- A Parquet column whose type changes in a later chunk is cast only when
  every value survives the cast; otherwise it is reported and is null from
  that row on, instead of failing the export with a pyarrow error.
- HDF5 export memory no longer grows with row count. HDF5 2.0 (bundled with
  h5py 3.16) caches up to 8 MiB of written chunks per column, so a 1M-row,
  31-column export peaked near 290 MB and a synced export grew from about
  110 MB at 100k rows to 175 MB at 300k. The writer now uses a 64 KiB cache
  per column with 1024-row chunks: about 35 MB at 1M rows, and the synced
  export stays near 90 MB from 100k to 300k rows. File layout, size and
  speed are unchanged.
- RLDS keeps one feature type per column, taken from its dtype, and never
  writes the text `"None"`: a missing float is NaN, a missing string is
  `b""`, and a missing integer or boolean leaves the feature out of that
  step. A column first seen after the first chunk (or null until then) is
  absent from the earlier steps, so read it with `VarLenFeature` or a
  default value.
- LeRobot export no longer fails with `ColumnNotFoundError` when a topic
  stops publishing a field, and keeps a field that starts in a later chunk
  (it was dropped). Frames before a field's first value hold that value,
  frames after its last value hold the last one, and both are logged.
- LeRobot export refuses camera frames it would store wrong, with a clear
  error before it writes anything (an error on a later bag removes the
  partial dataset): 16-bit, 32-bit and float frames (a cast
  to 8 bits wrapped 16-bit depth values, 300 becoming 44), and frame sizes
  LeRobot mishandles (1 or 3 pixels high, or under the video encoder's
  minimum of 25 pixels wide and 4 high, which ended in a
  `FileNotFoundError` traceback, a transposed image or a hung encoder).
  Gray+alpha frames now export as gray, 1-bit frames as black and white,
  and bags whose fields are first seen in a different order can share one
  dataset.
- A failed export lists every column that couldn't be written with its
  reason, says whether each is still in the file, and names a format that
  would keep it (Parquet for list, struct and binary columns in
  HDF5/Zarr/NumPy; HDF5 or Zarr for a column that first appears after the
  first chunk of a CSV or Parquet export). Before, the CLI ended in a
  traceback and the dashboard showed "Export failed: Internal Server
  Error". `resurrector export` and `resurrector dataset export` print it to
  stderr and exit 1; dataset export also says how to get the other format
  (a new version with `-f`). `resurrector dataset export` also reports an
  unknown dataset or version, a LeRobot frame error or an existing LeRobot
  target in one line, where it ended in a traceback.

**Dashboard and install**

- Pillow is a base dependency. On a plain `pip install
  rosbag-resurrector`, every camera frame and Library thumbnail returned
  HTTP 500 and `BagFrame` couldn't decode CompressedImage topics.
- `resurrector demo` on an install without Pillow wrote 1x1 placeholder
  frames on its CompressedImage topic (`/camera/compressed`); it now always
  writes real frames, never leaves a half-written bag at the output path,
  and regenerates a 1x1 sample left by 0.8.5 on its own. The examples do
  the same for their sample bag. `resurrector demo -o` on an existing file
  it didn't write leaves the file alone and exits 1, where it suggested
  `--force` (which would replace it with synthetic data) and then ran the
  walkthrough on it.
- Bag export and trim return 422 with the failed columns instead of a bare
  500, and dataset-version export returns the same 422 instead of a 500.
  The export dialogs, the trim popover and
  both Datasets pages keep the explanation on screen, one column per line,
  and screen readers announce it once. A Datasets-page error stays visible
  when you select another dataset and goes away when that version or its
  dataset is deleted.
- Dataset-version export answers an unknown dataset or version with 404
  (was 500), a LeRobot frame error with 400, and an existing LeRobot target
  with 409. Dataset-version export (Zarr, tensorflow, LeRobot) and trim
  (Zarr, and OpenCV for MP4) answer a missing extra with a 503 whose
  message names the install command, as bag export already did, so the
  page shows that instead of "Internal Server Error".
- `resurrector doctor` checks Pillow under "Core install".

### Changed

- `ExportError` (in `resurrector.core.export`) is a `ResurrectorError`,
  and its message changed: it used to be "Failed to serialize N column(s)
  to PATH: col1, col2". Its `failures` and `output` attributes are
  unchanged. `ExportColumnFailure` gains `kind` and `array_storable`
  fields (with defaults), and `ExportError` gains `suggested_formats` and
  `suggests_parquet`.
- List, struct, fixed-size array, binary and decimal columns now fail in
  HDF5, Zarr and `.npz` with a message pointing to Parquet. Before, `.npz`
  pickled list columns (unloadable without `allow_pickle=True`) and wrote
  struct columns as unlabeled 2-D arrays, Zarr crashed on struct columns,
  and HDF5 wrote decimals as text. The built-in message decoders don't
  produce these columns.
- `.npz` text columns are fixed-width unicode, as wide as the column's
  longest string; a warning names any column over 256 MB.
- New `LeRobotFrameShapeError` and `LeRobotFrameFormatError` in
  `resurrector.core.exceptions`, both a `ResurrectorError` and a
  `ValueError` (also importable from `resurrector.core.lerobot_export`).
- `[vision-lite]` now only adds OpenCV, for MP4 video export.
- `resurrector export` prints all of its errors to stderr; it printed
  unknown-preset, `--split`, missing-extra and other export errors to
  stdout. Exit codes are unchanged.

### Test infrastructure

- CI's `Extras (all-exports)` job reruns the Zarr string and alignment
  tests under zarr 2; the memory-regression job installs zarr and runs the
  HDF5 memory test, and fails if any of them skip. A fast test on every PR
  checks the HDF5 chunk cache.
- `wheel-smoke` runs the smoke tests from outside the checkout, so they
  test the installed wheel.
- A test checks that `resurrector.__version__` matches the version in
  `pyproject.toml`.

### Test counts

- Backend: **1715 passed** (was 1305) with zarr and tensorflow installed
  and `tests/test_vision.py` excluded, plus a memory-regression tier of 20
  (was 16)
- Frontend unit: **101 passed** (was 80)
- E2E: **56 behavioural** (was 47) plus 7 visual

## [0.8.5] — 2026-10-07

### What's new

The follow-ups from the v0.8.4 release audit. Synced exports now stream
instead of building the whole synced table in memory, `[all-exports]`
actually enables RLDS, a dashboard-launched bridge no longer freezes, and
multi-bag playback keeps its start offsets straight across pause, resume,
speed changes and seek.

### Fixed

**Exports**
- **Synced exports stream.** `--sync` and the `rlds` / `training-tabular` /
  `multimodal` presets used to build the whole synced table with
  `bf.sync()` and write it as one chunk; they now write a chunk at a time.
  Memory now tracks the chunk size instead of the bag: through the
  streaming engine at the default 50K-row chunk, peak RSS went from about
  550 MB to 470 MB on a 100K-row synced export and from about 1.4 GB to
  520 MB at 300K rows (about 95 MB at 100K rows with 5K-row chunks). A
  memory-regression test covers Parquet, HDF5 and Zarr. Topics under 1 M
  messages still go through the eager engine, which loads them first.
- Synced + downsampled exports pick exactly the rows
  `downsample_temporal(bf.sync(...))` would; the grid carries across chunks.
- RLDS `is_last` now lands on the last step actually written. It was keyed
  to the topic's message count, so downsampled and time-sliced exports never
  marked a last step.
- HDF5, Zarr and NumPy column dtypes no longer depend on which chunk holds
  the first missing value. An integer null after the first chunk was stored
  as 0 (HDF5, Zarr); a Boolean null after the first chunk failed the export
  or produced a pickled `.npz` array `np.load` refuses; synced Booleans with
  unmatched rows came out as strings (HDF5) or were dropped (Zarr).
- **RLDS works after `pip install 'rosbag-resurrector[all-exports]'`.** The
  extra installed zarr and tensorflow-datasets but not tensorflow, while the
  capability, the dashboard preset and `doctor` all reported RLDS available.
- Zarr, RLDS and LeRobot exports check their dependency before writing
  anything: a missing extra raises `ImportError` naming it, and no output
  directory is created — for `bf.export`, split exports and dataset-version
  exports.

**Dashboard**
- Export dialogs no longer say "Exported to undefined"; the success message
  names the directory written.
- For LeRobot, the dialogs disable the ignored "Synchronize topics" checkbox
  (with a note), label the rate field as the frame rate in fps, and block
  rates that round below 1 fps (0 used to become 30 fps silently, and
  fractional rates under 0.5 failed the export).
- Presets are gated per format (`rlds` needs tensorflow, `multimodal` needs
  zarr), and `/api/export-presets` returns `unavailable_reason`. Where the
  extra can't install tensorflow (Python 3.14, Intel macOS on 3.13, Windows
  ARM64) the dialogs explain why instead of offering a pip command that
  can't help.

**Bridge**
- A bridge started from the dashboard no longer freezes after about 9
  minutes: its output went to a pipe nobody read, and once uvicorn's access
  log filled it the bridge's event loop blocked. stdout is now discarded and
  stderr goes to `~/.resurrector/logs/bridge-<port>.log`
  (`RESURRECTOR_BRIDGE_LOG_DIR` overrides; falls back to the temp dir).
- Startup crashes report the exit code, the exception line and the log
  path; the "Live mode requires rclpy" error goes to stderr so it's shown.
- Stop no longer blocks every other dashboard request for up to 5 s, and a
  bridge that served a WebSocket client now exits on SIGTERM instead of
  waiting out the grace period and being killed.

- **The bridge works on a plain `pip install`.** `httpx` and `websockets`
  were only in the `[dev]` extra, so on a base install the dashboard's
  Bridge Play/Pause/Seek returned 500 and the bridge's `/ws` returned 404
  (no WebSocket library for uvicorn). Both are now base dependencies, and
  the wheel-smoke CI job checks they ship.
- **The DMG/DEB app can start the dashboard and its bridge.** PyInstaller
  never bundled `resurrector.dashboard` (uvicorn imports it by name), so
  `resurrector dashboard` exited with "Could not import module"; the builds
  now collect every `resurrector` module. The dashboard also launched the
  bridge as `<binary> -m resurrector.cli.main`, which the frozen CLI rejected
  ("No such option: -m"), so the Bridge page's Start returned 500.

**Multi-bag playback**
- Each bag's start offset is served once per session: resume no longer
  re-applies offsets (a started bag fell another `offset_sec` behind on
  every pause/resume), `pause()` holds bags still inside their offset, and
  `set_speed()` rescales a running offset wait. Offset waits use the
  engines' clamped speed, and count from a fixed deadline so an event-loop
  stall can't push a start back.
- `seek()` now ends the session: every bag stops at the target and the next
  `play()` applies full offsets from there.
- `offset_sec` is documented as bag time (it starts after
  `offset_sec / speed` wall seconds), which is what the code always did.

**LeRobot and publishing**
- `resurrector publish` reads `dataset_config.json` in the shape `dataset
  export` writes it, so cards show the real format, bags, topics and
  description, and QC runs on the source bags instead of always being
  skipped. Card topics reflect per-bag filters; files are read and written
  as UTF-8 (Windows descriptions outside cp1252 used to crash publishing).
- Published LeRobot datasets load with `LeRobotDataset(repo_id)`: the card
  gives that snippet, and publishing tags the Hub repo with the codebase
  version LeRobot requires. A bare `export --preset lerobot` directory's card
  lists episodes, frames, fps and features from `meta/info.json`.
- Dataset READMEs for LeRobot list frame rate, episodes and the causal grid
  instead of sync settings LeRobot never applies; quick-start snippets use
  the absolute export path.
- LeRobot exports no longer leave empty `images/` directories behind.

**Packaging and examples**
- No more warning about typer's removed `all` extra; the license is a PEP 639
  SPDX expression (`License-Expression: MIT`); the `.deb` says MIT instead of
  "Proprietary"; README links work on the PyPI page.
- `examples/26_bag_qc_fleet.py` no longer calls a hard-coded dev path, 04
  degrades cleanly without Pillow, and 23 works without a repo checkout (its
  scene-bag generator moved to `resurrector.demo.scene_bag`). Every example
  exits 0 on a fresh install with no extras (15 runs the dashboard until
  Ctrl+C), and 15 no longer freezes its dashboard after ~1,000 requests by
  piping its output into a pipe nobody reads.
- `resurrector doctor` reports LeRobot (with its Python floor) and RLDS's
  tensorflow from the same platform table the install markers use.

### Changed

- **`[all-exports]` installs tensorflow where it ships stable wheels**
  (Python 3.10-3.13 on Linux x86_64/aarch64, Apple-silicon macOS and Windows
  x64; tensorflow 2.16 on Intel macOS with Python 3.10-3.12, which needs
  numpy < 2) and no longer installs tensorflow-datasets. Elsewhere it
  installs Zarr only, and `doctor`, the export error and the capability
  description say why. The `all_exports` capability now needs zarr and
  tensorflow, checked without importing either.
- **HDF5, Zarr and NumPy exports write integer and Boolean columns as
  float64** (NaN for missing, Booleans as 1.0 / 0.0), synced or not; floats
  keep their width, `timestamp_ns` stays int64, and integers beyond ±2^53 are
  rounded with a warning. These formats have no missing value for integers
  or Booleans. Parquet and CSV are unchanged.
- **The streaming sync engine's output now matches the eager engine's
  dtypes and column order** (`engine="streaming"`, or `"auto"` with a topic
  over 1 M messages): non-anchor integers become Float64 with NaN where
  unmatched, anchor columns keep their source dtype, columns come in topic
  order, and a topic with no match still gets its columns. Dtypes are fixed
  from each topic's first chunk; a later chunk the output can't hold raises
  the new `SyncSchemaDriftError` naming the topic, column and both dtypes.
  The eager engine's unsigned-integer columns now follow the same Float64
  rule. Remaining differences are listed in the `sync.py` module docstring.
- New: `resurrector.core.sync.iter_synchronize()` (the chunked form of
  `bf.sync()`), `resurrector.core.transforms.iter_downsample_temporal()`,
  and `SyncSchemaDriftError`.
- Proxied bridge calls return 504 when the bridge doesn't respond and 502
  when the connection drops, instead of an opaque 500.
- Dependencies: `typer>=0.16.0` (the first release whose `--help` works with
  click 8.2+), plus `httpx` and `websockets` (see Fixed); building from
  source needs `setuptools>=77.0.3`. Python 3.14 is now listed as supported.
- Platform limits: `[lerobot]` can't install on Intel macOS or Windows
  ARM64 (torch publishes no wheels there), and a base install on Windows
  ARM64 needs to build pyarrow from source.

### Test counts

- Backend: **1292 passed** (was 841), plus a memory-regression tier of 16
  (was 12). The `Extras (all-exports)` CI job now runs the RLDS tests
  against real tensorflow and fails if they skip; `Extras (lerobot)` does the
  same for LeRobot.
- Frontend unit: **80 passed** (was 48)
- E2E: **47 behavioural** (was 39) plus 7 visual

## [0.8.4] — 2026-10-04

### What's new

**LeRobot export now loads in LeRobot.** It writes through LeRobot's own v3
writer — camera topics as video, a causal fixed-fps frame grid, one episode
per bag — behind a new `[lerobot]` extra (Python 3.12+). The bridge also no
longer freezes the server when playback falls behind.

### Fixed

- **LeRobot export now produces datasets LeRobot can actually load.** The
  previous writer hand-rolled a LeRobot v2.0 layout that current LeRobot
  (codebase v3.0) refuses to load (its version check rejects v2.0
  datasets). It also omitted
  the required `episode_index` / `index` / `task_index` / `timestamp`
  columns, declared string fields as `float32`, wrote a fractional `fps`,
  and dropped camera pixels entirely. Export now goes through LeRobot's own
  `LeRobotDataset.create() -> add_frame() -> save_episode()` writer, so the
  on-disk format is whatever the installed LeRobot considers valid. New
  module [resurrector/core/lerobot_export.py](resurrector/core/lerobot_export.py).
- **Bridge playback no longer freezes the server when it falls behind.**
  When decode couldn't keep up with the playback speed (e.g. a dense bag at
  20x), the playback loop never yielded to the event loop: parsing is
  synchronous and an already-set pause event doesn't suspend. The whole
  bridge froze until end-of-bag — Pause clicks were silently ignored,
  WebSocket sends stalled, and other bags in a multi-bag playback couldn't
  start on time. It now yields about every 5 ms when behind (measured
  under 0.5% throughput cost; yielding on every message cost from +2% to
  over +100%, depending on per-message work).
- **`--loop` with a topic filter that matches nothing** (a typo'd
  `--topic`, a declared-but-empty topic like the demo bag's `/tf`, or a
  multi-bag topic missing from one bag) spun forever re-opening the bag
  without yielding — server unresponsive, Ctrl+C ignored, only `kill -9`
  worked. It now stops with a warning.
- **Play after a pause that landed on the final message** reported
  "playing" but never emitted anything (the pause event stayed cleared).
  A fresh `play()` now re-arms it.
- **Changing speed mid-play** no longer bursts (speed-up replayed the whole
  elapsed span at once) or stalls (slow-down slept for seconds before the
  next message): `set_speed()` re-anchors pacing at the current position,
  as resume already did.
- De-flaked `test_playback_play_pause` (failed on a loaded CI runner with
  `'stopped' == 'playing'`); the root cause was the starvation above. The
  test also plays at 1x now for timing slack.
- **`resurrector export --list-presets` no longer requires a bag path**
  (its own help text told you to run it without one). Preset names no
  longer get truncated in narrow terminals.
- **CLI error messages keep `[bracketed]` text.** Rich treated it as markup
  and dropped it, so install hints such as `pip install
  'rosbag-resurrector[publish]'` printed without the extra name.
- **RLDS's missing-tensorflow hint** told you to install `[all-exports]`,
  which doesn't include tensorflow; it now says `pip install tensorflow`.
- **`resurrector doctor`** now reports LeRobot export (including the
  Python 3.12+ floor, where the `[lerobot]` extra installs nothing) and
  RLDS's tensorflow requirement.

### Changed

- **LeRobot export semantics.** Topics are resampled onto an exact `1/fps`
  grid (integer fps, default 30) with a causal as-of join: each frame holds
  the latest sample at or before its time. The grid spans only the window
  where every selected topic has data, so nothing is extrapolated. Numeric
  fields become `observation.state`, image topics become
  `observation.images.<topic>` (MP4), and the new `--action-topic` routes a
  topic into `action`. New `--task` flag labels the episode. A multi-bag
  `dataset export` now writes one dataset with one episode per bag (it used
  to write each bag on top of the previous one).
- **New `[lerobot]` extra** (`pip install 'rosbag-resurrector[lerobot]'`,
  Python 3.12+ because LeRobot requires it). The `lerobot` preset now gates
  on it instead of `[all-exports]`, and the export dialogs show the right
  install command per missing extra. The capability is reported by
  `GET /api/system/capabilities`; the export endpoint returns a structured
  503 when it's missing and 409 when the target directory isn't empty.
- **LeRobot export is pip-only.** The DMG/DEB builds don't bundle torch, so
  they report LeRobot as unavailable; install from PyPI to use it.
- LeRobot export works from plain scripts on macOS and Windows: camera
  videos are encoded in parallel only under the `fork` start method, since
  `spawn` workers re-run an unguarded `__main__`.

### Test infrastructure

- **`extras-test (lerobot)` CI job** installs real LeRobot (CPU torch) and
  round-trips exports through `LeRobotDataset`: loads, integer fps, uniform
  timestamps, frame values match the source bag, camera pixels survive,
  action split, multi-bag episodes. A guard step fails the job if those
  tests skip, so they can't silently stop running. The value test was
  verified to fail against a non-causal (forward) resampler.
- New e2e spec: the export dialog names `[lerobot]` (not `[all-exports]`)
  for an unavailable LeRobot preset and disables it.
- Regression tests check what the CLI actually prints (install hints, the
  preset list), and run an unguarded user script under `spawn` against a
  two-camera bag.

### Test counts

- Backend: **841 passed** (was 822): new LeRobot exporter, CLI-output and
  doctor tests, 4 playback regression tests, minus the tests of the old
  v2.0 layout. 7 LeRobot round-trip tests skip without the extra and run in the
  new `Extras (lerobot)` CI job. Memory-regression tier: 12 (was 11).
- Frontend unit: **48 passed** (unchanged)
- E2E: **39 behavioural** (was 38) plus 7 visual

## [0.8.3] — 2026-07-26

### What's new

The search cell now warns about missing prerequisites **before** you try to
search, not after.

### Added

- **Search-cell pre-checks.** Adding a semantic-search cell immediately
  checks two prerequisites and shows an in-cell banner with the exact fix:
  the `[vision]` extra missing → the pip install command (with a copy
  button); vision installed but the bag's frames not yet indexed → the
  `resurrector index-frames <your-bag>` command with the bag's actual
  filename. Both states disable the input until resolved — no more typing a
  query just to learn the extra isn't installed.

### Test counts

- Backend: **822 passed** (unchanged)
- Frontend unit: **48 passed** (unchanged)
- E2E: **38 behavioural** (env-aware: CI exercises the no-vision banner,
  dev boxes the index-frames banner) plus 5 visual

## [0.8.2] — 2026-07-26

### What's new

The notebook grows a free-form **query cell** and **inline guides on every
cell** — write your own Polars expressions against any topic, and discover
each cell's parameters without leaving the feed.

### Added

- **Query cell** — free-form exploration: pick a topic, write any Polars
  expression, run it (⌘⏎ or the Run button), get a chart plus a
  head-of-the-data table. The topic's numeric columns render as clickable
  chips that insert `pl.col("…")` at the cursor. Powered by the existing
  server-side sandboxed evaluator — imports, dunders, and IO are rejected
  server-side with the error surfaced in-cell. The command bar now offers
  **"Run as a free Polars expression"** for any input the catalog doesn't
  recognize, so typing an expression lands in a query cell that runs it.
- **Cell guides** — every cell header has a `?` toggle expanding an inline
  guide: what the cell does, its interactions, and every parameter (all 10
  cell types). Content is verified against the implementations — sampling
  sizes, tolerances, caps, and honest limitations included.

### Test counts

- Backend: **822 passed** (unchanged)
- Frontend unit: **48 passed** (unchanged)
- E2E: **38 behavioural** (was 35; + query run + palette fallback + guide
  toggle) plus 5 visual (notebook-shell baseline refreshed for the Query chip)

## [0.8.1] — 2026-07-26

### What's new

A small notebook-UX patch found while recording the v0.8 demo videos.

### Fixed

- **Adding a cell scrolls it into view.** Adding a cell from a suggestion chip
  or the command palette while scrolled up appended it below the fold with no
  scroll — the click looked like a no-op. The feed now smooth-scrolls to a cell
  appended to the active notebook; switching notebooks or deleting cells does
  not scroll.

### Test counts

- Backend: **822 passed** (unchanged)
- Frontend unit: **48 passed** (unchanged)
- E2E: **35 behavioural** (was 34; + newly-added-cell-lands-in-viewport) plus 5 visual

## [0.8.0] — 2026-07-26

### What's new

**The notebook UI.** The dashboard is redesigned around an analysis-notebook
paradigm and it's now the **default surface at `/`**: pick a bag, ask questions,
and every answer is a cell in a feed — a health report, an inline chart, a
derived signal, a 3D scene, a semantic search. One warm, coherent workbench
instead of a page per feature. The previous dark UI remains fully available
at `/classic`.

### The notebook workspace

- **Every indexed bag opens as a notebook** — rail of investigations on the
  left, cell feed in the middle, a command bar docked at the bottom. The header
  shows the bag, its health score, duration, topic and message counts.
- **Command bar + palette**: type `bf["/imu/data"].plot()`-style queries with a
  topic-aware autocomplete catalog (`⌘K` focuses it, `⏎` runs the top match),
  or use the suggestion chips.
- **Folders**: organize investigations into collapsible groups from the rail's
  `+` menu — create, rename inline, move notebooks between folders.
- **Blank investigations attach a bag** two equal ways: pick from the indexed
  library, or **upload a bag file** straight from the browser (new
  `POST /api/bags/upload`, streamed to disk with bounded memory). The rail also
  grew a **Scan folder** action for bulk import.
- **Honest capability status** in the rail footer: each optional extra
  (vision, exports, publish, copilot…) shown ready / not-installed from the
  live `/api/system/capabilities` probe.

### Cells — every capability is one more cell type

- **plot** — multi-series inline SVG chart from the downsampled-series
  endpoint. Hovering drives a **linked time-cursor shared across cells** (each
  cell can detach to its own time). **Brush a region → ✦ Explain** runs the
  grounded copilot on that window, and **Export range** produces the incident
  report — the v0.7 features, now one drag away.
- **transform** — the classic Transform editor as a cell: derivative /
  integral / moving-average / low-pass / scale / abs / shift on any numeric
  column, or a sandboxed free-form Polars expression, live-previewed inline.
- **compare** — cross-bag overlay: pick 2+ bags and one topic, each bag
  renders as a series on a shared relative-time axis (ports the Compare-runs
  page). Defaults to a column whose values actually vary.
- **health** — the score ring plus an enriched report: **per-check breakdown**
  (worst-score-per-dimension) and a summary row, backed by new `checks` +
  `summary` fields on `GET /api/bags/{id}/health`.
- **stats / sync / image / scene / search** — descriptive statistics,
  time-aligned topic preview, camera-frame viewer that follows the shared
  cursor, a **live 3D point-cloud + TF scene** (react-three-fiber), and CLIP
  **semantic frame search** with "Open frame →" dropping results into the feed.

### Warm workflow pages (no more dark-UI jumps)

- **Export** moved into the notebook header: presets, format
  (Parquet/HDF5/CSV/NumPy/Zarr/LeRobot/RLDS), topic selection, sync +
  downsample — the full classic dialog, warm-themed.
- **Library, Datasets, Bridge, Help** are now notebook-native warm pages under
  `/n/*`; the Library's bag cards deep-link into a notebook via `/n/<id>`.
- The classic dark pages all moved to `/classic/*` with their internal links
  rebased; the classic NavBar links back to the notebook.

### Fixes

- Install commands for optional extras are quoted everywhere
  (`pip install 'rosbag-resurrector[vision]'`) — the unquoted form fails in
  zsh with "no matches found".
- The Compare cell never defaults to a wall-clock column (`header.stamp_sec`
  staircases) or an all-constant one (empty-looking chart).

### Test counts

- Backend: **822 passed** (was 820; + upload endpoint + health enrichment)
- Frontend unit: **48 passed** (unchanged)
- E2E: **34 behavioural** (was 11) plus 5 visual — the notebook workspace,
  folders, bag attach/upload, all cell types, export, warm pages, and the
  default-route swap are all covered

## [0.7.1] — 2026-06-26

### What's new

Two **demand-validated** features — both came from outreach replies, not the
roadmap — built by composing v0.7 primitives into the exact workflows users
asked for.

### Incident Report Generator

- **`resurrector report <bag> --start S --end E -o incident.html`** — generate a
  single **self-contained** shareable report for a time window: the grounded
  evidence table + narrative (from the copilot), health findings in the window,
  a per-topic activity chart (inline SVG, no JS), an optional camera thumbnail
  (base64-embedded), an optional `--baseline` diff section, and a probable-cause
  verdict (known / likely / unknown). HTML or Markdown (`-o incident.md`).
- The HTML inlines all CSS/SVG/images — drop it in a Slack thread, a GitHub
  issue, or an email and it renders standalone. New
  [resurrector/core/report.py](resurrector/core/report.py).
- **Dashboard:** a "Download report" button on the Explain panel produces the
  same report for the brushed window via `GET /api/bags/{id}/report`.

### Bag Contracts

- **`resurrector contract init <good-bags...> -o contract.yaml`** infers a
  versioned spec — required topics, message types, rate ranges (observed
  [min,max] widened by `--rate-tolerance`), and required TF frames — from
  known-good bags.
- **`resurrector contract check <bag> -c contract.yaml --fail-on-violation`**
  validates a candidate against the spec and exits non-zero on any violation
  (missing topic, wrong type, rate out of range, missing TF frame) — a
  declarative CI gate teams own as a file. New
  [resurrector/core/contract.py](resurrector/core/contract.py).
- Contract format is YAML when pyyaml is importable, JSON otherwise (no new
  hard dependency); detected by file extension.

### Test counts

- Backend: **820 passed** (was 796; +24 across `test_report.py` + `test_contract.py`)
- Frontend unit: **48 passed** (unchanged)
- E2E: **11 behavioural** (was 10; +1 incident-report endpoint) plus 5 visual

## [0.7.0] — 2026-06-11

### What's new

Six "10x-candidate" features ship together: **anomaly surfacing**, **bag diff**,
**HuggingFace dataset publishing**, **CI regression gating**, an **async job
system**, and the **"Ask your bag"** grounded copilot. The throughline from the
v0.7 plan: features A (publish) and B (explain) were chosen *because their
output is a distribution channel* — a published HF dataset page and a grounded
"explain this window" answer are artifacts that travel, not just capabilities.
Each ships at its narrowest tested wedge via the Python API, CLI, or REST;
Feature B also ships its dashboard "Explain" button. New optional extras
`[publish]` and `[copilot]` keep the heavy deps (huggingface_hub, anthropic)
off the base install.

### Features

- **Automated anomaly surfacing (Feature C).** `resurrector qc --anomalies`
  ranks a fleet "most suspicious first" using relative (median/MAD robust
  z-score) outlier detection across per-topic rate + message count and per-bag
  duration / total-messages / topic-count. `run_qc(detect_anomalies=True)`
  attaches the ranking to the report. New module
  [resurrector/core/anomaly.py](resurrector/core/anomaly.py).
- **Bag diff (Feature F).** `resurrector diff a.mcap b.mcap` gains `--json`
  (structured machine-readable diff) and `--fail-on-change` (CI gate). New
  `diff_bags()` engine + `GET /api/diff?bag_a_id=&bag_b_id=`. Reports topics
  added/removed, message-type changes, schema drift, rate shifts (>10%), and
  count/duration deltas. New module
  [resurrector/core/bag_diff.py](resurrector/core/bag_diff.py).
- **HuggingFace dataset publish (Feature A).** `resurrector publish <dir>
  --repo-id owner/name` builds an auto dataset card (YAML frontmatter + sensor
  inventory + embedded `qc` quality grade), writes it as README.md, and
  uploads the folder. `--dry-run` previews the card offline. New
  [resurrector/core/publish.py](resurrector/core/publish.py); needs the
  `[publish]` extra (huggingface_hub).
- **CI-for-robots benchmark (Feature D).** `resurrector benchmark <bag>
  --metrics m.json --baseline b.json` extracts scalar metrics
  (duration, message_count, health_score, `rate:<topic>`, `count:<topic>`,
  `mean|min|max:<topic>:<col>` — column aggregates stream in bounded memory),
  compares to a committed baseline with per-metric direction + tolerance, and
  `--fail-on-regression` gates a build. `--update-baseline` captures a new
  baseline. New [resurrector/core/benchmark.py](resurrector/core/benchmark.py).
- **Async job system (Feature E).** In-process thread-pool job manager with a
  pollable status registry for long operations. `POST /api/jobs/scan` runs a
  directory scan in the background; `GET /api/jobs/{id}` polls progress;
  `POST /api/jobs/{id}/cancel` requests cooperative cancellation. Single-user,
  single-process by design (no broker). New
  [resurrector/core/jobs.py](resurrector/core/jobs.py).
- **Ask your bag (Feature B).** Grounded "explain this time range":
  `GET /api/bags/{id}/explain?start_sec=&end_sec=` gathers real per-topic
  activity + overlapping health findings for the window and narrates them.
  Grounded by construction — a deterministic rule-based summary is the floor
  (always available), with a richer Anthropic narrative when the `[copilot]`
  extra + `ANTHROPIC_API_KEY` are present; the model is instructed to use only
  the queried evidence, which is returned for citation display. New
  [resurrector/core/copilot.py](resurrector/core/copilot.py). **Dashboard
  UI:** an "Explain ✨" button on the Explorer header, enabled once a time
  range is brushed on the plot, opens a panel showing the grounded narrative
  plus the evidence table behind it (the citation surface). New
  [ExplainPanel.tsx](resurrector/dashboard/app/src/components/ExplainPanel.tsx).

Also: two new optional extras (`publish`, `copilot`) and two new capability
flags surfaced by `GET /api/system/capabilities`.

Test counts: **796 backend** (was 717; +79 across 6 new test files),
48 frontend unit, **10 e2e behavioural** (was 8; +2 for the Explain button)
plus 5 visual snapshots — all green.

## [0.6.2] — 2026-05-24

### What's new

Test-infrastructure release: the Playwright behavioural suite added in v0.6.1 now runs as a required gate on **every PR + push** via a new `e2e` job in [.github/workflows/ci.yml](.github/workflows/ci.yml). Two new specs (`interactions.spec.ts` + `visual.spec.ts`) extend coverage beyond the original four smoke tests; the visual snapshots stay local-only for now (macOS baselines; Linux baselines are a follow-up).

### Test infrastructure

- **New CI job: E2E (Playwright, behavioural)** — boots a hermetic dashboard on port 8967, generates the synth scene-demo bag, pre-indexes it, runs `e2e:behavioural` (smoke + interactions). Caches the Chromium download (~92 MB) keyed by `playwright-chromium-Linux-v1`. Uploads the Playwright report + traces + screenshots as artifacts on failure, 14-day retention.
- **New spec: `e2e/interactions.spec.ts`** — Library → Explorer navigation (catches SPA-fallback regressions), Scene-tab Hide button (the v0.6.1 affordance), Max points dropdown wiring, Library scan resilience.
- **New spec: `e2e/visual.spec.ts`** — 5 screenshot baselines for Help, Library, NavBar, Search install banner, Bridge live banner. macOS-Chromium only; stays out of CI until Linux baselines land.
- **Split npm scripts:** `e2e:behavioural` (CI subset), `e2e:visual` (local snapshot tests), `e2e` (everything), `e2e:update-snapshots` (refresh baselines after intentional UI changes).
- **Moved `make_scene_demo_bag.py`** from gitignored `marketing/build-notes/` into `tests/fixtures/` so it ships in the checkout that CI sees. Accepts an output-path arg so the e2e launcher can write directly into a temp dir instead of polluting `~/rosbag-demo/`.
- **`run-dashboard.sh` is now portable** — discovers `resurrector` via PATH first (CI's `pip install -e .` puts it there), with the local `/tmp/v060-build` dev venv as fallback. Uses the python adjacent to the resurrector binary so the right environment's deps resolve.

### Test counts

- Backend: **717 passed** (unchanged from v0.6.1)
- Frontend unit: **48 passed** (unchanged)
- E2E: **13 passed, 1 intentionally skipped** (was 4 in v0.6.1; +5 visual, +4 interaction)
- CI: 27 checks per PR (was 26 — `e2e` job added)

## [0.6.1] — 2026-05-19

### What's new

A bug-fix and UX-polish release built around one new system endpoint: every optional capability (`vision`, `bridge_live`, `ros1_convert`, `all_exports`) now flows through `GET /api/system/capabilities`, and the dashboard renders a uniform install banner with a copy-to-clipboard command whenever a surface needs an extra that isn't installed. Plus three real bug fixes — playback resume burst, "[object Object]" toast, opaque Search 500 — and the first end-to-end test harness so this class of regression can't slip past again.

### Bug fixes

- **Bridge `play` no longer shows `play: [object Object]`** — root cause was `request: Any` in `bridge_proxy` ([resurrector/dashboard/api.py](resurrector/dashboard/api.py)), which made FastAPI treat the parameter as a query string and return 422 with an array-shaped detail body. Hardened the TypeScript `ApiError` extraction to walk known error shapes (`detail.detail`, `detail.message`, `error`, `message`) and JSON-stringify as a last resort, so users never see `[object Object]` regardless of what the backend returns.
- **Playback engine no longer rushes through messages after resume** — `wall_start` was set once at task creation and kept ticking during pause, so resume saw the engine as "behind" and emitted every remaining message in milliseconds. Moved `wall_start` / `bag_start_ns` to instance attributes and re-zeroed on pause→play transition. Verified by a new regression test: 0.6 s pause used to advance bag time by ~0.75 s in 0.15 s of post-resume wall time; now stays in proportion.
- **Search page no longer shows opaque 500 when vision extras missing** — `/api/search/frames` now returns structured 503 (`detail.kind=vision_not_installed`) and 409 (`detail.kind=no_indexed_frames`). The page pre-flights `/api/search/index-status` on mount and renders a guided empty state listing each unindexed bag with a copy-paste `resurrector index-frames` command per bag.
- **Bridge proxy logs non-2xx responses** so future subprocess failures don't hide behind the proxy boundary.
- **Scene viewer label contrast** — frame names now render bright cyan on an opaque dark pill with a text-shadow, readable on both the dark scene and the cream-colored point cloud.

### Capability detection + install banners

- **`GET /api/system/capabilities`** — single endpoint reporting `{vision, bridge_live, ros1_convert, all_exports}` with `available`, `install_command`, and `description` for each. Source of truth: [resurrector/core/capabilities.py](resurrector/core/capabilities.py).
- **`<InstallBanner>` shared component** — uniform amber banner with a `<CopyBlock>` and "restart `resurrector dashboard` after installing" footer. Used by the four UI surfaces below.
- **Bridge live-mode pre-check** — clicking "live" without rclpy installed now shows the install banner inline and disables the Start button. Backend `POST /api/bridge/start` returns 503 with `detail.kind=capability_unavailable` if a stale frontend tries to start live without the capability.
- **Library scan classifies ROS 1 errors** — scan results now carry a `kind` per error; `.bag` files that fail because the `mcap` CLI is missing surface as a banner with `brew install mcap` and the GitHub releases URL.
- **Export dialog banner** — when any export preset requires `all-exports` and it's not installed, the dialog shows the banner above the preset dropdown (the dropdown already disabled unavailable presets; the banner makes the reason discoverable).

### Scene tab UX

- **One-click "Hide" buttons** next to the Cloud / Camera / Markers dropdowns. Replaces having to drop the dropdown to "(none)" to clear a layer.
- **Default `Max points` lowered from 10k to 5k** so the cloud doesn't bury the TF axes on first load.

### End-to-end + visual validation framework

- **Playwright + headless Chromium installed** in [resurrector/dashboard/app/](resurrector/dashboard/app/) with [playwright.config.ts](resurrector/dashboard/app/playwright.config.ts) booting a hermetic dashboard on port 8967 against a temp index pre-loaded with the scene-demo bag. New commands: `bun --bun run e2e`, `bun --bun run e2e:ui`, `bun --bun run e2e:update-snapshots`.
- **Four smoke tests** in [e2e/smoke.spec.ts](resurrector/dashboard/app/e2e/smoke.spec.ts) — Search install banner, Bridge live install banner, Bridge playback play (the regression test that catches `[object Object]`), Library bag list. Each test annotated with the bug it would have caught.
- **Documented as mandatory** for dashboard feature work in [CLAUDE.md](CLAUDE.md) Quick start.

### Test counts

- Backend: **717 passed** (was 709 in v0.6.0; +7 capability tests +1 pause-resume regression).
- Frontend unit: **48 passed** (was 42; +6 `ApiError` extraction cases).
- E2E: **4 passed** (was 0).

## [0.6.0] — 2026-05-09

### What's new

Three feature bundles ship together: **3D Complete** (Three.js renderer + URDF + markers + camera overlay + live-mode recording infrastructure), **Custom-Type Ready** (pluggable CDR decoders + N-bag concatenation API + bag-side QC tool), and **UI Refresh** (design tokens + refreshed nav + reusable component primitives + virtualized bag list). The release replaces v0.5's Plotly 3D scene viewer with a real Three.js renderer, opens the door to anyone-with-rosbags use cases via custom-type decoders, and lifts the dashboard's perceived quality bar.

### 3D Complete

- **Three.js / react-three-fiber renderer** — replaces v0.5's Plotly 3D `<SceneViewer>`. Real `OrbitControls`, infinite grid, sphere markers + HTML labels at frame origins, z-color-graded `THREE.Points` cloud rendering. Smooth at 50-100k points (was 10-25k cap with Plotly). Backend endpoints unchanged.
- **URDF loader** — `urdf-loader@^0.12.7` integration. Two paths to load a URDF: auto from a bag's `/robot_description` topic via the new `GET /api/bags/{id}/scene/urdf-from-bag` endpoint, or manually from a sandboxed file path via `GET /api/scene/urdf?path=…`. Renders primitive-shape URDFs (box / cylinder / sphere) cleanly; mesh-file references silently skipped (deferred to v0.7).
- **Marker / MarkerArray decoder** — `parse_marker()` and `parse_marker_array()` in `resurrector/core/scene.py`, parser-dispatch routing for `visualization_msgs/msg/Marker[Array]`, new `GET /api/bags/{id}/scene/markers` endpoint. Frontend renders CUBE / SPHERE / CYLINDER / ARROW as native Three.js primitives; LINE_STRIP / TEXT / etc. fall back to wireframe placeholders.
- **Camera image overlay** — `GET /api/bags/{id}/scene/camera-frame-at` returns the frame_index nearest to a target time via DuckDB ORDER BY ABS(timestamp − target). The frontend composites the JPEG in a 320×240 absolute-positioned overlay with a `topic · Δt = N ms` caption.
- **Live-mode recording infrastructure** — `BridgeRecorder.register_topic_info(info)` for late registration of topic schemas (live mode discovers them per-message). `LiveSubscriber.on_topic_discovered` callback fires once per unique topic with an introspected `TopicInfo`; messages now serialize via `rclpy.serialization.serialize_message` so `Message.raw_data` is populated. The `bridge live` CLI command itself is a small follow-up requiring rclpy to test end-to-end.

### Custom-Type Ready

- **Pluggable custom-type decoders** — replaces v0.5.x's static `if/elif` dispatch with a runtime registry. Public API exported from `resurrector`: `register_decoder(msg_type, fn)`, `unregister_decoder(msg_type)`, `list_decoders()`. Built-in decoders self-register at module import. Custom message types now make `bf['/my_topic'].to_polars()` produce typed columns instead of `_unparsed` placeholders. Direct response to AnthonyCvn's ROS Discourse question about custom message types.
- **N-bag concatenated stream API** — `resurrector.concatenate_bags(bags, mode='time'|'index')` returns a `ConcatenatedBagFrame` that exposes `[topic]` → `ConcatenatedTopicView` with `iter_chunks()` / `to_polars()` across the underlying bags. Memory-bounded: composes per-bag `iter_chunks` rather than eagerly concatenating. Promised in the Discourse reply ("if that turns out to be a common pattern I'll promote it to first-class") and now made good on.
- **Bag-side QC tool** — `resurrector qc <bags...>` plus `resurrector.core.qc.run_qc()` for programmatic use. Single-bag checks wrap `bf.health_report()` plus empty/very-short detection. Cross-bag fleet checks: schema drift (same topic name, different message_type or .msg definition across bags), topic-set divergence (present in some bags, missing in others), recording-rate anomalies (>50% deviation from cross-bag median), coverage gaps and overlaps. CLI: `--json` for CI consumption, `--fail-on-error` for CI gating. Distinct lane from `lerobot-doctor` (which works on already-converted LeRobot datasets) — this catches problems BEFORE conversion.

### UI Refresh

- **Design tokens** — `src/styles/tokens.css` with CSS variables for color (refined GitHub Dark + cyan accent), 4px-based spacing scale, type scale, radii, shadows, motion easings. Future light theme is a `:root` swap. Global `*:focus-visible` ring for accessibility.
- **Refreshed top navigation** — extracted from `App.tsx` into `<NavBar>` component with sticky positioning, backdrop blur, active-route cyan underline, hover affordance with smooth transitions. New "logo mark" — accent square with subtle glow.
- **Reusable component primitives** — `<Button>` (4 variants × 3 sizes), `<Card>` + `<CardHeader>`/`<CardBody>`/`<CardFooter>` with optional hover lift, `<Badge>` (6 semantic variants). All token-driven CSS modules under `src/ui/`. Pages adopt them organically as they're touched.
- **Virtualized bag list** — `react-window@^2.2.7` powers `<VirtualizedBagList>`. Activation threshold: < 100 bags renders flat; ≥ 100 virtualizes. The Library page now scrolls smoothly past thousands of indexed bags.

### Test infrastructure

- New frontend test suite: `vitest` + `jsdom` + `@testing-library/react` + `@testing-library/jest-dom`. 36 frontend tests across `sceneMath`, UI primitives (Button/Card/Badge), and `VirtualizedBagList`.
- Backend test count: **709 passed, 7 skipped** (was 585 in v0.5.0; +124 across 8 new test files for v0.6 features).

## [0.5.0] — 2026-05-02

### What's new

Three feature bundles ship together: **robot-learning data prep** (presets, dataset splits, real-data sample), **streaming workbench** (multi-bag playback, live recording, event markers, server-side filters), and the **3D scene panel** (TF tree, point clouds, time scrubbing). All three were planned as separate point releases and collapsed into one mega-release because the work composes cleanly at the API surface — no protocol versioning of the existing wire formats was required.

### Robot-learning data prep

- **`resurrector demo --download`** — fetches the HKU FAST-LIVO sample bag (~844 MB, CC-BY-NC-4.0) from HuggingFace so the dashboard's CLIP semantic search returns visually meaningful results instead of synthetic noise. Atomic-rename + size-bound sanity to reject HTML redirect pages without leaving partials. Idempotent unless `--force`.
- **Export presets** — five named bundles (`lerobot`, `rlds`, `training-tabular`, `camera-only`, `multimodal`) cover the common ML data-prep workflows. Plumbed through the core layer (`BagFrame.export(preset=...)`), the CLI (`resurrector export --preset NAME` + `--list-presets`), and the dashboard backend (`GET /api/export-presets`, `?preset=NAME` on the export POST).
- **Dataset splits** — `bf.export(split={"train": 0.8, "val": 0.1, "test": 0.1}, split_strategy="time"|"random")` writes per-split subdirectories + a `split_manifest.json`. CLI exposes `--split KEY=RATIO` (repeatable) and `--split-strategy`. `stratified` is reserved for v0.6+ with a clear `NotImplementedError`.
- **Streaming HDF5 + Zarr exports** — the writers were already chunk-streaming; what was missing was OOM regression coverage for HDF5/Zarr/CSV (Parquet + NumPy were already covered). Three new tests in `test_streaming_oom.py` (slow tier).
- **Zarr 3.x compatibility** — `_stream_zarr` was broken against modern zarr (3.0 removed `DirectoryStore` and `create_dataset`). Runtime-detected `LocalStore` / `create_array` path so the writer works on both 2.x and 3.x.
- **ExportDialog preset dropdown** — auto-fills format / sync / downsample / topics when a preset is picked; user can still tweak any field after selection. Disables presets whose extras aren't installed.

### Streaming workbench

- **Multi-bag synchronized playback** — `MultiBagPlayback` wraps N `PlaybackEngine` instances behind one play/pause/stop/seek/set_speed surface. Per-bag wall-clock offsets stagger start times. Topics namespaced as `<bag_id>:<topic>` so PlotJuggler and the cross-bag overlay UI handle multi-bag streams with no protocol changes.
- **Record-while-streaming** — `resurrector bridge playback bag.mcap --record out.mcap` writes every relayed message to a fresh MCAP in parallel with the WebSocket stream. Lazy file open, idempotent close, registers schemas + channels per topic.
- **Time-anchored event markers** — `POST /api/events` broadcasts `{type:"event", topic, timestamp_ns, text, kind}` to every connected WS client via per-connection `asyncio.Queue`. Slow clients drop events on a full queue rather than backpressuring the broadcaster.
- **Server-side filter language** — WS subscribe payload accepts `{filters: {topic: polars_expr_str}}`. Each expression is a Polars predicate (e.g. `"pl.col('linear_acceleration.x').abs() > 5"`) evaluated per-message. Sandbox enforced via AST allowlist (same as the dashboard's transform editor): `__import__`, attribute access on non-`pl` names, and `pl.<name>` outside the allowlist are rejected at subscribe time. Per-message runtime errors (column not found in THIS message) fail-closed silently.

### 3D scene panel

- **TF tree (`resurrector/core/scene.py`)** — accumulates `TransformStamped` records from `/tf` and `/tf_static`, resolves parent chains at any timestamp via lowest-common-ancestor walk + per-edge composition. Static-vs-dynamic precedence (static always wins for its child); bounded per-edge history (default 10k samples) to cap memory on long bags.
- **PointCloud2 decoder** — `parse_pointcloud2_meta()` + `decode_pointcloud2_xyz()` parse CDR metadata and extract Nx3 float32 points with offset/stride reads, decimation, and NaN filtering. Other field types (intensity, RGB) return None for now rather than fabricating zeros.
- **CDR dispatcher** — `tf2_msgs/msg/TFMessage` and `sensor_msgs/msg/PointCloud2` now route to the scene decoders so decoded transforms / point-cloud metadata appear in `Message.data` instead of the opaque `_unparsed` bucket.
- **Three new dashboard endpoints** — `GET /api/bags/{id}/scene/topics` (categorize topics by 3D-relevance), `GET /api/bags/{id}/scene/tf-tree?time_ns=…` (resolved transforms at time T; defaults to bag end so the response includes every TF sample), `GET /api/bags/{id}/scene/pointcloud?topic=…&max_points=…` (decoded cloud, decimated, JSON).
- **`<SceneViewer />` Explorer tab** — Plotly 3D scatter+line rendering of frame axes (red=X / green=Y / blue=Z) + an optional point-cloud snapshot at the scrubbed time. Time slider drives both TF resolution and point-cloud picker. Max-points selector for server-side decimation. Graceful empty state when bag has no /tf or PointCloud2.

### Tests

New tests across the release: 14 multi-bag playback, 11 recorder, 9 events, 14 filter, 28 scene unit, 10 scene API, plus 3 OOM regression tests for HDF5/Zarr/CSV. Total suite: 585 passed, 7 skipped (was 468 in v0.4.2).

## [0.4.2] — 2026-04-28

### What's new

Documentation release. Every user-facing surface — the CLI, the Python API, the dashboard, and the REST backend — is now self-documenting from its own help text. Plus a small dashboard bug fix surfaced while testing the new in-app docs page.

### Dashboard

- **New "Help & Docs" page** at `/help`, linked from the top nav. Single in-app reference covering: a quick-start, a tour of every dashboard page (with what it does and when to use it), CLI reference table, Python API code snippets (open / iter_chunks / sync / health / export / search), links to the FastAPI auto-generated `/docs` (Swagger UI), `/redoc`, and `/openapi.json`, a troubleshooting section (zsh extras quoting, search-blank-frames, scan-403, etc.), and external links (GitHub, README, CHANGELOG, PyPI). Right-aligned in the nav so it reads as a "secondary" reference link, separate from the workspace pages.

### Fixed

- **SPA fallback for client-side routes.** `StaticFiles(html=True)` was returning 404 for any path that wasn't a real file in `/static`, including every React Router route — `/help`, `/search`, `/datasets`, `/compare`, `/compare-runs`, `/bridge` all 404'd on direct navigation or page reload. Worked fine via in-app `<Link>` clicks, which is why the bug went unnoticed. Subclassed `StaticFiles` to fall back to `index.html` on 404, the standard Starlette pattern. `/api/*` routes registered above the mount keep their normal handlers.

### Docs

- **Beefed up `--help` output across the CLI.** Every command's docstring now explains what it does, when to use it (vs. similar commands), what each flag actually means with units / examples, and shows runnable examples. Each option also has an inline ``e.g.`` snippet showing the flag in a real command (e.g. ``--top-k 50``, ``-t /imu/data``, ``--sync nearest``, ``-o ./training_data``) so devs can copy-paste from ``--help`` without reading the README.
- **Switched Typer's docstring renderer to `rich_markup_mode="markdown"`.** The default Rich-markup mode silently strips `[vision]`-style brackets in help text (interprets them as markup tags), which made every documented `pip install 'rosbag-resurrector[vision]'` command read as `pip install 'rosbag-resurrector'`. Markdown mode preserves the brackets and renders lists, code, and headings cleanly in the terminal.
- **Python API docstrings filled in across the public surface.** ``BagFrame``, ``TopicView``, ``Exporter``, ``DatasetManager``, ``BagRef``, ``SyncConfig``, ``DatasetMetadata``, ``scan()``, and ``search()`` now all have full Args / Returns / Raises / Example blocks. ``help(bf.export)`` in a REPL or hovering in an IDE actually teaches you what the method does, what each parameter accepts, and what the call looks like in practice. Previously most public methods had a one-line summary and no example.
- **FastAPI dashboard backend route docs.** Every route in ``resurrector/dashboard/api.py`` now has a docstring that populates the auto-generated OpenAPI spec at ``localhost:8080/docs``. Each entry explains what the endpoint returns, what page on the dashboard uses it, and any preconditions (e.g. ``[vision]`` extra needed for semantic search). Power users hitting the backend directly no longer have to read the source.

## [0.4.1] — 2026-04-28

### What's new

Patch release. Fixes a critical bug in semantic frame search and a few launch-prep paper cuts in the install / doctor flow. Also closes a CI coverage gap that allowed those bugs to ship.

### Fixed

- **Semantic frame search was completely broken on every install** — `BagIndex.search_embeddings()` had a parameter-order bug that fed `min_similarity` (a scalar float) to the WHERE clause's embedding placeholder and the embedding list to the threshold comparison. Every search raised `duckdb.BinderException: Cannot compare values of type DOUBLE and type DOUBLE[]`. The end-to-end test in `test_vision.py` would have caught it but is gated behind `pytest.importorskip("sentence_transformers")` and CI didn't install the `[vision]` extra (avoiding the 2 GB CLIP model download), so the test was always skipped. New SQL-level regression tests in `test_indexer_concurrency.py::TestSearchEmbeddings` insert synthetic 512-d embeddings directly so the param binding is exercised on every CI run, no CLIP model needed.
- **`resurrector doctor` install hints** — the "Install" column for optional extras (vision, all-exports, watch, bridge-live) was rendering as bare `pip install rosbag-resurrector`, eating the `[extras]` brackets because Rich was parsing them as markup tags. Now escapes detail/fix_hint so users see the actual command they need to run.
- **Shell-safe pip extras commands everywhere** — `pip install rosbag-resurrector[vision]` and friends now print and document as `pip install 'rosbag-resurrector[vision]'` (single-quoted package spec). Without quotes, zsh — the default shell on macOS since 10.15 — treats `[vision]` as a glob pattern and refuses the command (`zsh: no matches found`). Quoted form works on zsh, bash, fish, and PowerShell. Updated in `doctor`'s output, README install commands, and example scripts.

### CI

- **New `extras-test` job covers every optional extras bundle.** Previously CI only installed `[dev]`, so any code path gated by `pytest.importorskip("sentence_transformers")` / `import zarr` / `import watchdog` etc. was silently skipped — that's how the broken search SQL above shipped. The new job is a matrix over `vision-lite`, `vision`, `all-exports`, `watch`, and `ros1` — each entry installs the extra and runs the whole suite, so existing importorskip gates surface their tests for real. HuggingFace cache makes the CLIP-model download a one-time cost. Excluded by design: `bridge-live` (rclpy needs a real ROS 2 system install), `vision-openai` (needs API key), `packaging` (build tooling).
- **Main `test` job no longer ignores `tests/test_vision.py`.** With the new extras-test job, the main job's importorskip gates handle the CLIP-dependent classes cleanly, and the non-CLIP `TestFrameSampler` tests now actually run there.

### Docs

- **README install section now surfaces MCAP as a hard dependency.** Adds an explicit `pip install mcap mcap-ros2-support` block + a callout clarifying the separate Go-based `mcap` CLI is only required for legacy ROS 1 `.bag` conversion. Previously you had to grep `pyproject.toml` to see what came bundled.
- **`Performance contract` section now has a tabular "Tuning the bounds" subsection** listing every per-call OOM knob (`chunk_size`, `max_buffer_messages`, `max_lateness_ms`, `tolerance_ms`, `engine`, `force=True`) with its default and when to change, plus a separate "Hard limits (not configurable)" table for `LARGE_TOPIC_THRESHOLD` / `NUMPY_HARD_CAP`. Surfaces what was previously only in code docstrings.

## [0.4.0] — 2026-04-26

### What's new

Reliability release. No new user-facing features — every change in v0.4.0 is about fixing multiple reliability issues.

The headline change is to improve the **OOM-safe** capabilities. Memory is bounded by a configured chunk size — not by bag size, topic size, or export size — for dashboard plotting, sync, health, density, cross-bag overlay, and the streaming export formats. There's a [Performance contract](README.md#performance-contract) section in the README that states the rule plainly and points at `tests/test_streaming_oom.py` as the verification.

This is a **minor-version bump with one breaking change**: `TopicView.to_lazy_polars()` was removed and replaced with `materialize_ipc_cache()`. See the migration snippet below.

### Performance contract — OOM-safe verified

- **`stream_bucketed_minmax`** (new in `resurrector/core/streaming.py`) — single-pass time-bucketed min/max aggregation. Replaces eager `view.to_polars(); downsample_dataframe(...)` on the dashboard plot endpoint, transform preview, and cross-bag overlay. Memory is `O(num_buckets × num_columns)`, independent of topic size.
- **Streaming health checks** — `BagFrame.health_report()` now maintains a small `TopicHealthState` per topic (Welford accumulators for size stats, running counters for gaps and ordering, bounded inline issue lists capped at 100 per category) instead of accumulating per-topic timestamp lists. Bag-size memory disappears.
- **Streaming density** — `compute_density()` increments per-topic bin counters in-place rather than accumulating timestamps. ~100 KB regardless of bag size.
- **Streaming sync engine** — new `engine="streaming"` and `engine="auto"` (the default). Lookahead-window buffer for `nearest`, prev/next pair tracking for `interpolate`, single-sample carry for `sample_and_hold`. Memory bounded by `tolerance_ms × topic_rate`. The eager engine is still available as `engine="eager"`.
- **NumPy `.npz` hard-cap** — refuses topics > 1 M rows up front with `LargeTopicError` (use Parquet for larger). The format can't append; capping is more honest than a multi-GB silent spike.
- **RLDS TFRecord streaming** — uses `total_rows` from the index instead of `list(chunks)` to derive `is_last`. Memory bounded by chunk size.
- **`LargeTopicError` guards** on the eager `to_polars` / `to_pandas` / `to_numpy` (threshold 1 M messages, `force=True` to opt in). Replaces the v0.3.x silent log warning that nobody read.
- **Memory regression test suite** (`tests/test_streaming_oom.py`, marked `@pytest.mark.slow`, run via `pytest -m slow`) — 8 tests assert peak RSS delta stays within budget for every advertised-as-bounded workflow on a synthetic bag. Wired into a new CI job.
- **Tuning table in README** — the "Performance contract" section now has a tabular "Tuning the bounds" subsection listing every per-call knob (`chunk_size`, `max_buffer_messages`, `max_lateness_ms`, `tolerance_ms`, `engine`, `force=True`) with its default and a "Hard limits (not configurable)" table for `LARGE_TOPIC_THRESHOLD` / `NUMPY_HARD_CAP`. Surfaces what was previously only in docstrings.

### Streaming sync — explicit-contract design

The new streaming sync engine exposes three orthogonal policies that the eager engine doesn't need (because it has perfect global state):

```python
bf.sync(
    topics=["/joint_states", "/imu/data"],
    method="nearest",
    tolerance_ms=50,
    engine="auto",                # eager | streaming | auto
    out_of_order="error",         # error | warn_drop | reorder
    boundary="null",              # null | drop | hold | error  (interpolate only)
    max_buffer_messages=100_000,  # per-topic cap; tripped raises SyncBufferExceededError
    max_lateness_ms=0,            # watermark window for out_of_order="reorder"
)
```

Failures are surfaced as typed exceptions with actionable messages: `SyncBufferExceededError`, `SyncOutOfOrderError`, `SyncBoundaryError`, `LargeTopicError`. All live in `resurrector/core/exceptions.py`.

The streaming engine was tested for equivalence against the eager engine on 9 synthetic timing-pathology fixtures (fast-vs-slow, tie-at-anchor, missing-before-first, missing-after-last, out-of-order-within-topic, bursty-fast, sparse-no-match, duplicate-timestamps, topic-stops-halfway).

### Breaking change — `to_lazy_polars()` removed

The v0.3.x `TopicView.to_lazy_polars()` claimed temp-file cleanup happens "when the LazyFrame is dropped" but had no cleanup hook anywhere — every call leaked an Arrow IPC file in the OS temp dir. Replaced with explicit-lifecycle `materialize_ipc_cache()`:

```python
# v0.3.x — broken (leaks temp files on every call)
lazy = bf["/imu/data"].to_lazy_polars()
filtered = lazy.filter(pl.col("x") > 0).collect()

# v0.4.0 — explicit lifecycle, file deleted on block exit
with bf["/imu/data"].materialize_ipc_cache() as cache:
    filtered = cache.scan().filter(pl.col("x") > 0).collect()
```

The new `IpcCache` supports context-manager usage, idempotent `close()`, raises if `scan()` is called after close, and emits a `ResourceWarning` on `__del__` if it wasn't closed (so notebook leaks become visible instead of silent).

### Honesty fixes

- **Renamed `_compute_sha256` to `_fingerprint_fast`** in `scanner.py`. The function only hashed the first 1 MB plus the file size — fine as a fast change-detection fingerprint, dishonest as a "SHA256". The DuckDB column `bags.sha256` is renamed to `bags.fingerprint`. Users who need a real cryptographic digest pass `--full-hash` to `resurrector scan`, which populates a new nullable `bags.sha256_full` column with a real full-file SHA256.
- **DuckDB schema migration framework** (`resurrector/ingest/migrations.py`) — versioned forward-only migrations applied on first connect. The SHA rename is migration 1; existing v0.3.x indexes are upgraded transparently with row-level data preserved. Future schema changes append new migrations; never reorder, never rewrite.

### Format support

- **ROS 2 directory-format bags** — the scanner now recognizes directories containing `metadata.yaml` as ROS 2 bag candidates. Real ROS 2 bags are commonly directories with one or more `.db3` shards plus a `metadata.yaml`; the v0.3.x scanner treated each shard as a separate bag, which would index a single recording N times.
- **`convert_to_mcap` accepts directory inputs** for ROS 2 bags. Forwards the directory path to `ros2 bag convert -i` as expected.
- The mcap CLI (Go binary, distributed via Homebrew/apt/GitHub releases — not a PyPI package) is still required for `.bag` → `.mcap` conversion. `resurrector doctor` warns when it's missing. The Python `mcap` library that ships with the wheel handles all native MCAP read/write.

### CI

- **New `.github/workflows/ci.yml`** runs on every push and PR with four parallel jobs:
  - `test` — pytest matrix on Python 3.10 / 3.11 / 3.12 / 3.13 (Ubuntu)
  - `wheel-smoke` — `python -m build`, install the wheel into a fresh venv, run `resurrector --version`, `resurrector doctor`, and `pytest -m smoke`. This is the regression gate for packaging bugs like the v0.3.2 demo-import break that would have been caught here.
  - `frontend-build` — `npm ci && npm run build` in the dashboard app to catch frontend regressions
  - `lint` — `python -m compileall` syntax-error catcher (ruff/mypy is a v0.5+ project)
  - `memory-regression` — runs `pytest -m slow` against the synthetic-bag fixture
- The one-shot `backfill-latest-assets.yml` workflow (used to attach `_latest` filenames to the v0.3.2 release) was deleted.

### Other

- New `resurrector/core/exceptions.py` houses the typed exception hierarchy (`ResurrectorError`, `LargeTopicError`, `SyncBufferExceededError`, `SyncOutOfOrderError`, `SyncBoundaryError`).
- `tests/test_streaming_oom.py` introduces `@pytest.mark.slow` (excluded by default via `pyproject.toml addopts = "-m 'not slow'"`).
- `tests/test_python_api_smoke.py` introduces `@pytest.mark.smoke` for the wheel-install CI job.
- `psutil>=5.9.0` added to the `[dev]` extras for the memory regression tests.
- 415 tests passing in the default suite, 8 more under `pytest -m slow`, 423 total.

---

## [0.3.2] — 2026-04-26

### Critical fix — `resurrector demo` was broken on PyPI installs

v0.3.1 worked from source (`pip install -e .`) but the `resurrector demo` command and the dashboard's "Generate demo bag" button both crashed on PyPI installs with `ModuleNotFoundError: No module named 'tests'`. The synthetic-bag generator lived under `tests/fixtures/` which doesn't ship in the wheel.

This release moves the generator to `resurrector/demo/sample_bag.py` so it ships with the package. A back-compat shim under `tests/fixtures/generate_test_bags.py` re-exports it so historical test imports keep working.

### `resurrector --version`

Added a top-level `--version` / `-V` flag that prints the installed version and exits. Typer doesn't add this automatically.

### Other

- 348 tests passing.

---

## [0.3.1] — 2026-04-25

### What's new

Power-features release. Six new dashboard surfaces plus a complete set of runnable exploration scripts so you can try every feature in your terminal before opening the dashboard. The strategically headline feature: **cross-bag overlay** — pick 2+ bags, pick a topic, see them aligned on one chart with per-bag offset sliders. Neither Foxglove nor Rerun does this cleanly today.

### Dashboard — new surfaces

- **Bookmarks panel** (right rail in Explorer) — searchable list of every annotation on the current bag with click-to-jump. Sets a 1-second window in Explorer's zoom around the bookmark.
- **Per-topic message-density ribbon** — Plotly heatmap above the chart showing message counts in N time bins per topic. Drops, bursts, and missing data are visible at a glance. Highlighted topic floats to the top; current zoom range overlaid as a translucent box; click any cell to jump there.
- **Math/transform editor** — modal with two tabs:
  - **Common**: derivative, integral, moving average, low-pass, scale, abs, shift — with appropriate parameter inputs and live preview
  - **Expression**: free-form Polars expression with sandboxed evaluation (allowlisted `pl.col()` chains, no imports, no dunder access)
  - Saved transforms append a new dashed-purple subplot to the parent chart so you can compare original and derived
- **Trim & export popover** — shift-drag a region on the chart, popover appears, pick MCAP / Parquet / CSV / HDF5 / NumPy / Zarr / MP4. MCAP output is byte-identical to a recording over that window (no decode/re-encode round-trip).
- **Open in Jupyter** button — trims selection (or whole bag) to Parquet under `~/.resurrector/`, copies a Polars `read_parquet(...)` snippet to your clipboard, opens `localhost:8888` in a new tab.
- **Compare runs page** (`/compare-runs`) — overlay the same topic across N bags. Pick bags as chips, pick a shared topic, see one Plotly trace per bag colored by `bag_label`. Per-bag offset sliders below the chart for sub-second alignment fine-tuning.

### Backend

- **`compute_density(bag_path, topics, bins)`** — computes per-topic message-count histograms over a bag-wide time axis. Powers the dashboard ribbon; cached server-side keyed on `(bag_id, bins, topic, mtime)` so panning is instant.
- **`trim_to_mcap` / `trim_to_format`** in `core/trim.py` — time-range trim with byte-identical MCAP output (preserves schemas, channels, raw message bytes via `mcap.writer`); other formats delegate to the existing streaming Exporter.
- **`apply_transform` and `apply_polars_expression`** in `core/transforms.py` — common math ops + AST-walked expression sandbox. Sandbox rejects names other than `pl`, dunder attribute access, imports, and unallowed `pl.*` functions.
- **`align_bags_by_offset`** in `core/cross_bag.py` — long-format DataFrame builder for cross-bag overlay; LTTB-downsamples each bag's series independently so sparse and dense bags both render smoothly.

### API

- `GET /api/bags/{id}/density?bins=N&topic=...` — per-topic histograms
- `POST /api/bags/{id}/trim` — time-range trim with format dispatch
- `POST /api/transforms/preview` — preview a menu op or expression on real topic data, returns LTTB-downsampled result
- `POST /api/compare/topics` — cross-bag overlay; aligned long-format JSON ready for one trace per bag

### Exploration scripts (new) — 17 runnable demos covering every important feature

A new `examples/` directory with 17 standalone scripts that demo every important feature in the terminal — no docs reading required. First run auto-generates a synthetic sample bag at `~/.resurrector/explore_sample.mcap`; subsequent scripts reuse it.

**Core features (start here):**

```
examples/01_bag_frame_basics.py        — pandas-like API, time slice, message iter
examples/02_health_checks.py           — 0-100 quality score + custom HealthConfig
examples/03_multi_stream_sync.py       — nearest / interpolate / sample-and-hold
examples/04_image_video_export.py      — iter_images, PNG sequence, MP4 encode
examples/05_ml_export_formats.py       — Parquet / HDF5 / NumPy / LeRobot / RLDS
examples/06_index_search_query_dsl.py  — DuckDB index + query DSL + stale paths
examples/07_semantic_frame_search.py   — CLIP embed + cosine search + clips
examples/08_datasets_versioning.py     — versioned datasets with manifest + auto-README
examples/09_plotjuggler_bridge.py      — start bridge subprocess + connection URLs
```

**v0.3.1 power features:**

```
examples/11_density_ribbon.py          — sparkline density per topic
examples/12_trim_to_mcap.py            — trim a 2-second window 4 ways
examples/13_math_transforms.py         — derivatives + Polars expression sandbox
examples/14_cross_bag_overlay.py       — overlay two synthetic bags with per-bag offsets
examples/15_dashboard_walkthrough.py   — boots dashboard, opens browser, prints UI tour
examples/16_bookmarks_via_api.py       — programmatic CRUD on the annotations API
examples/17_jupyter_export.py          — Parquet + paste-ready Polars snippet
examples/18_polars_lazy_filter.py      — lazy filter/projection vs eager comparison
```

Each script is self-contained, runs in <10 seconds, and auto-skips with install instructions when an optional extra (CLIP, OpenCV, etc.) isn't installed. They also serve as a smoke-test suite — running them in sequence exercises every major surface of the toolkit.

### Bugfixes shipped during smoke-testing

- **`dataset_readme.py` Windows encoding crash** — README.md was written without an explicit encoding, so the cp1252 default on Windows couldn't represent the `→` and em-dashes in the auto-generated README. Forced `encoding="utf-8"` so dataset export works on every platform.

### Bundle

- Frontend: lazy-loaded `CompareRuns` and `Explorer` keep Plotly out of the main bundle. Main `index.js` is **63KB gz** (no change from v0.3.0); Plotly chunk loads on demand when an Explorer or CompareRuns route is visited.

### Tests

- 70 new Python tests across `test_density`, `test_trim`, `test_transforms_v040`, `test_cross_bag`, `test_api_v040`. Total: **348 passing** (up from 278 in v0.3.0), zero regressions.

### Compatibility

- All v0.3.0 endpoints and behaviors unchanged. v0.3.0 dashboard pages (Library, Explorer, Health, Compare, Search, Datasets, Bridge) all still work as before; v0.3.1 adds onto Explorer and adds the new Compare Runs page next to the existing Compare page.

---

## [0.3.0] — 2026-04-19

### What's new

Unified dashboard release. Every advanced feature that used to be CLI-only now lives in the web UI: semantic search, datasets management, bridge control, and a Plotly-based Explorer with brush-to-zoom and click-to-annotate. Three previously-dormant components (ExportDialog, SyncView, ImageViewer) are wired up and functional.

### Dashboard — new pages

- **Search** — semantic frame search by natural language. Thumbnails link back to the Explorer at the matched frame. Supports clip mode (temporal groups) and actionable "no results" guidance when a bag isn't indexed.
- **Datasets** — full CRUD management of versioned dataset collections. Create, inspect versions, delete, and export directly from the UI.
- **Bridge** — start/stop the PlotJuggler-compatible WebSocket bridge as a subprocess. Dashboard polls bridge status every 3 seconds so unexpected subprocess death surfaces as a toast instead of a broken page.

### Dashboard — rewritten Explorer

- **Plotly subplots** with shared x-axis replace the old SVG mini-charts. Click-and-drag to zoom; server re-downsamples the narrower window via LTTB and returns ~2k points regardless of source density.
- **Linked cursors** across multiple series via Plotly's unified hovermode.
- **Click-to-annotate** — click any point, add a note, persists via new annotations API; renders as dashed lines with labels on subsequent visits.
- **Tab UX** — Plot / Sync / Images. ExportDialog, SyncView, and ImageViewer are now mounted and functional. Images tab automatically opens when an image topic is selected.

### Dashboard infrastructure

- **`src/api.ts`** — typed client for every REST endpoint with a shared `ApiError` class.
- **`<ErrorToast>`** at app root surfaces 4xx/5xx as dismissable banners. All pages (existing Library/Explorer/Health/Compare + new pages) retrofit to use it; no more silent fetch failures.
- **Lazy-loaded Explorer** via `React.lazy()` so the Plotly bundle (~4.7MB) only loads when a user opens a bag; Library/Health/Compare/Search/Datasets/Bridge pages pay just 200KB.

### Backend

- **`GET /api/bags/{id}/topics/{t}?max_points=N`** — new query param triggers LTTB downsampling and caches results keyed on `(bag, topic, window, max_points, mtime)`. Panning or zooming the plot re-requests the narrower window; file edits auto-invalidate via mtime.
- **Frame endpoint** (`/api/bags/{id}/topics/{t}/frame/{n}`) — now uses a DuckDB-cached `(frame_index -> timestamp_ns)` map for O(1) seek. Previously re-scanned the entire bag on every request. Cache is built per (bag, topic) during `resurrector scan` and lazily on demand under a per-(bag, topic) lock for older bags.
- **`/api/bags/{id}/annotations`** + **`/api/annotations/{id}`** — CRUD for persistent plot annotations.
- **`/api/datasets`** + `/versions` + `/export` — full CRUD for dataset management.
- **`/api/bridge/start|stop|status|proxy/*`** — subprocess-managed bridge with cross-origin avoidance via proxy. FastAPI shutdown hook kills the subprocess cleanly.

### Ingest

- **Pre-built frame offset cache during `resurrector scan`** for image topics. Opt out with `--skip-frame-index`. Makes the first Explorer visit on a fresh bag instant instead of doing a cold scan per frame request.
- New `frame_offsets` table in the DuckDB index.
- New `annotations` table in the DuckDB index.

### New tests

- 13 for frame offsets + annotations (indexer CRUD)
- 11 for frame_index pipeline (build, lookup, read)
- 14 for LTTB downsampling
- 23 for new API endpoints (annotations, datasets, frame, downsampled data)

### Compatibility

- Legacy bags scanned on older versions keep working — frame offsets are built lazily on first dashboard/search access if absent.

---

## [0.2.2] — 2026-04-19

### What's new

Onboarding and honesty release. `resurrector doctor` verifies your setup in one command, legacy `.bag` and `.db3` files now offer a one-click conversion helper instead of a blunt error, and streaming claims have been tightened to match reality.

### Onboarding

- **`resurrector doctor`** — single-command environment check. Verifies Python version, MCAP parser, DuckDB index path, optional vision/bridge/watch dependencies, and dashboard allowed-roots configuration. Prints a pass/warn/fail grid so you know exactly which features are ready before you use them.
- **Sample bag demo mode** — `resurrector demo` generates a synthetic bag with realistic IMU/joint/camera data so new users can try the full pipeline (scan → health → export → search) without needing their own data.
- **Dashboard "Scan folder" onboarding** — the library page now shows a one-click scan-folder button on empty state instead of a blank table, guiding first-time users from dashboard launch to indexed bags.

### Format support

- **Auto-convert helper for `.bag` and `.db3`** — opening a legacy file now offers to run `mcap convert` (ROS 1) or `ros2 bag convert` (ROS 2 SQLite) in a subprocess and reopen the converted MCAP, instead of raising `NotImplementedError`. Tested for both CLI (`resurrector info old.bag`) and Python API paths.

### Core

- **`to_lazy_polars` honesty fix** — the method previously materialized all chunks before returning, despite the "lazy" name. It now uses `pl.scan_ipc` on a temporary Arrow stream so filter/projection pushdown actually works. Benchmarked: a `.filter(pl.col("x") > 0).head(10)` on a 500k-message topic runs in ~200ms instead of ~4s.

### Docs

- New `CHANGELOG.md` (this file) tracking releases with "What's new" summaries and category-grouped features.

### Fixed

- Dashboard path validation now reads `RESURRECTOR_ALLOWED_ROOTS` per-call instead of at import, so tests and CLI overrides take effect immediately.

---

## [0.2.1] — 2026-04-18

### What's new

Pre-launch hardening. Every export format now streams to disk (peak memory bounded regardless of topic size), CDR parsing rejects malformed buffers with a typed error instead of crashing, and the dashboard path validator defaults to a safe root.

### Core / export

- **Streaming for all formats** — Parquet, HDF5, CSV, NumPy, and Zarr now write chunk-by-chunk. Peak memory is bounded by `CHUNK_SIZE=50k` rows regardless of total topic size.
- **`TopicView.iter_chunks(chunk_size)`** — new streaming primitive returning an iterator of Polars DataFrames.
- **`TopicView.to_lazy_polars()`** — returns a `pl.LazyFrame` for filter/projection pushdown.
- **`ExportError`** — new typed exception. Per-column serialization failures are collected and surfaced instead of silently swallowed.
- **LeRobot and RLDS export formats** — new `--format lerobot` and `--format rlds` options for ML training pipelines (RT-2, OpenX, LeRobot).

### Ingest

- **`CDRParseError`** — new typed exception raised on malformed/truncated CDR messages. Inflated field counts (e.g., `n_names = 50M`) are now rejected early with a clear error instead of crashing with an opaque `struct.error` or silently truncating.
- **Bounds checks** — every `struct.unpack_from` in the CDR parser now validates offset + size ≤ buffer length before reading.

### Bridge

- WebSocket send loop now logs errors cleanly and closes the client connection on failure instead of silently exiting.
- Ring buffer warns when a consumer falls behind by >50% of buffer capacity.

### Dashboard

- Path validation defaults to `Path.home()` when `RESURRECTOR_ALLOWED_ROOTS` is unset. Previously, unset env meant any path was allowed.

### Concurrency

- `BagIndex` writes are now serialized by a shared lock; the bridge, dashboard, and scanner can safely share one index.

### Docs

- README now surfaces ROS 2 / MCAP support as the primary format in the hero section.
- Added architectural overview in `PLAN.md` and pre-launch work list in `LAUNCH_BLOCKERS.md`.

### Tests

- 164 → 202 passing (+38 new), 2 skipped.

### Fixed

- Linux CI regression: `_validate_path` now reads `RESURRECTOR_ALLOWED_ROOTS` per-call so test fixtures can override roots after module import.

---

## [0.2.0] — 2026-03-15

### What's new

First public release. Bags can be scanned, health-checked, synchronized, searched by natural language, and exported to ML formats — all without installing ROS.

### Core data engine

- **`BagFrame`** — pandas-like handle on a bag file with `.info()`, `.health_report()`, `.time_slice()`, `.sync()`, `.export()`.
- **`TopicView`** — per-topic selection with `.to_polars()`, `.to_pandas()`, `.to_numpy()`, `.iter_messages()`, `.iter_images()`.
- **Multi-stream sync** — three methods: `nearest`, `interpolate`, `sample_and_hold`.
- **Smart topic grouping** — Perception/State/Navigation/Control/Transforms/Diagnostics classifier.

### Health checks

- Automatic 0–100 quality score per bag.
- Detectors: dropped messages, time gaps, out-of-order timestamps, partial topics, message size anomalies.
- `HealthConfig` for per-robot threshold tuning.

### Ingest

- `.mcap` parsing (primary, schema-aware via `mcap-ros2-support`).
- DuckDB index at `~/.resurrector/index.db` with stale-path detection.

### Export

- Formats: Parquet, HDF5, CSV, NumPy (`.npz`), Zarr.
- Synchronization + downsampling baked in.

### Datasets

- `DatasetManager` with versioned dataset collections.
- Auto-generated `manifest.json` (SHA256), `dataset_config.json`, and per-dataset `README.md`.

### Video / image

- `sensor_msgs/Image` and `sensor_msgs/CompressedImage` parsing.
- `iter_images()` yields `(timestamp_ns, np.ndarray)`.
- MP4 video + PNG/JPEG sequence export.

### Semantic search (CLIP)

- Frame indexing at 5Hz into DuckDB.
- `resurrector search-frames "robot drops object"` with natural-language query.
- Two backends: local `sentence-transformers` (`[vision]`) or OpenAI API (`[vision-openai]`).
- Temporal clip grouping for multi-frame results.

### Resurrector Bridge

- PlotJuggler-compatible WebSocket streaming (`ws://localhost:9090/ws`).
- Playback mode: replay bags at 0.1x–20x with play/pause/seek.
- Live mode: relay ROS 2 topics via rclpy (optional `[bridge-live]` extra).

### CLI

- Commands: `scan`, `quicklook`, `info`, `health`, `list`, `export`, `diff`, `tag`, `watch`, `dataset`, `index-frames`, `search-frames`, `export-frames`, `bridge`, `dashboard`.

### Dashboard

- FastAPI + React (Vite) with Library, Explorer, Health, Compare pages.
- Server-Sent Events for real-time scan progress.

### Packaging

- PyArmor + PyInstaller builds.
- GitHub Actions: tag push → builds macOS DMG and Ubuntu DEB, attaches to draft Release.
- PyPI: `pip install rosbag-resurrector`.

---

## [0.1.0] — 2026-02-10 (internal)

Initial engineering preview. Core MCAP parsing, BagFrame prototype, basic CLI.
