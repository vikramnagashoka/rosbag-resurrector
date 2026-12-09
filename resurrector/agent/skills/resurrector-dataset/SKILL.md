---
name: resurrector-dataset
description: Turn a folder of ROS 2 bags (MCAP) into training data. Finds the bags, quality-checks them, drops bad recordings, checks that the chosen topics line up in time, and exports to LeRobot, RLDS or Parquet with Resurrector's bag tools. Use when someone wants a dataset from robot recordings.
metadata:
  resurrector-version: "0.10.0"
---

# Build a dataset from recordings

Use this when someone wants training data (LeRobot, RLDS, Parquet) from a set
of bags.

The tools are MCP tools when the `resurrector` server is connected; otherwise
run `resurrector tool <name> ...` in a shell for the same JSON. If the shell
can't find `resurrector`, look for it at `~/.local/bin/resurrector`,
`.venv/bin/resurrector` or
`/Applications/RosBag Resurrector.app/Contents/MacOS/resurrector`, or ask the
user to run `command -v resurrector` in a terminal where it works.

## Steps

1. **List the bags.** `find_bags(path)`
   (`resurrector tool find_bags --path ~/recordings`). If it says
   `scan_truncated`, narrow the path.
2. **Quality-check them.** `run_qc(path)`. Leave out bags with errors, and
   tell the user which ones and why. With a contract file from the user,
   pass `contract=` to check required topics and rates.
3. **Pick the topics.** `bag_summary(bag)` on one bag. Agree with the user on
   the observation and action topics, for example a camera and the joint
   states.
4. **Check alignment.** `sync_topics(bag, topics, anchor=<slowest topic>)` on
   one bag. `match_rate` near 1.0 means the topics line up within
   `tolerance_ms`. If it's low, say so before exporting.
5. **Export.** `export(bag, topics, format="lerobot" | "rlds" | "parquet")`.
   LeRobot needs the `[lerobot]` extra and Python 3.12+; a `missing_extra`
   error names the install command for the user.
6. **Report.** Give the output folders, bag and frame counts, and what was
   left out.

## Pitfalls

- **Exports appear only when complete.** A folder under its final name
  always holds a finished export.
- **Topics that can't be decoded stop the export.** Follow the
  `resurrector-custom-messages` skill, or pass `skip_undecodable=true` and
  say which topics were left out.
- **Long exports can hit the host's tool timeout** (`timeout_risk`). The
  error's `shell_command` runs the same export in a shell with no tool
  timeout, writing to the same folder. Run it, or give it to the user with
  `suggested_timeout_sec` and the fix the hint names.
