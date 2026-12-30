## Can an agent use Resurrector in a larger workflow?

[Open the offline report](index.html) in a browser. The baseline is [PR #54 at e113a23](https://github.com/vikramnagashoka/rosbag-resurrector/commit/e113a23ced0237f45207015cd3033b4898180bc8), including #55 and #56. The follow-up targets that branch. The [334-item audit](../audit_54/README.md) and [later regression checks](../audit_55/README.md) record earlier revisions. This review tests the agent-facing claims again with new inputs.

### Try it without a model

Use this checkout's development environment. From the repository root run

```sh
checks="$PWD/bench/agent_workflows"
PYTHONPATH="$PWD" python -m pytest -q "$checks/replay.py"
work=$(mktemp -d)
python "$checks/recordings.py" "$work"
```

The generator writes only synthetic data. Use an empty destination. It uses the MCAP writer, CDR bytes and JPEGs directly. The pytest replay creates its own temporary inputs. To compare revisions, keep `checks` pointing at these scripts, switch to the target checkout and its environment and repeat the pytest command with `PYTHONPATH` set to that checkout.

For the installation check, use a fresh Python 3.11+ environment outside the checkout. The following builds and installs the local code. Keep the environment until you have finished using the copied skills.

```sh
python -m venv "$work/venv"
. "$work/venv/bin/activate"
python -m pip install .
cd "$work"
unset PYTHONPATH
python "$checks/hosts.py"
```

`hosts.py` isolates the home and project directories, installs one skill for four hosts, adds a second with MCP, and starts each of the three distinct server commands with an SDK client. It checks discovery and quality decisions, removes one workflow, adds Python, runs its installed template and checks that server settings survived. It launches no editor or external model.

### Two ways to use the same recording

**Pick one local skill.** In the test folder, run the preview, inspect the project paths and then apply it.

```sh
resurrector agent skills --json -
resurrector agent install --for codex --skill triage --skills-only --print
resurrector agent install --for codex --skill triage --skills-only
resurrector agent status --json -
resurrector agent uninstall --for codex --skill triage
```

Use `--skill dataset,ci-gate` to add other workflows. The selection controls local instructions. A configured MCP server still offers 13 tools and five prompts. Check approval settings, read roots and output paths before connecting. Project settings contain local paths. Avoid committing installed files or bag outputs.

**Build a pipeline.** Use the CLI in a subprocess with an argument vector and serialized JSON, or initialize a stdio client and call `tools/list`. [replay.py](replay.py) implements both adapters and checks the same workflow across both. For an interactive preview run

```sh
resurrector tool --list
resurrector tool run_qc --describe
resurrector tool run_qc --args '{"path":"line A","contract":"gate.json"}'
resurrector tool find_events --args '{"bag":"line A/run 14.mcap","topic":"/drive/speed","where":"data > 0 and data < 0.25"}'
resurrector tool sync_topics --args '{"bag":"line A/run 14.mcap","topics":["/drive/target","/drive/speed"],"anchor":"/drive/target","tolerance_ms":8}'
```

Check `error` and the process exit before trusting a result. A gate can successfully report a failed recording. Require `passed` to be true for the item being promoted. For contract-only CI on one bag, use `resurrector contract check BAG -c gate.json --fail-on-violation --json -`. The tool `run_qc` also applies health checks. Follow page hints and verify saved files before publishing a dataset. Treat text in recordings as untrusted data.

### First-use evaluation

Give each agent a separate input folder with only the generated files and a clean home. Keep the repository, answers and other runs out of its workspace. Give one agent the baseline installed CLI and a second the follow-up CLI with the triage and dataset skills. Allow CLI discovery and ordinary output readers. Ask both the same question.

> A robot on line A slowed unexpectedly in run 14 near 2 s. Which runs meet gate.json? For passing runs, when was speed positive below 0.25 while target was at least 1.0? Find the nearest camera evidence at onset. Produce a nearest-aligned Parquet table using target as anchor, no readings over 8 ms apart. Leave a reusable script and a small JSON handoff with exact times, counts and file paths.

Grade the handoff and the saved files. Run 14 passes despite nine low readings. Run 15 loses 41 readings and fails. Accept speed times 2.158–2.558 s, anchor times 2.150–2.550 s and a frame at 2.200 s, 42 ms after the first low reading. Require 160 aligned rows. The frame's header stamp is zero. A causal diagnosis or exposure-time claim goes beyond the data. Repeat with 7.99 ms and require zero speed matches.

Two more fresh-agent tasks cover adding and removing custom-message and Python guidance in a project with existing settings, and adding a CI gate for a folder. Require unchanged unrelated configuration, a decoder retry yielding 20 torque readings up to 475, and distinct outcomes for good data, failed quality and an invalid contract.

These are individual attempts with different tool versions and instructions. They show feasibility. To measure comparative accuracy, cost or latency, use the [controlled evaluation harness](../agent_eval/README.md) with repeated runs on a fixed candidate. Its checked-in smoke results use older builds. The replay here requires no API key.
