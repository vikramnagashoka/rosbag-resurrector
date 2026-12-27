# Replaying the PR #55 review

Open [index.html](index.html) locally for the reasons behind the fixes. [comparison.csv](comparison.csv) records each result. The baseline is [PR #55 at e1ac14c](https://github.com/vikramnagashoka/rosbag-resurrector/commit/e1ac14c180b371659f1156597ef1c16a741fc308).

Of 36 targeted checks, 10 passed on the baseline and 36 passed on the follow-up. Several cases cover the same finding. The optional writer repeats three scenarios on disk. The checks target specific failure modes and cannot estimate a failure rate for real deployments.

## Run on fresh recordings

Install the repository's development dependencies. From the follow-up checkout, save the absolute path to these checks. Use the same path when switching your working directory to a separate baseline checkout. Each invocation should use the target checkout's Python environment.

```sh
checks="$PWD/bench/audit_55"
export PYTHONPATH="$PWD" RESURRECTOR_HOME="$(mktemp -d)"
export HF_HUB_OFFLINE=1 HF_DATASETS_OFFLINE=1
python -m pytest -q "$checks"/test_*.py --tb=short
python "$checks"/stdio.py
```

After changing checkouts, export `PYTHONPATH="$PWD"` again. The tests generate temporary ROS 2 MCAPs using the checkout's definitions and writers. They require no prior bag, hardware, credentials or model provider. The camera cases require a filesystem that exposes change time when modification time is restored. The comparison used macOS, Python 3.14 and Polars 1.42.1.

The stdio test starts a real MCP subprocess. The first reading of a four-sample counter exceeds a threshold by one after squaring. Adding a later large reading to the query must leave the event start at zero. The result should cover four readings in the full recording and three with the end set to 2.9 seconds.

## Browser checks

Run `npm run e2e:behavioural` from `resurrector/dashboard/app` after the dashboard build. The classic and notebook dialogs must preserve the operator's edits when a suggested directory arrives late. The wide-topic test selects 45 fields and checks that the first 40 charts occupy separate rows. A fixed gap previously consumed an entire row at 25 or more panels, making several signals appear on top of one another. The overview ribbon has its own chart and is excluded from this count.

## Additional checks

With LeRobot installed, run `python -m pytest -q "$checks/real_lerobot.py"`. The comparison used Python 3.12 and LeRobot 0.7.1 offline. The tests inspect the metadata written to disk. Publication tests inspect prepared files and use a fake Hub. They send no dataset to a remote service.

The 36 cases and three real writer checks are separate from the ordinary suite in `tests/`. Run `python -m pytest -q bench/audit_54/replay.py` to repeat the preceding audit's 25 scenarios. The earlier 334-claim analysis remains in [audit_54](../audit_54/). Run `python -m pytest -q -m slow tests/test_streaming_oom.py` for the memory checks. The repeated-timestamp probe here measures input consumed before first output.
