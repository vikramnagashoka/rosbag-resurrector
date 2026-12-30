# Robotics review of PR #54

Open [index.html](index.html) from a local checkout. The offline report covers all 334 original finding IDs, the 15 independent fixes and their checks. Filter by area or evidence level, then **Save CSV** to export the visible rows. The embedded JSON in the `data` element is the full inventory.

The inventory uses the original ID, severity and issue title from the audit behind [#54](https://github.com/vikramnagashoka/rosbag-resurrector/pull/54). The assessments are new. Each row points to a primary test or source file. A shared defect can have several IDs. Tests involving a simulated device or service establish only the behavior described in the assessment.

| Evidence | Original IDs |
| --- | ---: |
| Passing assertions on `ec75c56` | 276 |
| Source or documentation inspection | 20 |
| Partial verification or limitations | 30 |
| Additional case fixed on `46edb6d` | 8 |

## Reproduce the independent check

Use a development installation with the dashboard and test dependencies. Run from the repository root. The tests generate ROS 2 MCAP recordings in temporary directories, including a sparse motor trace with 100,002 messages. No existing recordings, network credentials or ROS graph are needed.

```sh
replay="$PWD/bench/audit_54/replay.py"
PYTHONPATH="$PWD" python -m pytest -q "$replay"
```

To compare, keep the same absolute path to `replay.py`, change to a second checkout at `ec75c56e618e1f11334d56053ac91691a2a67da7`, and repeat the second line with that checkout's dependencies. Subprocesses inherit `PYTHONPATH`. The pinned base passed 8 and failed 17. The follow-up passed all 25. The same-stat replacement tests require a filesystem that can preserve modification timestamps.

## Broader coverage

The regular suite includes the permanent regressions. The following runs overlap and should be reported separately.

```sh
python -m pytest tests/ -q
python -m pytest -m slow tests/test_streaming_oom.py tests/test_hdf5_memory.py
python -m pytest tests/test_lerobot_export.py tests/test_export_lerobot_columns.py tests/test_images.py tests/test_ros1.py tests/test_convert.py tests/test_frame_search.py tests/test_dataset.py tests/test_publish.py
python -m pytest tests/test_rlds_export.py tests/test_export_ml.py tests/test_rlds_capability.py
cd resurrector/dashboard/app
npm ci
npm run build
npm test
npm run e2e:behavioural
```

Use a Python 3.12 environment with the corresponding reader extras for the optional suites and install Playwright Chromium for the browser checks. The separate scripted CLI and MCP trials use the robotics scenarios from [#53](https://github.com/vikramnagashoka/rosbag-resurrector/pull/53). This branch does not depend on that PR.
