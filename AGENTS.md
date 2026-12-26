# Working in this repo

For anyone changing this code, people and coding agents alike.

**Less talk, more good code.** The work is the code and the checks behind it. Everything written about it is short and says what was run and what came out.

## Fixing a bug

1. Reproduce it. Keep the command and its output.
2. Name the general mistake, not the case. "The kept result isn't dropped when the file changes", not "health_check returned 100".
3. Look for the same mistake everywhere else before you call it fixed, and run each place. Go through: the CLI commands, the Python API, the agent tools, the dashboard, the bridge, every export format, eager and streaming paths, one file and a rosbag2 folder, both directions (good to bad and bad to good), values exactly on a limit, empty, late, NaN and past 2^53.
4. Fix it once, in code that all of those places call. A second copy of the logic is the next bug.
5. Add a test over all of the places. It has to fail on the old code: run it there.
6. In the PR, list the places you ran and what each gave.

## Limits

- What the docs, `--help` and docstrings say works has to work, or say plainly why it can't.
- Nobody accepts a known fault on their own. If you leave one, say what happens today, what fixing it would cost, and ask the maintainer.
- Wrong numbers, lost data and a leaked path are never minor.

## Writing about it

- PR and commit titles say what is different, in plain words. No "every", "all", "fully" or "never" unless a check covers exactly that.
- Counts come from a command you ran on this commit, with the failures and skips.
- When you were wrong earlier, say so in the same place.

## Reviews

A review covers the whole feature, not only the diff, and includes someone or something that hasn't seen the author's conclusions. A fix made during a review gets step 3 as well.

## Memory and output bounds

Memory is bounded by a chunk size, not by the size of a bag, topic or export; an agent tool's output is bounded too. A new path that reads messages needs a case in `tests/test_streaming_oom.py`.

## Running the checks

```bash
pip install -e ".[dev]"
pytest tests/ --ignore=tests/test_vision.py
pip install ruff==0.17.8 && ruff check
cd resurrector/dashboard/app && npm ci && npm test && npm run build
npx playwright install chromium && npm run e2e
```

`pytest -m slow` runs the memory tests; the last line runs the dashboard in a browser.

Pull requests follow `.github/pull_request_template.md`.
