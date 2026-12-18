# Walkthroughs

A walkthrough is a Playwright spec that shows a reviewer a change working in
the real dashboard. CI runs the walkthrough specs a PR adds or changes with
video on and posts the videos as one comment on the PR (see
`scripts/pr_evidence.py` and `.github/workflows/pr-evidence.yml`). They also
run with the rest of the e2e suite, so each one stays a regression test.

A PR that changes `resurrector/dashboard/app/src/` adds or changes a
walkthrough here, or says in its Evidence section:
`Walkthrough: none, because <reason>`.

## Writing one

- Import `test` and `expect` from `./fixtures`, not from `@playwright/test`.
  The fixture stamps the commit on every page, adds the caption bar, and
  saves the video when the test ends.
- One user goal per test. Name the test after it; the name is the video's
  title in the PR comment.
- `await caption('...')` before each step, in the user's words. It pauses
  about a second so a viewer can read it.
- Assert after each step on what the user should now see. A walkthrough that
  only clicks is a screen recording, not evidence.
- Show the failure path too when the change has one (an error message, an
  empty state, a refused input).
- Demo and fixture bags only (the hermetic dashboard on port 8967). Videos
  are public; never record a real bag or a path from your machine.

## Running

```bash
cd resurrector/dashboard/app
bun --bun run e2e:walkthrough            # all walkthroughs, with video
bun --bun run e2e:walkthrough -- e2e/walkthrough/library-to-health.spec.ts
```

Videos land in `walkthrough-videos/` (gitignored): one `.webm` and one
`.json` per test. To make the files the PR comment would show:

```bash
python ../../../scripts/pr_evidence.py publish --videos walkthrough-videos --sha "$(git rev-parse HEAD)"
```

That converts each clip to `walkthrough-videos/converted/*.mp4` and `*.gif`
and prints the comment instead of posting it.
