# Walkthroughs

A walkthrough is a Playwright spec that shows a reviewer a change working in
the real dashboard. CI runs the walkthrough specs a PR adds or changes with
video on and posts them as one comment on the PR: a GIF inline and a link to
the mp4. Every walkthrough also runs in CI's e2e job on each push, without
video (`RR_WALKTHROUGH_VIDEO=0`), so each one stays a regression test.

How the videos get there, in two workflows so the job that runs a PR's code
can't write anything:

1. `.github/workflows/pr-walkthrough.yml` records the PR's walkthroughs and
   runs `scripts/pr_evidence.py prepare`: an mp4, a GIF and a
   `manifest.json`, uploaded as the `walkthrough` artifact. Read-only token,
   no secrets.
2. `.github/workflows/pr-walkthrough-publish.yml` runs after it from main's
   code. `pr_evidence.py publish` checks the artifact as untrusted data,
   uploads the files to the `walkthroughs` pre-release with the workflow's
   own token, and posts or updates the comment. Each push replaces that PR's
   files. GitHub only runs this one from the default branch, so a change to
   it takes effect once it's merged.

Fork PRs get videos the same way. No secrets are involved anywhere.

A PR that changes `resurrector/dashboard/app/src/` adds or changes a
walkthrough here, or says in its Evidence section:
`Walkthrough: none, because <reason>`.

## Writing one

- Name the file in lowercase letters, digits and dashes (`help-card.spec.ts`):
  CI passes spec paths to Playwright as patterns, and the Evidence check
  refuses other names.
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

Each run empties `walkthrough-videos/` (gitignored) and saves one `.webm`
and one `.json` per test. To make the files the PR comment would show
(needs ffmpeg):

```bash
python3 ../../../scripts/pr_evidence.py prepare --videos walkthrough-videos --out walkthrough-videos/prepared
```

That writes each clip's `.mp4` and `.gif` and a `manifest.json` to
`walkthrough-videos/prepared/`, the same folder CI hands to `publish`.

`RR_WALKTHROUGH_VIDEO=0` runs them fast, without video, as CI's e2e job does.
