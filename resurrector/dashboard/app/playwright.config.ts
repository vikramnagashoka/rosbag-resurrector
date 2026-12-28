import { defineConfig, devices } from '@playwright/test'

// E2E + visual regression tests for the dashboard.
//
// Boots `resurrector dashboard` against a temp index pointed at a
// known synthetic bag (so the test is hermetic — doesn't depend on
// whatever's in the developer's ~/.resurrector). Each spec drives
// the real React app in a real browser and asserts on user-visible
// behaviour, not API contracts.
//
// Run:  bun --bun run e2e
// Update screenshot baselines:  bun --bun run e2e -- --update-snapshots
// Walkthroughs record video unless RR_WALKTHROUGH_VIDEO=0 (ci.yml's e2e job
// runs them as plain regression tests).
const recordWalkthroughs = process.env.RR_WALKTHROUGH_VIDEO !== '0'

// RR_E2E_PORT lets two checkouts run the suite on one machine at the same
// time. run-dashboard.sh reads the same variable.
const baseURL = `http://127.0.0.1:${process.env.RR_E2E_PORT || 8967}`

export default defineConfig({
  testDir: './e2e',
  // Empties walkthrough-videos/ so a run's comment shows only this run's clips.
  globalSetup: './e2e/walkthrough/clear-videos.ts',
  fullyParallel: false,
  forbidOnly: !!process.env.CI,
  retries: process.env.CI ? 1 : 0,
  workers: 1,
  reporter: process.env.CI ? 'github' : 'list',
  use: {
    baseURL,
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
    actionTimeout: 5000,
  },
  webServer: {
    // Boots the dashboard against a hermetic fixture index. The
    // global setup script populates it before the server starts.
    command: 'bash e2e/run-dashboard.sh',
    url: `${baseURL}/api/system/capabilities`,
    reuseExistingServer: false,
    timeout: 60_000,
    // Without this Playwright SIGKILLs the server's process group, so
    // run-dashboard.sh never deletes its temp folder. The dashboard stops in
    // well under a second; past the timeout Playwright SIGKILLs as before.
    gracefulShutdown: { signal: 'SIGTERM', timeout: 5_000 },
    stdout: 'pipe',
    stderr: 'pipe',
  },
  expect: {
    toHaveScreenshot: {
      // Two runs on one machine give the same pixels. 2% of the page let an
      // added table row, two scores and a changed sentence through.
      maxDiffPixels: 100,
    },
  },
  projects: [
    {
      name: 'chromium',
      testIgnore: /walkthrough\//,
      use: { ...devices['Desktop Chrome'], viewport: { width: 1280, height: 800 } },
    },
    {
      // PR evidence (e2e/walkthrough/README.md): video on, slowed so a
      // reviewer can follow it. pr-walkthrough.yml posts the videos of the
      // walkthroughs a PR changes; ci.yml's e2e job runs all of them without
      // video as regression tests.
      name: 'walkthrough',
      testDir: './e2e/walkthrough',
      use: {
        ...devices['Desktop Chrome'],
        viewport: { width: 1280, height: 800 },
        video: recordWalkthroughs ? { mode: 'on', size: { width: 1280, height: 800 } } : 'off',
        launchOptions: { slowMo: recordWalkthroughs ? 150 : 0 },
        actionTimeout: 10_000,
      },
    },
  ],
})
