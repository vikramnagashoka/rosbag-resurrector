import { rmSync } from 'node:fs'
import { dirname, join } from 'node:path'
import type { FullConfig } from '@playwright/test'

// Playwright globalSetup: start each run with an empty walkthrough-videos/
// (the folder fixtures.ts saves clips to, next to playwright.config.ts), so
// publishing a run's clips never picks up an older run's.
export default function clearVideos(config: FullConfig) {
  const configDir = config.configFile ? dirname(config.configFile) : process.cwd()
  rmSync(join(configDir, 'walkthrough-videos'), { recursive: true, force: true })
}
