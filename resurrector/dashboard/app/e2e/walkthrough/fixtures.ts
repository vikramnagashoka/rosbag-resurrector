import { execSync } from 'node:child_process'
import { mkdirSync, writeFileSync } from 'node:fs'
import { basename, dirname, join, relative } from 'node:path'
import { test as base, expect } from '@playwright/test'

// Walkthrough fixtures: every walkthrough page shows the commit it runs and
// a caption bar, and its video is saved next to a small JSON file that
// scripts/pr_evidence.py turns into the PR's evidence comment.
//
// The overlay lives in a closed shadow root, so locators never match the
// caption or badge text and the app's own layout is untouched.

const CAPTION_PAUSE_MS = 1_200

function commitLabel(): string {
  if (process.env.RR_COMMIT_SHA) return process.env.RR_COMMIT_SHA.slice(0, 12)
  try {
    const sha = execSync('git rev-parse --short=12 HEAD', { encoding: 'utf8' }).trim()
    const dirty = execSync('git status --porcelain', { encoding: 'utf8' }).trim() !== ''
    return dirty ? `${sha}-dirty` : sha
  } catch {
    return 'unknown commit'
  }
}

const COMMIT = commitLabel()

function slug(text: string): string {
  return text.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '').slice(0, 60)
}

// Runs in the page before any app script, on every navigation.
function mountOverlay({ label }: { label: string }) {
  const w = window as unknown as { __rrCaption?: (text: string) => void }
  let captionEl: HTMLElement | null = null
  let pending: string | null = null
  try {
    pending = sessionStorage.getItem('rr-walkthrough-caption')
  } catch {
    // about:blank and sandboxed frames have no storage.
  }
  w.__rrCaption = (text: string) => {
    pending = text
    try {
      sessionStorage.setItem('rr-walkthrough-caption', text)
    } catch {
      // As above.
    }
    if (captionEl) {
      captionEl.textContent = text
      captionEl.style.display = text ? 'block' : 'none'
    }
  }
  const mount = () => {
    if (document.getElementById('rr-walkthrough-overlay')) return
    const host = document.createElement('div')
    host.id = 'rr-walkthrough-overlay'
    const root = host.attachShadow({ mode: 'closed' })
    const style = document.createElement('style')
    style.textContent = `
      div { position: fixed; z-index: 2147483647; pointer-events: none; color: #fff;
            background: rgba(17, 17, 17, 0.86); border-radius: 6px; }
      .badge { right: 8px; bottom: 8px; padding: 3px 8px; font: 12px/1.4 ui-monospace, Menlo, monospace; }
      .caption { left: 50%; top: 10px; transform: translateX(-50%); max-width: 80%; padding: 6px 14px;
                 font: 600 15px/1.4 system-ui, sans-serif; display: none; }`
    const badge = document.createElement('div')
    badge.className = 'badge'
    badge.textContent = label
    captionEl = document.createElement('div')
    captionEl.className = 'caption'
    root.append(style, badge, captionEl)
    document.documentElement.append(host)
    if (pending) w.__rrCaption?.(pending)
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', mount)
  else mount()
}

type WalkthroughFixtures = {
  /** Show a caption in the video and pause so a viewer can read it. */
  caption: (text: string) => Promise<void>
}

export const test = base.extend<WalkthroughFixtures>({
  page: async ({ page }, use, testInfo) => {
    await page.addInitScript(mountOverlay, { label: `${COMMIT} · ${testInfo.title}` })
    await use(page)
    const video = page.video()
    await page.close()
    if (!video) return
    const configDir = testInfo.config.configFile ? dirname(testInfo.config.configFile) : process.cwd()
    const outDir = process.env.RR_WALKTHROUGH_DIR ?? join(configDir, 'walkthrough-videos')
    mkdirSync(outDir, { recursive: true })
    const stem = `${basename(testInfo.file, '.spec.ts')}--${slug(testInfo.title)}`
    await video.saveAs(join(outDir, `${stem}.webm`))
    writeFileSync(
      join(outDir, `${stem}.json`),
      JSON.stringify(
        {
          spec: relative(configDir, testInfo.file),
          title: testInfo.title,
          status: testInfo.status,
          expected_status: testInfo.expectedStatus,
          retry: testInfo.retry,
          commit: COMMIT,
        },
        null,
        2,
      ),
    )
  },
  caption: async ({ page }, use) => {
    await use(async (text: string) => {
      await page.evaluate((t) => (window as unknown as { __rrCaption?: (s: string) => void }).__rrCaption?.(t), text)
      await page.waitForTimeout(CAPTION_PAUSE_MS)
    })
  },
})

export { expect }
