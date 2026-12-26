import { copyFileSync, mkdirSync, rmSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { knownBag } from '../knownBag'
import { test, expect } from './fixtures'

// Walkthrough: compare two recordings that share a file name, then have one
// of the files disappear.

test('compare two runs with one file name, then lose one of the files', async ({ page, request, caption }) => {
  // Would catch: two run.mcap drawn and averaged as one, a difference that
  // isn't 0 between equal recordings, a scan that shows nothing while it
  // runs, and "Loading..." for ever on a bag whose file is gone.
  const { root } = await knownBag(request)
  const folder = join(root, 'two-runs')
  const runs = ['run_a', 'run_b'].map(run => join(folder, run, 'run.mcap'))
  for (const path of runs) {
    mkdirSync(dirname(path), { recursive: true })
    copyFileSync(join(root, 'known_values.fixture'), path)
  }

  try {
    await page.goto('/classic')
    await caption('Scan a folder with two recordings, both named run.mcap')
    await page.getByRole('button', { name: '+ Scan folder' }).click()
    await page.getByPlaceholder(/^\/path\/to\/bags/).fill(folder)
    await page.getByRole('button', { name: 'Scan', exact: true }).click()
    await expect(page.getByText('run_a/run.mcap')).toBeVisible({ timeout: 15_000 })
    await expect(page.getByText('run_b/run.mcap')).toBeVisible()

    await caption('Compare runs names them by their folders')
    await page.getByRole('link', { name: 'Compare runs' }).click()
    await page.getByRole('button', { name: 'run_a/run.mcap' }).click()
    await page.getByRole('button', { name: 'run_b/run.mcap' }).click()
    await page.getByLabel('Topic').selectOption('/ramp')

    await caption('One line per run, and statistics over every message')
    const row = page.getByRole('row', { name: /run_b\/run\.mcap/ })
    await expect(row).toContainText('2,001')
    await row.scrollIntoViewIfNeeded()

    const answer = (offset: number) => page.waitForResponse(r => r.url().endsWith('/api/compare/topics')
      && r.request().postDataJSON().offsets_sec[1] === offset && !!r.request().postDataJSON().diff)
    const farthestFrom = async (value: number, response: ReturnType<typeof answer>) => {
      const { diff } = await (await response).json() as { diff: { v: (number | null)[] } }
      return Math.max(...diff.v.filter(v => v !== null).map(v => Math.abs(v! - value)))
    }
    const equal = answer(0)
    await page.getByLabel('Show diff (B − A)').check()
    expect(await farthestFrom(0, equal)).toBe(0)
    await caption('The difference, run_b minus run_a, is 0: these two are copies')

    // Key by key: the field turned the minus sign alone into 0, and sent 0.5.
    await caption('Start run_b half a second earlier: /ramp counts seconds, so now it is 0.5')
    const offset = page.getByLabel('Offset of run_b/run.mcap in seconds')
    await offset.selectText()
    await offset.pressSequentially('-0.5', { delay: 80 })
    await expect(offset).toHaveValue('-0.5')
    const shifted = answer(-0.5)
    await page.getByRole('button', { name: 'Apply offsets' }).click()
    expect(await farthestFrom(0.5, shifted)).toBeLessThan(1e-6)
    await page.getByRole('heading', { name: 'Step 3 — overlay' }).scrollIntoViewIfNeeded()

    rmSync(runs[1])
    await caption('Now run_b\'s file is deleted. The Library marks it')
    await page.getByRole('link', { name: 'Library', exact: true }).click()
    const card = page.getByRole('link', { name: /run_b\/run\.mcap/ })
    await expect(card).toContainText('File missing')

    await card.click()
    await expect(page.getByRole('alert')).toContainText('run_b/run.mcap: file missing')
    await caption('Its page says why it can\'t open, and what to do')
    await page.getByRole('link', { name: 'Go to the Library' }).click()

    await caption('Remove it from the list; no file is touched')
    page.once('dialog', d => d.accept())
    await page.getByRole('button', { name: 'Remove run_b/run.mcap from the library' }).click()
    await expect(card).toHaveCount(0)
  } finally {
    const bags = await (await request.get('/api/bags')).json() as { id: number; path: string }[]
    for (const b of bags.filter(b => b.path.includes('/two-runs/'))) await request.delete(`/api/bags/${b.id}`)
    rmSync(folder, { recursive: true, force: true })
  }
})
