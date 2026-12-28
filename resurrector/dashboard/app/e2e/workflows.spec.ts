import { existsSync, readFileSync, renameSync, utimesSync } from 'node:fs'
import { join } from 'node:path'
import { test, expect } from '@playwright/test'
import { addCopies, knownBag, listBags, removeCopies } from './knownBag'

// Work that takes several steps, from the first click to what it leaves on
// disk: a dataset, a bridge, a folder that is scanned again.

let bag: { id: number; root: string }
test.beforeAll(async ({ request }) => { bag = await knownBag(request) })

for (const path of ['/n/datasets', '/classic/datasets']) {
  test(`${path}: a dataset is made, filled and exported without a terminal`, async ({ page, request }) => {
    // Would catch: "create a dataset, add bags to it and export it" ending
    // at an empty dataset and a command to run in a terminal, and a version
    // that doesn't say which bags and topics it holds.
    const name = `grasp-${path.includes('classic') ? 'classic' : 'notebook'}`
    const folder = `ds-${name}`
    await addCopies(request, bag.root, folder, ['run_a/run.mcap', 'run_b/run.mcap'])
    const out = join(bag.root, 'made', name)
    try {
      await page.goto(path)
      await page.getByRole('button', { name: 'New dataset' }).click()
      await page.getByLabel(/^Name/).fill(name)
      await page.getByRole('button', { name: 'Create', exact: true }).click()
      await page.getByRole('button', { name: new RegExp(`^${name}`) }).click()
      await page.getByRole('button', { name: 'New version' }).click()
      const form = page.getByRole('dialog', { name: `New version of ${name}` })
      await form.getByLabel('Version', { exact: true }).fill('1.0')
      const add = form.getByRole('button', { name: 'Add version' })
      await expect(add).toBeDisabled()
      await expect(form.getByText('Pick at least one bag.')).toBeVisible()
      await form.getByRole('button', { name: 'run_a/run.mcap' }).click()
      await form.getByRole('button', { name: 'run_b/run.mcap' }).click()
      const topics = form.getByRole('group', { name: 'Topics' }).getByRole('checkbox')
      await expect(topics.first()).toBeVisible()
      for (const topic of await topics.all()) await topic.uncheck()
      await expect(form.getByText('Tick at least one topic.')).toBeVisible()
      await form.getByRole('checkbox', { name: '/ramp', exact: true }).check()
      await expect(form.getByLabel('Synchronize topics')).toBeDisabled()   // one topic has nothing to line up with
      await form.getByLabel('Format').selectOption('csv')
      await form.getByLabel('Downsample (Hz)').fill('1O')
      await expect(add).toBeDisabled()
      await form.getByLabel('Downsample (Hz)').fill('10')
      await add.click()
      await expect(form).toHaveCount(0)
      const row = page.getByRole('row', { name: /^1\.0/ })
      await expect(row).toContainText('2 bags')
      await expect(row).toContainText('/ramp')
      await expect(row).toContainText('10 Hz')

      await page.getByLabel(/^Export output dir/).fill(out)
      await page.getByRole('button', { name: `Export ${name} 1.0` }).click()
      await expect(page.getByTestId('export-result')).toContainText(name)
      for (const episode of ['000_run', '001_run']) {
        const csv = join(out, name, '1.0', episode, 'ramp.csv')
        expect(existsSync(csv), csv).toBe(true)
        expect(readFileSync(csv, 'utf8').trim().split('\n').length).toBeLessThan(210)  // 2,001 at full rate
      }
      await expect(page.getByTestId('export-leftovers')).toHaveCount(0)
      await page.getByRole('button', { name: `Export ${name} 1.0` }).click()
      await expect(page.getByTestId('export-leftovers')).toHaveText('Took the place of the earlier export there.')
    } finally {
      await request.delete(`/api/datasets/${name}`)
      await removeCopies(request, bag.root, folder)
    }
  })
}

for (const path of ['/n/datasets', '/classic/datasets']) {
  test(`${path}: a point cloud is an action only when that is asked for`, async ({ page, request }) => {
    // Would catch: a version whose action is a cloud's height and width, or
    // a refusal without a way on for someone who wants just that.
    const name = `action-${path.includes('classic') ? 'classic' : 'notebook'}`
    expect((await request.post('/api/datasets', { data: { name } })).ok()).toBe(true)
    try {
      await page.goto(path)
      await page.getByRole('button', { name: new RegExp(`^${name}`) }).click()
      await page.getByRole('button', { name: 'New version' }).click()
      const form = page.getByRole('dialog', { name: `New version of ${name}` })
      // A prior upload may have the same basename as the seeded recording.
      await form.getByTitle(join(bag.root, 'scene_demo.mcap'), { exact: true }).click()
      await form.getByLabel('Format').selectOption('lerobot')
      const actions = form.getByRole('group', { name: 'Action topics' })
      const cloud = actions.getByRole('checkbox', { name: '/lidar/points' })
      await cloud.check()
      const add = form.getByRole('button', { name: 'Add version' })
      const anyway = form.getByRole('button', { name: 'Add it anyway' })
      await add.click()
      const why = form.getByRole('alert')
      await expect(why).toContainText(/isn't taken as the action: its data \(the points\) would be left out, and the action would have only height, width/)
      await expect(why).toContainText('choose a topic that has it as single numbers')
      await expect(anyway).toBeInViewport()
      await cloud.uncheck()
      await expect(why).toHaveCount(0)
      await cloud.check()
      await add.click()
      await anyway.click()
      await expect(form).toHaveCount(0)
      await expect(page.getByRole('row', { name: /^1\.0/ })).toContainText('1 bag')
    } finally {
      await request.delete(`/api/datasets/${name}`)
    }
  })
}

for (const path of ['/n/bridge', '/classic/bridge']) {
  test(`${path}: pick a bag of the library, start, stop`, async ({ page, request }) => {
    // Would catch: a path to be typed for a bag the library lists, a running
    // bridge that doesn't say what it plays, and "Bridge stopped
    // unexpectedly" two seconds after pressing Stop.
    await request.post('/api/bridge/stop')
    await page.goto(path)
    await page.getByRole('button', { name: 'known_values.mcap' }).click()
    await expect(page.getByLabel('Bag path')).toHaveValue(/known_values\.mcap$/)
    await page.getByLabel('Port').fill('9334')
    await page.getByRole('button', { name: 'Start bridge' }).click()
    try {
      await expect(page.getByText('known_values.mcap', { exact: true })).toBeVisible({ timeout: 30_000 })
      await expect(page.getByText(/ws:\/\//).first()).toBeVisible()
      const said = new Set((await page.locator('main, body').first().innerText()).match(/ws:\/\/[^\s]+/g))
      expect(said.size, [...said].join(' ')).toBe(1)
      await page.getByRole('button', { name: 'Stop', exact: true }).click()
      await expect(page.getByText('Not running')).toBeVisible()
      await page.waitForTimeout(3_000)
      await expect(page.getByText(/unexpectedly/)).toHaveCount(0)
    } finally {
      await request.post('/api/bridge/stop')
    }
  })
}

test('with a long library, bags are picked by typing', async ({ page, request }) => {
  // Would catch: 86 buttons that fill the screen before the first chart.
  const [first] = await listBags(request)
  await page.route(/\/api\/bags(\?.*)?$/, route => route.fulfill({
    json: Array.from({ length: 90 }, (_, i) => ({ ...first, id: 1000 + i, path: `/d/run_${i}.mcap`, label: `run_${i}.mcap` })),
  }))
  await page.goto('/classic/compare-runs')
  const offered = page.getByRole('button', { name: /^run_\d+\.mcap$/ })
  await expect(offered.first()).toBeVisible()
  expect(await offered.count()).toBeLessThan(12)
  await page.getByRole('searchbox').or(page.getByPlaceholder(/filter|search/i)).first().fill('run_77')
  await expect(offered).toHaveText(['run_77.mcap'])
})

test('a folder scanned again: what changed is read, a moved bag keeps its notebook', async ({ page, request }) => {
  // Would catch: a second scan as slow as the first and no word on what was
  // new; a green score for a file recorded again; and the cells of a renamed
  // bag left under its old path.
  const [stays, moves] = await addCopies(request, bag.root, 'again', ['stays.mcap', 'moves.mcap'])
  const folder = join(bag.root, 'again')
  async function scan() {
    await page.locator('.nb-new-btn').click()
    await page.getByRole('menuitem', { name: /Scan folder/ }).click()
    const form = page.locator('.nb-scan-form')
    await form.locator('.nb-scan-input').fill(folder)
    await form.locator('.nb-scan-go').click()
    return form.getByRole('status')
  }
  try {
    await page.goto(`/n/nb-bag-${moves.id}`)
    await page.getByRole('button', { name: /^\+ Statistics/ }).click()
    await expect(page.locator('.nb-cell')).toHaveCount(1)
    renameSync(moves.path, join(folder, 'renamed.mcap'))
    utimesSync(stays.path, 1, 1)
    await page.reload()
    await expect(page.locator('.nb-list-item', { hasText: 'stays' }).locator('.nb-dot')).toHaveAttribute('title', /changed since its last scan/)
    await expect(await scan()).toHaveText('Indexed 2 of 2 bags.')

    await expect(page.locator('.nb-list-item.active')).toContainText('renamed.mcap')
    await expect(page.locator('.nb-cell')).toHaveCount(1)
    await page.reload()
    await expect(page.locator('.nb-title')).toHaveText(/renamed|moves/)
    await expect(page.locator('.nb-cell')).toHaveCount(1)
    await expect(page.locator('.nb-list-item', { hasText: 'moves.mcap' })).toHaveCount(0)
    await expect(await scan()).toHaveText('Indexed 0 of 2 bags, 2 unchanged.')
  } finally {
    await removeCopies(request, bag.root, 'again')
  }
})
