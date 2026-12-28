import { test, expect, type Page } from '@playwright/test'
import { addCopies, knownBag, removeCopies, withBag, type Indexed } from './knownBag'

// Coming back to a page: after a reload, with Back, and from a terminal that
// added a bag meanwhile. And what a cell or a scene opens on the first time.

let bag: { id: number; root: string }
test.beforeAll(async ({ request }) => { bag = await knownBag(request) })

const cameBack = (page: Page) => page.evaluate(() => { window.dispatchEvent(new Event('focus')) })
// The page's setup is written to its history entry at most every 0.35 s.
const written = (page: Page, what: string) => expect.poll(() => page.evaluate(() => JSON.stringify(history.state))).toContain(what)
const FOLDER = 'returned'

test('a bag scanned elsewhere is there when the page is back in front', async ({ page, request }) => {
  // Would catch: a page that has to be reloaded after `resurrector scan`.
  test.slow()
  for (const path of ['/classic', '/n', '/n/library', '/classic/compare', '/classic/compare-runs', '/classic/bridge', '/n/bridge']) {
    await page.goto(path)
    await expect(page.locator('body'), path).toContainText('scene_demo')
    await addCopies(request, bag.root, FOLDER, ['late_bag.mcap'])
    try {
      await expect(page.locator('body'), path).not.toContainText('late_bag')
      await cameBack(page)
      await expect(page.locator('body'), path).toContainText('late_bag')
    } finally {
      await removeCopies(request, bag.root, FOLDER)
    }
  }
})

for (const path of ['/classic', '/n/library']) {
  test(`${path}: Back from a bag shows what the search found`, async ({ page }) => {
    // Would catch: the whole library again, and the search typed a second time.
    await page.goto(path)
    const search = page.getByLabel('Search bags')
    await search.fill('known_values')
    await search.press('Enter')
    await expect(page.locator('main')).not.toContainText('scene_demo.mcap')
    await page.locator('main').getByText('known_values.mcap').first().click()
    await expect(search).toHaveCount(0)   // the bag's page is drawn
    await page.goBack()
    await expect(search).toHaveValue('known_values')
    await expect(page.locator('main')).toContainText('known_values.mcap')
    await expect(page.locator('main')).not.toContainText('scene_demo.mcap')
  })
}

test.describe('two runs compared', () => {
  let runs: Indexed[]
  test.beforeAll(async ({ request }) => {
    runs = await addCopies(request, bag.root, FOLDER, ['rosbag2_2026_12_25-10_11_12_0.mcap', 'rosbag2_2026_12_25-10_31_40_0.mcap'])
  })
  test.afterAll(async ({ request }) => removeCopies(request, bag.root, FOLDER))
  const zoom = (page: Page): Promise<number[]> => page.evaluate(
    () => (document.querySelector('.js-plotly-plot') as any)._fullLayout.xaxis.range.map(Number))

  test('Compare is the same after a reload, and fits a phone', async ({ page }) => {
    // Would catch: both menus empty again, and long names 140 px past the screen.
    await page.setViewportSize({ width: 375, height: 800 })
    await page.goto('/classic/compare')
    await page.getByLabel('First bag').selectOption({ label: runs[0].label })
    await page.getByLabel('Second bag').selectOption({ label: runs[1].label })
    await expect(page.getByText(/Shared Topics/)).toBeVisible()
    await page.reload()
    await expect(page.getByLabel('First bag')).toHaveValue(String(runs[0].id))
    await expect(page.getByText(/Shared Topics/)).toBeVisible()
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBe(0)
  })

  test('Compare runs: an offset keeps the zoom, and a reload keeps the rest', async ({ page }) => {
    // Would catch: the chart jumping back to the whole run at each step of
    // the slider that lines up one moment, and 10,001 messages a line drawn
    // as 2,000 points without a word.
    await page.goto('/classic/compare-runs')
    for (const run of runs) await page.getByRole('button', { name: run.label, exact: true }).click()
    await page.getByLabel('Topic').selectOption('/spiky')
    await expect(page.getByText(/^20,002 messages, drawn as [\d,]+ points \(lows and highs\)$/)).toBeVisible()
    const box = (await page.locator('.js-plotly-plot .nsewdrag').first().boundingBox())!
    await page.mouse.move(box.x + box.width * 0.3, box.y + box.height / 2)
    await page.mouse.down()
    await page.mouse.move(box.x + box.width * 0.5, box.y + box.height / 2, { steps: 6 })
    await page.mouse.up()
    await expect.poll(async () => { const [a, b] = await zoom(page); return b - a }).toBeLessThan(6)
    const [a, b] = await zoom(page)
    const offset = page.getByLabel(`Offset of ${runs[1].label}, slider`)
    await offset.focus()
    await offset.press('ArrowRight')
    await page.getByRole('button', { name: 'Apply offsets' }).click()
    await expect(page).toHaveURL(/offsets=/)
    expect((await zoom(page)).map(x => Math.round(x * 100))).toEqual([a, b].map(x => Math.round(x * 100)))
    const typed = page.getByLabel(`Offset of ${runs[1].label} in seconds`), moved = await typed.inputValue()
    expect(Number(moved)).toBeGreaterThan(0)
    await page.reload()
    await expect(page.getByLabel('Topic')).toHaveValue('/spiky')
    await expect(typed).toHaveValue(moved)
    await expect(page.getByText(/^20,002 messages, drawn as/)).toBeVisible()
  })

  test('a Compare cell says that it draws lows and highs', async ({ page }) => {
    await page.goto(`/n/nb-bag-${runs[0].id}`)
    const input = page.locator('.nb-cmd-input')
    await input.fill('compare(bf["/spiky"], bags)')
    await input.press('Enter')
    await expect(page.locator('.nb-cell').last()).toContainText(/messages, drawn as [\d,]+ points \(lows and highs\)/)
  })
})

test('the Explorer is set up as before after a reload', async ({ page, request }) => {
  // Would catch: a scene or a sync table picked again after every reload,
  // and a derived series gone.
  await withBag(request, bag.root, 'quiet_first', 'quiet_first', async ({ id }) => {
    await page.goto(`/classic/bag/${id}?topic=/b_cloud`)
    await page.getByRole('button', { name: /^scene$/i }).click()
    const points = page.getByLabel(/max points/i)
    // It opened on the cloud that has messages, thinned.
    await expect(page.getByText(/5,000 of 30,000 pts, recorded at/)).toBeVisible({ timeout: 15_000 })
    await points.selectOption('25000')   // every second one
    await expect(page.getByText(/15,000 of 30,000 pts/)).toBeVisible()
    await written(page, '25000')
    await page.reload()
    await expect(page.getByText(/15,000 of 30,000 pts/)).toBeVisible({ timeout: 15_000 })
    await expect(points).toHaveValue('25000')

    // The first thing changed on a page, with no tab picked before it.
    await page.goto(`/classic/bag/${id}?topic=/wide`)
    const lines = page.getByRole('group', { name: 'Lines shown' }), on = lines.locator('[aria-pressed=true]')
    await expect(on).toHaveCount(12)
    await on.first().click()
    await expect(on).toHaveCount(11)
    await written(page, 'shown')
    await page.reload()
    await expect(on).toHaveCount(11)
  })
  await page.goto(`/classic/bag/${bag.id}?topic=/ramp`)
  await page.getByRole('button', { name: /^sync$/i }).click()
  for (const topic of ['/ramp', '/fall']) await page.getByRole('checkbox', { name: topic, exact: true }).check()
  await page.getByRole('combobox', { name: /method/i }).selectOption('interpolate')
  await written(page, 'interpolate')
  await page.reload()
  await expect(page.getByRole('checkbox', { name: '/fall', exact: true })).toBeChecked()
  await expect(page.getByRole('combobox', { name: /method/i })).toHaveValue('interpolate')
})

test('cells and scenes open on a topic that has messages', async ({ page, request }) => {
  // Would catch: "/a_cam has no messages in this bag." from the first click
  // on Camera frames, beside a camera that has some.
  // The 33 individual selections below each redraw up to 40 Plotly charts.
  test.slow()
  await withBag(request, bag.root, 'quiet_first', 'quiet_first', async ({ id }) => {
    await page.goto(`/n/nb-bag-${id}`)
    await page.locator('.nb-chip', { hasText: 'Camera frames' }).click()
    await expect(page.locator('.nb-cell').last()).toContainText('/b_cam')
    await page.locator('.nb-chip', { hasText: '3D scene' }).click()
    await expect(page.locator('.nb-scene-caption')).toContainText(/[\d,]+ of 30,000 pts/, { timeout: 15_000 })
    await expect(page.getByText('no messages in this bag')).toHaveCount(0)

    // Every one of 45 fields: forty charts, and a line that says so.
    await page.goto(`/classic/bag/${id}?topic=/wide`)
    const off = page.getByRole('group', { name: 'Lines shown' }).locator('[aria-pressed=false]')
    await expect(off).toHaveCount(33)
    for (let left = 33; left > 0; left--) await off.first().click()
    await expect(page.getByText('Charts for the first 40 of the 45 names picked above.')).toBeVisible()
    // Each chart needs its own row. Invalid axis domains put all 40 on top of one another.
    const chart = page.locator('.js-plotly-plot:has([data-subplot="xy40"])') // exclude the density ribbon
    await expect.poll(() => chart.locator('.nsewdrag').evaluateAll(
      rows => new Set(rows.map(row => row.getBoundingClientRect().top)).size)).toBe(40)
  })
})

test('the rail’s + menu and a folder’s name by keyboard', async ({ page }) => {
  // Would catch: a menu that Escape leaves open, and a folder only a double
  // click can rename.
  await page.goto('/n')
  const add = page.locator('.nb-new-btn'), menu = page.locator('.nb-add-menu')
  await add.focus()
  await add.press('Enter')
  await expect(menu.getByRole('menuitem').first()).toBeFocused()
  await page.keyboard.press('ArrowDown')
  await expect(menu.getByRole('menuitem').nth(1)).toBeFocused()
  await page.keyboard.press('Escape')
  await expect(menu).toHaveCount(0)
  await expect(add).toBeFocused()
  await add.press('Enter')
  await menu.getByRole('menuitem', { name: /New folder/ }).press('Enter')
  await page.locator('.nb-folder-rename').fill('Field tests')
  await page.keyboard.press('Enter')
  await page.getByRole('button', { name: 'Rename folder Field tests' }).press('Enter')
  await page.locator('.nb-folder-rename').fill('Lab')
  await page.keyboard.press('Enter')
  await page.locator('.nb-folder-toggle', { hasText: 'Lab' }).press('F2')
  await expect(page.locator('.nb-folder-rename')).toHaveValue('Lab')
})
