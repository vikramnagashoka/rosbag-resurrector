import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { test, expect, type Locator, type Page } from '@playwright/test'
import { axeFindings } from './axe'
import { knownBag } from './knownBag'

// What the notebook and the classic Explorer show, checked against a bag
// whose values say when they were recorded (knownBag.ts): /ramp and
// /late_ramp hold their own time in seconds, and /late_ramp starts at 8 s.

let bag: { id: number; root: string }
test.beforeAll(async ({ request }) => { bag = await knownBag(request) })

async function openNotebook(page: Page) {
  await page.goto(`/n/nb-bag-${bag.id}`)
  await expect(page.locator('.nb-title')).toHaveText('known_values', { timeout: 10_000 })
}

// Type a command into the bar and run it; returns the cell it adds.
async function run(page: Page, command: string): Promise<Locator> {
  const cells = page.locator('.nb-cell'), input = page.locator('.nb-cmd-input')
  await expect(input).toBeVisible()
  const before = await cells.count()
  await input.fill(command)
  await input.press('Enter')
  await expect(cells).toHaveCount(before + 1)
  return cells.nth(before)
}

// Whether a field is too narrow for its text.
const cutOff = (field: Locator) => field.evaluate((e: HTMLInputElement) => e.scrollWidth > e.clientWidth)

async function dragOver(page: Page, target: Locator, from: number, to: number) {
  await target.scrollIntoViewIfNeeded()
  const box = (await target.boundingBox())!
  const y = box.y + box.height / 2
  await page.mouse.move(box.x + box.width * from, y)
  await page.mouse.down()
  await page.mouse.move(box.x + box.width * to, y, { steps: 8 })
  await page.mouse.up()
}

const REJECTED = 'No AI summary: Anthropic didn\'t accept the API key. Check ANTHROPIC_API_KEY.'
const SENT = 'Written by a Claude model from the evidence below, sent to Anthropic’s API.'

// The dashboard's own answer, with the outcome of the AI summary replaced.
async function answerExplain(page: Page, outcome: { source: string; note: string | null }) {
  await page.unroute(/\/explain\?/)
  await page.route(/\/explain\?/, async route => {
    const answer = await (await route.fetch()).json()
    await route.fulfill({ json: { ...answer, ...outcome } })
  })
}

const numbersIn = (text: string) => (text.match(/\d+(\.\d+)?/g) ?? []).map(Number)

test.describe('notebook: the bag’s time axis', () => {
  test('brushing a topic that starts late gives the same window everywhere', async ({ page }) => {
    // Would catch: the header, the readout, Explain and Export range each
    // naming a different window, all of them wrong, for a topic that starts
    // at 8 s of 20 (12-14.4 s instead of 14-15.2 s).
    await openNotebook(page)
    const cell = await run(page, 'bf["/late_ramp"].plot()')
    await expect(cell.locator('.nb-chart-xaxis')).toHaveText('8.0s11.0s14.0s17.0s20.0s', { timeout: 10_000 })

    await dragOver(page, cell.locator('.nb-chart-wrap'), 0.5, 0.6)
    const [from, to] = numbersIn(await cell.locator('.nb-sel-readout').innerText())
    expect(Math.abs(from - 14)).toBeLessThan(0.05)
    expect(Math.abs(to - 15.2)).toBeLessThan(0.05)
    await expect(cell.locator('.nb-cell-cmd')).toHaveText(`bf["/late_ramp"].select(${from}, ${to})`)

    const explained = page.waitForResponse(/\/explain\?/)
    await cell.getByRole('button', { name: /Explain/ }).click()
    const { evidence } = await (await explained).json()
    expect([evidence.window.start_sec, evidence.window.end_sec]).toEqual([from, to])
    const late = evidence.topics.find((t: { topic: string }) => t.topic === '/late_ramp')
    expect(Math.abs(late.count_in_window - (to - from) * 100)).toBeLessThan(2)

    await page.evaluate(() => { window.open = (url => { (window as any).opened = url; return null }) as typeof window.open })
    await cell.getByRole('button', { name: 'Export range' }).click()
    expect(await page.evaluate(() => (window as any).opened)).toContain(`start_sec=${from}&end_sec=${to}`)

    // The readout under the cursor is the value itself: it equals its time.
    const box = (await cell.locator('.nb-chart-wrap').boundingBox())!
    await page.mouse.move(box.x + box.width * 0.25, box.y + 40)
    await expect(cell.locator('.nb-legend-val')).toHaveText(/\d/)
    const [value] = numbersIn(await cell.locator('.nb-legend-val').innerText())
    const [cursor] = numbersIn(await cell.locator('.nb-cursor-readout').innerText())
    expect(Math.abs(value - cursor)).toBeLessThan(0.02)
    expect(Math.abs(cursor - 11)).toBeLessThan(0.05)
  })

  test('the value at the cursor is the one recorded there, not a drawn low or high', async ({ page }) => {
    // Would catch: the nearest drawn point's value under the cursor, up to
    // half a bucket away: 0.37 for a sine that was at -0.19.
    await openNotebook(page)
    const cell = await run(page, 'bf["/ramp"].plot()')
    await expect(cell.locator('.nb-plot-meta')).toContainText('lows and highs', { timeout: 10_000 })
    const value = cell.locator('.nb-legend-val')
    const box = (await cell.locator('.nb-chart-wrap').boundingBox())!
    const asked: string[] = []
    page.on('request', r => { if (r.url().includes('/value?')) asked.push(r.url()) })
    for (const at of [0.1005, 0.2, 0.3333, 0.413, 0.613, 0.7785, 0.9]) {
      await page.mouse.move(box.x + box.width * at, box.y + 40)
      await expect(value).toHaveText(/\d/)
      const [cursor] = numbersIn(await cell.locator('.nb-cursor-readout').innerText())
      // A message every 10 ms, and both numbers rounded.
      expect(Math.abs(numbersIn(await value.innerText())[0] - cursor)).toBeLessThan(0.011)
    }
    // One request for each place it rested, none for the way there.
    await page.mouse.move(box.x + box.width * 0.1, box.y + 40, { steps: 40 })
    await expect(value).toHaveText(/\d/)
    expect(asked.length).toBeLessThan(12)
  })

  test('an AI summary that failed says why, and one that worked says what was sent', async ({ page }) => {
    // Would catch: a rejected API key that looks like "no AI set up": the
    // rule-based text with nothing about the key.
    await openNotebook(page)
    const cell = await run(page, 'bf["/ramp"].plot()')
    await expect(cell.locator('.nb-chart')).toBeVisible({ timeout: 10_000 })
    await dragOver(page, cell.locator('.nb-chart-wrap'), 0.5, 0.6)

    const explain = cell.getByRole('button', { name: /Explain/ })
    await explain.click()
    await expect(cell.locator('.nb-explain-body')).toContainText('messages were recorded')
    await expect(cell.locator('.nb-explain-note')).toHaveCount(0)   // nothing went wrong: no note

    await answerExplain(page, { source: 'rule_based', note: REJECTED })
    await explain.click()
    await expect(cell.locator('.nb-explain-note')).toHaveText(`${REJECTED} This is the rule-based summary.`)
    await expect(cell.locator('.nb-explain-badge')).toHaveText('rule-based')

    await answerExplain(page, { source: 'llm', note: null })
    await explain.click()
    await expect(cell.locator('.nb-explain-note')).toHaveText(SENT)
    await expect(cell.locator('.nb-explain-badge')).toHaveText('AI narrative')
  })

  test('the camera follows the cursor by recording time', async ({ page }) => {
    // Would catch: the frame picked by fraction of the plot under the mouse,
    // which is another moment when that topic starts late.
    await openNotebook(page)
    const plot = await run(page, 'bf["/late_ramp"].plot()')
    const camera = await run(page, 'bf["/cam_b"].frame(0)')
    const box = await plot.locator('.nb-chart-wrap').boundingBox()
    await page.mouse.move(box!.x + box!.width * 0.5, box!.y + 40)
    // 1 Hz frames: the one at 14 s is number 14.
    await expect(camera.locator('.nb-image-follow')).toHaveText(/frame 14 \/ 19 at 14\.00s/)
  })
})

test.describe('notebook: what was recorded', () => {
  test('statistics cover every message', async ({ page }) => {
    // Would catch: mean and sigma of the plot's min/max points (50.00 and
    // 50.00) shown as the topic's statistics.
    await openNotebook(page)
    const cell = await run(page, 'bf["/spiky"].stats()')
    await expect(cell.locator('tbody tr')).toHaveText(/data\s*10,001\s*0\s*2\.500\s*100\s*15\.61/)
    await expect(cell.locator('.nb-table-foot')).toContainText('From all 10,001 messages')
  })

  test('missing values are gaps, and a field that appears later is there', async ({ page }) => {
    // Would catch: NaN drawn as 0, and a third joint left out because the
    // first message had two.
    await openNotebook(page)
    const nan = await run(page, 'bf["/with_nan"].plot()')
    await expect(nan.locator('.nb-chart polyline').first()).toBeAttached({ timeout: 10_000 })
    const firstX = numbersIn((await nan.locator('.nb-chart polyline').first().getAttribute('points'))!)[0]
    expect(firstX).toBeGreaterThan(95)   // NaN until 2 of 20 s: the first tenth of 1000 is empty
    const joints = await run(page, 'bf["/joints_grow"].plot()')
    await expect(joints.getByRole('button', { name: /position\.2/ })).toBeVisible({ timeout: 10_000 })
  })

  test('header stamps start hidden, and names hide and show their line', async ({ page }) => {
    // Would catch: header.stamp_sec (1.6e9) on the shared axis, flattening
    // every signal, with no way to turn it off.
    await openNotebook(page)
    const cell = await run(page, 'bf["/joints_grow"].plot()')
    const line = (name: string) => cell.locator(`[data-series="${name}"]`)
    await expect(line('position.0')).toBeAttached({ timeout: 10_000 })
    await expect(line('header.stamp_sec')).toHaveCount(0)
    await cell.getByRole('button', { name: 'header.stamp_sec' }).click()
    await expect(line('header.stamp_sec')).toBeAttached()
    await cell.getByRole('button', { name: /^position\.0/ }).click()
    await expect(line('position.0')).toHaveCount(0)
    await cell.getByRole('button', { name: 'Default' }).click()
    await expect(line('header.stamp_sec')).toHaveCount(0)
    await expect(line('position.0')).toBeAttached()
  })

  test('a field with no column is named under the plot', async ({ page }) => {
    // Would catch: a laser scan's ranges missing without a word.
    await openNotebook(page)
    const cell = await run(page, 'bf["/wide"].plot()')
    await expect(cell).toContainText('Not plotted: data (200 numbers).', { timeout: 10_000 })
  })

  test('compare starts with a bag that has the topic, and says which others don’t', async ({ page, request }) => {
    // Would catch: a new Compare cell opening on "Bag '...' does not contain
    // topic '...'", and a topic list that offers what the bags don't share.
    const bags = await (await request.get('/api/bags')).json() as { id: number; path: string; label: string }[]
    const paths = ['/undecodable_demo.mcap', '/known_values.mcap', '/scene_run_b.mcap', '/scene_demo.mcap']
    const ids = paths.map(p => bags.find(b => b.path.endsWith(p))!.id)
    // Bags without the topic first in the list, as in a library of mixed recordings.
    await page.route(/\/api\/bags(\?.*)?$/, async route => {
      const all = await (await route.fetch()).json() as { id: number }[]
      await route.fulfill({ json: ids.map(id => all.find(b => b.id === id)) })
    })
    await page.goto(`/n/nb-bag-${ids[3]}`)
    await page.locator('.nb-chip', { hasText: 'Compare bags' }).click()
    const cell = page.locator('.nb-compare')
    await expect(cell.locator('.nb-cmp-bagchip.on')).toHaveText(
      // An upload in another spec has this name too, so the label may name the folder.
      ['scene_run_b.mcap', bags.find(b => b.id === ids[3])!.label])
    await expect(cell.locator('.nb-chart polyline')).toHaveCount(2, { timeout: 15_000 })
    await cell.getByRole('button', { name: 'known_values.mcap' }).click()
    await expect(cell).toContainText('known_values.mcap has no /lidar/points.')
    await expect(cell.getByRole('option', { name: '/ramp (in 1 of 3 bags)' })).toHaveAttribute('disabled')
  })

  test('sync shows exact timestamps and the column names of bf.sync', async ({ page }) => {
    // Would catch: nanoseconds rounded by JavaScript, ramp__data printed as
    // ramp..data, and a value held for 8 s before a topic starts.
    await openNotebook(page)
    const cell = await run(page, '.sync(["/ramp", "/late_ramp"])')
    await expect(cell.getByRole('columnheader')).toHaveText(
      ['time in bag', 'timestamp_ns', 'ramp__data', 'late_ramp__data'], { timeout: 10_000 })
    await expect(cell.locator('tbody tr').nth(3).locator('td')).toHaveText(
      ['0.030s', '1600000000030000000', '0.03', '—'])
    // Would catch: rows on an anchor and under a limit the page doesn't name.
    await expect(cell.getByText('One row per message on /ramp, matched within 50 ms.')).toBeVisible()
  })

  test('sync: topics, method and tolerance are set in the cell, and the table follows the cursor', async ({ page }) => {
    // Would catch: + Synchronize taking the bag's first two topics with no
    // way to choose others, and a table stuck on the first 50 of 2,001 rows
    // however far along the bag the cursor is.
    await openNotebook(page)
    const plot = await run(page, 'bf["/ramp"].plot()')
    await page.getByRole('button', { name: 'Synchronize' }).click()
    const cell = page.locator('.nb-cell').nth(1)
    const topics = cell.locator('.nb-sync-topic')
    await expect(topics).toHaveCount(2)
    await cell.getByLabel('Add a topic').selectOption('/late_ramp')
    await expect(topics).toHaveCount(3)
    for (const name of (await topics.allInnerTexts()).map(t => t.replace('×', '').trim())) {
      if (!['/late_ramp', '/ramp'].includes(name)) await cell.getByRole('button', { name: `Leave out ${name}` }).click()
    }
    if (await topics.count() < 2) await cell.getByLabel('Add a topic').selectOption('/ramp')
    await expect(cell.getByRole('columnheader', { name: 'late_ramp__data' })).toBeVisible({ timeout: 10_000 })

    // 5 ms away from /ramp's 100 Hz stamps nothing changes; what a method
    // does to the rows before /late_ramp starts does.
    await cell.getByLabel('Method').selectOption('sample_and_hold')
    await expect(cell.locator('.nb-cell-cmd')).toContainText('method="sample_and_hold"')
    await cell.getByLabel('Tolerance').fill('20')
    await cell.getByLabel('Tolerance').press('Enter')
    await expect(cell.locator('.nb-cell-cmd')).toContainText('tolerance_ms=20')
    await cell.getByLabel('Tolerance').fill('2O')
    await cell.getByLabel('Tolerance').press('Enter')
    await expect(cell.getByLabel('Tolerance')).toHaveValue('2O')
    await expect(cell.getByText('The tolerance must be a number of milliseconds, 0 or more, or “no limit”.')).toBeVisible()
    await expect(cell.locator('tbody tr')).toHaveCount(0)   // those are of 20
    await expect(cell.locator('.nb-cell-cmd')).toContainText('tolerance_ms=…')
    await cell.getByLabel('Tolerance').fill('20')
    await cell.getByLabel('Tolerance').press('Enter')
    await expect(cell.locator('.nb-table-foot').first()).toContainText('First 50 of 2,001 rows')

    // Three quarters along a plot of 0 to 20 s.
    const chart = (await plot.locator('.nb-chart-wrap').boundingBox())!
    await page.mouse.move(chart.x + chart.width * 0.75, chart.y + chart.height / 2)
    const row = cell.locator('.nb-row-cursor')
    await expect(row).toHaveCount(1, { timeout: 10_000 })
    const at = parseFloat(await row.locator('td').first().innerText())
    expect(at).toBeGreaterThan(14)
    expect(at).toBeLessThan(16)
    await expect(cell.locator('.nb-table-foot').first()).toContainText(/^Rows 1,\d{3} to 1,\d{3} of 2,001/)
    const [table, seen] = [await cell.locator('.nb-sync-scroll').boundingBox(), await row.boundingBox()]
    expect(seen!.y).toBeGreaterThan(table!.y)
    expect(seen!.y + seen!.height).toBeLessThanOrEqual(table!.y + table!.height)

    // One topic left: said, and put right in the cell.
    await cell.getByRole('button', { name: 'Leave out /ramp' }).click()
    await expect(cell).toContainText('Sync needs at least two topics.')
    await cell.getByLabel('Add a topic').selectOption('/ramp')
    await expect(cell.locator('tbody tr')).toHaveCount(50, { timeout: 10_000 })
  })

  test('sync: rows are shown only under the tolerance they were matched with', async ({ page }) => {
    // Would catch: 30 typed over 3 with the rows of 3 still under it, the text
    // gone after a reload with the old rows back, and no way to ask for no limit.
    await openNotebook(page)
    const cell = await run(page, 'bf.sync(["/ramp", "/joints_grow"], tolerance_ms=3)')
    const [tolerance, rows, header] = [cell.getByLabel('Tolerance'), cell.locator('tbody tr'), cell.locator('.nb-cell-cmd')]
    const changed = cell.getByText('The settings changed. Press Enter to see their rows.')
    const at20ms = async () => {   // /ramp every 10 ms, /joints_grow every 100: 20 ms from the next one
      await expect(rows).toHaveCount(50, { timeout: 10_000 })
      const names = await cell.getByRole('columnheader').allTextContents()
      return rows.nth(8).locator('td').nth(names.indexOf('joints_grow__position.0'))
    }
    await expect(await at20ms()).toHaveText('—')

    await tolerance.fill('30')
    await expect(changed).toBeVisible()
    await expect(rows).toHaveCount(0)
    await expect(header).toContainText('tolerance_ms=30')
    await page.waitForTimeout(600)   // for the notebook to be kept
    await page.reload()
    await expect(tolerance).toHaveValue('30')
    await expect(changed).toBeVisible()
    await expect(rows).toHaveCount(0)
    await tolerance.press('Enter')
    await expect(await at20ms()).toHaveText('0.1')

    await tolerance.fill('no limit')
    expect(await cutOff(tolerance)).toBe(false)
    await tolerance.press('Enter')
    await expect(header).toContainText('tolerance_ms="no limit"')
    await expect(rows).toHaveCount(50, { timeout: 10_000 })
    await page.waitForTimeout(600)
    await page.reload()
    await expect(tolerance).toHaveValue('no limit')
    await expect(rows).toHaveCount(50, { timeout: 10_000 })
  })

  test('sync: a camera can be the anchor, for a row per frame', async ({ page }) => {
    // Would catch: "/cam_a is a camera topic; sync aligns topics with number
    // fields" for what the Sync tab, exports and bf.sync all take.
    await openNotebook(page)
    const cell = await run(page, 'bf.sync(["/ramp", "/late_ramp"])')
    await cell.getByLabel('Add a topic').selectOption('/cam_a')
    await cell.getByLabel('Anchor').selectOption('/cam_a')
    await cell.getByRole('button', { name: 'Leave out /late_ramp' }).click()
    await expect(cell.locator('.nb-cell-cmd')).toHaveText('bf.sync(["/ramp", "/cam_a"], anchor="/cam_a").head()')
    const typed = await run(page, 'bf.sync(["/ramp", "/cam_a"], anchor="/cam_a").head()')
    for (const table of [cell, typed]) {
      await expect(table.locator('.nb-table-foot').first()).toContainText('First 50 of 60 rows', { timeout: 10_000 })
      const at = (await table.getByRole('columnheader').allTextContents()).indexOf('ramp__data')
      await expect(table.locator('tbody tr').nth(1).locator('td').nth(at)).toHaveText('0.33')   // /cam_a's second frame
    }
  })

  test('a transform of a field that isn’t there says so', async ({ page }) => {
    // Would catch: derivative("nope") drawing the derivative of data under a
    // header that then names another field than the one asked for.
    await openNotebook(page)
    const cell = await run(page, 'bf["/ramp"].derivative("nope")')
    await expect(cell.getByRole('alert')).toHaveText('/ramp has no number field nope. It has data.', { timeout: 10_000 })
    await expect(cell.locator('.nb-cell-cmd')).toHaveText('bf["/ramp"].derivative("nope")')
    await expect(cell.locator('.nb-chart')).toHaveCount(0)
    await cell.getByLabel('Column').selectOption('data')
    await expect(cell.locator('.nb-chart')).toBeVisible({ timeout: 10_000 })
    await expect(cell.getByRole('alert')).toHaveCount(0)
  })

  test('a damaged frame doesn’t hide the next one, and 4:3 frames fit', async ({ page }) => {
    // Would catch: one broken JPEG blanking the viewer until a reload, and
    // the top and bottom of every 4:3 picture cut off.
    await openNotebook(page)
    const cell = await run(page, 'bf["/cam_a"].frame(10)')
    await expect(cell.getByRole('alert')).toHaveText(/Frame 10 on '\/cam_a' is damaged/, { timeout: 10_000 })
    await cell.getByLabel('Frame scrubber').fill('11')
    // The same count and time as the Explorer's Images tab, and the command's.
    await expect(cell.locator('.nb-image-count')).toHaveText(/^frame 11 \/ \d+ at \d+\.\d\ds$/)
    await expect(cell.locator('.nb-cell-cmd')).toHaveText('bf["/cam_a"].frame(11)')
    const picture = cell.locator('.nb-image-frame img')
    await expect(picture).toBeVisible()
    await expect(cell.getByRole('alert')).toHaveCount(0)
    await expect.poll(() => picture.evaluate((img: HTMLImageElement) => img.naturalWidth / (img.naturalHeight || 1))).toBeCloseTo(4 / 3, 1)
    expect(await picture.evaluate(img => getComputedStyle(img).objectFit)).toBe('contain')
    const [inner, outer] = [await picture.boundingBox(), await cell.locator('.nb-image-frame').boundingBox()]
    expect(inner!.height).toBeLessThanOrEqual(outer!.height)
    expect(inner!.width).toBeLessThanOrEqual(outer!.width)
  })
})

test.describe('notebook: around the cells', () => {
  test('a bag without a score is gray and says why, not red', async ({ page }) => {
    // Would catch: a bag that is empty or not scored yet shown as a score of
    // 0: a red dot in the rail and the bag list, a red 0 in the header.
    await page.route(/\/api\/bags(\?.*)?$/, async route => {
      const known = (await (await route.fetch()).json() as { id: number }[]).find(b => b.id === bag.id)!
      const row = (id: number, name: string, health_score: number | null, message_count: number) =>
        ({ ...known, id, path: `/data/${name}.mcap`, label: `${name}.mcap`, health_score, message_count })
      await route.fulfill({ json: [
        row(9001, 'good', 98, 10), row(9002, 'bad', 40, 10), row(9003, 'new', null, 10), row(9004, 'silent', 0, 0)] })
    })
    const titles = ['Health score 98 of 100', 'Health score 40 of 100',
      'Not scored yet: a Health report shows its score', 'Empty: this bag has no messages to score']
    const dots = (scope: string) => page.locator(`${scope} .nb-dot`).evaluateAll(all =>
      all.map(el => ({ title: (el as HTMLElement).title, color: getComputedStyle(el).backgroundColor })))
    const good = 'rgb(39, 119, 79)', bad = 'rgb(176, 74, 58)', none = 'rgb(107, 100, 87)'
    const expected = [good, bad, none, none].map((color, i) => ({ title: titles[i], color }))

    await page.goto('/n/nb-bag-9003')
    await expect(page.locator('.nb-health-pill')).toHaveText('NOT SCORED')
    await expect.poll(() => dots('.nb-list-item')).toEqual(expected)
    await page.getByRole('button', { name: /silent/ }).click()
    await expect(page.locator('.nb-health-pill')).toHaveText('EMPTY')
    await expect(page.locator('.nb-health-pill')).toHaveAttribute('title', titles[3])

    await page.locator('.nb-new-btn').click()
    await page.getByRole('menuitem', { name: /New notebook/ }).click()
    await expect(page.locator('.nb-bagpick-item')).toHaveCount(4)
    await expect.poll(() => dots('.nb-bagpick-item')).toEqual(expected)

    await page.goto('/n/library')
    await expect(page.locator('.nb-lib-badge')).toHaveText(['98', '40', 'NOT SCORED', 'EMPTY'])
    await expect(page.locator('.nb-lib-badge.bad')).toHaveText(['40'])
  })

  test('a folder takes any name, and a button that can’t be used looks it', async ({ page }) => {
    // Would catch: the space in a folder's name folding the folder up
    // instead, "New folder" to delete by hand before typing, and chips that
    // look alive on a notebook without a bag.
    await page.goto('/n')
    await page.locator('.nb-new-btn').click()
    await page.getByRole('menuitem', { name: /New folder/ }).click()
    await expect(page.getByLabel('Folder name')).toBeFocused()
    await page.keyboard.type('Dock tests 3')
    await page.keyboard.press('Enter')
    await expect(page.locator('.nb-folder-name')).toHaveText('Dock tests 3')
    const toggle = page.locator('.nb-folder-toggle')
    await expect(toggle).toHaveAttribute('aria-expanded', 'true')
    await toggle.press('Space')
    await expect(toggle).toHaveAttribute('aria-expanded', 'false')

    await page.locator('.nb-new-btn').click()
    await page.getByRole('menuitem', { name: /New notebook/ }).click()
    const chip = page.getByRole('button', { name: 'Statistics' })
    await expect(chip).toBeDisabled()
    expect(await chip.evaluate(el => Number(getComputedStyle(el).opacity))).toBeLessThan(0.7)
  })

  test('the Library finds bags by what is in them', async ({ page }) => {
    // Would catch: no search on the notebook's Library at all, a search that
    // finds nothing passing for an empty library, and a filter that stays.
    await page.goto('/n/library')
    const cards = page.locator('.nb-lib-card'), count = page.locator('[role=search] [role=status]')
    await expect(count).toHaveText(/^\d+ bags$/, { timeout: 10_000 })
    const all = await cards.count()
    expect(all).toBeGreaterThan(1)
    const box = page.getByLabel('Search bags')
    await box.fill('topic:/late_ramp')
    await box.press('Enter')
    await expect(count).toHaveText('1 bag matches “topic:/late_ramp”')
    await expect(cards).toHaveCount(1)
    await expect(cards).toContainText('known_values.mcap')

    await box.fill('topic:/nowhere')
    await box.press('Enter')
    await expect(count).toHaveText('No bags match “topic:/nowhere”')
    await expect(page.getByText('No indexed bags yet')).toHaveCount(0)
    await box.fill('health:good')
    await box.press('Enter')
    await expect(page.getByRole('alert')).toContainText('health')
    await page.getByRole('button', { name: 'Show all' }).click()
    await expect(cards).toHaveCount(all)
    await expect(box).toHaveValue('')
  })

  test('the rail names where each link goes, and the older pages are one of them', async ({ page }) => {
    // Would catch: "(classic view)" on links to notebook pages, and no way
    // from the notebook to bookmarks, trim, Compare runs or cross-bag search.
    await page.goto('/n')
    const links = page.locator('.nb-railnav-item')
    await expect(links).toHaveCount(5)
    expect(await links.evaluateAll(all => all.map(a => [(a as HTMLElement).title, a.getAttribute('href')]))).toEqual([
      ['Open Library', '/n/library'], ['Open Datasets', '/n/datasets'], ['Open Bridge', '/n/bridge'],
      ['Open Help & Docs', '/n/help'],
      ['Open the older pages: Explorer with bookmarks and trim, Compare runs, search across all bags', '/classic'],
    ])
    await page.getByRole('link', { name: 'Classic pages' }).click()
    await page.waitForURL(/\/classic$/)
    await expect(page.getByRole('link', { name: 'Compare runs' })).toBeVisible()
    await page.getByRole('link', { name: '✦ Notebook' }).click()
    await expect(links).toHaveCount(5)
    await page.goto('/n/help')
    await expect(page.locator('#tour').getByRole('link', { name: 'Classic pages' })).toHaveAttribute('href', '/classic')
  })
})

test.describe('notebook: scanning a folder', () => {
  test('names each bag it couldn’t read and why, and says when there are none', async ({ page }) => {
    // Would catch: "Indexed 0 of 1 bag(s), 1 failed." with no word on which
    // file or how to repair it, and "Indexed 0 of 0" for a folder of photos.
    const broken = join(bag.root, 'broken')
    const empty = join(bag.root, 'no-bags')
    mkdirSync(broken, { recursive: true })
    mkdirSync(empty, { recursive: true })
    writeFileSync(join(broken, 'cut_off.mcap'), readFileSync(join(bag.root, 'known_values.fixture')).subarray(0, 5000))

    await page.goto('/n')
    await page.locator('.nb-new-btn').click()
    await page.getByRole('menuitem', { name: /Scan folder/ }).click()
    const form = page.locator('.nb-scan-form')
    await form.locator('.nb-scan-input').fill(broken)
    await form.locator('.nb-scan-go').click()
    await expect(form.getByRole('status')).toHaveText('Indexed 0 of 1 bag. One couldn’t be read:')
    await expect(form.getByRole('listitem')).toContainText(/^cut_off\.mcap: .*mcap recover/)

    await page.goto('/n/library')
    const path = page.getByPlaceholder(/scan a folder/)
    await path.fill(broken)
    await page.getByRole('button', { name: 'Scan folder' }).click()
    await expect(page.locator('.nb-lib-scan').getByRole('listitem')).toContainText(/^cut_off\.mcap: /)
    await path.fill(empty)
    await page.getByRole('button', { name: 'Scan folder' }).click()
    await expect(page.getByRole('status').first()).toContainText(`No bags in ${empty}.`)
    await expect(page.locator('.nb-lib-scan').getByRole('listitem')).toHaveCount(0)

    // The classic Library said "Indexed 0 of 1 bag(s)." in a toast, and
    // "No bags indexed yet" when a search matched none.
    await page.goto('/classic')
    await page.getByRole('button', { name: '+ Scan folder' }).click()
    await page.getByPlaceholder(/^\/path\/to\/bags/).fill(broken)
    await page.getByRole('button', { name: 'Scan', exact: true }).click()
    await expect(page.getByRole('status')).toHaveText('Indexed 0 of 1 bag. One couldn’t be read:')
    await expect(page.getByRole('list', { name: /couldn’t be read/ }).getByRole('listitem'))
      .toContainText(/^cut_off\.mcap: .*mcap recover/)
    await page.getByPlaceholder(/^topic:/).fill('topic:/nope')
    await page.getByRole('button', { name: 'Search', exact: true }).click()
    await expect(page.getByText('No bags match “topic:/nope”.')).toBeVisible()
    await page.getByRole('button', { name: 'Show all bags' }).click()
    await expect(page.getByText(/known_values\.mcap/).first()).toBeVisible()
  })
})

test.describe('notebook: the command bar', () => {
  test('a wrong topic is a sentence, not a broken cell; arrows pick a command', async ({ page }) => {
    // Would catch: a typo running as a Polars expression ("Internal server
    // error"), and ArrowDown doing nothing in the palette.
    await openNotebook(page)
    const input = page.locator('.nb-cmd-input')
    await input.fill('bf["/rampp"].plot()')
    await expect(page.locator('.nb-palette')).toContainText('This bag has no topic /rampp.')
    await input.press('Enter')
    await expect(page.locator('.nb-cell')).toHaveCount(0)
    await expect(input).toHaveValue('bf["/rampp"].plot()')

    await input.fill('')
    await input.press('ArrowDown')   // opens the whole list
    await expect(page.getByRole('option').first()).toHaveAttribute('aria-selected', 'true')
    await input.press('ArrowDown')
    await expect(page.getByRole('option').nth(1)).toHaveAttribute('aria-selected', 'true')
    const picked = await page.getByRole('option').nth(1).locator('.nb-palette-cmd').innerText()
    await input.press('Enter')
    await expect(page.locator('.nb-cell-cmd')).toHaveText(picked)
  })

  test('an argument is used or refused, never left out', async ({ page }) => {
    // Would catch: .derivative(column="orientation.y") drawing the first
    // field, and .plot(column="data") every field.
    await openNotebook(page)
    const cell = await run(page, 'bf["/spiky"].low_pass(alpha=0.25, column="data")')
    await expect(cell.locator('.nb-cell-cmd')).toHaveText('bf["/spiky"].low_pass("data", alpha=0.25)')
    const input = page.locator('.nb-cmd-input')
    for (const [command, says] of [
      ['bf["/spiky"].plot(column="data")', 'plot() takes no arguments here.'],
      ['bf["/spiky"].low_pass("data", window=5)', 'This notebook supports column and alpha for low_pass.'],
      ['bf["/spiky"].derivative("data", column="data")', 'Give each derivative argument only once.'],
    ]) {
      await input.fill(command)
      await expect(page.locator('.nb-palette')).toContainText(says)
      await input.press('Enter')
      await expect(page.locator('.nb-cell')).toHaveCount(1)
    }
  })

  test('query: an aggregate is one value, a mistake is a sentence', async ({ page }) => {
    // Would catch: pl.col("data").mean() answered with a 500, and Polars
    // internals on screen.
    await openNotebook(page)
    const cell = await run(page, 'bf["/spiky"].query(pl.col("data").mean())')
    await expect(cell.locator('.nb-query-scalar')).toContainText('2.49975', { timeout: 10_000 })
    await expect(cell.locator('.nb-query-scalar')).toContainText('one value for all 10,001 messages')
    await cell.locator('.nb-query-editor').fill('pl.col("dta") * 2')
    await cell.getByRole('button', { name: /Run/ }).click()
    await expect(cell.getByRole('alert')).toContainText('dta')
    await expect(cell.getByRole('alert')).not.toContainText(/Internal|Traceback|\d{3} /)
  })
})

test.describe('notebook: kept in the browser', () => {
  test('cells, folders and a notebook of your own survive Library and a reload', async ({ page }) => {
    // Would catch: a visit to Library or a reload emptying every notebook.
    await openNotebook(page)
    const plot = await run(page, 'bf["/late_ramp"].plot()')
    await dragOver(page, plot.locator('.nb-chart-wrap'), 0.5, 0.6)
    const command = await plot.locator('.nb-cell-cmd').innerText()
    await run(page, 'bf["/spiky"].stats()')
    await page.locator('.nb-new-btn').click()
    await page.getByRole('menuitem', { name: /New folder/ }).click()
    await page.locator('.nb-folder-rename').fill('Drops')
    await page.locator('.nb-folder-rename').press('Enter')
    await page.locator('.nb-folder-btn[title="New notebook in folder"]').click()
    await page.locator('.nb-bagpick-item', { hasText: 'known_values.mcap' }).click()
    await expect(page).toHaveURL(/\/n\/nb-\d+$/)
    await run(page, 'bf["/ramp"].plot()')

    await page.getByRole('link', { name: 'Library' }).click()
    await page.waitForURL(/\/n\/library$/)
    await page.goto('/n')
    // It comes back to the notebook that was open.
    await expect(page.locator('.nb-folder-kids .nb-list-item.active')).toContainText('1 cell')
    await expect(page.locator('.nb-cell-cmd')).toHaveText('bf["/ramp"].plot()')
    await page.goto(`/n/nb-bag-${bag.id}`)
    await expect(page.locator('.nb-cell-cmd')).toHaveText([command, 'bf["/spiky"].stats()'])
    await page.reload()
    await expect(page.locator('.nb-cell-cmd')).toHaveText([command, 'bf["/spiky"].stats()'])

    // A notebook of your own can go again.
    page.on('dialog', d => d.accept())
    await page.locator('.nb-folder-kids .nb-list-item').hover()
    await page.locator('.nb-folder-kids .nb-item-del').click()
    await page.reload()
    await expect(page.locator('.nb-folder-name')).toHaveText('Drops')
    await expect(page.locator('.nb-folder-kids .nb-list-item')).toHaveCount(0)
  })

  test('a share link opens the notebook in another browser', async ({ page, browser, baseURL }) => {
    // Would catch: a link that opens an empty workspace, or one whose cells
    // are only in the browser that made it.
    await openNotebook(page)
    await run(page, 'bf["/late_ramp"].plot()')
    await page.evaluate(() => {
      Object.defineProperty(navigator, 'clipboard', {
        value: { writeText: async (t: string) => { (window as any).copied = t } }, configurable: true })
    })
    await page.getByRole('button', { name: 'Share', exact: true }).click()
    await expect(page.getByRole('button', { name: 'Copied ✓' })).toBeVisible()
    const link = await page.evaluate(() => (window as any).copied as string)

    const other = await browser.newContext({ baseURL })   // its own, empty storage
    const theirs = await other.newPage()
    await theirs.goto(link)
    await expect(theirs.locator('.nb-title')).toHaveText('known_values', { timeout: 10_000 })
    await expect(theirs.locator('.nb-cell-cmd')).toHaveText('bf["/late_ramp"].plot()')
    await expect(theirs).toHaveURL(new RegExp(`/n/nb-bag-${bag.id}$`))
    await theirs.goto('/n/nb-404')
    await expect(theirs.getByText('This browser has no notebook “nb-404”')).toBeVisible()
    await other.close()
  })

  test('Share shows the link when the browser won’t copy', async ({ page }) => {
    // Would catch: "Copied ✓" with nothing on the clipboard over plain http.
    await openNotebook(page)
    await page.evaluate(() => {
      Object.defineProperty(navigator, 'clipboard', { value: undefined, configurable: true })
      document.execCommand = () => false
    })
    await page.getByRole('button', { name: 'Share', exact: true }).click()
    const link = page.getByLabel(/Press (⌘C|Ctrl\+C) to copy this link/)
    await expect(link).toBeFocused()
    await expect(link).toHaveValue(new RegExp(`/n/nb-bag-${bag.id}#nb=`))
    await expect(page.getByRole('button', { name: 'Copied ✓' })).toHaveCount(0)
  })
})

test.describe('classic Explorer', () => {
  const topicRow = (page: Page, name: string) => page.getByRole('button', { name: new RegExp(`^${name} `) })
  // The ribbon above it is a Plotly chart too, in a scroll box of its own.
  const plotArea = (page: Page) => page.locator('div:not([role=region]) > .js-plotly-plot .nsewdrag').first()
  const zoomed = (page: Page) => page.getByText(/zoomed to/)

  async function plot(page: Page, name: string) {
    await page.goto(`/classic/bag/${bag.id}`)
    await topicRow(page, name).click()
    await expect(plotArea(page)).toBeVisible({ timeout: 15_000 })
  }

  test('zooming twice and back out stays on the bag’s clock', async ({ page }) => {
    // Would catch: the axis starting over at 0 after a zoom, so the second
    // one lands seconds away, and a double-click that does nothing.
    await plot(page, '/ramp')
    await dragOver(page, plotArea(page), 0.5, 0.6)
    await expect(zoomed(page)).toBeVisible()
    const [a, b] = numbersIn((await zoomed(page).innerText()).split('zoomed to')[1])
    expect(Math.abs(a - 10)).toBeLessThan(0.1)
    expect(Math.abs(b - 12)).toBeLessThan(0.1)

    // The line is drawn at those seconds, not from 0 again.
    const drawn = () => page.locator('div:not([role=region]) > .js-plotly-plot')
      .evaluate((el: any) => [el.data[0].x[0], el.data[0].x.at(-1)] as number[])
    await expect.poll(async () => Math.abs((await drawn())[0] - a)).toBeLessThan(0.05)
    expect(Math.abs((await drawn())[1] - b)).toBeLessThan(0.05)

    const again = page.waitForResponse(r => /topics\/\/ramp\?/.test(r.url()) && !r.url().includes(`start_sec=${a}&`))
    await dragOver(page, plotArea(page), 0.25, 0.75)
    const { series } = await (await again).json()
    // /ramp's value is its time: 10.5 to 11.5.
    expect(Math.abs(series.data.v[0] - 10.5)).toBeLessThan(0.1)
    expect(Math.abs(series.data.v.at(-1) - 11.5)).toBeLessThan(0.1)

    const box = (await plotArea(page).boundingBox())!
    await page.mouse.dblclick(box.x + box.width / 2, box.y + box.height / 2)
    await expect(zoomed(page)).toHaveCount(0)
    await page.waitForTimeout(500)
    await expect(page.getByRole('dialog')).toHaveCount(0)   // nor does it start a note
  })

  test('Explain says why there is no AI summary', async ({ page }) => {
    // Would catch: the panel hiding the reason the notebook's card gives.
    await plot(page, '/ramp')
    await dragOver(page, plotArea(page), 0.5, 0.6)
    await expect(zoomed(page)).toBeVisible()
    await answerExplain(page, { source: 'rule_based', note: REJECTED })
    await page.getByRole('button', { name: /^Explain/ }).click()
    const panel = page.getByRole('dialog')
    await expect(panel).toContainText(`${REJECTED} This is the rule-based summary.`)
    await panel.getByRole('button', { name: 'Close' }).click()
    await answerExplain(page, { source: 'llm', note: null })
    await page.getByRole('button', { name: /^Explain/ }).click()
    await expect(panel).toContainText(SENT)
  })

  test('Select range on a topic that starts late exports what was selected', async ({ page }) => {
    // Would catch: 17.6-18.8 s picked on screen and 9.6-10.8 s exported.
    await plot(page, '/late_ramp')
    await page.getByRole('button', { name: 'Select range…' }).click()
    await dragOver(page, plotArea(page), 0.8, 0.9)
    const start = Number(await page.getByLabel('Start (sec)').inputValue())
    const end = Number(await page.getByLabel('End (sec)').inputValue())
    expect(Math.abs(start - 17.6)).toBeLessThan(0.1)
    expect(Math.abs(end - 18.8)).toBeLessThan(0.1)

    await page.getByLabel('Format').selectOption('csv')
    await page.getByLabel('Output file').fill(join(bag.root, 'trim-out', 'late.csv'))
    const trimmed = page.waitForRequest(/\/trim$/)
    await page.getByRole('button', { name: 'Export', exact: true }).last().click()
    expect((await trimmed).postDataJSON()).toMatchObject({ start_sec: start, end_sec: end, topics: ['/late_ramp'] })
    await expect(page.getByText(/^✓ .*trim-out[/\\]late\.csv/)).toBeVisible()
  })

  test('a bookmark keeps its time through zoom, another topic and a reload', async ({ page }) => {
    // Would catch: one bookmark reading 10.000, 5.016, 2.000 and
    // 1700000010.000 s, a click on it jumping to the wrong place or staying
    // on another topic, and a reload that forgets the topic on screen.
    await plot(page, '/ramp')
    const box = (await plotArea(page).boundingBox())!
    await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2)
    const dialog = page.getByRole('dialog', { name: 'Add bookmark' })
    const t = Number(await dialog.getByLabel('Time (sec)').inputValue())
    expect(Math.abs(t - 10)).toBeLessThan(0.1)
    await dialog.getByLabel('Note').fill('halfway')
    await dialog.getByRole('button', { name: 'Save' }).click()
    const mark = page.getByRole('button', { name: /halfway/ }).first()
    const label = `t=${t.toFixed(3)}s`
    await expect(mark).toContainText(label)
    await dragOver(page, plotArea(page), 0.5, 0.8)
    await expect(zoomed(page)).toBeVisible()
    await expect(mark).toContainText(label)
    await topicRow(page, '/late_ramp').click()
    await expect(mark).toContainText(label)
    await page.reload()
    await expect(mark).toContainText(label)
    await expect(topicRow(page, '/late_ramp')).toHaveAttribute('aria-pressed', 'true')
    await mark.press('Enter')
    await expect(topicRow(page, '/ramp')).toHaveAttribute('aria-pressed', 'true')
    const [from, to] = numbersIn((await zoomed(page).innerText()).split('zoomed to')[1])
    expect(from).toBeLessThan(t)
    expect(to).toBeGreaterThan(t)
    await page.getByRole('button', { name: 'Delete bookmark halfway', exact: true }).click()
  })

  test('a zoom in value stays when a bookmark is added, until the whole topic is back', async ({ page }) => {
    // Would catch: a chart that jumps out again for the bookmark's line, or
    // for more points of the stretch zoomed to; and one that stays zoomed in.
    const values = () => page.locator('div:not([role=region]) > .js-plotly-plot')
      .evaluate((el: any) => el._fullLayout.yaxis.range.map((v: number) => Math.round(v * 10)) as number[])
    const drag = async (x: [number, number]) => {
      const box = (await plotArea(page).boundingBox())!
      await page.mouse.move(box.x + box.width * x[0], box.y + box.height * 0.4)
      await page.mouse.down()
      await page.mouse.move(box.x + box.width * x[1], box.y + box.height * 0.6, { steps: 8 })
      await page.mouse.up()
    }
    await plot(page, '/ramp')
    const whole = await values()
    await drag([0.5, 0.5])   // up and down only
    await expect.poll(values).not.toEqual(whole)
    const near = await values()
    expect(near[1] - near[0]).toBeLessThan((whole[1] - whole[0]) / 4)

    await page.getByRole('button', { name: /Add bookmark/ }).first().click()
    const dialog = page.getByRole('dialog', { name: 'Add bookmark' })
    await dialog.getByLabel('Time (sec)').fill('10')
    await dialog.getByLabel('Note').fill('kept near')
    await dialog.getByRole('button', { name: 'Save' }).click()
    const remove = page.getByRole('button', { name: 'Delete bookmark kept near', exact: true })
    await expect(remove).toBeVisible()
    await page.waitForTimeout(300)
    expect(await values()).toEqual(near)

    const more = page.waitForResponse(/topics\/\/ramp\?.*start_sec=/)
    await drag([0.45, 0.55])
    await more
    await expect(zoomed(page)).toBeVisible()
    await page.waitForTimeout(300)
    const nearer = await values()
    expect(nearer[1] - nearer[0]).toBeLessThan((near[1] - near[0]) / 4)

    const box = (await plotArea(page).boundingBox())!
    await page.mouse.dblclick(box.x + box.width / 2, box.y + box.height / 2)
    await expect(zoomed(page)).toHaveCount(0)
    await expect.poll(values).toEqual(whole)
    await remove.click()
  })

  test('a bookmark by key at the pointer, and by button at a typed time', async ({ page }) => {
    // Would catch: a chart click as the only way to add one, which a keyboard
    // can't do, or the B typed in the search box opening the dialog.
    await plot(page, '/ramp')
    const dialog = page.getByRole('dialog', { name: 'Add bookmark' })
    const bookmark = (name: string) => page.getByRole('button', { name: `Delete bookmark ${name}`, exact: true })
    const box = (await plotArea(page).boundingBox())!
    await expect(async () => {
      await page.mouse.move(box.x + box.width * 0.25, box.y + box.height / 2)
      await page.mouse.move(box.x + box.width * 0.25 + 1, box.y + box.height / 2)
      await expect(page.locator('.hoverlayer .hovertext, .hoverlayer .legend').first()).toBeVisible({ timeout: 500 })
    }).toPass()
    await page.keyboard.press('b')
    const at = Number(await dialog.getByLabel('Time (sec)').inputValue())
    expect(Math.abs(at - 5)).toBeLessThan(0.2)
    await expect(dialog.getByLabel('Note')).toHaveValue('')
    await expect(dialog.getByRole('button', { name: 'Save' })).toBeDisabled()
    await page.keyboard.type('bumped the table')
    await dialog.getByRole('button', { name: 'Save' }).click()
    await expect(bookmark('bumped the table')).toBeVisible()

    await page.getByLabel('Search bookmarks').press('b')
    await expect(dialog).toHaveCount(0)
    await page.getByLabel('Search bookmarks').fill('')
    await page.getByRole('button', { name: 'Add bookmark' }).press('Enter')
    await dialog.getByLabel('Time (sec)').fill('99')
    await expect(dialog.getByRole('alert')).toHaveText('Type a time from 0 to 20.000 s.')
    await dialog.getByLabel('Time (sec)').fill('12.5')
    await dialog.getByLabel('Note').fill('typed')
    await dialog.getByRole('button', { name: 'Save' }).press('Enter')
    await expect(page.locator('.explorer-bookmarks')).toContainText('t=12.500s')
    // Would catch: the keyboard back at the top of the page after the dialog,
    // whose note takes the focus first, and after a deleted bookmark; or on
    // the next one's delete button, which the same key presses.
    const add = page.getByRole('button', { name: 'Add bookmark' })
    await expect(add).toBeFocused()
    await bookmark('bumped the table').press('Enter')
    await expect(bookmark('bumped the table')).toHaveCount(0)
    const panel = page.locator('.explorer-bookmarks')
    await expect(panel.locator('[data-bookmark]')).toBeFocused()
    for (const key of ['Enter', 'Space', 'Enter']) await page.keyboard.press(key)
    await page.waitForTimeout(500)
    await expect(bookmark('typed')).toBeVisible()
    await page.keyboard.press('Tab')
    await page.keyboard.press('Tab')
    await expect(bookmark('typed')).toBeFocused()
    await page.keyboard.press('Enter')
    await expect(bookmark('typed')).toHaveCount(0)
    await expect(panel).toBeFocused()
  })

  test('a bookmark deleted in another tab can be cleared here', async ({ page, context }) => {
    // Would catch: "Annotation not found" on every try, and the bookmark on
    // the page until a reload.
    await page.request.post(`/api/bags/${bag.id}/annotations`, { data: { t_sec: 4, text: 'twice', topic: '/ramp' } })
    const other = await context.newPage()
    for (const tab of [page, other]) {
      await plot(tab, '/ramp')
      await expect(tab.locator('.explorer-bookmarks')).toContainText('twice')
    }
    for (const tab of [page, other]) {
      await tab.getByRole('button', { name: 'Delete bookmark twice' }).click()
      await expect(tab.locator('.explorer-bookmarks')).not.toContainText('twice')
      await expect(tab.getByText('Bookmark deleted')).toBeVisible()
    }
    await other.close()
  })

  test('axe finds no accessibility violations in the Explorer and its dialogs', async ({ page }) => {
    // Would catch: Preset and Format without a name, or a bookmark that is
    // one button inside another.
    await page.setViewportSize({ width: 1280, height: 2000 })
    await plot(page, '/ramp')
    await page.getByRole('button', { name: 'Add bookmark' }).click()
    expect(await axeFindings(page), 'Add bookmark').toEqual([])
    await page.getByLabel('Note').fill('for axe')
    await page.getByRole('button', { name: 'Save' }).click()
    const remove = page.getByRole('button', { name: 'Delete bookmark for axe', exact: true })
    await expect(remove).toBeVisible()
    for (const name of ['Export', 'Trim manually…', 'Transform…']) {
      await page.getByRole('button', { name, exact: true }).click()
      await expect(page.getByRole('dialog')).toBeVisible()
      if (name === 'Export') await page.getByLabel('Format', { exact: true }).selectOption('csv')
      expect(await axeFindings(page), name).toEqual([])
      await page.keyboard.press('Escape')
    }
    await remove.click()
    await expect(remove).toHaveCount(0)
  })

  test('the address has the topic and the zoom, so a reload shows the same', async ({ page }) => {
    // Would catch: a copied address that opens an empty Explorer.
    await plot(page, '/ramp')
    await dragOver(page, plotArea(page), 0.5, 0.6)
    const line = (await zoomed(page).innerText()).split('zoomed to')[1]
    const [from, to] = numbersIn(line)
    await expect(page).toHaveURL(new RegExp(`topic=%2Framp&start=${from}&end=${to}$`))
    await page.reload()
    await expect(zoomed(page)).toContainText(line, { timeout: 15_000 })
    await page.goBack()
    await expect(page).not.toHaveURL(/classic\/bag/)   // one step, however often it was zoomed
    await page.goto(`/classic/bag/${bag.id}?topic=/nope&start=5&end=2`)
    await expect(page.getByText('Select a topic to view its data')).toBeVisible()
  })

  test('a drag along the message ribbon zooms the chart, not the ribbon', async ({ page }) => {
    // Would catch: the ribbon zooming into itself, with no way back, and the
    // chart under it staying where it was.
    await plot(page, '/ramp')
    const ribbon = page.getByRole('region', { name: 'Messages over time, per topic' })
    await expect(ribbon.locator('.nsewdrag')).toBeVisible({ timeout: 15_000 })
    const box = (await ribbon.locator('.nsewdrag').boundingBox())!
    const y = (await ribbon.boundingBox())!.y + 40
    await page.mouse.move(box.x + box.width * 0.25, y)
    await page.mouse.down()
    await page.mouse.move(box.x + box.width * 0.5, y, { steps: 8 })
    await page.mouse.up()
    const [from, to] = numbersIn((await zoomed(page).innerText()).split('zoomed to')[1])
    expect(Math.abs(from - 5)).toBeLessThan(0.2)
    expect(Math.abs(to - 10)).toBeLessThan(0.2)
    const span = await ribbon.locator('.js-plotly-plot').evaluate((el: any) => el._fullLayout.xaxis.range as number[])
    expect(span[0]).toBe(0)
    expect(span[1]).toBeCloseTo(20, 1)
  })

  test('derived series: as exact as the topic when zoomed, named by what was typed, and removable', async ({ page }) => {
    // Would catch: the whole topic's 800 highs and lows drawn over a zoomed
    // window, every expression called "result", and no way to take one off.
    await plot(page, '/spiky')
    for (const factor of ['3', '5']) {
      await page.getByRole('button', { name: 'Transform…' }).click()
      const dialog = page.getByRole('dialog', { name: 'Transform editor' })
      await dialog.getByRole('button', { name: 'Expression' }).click()
      await dialog.getByLabel('Polars expression').fill(`pl.col("data") * ${factor}`)
      const add = dialog.getByRole('button', { name: 'Add to plot' })
      await expect(add).toBeEnabled({ timeout: 10_000 })
      await add.click()
    }
    const derived = page.getByRole('group', { name: 'Derived series' })
    await expect(derived).toContainText('pl.col("data") * 3')
    await expect(derived).toContainText('pl.col("data") * 5')

    await dragOver(page, plotArea(page), 0.5, 0.55)
    await expect(zoomed(page)).toBeVisible()
    const traces = () => page.locator('div:not([role=region]) > .js-plotly-plot').evaluate((el: any) =>
      el.data.map((d: any) => ({ name: d.name, x: [...d.x], y: [...d.y] })) as { name: string; x: number[]; y: number[] }[])
    await expect.poll(async () => (await traces()).map(t => t.x.length === (t.x.at(-1)! - t.x[0]) * 500 + 1 || t.x.length > 400), { timeout: 10_000 })
      .toEqual([true, true, true])
    const [topic, times3, times5] = await traces()
    expect(times3.x).toEqual(topic.x)
    expect(times3.y).toEqual(topic.y.map(v => v * 3))
    expect(times5.y).toEqual(topic.y.map(v => v * 5))

    await derived.getByRole('button', { name: 'Remove pl.col("data") * 3' }).click()
    await expect.poll(async () => (await traces()).map(t => t.name)).toEqual(['data', 'pl.col("data") * 5'])
    await derived.getByRole('button', { name: /^Remove/ }).click()
    await expect(derived).toHaveCount(0)
  })

  test('the transform preview is on the same axis', async ({ page }) => {
    // Would catch: a preview x axis of epoch seconds (1.6B), and an editor
    // that starts on header.stamp_sec.
    await plot(page, '/joints_grow')
    await page.getByRole('button', { name: 'Transform…' }).click()
    const dialog = page.getByRole('dialog', { name: 'Transform editor' })
    await expect(dialog.getByLabel('Column')).toHaveValue('position.0')
    const preview = dialog.locator('.js-plotly-plot')
    await expect(preview).toBeVisible({ timeout: 10_000 })
    const x = await preview.evaluate((el: any) => [el.data[0].x[0], el.data[0].x.at(-1)])
    expect(x[0]).toBeCloseTo(0, 1)
    expect(x[1]).toBeCloseTo(19.9, 1)
    await page.keyboard.press('Escape')
    await expect(dialog).toHaveCount(0)
  })

  test('a topic that can’t be read replaces the last chart with the reason', async ({ page, request }) => {
    // Would catch: the last topic's chart left standing under the new
    // topic's name, with the reason only in a toast that goes away; and an
    // export dialog that ticks the topic the export then fails on.
    const bags = await (await request.get('/api/bags')).json() as { id: number; path: string }[]
    const id = bags.find(b => b.path.endsWith('undecodable_demo.mcap'))!.id
    // Its definitions are loaded for the whole server by the decoder-notice
    // spec, so the server's refusal is replayed here.
    const reason = 'Topic \'/gizmo\' has no decoder for acme_msgs/msg/Gizmo.'
    await page.route(/\/decoders$/, r => r.fulfill({ json: {
      undecodable: [{ topic: '/gizmo', message_type: 'acme_msgs/msg/Gizmo', reason: 'no .msg' }], loaded_paths: [] } }))
    await page.route(/\/topics\/\/gizmo\?/, r => r.fulfill({ status: 422, json: { detail: reason } }))
    await page.goto(`/classic/bag/${id}`)
    const rows = page.getByRole('button', { name: /msgs/ })
    await expect(rows.first()).toBeVisible()
    await rows.filter({ hasNotText: 'no decoder' }).first().click()
    await expect(plotArea(page)).toBeVisible({ timeout: 15_000 })
    await rows.filter({ hasText: 'no decoder' }).click()
    await expect(page.getByRole('alert').filter({ hasText: reason }).last()).toBeVisible()
    await expect(plotArea(page)).toHaveCount(0)
    await expect(page.getByRole('link', { name: 'Open this bag\'s notebook' })).toHaveAttribute('href', `/n/nb-bag-${id}`)

    await page.getByRole('button', { name: 'Export', exact: true }).click()
    const dialog = page.getByRole('dialog', { name: 'Export data' })
    await expect(dialog).toContainText('Not exportable (no decoder): /gizmo')
    await expect(dialog.getByRole('checkbox', { name: '/gizmo' })).toHaveCount(0)
  })

  for (const [name, url] of [['Explorer', '/classic/bag/'], ['notebook', '/n/nb-bag-']]) {
    test(`${name}: an export says what it left out, and presets know the cameras`, async ({ page }) => {
      // Would catch: /cam_a exported to a table as sizes and encodings with
      // no word about the pixels, and a camera-only preset that picks its
      // topics by name (neither "/cam_a" nor "/cam_b" says camera or image).
      await page.goto(`${url}${bag.id}`)
      await page.getByRole('button', { name: 'Export', exact: true }).first().click()
      const dialog = page.getByRole('dialog', { name: 'Export data' })
      await dialog.locator('select:has(option[value="camera-only"])').selectOption('camera-only')
      for (const [topic, on] of [['/cam_a', true], ['/cam_b', true], ['/ramp', false]] as const) {
        await expect(dialog.getByRole('checkbox', { name: topic })).toBeChecked({ checked: on })
      }
      const out = join(bag.root, `cameras-${name}`)
      await dialog.getByLabel('Output directory').fill(out)
      await dialog.getByRole('button', { name: 'Export', exact: true }).click()
      await expect(dialog.getByTestId('export-result')).toContainText(`cameras-${name}`)
      const left = dialog.getByTestId('export-leftovers')
      await expect(left).toContainText('/cam_a: 1 field is not in the export: data (the pixels).')
      await expect(left).toContainText('export-frames')
    })
  }

  for (const [name, url] of [['Explorer', '/classic/bag/'], ['notebook', '/n/nb-bag-']]) {
    test(`${name}: a synced export has the anchor, method and tolerance of the dialog`, async ({ page }) => {
      // Would catch: a dialog that aligns to the busiest topic within 50 ms
      // whatever you need, and a setting that never reaches the file.
      await page.goto(`${url}${bag.id}`)
      await page.getByRole('button', { name: 'Export', exact: true }).first().click()
      const dialog = page.getByRole('dialog', { name: 'Export data' })
      await dialog.locator('select:has(option[value="hdf5"])').selectOption('csv')
      await dialog.getByRole('button', { name: 'None', exact: true }).click()
      await dialog.getByRole('checkbox', { name: '/ramp', exact: true }).check()
      await dialog.getByLabel('Synchronize topics before export').check()
      await expect(dialog).toContainText('Sync needs at least two topics.')
      await expect(dialog.getByLabel('Anchor')).toHaveCount(0)
      await dialog.getByRole('checkbox', { name: '/joints_grow', exact: true }).check()

      const rows = async (folder: string) => {
        const out = join(bag.root, `synced-${name}-${folder}`)
        await dialog.getByLabel('Output directory').fill(out)
        await dialog.getByRole('button', { name: 'Export', exact: true }).click()
        await expect(dialog.getByTestId('export-result')).toContainText(folder)
        const [head, ...lines] = readFileSync(join(out, 'synced.csv'), 'utf8').trim().split('\n').map(line => line.split(','))
        const value = lines.map(line => line[head.indexOf('joints_grow__position.0')])
        return { rows: lines.length, matched: value.filter(v => v && v !== 'NaN').length, at50ms: Number(value[5]) }
      }
      // /ramp is every 10 ms, /joints_grow every 100 ms with its time as the value.
      await dialog.getByLabel('Tolerance').fill('2O')
      await expect(dialog.getByRole('button', { name: 'Export', exact: true })).toBeDisabled()
      await dialog.getByLabel('Tolerance').fill('20')
      expect(await rows('tolerance')).toMatchObject({ rows: 2001, matched: 998 })   // 0 to 20 ms after 0 s, then 5 around each
      await dialog.getByLabel('Tolerance').fill('')
      await dialog.getByLabel('Method').selectOption('interpolate')
      expect((await rows('method')).at50ms).toBeCloseTo(0.05)
      await dialog.getByLabel('Anchor').selectOption('/joints_grow')
      expect(await rows('anchor')).toMatchObject({ rows: 200, matched: 200 })
      // Would catch: a table without a word on the topic picked for you.
      const said = dialog.getByTestId('export-leftovers')
      await expect(said).toContainText('Aligned to /joints_grow (interpolate, no limit on the tolerance).')
      await dialog.getByLabel('Anchor').selectOption('')
      await dialog.getByLabel('Method').selectOption('nearest')
      await dialog.getByLabel('Tolerance').fill('no limit')
      expect(await rows('no-limit')).toMatchObject({ rows: 2001, matched: 2001 })
      await expect(said).toContainText('Aligned to /ramp (nearest, no limit on the tolerance).')
    })
  }

  test('one bad frame doesn’t stop the viewer, and another camera starts over', async ({ page }) => {
    // Would catch: "Could not load frame 10" staying up for every later
    // frame, and /cam_b opening at /cam_a's frame.
    await page.goto(`/classic/bag/${bag.id}`)
    await topicRow(page, '/cam_a').click()
    await page.getByLabel('Frame', { exact: true }).fill('10')
    await expect(page.getByText(/Frame 10 on '\/cam_a' is damaged/)).toBeVisible()
    await page.getByRole('button', { name: 'Next' }).click()
    await expect(page.getByAltText('Frame 11')).toBeVisible()
    await expect(page.getByText(/^frame 11 \/ \d+ at \d+\.\d\ds$/)).toBeVisible()
    await topicRow(page, '/cam_b').click()
    await expect(page.getByText('frame 0 / 19 at 0.00s')).toBeVisible()
  })

  test('keyboard: pick a topic, open and close a dialog', async ({ page }) => {
    // Would catch: topic rows that never take the focus, and an export
    // dialog that ignores Escape and leaves the focus behind it.
    await page.goto(`/classic/bag/${bag.id}`)
    await topicRow(page, '/cam_a').focus()
    await page.keyboard.press('ArrowDown')
    await page.keyboard.press('ArrowDown')
    await expect(topicRow(page, '/fall')).toBeFocused()
    await page.keyboard.press('Enter')
    await expect(plotArea(page)).toBeVisible({ timeout: 15_000 })
    const opener = page.getByRole('button', { name: 'Export', exact: true })
    await opener.focus()
    await page.keyboard.press('Enter')
    const dialog = page.getByRole('dialog', { name: 'Export data' })
    await expect(dialog).toBeFocused()
    await page.keyboard.press('Shift+Tab')
    expect(await dialog.evaluate(el => el.contains(document.activeElement))).toBe(true)
    await page.keyboard.press('Escape')
    await expect(dialog).toHaveCount(0)
    await expect(opener).toBeFocused()
  })

  test('with 300 topics, the one clicked shows its chart in view', async ({ page }) => {
    // Would catch: a page 27,000 px tall where a click far down changes a
    // chart nobody can see.
    await page.route(/\/api\/bags\/\d+$/, async route => {
      const real = await (await route.fetch()).json()
      const ramp = real.topics.find((t: { name: string }) => t.name === '/ramp')
      const filler = Array.from({ length: 299 }, (_, i) => ({ ...ramp, name: `/a/sub_${i}` }))
      await route.fulfill({ json: { ...real, topics: [...filler, ramp] } })
    })
    await page.goto(`/classic/bag/${bag.id}`)
    await expect(page.getByLabel('Filter topics')).toBeVisible()
    expect(await page.evaluate(() => document.documentElement.scrollHeight)).toBeLessThan(2000)
    await topicRow(page, '/ramp').click()
    await expect(plotArea(page)).toBeInViewport({ ratio: 0.9, timeout: 15_000 })
    await page.getByLabel('Filter topics').fill('sub_29')
    await expect(page.getByRole('button', { name: /msgs$/ })).toHaveCount(10)   // 29 and 290 to 298
  })

  test('the Sync tab shows every column and says which rows it shows', async ({ page }) => {
    // Would catch: 12 columns and 50 rows shown as if that were all.
    await page.goto(`/classic/bag/${bag.id}`)
    await topicRow(page, '/ramp').click()
    await page.getByRole('button', { name: 'Sync', exact: true }).click()
    await page.getByLabel('/ramp', { exact: true }).check()
    await page.getByLabel('/joints_grow', { exact: true }).check()
    await page.getByRole('button', { name: 'Synchronize' }).click()
    await expect(page.getByRole('columnheader', { name: 'joints_grow__position.2' })).toBeAttached({ timeout: 10_000 })
    await expect(page.getByText(/^First 200 of .* rows, \d+ columns/)).toBeVisible()
  })

  test('the Sync tab aligns with the anchor, method and tolerance you set', async ({ page }) => {
    // Would catch: a tab with one row per message of the busiest topic and a
    // 50 ms match, and no way to ask for another; settings lost on reload.
    await page.goto(`/classic/bag/${bag.id}`)
    await topicRow(page, '/ramp').click()
    await page.getByRole('button', { name: 'Sync', exact: true }).click()
    for (const topic of ['/ramp', '/joints_grow']) await page.getByLabel(topic, { exact: true }).check()
    const align = page.getByRole('button', { name: 'Synchronize' })
    const joint = async () => {   // joint_0, whose position is its time, at 50 ms on /ramp
      const table = page.getByRole('region', { name: 'Synced rows' })
      await expect(table).toBeVisible({ timeout: 10_000 })
      const at = (await table.getByRole('columnheader').allTextContents()).indexOf('joints_grow__position.0')
      return table.locator('tbody tr').nth(5).locator('td').nth(at)
    }
    await align.click()
    await expect(page.getByText(/^First 200 of 2,001 rows/)).toBeVisible({ timeout: 10_000 })
    await expect(await joint()).toHaveText('0.1')
    // Would catch: rows matched within 50 ms under a field that says 20.
    const [rows, changed] = [page.getByRole('region', { name: 'Synced rows' }), page.getByText(/^The settings changed\./)]
    await page.getByLabel('Tolerance').fill('2O')
    await expect(align).toBeDisabled()
    await expect(rows).toHaveCount(0)
    await page.getByLabel('Tolerance').fill('20')
    await expect(changed).toBeVisible()
    await expect(rows).toHaveCount(0)
    await page.getByLabel('Tolerance').fill('')
    await expect(rows).toBeVisible()
    await expect(changed).toHaveCount(0)
    await page.getByLabel('Tolerance').fill('no limit')
    expect(await cutOff(page.getByLabel('Tolerance'))).toBe(false)
    await align.click()
    await expect(await joint()).toHaveText('0.1')
    await expect(page.getByText('One row per message on /ramp, with no limit on the time between matches.')).toBeVisible()
    await page.getByLabel('Tolerance').fill('20')
    await align.click()
    await expect(await joint()).toHaveText('—')
    await expect(page.getByText('One row per message on /ramp, matched within 20 ms.')).toBeVisible()
    await page.getByLabel('Anchor').selectOption('/joints_grow')
    await page.getByLabel('Method').selectOption('sample_and_hold')
    await align.click()
    await expect(page.getByText(/^200 rows/)).toBeVisible()

    await expect.poll(() => page.evaluate(() => JSON.stringify(history.state))).toContain('sample_and_hold')
    await page.reload()
    await expect(page.getByLabel('Anchor')).toHaveValue('/joints_grow')
    await expect(page.getByLabel('Method')).toHaveValue('sample_and_hold')
    await expect(page.getByLabel('Tolerance')).toHaveValue('20')
  })
})
