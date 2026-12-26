import { test, expect, type Locator, type Page } from '@playwright/test'
import { knownBag, withBag } from './knownBag'

// How the notebook writes numbers that are easy to write wrong, against
// tests/fixtures/odd_bags.py's hard_numbers: a drone that moves 6 m, a slope
// whose derivative is 0.3 but for its rounding, infinite and missing values,
// a topic with a message every 4 s, and topics without one.

let root: string
test.beforeAll(async ({ request }) => { root = (await knownBag(request)).root })

async function run(page: Page, command: string): Promise<Locator> {
  const cells = page.locator('.nb-cell'), input = page.locator('.nb-cmd-input')
  await expect(input).toBeVisible()
  const before = await cells.count()
  await input.fill(command)
  await input.press('Enter')
  await expect(cells).toHaveCount(before + 1)
  return cells.nth(before)
}

test('values that differ are written apart', async ({ page, request }) => {
  // Would catch: a flight from latitude 47.397712 to 47.397772 with lowest,
  // mean, highest, both ends of the axis and every cursor value "47.40".
  await withBag(request, root, 'hard_numbers', 'drone', async ({ id }) => {
    await page.goto(`/n/nb-bag-${id}`)
    const stats = await run(page, 'bf["/fix"].stats()')
    const latitude = stats.getByRole('row', { name: /^latitude/ }).getByRole('cell')
    await expect(latitude).toHaveText(['latitude', '101', '47.3977120', '47.3977420', '47.3977720', '1.749e-5'])
    // A constant is written out, not padded.
    await expect(stats.getByRole('row', { name: /^altitude/ }).getByRole('cell').nth(2)).toHaveText('488.30')

    const plot = await run(page, 'bf["/fix"].plot()')
    for (const name of ['longitude', 'altitude']) await plot.getByTitle(`Hide ${name}`).click()
    await expect(plot.locator('.nb-chart-y')).toHaveText(['47.3977720', '47.3977120'])
    const box = (await plot.locator('.nb-chart-wrap').boundingBox())!
    await page.mouse.move(box.x + box.width / 2, box.y + 40)
    await expect(plot.getByRole('button', { name: /latitude/ })).toContainText('47.3977420')

    const scalar = await run(page, 'bf["/fix"].query("pl.col(\\"latitude\\").max()")')
    await expect(scalar.locator('.nb-query-scalar')).toContainText('47.39777')
  })
})

test('statistics count infinite values apart from missing ones', async ({ page, request }) => {
  // Would catch: 20 messages with "no value", 10 of which hold infinity.
  await withBag(request, root, 'hard_numbers', 'dropouts', async ({ id }) => {
    await page.goto(`/n/nb-bag-${id}`)
    const cell = await run(page, 'bf["/dropouts"].stats()')
    await expect(cell.getByRole('columnheader')).toHaveText(['field', 'count', 'min', 'mean', 'max', 'σ', 'infinite', 'no value'])
    await expect(cell.getByRole('row', { name: /^data/ }).getByRole('cell')).toHaveText(['data', '81', '1.500', '1.500', '1.500', '0', '10', '10'])
  })
})

test('the derivative of a steady slope is a flat line', async ({ page, request }) => {
  // Would catch: rounding in the thirteenth digit drawn as noise over the
  // whole height, between two ends that both read 0.3000.
  await withBag(request, root, 'hard_numbers', 'slope', async ({ id }) => {
    await page.goto(`/n/nb-bag-${id}`)
    const cell = await run(page, 'bf["/steady"].derivative("data")')
    await expect(cell.locator('.nb-chart-y')).toHaveText(['0.3000'])
    const heights = await cell.locator('.nb-chart polyline').evaluateAll(
      lines => [...new Set(lines.flatMap(l => l.getAttribute('points')!.split(' ').map(p => p.split(',')[1])))])
    expect(heights).toEqual(['100.00'])

    // The Explorer's preview, and the row it adds.
    await page.goto(`/classic/bag/${id}?topic=/steady`)
    const axis = (plot: Locator, name: string) => plot.evaluate((el: any, axis) => el._fullLayout[axis].range, name)
    await page.getByRole('button', { name: /Transform/ }).first().click()
    const dialog = page.getByRole('dialog')
    await expect(dialog.locator('.js-plotly-plot')).toBeVisible()
    for (const end of await axis(dialog.locator('.js-plotly-plot'), 'yaxis')) expect(Math.abs(end - 0.3)).toBeCloseTo(0.003, 5)
  })
})

test('a topic without messages says so, whatever the cell', async ({ page, request }) => {
  // Would catch: "No numeric series to plot on /quiet.", as if it held text,
  // and "there's no column 'data' here. It has ." from a formula.
  await withBag(request, root, 'hard_numbers', 'quiet', async ({ id }) => {
    await page.goto(`/n/nb-bag-${id}`)
    for (const [command, says] of [
      ['bf["/quiet"].plot()', '/quiet has no messages in this bag.'],
      ['bf["/quiet"].stats()', '/quiet has no messages in this bag.'],
      ['bf["/quiet"].derivative("data")', '/quiet has no messages in this bag.'],
      ['bf["/quiet"].query(pl.col("data") * 2)', '/quiet has no messages in this bag.'],
      ['bf["/dark"].frame(0)', '/dark has no messages in this bag.'],
      ['bf.sync(["/quiet", "/quiet_too"])', '/quiet has no messages in this bag. /quiet_too has no messages in this bag.'],
    ]) {
      const cell = await run(page, command)
      await expect(cell.getByText(says, { exact: true }), command).toHaveCount(1)
      await expect(cell.getByRole('alert'), command).toHaveCount(0)
    }
    await page.goto(`/classic/bag/${id}?topic=/quiet`)
    await expect(page.getByText('No messages on /quiet.', { exact: true })).toBeVisible()
  })
})

test('a counter with 16 digits moves in a query as it does in the bag', async ({ page, request }) => {
  // Would catch: pl.col("data") of an encoder drawn as a flat line with one
  // number beside it, as if its steps were a formula's rounding.
  await withBag(request, root, 'many_fields', 'encoder', async ({ id }) => {
    await page.goto(`/n/nb-bag-${id}`)
    const heights = async (cell: Locator) => new Set(await cell.locator('.nb-chart polyline').evaluateAll(
      lines => lines.flatMap(l => l.getAttribute('points')!.split(' ').map(p => p.split(',')[1]))))
    const cell = await run(page, 'bf["/encoder"].query("pl.col(\\"data\\")")')
    await expect(cell.locator('.nb-chart-y')).toHaveCount(2)
    expect((await heights(cell)).size).toBeGreaterThan(50)
    // Would catch: 9007199254740992 in the table for every second message.
    await expect(cell.locator('.nb-query-table tbody td:last-child')).toHaveText(
      Array.from({ length: 8 }, (_, i) => `900719925474099${2 + i}`))
    const one = await run(page, 'bf["/encoder"].query("pl.col(\\"data\\").max()")')
    await expect(one.locator('.nb-query-scalar')).toContainText('9007199254741092')
  })
})

test('each of fourteen lines has one dot, at the cursor', async ({ page, request }) => {
  // Would catch: dots left where the cursor was before, once a line had been
  // hidden and shown: the colours start over after twelve lines.
  await withBag(request, root, 'many_fields', 'many', async ({ id }) => {
    await page.goto(`/n/nb-bag-${id}`)
    const cell = await run(page, 'bf["/many"].plot()')
    await cell.getByRole('button', { name: 'All', exact: true }).click()
    const box = (await cell.locator('.nb-chart-wrap').boundingBox())!
    const hover = (at: number) => page.mouse.move(box.x + box.width * at, box.y + 60)
    await hover(0.3)
    await expect(cell.locator('circle')).toHaveCount(14)
    for (const name of ['q00', 'q01', 'q02']) await cell.getByTitle(`Hide ${name}`).click()
    await hover(0.6)
    for (const name of ['q00', 'q01', 'q02']) await cell.getByTitle(`Show ${name}`).click()
    await hover(0.8)
    await expect.poll(() => cell.locator('circle').evaluateAll(dots => dots.map(d => d.getAttribute('cx'))))
      .toEqual(Array(14).fill('800'))
  })
})

test('a slow topic has a rate', async ({ page, request }) => {
  // Would catch: "3 · 0Hz" beside a topic with a message every 4 seconds.
  await withBag(request, root, 'hard_numbers', 'slow', async ({ id }) => {
    await page.goto(`/classic/bag/${id}?topic=/slow`)
    await expect(page.getByText('3 · 0.25 Hz', { exact: true })).toBeVisible()
    await expect(page.getByText('101 · 10.0 Hz', { exact: true })).toHaveCount(3)

    const plot = page.locator('div:not([role=region]) > .js-plotly-plot .nsewdrag').first()
    const box = (await plot.boundingBox())!
    await page.mouse.move(box.x + 5, box.y + 40)
    await page.mouse.down()
    await page.mouse.move(box.x + box.width - 5, box.y + 40, { steps: 8 })
    await page.mouse.up()
    await page.getByRole('button', { name: /^Explain/ }).click()
    const row = page.getByRole('row', { name: /^\/slow / }).getByRole('cell')
    await expect(row.last()).toHaveText('0.25 Hz')
  })
})
