import { test, expect, type Locator, type Page } from '@playwright/test'
import { knownBag, withBag } from './knownBag'

// How the notebook writes numbers that are easy to write wrong, against
// tests/fixtures/odd_bags.py's hard_numbers: a drone that moves 6 m, a slope
// whose derivative is 0.3 but for its rounding, infinite and missing values,
// and a topic without a message.

let root: string
test.beforeAll(async ({ request }) => { root = (await knownBag(request)).root })

async function run(page: Page, command: string): Promise<Locator> {
  const cells = page.locator('.nb-cell')
  const before = await cells.count()
  const input = page.locator('.nb-cmd-input')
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
