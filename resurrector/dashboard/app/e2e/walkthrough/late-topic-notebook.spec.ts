import { knownBag } from '../knownBag'
import { test, expect } from './fixtures'

// Walkthrough: time, statistics and saved notebooks, on a bag whose values
// can be checked by eye. /late_ramp holds its own time in seconds and starts
// at 8 s; /spiky is 0 with a 100 on every 40th message.

test('read a topic that starts late, check its numbers, and find the notebook again', async ({ page, caption, request }) => {
  // Would catch: a late topic's window naming other seconds than the chart,
  // statistics of the plotted points instead of the messages, and a notebook
  // that is empty after a visit to the Library.
  const bag = await knownBag(request)
  await page.goto(`/n/nb-bag-${bag.id}`)
  await expect(page.locator('.nb-title')).toHaveText('known_values', { timeout: 10_000 })
  const command = page.locator('.nb-cmd-input')
  const cells = page.locator('.nb-cell')

  await caption('/late_ramp starts 8 s into the bag, and its value is its time in seconds')
  await command.fill('bf["/late_ramp"].plot()')
  await command.press('Enter')
  const plot = cells.nth(0)
  await expect(plot.locator('.nb-chart-xaxis')).toHaveText('8.0s11.0s14.0s17.0s20.0s', { timeout: 10_000 })

  await caption('Under the cursor, value and time agree')
  const chart = plot.locator('.nb-chart-wrap')
  const box = (await chart.boundingBox())!
  await page.mouse.move(box.x + box.width * 0.25, box.y + box.height / 2, { steps: 4 })
  const time = parseFloat(await plot.locator('.nb-cursor-readout').innerText())
  await expect(plot.locator('.nb-legend-val')).toHaveText(/\d/)   // read from the bag once the cursor rests
  const value = parseFloat(await plot.locator('.nb-legend-val').innerText())
  expect(time).toBeCloseTo(11, 1)
  expect(Math.abs(value - time)).toBeLessThan(0.02)

  await caption('Drag over part of it: the readout and the command name the same seconds')
  await page.mouse.move(box.x + box.width * 0.5, box.y + box.height / 2)
  await page.mouse.down()
  await page.mouse.move(box.x + box.width * 0.6, box.y + box.height / 2, { steps: 8 })
  await page.mouse.up()
  const [from, to] = (await plot.locator('.nb-sel-readout').innerText()).match(/\d+\.\d+/g)!.map(Number)
  expect(from).toBeCloseTo(14, 1)
  expect(to).toBeCloseTo(15.2, 1)
  await expect(plot.locator('.nb-cell-cmd')).toHaveText(`bf["/late_ramp"].select(${from}, ${to})`)

  await caption('Explain looks at those seconds too')
  await plot.getByRole('button', { name: /Explain/ }).click()
  await expect(plot.getByText(`${from.toFixed(2)}s–${to.toFixed(2)}s`).last()).toBeVisible()

  await caption('Statistics count all 10,001 messages: mean 2.5, not the plot’s 50')
  await command.fill('bf["/spiky"].stats()')
  await command.press('Enter')
  await expect(cells.nth(1).locator('tbody tr')).toHaveText(/10,001\s*0\s*2\.500\s*100\s*15\.61/)

  await caption('A topic that isn’t in the bag is a sentence, not a broken cell')
  await command.fill('bf["/lateramp"].plot()')
  await expect(page.locator('.nb-palette')).toContainText('This bag has no topic /lateramp.')
  await command.fill('')
  await command.press('Escape')

  await caption('Go to the Library, then come back')
  await page.getByRole('link', { name: 'Library' }).click()
  await page.waitForURL(/\/n\/library$/)
  await page.goto('/n')
  await expect(cells).toHaveCount(2)
  await expect(plot.locator('.nb-cell-cmd')).toHaveText(`bf["/late_ramp"].select(${from}, ${to})`)

  await caption('Done: the notebook is as you left it')
})
