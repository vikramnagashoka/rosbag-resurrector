import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { knownBag } from '../knownBag'
import { test, expect } from './fixtures'

test('pick which topic supplies the rows of a synced table', async ({ page, caption, request }) => {
  // Would catch an anchor that changes the command but leaves rows on the
  // old timeline, disappears on reload, or survives removal of its topic.
  const bag = await knownBag(request)
  await page.goto(`/n/nb-bag-${bag.id}`)
  await expect(page.locator('.nb-title')).toHaveText('known_values', { timeout: 10_000 })
  const command = page.locator('.nb-cmd-input')
  const cell = page.locator('.nb-cell').first()
  const anchor = cell.getByLabel('Anchor')
  const count = cell.locator('.nb-table-foot').first()
  const firstTime = cell.locator('tbody tr').first().locator('td').first()

  await caption('By default the table has one row per message on the busiest topic, /ramp')
  await command.fill('bf.sync(["/ramp", "/late_ramp"])')
  await command.press('Enter')
  await expect(count).toContainText('First 50 of 2,001 rows', { timeout: 10_000 })
  await expect(firstTime).toHaveText(/^0\.0+s$/)

  await caption('Use /late_ramp as the anchor. Its 1,201 messages start at 8 seconds.')
  await anchor.selectOption('/late_ramp')
  await expect(count).toContainText('First 50 of 1,201 rows')
  await expect(firstTime).toHaveText(/^8\.0+s$/)
  await expect(cell.locator('.nb-cell-cmd')).toContainText('anchor="/late_ramp"')

  await caption('Reopen the notebook on the same timeline')
  await page.reload()
  await expect(anchor).toHaveValue('/late_ramp')
  await expect(count).toContainText('First 50 of 1,201 rows')

  await caption('Remove /late_ramp and the anchor goes back to Auto')
  await cell.getByRole('button', { name: 'Leave out /late_ramp' }).click()
  await expect(anchor).toHaveValue('')
  await expect(cell).toContainText('Sync needs at least two topics.')

  await caption('Add /fall and the rows start at the beginning again')
  await cell.getByLabel('Add a topic').selectOption('/fall')
  await expect(count).toContainText('First 50 of 2,001 rows')
  await expect(firstTime).toHaveText(/^0\.0+s$/)

  await caption('Type another tolerance: the old rows go, and Enter brings the new ones')
  await cell.getByLabel('Tolerance').fill('no limit')
  await expect(cell.getByText('The settings changed. Press Enter to see their rows.')).toBeVisible()
  await expect(count).toHaveCount(0)
  await cell.getByLabel('Tolerance').press('Enter')
  await expect(count).toContainText('First 50 of 2,001 rows')
  await expect(cell.locator('.nb-cell-cmd')).toContainText('tolerance_ms="no limit"')
})

test('the Sync tab and the export take an anchor, a method and a tolerance too', async ({ page, caption, request }) => {
  // Would catch: the settings of the notebook's sync cell missing where the
  // classic Explorer aligns topics and where the table goes to a file.
  const bag = await knownBag(request)
  await page.goto(`/classic/bag/${bag.id}`)
  await page.getByRole('button', { name: /^\/ramp / }).click()
  await page.getByRole('button', { name: 'Sync', exact: true }).click()

  await caption('Classic Explorer: /late_ramp as the anchor gives its 1,201 rows, from 8 seconds on')
  for (const topic of ['/ramp', '/late_ramp']) await page.getByLabel(topic, { exact: true }).check()
  await page.getByLabel('Anchor').selectOption('/late_ramp')
  await page.getByLabel('Method').selectOption('sample_and_hold')
  await page.getByLabel('Tolerance').fill('20')
  await page.getByRole('button', { name: 'Synchronize' }).click()
  await expect(page.getByText(/^First 200 of 1,201 rows/)).toBeVisible({ timeout: 10_000 })

  await caption('A tolerance that isn’t a number says so, and nothing runs with the default instead')
  await page.getByLabel('Tolerance').fill('2O')
  await expect(page.getByText('The tolerance must be a number of milliseconds, 0 or more, or “no limit”.')).toBeVisible()
  await expect(page.getByRole('button', { name: 'Synchronize' })).toBeDisabled()

  await caption('The export dialog has the same three once topics are synchronized')
  await page.getByRole('button', { name: 'Export', exact: true }).first().click()
  const dialog = page.getByRole('dialog', { name: 'Export data' })
  await dialog.locator('select:has(option[value="hdf5"])').selectOption('csv')
  await dialog.getByRole('button', { name: 'None', exact: true }).click()
  for (const topic of ['/ramp', '/late_ramp']) await dialog.getByRole('checkbox', { name: topic, exact: true }).check()
  await dialog.getByLabel('Synchronize topics before export').check()
  await dialog.getByLabel('Anchor').selectOption('/late_ramp')
  await dialog.getByLabel('Tolerance').fill('20')
  const out = join(bag.root, 'synced-walkthrough')
  await dialog.getByLabel('Output directory').fill(out)
  await dialog.getByRole('button', { name: 'Export', exact: true }).click()
  await expect(dialog.getByTestId('export-result')).toContainText('synced-walkthrough')
  expect(readFileSync(join(out, 'synced.csv'), 'utf8').trim().split('\n')).toHaveLength(1202)   // with the header

  await caption('LeRobot has its own frame grid, so the three go away')
  await dialog.locator('select:has(option[value="hdf5"])').selectOption('lerobot')
  await expect(dialog.getByLabel('Anchor')).toHaveCount(0)
})
