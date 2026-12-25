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
})
