import { test, expect } from './fixtures'

test('check the output folder before exporting a recording', async ({ page, caption }) => {
  // Would catch an empty edit silently reverting to the suggested folder.
  await page.goto('/classic')
  await caption('Open the scene demo in the classic dashboard')
  await page.getByText(/scene_demo\.mcap/).first().click()
  await page.waitForURL(/\/classic\/bag\/\d+/)
  const open = page.getByRole('button', { name: 'Export', exact: true })
  await expect(open).toBeVisible()

  await caption('Open Export and check the suggested folder for this recording')
  await open.click()
  const dialog = page.locator('div:has(> h2:text-is("Export Data"))')
  const folder = dialog.getByLabel('Output directory')
  const run = dialog.getByRole('button', { name: /^Export/ }).last()
  // Upload tests can leave a second scene_demo.mcap. Its parent folder then
  // distinguishes each recording in the suggested output directory.
  await expect(folder).toHaveValue(/\/export\/(?:[^/]+_)?scene_demo$/)

  await caption('Clearing the folder pauses the export until you choose a destination')
  await folder.fill('')
  await expect(dialog.getByText('Enter an output folder.')).toBeVisible()
  await expect(run).toBeDisabled()

  await caption('Enter a new folder to enable Export again')
  await folder.fill('./export/scene-review')
  await expect(folder).toHaveValue('./export/scene-review')
  await expect(run).toBeEnabled()
})
