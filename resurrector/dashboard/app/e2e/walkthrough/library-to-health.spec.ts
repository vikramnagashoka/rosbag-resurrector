import { test, expect } from './fixtures'

// Walkthrough: the core first-run flow, recorded as PR evidence and kept as a
// regression test. It is also the template for new walkthroughs: one user
// goal per test, a caption before each step, and an assertion after each step
// on what the user should now see.

test('open a bag from the Library, run a health report, plot a signal', async ({ page, caption }) => {
  // Would catch: the Library not opening a bag in the notebook, or the health
  // and plot cells not rendering real data for it.
  await page.goto('/n/library')
  await caption('The Library lists the indexed bags')
  const card = page.locator('.nb-lib-card').first()
  await expect(card).toBeVisible({ timeout: 10_000 })

  await caption('Open a bag: it becomes the active notebook')
  await card.click()
  await page.waitForURL(/\/n\/nb-bag-\d+$/)
  await expect(page.locator('.nb-header-meta')).toContainText('topics')

  await caption('Add a health report for the whole bag')
  await page.getByRole('button', { name: /Health report/ }).click()
  await expect(page.getByRole('img', { name: /Health score/ })).toBeVisible({ timeout: 10_000 })
  await expect(page.getByText(/topics checked/)).toBeVisible()

  // The demo bag's only numeric topic is /lidar/points, whose fields are
  // per-scan sizes: the lines are flat, and the caption says so.
  await caption('Plot a topic: /lidar/points, whose per-scan sizes stay constant in this demo bag')
  await page.getByRole('button', { name: /Plot signal/ }).click()
  await expect(page.locator('.nb-chart')).toBeVisible({ timeout: 10_000 })
  await expect(page.getByText('bf["/lidar/points"].plot()')).toBeVisible()
  await expect(page.locator('.nb-chart polyline')).not.toHaveCount(0)

  // The failure path: /tf holds only nested transform arrays.
  await caption('A topic with no numeric fields says so instead of drawing an empty chart')
  await page.locator('.nb-cell-select').selectOption('/tf')
  await expect(page.getByText('No numeric series to plot on /tf.')).toBeVisible({ timeout: 10_000 })

  await caption('Done: a health report and a plot from one bag, no code written')
})
