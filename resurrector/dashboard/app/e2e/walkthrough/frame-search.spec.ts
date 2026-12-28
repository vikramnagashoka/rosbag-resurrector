import { mockFrameSearch } from '../frameSearchMock'
import { test, expect } from './fixtures'

// Walkthrough: find a moment by describing it, and open it. CI has no CLIP
// model, so the searches get fixed replies (../frameSearchMock.ts); the real
// routes are tested in tests/test_frame_search.py.

test('find a moment by describing it, then open that frame', async ({ page, request, caption }) => {
  // Would catch: results that don't say which bag and when, a link that opens
  // the bag instead of the frame, results lost on Back, and a failed search
  // that looks like an empty one.
  const mock = await mockFrameSearch(page, request)
  await page.goto('/classic/search')
  await caption('Describe what to look for (search replies are fixed in this recording: CI has no CLIP model)')
  await page.getByLabel('What to look for').fill('a red box')
  await page.getByRole('button', { name: 'Search', exact: true }).click()

  await caption('How many frames matched and how many are shown; each says its bag, camera and time in the bag')
  await expect(page.getByRole('status')).toHaveText('Showing the best 20 of 28 matching frames for “a red box”')
  const first = page.locator('a[href*="frame="]').first()
  await expect(first).toContainText('warehouse_run.mcap')
  await expect(first).toContainText('8.00 s')

  await caption('Clips: one result for the whole moment, with its best frame')
  await page.getByLabel(/Return clips/).check()
  await page.getByRole('button', { name: 'Search', exact: true }).click()
  await expect(first).toContainText('8.0 s to 10.8 s')

  await caption('A result opens that camera at that frame')
  await first.click()
  await expect(page.getByText('frame 80 / 199 at 8.00s')).toBeVisible()
  await expect(page.getByAltText('Frame 80')).toBeVisible()

  await caption('Back: the search and its results are still there')
  await page.goBack()
  await expect(page.getByRole('status')).toHaveText('1 matching clip for “a red box”')

  await caption('Bags with cameras not indexed yet stay listed, with the command that indexes them')
  await page.locator('summary').click()
  await expect(page.getByText('night_shift.mcap')).toBeVisible()

  await caption('When the search cannot run, the page says why')
  mock.fail = { status: 503, detail: { kind: 'clip_model_unavailable', message:
    "The CLIP model clip-ViT-B-32 (about 600 MB) isn't on this machine and couldn't be downloaded. Connect to the internet and try again; it's needed once." } }
  await page.getByRole('button', { name: 'Search', exact: true }).click()
  await expect(page.getByText("The search didn't run.")).toBeVisible()
  await expect(page.getByText(/Connect to the internet and try again/).last()).toBeVisible()
  await caption('Done: from a description to the frame, and a reason when it fails')
})
