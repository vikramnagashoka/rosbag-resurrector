import { test, expect } from './fixtures'

// Walkthrough: replay a bag through the bridge and look at it in the
// bridge's own viewer, started from the notebook's Bridge page.

const PORT = 9334

test.beforeEach(async ({ request }) => { await request.post('/api/bridge/stop') })
test.afterEach(async ({ request }) => { await request.post('/api/bridge/stop') })

test('replay a bag through the bridge and plot it in the viewer', async ({ page, caption, request }) => {
  // Would catch: the Bridge page starting a bridge that never plays, or a
  // viewer without plots, state or a seek that lands where it says.
  const bags = await (await request.get('/api/bags')).json()
  const bag = bags[0].path.replace(/[^/]+$/, 'robot_demo.mcap')

  await page.goto('/n/bridge')
  await caption('Start a bridge for a recorded bag, at 2x')
  await page.getByPlaceholder('/path/to/recording.mcap').fill(bag)
  await page.getByLabel('Speed').fill('2')
  await page.getByLabel('Port').fill(String(PORT))
  await page.getByRole('button', { name: 'Start bridge' }).click()
  await expect(page.getByRole('status')).toContainText('Waiting at the start', { timeout: 15_000 })
  await expect(page.getByText('Only this computer can connect.')).toBeVisible()

  await caption('Open the bridge\'s viewer (it needs no internet)')
  await page.goto(await page.getByRole('link', { name: `http://127.0.0.1:${PORT}/` }).getAttribute('href') ?? '')
  await expect(page.locator('#state-text')).toHaveText('Waiting at the start. Press Play.')

  await caption('Tick the IMU and press Play')
  await page.locator('.topic-item', { hasText: '/imu/data' }).getByRole('checkbox').check()
  await page.getByRole('button', { name: 'Play', exact: true }).click()
  await expect(page.locator('#state-text')).toHaveText('Playing')
  await expect(page.getByRole('img', { name: '/imu/data angular_velocity' })).toBeVisible()
  await page.waitForTimeout(2_000)

  await caption('Pause, then point at a plot to read its values at that time')
  await page.getByRole('button', { name: 'Pause', exact: true }).click()
  await expect(page.locator('#state-text')).toHaveText('Paused')
  await page.getByRole('img', { name: '/imu/data angular_velocity' }).hover()
  await expect(page.locator('.legend .value').first()).not.toHaveText('-')

  await caption('Go to 15 s and play on')
  await page.getByRole('slider', { name: 'Position' }).fill('15')
  await expect(page.locator('#time-display')).toHaveText('15.0 s / 20.0 s')
  await page.getByRole('button', { name: 'Play', exact: true }).click()
  await expect(page.locator('#state-text')).toHaveText('Playing')

  await caption('At the end the viewer says so, and Play starts the bag again')
  await expect(page.locator('#state-text')).toHaveText('At the end. Play starts it again.', { timeout: 10_000 })
})
