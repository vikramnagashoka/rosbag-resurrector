import { test, expect, type APIRequestContext, type Page } from '@playwright/test'

// The bridge: its built-in viewer, and the two Bridge pages that start it.

const PORT = 9333
const VIEWER = `http://127.0.0.1:${PORT}`

/** run-dashboard.sh puts this bag next to the indexed ones: 20 s, a 200 Hz IMU, 29 joints. */
async function robotBag(request: APIRequestContext): Promise<string> {
  const bags = await (await request.get('/api/bags')).json()
  return bags[0].path.replace(/[^/]+$/, 'robot_demo.mcap')
}

async function openViewer(page: Page, request: APIRequestContext, speed: number) {
  const started = await request.post('/api/bridge/start', {
    data: { mode: 'playback', bag_path: await robotBag(request), port: PORT, speed },
  })
  expect(started.ok(), await started.text()).toBe(true)
  await page.goto(VIEWER)
  await expect(page.locator('#state-text')).toHaveText('Waiting at the start. Press Play.')
}

const tick = (page: Page, name: string) =>
  page.locator('.topic-item', { has: page.getByText(name, { exact: true }) }).getByRole('checkbox').check()
const press = (page: Page, name: string) => page.getByRole('button', { name, exact: true }).click()
const plot = (page: Page, name: string) => page.getByRole('img', { name })

/** The newest time plotted, in seconds from the bag's start. */
const plotted = (page: Page) => page.evaluate('viewer.latest - viewer.start') as Promise<number>
const played = async (request: APIRequestContext): Promise<number> =>
  (await (await request.get(`${VIEWER}/api/status`)).json()).position_sec

test.beforeEach(async ({ request }) => { await request.post('/api/bridge/stop') })
test.afterEach(async ({ request }) => { await request.post('/api/bridge/stop') })

test.describe('Bridge viewer', () => {
  test('plots busy topics at 2x without internet, and Pause answers at once', async ({ page, request }) => {
    // Would catch: Plotly loaded from a CDN, so an offline viewer stayed
    // blank; one full redraw per message, so the plot fell behind and a
    // Pause click took 24 s; the speed box showing 1x for a 2x bridge.
    const outside: string[] = []
    await page.route(url => url.hostname !== '127.0.0.1', route => {
      outside.push(route.request().url())
      return route.abort()
    })
    const errors: string[] = []
    page.on('pageerror', e => errors.push(e.message))

    await openViewer(page, request, 2)
    await expect(page.locator('#speed-select')).toHaveValue('2')
    await tick(page, '/imu/data')
    await tick(page, '/joint_states')
    await press(page, 'Play')
    await expect(page.locator('#state-text')).toHaveText('Playing')
    await page.waitForTimeout(3_000)

    const now = await played(request)
    expect(now).toBeGreaterThan(4)
    expect(now - await plotted(page), 'the plot keeps up').toBeLessThan(2)

    const clicked = Date.now()
    await press(page, 'Pause')
    await expect(page.locator('#state-text')).toHaveText('Paused')
    expect(Date.now() - clicked).toBeLessThan(2_000)
    const paused = await plotted(page)
    await page.waitForTimeout(500)
    expect(await plotted(page)).toBeCloseTo(paused, 1)

    // Something is drawn: more colours than a grid on a background.
    const colours = await plot(page, '/imu/data angular_velocity').evaluate((canvas: HTMLCanvasElement) => {
      const { data } = canvas.getContext('2d')!.getImageData(0, 0, canvas.width, canvas.height)
      const found = new Set<string>()
      for (let i = 0; i < data.length; i += 4) if (data[i + 3] === 255) found.add(data.slice(i, i + 3).join())
      return [...found]
    })
    expect(colours).toEqual(expect.arrayContaining(['51,140,237', '231,102,36', '0,168,136']))

    expect(outside).toEqual([])
    expect(errors).toEqual([])
  })

  test('shows all 29 joints and says what is left out', async ({ page, request }) => {
    // Would catch: a humanoid's joint lists dropped without a word, so
    // /joint_states never got a plot.
    await openViewer(page, request, 4)
    await tick(page, '/joint_states')
    await tick(page, '/lidar/scan')
    await press(page, 'Play')
    const position = page.locator('.panel', { has: page.getByRole('heading', { name: 'position' }) })
    await expect(position.locator('.legend [aria-pressed]')).toHaveCount(29)
    await expect(position.locator('.legend [aria-pressed="true"]')).toHaveCount(8)
    await position.getByRole('button', { name: 'Show all 29' }).click()
    await expect(position.locator('.legend [aria-pressed="true"]')).toHaveCount(29)
    await expect(position.locator('.legend .value').last()).not.toHaveText('-')
    await expect(page.locator('.card .note', { hasText: 'Left out: ranges (360 numbers)' })).toBeVisible()
  })

  test('says of each topic on a line of its own what failed to decode', async ({ page, request }) => {
    // Would catch: the sentences of five topics run together.
    const failed = Object.fromEntries(['/a', '/b', '/c', '/d', '/e', '/f', '/g'].map(t => [t, { messages: 2, first_error: 'cut short' }]))
    await page.route('**/api/status', async route => {
      const answer = await route.fetch()
      await route.fulfill({ response: answer, json: { ...await answer.json(), failed_to_decode: failed } })
    })
    await openViewer(page, request, 1)
    const lines = page.locator('#failed > div')
    await expect(lines).toHaveCount(6)
    await expect(lines.first()).toHaveText('/a: 2 messages so far failed to decode, so nothing is drawn there. The first error: cut short')
    await expect(lines.last()).toHaveText('And 2 more topics.')
  })

  test('seeks to the place on the slider, and Play at the end starts again', async ({ page, request }) => {
    // Would catch: a seek landing at the start of the bag, old points left
    // on the plot after it, and Play doing nothing at the end of the bag.
    await openViewer(page, request, 1)
    await tick(page, '/imu/data')
    await page.getByRole('slider', { name: 'Position' }).fill('12')
    await expect(page.locator('#time-display')).toHaveText('12.0 s / 20.0 s')
    await press(page, 'Play')
    await expect(plot(page, '/imu/data angular_velocity')).toBeVisible()
    expect(await plotted(page)).toBeGreaterThan(11.9)

    await page.getByRole('slider', { name: 'Position' }).fill('19.7')
    await expect(page.locator('#state-text')).toHaveText('At the end. Play starts it again.')
    await press(page, 'Play')
    await expect(page.locator('#state-text')).toHaveText('Playing')
    await expect.poll(() => plotted(page)).toBeLessThan(10)
  })
})

for (const path of ['/classic/bridge', '/n/bridge']) {
  test(`Bridge page ${path}: a wrong port is explained, and the state is the bridge's own`, async ({ page, request }) => {
    // Would catch: a blank port waiting 10 s for "port 0", port 80 "already
    // in use: Permission denied", 99999 "Internal Server Error"; Play at the
    // end toasting "Sent play" with nothing playing.
    await page.goto(path)
    await page.getByPlaceholder('/path/to/recording.mcap').fill(await robotBag(request))
    const port = page.getByLabel('Port')
    for (const wrong of ['', '80', '99999']) {
      await port.fill(wrong)
      await expect(port).toHaveValue(wrong)
      await page.getByRole('button', { name: 'Start bridge' }).click()
      await expect(page.getByRole('alert').last()).toContainText('port from 1024 to 65535')
    }

    await port.fill(String(PORT))
    await page.getByLabel('Speed').fill('20')
    await page.getByRole('button', { name: 'Start bridge' }).click()
    const state = page.getByRole('status')
    await expect(state).toHaveText('Waiting at the start: 0.0 s of 20.0 s, 20x. Press play.', { timeout: 15_000 })
    await expect(page.getByText('Only this computer can connect.')).toBeVisible()

    await page.getByRole('button', { name: 'play', exact: true }).click()
    await expect(state).toContainText('Playing')
    await expect(state).toContainText('At the end: 20.0 s of 20.0 s')
    await page.getByRole('button', { name: 'play', exact: true }).click()
    await expect(state).toContainText('Playing')
  })
}
