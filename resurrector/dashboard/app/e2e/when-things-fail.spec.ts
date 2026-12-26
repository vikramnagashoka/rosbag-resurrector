import { copyFileSync, existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { test, expect, type APIRequestContext, type Page } from '@playwright/test'
import { capabilitiesFor, exportPresetsFor } from '../src/exportPresetFixtures'
import { addCopies, knownBag, listBags, removeCopies } from './knownBag'

// What the dashboard says when something is wrong (a bag that isn't there, an
// old address, a stopped dashboard, no internet, a file in the way), and the
// pages that list and compare many bags. Against the real backend except
// where a test says otherwise.

let bag: { id: number; root: string }
test.beforeAll(async ({ request }) => { bag = await knownBag(request) })

const addBags = (request: APIRequestContext, folder: string, files: string[]) => addCopies(request, bag.root, folder, files)
const removeBags = (request: APIRequestContext, folder: string) => removeCopies(request, bag.root, folder)

const width = (page: Page) => page.evaluate(() => document.documentElement.scrollWidth)

test.describe('A bag that can’t be opened', () => {
  for (const [path, why] of [
    ['/classic/bag/99999', 'Bag 99999 isn\'t in the index.'],
    ['/classic/bag/abc', '“abc” isn\'t a bag.'],
    ['/classic/bag/99999/health', 'Bag 99999 isn\'t in the index.'],
  ]) {
    test(`${path} says so and leads to the Library`, async ({ page }) => {
      // Would catch: "Loading..." for ever, with the reason in a toast that
      // is gone after 8 seconds, or raw validation JSON for /bag/abc.
      await page.goto(path)
      const problem = page.getByRole('alert')
      await expect(problem).toContainText(why)
      await expect(problem).toHaveCount(1)  // the page's own requests don't each add a toast
      await expect(page.getByText('Loading')).toHaveCount(0)
      await problem.getByRole('link', { name: 'Go to the Library' }).click()
      await expect(page).toHaveURL(/\/classic$/)
    })
  }

  test('a deleted file is marked in both Libraries, named on its page, and can be removed', async ({ page, request }) => {
    // Would catch: "Internal Server Error" on every view of a bag whose file
    // was moved, a list that doesn't say which, and no way to take it out.
    const [gone] = await addBags(request, 'moved', ['gone.mcap'])
    rmSync(gone.path)
    try {
      await page.goto('/classic')
      const row = page.getByRole('link', { name: /gone\.mcap/ })
      await expect(row).toContainText('File missing. If you moved it, scan the folder it\'s in now.')
      await row.click()
      await expect(page.getByRole('alert')).toContainText('gone.mcap: file missing')
      await expect(page.getByRole('alert')).toContainText(gone.path)

      // The notebook: in the rail, over its cells, and not to be picked for another.
      await page.goto(`/n/nb-bag-${gone.id}`)
      await expect(page.locator('.nb-list-item.active')).toContainText('gone.mcap · file missing')
      await expect(page.locator('.nb-feed').getByRole('alert')).toContainText(`There’s no file at ${gone.path} any more`)
      // Would catch: "no numeric columns", as if the topic had none.
      await page.getByRole('button', { name: /^\+ Query/ }).click()
      await expect(page.locator('.nb-query-cols').getByRole('alert')).toContainText('file is gone')
      await page.locator('.nb-new-btn').click()
      await page.getByRole('menuitem', { name: 'New notebook' }).click()
      await expect(page.locator('.nb-bagpick-item', { hasText: 'gone.mcap' })).toBeDisabled()

      // Compared from the index, which works, but not as if the file were there.
      await page.goto('/classic/compare')
      await page.getByLabel('First bag').selectOption({ label: 'gone.mcap (file missing)' })
      await page.getByLabel('Second bag').selectOption(String(bag.id))
      await expect(page.getByText(/^gone\.mcap: file missing/)).toContainText('from the last scan')

      await page.goto('/n/library')
      await expect(page.locator('.nb-lib-card', { hasText: 'gone.mcap' })).toContainText('File missing')
      page.once('dialog', d => d.accept())
      await page.getByRole('button', { name: 'Remove gone.mcap from the library' }).click()
      await expect(page.locator('.nb-lib-card', { hasText: 'gone.mcap' })).toHaveCount(0)
      expect((await listBags(request)).map(b => b.id)).not.toContain(gone.id)
    } finally {
      await removeBags(request, 'moved')
    }
  })
})

test('a moved bag comes back with its notebook when its new folder is scanned', async ({ page, request }) => {
  // Would catch: "Put it back, or remove it from the library" as the only
  // ways out, one of which deletes its tags, notes and notebook, or cells that
  // still say the file is gone after the scan.
  const [was] = await addBags(request, 'before-move', ['wandered.mcap'])
  try {
    await page.goto(`/n/nb-bag-${was.id}`)
    await page.locator('.nb-cmd-input').fill('bf["/ramp"].stats()')
    await page.locator('.nb-cmd-input').press('Enter')
    await expect(page.locator('.nb-table')).toContainText('2,001')
    mkdirSync(join(bag.root, 'after-move'), { recursive: true })
    renameSync(was.path, join(bag.root, 'after-move', 'wandered.mcap'))
    await page.reload()
    await page.getByRole('button', { name: 'scan the folder it’s in now' }).click()
    await page.getByPlaceholder('/path/to/bags').fill(join(bag.root, 'after-move'))
    await page.getByRole('button', { name: 'Scan + import all' }).click()
    await expect(page.locator('.nb-feed').getByText('There’s no file at')).toHaveCount(0)
    await expect(page.locator('.nb-title')).toHaveText('wandered')
    await expect(page.locator('.nb-table')).toContainText('2,001')
  } finally {
    await removeBags(request, 'before-move')
    await removeBags(request, 'after-move')
  }
})

test('the notebook takes a missing bag out of the library, and its notebook with it', async ({ page, request }) => {
  // Would catch: a dead notebook in the rail with no way to be rid of it.
  const [gone] = await addBags(request, 'moved-too', ['gone_too.mcap'])
  rmSync(gone.path)
  try {
    await page.goto(`/n/nb-bag-${gone.id}`)
    page.once('dialog', d => d.accept())
    await page.getByRole('button', { name: 'remove it from the library' }).click()
    await expect(page).toHaveURL(/\/n$/)
    await expect(page.locator('.nb-list-item', { hasText: 'gone_too' })).toHaveCount(0)
    await expect(page.locator('.nb-title')).not.toHaveText(/not found|No notebook/)
    expect((await listBags(request)).map(b => b.id)).not.toContain(gone.id)
  } finally {
    await removeBags(request, 'moved-too')
  }
})

test.describe('A 3D scene with a part that can’t be shown', () => {
  const failing = (page: Page, part: string, detail: string) =>
    page.route(url => url.pathname.endsWith(`/scene/${part}`), route => route.fulfill({ status: 404, json: { detail } }))

  test('the Explorer names it, keeps the rest, and forgets it once it loads', async ({ page, request }) => {
    // Would catch: one point cloud without messages taking the whole tab's
    // place, dropdown and all, and markers or a camera missing without a word.
    const scene = (await listBags(request)).find(b => b.path.endsWith('/scene_demo.mcap'))!
    await failing(page, 'pointcloud', "No PointCloud2 messages on '/lidar/points'")
    await failing(page, 'markers', 'The markers are damaged')
    await page.goto(`/classic/bag/${scene.id}`)
    await page.getByText('sensor_msgs/msg/PointCloud2 | 80 msgs').click()
    await page.getByRole('button', { name: /^scene$/i }).click()
    await expect(page.getByText("/lidar/points: No PointCloud2 messages on '/lidar/points'")).toBeVisible()
    await expect(page.locator('canvas').first()).toBeVisible()
    await expect(page.getByText(/\d+ frames · /)).toBeVisible()

    await page.unrouteAll()
    await page.getByLabel('Max points:').selectOption('1000')
    await expect(page.getByText('No PointCloud2 messages')).toHaveCount(0)
  })

  test('the Explorer says which URDF it can’t draw, and that meshes are left out', async ({ page, request }) => {
    // Would catch: a robot that isn't there, or is there in part, under "loaded from".
    const scene = (await listBags(request)).find(b => b.path.endsWith('/scene_demo.mcap'))!
    writeFileSync(join(bag.root, 'notes.xml'), '<note>not a robot</note>')
    const link = (name: string, shape: string) => `<link name="${name}"><visual><geometry>${shape}</geometry></visual></link>`
    writeFileSync(join(bag.root, 'arm.urdf'), `<robot name="arm">${link('base', '<box size="1 1 1"/>')}`
      + `${link('hand', '<mesh filename="package://arm/hand.stl"/>')}<joint name="j" type="fixed"><parent link="base"/><child link="hand"/></joint></robot>`)
    await page.goto(`/classic/bag/${scene.id}`)
    await page.getByText('sensor_msgs/msg/PointCloud2 | 80 msgs').click()
    await page.getByRole('button', { name: /^scene$/i }).click()
    const path = page.getByPlaceholder(/robot\.urdf/)
    await path.fill(join(bag.root, 'notes.xml'))
    await path.press('Enter')
    await expect(page.getByText(/^This URDF can't be drawn: it isn't XML with a <robot>/)).toBeVisible()
    await path.fill(join(bag.root, 'arm.urdf'))
    await path.press('Enter')
    await expect(page.getByText("1 mesh isn't drawn: only boxes, cylinders and spheres are.")).toBeVisible()
  })

  test('the notebook cell gives the reason over what it can draw', async ({ page, request }) => {
    // Would catch: "0 pts" or "No scene data at this time" for a cloud that couldn't be read.
    const scene = (await listBags(request)).find(b => b.path.endsWith('/scene_demo.mcap'))!
    await failing(page, 'pointcloud', 'The point cloud is damaged')
    await page.goto(`/n/nb-bag-${scene.id}`)
    await page.getByRole('button', { name: /3D scene/ }).click()
    await expect(page.locator('.nb-scene-live').getByRole('alert')).toHaveText('/lidar/points: The point cloud is damaged')
    await expect(page.locator('.nb-scene-live canvas')).toBeVisible()
  })
})

test('an empty library says how to fill it', async ({ page }) => {
  // Would catch: "Type a command below" over a command bar that is off.
  await page.route(url => url.pathname === '/api/bags', route => route.fulfill({ json: [] }))
  await page.goto('/')
  const empty = page.locator('.nb-empty')
  await expect(empty).toContainText('Your library has no bags yet')
  await expect(empty.getByRole('button', { name: 'Upload a bag' })).toBeVisible()
  await expect(empty.getByRole('button', { name: 'Make a demo bag' })).toBeVisible()
  await empty.getByRole('button', { name: 'Scan a folder' }).click()
  await expect(page.locator('.nb-scan-input')).toBeFocused()
})

test.describe('Addresses', () => {
  test('the ones from before /classic still work, their query kept', async ({ page }) => {
    // Would catch: a blank white page for /bag/1, which old bookmarks and
    // examples/15 open.
    for (const [from, to] of [
      [`/bag/${bag.id}?topic=/ramp`, `/classic/bag/${bag.id}?topic=/ramp`],
      ['/compare-runs', '/classic/compare-runs'],
      ['/search', '/classic/search'],
      ['/library', '/n/library'],
      ['/help', '/n/help'],
    ]) {
      await page.goto(from)
      await expect(page).toHaveURL(new RegExp(`${to.replace(/[?]/g, '\\?')}$`))
    }
  })

  test('one that no page has says so, with links', async ({ page }) => {
    for (const path of ['/nope', '/classic/nope', '/n/library/nope']) {
      await page.goto(path)
      await expect(page.getByRole('heading', { name: 'There\'s no page at this address' })).toBeVisible()
      await expect(page.getByRole('link', { name: 'Classic pages' })).toBeVisible()
    }
  })
})

test('a stopped dashboard: the page stays, says so, and recovers', async ({ page, context }) => {
  // Would catch: clicking Library with the dashboard stopped leaving an
  // empty window, with the notebook gone.
  await page.goto('/')
  await expect(page.locator('.nb-list-item').first()).toBeVisible()
  await page.waitForTimeout(2_500)  // the rail's pages load in the background after 1.5 s
  await context.setOffline(true)
  await page.locator('.nb-railnav').getByRole('link', { name: 'Library' }).click()
  await expect(page.getByText(/The dashboard isn't running\. Start it again with resurrector dashboard/).first()).toBeVisible()
  await page.goBack()
  await expect(page.locator('.nb-rail')).toBeVisible()

  // A page whose script never arrived: the frame stays, with a way back.
  await page.locator('.nb-railnav').getByRole('link', { name: 'Classic pages' }).click()
  await page.getByRole('link', { name: 'Compare runs' }).click()
  await expect(page.getByRole('heading', { name: 'This page didn\'t load' })).toBeVisible()
  await context.setOffline(false)
  await page.getByRole('button', { name: 'Reload' }).click()
  await expect(page.getByRole('heading', { name: 'Compare runs' })).toBeVisible()
})

for (const [path, library] of [['/n/nb-bag-', '/n/library'], ['/classic/bag/', '/classic']]) {
  test(`${path}N: an index built again is said on the page, and leads to the Library`, async ({ page }) => {
    // Would catch: a page left open while its index was deleted and built
    // again, showing the recording that has the bag's number now under the
    // first one's name.
    await page.goto(`${path}${bag.id}?topic=/ramp`)
    const ask = async () => {
      if (path.startsWith('/classic')) return page.getByRole('button', { name: /^\/fall / }).click()
      await page.locator('.nb-cmd-input').fill('bf["/fall"].stats()')
      await page.locator('.nb-cmd-input').press('Enter')
    }
    await expect(page.getByText('known_values').first()).toBeVisible({ timeout: 10_000 })
    // The other specs need this index: the page's own number is made wrong
    // instead, and the server's right one is made to look new.
    await page.route(/\/api\/bags\/\d+\//, async route => {
      const answer = await route.fetch({ headers: { ...route.request().headers(), 'x-index-id': 'one-before' } })
      expect(answer.status()).toBe(409)
      await route.fulfill({ response: answer, headers: { ...answer.headers(), 'x-index-id': 'one-after' } })
    })
    await ask()
    const notice = page.getByRole('alert').filter({ hasText: 'This page is out of date.' })
    await expect(notice).toHaveCount(1)
    await expect(page.getByText('Its bags have other numbers now: open the bag again').first()).toBeVisible()
    await page.unroute(/\/api\/bags\/\d+\//)
    await notice.getByRole('link', { name: 'Open the Library' }).click()
    await expect(page).toHaveURL(new RegExp(`${library}$`))
    await expect(page.getByText('known_values').first()).toBeVisible()
    await expect(notice).toHaveCount(0)
  })
}

test('nothing is loaded from the internet', async ({ page, baseURL }) => {
  // Would catch: a font, script or style from another host. On a robot
  // network, where such requests hang instead of failing, the Google Fonts
  // link kept every page white for 75 seconds.
  const outside = new Set<string>()
  await page.route(url => !url.href.startsWith(baseURL!), route => {
    outside.add(route.request().url())
    return route.abort()
  })
  // Not /docs and /redoc: they ask a CDN, and list the endpoints without it
  // (resurrector/dashboard/docs_page.py).
  for (const path of [
    '/', `/n/nb-bag-${bag.id}`, '/n/library', '/n/datasets', '/n/bridge', '/n/help',
    '/classic', `/classic/bag/${bag.id}?topic=/ramp`, '/classic/compare-runs', '/classic/search', '/classic/help',
  ]) {
    await page.goto(path)
    await page.waitForLoadState('networkidle')
  }
  expect([...outside]).toEqual([])
  await page.goto('/')
  expect(await page.evaluate(async () => (await document.fonts.load('13px Geist')).length)).toBeGreaterThan(0)
})

test('the API pages list the endpoints while the internet does not answer', async ({ page, baseURL }) => {
  // Would catch: a white /docs for as long as the request to the CDN hangs.
  await page.route(url => !url.href.startsWith(baseURL!), () => { /* no answer */ })
  for (const path of ['/docs', '/redoc']) {
    await page.goto(path, { waitUntil: 'commit' })
    await expect(page.locator('body'), path).toContainText('/api/bags/{bag_id}', { timeout: 10_000 })
  }
})

test('a bag that is still being recorded is read now and then, not without a pause', async ({ page }) => {
  // Would catch: a read that finds the file changed asking for the bag again,
  // and that causing the next read, as fast as the server answers.
  let change = 0, reads = 0
  await page.route(url => url.pathname === `/api/bags/${bag.id}`, async route => {
    const now = await (await route.fetch()).json()
    await route.fulfill({ json: { ...now, file: `v${change++}` } })
  })
  await page.route(url => url.pathname === `/api/bags/${bag.id}/topics//ramp`, async route => {
    const now = await (await route.fetch()).json()
    reads++
    await route.fulfill({ json: { ...now, file: `v${change++}` } })
  })
  await page.goto(`/classic/bag/${bag.id}?topic=/ramp`)
  await expect(page.locator('.js-plotly-plot .scatterlayer, .js-plotly-plot canvas').first()).toBeAttached({ timeout: 15_000 })
  await page.waitForTimeout(2000)
  expect(reads).toBeGreaterThan(0)
  expect(reads).toBeLessThan(5)
})

test.describe('Scanning a folder', () => {
  const files = Array.from({ length: 40 }, (_, i) => `rec_${String(i).padStart(2, '0')}.mcap`)

  test('the notebook’s rail shows it too, also after a visit to another page', async ({ page, request }) => {
    // Would catch: a rail that says "Scanning…" for minutes, and one that has
    // forgotten the scan when you come back.
    const folder = join(bag.root, 'long-scan-too')
    mkdirSync(folder, { recursive: true })
    for (const f of files) copyFileSync(join(bag.root, 'known_values.fixture'), join(folder, f))
    try {
      await page.goto('/n')
      await page.locator('.nb-new-btn').click()
      await page.getByRole('menuitem', { name: /Scan folder/ }).click()
      const form = page.locator('.nb-scan-form')
      await form.locator('.nb-scan-input').fill(folder)
      await form.locator('.nb-scan-go').click()
      await expect(form.getByText(/Reading \d+ of 40: rec_\d\d\.mcap/)).toBeVisible()
      await page.locator('.nb-railnav').getByRole('link', { name: 'Help' }).click()
      await page.goBack()
      await expect(form.getByText(/Reading \d+ of 40: rec_\d\d\.mcap/)).toBeVisible()
      await form.getByRole('button', { name: 'Stop' }).click()
      await expect(form.getByRole('status')).toHaveText(/^Stopped\. Indexed \d+ of 40 bags\.$/, { timeout: 15_000 })
      const indexed = (await listBags(request)).filter(b => b.path.includes('/long-scan-too/')).length
      await expect(form.getByRole('status')).toContainText(`Indexed ${indexed} of 40`)
      await expect(page.locator('.nb-list-item', { hasText: 'rec_' })).toHaveCount(indexed)
    } finally {
      await removeBags(request, 'long-scan-too')
    }
  })

  test('shows which bag it is on, stops, and says how many it indexed', async ({ page, request }) => {
    // Would catch: "Scanning…" with no end in sight and no way to stop, and
    // pages that don't answer while a scan runs.
    const folder = join(bag.root, 'long-scan')
    mkdirSync(folder, { recursive: true })
    for (const f of files) copyFileSync(join(bag.root, 'known_values.fixture'), join(folder, f))
    try {
      await page.goto('/classic')
      await page.getByRole('button', { name: '+ Scan folder' }).click()
      await page.getByPlaceholder(/^\/path\/to\/bags/).fill(folder)
      await page.getByRole('button', { name: 'Scan', exact: true }).click()
      await expect(page.getByText(/Reading \d+ of 40: rec_\d\d\.mcap/)).toBeVisible()
      // Another page answers meanwhile.
      expect((await request.get('/api/bags')).ok()).toBe(true)
      await page.getByRole('button', { name: 'Stop' }).click()
      const said = page.getByText(/Stopped\. Indexed \d+ of 40 bags\./)
      await expect(said).toBeVisible({ timeout: 15_000 })
      const indexed = Number((await said.textContent())!.match(/Indexed (\d+)/)![1])
      expect(indexed).toBeLessThan(40)
      expect((await listBags(request)).filter(b => b.path.includes('/long-scan/'))).toHaveLength(indexed)
    } finally {
      await removeBags(request, 'long-scan')
    }
  })

  test('a ROS 1 bag that needs an extra says which, with the command', async ({ page }) => {
    // Would catch: the reason a .bag was skipped arriving without the kind that
    // brings up the install banner. The server here may have the extra, so its
    // answer is made that of one that doesn't.
    const folder = join(bag.root, 'ros1-stub')
    mkdirSync(folder, { recursive: true })
    writeFileSync(join(folder, 'old.bag'), '#ROSBAG V2.0\nnothing')
    await page.route(/\/api\/system\/capabilities(\?|$)/, async route => {
      const caps = await (await route.fetch()).json()
      await route.fulfill({ json: { ...caps, ros1_convert: { ...caps.ros1_convert, available: false } } })
    })
    await page.route(/\/api\/jobs\/(?!scan)[^/]+$/, async route => {
      const job = await (await route.fetch()).json()
      for (const e of job.result?.errors ?? []) e.kind = 'ros1_convert_unavailable'
      await route.fulfill({ json: job })
    })
    try {
      await page.goto('/classic')
      await page.getByRole('button', { name: '+ Scan folder' }).click()
      await page.getByLabel('Folder or bag to scan').fill(folder)
      await page.getByRole('button', { name: 'Scan', exact: true }).click()
      await expect(page.getByRole('list', { name: 'Bags that couldn’t be read' })).toContainText('old.bag', { timeout: 15_000 })
      await expect(page.getByText('1 ROS 1 .bag file skipped: they have to be converted to MCAP first.')).toBeVisible()
      await expect(page.getByText(/pip install.*rosbag-resurrector\[ros1\]/).last()).toBeVisible()
    } finally {
      rmSync(folder, { recursive: true, force: true })
    }
  })
})

test.describe('An export that would replace a file', () => {
  const MINE = 'not an export'

  test('asks first, in both export dialogs', async ({ page, request }) => {
    // Would catch: another bag's export, or a file of your own, replaced
    // without a word; and an error with no way to go on.
    const other = (await listBags(request)).find(b => b.path.endsWith('/scene_demo.mcap'))!
    for (const url of ['/classic/bag/', '/n/nb-bag-']) {
      const out = join(bag.root, `taken${url.replace(/\W/g, '')}`)
      const r = await request.post(`/api/bags/${other.id}/export`, {
        params: { topics: '/lidar/points', format: 'csv', output_dir: out },
      })
      expect(r.ok(), await r.text()).toBe(true)
      const before = readFileSync(join(out, '.resurrector-export.json'), 'utf8')

      await page.goto(url + bag.id)
      await page.getByRole('button', { name: 'Export', exact: true }).first().click()
      const dialog = page.getByRole('dialog', { name: 'Export data' })
      await dialog.locator('select:has(option[value="csv"])').selectOption('csv')
      const topics = dialog.getByRole('checkbox', { name: /^\// })
      await expect(topics.first()).toBeVisible()
      for (const box of await topics.all()) await box.uncheck()
      await dialog.getByRole('checkbox', { name: '/ramp', exact: true }).check()
      await dialog.getByLabel('Output directory').fill(out)
      await dialog.getByRole('button', { name: 'Export', exact: true }).click()
      const failure = dialog.getByTestId('export-failure')
      await expect(failure).toContainText('scene_demo.mcap')
      expect(readFileSync(join(out, '.resurrector-export.json'), 'utf8')).toBe(before)

      await failure.getByRole('button', { name: 'Overwrite' }).click()
      await expect(dialog.getByTestId('export-result')).toContainText('taken')
      await expect(failure).toHaveCount(0)
      expect(readFileSync(join(out, '.resurrector-export.json'), 'utf8')).not.toBe(before)

      // The same bag again is what an export folder is for: no question.
      await dialog.getByRole('button', { name: 'Export', exact: true }).click()
      await expect(dialog.getByTestId('export-result')).toContainText('taken')
      await expect(failure).toHaveCount(0)
    }
  })

  test('the trim popover writes the file named, after asking', async ({ page }) => {
    // Would catch: "late.csv" made a folder, or a file of your own at that
    // path replaced.
    const file = join(bag.root, 'clips', 'late.csv')
    mkdirSync(join(bag.root, 'clips'), { recursive: true })
    writeFileSync(file, MINE)
    await page.goto(`/classic/bag/${bag.id}?topic=/late_ramp`)
    await page.getByRole('button', { name: 'Trim manually…' }).click()
    const popover = page.getByRole('dialog', { name: 'Trim and export' })
    await popover.getByLabel('Format').selectOption('csv')
    // One topic is one file; two are a folder, and the path says which.
    await popover.getByLabel('Output file').fill(file)
    await popover.getByRole('checkbox', { name: '/ramp', exact: true }).check()
    await expect(popover.getByLabel('Output folder (one file per topic)')).toHaveValue(join(bag.root, 'clips', 'late'))
    await popover.getByRole('checkbox', { name: '/ramp', exact: true }).uncheck()
    await expect(popover.getByLabel('Output file')).toHaveValue(file)

    await popover.getByRole('button', { name: 'Export', exact: true }).click()
    await expect(popover.getByTestId('export-failure')).toContainText('late.csv')
    expect(readFileSync(file, 'utf8')).toBe(MINE)
    await popover.getByRole('button', { name: 'Overwrite' }).click()
    await expect(popover.getByText(/^✓ .*late\.csv/)).toBeVisible()
    expect(readFileSync(file, 'utf8')).toContain('timestamp')
  })

  for (const path of ['/classic/datasets', '/n/datasets']) {
    test(`${path}: a new version shows on focus, and the keyboard reaches everything`, async ({ page, request }) => {
      // Would catch: "No versions yet" after running the command the page
      // gives; cards and delete buttons Tab skips; and a version export that
      // replaces files with no question.
      const name = `e2e-fail-${path.includes('classic') ? 'classic' : 'notebook'}`
      await request.delete(`/api/datasets/${name}`)
      expect((await request.post('/api/datasets', { data: { name, description: '' } })).ok()).toBe(true)
      const known = (await listBags(request)).find(b => b.id === bag.id)!
      const out = join(bag.root, 'versions', name)
      try {
        await page.goto(path)
        const open = page.getByRole('button', { name: new RegExp(`^${name}`) })
        await open.focus()
        await page.keyboard.press('Enter')
        await expect(page.getByText('No versions yet')).toBeVisible()
        await page.keyboard.press('Tab')
        await expect(page.getByRole('button', { name: `Delete ${name}`, exact: true })).toBeFocused()

        // As the add-version command does, in a terminal.
        async function addVersion(format: string) {
          const added = await request.post(`/api/datasets/${name}/versions`, {
            data: { version: '1.0', bag_refs: [{ path: known.path }], topics: ['/ramp'], export_format: format },
          })
          expect(added.ok(), await added.text()).toBe(true)
          await page.evaluate(() => window.dispatchEvent(new Event('focus')))
          await expect(page.getByText(format, { exact: true })).toBeVisible()
        }
        const wrote = (file: string) => existsSync(join(out, name, '1.0', file))
        await addVersion('csv')
        const go = page.getByRole('button', { name: `Export ${name} 1.0` })
        await page.getByLabel(/^Export output dir/).fill(out)
        await go.click()
        await expect(page.getByTestId('export-result')).toContainText(name)
        expect(wrote('ramp.csv')).toBe(true)

        // Made again in another format, it would leave the old table beside the new one.
        await request.delete(`/api/datasets/${name}/versions/1.0`)
        await addVersion('parquet')
        await go.click()
        await expect(page.getByTestId('export-failure')).toContainText('ramp.csv')
        expect(wrote('ramp.parquet')).toBe(false)
        await page.getByRole('button', { name: 'Overwrite' }).click()
        await expect(page.getByTestId('export-result')).toContainText(name)
        expect([wrote('ramp.csv'), wrote('ramp.parquet')]).toEqual([false, true])
      } finally {
        await request.delete(`/api/datasets/${name}`)
      }
    })
  }
})

test.describe('Many bags', () => {
  test('two runs of one file name: a line, a count and a name each', async ({ page, request }) => {
    // Would catch: run_a/run.mcap and run_b/run.mcap drawn and averaged as
    // one bag, n and mean of the points drawn instead of the messages, and a
    // difference that isn't 0 between identical recordings.
    await addBags(request, 'runs', ['run_a/run.mcap', 'run_b/run.mcap'])
    try {
      await page.goto('/classic/compare-runs')
      await page.getByRole('button', { name: 'run_a/run.mcap' }).click()
      await page.getByRole('button', { name: 'run_b/run.mcap' }).click()
      await page.getByLabel('Topic').selectOption('/spiky')
      const row = (name: string) => page.getByRole('row', { name: new RegExp(name) })
      for (const name of ['run_a/run.mcap', 'run_b/run.mcap']) {
        await expect(row(name)).toContainText('10,001')
        await expect(row(name)).toContainText('2.5000')
      }
      const asked = page.waitForResponse(r => r.url().endsWith('/api/compare/topics') && !!r.request().postDataJSON().diff)
      await page.getByLabel('Show diff (B − A)').check()
      const { diff } = await (await asked).json() as { diff: { v: number[] } }
      expect(new Set(diff.v)).toEqual(new Set([0]))
      await expect(page.locator('.js-plotly-plot .legendtext')).toHaveText([
        'run_a/run.mcap', 'run_b/run.mcap', 'run_b/run.mcap − run_a/run.mcap'])

      await page.goto('/classic/compare')
      await page.getByLabel('First bag').selectOption({ label: 'run_a/run.mcap' })
      await page.getByLabel('Second bag').selectOption({ label: 'run_b/run.mcap' })
      await expect(page.getByRole('columnheader', { name: 'run_a/run.mcap', exact: true })).toBeVisible()
    } finally {
      await removeBags(request, 'runs')
    }
  })

  test('a library of 500 draws the rows in view, and scrolls to the last', async ({ page, request }) => {
    // The list is made up: 500 real bags take a minute to index. Would
    // catch: only the first 50 bags listed, or all 500 rows in the page.
    const [first] = await listBags(request)
    await page.route(/\/api\/bags(\?.*)?$/, route => route.fulfill({
      json: Array.from({ length: 500 }, (_, i) => ({ ...first, id: 1000 + i, path: `/d/made_up_${i}.mcap`, label: `made_up_${i}.mcap`, missing: false })),
    }))
    await page.goto('/classic')
    await expect(page.getByText('made_up_0.mcap')).toBeVisible()
    expect(await page.getByRole('link', { name: /made_up_/ }).count()).toBeLessThan(40)
    await page.getByRole('link', { name: /made_up_0/ }).hover()
    await page.mouse.wheel(0, 100_000)
    await expect(page.getByText('made_up_499.mcap')).toBeVisible()
  })
})

test('no page scrolls sideways, at 1280 px or on a phone', async ({ page }) => {
  // Would catch: the bookmarks pushed out of a laptop window by a camera
  // picture, and a phone showing half of every classic page.
  await page.goto(`/classic/bag/${bag.id}?topic=/cam_a`)
  await expect(page.getByAltText('Frame 0')).toBeVisible()
  expect(await width(page)).toBeLessThanOrEqual(1280)
  const box = (await page.getByRole('heading', { name: 'Bookmarks' }).boundingBox())!
  expect(box.x + box.width).toBeLessThan(1280)

  await page.setViewportSize({ width: 390, height: 844 })
  for (const path of [
    '/classic', `/classic/bag/${bag.id}?topic=/ramp`, `/classic/bag/${bag.id}?topic=/cam_a`, `/classic/bag/${bag.id}/health`,
    '/classic/compare', '/classic/compare-runs', '/classic/search', '/classic/datasets', '/classic/bridge', '/classic/help',
    '/classic/bag/99999', '/', '/n/library', '/n/datasets', '/n/bridge', '/n/help',
  ]) {
    await page.goto(path)
    await page.waitForLoadState('networkidle')
    expect(await width(page), path).toBeLessThanOrEqual(390)
  }
  // Nothing is under the health badge, or cut off beside it.
  await page.goto('/classic')
  const cards = page.getByRole('link', { name: /\.mcap/ })
  await expect(cards.first()).toBeVisible()
  for (const card of await cards.all()) {
    const badge = (await card.getByText(/\/100$/).boundingBox())!
    const count = (await card.getByText(/ msgs$/).boundingBox())!
    expect(count.x + count.width).toBeLessThan(badge.x)
    expect(count.y + count.height).toBeLessThan((await card.boundingBox())!.y + (await card.boundingBox())!.height)
  }
  // An install command wraps inside the export dialog.
  await page.route(/\/api\/export-presets(\?|$)/, route => route.fulfill({ json: exportPresetsFor('tensorflow-missing') }))
  await page.route(/\/api\/system\/capabilities(\?|$)/, route => route.fulfill({ json: capabilitiesFor('tensorflow-missing') }))
  await page.goto(`/n/nb-bag-${bag.id}`)
  await page.getByRole('button', { name: 'Export', exact: true }).click()
  const dialog = page.getByRole('dialog', { name: 'Export data' })
  await expect(dialog.locator('select').first()).toBeVisible()
  await dialog.locator('summary', { hasText: 'can’t run yet' }).click()
  expect(await dialog.evaluate(el => el.scrollWidth - el.clientWidth)).toBe(0)
  await page.keyboard.press('Escape')
  // The notebook isn't squeezed beside its list of bags.
  await page.goto(`/n/nb-bag-${bag.id}`)
  expect((await page.locator('.nb-feed').boundingBox())!.width).toBeGreaterThan(350)
})
