import { copyFileSync, mkdirSync, readFileSync, rmSync, statSync, utimesSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { test, expect, type Locator, type Page } from '@playwright/test'
import { capabilitiesFor, exportPresetsFor } from '../src/exportPresetFixtures'
import { addCopies, knownBag, removeCopies, withBag } from './knownBag'

// The bags a page can trip over (damaged in one place, empty, one message,
// long topic names, text) and the small things that get in the way of using
// one. What the plots and tables show is workspace.spec.ts's.

let bag: { id: number; root: string }
test.beforeAll(async ({ request }) => { bag = await knownBag(request) })

// The known bag's bytes, with its data from 14 s on (its second chunk) damaged.
function damagedBytes(path: string): Buffer {
  const bytes = readFileSync(path)
  const at = Math.floor(bytes.length * 0.75)
  for (let i = at; i < at + 40; i++) bytes[i] ^= 0xff
  return bytes
}

const topicRow = (page: Page, name: string) => page.getByRole('button', { name: new RegExp(`^${name} `) })

test.describe('Explorer', () => {
  test('the scene at 0 s has the transforms recorded then', async ({ page, request }) => {
    // Would catch: "0 dynamic" for a bag whose start, in nanoseconds, JavaScript rounds to an earlier one.
    await withBag(request, bag.root, 'odd_start', 'odd_start', async ({ id }) => {
      const asked: string[] = []
      page.on('request', r => { if (/\/scene\/(tf-tree|pointcloud|markers|camera)/.test(r.url())) asked.push(new URL(r.url()).search) })
      await page.goto(`/classic/bag/${id}`)
      await topicRow(page, '/lidar/points').click()
      await page.getByRole('button', { name: /^scene$/i }).click()
      const time = page.locator('input[type=range]').first()
      await expect(time).toBeVisible({ timeout: 15_000 })
      asked.length = 0
      await time.focus()
      await time.press('Home')
      await expect(page.getByText(/6 frames · 3 dynamic \+ 2 static/)).toBeVisible()
      expect(asked.every(q => q.includes('t_sec=0') && !q.includes('time_ns'))).toBe(true)
    })
  })

  test('markers made of points are drawn, and the rest say why not', async ({ page, request }) => {
    // Would catch: a path, a voxel map or a triangle mesh missing from the
    // scene, one with a NaN blanking it, and a bag whose only 3D topic is
    // markers said to have nothing to draw.
    await withBag(request, bag.root, 'marker_shapes', 'marker_shapes', async ({ id }) => {
      await page.goto(`/classic/bag/${id}?topic=/shapes`)
      await page.getByRole('button', { name: /^scene$/i }).click()
      const said = page.getByRole('alert')
      const rest = '1 of 13 not drawn (CUBE): an alpha of 0. 1 of 13 not drawn (SPHERE): NaN or infinite numbers. '
        + '1 of 13 not drawn (POINTS): no points.'
      const parts = '1 shape not drawn: NaN or infinite numbers. 1 of 13 drawn as an outline (MESH_RESOURCE).'
      await expect(said).toHaveText([`/shapes: ${rest} ${parts}`], { timeout: 15_000 })
      const canvas = page.locator('canvas:visible')
      const drawn = await canvas.screenshot()
      await page.getByTitle('Hide markers').click()
      await expect(said).toHaveCount(0)
      expect((await canvas.screenshot()).equals(drawn)).toBe(false)

      await page.getByLabel('Markers:').selectOption('/shapes')
      await page.getByLabel('Max points:').selectOption('1000')
      await expect(said).toHaveText([`/shapes: ${rest} 765 of 3,033 points drawn. ${parts}`])
    })
  })

  test('the scene has a cloud, a marker and a robot where their frames were', async ({ page, request }) => {
    // Would catch: the lidar's points and the markers at the map's origin, 25 m
    // from the robot, and a scene lying on its side (z drawn as a horizontal axis).
    await withBag(request, bag.root, 'robot_scene', 'robot_scene', async ({ id }) => {
      const middle = async (at: Locator) => {
        const box = (await at.boundingBox({ timeout: 1000 }))!
        return { x: box.x + box.width / 2, y: box.y + box.height / 2 }
      }
      const near = (a: number, b: number, off: number) => expect(Math.abs(a - b)).toBeLessThan(off)
      const canvas = page.locator('canvas:visible')
      const label = (name: string) => page.getByText(name, { exact: true }).last()

      await page.goto(`/classic/bag/${id}?topic=/points`)
      await page.getByRole('button', { name: /^scene$/i }).click()
      await expect(page.getByText('5 markers in the message of 5.00 s')).toBeVisible({ timeout: 15_000 })
      expect(await page.getByRole('alert').allTextContents()).toEqual([
        '/markers: No transform from map to elsewhere at this time: drawn at the origin.',
      ])
      await expect(async () => {   // the parts arrive one by one
        const [center, lidar, base, text] = [
          await middle(canvas), await middle(label('lidar')), await middle(label('base')), await middle(label('robot 7'))]
        near(lidar.x, center.x, 3)
        near(lidar.y, center.y, 20)
        near(base.x, lidar.x, 3)
        near(text.x, lidar.x, 3)
        expect(base.y - lidar.y).toBeGreaterThan(50)
        expect(lidar.y - text.y).toBeGreaterThan(50)
      }).toPass({ timeout: 10_000 })

      await page.goto(`/n/nb-bag-${id}`)
      await page.getByRole('button', { name: '3D scene' }).click()
      await expect(async () => {
        const [center, lidar] = [await middle(canvas), await middle(label('lidar'))]
        near(lidar.x, center.x, 3)
        near(lidar.y, center.y, 20)
      }).toPass({ timeout: 15_000 })
    })
  })

  test('the scene has what was recorded at another time where it was then, and leaves out NaN', async ({ page, request }) => {
    // Would catch: a page that a NaN in /tf takes away for good, with the
    // notebook on it; a cloud from 4.5 s ago that moves with the robot; the
    // tree whose name sorts first drawn in place of the robot's.
    await withBag(request, bag.root, 'slow_scene', 'slow_scene', async ({ id }) => {
      const canvas = page.locator('canvas:visible')
      const x = async (at: Locator) => { const box = (await at.boundingBox({ timeout: 1000 }))!; return box.x + box.width / 2 }
      const label = (name: string) => x(page.getByText(name, { exact: true }).last())
      const near = (a: number, b: number) => expect(Math.abs(a - b)).toBeLessThan(3)
      const why = '36 transforms to arm, odom left out: NaN or infinite numbers. The one before holds on.'

      await page.goto(`/classic/bag/${id}?topic=/points`)
      await page.getByRole('button', { name: /^scene$/i }).click()
      const time = page.getByLabel(/^Time/)
      await expect(time).toBeVisible({ timeout: 15_000 })
      await time.fill('4.5')
      await expect(page.getByText('recorded at 0.00 s')).toBeVisible()
      await expect(page.getByText('2 markers in the message of 0.00 s')).toBeVisible()
      await expect(page.getByRole('alert')).toHaveText([
        `Transforms: Nothing connects an_island, rock to map: not drawn. ${why.replace('36', '82')}`])
      await expect(async () => {
        near(await label('put'), await label('odom'))
        near(await label('carried'), await label('base'))
        near(await x(canvas), await label('odom'))   // it looks at where the cloud was seen from
        expect(await label('base') - await label('odom')).toBeGreaterThan(50)
      }).toPass({ timeout: 10_000 })
      await time.fill('10')
      await expect(page.getByText('recorded at 10.00 s')).toBeVisible()
      await expect(async () => { near(await label('put'), await label('base')) }).toPass({ timeout: 10_000 })

      await page.goto(`/n/nb-bag-${id}`)
      await page.getByRole('button', { name: '3D scene' }).click()
      await expect(page.locator('.nb-scene-caption')).toContainText(/3 pts · recorded at (0|10)\.00 s · TF 6 frames/, { timeout: 15_000 })
      await expect(page.locator('.nb-scene-live').getByRole('alert')).toContainText('The one before holds on.')
      await page.reload()
      await expect(canvas).toBeVisible({ timeout: 15_000 })

      await page.setViewportSize({ width: 375, height: 800 })
      await page.goto(`/classic/bag/${id}?topic=/points`)
      await page.getByRole('button', { name: /^scene$/i }).click()
      await expect(page.getByPlaceholder(/robot\.urdf/)).toBeVisible({ timeout: 15_000 })
      expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(375)
    })
  })

  test('a bag damaged in one place shows the rest, and saves it', async ({ page, request }) => {
    // Would catch: every view replaced by "its data from 14 s to 20 s is
    // damaged", with the readable seconds reachable only from Python.
    await withBag(request, bag.root, 'known_values', 'hurt', async ({ id, path }) => {
      writeFileSync(path, damagedBytes(path))

      await page.goto(`/classic/bag/${id}?topic=/ramp`)
      const note = page.getByRole('alert').filter({ hasText: 'is damaged and not shown' })
      await expect(note).toBeVisible({ timeout: 15_000 })
      await expect(note).toContainText('from 14.000 s to 20.001 s')
      const drawn = await page.locator('div:not([role=region]) > .js-plotly-plot').evaluate((el: any) => [el.data[0].x[0], el.data[0].x.at(-1)])
      expect(drawn).toEqual([0, 13.99])
      // Would catch: the strip of messages over time left out for such a bag.
      const strip = page.getByRole('region', { name: 'Messages over time, per topic' }).locator('.js-plotly-plot')
      await expect(strip).toBeVisible({ timeout: 15_000 })
      expect(await strip.evaluate((el: any) => [el.layout.shapes[0].x0, el.layout.shapes[0].x1])).toEqual([14, 20.001])

      await page.getByRole('button', { name: 'Trim manually…' }).click()
      const dialog = page.getByRole('dialog', { name: 'Trim and export' })
      await dialog.getByLabel('Output file').fill(join(bag.root, 'trim-out', 'readable.mcap'))
      await dialog.getByRole('button', { name: 'Export', exact: true }).click()
      await expect(dialog.getByText(/^✓ .*readable\.mcap/)).toBeVisible()

      await page.goto(`/n/nb-bag-${id}`)
      await page.locator('.nb-cmd-input').fill('bf["/ramp"].plot()')
      await page.locator('.nb-cmd-input').press('Enter')
      const cell = page.locator('.nb-cell', { hasText: 'bf["/ramp"].plot()' })
      await expect(cell).toContainText('is damaged and not shown')
      await expect(cell.locator('.nb-chart-xaxis')).toContainText('14.0s')

      // Would catch: a camera slider whose last positions all fail, since it
      // counted the frames in the damaged part too.
      for (const slider of ['Frame scrubber', 'Frame']) {
        if (slider === 'Frame') await page.goto(`/classic/bag/${id}?topic=/cam_b`)
        else await page.locator('.nb-cmd-input').fill('bf["/cam_b"].frame(0)').then(() => page.keyboard.press('Enter'))
        await expect(page.getByLabel(slider, { exact: true })).toHaveAttribute('max', '13')
        await page.getByLabel(slider, { exact: true }).press('End')
        await expect(page.getByText('frame 13 / 13 at 13.0')).toBeVisible()
        await expect(page.getByText('6 of the 20 frames can’t be shown: they are in damaged parts of the bag.')).toBeVisible()
        await expect(page.getByRole('img', { name: /frame 13$/i })).toHaveJSProperty('naturalWidth', slider === 'Frame' ? 640 : 480)
      }
    })
  })

  test('a topic whose definition is in a damaged part says so, and is not decoded without it', async ({ page, request }) => {
    // Would catch: values read one field to the left of where they are, from a changed
    // definition; "the bag doesn't say what type it is"; and a folder of definitions asked for.
    await withBag(request, bag.root, 'lost_definition', 'lost_definition', async ({ id }) => {
      await page.goto(`/n/nb-bag-${id}`)
      const notice = page.getByRole('region', { name: "Topics that can't be decoded" })
      await expect(notice).toContainText(/\/own\s*unknown\s*its definition was in a damaged part of the bag, from 0\.000 s to \d\.\d+ s: its checksum doesn't match/)
      await expect(notice).toContainText('Copy the bag again from where it was recorded if you can.')
      await expect(notice.getByLabel('Folder of .msg files')).toHaveCount(0)
      const read = (topic: string) => request.get(`/api/bags/${id}/topics/${topic}`, { params: { start_sec: 6, end_sec: 9 } })
      expect((await read('/own')).status()).toBe(422)
      expect((await read('/later')).ok()).toBe(true)

      await page.locator('.nb-cmd-input').fill('bf["/own"].plot()')
      await page.locator('.nb-cmd-input').press('Enter')
      await expect(page.getByText("/own has no decoder, so its fields can't be read. The notice above says why.")).toBeVisible()
      await notice.getByRole('button', { name: 'Hide' }).click()
      await page.getByRole('button', { name: 'Why?' }).click()
      await expect(notice).toBeVisible()
    })
  })

  test('part of a split recording is marked until the rest is back', async ({ page, request }) => {
    // Would catch: a green score for a trip with half its files gone, and the
    // note only in the terminal the dashboard was started from.
    const folder = join(bag.root, 'half')
    mkdirSync(folder, { recursive: true })
    writeFileSync(join(folder, 'metadata.yaml'),
      'rosbag2_bagfile_information:\n  storage_identifier: mcap\n  relative_file_paths:\n    - half_0.mcap\n    - half_1.mcap\n')
    const says = 'Part of this recording is missing: the metadata.yaml in half lists half_1.mcap, which isn\'t in the folder.'
    try {
      const [half] = await addCopies(request, bag.root, 'half', ['half_0.mcap'])
      await page.goto('/n/library')
      const card = page.getByRole('button', { name: /^half_0\.mcap/ })
      await expect(card).toContainText('INCOMPLETE')
      await expect(card.getByTitle(says)).toHaveAttribute('title', /This file alone: health score \d+ of 100\.$/)
      await card.click()
      await expect(page.locator('.nb-health-pill')).toContainText('INCOMPLETE')
      await page.locator('.nb-cmd-input').fill('bf.health().report()')
      await page.locator('.nb-cmd-input').press('Enter')
      await expect(page.locator('.nb-cell').getByText(says).first()).toBeVisible({ timeout: 15_000 })

      await page.goto('/classic')
      const row = page.getByRole('link', { name: /half_0\.mcap/ })
      await expect(row).toContainText('INCOMPLETE')
      await row.click()
      await expect(page.getByText(says)).toBeVisible()

      const opened = page.url()
      await request.post('/api/datasets', { data: { name: 'of-half' } })
      expect((await request.post('/api/datasets/of-half/versions', {
        data: { version: '1', bag_refs: [{ path: half.path }], topics: ['/ramp'] },
      })).ok()).toBe(true)
      for (const datasets of ['/n/datasets', '/classic/datasets']) {
        await page.goto(datasets)
        await page.getByRole('button', { name: /^of-half/ }).click()
        await page.getByText('1 bag incomplete').click()
        await expect(page.getByRole('listitem').filter({ hasText: says })).toBeVisible()
      }

      copyFileSync(half.path, join(folder, 'half_1.mcap'))
      await page.goto(opened)
      await expect(page.getByRole('heading', { name: 'half_0.mcap' })).toBeVisible()
      await expect(page.getByText(says)).toHaveCount(0)
      await page.goto('/classic')
      await expect(page.getByRole('link', { name: /half_0\.mcap/ })).toContainText(/\d+\/100/)
    } finally {
      await request.delete('/api/datasets/of-half')
      await removeCopies(request, bag.root, 'half')
    }
  })

  test('a recording cut by a crash is scanned, marked and opened', async ({ page, request }) => {
    // Would catch: "One couldn't be read" for a bag of which 14 of 20 seconds
    // read, with advice to use --start and --end on a page that has neither.
    const what = 'its data from 14.000 s to 20.001 s is damaged'
    mkdirSync(join(bag.root, 'crash'), { recursive: true })
    writeFileSync(join(bag.root, 'crash', 'crash_run.mcap'), damagedBytes(join(bag.root, 'known_values.fixture')))
    try {
      await page.goto('/n/library')
      await page.getByPlaceholder(/scan a folder to import/).fill(join(bag.root, 'crash'))
      await page.getByRole('button', { name: 'Scan folder' }).click()
      await expect(page.getByRole('status').filter({ hasText: 'Indexed 1 of 1 bag.' })).toBeVisible({ timeout: 15_000 })
      const list = page.getByRole('list', { name: 'Bags with a damaged part' })
      await expect(list).toContainText(`crash_run.mcap: ${what}`)
      await expect(list).not.toContainText('--start')
      const card = page.getByRole('button', { name: /^crash_run\.mcap/ })
      await expect(card).toContainText('DAMAGED')
      await card.click()
      await expect(page.locator('.nb-health-pill')).toContainText('DAMAGED')

      await page.goto('/classic')
      const row = page.getByRole('link', { name: /crash_run\.mcap/ })
      await expect(row).toContainText('DAMAGED')
      await row.click()
      await expect(page.getByText(`Damaged: ${what}`)).toBeVisible()
      await topicRow(page, '/ramp').click()
      await expect(page.getByRole('alert').filter({ hasText: 'is damaged and not shown' })).toBeVisible({ timeout: 15_000 })
    } finally {
      await removeCopies(request, bag.root, 'crash')
    }
  })

  test('another topic keeps the time window, and one button goes back to all of it', async ({ page }) => {
    // Would catch: zooming to an event again for every topic looked at.
    await page.goto(`/classic/bag/${bag.id}?topic=/ramp&start=9&end=11`)
    const zoomed = page.getByText(/zoomed to/)
    await expect(zoomed).toContainText('zoomed to 9.00s', { timeout: 15_000 })
    await topicRow(page, '/fall').click()
    await expect(page).toHaveURL(/topic=%2Ffall&start=9&end=11$/)
    await expect(zoomed).toContainText('200 messages')
    await page.goto(`/classic/bag/${bag.id}?topic=/ramp&start=1&end=2`)
    await topicRow(page, '/late_ramp').click()   // which starts at 8 s
    await expect(page.getByText(/^No messages on \/late_ramp between/)).toContainText('It runs from 8.00s')
    await page.getByRole('button', { name: 'Reset zoom' }).click()
    await expect(zoomed).toHaveCount(0)
    await expect(page.getByText('1,201 messages')).toBeVisible()
  })

  test('an empty bag says that it is', async ({ page, request }) => {
    // Would catch: "No topic matches “”", "Select a topic" and a score of 0.
    await withBag(request, bag.root, 'empty', 'nothing', async ({ id }) => {
      await page.goto(`/classic/bag/${id}`)
      await expect(page.getByText('This bag has no messages, so there is nothing to show.')).toBeVisible()
      await expect(page.getByText('This bag has no topics.')).toBeVisible()
      await expect(page.getByText('EMPTY', { exact: true })).toBeVisible()
      await expect(page.getByText(/No topic matches|\/100/)).toHaveCount(0)
    })
  })

  test('long topic names of one robot can be told apart', async ({ page, request }) => {
    // Would catch: rows that all read "/garmi/left/franka_robot_state_br…",
    // a ribbon that is names for two thirds of its width, and a list cut off
    // with no sign of the rest.
    await withBag(request, bag.root, 'robot_names', 'robot', async ({ id }) => {
      await page.goto(`/classic/bag/${id}?topic=/log`)
      await expect(page.getByText('Messages per topic (9 topics)')).toBeVisible()
      const counts = page.getByRole('region', { name: 'Messages per topic', exact: true })
      await expect(counts.getByText('/garmi/right/…/measured_joint_states')).toBeAttached()
      const ribbon = page.getByRole('region', { name: 'Messages over time, per topic' })
      await expect(ribbon.locator('.ytick text')).toHaveCount(9, { timeout: 15_000 })
      const [all, bars] = await Promise.all([ribbon.boundingBox(), ribbon.locator('.nsewdrag').boundingBox()])
      expect(bars!.width).toBeGreaterThan(all!.width * 0.6)
    })
  })

  test('scores stay beside their topics, however long the names', async ({ page, request }) => {
    // Would catch: names that push their score over the next card, or off a phone.
    await withBag(request, bag.root, 'robot_names', 'scores', async ({ id }) => {
      for (const width of [375, 1280]) {
        await page.setViewportSize({ width, height: 900 })
        await page.goto(`/classic/bag/${id}/health`)
        const names = page.getByText(/^\/garmi\/.*measured_joint_states$/)
        await expect(names).toHaveCount(2)
        for (const card of await names.locator('xpath=../..').all()) {
          const [outer, score] = [(await card.boundingBox())!, (await card.getByText('/100').boundingBox())!]
          expect(score.x + score.width, `at ${width}`).toBeLessThanOrEqual(outer.x + outer.width)
        }
        expect(await page.evaluate(() => document.documentElement.scrollWidth), `at ${width}`).toBeLessThanOrEqual(width)
      }
    })
    // Would catch: a topic of 64 letters in the list of issues, wider than a phone.
    await withBag(request, bag.root, 'first_take', 'issues', async ({ id }) => {
      await page.setViewportSize({ width: 375, height: 900 })
      await page.goto(`/classic/bag/${id}/health`)
      await expect(page.getByRole('cell', { name: /^\/a_level_x+$/ }).first()).toBeVisible()
      expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(375)
    })
  })

  test('a bag replaced while its plot is open is drawn again', async ({ page, request }) => {
    // Would catch: the new recording's value at the cursor, on the old one's line.
    await withBag(request, bag.root, 'known_values', 'twice', async ({ id, path }) => {
      await page.goto(`/n/nb-bag-${id}`)
      await page.locator('.nb-cmd-input').fill('bf["/spiky"].plot()')
      await page.locator('.nb-cmd-input').press('Enter')
      const cell = page.locator('.nb-cell', { hasText: 'bf["/spiky"].plot()' })
      const box = (await cell.locator('.nb-chart-wrap').boundingBox())!
      await page.mouse.move(box.x + box.width * 0.3, box.y + 60)
      await expect(cell.locator('.nb-legend-val')).toHaveText(/^(0|100)/)
      const said = page.getByRole('alert').filter({ hasText: 'since its last scan. Its values' })
      await expect(said).toHaveCount(0)
      const drawn = page.waitForRequest(r => r.url().includes('/topics//spiky?'))
      utimesSync(path, new Date(), new Date(Date.now() + 5000))
      await page.mouse.move(box.x + box.width * 0.6, box.y + 60)
      await drawn
      await expect(said).toBeVisible()
      await expect(cell.locator('.nb-legend-val')).toHaveText(/^(0|100)/)
      await said.getByRole('button', { name: 'Scan it again' }).click()
      await expect(said).toHaveCount(0)
    })
  })

  test('every cell of a bag that was replaced shows the new recording', async ({ page, request }) => {
    // Would catch: a short topic's plot, its statistics and its camera frame
    // staying the old recording's until a reload, or, once scanned, the old
    // frame under the new one's number.
    const take = (name: string) => readFileSync(join(bag.root, `${name}_take.fixture`))
    const inFront = () => page.evaluate(() => window.dispatchEvent(new Event('focus')))
    const color = (img: Locator) => img.evaluate((el: HTMLImageElement) => {
      const canvas = Object.assign(document.createElement('canvas'), { width: 1, height: 1 })
      const pen = canvas.getContext('2d')!
      pen.drawImage(el, 0, 0, 1, 1)
      const [red, , blue] = pen.getImageData(0, 0, 1, 1).data
      return red > 200 ? 'red' : blue > 200 ? 'blue' : 'none'
    })
    const said = page.getByRole('alert').filter({ hasText: 'since its last scan. Its values' })
    await withBag(request, bag.root, 'first_take', 'take', async ({ id, path }) => {
      await page.goto(`/n/nb-bag-${id}`)
      const cells = []
      for (const command of ['bf["/level"].plot()', 'bf["/level"].stats()', 'bf["/cam"].frame(0)']) {
        await page.locator('.nb-cmd-input').fill(command)
        await page.locator('.nb-cmd-input').press('Enter')
        cells.push(page.locator('.nb-cell').nth(cells.length))
      }
      const [plot, stats, camera] = cells
      const mean = stats.getByRole('row').nth(1)
      const picture = camera.getByRole('img', { name: /frame 0$/i })
      await expect(plot.locator('.nb-legend-val')).toHaveText('1')
      await expect(mean).toHaveText('data511110')
      await expect.poll(() => color(picture)).toBe('red')
      await inFront()
      await expect(said).toHaveCount(0)

      writeFileSync(path, take('second'))
      await inFront()
      await expect(said).toBeVisible()
      await expect(plot.locator('.nb-legend-val')).toHaveText('2')
      await expect(mean).toHaveText('data512220')
      await expect(camera.getByText('Scan it again')).toBeVisible()
      await expect(page.getByText(/is damaged/)).toHaveCount(0)

      await said.getByRole('button', { name: 'Scan it again' }).click()
      await expect(said).toHaveCount(0)
      await expect.poll(() => color(picture)).toBe('blue')
      await expect(plot.getByLabel('Cell topic').locator('option', { hasText: '/extra' })).toBeAttached()

      await page.goto(`/classic/bag/${id}?topic=/cam`)
      const shown = page.getByRole('img', { name: /frame 0$/i })
      await expect.poll(() => color(shown)).toBe('blue')
      writeFileSync(path, take('first'))
      await inFront()
      await said.getByRole('button', { name: 'Scan it again' }).click()
      await expect(said).toHaveCount(0)
      await expect.poll(() => color(shown)).toBe('red')
      await expect(topicRow(page, '/extra')).toHaveCount(0)
    })
  })

  test('a bag written again takes nothing that was typed or opened', async ({ page, request }) => {
    // Would catch: a half-typed note gone with its dialog, a query back to the
    // one that was run last, the page back at its top, because a program that
    // was in front for a moment saved the file.
    const writtenAgain = async (path: string, seconds: number) => {
      utimesSync(path, new Date(), new Date(Date.now() + seconds * 1000))
      await page.evaluate(() => window.dispatchEvent(new Event('focus')))
      await expect(page.getByRole('alert').filter({ hasText: 'since its last scan. Its values' })).toBeVisible()
      await page.waitForTimeout(500)
    }
    await withBag(request, bag.root, 'known_values', 'saved', async ({ id, path }) => {
      await page.goto(`/n/nb-bag-${id}`)
      const commands = ['bf["/spiky"].plot()', 'bf["/spiky"].stats()', 'bf["/ramp"].plot()', 'bf["/ramp"].query("pl.col(\'data\') * 2")']
      for (const command of commands) {
        await page.locator('.nb-cmd-input').fill(command)
        await page.locator('.nb-cmd-input').press('Enter')
      }
      const query = page.getByLabel('Polars expression')
      await expect(page.locator('.nb-query-out')).toBeVisible()
      await query.fill("pl.col('data').diff(")
      await query.scrollIntoViewIfNeeded()
      const before = (await query.boundingBox())!.y
      expect(await page.locator('.nb-feed').evaluate(el => el.scrollTop)).toBeGreaterThan(300)
      await writtenAgain(path, 5)
      await expect(query).toHaveValue("pl.col('data').diff(")
      await expect(query).toBeFocused()
      expect(Math.abs((await query.boundingBox())!.y - before)).toBeLessThan(80)
      await expect(page.locator('.nb-query-out')).toBeVisible()
    })
    await withBag(request, bag.root, 'known_values', 'saved_too', async ({ id, path }) => {
      await page.goto(`/classic/bag/${id}?topic=/ramp`)
      await page.getByRole('button', { name: 'Transform…' }).click()
      await page.getByRole('button', { name: 'Add to plot' }).click()
      await page.getByRole('button', { name: 'Add bookmark' }).first().click()
      await page.getByLabel('Note').fill('the arm hit the table')
      await writtenAgain(path, 5)
      await expect(page.getByLabel('Note')).toHaveValue('the arm hit the table')
      await expect(page.getByLabel('Derived series')).toContainText('d(data)/dt')
      await page.getByRole('button', { name: 'Save' }).click()
      await expect(page.getByText('the arm hit the table')).toBeVisible()
    })
  })

  test('a bookmark of an earlier recording leaves the chart alone', async ({ page, request }) => {
    // Would catch: the time axis from -1000 s to a 3 s recording at its right
    // edge, for a bookmark made before the file was recorded again; a note
    // with <b> in it drawn as bold text; and a zoom into another recording
    // under the old one's header until the page got the focus again.
    await withBag(request, bag.root, 'first_take', 'marked', async ({ id, path }) => {
      const start = (await (await request.get(`/api/bags/${id}`)).json()).start_time_ns
      const note = (data: object) => request.post(`/api/bags/${id}/annotations`, { data })
      expect((await note({ timestamp_ns: start - 1e12, text: 'the old run', topic: '/level' })).ok()).toBe(true)
      expect((await note({ t_sec: 0.5, text: '<b>bumped</b>', topic: '/level' })).ok()).toBe(true)
      await page.goto(`/classic/bag/${id}?topic=/level`)
      const chart = page.locator('.js-plotly-plot').filter({ has: page.locator('.annotation-text') })
      await expect(chart.locator('.annotation-text')).toHaveText(['<b>bumped</b>'])
      const from = await chart.evaluate(el => (el as unknown as { _fullLayout: { xaxis: { range: number[] } } })._fullLayout.xaxis.range[0])
      expect(from).toBeGreaterThan(-1)
      const marks = page.locator('.explorer-bookmarks')
      await expect(marks.getByRole('button', { name: /^Not in this recording/ })).toBeDisabled()

      const said = page.getByRole('alert').filter({ hasText: 'since its last scan. Its values' })
      await expect(said).toHaveCount(0)
      writeFileSync(path, readFileSync(join(bag.root, 'second_take.fixture')))
      await marks.getByRole('button', { name: /^t=0.500s/ }).click()
      await expect(said).toBeVisible()
    })
  })

  test('a damaged bag that is copied again is whole again', async ({ page, request }) => {
    // Would catch: "damaged, copy it again" after it was, for good, since
    // cp -p and Finder keep a file's time and the damage kept its size; and the
    // Health page with the report of a file that isn't there any more.
    const inFront = () => page.evaluate(() => window.dispatchEvent(new Event('focus')))
    await withBag(request, bag.root, 'known_values', 'again', async ({ id, path }) => {
      const good = readFileSync(path), { atime, mtime } = statSync(path)
      const put = (bytes: Buffer) => { writeFileSync(path, bytes); utimesSync(path, atime, mtime) }
      put(damagedBytes(path))
      expect((await request.post('/api/scan', { params: { path } })).ok()).toBe(true)
      await page.goto(`/classic/bag/${id}?topic=/ramp`)
      await expect(page.getByText(/^Damaged: /)).toBeVisible()
      await expect(page.getByText(/is damaged and not shown/)).toBeVisible()
      put(good)
      await inFront()
      await expect(page.getByText(/is damaged and not shown/)).toHaveCount(0)
      await expect(page.getByText(/^Damaged: /)).toHaveCount(0)
      await page.getByRole('button', { name: 'Scan it again' }).click()
      await expect(page.getByRole('button', { name: 'Scan it again' })).toHaveCount(0)
      await expect(page.getByText(/^Damaged: /)).toHaveCount(0)

      await page.goto(`/classic/bag/${id}/health`)
      await expect(page.getByRole('heading', { name: 'Health Report' })).toBeVisible()
      rmSync(path)
      await inFront()
      await expect(page.getByRole('heading', { name: 'No health report' })).toBeVisible()
    })
  })

  test('an export takes the topics of the recording that is there', async ({ page, request }) => {
    // Would catch: "Topics (4 of 3 selected)", and an export refused for a topic
    // that has no box to untick, after the bag was scanned in a terminal.
    await withBag(request, bag.root, 'first_take', 'exported', async ({ id, path }) => {
      for (const address of [`/n/nb-bag-${id}`, `/classic/bag/${id}`]) {
        await page.goto(address)
        await page.getByRole('button', { name: 'Export', exact: true }).first().click()
        const topics = page.getByRole('dialog', { name: 'Export data' }).getByText(/^Topics \(/)
        await expect(topics).toContainText(/\(3 of 3/)
        for (const [take, count] of [['second', /\(4 of 4/], ['first', /\(3 of 3/]] as const) {
          writeFileSync(path, readFileSync(join(bag.root, `${take}_take.fixture`)))
          expect((await request.post('/api/scan', { params: { path } })).ok()).toBe(true)
          await page.evaluate(() => window.dispatchEvent(new Event('focus')))
          await expect(topics).toContainText(count)
        }
      }
    })
  })

  test('a file that goes away while its page is open is reported once', async ({ page, request }) => {
    // Would catch: the same long text in a toast over the buttons and in the page.
    await withBag(request, bag.root, 'one_message', 'gone', async ({ id, path }) => {
      await page.goto(`/classic/bag/${id}`)
      await expect(topicRow(page, '/only')).toBeVisible()
      rmSync(path)
      await topicRow(page, '/only').click()
      await expect(page.getByRole('alert').filter({ hasText: 'file is gone' })).toHaveCount(1)
      await page.waitForTimeout(800)
      await expect(page.getByRole('alert')).toHaveCount(1)
    })
  })
})

test.describe('Notebook', () => {
  test('a text topic can be read, in a cell and in the Explorer', async ({ page, request }) => {
    // Would catch: "No numeric series to plot on /log." as all that any page
    // said about a topic of text.
    await withBag(request, bag.root, 'robot_names', 'robot', async ({ id }) => {
      await page.goto(`/n/nb-bag-${id}`)
      for (const command of ['bf["/log"].plot()', 'bf["/log"].stats()']) {
        await page.locator('.nb-cmd-input').fill(command)
        await page.locator('.nb-cmd-input').press('Enter')
        const cell = page.locator('.nb-cell', { hasText: command })
        await expect(cell.getByRole('row', { name: '0.300s step 3: pick up the red cube' })).toBeVisible()
        await expect(cell.getByText('11 messages')).toBeVisible()
      }
      await page.goto(`/classic/bag/${id}?topic=/log`)
      await expect(page.getByRole('row', { name: '1.000s step 10: pick up the red cube' })).toBeVisible()
    })
  })

  test('a long topic name leaves its cell a command to read, at any width', async ({ page, request }) => {
    // Would catch: "[1] b… 309ms" next to a topic list that took the header.
    await withBag(request, bag.root, 'robot_names', 'robot', async ({ id }) => {
      await page.goto(`/n/nb-bag-${id}`)
      const text = 'bf["/garmi/left/franka_robot_state_broadcaster/measured_joint_states"].plot()'
      await page.locator('.nb-cmd-input').fill(text)
      await page.locator('.nb-cmd-input').press('Enter')
      const command = page.locator('.nb-cell-cmd')
      await expect(command).toHaveText(text)
      for (const width of [1280, 375]) {
        await page.setViewportSize({ width, height: 900 })
        expect(await command.evaluate(el => el.scrollHeight - el.clientHeight), `at ${width} px`).toBeLessThan(2)
        const side = await page.locator('.nb-cell').evaluate(el => {
          const edge = el.getBoundingClientRect().right
          return Math.max(...[...el.querySelectorAll('.nb-cell-header *')].map(c => c.getBoundingClientRect().right)) - edge
        })
        expect(side, `at ${width} px`).toBeLessThanOrEqual(0)
      }
    })
  })

  test('suggestions a bag has nothing for are off and say why', async ({ page, request }) => {
    // Would catch: + 3D scene adding bf["/lidar/points"].scene() to a bag
    // without that topic, and an empty bag inviting a first plot.
    await page.goto(`/n/nb-bag-${bag.id}`)
    const scene = page.getByRole('button', { name: '3D scene' })
    await expect(scene).toBeDisabled()
    await expect(scene).toHaveAttribute('title', 'This bag has no point clouds')
    await withBag(request, bag.root, 'empty', 'nothing', async ({ id }) => {
      await page.goto(`/n/nb-bag-${id}`)
      await expect(page.getByText('This bag is empty')).toBeVisible()
      await expect(page.getByRole('button', { name: 'Plot signal' })).toBeDisabled()
      await expect(page.getByRole('button', { name: 'Export', exact: true })).toBeDisabled()
    })
  })

  test('a failed cell looks like a failure', async ({ page }) => {
    // Would catch: the reason in the pale grey of a caption, so a page of
    // failed cells looked empty.
    await page.goto(`/n/nb-bag-${bag.id}`)
    await page.route('**/health*', r => r.fulfill({ status: 422, json: { detail: 'its data from 14 s to 20 s is damaged' } }))
    await page.locator('.nb-cmd-input').fill('bf.health().report()')
    await page.locator('.nb-cmd-input').press('Enter')
    const why = page.locator('.nb-cell').getByRole('alert')
    await expect(why).toHaveText('its data from 14 s to 20 s is damaged')
    await expect(why).toHaveCSS('border-top-color', 'rgb(176, 74, 58)')
  })

  test('a bag’s name of one long word stays in its place', async ({ page }) => {
    // Would catch: an uploaded bag, in a folder named with 32 letters, running
    // out of the rail, the header, the bag picker and the bridge page.
    const long = 'a9f3'.repeat(20)
    await page.route(/\/api\/bags(\?.*)?$/, async route => {
      const bags = await (await route.fetch()).json() as { id: number }[]
      await route.fulfill({ json: bags.map(b => b.id === bag.id ? { ...b, label: `${long}/run.mcap` } : b) })
    })
    const names = page.getByText(long).locator('visible=true')
    for (const width of [1280, 390]) {
      await page.setViewportSize({ width, height: 900 })
      for (const path of [`/n/nb-bag-${bag.id}`, '/n/bridge', 'the bag picker']) {
        if (path.startsWith('/')) await page.goto(path)
        else {
          await page.goto('/n')
          await page.locator('.nb-new-btn').click()
          await page.getByRole('menuitem', { name: /New notebook/ }).click()
          await expect(page.locator('.nb-bagpick-name', { hasText: long })).toBeVisible()
        }
        await expect(names.first()).toBeVisible()
        const cut = await names.evaluateAll(all => all.filter(el => {
          const text = document.createRange()
          text.selectNodeContents(el)
          let edge = innerWidth
          for (let e: Element | null = el; e; e = e.parentElement) {
            if (getComputedStyle(e).overflowX !== 'visible') edge = Math.min(edge, e.getBoundingClientRect().right)
          }
          return text.getBoundingClientRect().right > edge + 1
        }).map(el => el.className))
        expect(cut, `${path} at ${width}`).toEqual([])
      }
    }
  })

  test('an uploaded bag gets one notebook, in view, and says which file was refused', async ({ page, request }) => {
    // Would catch: two entries for one upload, the open one far down the
    // rail, and "it isn't an MCAP file" without the file's name.
    await page.goto('/n')
    await page.locator('.nb-new-btn').click()
    await page.getByRole('menuitem', { name: 'New notebook' }).click()
    const input = page.locator('.nb-bagpick input[type="file"]')
    await input.setInputFiles({ name: 'text.mcap', mimeType: 'application/octet-stream', buffer: Buffer.from('not a recording at all') })
    await expect(page.locator('.nb-bagpick').getByRole('alert')).toHaveText("text.mcap isn't an MCAP file.")
    await input.setInputFiles({
      name: 'just uploaded.mcap', mimeType: 'application/octet-stream', buffer: readFileSync(join(bag.root, 'one_message.fixture')),
    })
    await expect(page.locator('.nb-title')).toHaveText('just uploaded', { timeout: 20_000 })
    const id = Number(/nb-bag-(\d+)$/.exec(page.url())![1])
    try {
      const entry = page.locator('.nb-list-item', { hasText: 'just uploaded' })
      await expect(entry).toHaveCount(1)
      await expect(entry).toBeInViewport()
      await expect(page.locator('.nb-list-item', { hasText: 'Untitled' })).toHaveCount(0)
      await page.reload()
      await expect(entry).toHaveCount(1)
    } finally {
      const { path } = (await (await request.get('/api/bags')).json() as Uploaded[]).find(b => b.id === id)!
      await request.delete(`/api/bags/${id}`)
      rmSync(path, { force: true })
    }
  })

  test('a library of forty bags: filter the rail, find the open one, rename it', async ({ page }) => {
    // Would catch: a rail that can only be scrolled, the open notebook out of
    // sight in it, and two notebooks on one bag that read the same.
    await page.route(/\/api\/bags(\?|$)/, async route => {
      const known = (await (await route.fetch()).json() as { id: number }[]).find(b => b.id === bag.id)!
      await route.fulfill({ json: Array.from({ length: 40 }, (_, i) =>
        ({ ...known, id: i === 30 ? bag.id : 5000 + i, path: `/data/day${i % 4}/run_${i}.mcap`, label: `run_${i}.mcap` })) })
    })
    await page.goto(`/n/nb-bag-${bag.id}`)
    const entries = page.locator('.nb-list-item')
    await expect(entries).toHaveCount(40)
    await expect(page.locator('.nb-list-item.active')).toBeInViewport()

    await page.locator('.nb-title').click()
    const name = page.getByLabel('Notebook name')
    await name.fill('gripper slips')
    await name.press('Escape')
    await expect(page.locator('.nb-title')).toHaveText('run_30')
    await page.locator('.nb-title').click()
    await name.fill('gripper slips')
    await name.press('Enter')
    await expect(page.locator('.nb-title')).toHaveText('gripper slips')
    await page.reload()
    await expect(page.locator('.nb-title')).toHaveText('gripper slips')

    const filter = page.getByLabel('Filter notebooks')
    await filter.fill('slips')
    await expect(entries).toHaveCount(1)
    await filter.fill('day3 run_1')
    await expect(entries).toHaveCount(3)   // 11, 15 and 19
    await filter.fill('nowhere')
    await expect(page.getByText('No notebook matches “nowhere”')).toBeVisible()
    await filter.fill('')

    await page.locator('.nb-new-btn').click()
    await page.getByRole('menuitem', { name: 'New notebook' }).click()
    await page.getByLabel('Filter bags').fill('run_30')
    await expect(page.locator('.nb-bagpick-item')).toHaveCount(1)
  })
})

test.describe('Every page', () => {
  test('each page names itself in the browser tab', async ({ page }) => {
    // Would catch: five open tabs, all of them "RosBag Resurrector".
    for (const [path, title] of [
      ['/n/library', 'Library'], ['/n/datasets', 'Datasets'], ['/n/bridge', 'Bridge control'], ['/n/help', 'Help & Docs'],
      ['/classic', 'Library'], ['/classic/datasets', 'Datasets'], ['/classic/bridge', 'Bridge'], ['/classic/help', 'Help'],
      ['/classic/search', 'Search'], ['/classic/compare', 'Compare'], ['/classic/compare-runs', 'Compare runs'],
      ['/no-such-page', 'Page not found'],
    ]) {
      await page.goto(path)
      await expect(page).toHaveTitle(`${title} · RosBag Resurrector`)
    }
    // Moving inside the app, not only a fresh load.
    await page.goto('/classic/datasets')
    await page.getByRole('link', { name: 'Compare', exact: true }).click()
    await expect(page).toHaveTitle('Compare · RosBag Resurrector')
  })

  test('a mistyped filter is named, once, with the bags still there', async ({ page }) => {
    // Would catch: "No bags match" for heath:>80, and the same sentence in a
    // red box in the corner and again on the page.
    for (const path of ['/n/library', '/classic']) {
      await page.goto(path)
      const card = page.getByText('scene_demo.mcap').first()
      await expect(card).toBeVisible()
      const box = page.getByPlaceholder(/topic:/)
      await box.fill('heath:>80')
      await box.press('Enter')
      await expect(page.getByRole('alert')).toHaveText(["Unknown filter 'heath' in 'heath:>80'. Use topic, health, after, before or tag."])
      await expect(card).toBeVisible()
    }
  })

  test('datasets that can\'t be read are reported once, and none is not claimed', async ({ page }) => {
    // Would catch: a toast and a line on the page with the same error, and
    // "No datasets yet" for an index another program holds.
    await page.route(/\/api\/datasets$/, route => route.fulfill({
      status: 503, json: { detail: { kind: 'index_busy', message: 'Another program is using the index.' } },
    }))
    for (const path of ['/n/datasets', '/classic/datasets']) {
      await page.goto(path)
      await expect(page.getByRole('alert')).toHaveText([/^Couldn.t read the datasets\. Another program is using the index\.$/])
      await expect(page.getByText(/No datasets yet/)).toHaveCount(0)
    }
  })

  for (const [name, path] of [['notebook', '/n/datasets'], ['classic', '/classic/datasets']]) {
    test(`${name}: a version says the sync its export uses, and a field why it's wrong`, async ({ page, request }) => {
      // Would catch: a version of LeRobot, which has a grid of its own, said to
      // be synced; "within Infinity ms"; a reason tied to no field.
      const dataset = `sync-of-${name}`
      const scene = (await (await request.get('/api/bags')).json()).find((b: { id: number }) => b.id === bag.id)
      try {
        expect((await request.post('/api/datasets', { data: { name: dataset } })).ok()).toBe(true)
        for (const [version, export_format, tolerance_ms] of [['far', 'csv', 'no limit'], ['near', 'csv', 20], ['robot', 'lerobot', 20]]) {
          const made = await request.post(`/api/datasets/${dataset}/versions`, { data: {
            version, export_format, bag_refs: [{ path: scene.path }], topics: ['/ramp', '/late_ramp'],
            sync_config: { method: 'nearest', tolerance_ms, anchor: '/late_ramp' } } })
          expect(made.ok(), await made.text()).toBe(true)
        }
        await page.goto(path)
        await page.getByRole('button', { name: new RegExp(`^${dataset}`) }).click()
        const summary = (version: string) => page.getByRole('row', { name: new RegExp(`^${version}`) }).locator('summary')
        await expect(summary('far')).toHaveText('1 bag, 2 topics, nearest with no limit, anchor /late_ramp')
        await expect(summary('near')).toHaveText('1 bag, 2 topics, nearest within 20 ms, anchor /late_ramp')
        await expect(summary('robot')).toHaveText('1 bag, 2 topics')

        await page.getByRole('button', { name: 'New version' }).click()
        const form = page.getByRole('dialog', { name: `New version of ${dataset}` })
        await form.getByRole('button', { name: /known_values/ }).first().click()
        await form.getByLabel('Synchronize topics').selectOption('nearest')
        await form.getByLabel('Tolerance').fill('2O')
        await form.getByLabel('Downsample (Hz)').fill('5O')
        await expect(form.getByLabel('Tolerance')).toHaveAccessibleDescription('The tolerance must be a number of milliseconds, 0 or more, or “no limit”.')
        await expect(form.getByLabel('Downsample (Hz)')).toHaveAccessibleDescription('The rate must be a number, e.g. 50.')
        await expect(form.getByText(/must be a number/)).toHaveCount(2)
        for (const field of ['Tolerance', 'Downsample (Hz)']) {
          await expect(form.getByLabel(field)).toHaveAttribute('aria-invalid', 'true')
        }
      } finally {
        await request.delete(`/api/datasets/${dataset}`)
      }
    })
  }

  test('a dataset can be created once it has a name', async ({ page }) => {
    // Would catch: Create doing nothing, and saying nothing, on an empty name.
    for (const path of ['/n/datasets', '/classic/datasets']) {
      await page.goto(path)
      await page.getByRole('button', { name: 'New dataset' }).click()
      const dialog = page.getByRole('dialog', { name: 'New dataset' })
      const create = dialog.getByRole('button', { name: 'Create' })
      await expect(create).toBeDisabled()
      await dialog.getByLabel('Name').fill('  ')
      await expect(create).toBeDisabled()
      await dialog.getByLabel('Name').fill('picks')
      await expect(create).toBeEnabled()
    }
  })

  test('phone width: nothing covers a count, and Copy stays in the dialog', async ({ page }) => {
    // Would catch: the health badge over "86,165 msgs", and install commands
    // running out of the export dialog with their copy buttons.
    await page.setViewportSize({ width: 375, height: 812 })
    await page.route(/\/api\/bags$/, async route => {
      const bags = await (await route.fetch()).json()
      await route.fulfill({ json: bags.map((b: object) => ({ ...b, message_count: 1_086_165, size_bytes: 587_000_000 })) })
    })
    await page.goto('/classic')
    const row = page.getByRole('link', { name: /scene_demo\.mcap/ }).first()
    const [counted, badge] = [await row.getByText('1,086,165 msgs').boundingBox(), await row.getByText('/100').boundingBox()]
    expect(counted!.x + counted!.width).toBeLessThanOrEqual(badge!.x)
    const card = await row.boundingBox()
    expect(counted!.y + counted!.height).toBeLessThanOrEqual(card!.y + card!.height)
    await page.unroute(/\/api\/bags$/)

    await page.route(/\/api\/export-presets(\?|$)/, route => route.fulfill({ json: exportPresetsFor('tensorflow-missing') }))
    await page.route(/\/api\/system\/capabilities(\?|$)/, route => route.fulfill({ json: capabilitiesFor('tensorflow-missing') }))
    await page.goto(`/n/nb-bag-${bag.id}`)
    await page.getByRole('button', { name: 'Export', exact: true }).click()
    const dialog = page.getByRole('dialog', { name: 'Export data' })
    await dialog.locator('summary', { hasText: 'can’t run yet' }).click()
    const [left, right] = await dialog.boundingBox().then(b => [b!.x, b!.x + b!.width])
    const copies = dialog.getByRole('button', { name: /^Copy: / })
    await expect(copies.first()).toBeVisible()
    for (const copy of await copies.all()) {
      const box = await copy.boundingBox()
      expect(box!.x).toBeGreaterThanOrEqual(left)
      expect(box!.x + box!.width).toBeLessThanOrEqual(right)
    }
  })
})
