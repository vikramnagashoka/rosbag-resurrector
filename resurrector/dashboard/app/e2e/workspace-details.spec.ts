import { readFileSync, rmSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { test, expect, type APIRequestContext, type Page } from '@playwright/test'
import { knownBag } from './knownBag'

// The bags a page can trip over (damaged in one place, empty, one message,
// long topic names, text) and the small things that get in the way of using
// one. What the plots and tables show is workspace.spec.ts's.

let bag: { id: number; root: string }
test.beforeAll(async ({ request }) => { bag = await knownBag(request) })

interface Uploaded { id: number; path: string }

// A fixture run-dashboard.sh wrote, in the index for as long as `use` runs:
// other specs count the list.
async function withBag(request: APIRequestContext, fixture: string, name: string, use: (b: Uploaded) => Promise<void>) {
  const r = await request.post(`/api/bags/upload?filename=${name}.mcap`, {
    data: readFileSync(join(bag.root, `${fixture}.fixture`)), headers: { 'Content-Type': 'application/octet-stream' },
  })
  expect(r.ok(), await r.text()).toBe(true)
  const { id } = await r.json()
  const { path } = (await (await request.get('/api/bags')).json() as Uploaded[]).find(b => b.id === id)!
  try {
    await use({ id, path })
  } finally {
    await request.delete(`/api/bags/${id}`)
    rmSync(path, { force: true })
  }
}

const topicRow = (page: Page, name: string) => page.getByRole('button', { name: new RegExp(`^${name} `) })

test.describe('Explorer', () => {
  test('a bag damaged in one place shows the rest, and saves it', async ({ page, request }) => {
    // Would catch: every view replaced by "its data from 14 s to 20 s is
    // damaged", with the readable seconds reachable only from Python.
    await withBag(request, 'known_values', 'hurt', async ({ id, path }) => {
      const bytes = readFileSync(path)
      const at = Math.floor(bytes.length * 0.75)   // in the bag's second chunk, from 14 s on
      for (let i = at; i < at + 40; i++) bytes[i] ^= 0xff
      writeFileSync(path, bytes)

      await page.goto(`/classic/bag/${id}?topic=/ramp`)
      const note = page.getByRole('alert').filter({ hasText: 'is damaged and not shown' })
      await expect(note).toBeVisible({ timeout: 15_000 })
      await expect(note).toContainText('from 14.000 s to 20.001 s')
      const drawn = await page.locator('div:not([role=region]) > .js-plotly-plot').evaluate((el: any) => [el.data[0].x[0], el.data[0].x.at(-1)])
      expect(drawn).toEqual([0, 13.99])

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
    })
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
    await withBag(request, 'empty', 'nothing', async ({ id }) => {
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
    await withBag(request, 'robot_names', 'robot', async ({ id }) => {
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

  test('a file that goes away while its page is open is reported once', async ({ page, request }) => {
    // Would catch: the same long text in a toast over the buttons and in the page.
    await withBag(request, 'one_message', 'gone', async ({ id, path }) => {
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
    await withBag(request, 'robot_names', 'robot', async ({ id }) => {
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
    await withBag(request, 'robot_names', 'robot', async ({ id }) => {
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
    await withBag(request, 'empty', 'nothing', async ({ id }) => {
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
    await expect(why).toHaveCSS('border-top-color', 'rgb(199, 92, 75)')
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
