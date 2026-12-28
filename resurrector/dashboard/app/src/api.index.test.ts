import { afterEach, beforeEach, expect, it, vi } from 'vitest'

// api.ts keeps the index of the page it's on, so each test loads its own.
beforeEach(() => { vi.resetModules() })
afterEach(() => { vi.unstubAllGlobals() })

it('preserves topic boundaries in sync and export, including commas in a single name', async () => {
  const fetched = vi.fn(async (_url: string) => new Response('{}'))
  vi.stubGlobal('fetch', fetched)
  const { api } = await import('./api')
  for (const topics of [['/x', '/y'], ['/x,/y'], ['a,b', '/é'], []]) {
    await api.getSyncedData(1, topics)
    await api.exportBag(1, { topics, output_dir: './out' })
    for (const [url] of fetched.mock.calls.slice(-2)) {
      expect(new URL(url, 'http://x').searchParams.getAll('topic')).toEqual(topics.length ? topics : [''])
    }
  }
})

it('gives a picture another address once its bag is another file, or was scanned', async () => {
  // Would catch: the old recording's frame under the new one's number, which
  // the browser still had for that address.
  const bag = { id: 1, file: '10-5', changed: false }
  vi.stubGlobal('fetch', vi.fn(async (url: string) => new Response(JSON.stringify(url.endsWith('/1') ? bag : [bag]))))
  const { api } = await import('./api')
  const seen = [api.frameUrl(1, '/cam', 0, 480)]
  for (const now of [{}, { file: '20-5', changed: true }, { changed: false }, { file: '' }]) {
    Object.assign(bag, now)
    if (bag.changed) await api.getBag(1)
    else await api.listBags()
    seen.push(api.frameUrl(1, '/cam', 0, 480))
  }
  expect(new Set(seen).size).toBe(5)   // the last one: its file was deleted, and there's no picture any more
  expect(api.frameUrl(2, '/cam', 0, 480)).toBe(seen[0].replace('/1/', '/2/'))
})

it('names the index it started with, and says once when another one answers', async () => {
  // Would catch: a page that goes on under the numbers of a deleted index,
  // and shows whichever recording has them now.
  const from = { id: 'first', status: 200 }
  const fetched = vi.fn(async (_url: string, _init?: RequestInit) =>
    new Response('{}', { status: from.status, headers: { 'X-Index-Id': from.id } }))
  vi.stubGlobal('fetch', fetched)
  const { api, indexRebuilt } = await import('./api')
  const told = vi.fn()
  indexRebuilt.subscribe(told)
  const sent = () => (fetched.mock.lastCall![1]?.headers as Record<string, string>)?.['X-Index-Id']

  expect(api.frameUrl(1, '/cam', 0, 480)).toBe('/api/bags/1/topics//cam/frame/0?width=480')
  await api.getTopicStats(1, '/a')
  expect(sent()).toBeUndefined()
  await api.getTopicStats(1, '/a')
  expect([sent(), indexRebuilt.get(), told.mock.calls.length]).toEqual(['first', false, 0])
  expect(api.frameUrl(1, '/cam', 0, 480)).toBe('/api/bags/1/topics//cam/frame/0?width=480&index=first')
  expect(api.reportUrl(1, 2, 3.5)).toBe('/api/bags/1/report?start_sec=2&end_sec=3.5&fmt=html&index=first')

  Object.assign(from, { id: 'second', status: 409 })
  await expect(api.getTopicStats(1, '/a')).rejects.toThrow()
  await expect(api.getTopicStats(1, '/a')).rejects.toThrow()
  expect([sent(), indexRebuilt.get(), told.mock.calls.length]).toEqual(['first', true, 1])
})

it('asks for a topic by its exact name', async () => {
  // Would catch: "Topic '/imu' not found" for the topic imu, and /q for /q?x=1#h.
  const fetched = vi.fn(async (_url: string) => new Response('{}'))
  vi.stubGlobal('fetch', fetched)
  const { api } = await import('./api')
  for (const topic of ['imu', '/imu', '/pct%20x', '/q?x=1#h', '/a b/c']) {
    await api.getTopicSeries(1, topic)
    await api.getTopicData(1, topic)
    const asked = fetched.mock.calls.slice(-2).map(([url]) => new URL(url, 'http://x').pathname)
    const shown = new URL(api.frameUrl(1, topic, 3), 'http://x').pathname
    expect([...asked, shown].map(decodeURIComponent)).toEqual([
      `/api/bags/1/topics/${topic}`, `/api/bags/1/topics/${topic}`, `/api/bags/1/topics/${topic}/frame/3`])
  }
})
