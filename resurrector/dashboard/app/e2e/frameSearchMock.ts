import type { APIRequestContext, Page } from '@playwright/test'
import type { ClipHit, FrameHit, FrameIndexStatus, SearchIndexStatus } from '../src/api'

// Frame search without CLIP, which CI doesn't install: a warehouse camera
// whose red box is in view from 8 to 11 seconds, with the replies the real
// routes give for it. tests/test_frame_search.py checks the routes.

const BAG = 999
export const CAMERA = '/camera/front'
const HZ = 10
const T0 = 1_700_000_000
const hit = { bag_id: BAG, bag_name: 'warehouse_run.mcap', bag_path: '/demo/warehouse_run.mcap', topic: CAMERA }

// 28 frames reach 0.15, the box's 15 score best (0.300 down to 0.272).
const FRAMES: FrameHit[] = Array.from({ length: 28 }, (_, i) => {
  const frame = i < 15 ? 80 + i * 2 : (i - 15) * 5
  return {
    ...hit, frame_index: frame, offset_sec: frame / HZ, timestamp_sec: T0 + frame / HZ,
    similarity: i < 15 ? 0.3 - i * 0.002 : 0.2 - i * 0.001,
  }
})
const CLIP: ClipHit = {
  ...hit, start_offset_sec: 8, end_offset_sec: 10.8, start_timestamp_sec: T0 + 8, duration_sec: 2.8,
  frame_count: 15, peak_similarity: 0.3, avg_similarity: 0.286, peak_frame_index: 80,
}

const STATUS: SearchIndexStatus = {
  vision_available: true,
  install_command: '',
  indexed_bags: [{ bag_id: BAG, name: hit.bag_name, path: hit.bag_path, image_topics: [CAMERA], missing_topics: [], frame_count: 28 }],
  unindexed_bags: [
    { bag_id: 998, name: 'night_shift.mcap', path: '/demo/night_shift.mcap', image_topics: ['/camera/dock'], missing_topics: ['/camera/dock'], frame_count: 0 },
  ],
}

function picture(frame: number): string {
  const box = frame >= 80 && frame < 110 ? '<rect x="180" y="120" width="60" height="60" fill="#d33"/>' : ''
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 320 240" width="320" height="240">
    <rect width="320" height="240" fill="#b9b4a8"/><rect y="180" width="320" height="60" fill="#8d8778"/>
    <rect x="20" y="60" width="90" height="120" fill="#6f7d8c"/>${box}
    <text x="8" y="232" font-family="monospace" font-size="14">frame ${frame}</text></svg>`
}

export interface FrameSearchMock {
  // The query of every search the page sent, oldest first.
  searches: URLSearchParams[]
  // Answer searches with this error from now on; null goes back to results.
  fail: { status: number; detail: { kind: string; message: string } } | null
}

export async function mockFrameSearch(page: Page, request: APIRequestContext): Promise<FrameSearchMock> {
  const mock: FrameSearchMock = { searches: [], fail: null }
  const caps = await (await request.get('/api/system/capabilities')).json()
  await page.route(/\/api\/system\/capabilities(\?|$)/, route =>
    route.fulfill({ json: { ...caps, vision: { ...caps.vision, available: true } } }))
  await page.route(/\/api\/search\/index-status(\?|$)/, route => route.fulfill({ json: STATUS }))
  await page.route(/\/api\/bags\/\d+\/frame-index-status/, route => {
    const status: FrameIndexStatus = {
      bag_id: BAG, indexed: true, frame_count: 28, topics_indexed: [CAMERA], topics_missing: ['/camera/rear'],
    }
    return route.fulfill({ json: status })
  })
  await page.route(/\/api\/search\/frames\?/, route => {
    const q = new URL(route.request().url()).searchParams
    mock.searches.push(q)
    if (mock.fail) return route.fulfill({ status: mock.fail.status, json: { detail: mock.fail.detail } })
    const clips = q.get('clips') === 'true'
    const all = clips ? [CLIP] : FRAMES.filter(f => f.similarity >= Number(q.get('min_similarity') ?? 0.15))
    return route.fulfill({ json: {
      query: q.get('q'), mode: clips ? 'clips' : 'frames', total: all.length, results: all.slice(0, Number(q.get('top_k') ?? 20)),
    } })
  })
  // The bag itself, for the Explorer. Later routes win, so the specific ones come last.
  await page.route(new RegExp(`/api/bags/${BAG}/`), route => route.fulfill({ json: { annotations: [], density: {}, columns: [], data: [], total: 0 } }))
  await page.route(new RegExp(`/api/bags/${BAG}$`), route => route.fulfill({ json: {
    id: BAG, path: hit.bag_path, format: 'mcap', size_bytes: 1_200_000, duration_sec: 20, message_count: 200,
    start_time_ns: T0 * 1e9, end_time_ns: (T0 + 20) * 1e9, health_score: 100, tags: [],
    topics: [{ name: CAMERA, message_type: 'sensor_msgs/msg/Image', message_count: 200, frequency_hz: HZ }],
  } }))
  await page.route(new RegExp(`/api/bags/${BAG}/scene/camera-frame-at`), route =>
    route.fulfill({ json: { t_sec: Number(new URL(route.request().url()).searchParams.get('frame')) / HZ, frames: 200 } }))
  await page.route(/\/api\/bags\/\d+\/topics\/\/camera\/front\/frame\/\d+/, route =>
    route.fulfill({ contentType: 'image/svg+xml', body: picture(Number(/frame\/(\d+)/.exec(route.request().url())![1])) }))
  return mock
}
