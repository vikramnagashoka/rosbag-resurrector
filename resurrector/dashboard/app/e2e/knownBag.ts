import { readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { expect, type APIRequestContext } from '@playwright/test'

// The bag whose values say when they were recorded: /ramp's value is its
// time in seconds, /late_ramp is the same from 8 s on. See
// tests/fixtures/known_values_bag.py. run-dashboard.sh writes it next to the
// scene demo without indexing it; the first spec that needs it uploads it.
//
// The index keeps it from then on, so specs that use it sort after
// visual.spec.ts, whose baselines show the list of bags.
export async function knownBag(request: APIRequestContext): Promise<{ id: number; root: string }> {
  const bags = await (await request.get('/api/bags')).json() as { id: number; path: string }[]
  const scene = bags.find(b => b.path.endsWith('/scene_demo.mcap') && !b.path.includes('/uploads/'))!
  const root = dirname(scene.path)
  const known = bags.find(b => b.path.endsWith('/known_values.mcap'))
  if (known) return { id: known.id, root }
  const uploaded = await request.post('/api/bags/upload?filename=known_values.mcap', {
    data: readFileSync(join(root, 'known_values.fixture')),
    headers: { 'Content-Type': 'application/octet-stream' },
  })
  expect(uploaded.ok(), await uploaded.text()).toBe(true)
  return { id: (await uploaded.json()).id, root }
}
