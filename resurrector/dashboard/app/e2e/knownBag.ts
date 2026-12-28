import { copyFileSync, mkdirSync, readFileSync, rmSync } from 'node:fs'
import { basename, dirname, join } from 'node:path'
import { expect, type APIRequestContext } from '@playwright/test'

export function scenePath(bags: { path: string }[]): string {
  const scenes = bags.filter(b => basename(b.path) === 'scene_demo.mcap' && !/[/\\]uploads[/\\]/.test(b.path))
  expect(scenes, 'one seeded scene, excluding uploaded copies').toHaveLength(1)
  return scenes[0].path
}

// The bag whose values say when they were recorded: /ramp's value is its
// time in seconds, /late_ramp is the same from 8 s on. See
// tests/fixtures/known_values_bag.py. run-dashboard.sh writes it next to the
// scene demo without indexing it; the first spec that needs it uploads it.
//
// The index keeps it from then on, so specs that use it sort after
// visual.spec.ts, whose baselines show the list of bags.
export async function knownBag(request: APIRequestContext): Promise<{ id: number; root: string }> {
  const bags = await (await request.get('/api/bags')).json() as { id: number; path: string }[]
  const root = dirname(scenePath(bags))
  const known = bags.find(b => basename(b.path) === 'known_values.mcap')
  if (known) return { id: known.id, root }
  const uploaded = await request.post('/api/bags/upload?filename=known_values.mcap', {
    data: readFileSync(join(root, 'known_values.fixture')),
    headers: { 'Content-Type': 'application/octet-stream' },
  })
  expect(uploaded.ok(), await uploaded.text()).toBe(true)
  return { id: (await uploaded.json()).id, root }
}

export interface Indexed { id: number; path: string; label: string; missing: boolean; changed: boolean }
export const listBags = async (request: APIRequestContext): Promise<Indexed[]> => (await request.get('/api/bags')).json()

/** Copies of the known bag, indexed, under a folder of their own in `root`. A
 * test that adds bags takes them out again: other specs count the list. */
export async function addCopies(request: APIRequestContext, root: string, folder: string, files: string[]): Promise<Indexed[]> {
  for (const file of files) {
    const path = join(root, folder, file)
    mkdirSync(dirname(path), { recursive: true })
    copyFileSync(join(root, 'known_values.fixture'), path)
  }
  const scan = await request.post('/api/scan', { params: { path: join(root, folder) } })
  expect(scan.ok(), await scan.text()).toBe(true)
  const bags = await listBags(request)
  return files.map(file => bags.find(b => b.path.endsWith(`/${folder}/${file}`))!)
}

export async function removeCopies(request: APIRequestContext, root: string, folder: string) {
  for (const b of await listBags(request)) {
    if (b.path.includes(`/${folder}/`)) await request.delete(`/api/bags/${b.id}`)
  }
  rmSync(join(root, folder), { recursive: true, force: true })
}

interface Uploaded { id: number; path: string }

/** A fixture run-dashboard.sh wrote to `root`, in the index for as long as
 * `use` runs: other specs count the list. */
export async function withBag(
  request: APIRequestContext, root: string, fixture: string, name: string, use: (b: Uploaded) => Promise<void>,
) {
  const r = await request.post(`/api/bags/upload?filename=${name}.mcap`, {
    data: readFileSync(join(root, `${fixture}.fixture`)), headers: { 'Content-Type': 'application/octet-stream' },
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
