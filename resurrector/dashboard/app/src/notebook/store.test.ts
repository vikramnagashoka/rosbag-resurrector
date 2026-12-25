// Notebooks in this browser's storage, and in share links.

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Bag } from '../api'
import {
  applyStorageEvent, lastOpened, loadNotebooks, mergeBags, openShared, readFolders, readShared,
  rememberOpened, saveFolders, saveNotebook, shareUrl, storageKey,
} from './store'
import { NO_BAG_HEALTH, type Notebook } from './types'

class MemoryStorage {
  map = new Map<string, string>()
  get length() { return this.map.size }
  key(i: number) { return [...this.map.keys()][i] ?? null }
  getItem(k: string) { return this.map.get(k) ?? null }
  setItem(k: string, v: string) { this.map.set(k, String(v)) }
  removeItem(k: string) { this.map.delete(k) }
}
let storage: MemoryStorage
beforeEach(() => { storage = new MemoryStorage(); vi.stubGlobal('localStorage', storage) })
afterEach(() => { vi.unstubAllGlobals() })

const bag = (id: number, path: string): Bag => ({
  id, path, duration_sec: 20, message_count: 5, size_bytes: 1, health_score: 95, start_time_ns: 1,
  topics: [{ name: '/imu', message_type: 'sensor_msgs/msg/Imu', message_count: 5 }],
} as unknown as Bag)
const A = bag(1, '/data/a.mcap'), B = bag(2, '/data/b.mcap')
const plot = (id = 'c1') => ({ id, type: 'plot' as const, topic: '/imu', window: [14, 15.2] as [number, number] })
const blank = (id: string, fields: Partial<Notebook> = {}): Notebook => ({
  ...loadNotebooks([]).notebooks[0], id, title: 'Untitled investigation', bag: '—', health: NO_BAG_HEALTH,
  durationLabel: '—', durationSec: 0, startNs: 0, topicCount: 0, messageCount: 0, bagTopics: [], cells: [], ...fields,
})

describe('a reload', () => {
  it('brings back cells, notebooks and folders', () => {
    // Would catch: a visit to Library wiping the analysis.
    const [mine] = loadNotebooks([A]).notebooks
    saveFolders([{ id: 'f1', name: 'Drops', collapsed: true }])
    saveNotebook({ ...mine, cells: [plot()], folderId: 'f1' })
    saveNotebook(blank('nb-5', { title: 'Untitled investigation' }))
    const back = loadNotebooks([A])
    expect(back.folders).toEqual([{ id: 'f1', name: 'Drops', collapsed: true }])
    expect(back.notebooks.map(n => [n.id, n.cells, n.folderId])).toEqual([
      ['nb-bag-1', [plot()], 'f1'], ['nb-5', [], null]])
    expect(back.notebooks[0].bagTopics.length).toBe(1)
  })

  it('finds a bag’s notebook by path when the index gave the bag another id', () => {
    // Would catch: a rebuilt index showing one bag's cells on another bag.
    saveNotebook({ ...loadNotebooks([A]).notebooks[0], cells: [plot()] })
    const back = loadNotebooks([bag(1, '/data/b.mcap'), bag(7, '/data/a.mcap')])
    expect(back.notebooks.map(n => [n.id, n.cells.length])).toEqual([['nb-bag-1', 0], ['nb-bag-7', 1]])
  })

  it('keeps the cells of a notebook whose bag is gone, until it is back', () => {
    saveNotebook(blank('nb-5', { cells: [plot()], bagPath: '/data/a.mcap', bagId: 1 }))
    const [orphan] = loadNotebooks([]).notebooks
    expect([orphan.bagId, orphan.cells.length, orphan.bagPath]).toEqual([undefined, 1, '/data/a.mcap'])
    const [again] = mergeBags([orphan], [A])
    expect([again.bagId, again.cells.length]).toEqual([1, 1])
  })

  it('tells two bags with one file name apart, also when the second comes later', () => {
    // Would catch: a rail with two notebooks called "run" on "run.mcap".
    const one = { ...bag(1, '/a/run.mcap'), label: 'run.mcap' }
    const before = loadNotebooks([one]).notebooks
    expect(before.map(n => [n.title, n.bag])).toEqual([['run', 'run.mcap']])
    const renamed = { ...before[0], id: 'nb-5', title: 'Drop test' }
    const both = [{ ...one, label: 'a/run.mcap' }, { ...bag(2, '/b/run.mcap'), label: 'b/run.mcap' }]
    expect(mergeBags([...before, renamed], both).map(n => [n.title, n.bag])).toEqual([
      ['a/run', 'a/run.mcap'], ['Drop test', 'a/run.mcap'], ['b/run', 'b/run.mcap']])
  })

  it('follows a bag that went missing or was taken out of the library', () => {
    // Would catch: a notebook that shows a good score for a deleted file, and
    // one that stays bound to a bag the library no longer has.
    const [own] = loadNotebooks([A]).notebooks
    const mine = { ...own, id: 'nb-5', cells: [plot()] }
    const [gone] = mergeBags([own], [{ ...A, missing: true }])
    expect([gone.missing, gone.health.label]).toEqual([true, 'NO FILE'])
    const left = mergeBags([own, mine], [])
    expect(left.map(n => [n.id, n.bagId, n.bagPath, n.cells.length])).toEqual([['nb-5', undefined, '/data/a.mcap', 1]])
  })

  it('follows a bag that was moved or renamed', () => {
    // Would catch: the bag at its new place opening empty, its cells left
    // under the old path where nothing leads to them.
    const here = { ...A, fingerprint: 'f1' }, there = { ...A, path: '/kept/run 7.mcap', fingerprint: 'f1' }
    const [own] = loadNotebooks([here]).notebooks
    const worked = { ...own, cells: [plot()] }
    saveNotebook(worked)
    saveNotebook(blank('nb-5', { title: 'Drop test', cells: [plot()], bagPath: A.path, fingerprint: 'f1', bagId: 1 }))
    // Scanned while the page is open, and on the next visit. A copy comes
    // first in the list and isn't it.
    const bags = [{ ...B, fingerprint: 'f1' }, there]
    expect(mergeBags([worked], bags).filter(n => n.bagId === 1).map(n => [n.id, n.title, n.bagPath, n.cells.length])).toEqual([
      ['nb-bag-1', 'run 7', there.path, 1]])
    expect(loadNotebooks(bags).notebooks.map(n => [n.id, n.bagId, n.bagPath, n.cells.length])).toEqual([
      ['nb-bag-2', 2, B.path, 0], ['nb-bag-1', 1, there.path, 1], ['nb-5', 1, there.path, 1]])
    expect(storage.getItem(`rr.notebook.bag:${A.path}`)).toBeNull()
  })

  it('leaves a copy of a bag its own notebook', () => {
    const one = { ...A, fingerprint: 'f1' }, copy = { ...B, fingerprint: 'f1' }
    const [own, other] = loadNotebooks([one, copy]).notebooks
    saveNotebook({ ...own, cells: [plot()] })
    expect(loadNotebooks([one, copy]).notebooks.map(n => n.cells.length)).toEqual([1, 0])
    expect(mergeBags([own, other], [copy]).map(n => n.id)).toEqual(['nb-bag-2'])
  })

  it('drops what it can’t read and keeps the rest', () => {
    // Would catch: one damaged entry leaving the page blank.
    storage.setItem('rr.notebook.nb-1', '{not json')
    storage.setItem('rr.notebook.nb-2', JSON.stringify({
      id: 'nb-2', title: 'ok', cells: [{ id: 'x', type: 'plot', topic: 7, window: [3, 1] }, { type: 'nope' }, null] }))
    storage.setItem('rr.notebook-folders', '"what"')
    const { notebooks, folders } = loadNotebooks([])
    expect(folders).toEqual([])
    expect(notebooks.map(n => [n.title, n.cells])).toEqual([['ok', [{ id: 'x', type: 'plot' }]]])
  })

  it('says when the browser keeps nothing', () => {
    // Would catch: a page that promises to save and doesn't, or crashes.
    const refuse = () => { throw new DOMException('denied', 'SecurityError') }
    vi.stubGlobal('localStorage', { get length() { return refuse() }, key: refuse, getItem: refuse, setItem: refuse, removeItem: refuse })
    expect(loadNotebooks([A])).toMatchObject({ storage: false, notebooks: [{ id: 'nb-bag-1' }] })
    expect(saveNotebook(blank('nb-1'))).toBe(false)
    expect(readFolders()).toEqual([])
    expect(lastOpened()).toBeNull()
    expect(() => rememberOpened('nb-1')).not.toThrow()
  })

  it('stores nothing for a bag nobody worked on', () => {
    const [mine] = loadNotebooks([A]).notebooks
    saveNotebook({ ...mine, cells: [plot()] })
    saveNotebook({ ...mine, cells: [] })
    expect(storage.length).toBe(0)
  })
})

describe('another tab', () => {
  it('shows its edits, its new notebooks and its deletions', () => {
    // Would catch: two tabs overwriting each other's cells.
    const [mine] = loadNotebooks([A]).notebooks
    const edited = applyStorageEvent(
      { key: storageKey(mine), newValue: JSON.stringify({ ...mine, cells: [plot()] }) }, [mine], [A])!
    expect(edited[0].cells).toEqual([plot()])
    const added = applyStorageEvent(
      { key: 'rr.notebook.nb-9', newValue: JSON.stringify(blank('nb-9')) }, edited, [A])!
    expect(added.map(n => n.id)).toEqual(['nb-bag-1', 'nb-9'])
    expect(applyStorageEvent({ key: 'rr.notebook.nb-9', newValue: null }, added, [A])!.length).toBe(1)
    expect(applyStorageEvent({ key: 'rr.help.agentHost', newValue: 'x' }, added, [A])).toBeNull()
  })
})

describe('a share link', () => {
  const open = (nb: Notebook, here: Notebook[], bags: Bag[]) => {
    const url = new URL(shareUrl(nb, 'http://localhost:8080'))
    expect(url.pathname).toBe(`/n/${nb.id}`)
    return openShared(readShared(url.hash)!, here, bags, () => 'nb-copy')
  }

  it('opens the notebook it names in a browser that never saw it', () => {
    // Would catch: a link that opens an empty workspace.
    const mine = blank('nb-5', { title: 'Überlauf 3 µs', cells: [plot()], bagPath: A.path, folderId: 'f1' })
    const { notebooks, openId } = open(mine, loadNotebooks([A]).notebooks, [A])
    expect(openId).toBe('nb-5')
    expect(notebooks.find(n => n.id === 'nb-5')).toMatchObject({
      title: 'Überlauf 3 µs', cells: [plot()], bagId: 1, folderId: null })
  })

  it('fills a bag’s untouched notebook, whatever id the bag has there', () => {
    const [mine] = loadNotebooks([A]).notebooks
    const here = loadNotebooks([B, bag(9, A.path)]).notebooks
    const { notebooks, openId } = open({ ...mine, cells: [plot()] }, here, [B, bag(9, A.path)])
    expect(openId).toBe('nb-bag-9')
    expect(notebooks.find(n => n.id === openId)!.cells).toEqual([plot()])
  })

  it('never overwrites the reader’s own version', () => {
    // Would catch: opening a colleague's link losing your cells.
    const [mine] = loadNotebooks([A]).notebooks
    const own = { ...mine, cells: [plot('other')] }
    const first = open({ ...mine, cells: [plot()] }, [own], [A])
    expect(first.openId).toBe('nb-copy')
    expect(first.notebooks.map(n => [n.title, n.cells[0].id])).toEqual([['a', 'other'], ['a (shared)', 'c1']])
    // The same link again opens that copy, not a second one.
    expect(open({ ...mine, cells: [plot()] }, first.notebooks, [A])).toEqual(first)
  })

  it('refuses a damaged link', () => {
    expect(readShared('#nb=abc')).toBeNull()
    expect(readShared('')).toBeNull()
  })
})
