import type { Bag } from '../api'
import { NO_LIMIT } from '../lib/syncSettings'
import { attachBagToNotebook, bagFields, defaultTitle, notebooksFromBags, withBagFacts } from './build'
import { Cell, CellType, Folder, NO_BAG_HEALTH, Notebook } from './types'

// Where notebooks live: this browser's localStorage. No account and no
// server copy, so another browser sees them only through a share link, which
// carries the notebook itself (shareUrl, readShared).
//
// One entry per notebook, so two tabs editing two notebooks don't undo each
// other. A bag's own notebook is stored under the bag's path, not its id:
// ids are given out again when an index is rebuilt.

const PREFIX = 'rr.notebook.'
export const FOLDERS_KEY = 'rr.notebook-folders'
const LAST_KEY = 'rr.notebook-last'

// What is kept. The bag's facts (health, topics, counts) come from the
// server on every load.
export interface SavedNotebook {
  id: string
  title: string
  folderId?: string | null
  bagPath?: string
  fingerprint?: string
  bagId?: number
  cells: Cell[]
}

export function isBagNotebook(id: string): boolean {
  return id.startsWith('nb-bag-')
}

export function storageKey(nb: Pick<Notebook, 'id' | 'bagPath'>): string {
  return PREFIX + (isBagNotebook(nb.id) && nb.bagPath ? `bag:${nb.bagPath}` : nb.id)
}

function toSaved(nb: Notebook): SavedNotebook {
  return { id: nb.id, title: nb.title, folderId: nb.folderId ?? null, bagPath: nb.bagPath, fingerprint: nb.fingerprint, bagId: nb.bagId, cells: nb.cells }
}

// The bag a notebook is about: the one at its path, else the same recording
// at another, which is where it was moved to (or, for a share link, where the
// reader has it). A moved bag keeps its id, which tells it from a copy.
function bagOf(nb: Pick<SavedNotebook, 'bagPath' | 'fingerprint' | 'bagId'>, bags: Bag[]): Bag | undefined {
  if (!nb.bagPath) return undefined
  const same = bags.filter(b => !!b.fingerprint && b.fingerprint === nb.fingerprint)
  return bags.find(b => b.path === nb.bagPath) ?? same.find(b => b.id === nb.bagId) ?? same[0]
}

const CELL_TYPES = new Set<CellType>([
  'plot', 'stats', 'sync', 'health', 'image', 'search', 'scene', 'transform', 'compare', 'query',
])
const isText = (v: unknown): v is string => typeof v === 'string'
const isNumber = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v)
const listOf = <T,>(is: (v: unknown) => v is T) => (v: unknown): v is T[] => Array.isArray(v) && v.every(is)

const CELL_FIELDS: { [K in Exclude<keyof Cell, 'id' | 'type'>]: (v: unknown) => boolean } = {
  topic: isText, topics: listOf(isText), frame: isNumber, query: isText, minSimilarity: isNumber,
  op: isText, column: isText, expression: isText,
  params: v => !!v && typeof v === 'object' && Object.values(v).every(isNumber),
  bagPaths: listOf(isText), method: isText, anchor: isText,
  toleranceMs: v => isNumber(v) || v === NO_LIMIT, toleranceTyped: isText,
  shown: listOf(isText), window: v => listOf(isNumber)(v) && v.length === 2 && v[0] < v[1],
  collapsed: v => typeof v === 'boolean', ownTime: v => typeof v === 'boolean',
}

function readCell(raw: unknown, i: number): Cell | null {
  if (!raw || typeof raw !== 'object') return null
  const r = raw as Record<string, unknown>
  if (!CELL_TYPES.has(r.type as CellType)) return null
  const cell: Record<string, unknown> = { id: isText(r.id) ? r.id : `cell-${i}`, type: r.type }
  for (const [name, ok] of Object.entries(CELL_FIELDS)) if (ok(r[name])) cell[name] = r[name]
  if (cell.anchor && (!Array.isArray(cell.topics) || !cell.topics.includes(cell.anchor))) delete cell.anchor
  return cell as unknown as Cell
}

// A stored or shared notebook, with anything malformed left out: storage can
// be older than this build, and a link can be edited.
export function parseNotebook(text: string | null): SavedNotebook | null {
  if (!text) return null
  try {
    const raw = JSON.parse(text) as Record<string, unknown>
    if (!raw || !isText(raw.id) || !isText(raw.title) || !Array.isArray(raw.cells)) return null
    return {
      id: raw.id,
      title: raw.title.slice(0, 200),
      folderId: isText(raw.folderId) ? raw.folderId : null,
      bagPath: isText(raw.bagPath) ? raw.bagPath : undefined,
      fingerprint: isText(raw.fingerprint) ? raw.fingerprint : undefined,
      bagId: isNumber(raw.bagId) ? raw.bagId : undefined,
      cells: raw.cells.slice(0, 500).map(readCell).filter((c): c is Cell => c !== null),
    }
  } catch {
    return null
  }
}

function blankNotebook(saved: SavedNotebook): Notebook {
  return {
    id: saved.id, title: saved.title, folderId: saved.folderId, bag: '—', bagPath: saved.bagPath, fingerprint: saved.fingerprint,
    health: NO_BAG_HEALTH, durationLabel: '—', durationSec: 0,
    topicCount: 0, messageCount: 0, bagTopics: [], cells: saved.cells,
  }
}

// A saved notebook with its bag's facts filled in. Without the bag (deleted,
// or not indexed here) it keeps its cells and asks for one.
export function withBag(saved: SavedNotebook, bags: Bag[]): Notebook {
  const bag = bagOf(saved, bags)
  return bag ? { ...blankNotebook(saved), ...bagFields(bag) } : blankNotebook(saved)
}

export interface Loaded {
  notebooks: Notebook[]
  folders: Folder[]
  // False when the browser refuses storage: nothing will survive a reload.
  storage: boolean
}

// Every bag's notebook and every notebook the user made, as they left them.
export function loadNotebooks(bags: Bag[]): Loaded {
  const starters = notebooksFromBags(bags)
  try {
    const saved: SavedNotebook[] = []
    const byPath = new Map<string, SavedNotebook>()
    for (let i = 0; i < localStorage.length; i++) {
      const key = localStorage.key(i)
      if (!key?.startsWith(PREFIX)) continue
      const nb = parseNotebook(localStorage.getItem(key))
      if (!nb) continue
      if (key.startsWith(`${PREFIX}bag:`)) byPath.set(key.slice(PREFIX.length + 4), nb)
      else saved.push(nb)
    }
    for (const [path, nb] of [...byPath]) {
      const to = bagOf({ ...nb, bagPath: path }, bags)?.path ?? path
      if (byPath.has(to)) continue
      byPath.set(to, nb)
      localStorage.setItem(`${PREFIX}bag:${to}`, JSON.stringify({ ...nb, bagPath: to }))
      localStorage.removeItem(`${PREFIX}bag:${path}`)
    }
    // Ids start with the time they were made.
    saved.sort((a, b) => a.id.localeCompare(b.id))
    const folders = readFolders()
    const known = new Set(folders.map(f => f.id))
    const inFolder = (nb: Notebook): Notebook =>
      (nb.folderId && !known.has(nb.folderId) ? { ...nb, folderId: null } : nb)
    return {
      storage: true,
      folders,
      notebooks: [
        ...starters.map(nb => {
          const mine = nb.bagPath ? byPath.get(nb.bagPath) : undefined
          return mine ? inFolder({ ...nb, title: mine.title, folderId: mine.folderId, cells: mine.cells }) : nb
        }),
        ...saved.map(nb => inFolder(withBag(nb, bags))),
      ],
    }
  } catch {
    return { notebooks: starters, folders: [], storage: false }
  }
}

// Nothing that is kept differs. Edits replace the cell list, never change it
// in place, so comparing references is enough.
export function sameSaved(a: Notebook, b: Notebook): boolean {
  return a.cells === b.cells && a.title === b.title && a.bagPath === b.bagPath
    && (a.folderId ?? null) === (b.folderId ?? null)
}

// The library changed (a scan, an upload, a bag taken out). A new bag gets its
// notebook, as it was left if the bag was here before. One that was taken out
// takes its own notebook with it; the others keep their cells and ask for a bag.
export function mergeBags(notebooks: Notebook[], bags: Bag[]): Notebook[] {
  const known = notebooks.flatMap(nb => {
    // A copy of a bag that was taken out has its own notebook.
    const found = bagOf(nb, bags)
    const bag = isBagNotebook(nb.id) && found?.id !== nb.bagId && found?.path !== nb.bagPath ? undefined : found
    if (bag) return [withBagFacts(nb, bag)]
    if (nb.bagId == null) return [nb]
    return isBagNotebook(nb.id) ? [] : [blankNotebook(nb)]
  })
  const have = new Set(known.map(nb => nb.bagId))
  const added = loadNotebooks(bags).notebooks.filter(nb => isBagNotebook(nb.id) && !have.has(nb.bagId))
  return [...known, ...added]
}

// Write one notebook; false when the browser won't (full, or blocked). A
// bag's notebook nobody touched isn't worth an entry.
export function saveNotebook(nb: Notebook): boolean {
  try {
    const untouched = isBagNotebook(nb.id) && !nb.cells.length && !nb.folderId && nb.title === defaultTitle(nb.bag)
    if (untouched) localStorage.removeItem(storageKey(nb))
    else localStorage.setItem(storageKey(nb), JSON.stringify(toSaved(nb)))
    return true
  } catch {
    return false
  }
}

export function forgetNotebook(nb: Notebook): void {
  try { localStorage.removeItem(storageKey(nb)) } catch { /* nothing was stored */ }
}

export function readFolders(): Folder[] {
  try {
    const raw = JSON.parse(localStorage.getItem(FOLDERS_KEY) ?? '[]')
    if (!Array.isArray(raw)) return []
    return raw.filter(f => f && isText(f.id) && isText(f.name))
      .map(f => ({ id: f.id, name: f.name, collapsed: f.collapsed === true }))
  } catch {
    return []
  }
}

export function saveFolders(folders: Folder[]): boolean {
  try {
    if (folders.length) localStorage.setItem(FOLDERS_KEY, JSON.stringify(folders))
    else localStorage.removeItem(FOLDERS_KEY)
    return true
  } catch {
    return false
  }
}

// The notebook to open at /n: the one that was open last.
export function lastOpened(): string | null {
  try { return localStorage.getItem(LAST_KEY) } catch { return null }
}

export function rememberOpened(id: string): void {
  try { localStorage.setItem(LAST_KEY, id) } catch { /* /n opens the first one */ }
}

// Another tab saved a notebook (or its folders, or removed one): what this
// tab should now show, or null when the change isn't about notebooks.
export function applyStorageEvent(
  e: Pick<StorageEvent, 'key' | 'newValue'>, notebooks: Notebook[], bags: Bag[],
): Notebook[] | null {
  if (!e.key?.startsWith(PREFIX)) return null
  const key = e.key
  const at = notebooks.findIndex(nb => storageKey(nb) === key)
  const saved = parseNotebook(e.newValue)
  if (at < 0) {
    return saved && !key.startsWith(`${PREFIX}bag:`) ? [...notebooks, withBag(saved, bags)] : null
  }
  const mine = notebooks[at]
  if (!saved) {
    // Removed: a bag's notebook is empty again, one the user made is gone.
    return isBagNotebook(mine.id)
      ? notebooks.map(nb => (nb === mine ? { ...nb, title: defaultTitle(nb.bag), cells: [], folderId: null } : nb))
      : notebooks.filter(nb => nb !== mine)
  }
  const next = mine.bagPath === saved.bagPath
    ? { ...mine, title: saved.title, folderId: saved.folderId, cells: saved.cells }
    : withBag({ ...saved, id: mine.id }, bags)
  return notebooks.map(nb => (nb === mine ? next : nb))
}

// ---- Share links -----------------------------------------------------------

function toBase64Url(text: string): string {
  let binary = ''
  for (const byte of new TextEncoder().encode(text)) binary += String.fromCharCode(byte)
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '')
}

function fromBase64Url(text: string): string {
  const binary = atob(text.replace(/-/g, '+').replace(/_/g, '/'))
  return new TextDecoder().decode(Uint8Array.from(binary, c => c.charCodeAt(0)))
}

// A link to this notebook. The notebook travels in the part after #, which
// browsers don't send to any server, so the link works in another browser
// that reaches this dashboard. Folders are private to a browser.
export function shareUrl(nb: Notebook, origin: string): string {
  const { folderId: _private, ...shared } = toSaved(nb)
  return `${origin}/n/${encodeURIComponent(nb.id)}#nb=${toBase64Url(JSON.stringify(shared))}`
}

export function readShared(hash: string): SavedNotebook | null {
  const data = /^#nb=([\w-]+)$/.exec(hash)?.[1]
  if (!data) return null
  try { return parseNotebook(fromBase64Url(data)) } catch { return null }
}

const sameCells = (a: Cell[], b: Cell[]) => JSON.stringify(a) === JSON.stringify(b)

// Open a shared notebook next to what this browser already has. The user's
// own version of it is never overwritten: a different one opens as a copy.
export function openShared(
  shared: SavedNotebook, notebooks: Notebook[], bags: Bag[], newId: () => string,
): { notebooks: Notebook[]; openId: string } {
  const bag = bagOf(shared, bags)
  const own = notebooks.find(nb => (isBagNotebook(shared.id) ? !!bag && nb.id === `nb-bag-${bag.id}` : nb.id === shared.id))
  if (own && sameCells(own.cells, shared.cells)) return { notebooks, openId: own.id }
  if (own && !own.cells.length) {
    const filled = { ...own, title: shared.title, cells: shared.cells }
    const next = bag && own.bagPath !== bag.path ? attachBagToNotebook(filled, bag) : filled
    return { notebooks: notebooks.map(nb => (nb === own ? next : nb)), openId: own.id }
  }
  // Opening the same link twice shouldn't pile up copies.
  const copy = notebooks.find(nb => nb.bagPath === (bag?.path ?? shared.bagPath) && nb.title === `${shared.title} (shared)` && sameCells(nb.cells, shared.cells))
  if (copy) return { notebooks, openId: copy.id }
  const id = own || isBagNotebook(shared.id) ? newId() : shared.id
  const title = own ? `${shared.title} (shared)` : shared.title
  const added = withBag({ ...shared, id, title, folderId: null }, bags)
  return { notebooks: [...notebooks, added], openId: id }
}
