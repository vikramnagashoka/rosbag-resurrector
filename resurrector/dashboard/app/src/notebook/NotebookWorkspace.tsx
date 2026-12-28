import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { Link, useLocation, useNavigate, useParams } from 'react-router-dom'
import '../styles/notebook.css'
import { api, Bag, ApiError, bagLabel, bagState, UndecodableTopicInfo } from '../api'
import {
  Notebook, Folder, HealthTier, CellType, Cell, NO_BAG_HEALTH, bagHealth, nextCellId, nextFolderId,
  plottableTopics, syncableTopics, imageTopics, pointcloudTopics, nothingFor, startingTopics, topicMessageCount,
} from './types'
import { UNTITLED, attachBagToNotebook, defaultTitle } from './build'
import {
  FOLDERS_KEY, applyStorageEvent, forgetNotebook, isBagNotebook, lastOpened, loadNotebooks, mergeBags,
  openShared, readFolders, readShared, rememberOpened, saveFolders, saveNotebook, sameSaved, shareUrl,
} from './store'
import { buildCatalog, matchCommands, CommandEntry } from './commands'
import CommandPalette, { PALETTE_ROWS, paletteRowId } from './CommandPalette'
import { isMac } from './CopyCommand'
import { copyText } from '../lib/copyText'
import { count, matchesWords } from '../lib/format'
import { SHOW_ALL } from '../components/BagPicker'
import ChangedBag from '../components/ChangedBag'
import { BagFile } from '../lib/bagFile'
import { useBagNow } from '../lib/useBagNow'
import { kept } from '../lib/useLoad'
import { useOnReturn } from '../lib/useOnReturn'
import { useRemoveBag } from '../lib/useRemoveBag'
import { useScan } from '../lib/useScan'
import { useTitle } from '../lib/useTitle'
import { useCapabilityCheck } from '../components/InstallBanner'
import ScanErrors from '../components/ScanErrors'
import ScanProgress from '../components/ScanProgress'
import AddBag from './AddBag'
import CellFeed from './CellFeed'
import ExportDialog from './ExportDialog'
import DecoderNotice from './DecoderNotice'

// The notebook workspace: rail + header + cell feed + docked command bar.
//
// Every indexed bag has a notebook, and the user can add more. Cells and
// folders are kept in this browser (store.ts), so they survive a reload and
// a visit to another page. The address names the open notebook (/n/<id>).

const TIER_VARS: Record<HealthTier, { color: string; bg: string }> = {
  good: { color: 'var(--nb-health-good)', bg: 'var(--nb-health-good-bg)' },
  warn: { color: 'var(--nb-health-warn)', bg: 'var(--nb-health-warn-bg)' },
  bad: { color: 'var(--nb-health-bad)', bg: 'var(--nb-health-bad-bg)' },
  none: { color: 'var(--nb-health-none)', bg: 'var(--nb-health-none-bg)' },
}

// The notebook's own pages, and the older ones for what only they have.
// Comparing bags is a cell (see the Compare bags suggestion).
const RAIL_LINKS: { to: string; label: string; glyph: string; title?: string }[] = [
  { to: '/n/library', label: 'Library', glyph: '▤' },
  { to: '/n/datasets', label: 'Datasets', glyph: '⊞' },
  { to: '/n/bridge', label: 'Bridge', glyph: '⇉' },
  { to: '/n/help', label: 'Help & Docs', glyph: '?' },
  {
    to: '/classic', label: 'Classic pages', glyph: '◧',
    title: 'Open the older pages: Explorer with bookmarks and trim, Compare runs, search across all bags',
  },
]

// Suggestion chips. `type` is the cell they add.
const SUGGESTIONS: { label: string; type: CellType }[] = [
  { label: 'Plot signal', type: 'plot' },
  { label: 'Transform', type: 'transform' },
  { label: 'Statistics', type: 'stats' },
  { label: 'Health report', type: 'health' },
  { label: 'Synchronize', type: 'sync' },
  { label: 'Compare bags', type: 'compare' },
  { label: 'Camera frames', type: 'image' },
  { label: '3D scene', type: 'scene' },
  { label: 'Semantic search', type: 'search' },
  { label: 'Query', type: 'query' },
]

const newNotebookId = () => `nb-${Date.now()}`

export default function NotebookWorkspace() {
  const { notebookId } = useParams()
  const { hash } = useLocation()
  const navigate = useNavigate()
  const [notebooks, setNotebooks] = useState<Notebook[]>([])
  const [bags, setBags] = useState<Bag[]>([])   // indexed bags, for the attach picker
  const [folders, setFolders] = useState<Folder[]>([])
  const [renamingFolderId, setRenamingFolderId] = useState<string | null>(null)
  const [renaming, setRenaming] = useState(false)   // the open notebook, in the header
  // Which notebooks the rail lists, and which bags a blank one is offered.
  const [railFilter, setRailFilter] = useState('')
  const [bagFilter, setBagFilter] = useState('')
  // The rail "+" popover (New notebook / New folder / Scan folder).
  const [addMenuOpen, setAddMenuOpen] = useState(false)
  // Rail "Scan folder" form — bulk-import bags from a server-side directory.
  const [scanOpen, setScanOpen] = useState(false)
  const [scanPath, setScanPath] = useState('')
  // Bag-picker single-file upload state (per active notebook attach flow).
  const [uploadBusy, setUploadBusy] = useState(false)
  const [uploadErr, setUploadErr] = useState<string | null>(null)
  const fileInputRef = useRef<HTMLInputElement>(null)
  // The notebook /n opens, when the address names none.
  const [startId, setStartId] = useState<string | null>(null)
  const [query, setQuery] = useState('')
  const [paletteOpen, setPaletteOpen] = useState(false)
  const [paletteRow, setPaletteRow] = useState(0)
  const [loading, setLoading] = useState(true)
  const [loadError, setLoadError] = useState<string | null>(null)
  const [loads, setLoads] = useState(0)   // tries at loading the bags
  // False once the browser refuses to keep notebooks (blocked or full).
  const [storageOk, setStorageOk] = useState(true)
  // Real system status for the rail footer (replaces the old fake bars).
  const { caps, problem: capsProblem } = useCapabilityCheck()   // for the rail's footer
  const [copied, setCopied] = useState(false)
  // The link, on the page, when it couldn't be put on the clipboard.
  const [shareText, setShareText] = useState<string | null>(null)
  const [linkProblem, setLinkProblem] = useState<string | null>(null)
  const [exportOpen, setExportOpen] = useState(false)
  // Per bag id: topics with no decoder (fetched when a bag's notebook opens),
  // and what's shown once a loaded folder made them decodable.
  const [undecodable, setUndecodable] = useState<Record<number, UndecodableTopicInfo[]>>({})
  const [decodedNote, setDecodedNote] = useState<Record<number, { text: string; path: string }>>({})
  // Per-cell UI state, keyed by cell id.
  const [runtime, setRuntime] = useState<Record<string, number>>({})
  // Linked time cursor, in seconds from the bag's start. Cells on "Own time"
  // use their own `localCursor` instead.
  const [cursor, setCursor] = useState<number | null>(null)
  const [localCursor, setLocalCursor] = useState<Record<string, number>>({})
  const inputRef = useRef<HTMLInputElement>(null)
  const feedRef = useRef<HTMLDivElement>(null)
  const listRef = useRef<HTMLDivElement>(null)
  // Last seen (notebook id, cell count) — drives the append auto-scroll.
  const prevCells = useRef<{ id: string | null; n: number }>({ id: null, n: 0 })

  // Each notebook and the folders as storage has them, so only a real change
  // is written, and a change another tab wrote isn't written back.
  const saved = useRef<{ notebooks: Map<string, Notebook>; folders: Folder[] } | null>(null)

  useEffect(() => {
    let cancelled = false
    setLoading(true); setLoadError(null)
    api.listBags()
      .then(loaded => {
        if (cancelled) return
        const stored = loadNotebooks(loaded)
        saved.current = { notebooks: new Map(stored.notebooks.map(n => [n.id, n])), folders: stored.folders }
        setBags(loaded)
        setNotebooks(stored.notebooks)
        setFolders(stored.folders)
        setStorageOk(stored.storage)
        const last = lastOpened()
        setStartId((stored.notebooks.find(n => n.id === last) ?? stored.notebooks[0])?.id ?? null)
      })
      .catch(e => { if (!cancelled) setLoadError(String(e?.message ?? e)) })
      .finally(() => { if (!cancelled) setLoading(false) })
    return () => { cancelled = true }
  }, [loads])

  // Save what changed as it changes: leaving the page needs no goodbye.
  useEffect(() => {
    const was = saved.current
    if (!was) return
    let ok: boolean | null = null
    for (const nb of notebooks) {
      const before = was.notebooks.get(nb.id)
      if (before && sameSaved(before, nb)) continue
      ok = saveNotebook(nb) && ok !== false
      was.notebooks.set(nb.id, nb)
    }
    if (was.folders !== folders) {
      ok = saveFolders(folders) && ok !== false
      was.folders = folders
    }
    if (ok !== null) setStorageOk(ok)
  }, [notebooks, folders])

  // Another tab of this browser changed a notebook: show it here too.
  useEffect(() => {
    function onStorage(e: StorageEvent) {
      const was = saved.current
      if (!was) return
      if (e.key === FOLDERS_KEY) {
        was.folders = readFolders()
        setFolders(was.folders)
        return
      }
      setNotebooks(prev => {
        const next = applyStorageEvent(e, prev, bags)
        if (!next) return prev
        for (const nb of next) if (!prev.includes(nb)) was.notebooks.set(nb.id, nb)
        return next
      })
    }
    window.addEventListener('storage', onStorage)
    return () => window.removeEventListener('storage', onStorage)
  }, [bags])

  // A share link carries its notebook after the #. Open it, then drop that
  // part: the address names the notebook from there on.
  useEffect(() => {
    if (loading || loadError || !hash.startsWith('#nb=')) return
    const shared = readShared(hash)
    if (!shared) {
      setLinkProblem('This link is cut off or damaged, so its notebook can’t be read. Copy it again with Share.')
      navigate('/n', { replace: true })
      return
    }
    const opened = openShared(shared, notebooks, bags, newNotebookId)
    setNotebooks(opened.notebooks)
    navigate(`/n/${opened.openId}`, { replace: true })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [hash, loading, loadError])

  // ⌘K / Ctrl+K focuses the command bar from anywhere in the workspace.
  useEffect(() => {
    function onKey(e: KeyboardEvent) {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault()
        inputRef.current?.focus()
        setPaletteOpen(true)   // the whole list, to browse with the arrow keys
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  const activeId = notebookId ?? startId
  const active = notebooks.find(n => n.id === activeId) ?? null
  useTitle(active?.title)
  const activeBagId = active?.bagId
  const activeBag = bags.find(b => b.id === activeBagId)
  const openNotebook = (id: string) => { setLinkProblem(null); navigate(`/n/${id}`) }

  useEffect(() => {
    if (active) rememberOpened(active.id)
    // Another notebook is another recording: its clock starts over.
    setCursor(null)
    setRenaming(false)
    setBagFilter('')
    setShareText(null)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [active?.id])

  // The open notebook can be far down a long rail.
  useEffect(() => {
    const list = listRef.current?.getBoundingClientRect()
    const entry = listRef.current?.querySelector('.nb-list-item.active')
    const at = entry?.getBoundingClientRect()
    if (list && at && (at.top < list.top || at.bottom > list.bottom)) entry!.scrollIntoView({ block: 'center' })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [active?.id])

  function applyUndecodable(bagId: number, list: UndecodableTopicInfo[]) {
    const names = list.map(t => t.topic)
    setNotebooks(prev => prev.map(n => (n.bagId === bagId ? { ...n, undecodableTopics: names } : n)))
  }

  async function refreshUndecodable(bagId: number): Promise<UndecodableTopicInfo[]> {
    const r = await api.getBagDecoders(bagId)
    setUndecodable(prev => ({ ...prev, [bagId]: r.undecodable }))
    applyUndecodable(bagId, r.undecodable)
    return r.undecodable
  }

  // Ask once per bag which topics can't be decoded. A notebook that just
  // had a bag attached carries no list yet, so it gets the known one.
  useEffect(() => {
    if (activeBagId == null) return
    const known = undecodable[activeBagId]
    if (known === undefined) {
      refreshUndecodable(activeBagId).catch(() => { /* no notice on failure */ })
    } else if (active && active.undecodableTopics === undefined) {
      applyUndecodable(activeBagId, known)
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeBagId, active?.id, active?.undecodableTopics, undecodable])

  async function onDefinitionsLoaded(bagId: number, path: string, types: string[]) {
    const before = (undecodable[bagId] ?? []).map(t => t.topic)
    // Loaded definitions apply to every bag the server opens, so every
    // other bag's list is stale too: drop them; each re-checks when opened.
    setUndecodable({})
    const remaining = await refreshUndecodable(bagId)
    if (remaining.length === 0) {
      const text = `Loaded ${count(types.length, 'message type')} from ${path}. ` +
        `${before.join(', ')} ${before.length === 1 ? 'decodes' : 'decode'} now.`
      setDecodedNote(prev => ({ ...prev, [bagId]: { text, path } }))
    }
    // The bags' versions have the definitions in them, and the cells read again on another one.
    await refreshBags().catch(() => {})
  }

  // A cell appended to the ACTIVE notebook scrolls into view — otherwise
  // adding from a chip while scrolled up appends invisibly below the fold
  // and looks like the click did nothing. Switching notebooks (or deleting
  // cells) must not scroll, hence the (id, count) comparison.
  useEffect(() => {
    const n = active?.cells.length ?? 0
    const prev = prevCells.current
    if (active && prev.id === active.id && n > prev.n) {
      feedRef.current?.scrollTo({ top: feedRef.current.scrollHeight, behavior: 'smooth' })
    }
    prevCells.current = { id: active?.id ?? null, n }
  }, [active, active?.cells.length])

  const catalog = useMemo(() => buildCatalog(active), [active])
  const matches = useMemo(() => (active ? matchCommands(query, catalog, active) : []), [catalog, query, active])
  const paletteShown = paletteOpen && active?.bagId != null
  // The list got shorter under the highlight.
  const row = Math.min(paletteRow, Math.min(matches.length, PALETTE_ROWS) - 1)

  function appendCell(cell: Cell) {
    if (!active) return
    setNotebooks(prev => prev.map(n =>
      n.id === active.id ? { ...n, cells: [...n.cells, cell] } : n,
    ))
  }

  function runEntry(e: CommandEntry) {
    if (!e.makeCell) return   // the row says what's wrong; keep the text to fix
    appendCell(e.makeCell())
    setQuery('')
    setPaletteOpen(false)
    setPaletteRow(0)
  }

  function onInputKeyDown(ev: React.KeyboardEvent) {
    if (ev.key === 'Enter' && matches.length && (paletteShown || query.trim())) {
      ev.preventDefault()
      runEntry(matches[row])
    } else if (ev.key === 'ArrowDown' || ev.key === 'ArrowUp') {
      ev.preventDefault()
      const n = Math.min(matches.length, PALETTE_ROWS)
      if (!paletteShown) { setPaletteOpen(true); setPaletteRow(0) }
      else if (n) setPaletteRow((row + (ev.key === 'ArrowDown' ? 1 : n - 1)) % n)
    } else if (ev.key === 'Escape') {
      setPaletteOpen(false)
      inputRef.current?.blur()
    }
  }

  function newNotebook(folderId: string | null = null) {
    const id = newNotebookId()
    const blank: Notebook = {
      id, title: UNTITLED, folderId, bag: '—',
      health: NO_BAG_HEALTH, durationLabel: '—', durationSec: 0,
      topicCount: 0, messageCount: 0, bagTopics: [], cells: [],
    }
    setNotebooks(prev => [...prev, blank])
    openNotebook(id)
    setAddMenuOpen(false)
  }

  // Only for notebooks the user made; a bag's own stays with its bag.
  function deleteNotebook(nb: Notebook) {
    const n = nb.cells.length
    if (n && !window.confirm(`Delete “${nb.title}” and its ${count(n, 'cell')}?`)) return
    drop(nb)
    const rest = notebooks.filter(x => x.id !== nb.id)
    if (nb.id === activeId) {
      setStartId(rest[0]?.id ?? null)
      navigate(rest.length ? `/n/${rest[0].id}` : '/n', { replace: true })
    }
  }

  // Bind an indexed bag to the active (blank) notebook so it has data to
  // analyze. Preserves the notebook's id, folder, and any cells. One with
  // nothing in it gives way to the bag's own, unless that is in use: two empty
  // notebooks on one bag can't be told apart.
  function attachBag(nb: Notebook, bag: Bag) {
    const ownId = `nb-bag-${bag.id}`
    const own = notebooks.find(n => n.id === ownId)
    if (nb.cells.length || nb.title !== UNTITLED || nb.bagPath || own?.cells.length) {
      setNotebooks(prev => prev.map(n => (n.id === nb.id ? attachBagToNotebook(n, bag, prev.map(x => x.title)) : n)))
      return
    }
    drop(nb)
    if (nb.folderId) moveNotebook(ownId, nb.folderId)
    navigate(`/n/${ownId}`, { replace: true })
  }

  function drop(nb: Notebook) {
    forgetNotebook(nb)
    saved.current?.notebooks.delete(nb.id)
    setNotebooks(prev => prev.filter(x => x.id !== nb.id))
  }

  function rename(nb: Notebook, typed: string) {
    const title = typed.trim() || (nb.bagId == null ? UNTITLED : defaultTitle(nb.bag))
    setNotebooks(prev => prev.map(n => (n.id === nb.id ? { ...n, title } : n)))
    setRenaming(false)
  }

  // The library changed: bring its bags and their notebooks up to date.
  async function refreshBags(): Promise<Bag[]> {
    const loaded = await api.listBags()
    if (kept(bags, loaded) === bags) return bags
    setBags(loaded)
    setNotebooks(prev => mergeBags(prev, loaded))
    setStartId(id => id ?? (loaded.length ? `nb-bag-${loaded[0].id}` : null))
    return loaded
  }

  // It changes in a terminal too.
  useOnReturn(() => {
    if (saved.current) refreshBags().catch(() => { /* what is here stays */ })
    else if (loadError) setLoads(n => n + 1)
  })

  // The bags that this notebook reads: its own, and those of its compare cells.
  const compared = active?.cells.flatMap(c => (c.type === 'compare' && c.bagPaths) || []) ?? []
  const checkBags = useBagNow(
    bags.filter(b => b.id === activeBag?.id || compared.includes(b.path)), () => { refreshBags().catch(() => {}) }, cursor)
  // Another file can have other topics without a decoder.
  const lastBag = useRef(activeBag)
  useEffect(() => {
    if (activeBag && lastBag.current?.id === activeBag.id && !activeBag.missing) {
      refreshUndecodable(activeBag.id).catch(() => { /* no notice on failure */ })
    }
    lastBag.current = activeBag
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagState(activeBag)])

  // Rail "Scan folder": bulk-import every bag under a server-side directory.
  const { scan, stop: stopScan, job: scanJob, stopping, scanning, line: scanLine, errors: scanErrors, damaged } = useScan(refreshBags)
  const scanRunning = scanJob !== null
  useEffect(() => { if (scanRunning) setScanOpen(true) }, [scanRunning])   // one that was already running

  function runScan(ev: React.FormEvent) {
    ev.preventDefault()
    if (scanPath.trim() && !scanning) scan(scanPath.trim())
  }

  const removeBag = useRemoveBag(async () => {
    const loaded = await refreshBags()
    if (active && isBagNotebook(active.id)) {   // its notebook went with it
      setStartId(loaded.length ? `nb-bag-${loaded[0].id}` : null)
      navigate('/n', { replace: true })
    }
  })

  // Bag-picker "Import a new bag": upload one file, index it, attach it to
  // the active notebook (and add it to the pickable library).
  async function onUploadFile(ev: React.ChangeEvent<HTMLInputElement>) {
    const file = ev.target.files?.[0]
    ev.target.value = ''   // allow re-selecting the same file later
    if (!file || !active) return
    setUploadBusy(true); setUploadErr(null)
    try {
      const bag = await api.uploadBag(file)
      const loaded = await refreshBags()
      attachBag(active, loaded.find(b => b.id === bag.id) ?? bag)
    } catch (e) {
      setUploadErr(e instanceof ApiError ? e.message : `Upload failed: ${String(e)}`)
    } finally {
      setUploadBusy(false)
    }
  }

  // The + menu by keyboard: it opens on its first item, arrows move, Escape
  // goes back to the button.
  const addButton = useRef<HTMLButtonElement>(null)
  const firstItem = useCallback((menu: HTMLDivElement | null) => { menu?.querySelector('button')?.focus() }, [])
  function onMenuKey(e: React.KeyboardEvent<HTMLDivElement>) {
    if (e.key === 'Escape' || e.key === 'Tab') {
      setAddMenuOpen(false)
      if (e.key === 'Escape') addButton.current?.focus()
      return
    }
    const items = [...e.currentTarget.querySelectorAll('button')], at = items.indexOf(document.activeElement as HTMLButtonElement)
    const to = { ArrowDown: at + 1, ArrowUp: at - 1, Home: 0, End: -1 }[e.key]
    if (to === undefined) return
    e.preventDefault()
    items[(to + items.length) % items.length].focus()
  }

  function newFolder() {
    const id = nextFolderId()
    setFolders(prev => [...prev, { id, name: 'New folder' }])
    setRenamingFolderId(id)   // open inline rename immediately
    setAddMenuOpen(false)
  }

  function commitFolderName(id: string, name: string) {
    const clean = name.trim() || 'New folder'
    setFolders(prev => prev.map(f => (f.id === id ? { ...f, name: clean } : f)))
    setRenamingFolderId(null)
  }

  // Delete a folder; its notebooks fall back to the top level (never lost).
  function deleteFolder(id: string) {
    setNotebooks(prev => prev.map(n => (n.folderId === id ? { ...n, folderId: null } : n)))
    setFolders(prev => prev.filter(f => f.id !== id))
  }

  function moveNotebook(nbId: string, folderId: string | null) {
    setNotebooks(prev => prev.map(n => (n.id === nbId ? { ...n, folderId } : n)))
  }

  function toggleFolder(id: string) {
    setFolders(prev => prev.map(f => (f.id === id ? { ...f, collapsed: !f.collapsed } : f)))
  }

  function addCell(type: CellType) {
    if (!active) return
    const cell: Cell = { id: nextCellId(), type }
    // Seed each cell type with a sensible default topic / topics.
    const [first, second] = startingTopics(active, type)
    if (type === 'image') cell.frame = 0
    if (type === 'sync') cell.topics = [first, second]
    else if (type !== 'health' && type !== 'search') cell.topic = first
    setNotebooks(prev => prev.map(n =>
      n.id === active.id ? { ...n, cells: [...n.cells, cell] } : n,
    ))
  }

  function patchCell(cellId: string, patch: Partial<Cell>) {
    if (!active) return
    setNotebooks(prev => prev.map(n =>
      n.id === active.id
        ? { ...n, cells: n.cells.map(c => (c.id === cellId ? { ...c, ...patch } : c)) }
        : n,
    ))
  }

  function removeCell(cellId: string) {
    if (!active) return
    setNotebooks(prev => prev.map(n =>
      n.id === active.id ? { ...n, cells: n.cells.filter(c => c.id !== cellId) } : n,
    ))
  }

  // The cursor a given cell reads: its own when unlinked, else the shared one.
  const cursorFor = (cell: Cell): number | null =>
    cell.ownTime ? (localCursor[cell.id] ?? null) : cursor

  // Hovering a cell writes the cursor — shared if linked, local if not.
  function moveCursor(cell: Cell, sec: number | null) {
    if (cell.ownTime) {
      if (sec != null) setLocalCursor(prev => ({ ...prev, [cell.id]: sec }))
    } else {
      setCursor(sec)
    }
  }

  // Flip a cell between Shared time and Own time. Switching to Own seeds its
  // local cursor from the current shared one so it doesn't jump.
  function toggleLink(cell: Cell) {
    if (!cell.ownTime && cursor != null) setLocalCursor(lc => ({ ...lc, [cell.id]: cursor }))
    patchCell(cell.id, { ownTime: !cell.ownTime })
  }

  // "Open frame" from a search result → append an image cell at that frame,
  // on its own time so the linked cursor doesn't take it elsewhere.
  function openFrame(_bagId: number, topic: string, frameIndex: number) {
    appendCell({ id: nextCellId(), type: 'image', topic, frame: frameIndex, ownTime: true })
  }

  function setCellRuntime(cellId: string, ms: number) {
    // Updates on each fetch (a topic change re-measures). onRuntime only
    // fires after a completed fetch, and the cell effects don't depend on
    // runtime, so this can't loop.
    setRuntime(prev => ({ ...prev, [cellId]: ms }))
  }

  // One rail entry. A div (not a button) so the folder-move <select> can
  // nest without an invalid button-in-button. The select stops propagation
  // so changing folder doesn't also switch the active notebook.
  function renderItem(nb: Notebook) {
    return (
      <div
        key={nb.id}
        role="button"
        tabIndex={0}
        className={`nb-list-item${nb.id === activeId ? ' active' : ''}`}
        aria-current={nb.id === activeId ? 'true' : undefined}
        onClick={() => openNotebook(nb.id)}
        onKeyDown={e => {
          if (e.target !== e.currentTarget) return   // a key for the select or ✕ inside
          if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); openNotebook(nb.id) }
        }}
      >
        <div className="nb-item-title">
          <span className="nb-dot" title={nb.health.title} style={{ background: TIER_VARS[nb.health.tier].color }} />
          {nb.title}
        </div>
        <div className="nb-item-file" title={nb.bagPath}>{nb.bag}{nb.missing && ' · file missing'}</div>
        <div className="nb-item-row">
          <span className="nb-item-cells">{count(nb.cells.length, 'cell')}</span>
          {folders.length > 0 && (
            <select
              className="nb-move-select"
              title="Move to folder"
              value={nb.folderId ?? ''}
              onClick={e => e.stopPropagation()}
              onChange={e => moveNotebook(nb.id, e.target.value || null)}
            >
              <option value="">Top level</option>
              {folders.map(f => (
                <option key={f.id} value={f.id}>{f.name}</option>
              ))}
            </select>
          )}
          {!isBagNotebook(nb.id) && (
            <button
              className="nb-item-del"
              title="Delete this notebook"
              aria-label={`Delete ${nb.title}`}
              onClick={e => { e.stopPropagation(); deleteNotebook(nb) }}
            >✕</button>
          )}
        </div>
      </div>
    )
  }

  const railLong = notebooks.length > SHOW_ALL
  const filtering = railLong && railFilter.trim() !== ''
  const listed = filtering
    ? notebooks.filter(n => matchesWords(railFilter, `${n.title} ${n.bagPath ?? n.bag}`))
    : notebooks
  const topLevel = listed.filter(n => !n.folderId)
  const offered = bags.length > SHOW_ALL
    ? bags.filter(b => matchesWords(bagFilter, `${bagLabel(b)} ${b.path}`))
    : bags

  // The link carries the notebook itself, so it opens in another browser
  // that reaches this dashboard. No account and no server copy.
  async function shareLink() {
    if (!active) return
    const url = shareUrl(active, window.location.origin)
    if (await copyText(url)) {
      setShareText(null)
      setCopied(true)
      window.setTimeout(() => setCopied(false), 1500)
    } else {
      setShareText(url)
    }
  }

  // Rail footer status derived from real capabilities.
  const capList = caps ? Object.values(caps) : []
  const readyCount = capList.filter(c => c.available).length

  return (
    <div className="nb">
      {/* ---------------------------------------------------------- Rail */}
      <aside className="nb-rail">
        <div className="nb-brand">
          <div className="nb-brand-mark"><span /></div>
          <div>
            <div className="nb-brand-name">Resurrector</div>
            <div className="nb-brand-sub">notebooks</div>
          </div>
        </div>

        <div className="nb-section-label">
          <span>INVESTIGATIONS</span>
          <div className="nb-add-wrap">
            <button
              ref={addButton}
              className="nb-new-btn"
              title="Add notebook or folder"
              aria-haspopup="menu"
              aria-expanded={addMenuOpen}
              disabled={loadError !== null}
              onClick={() => setAddMenuOpen(o => !o)}
            >+</button>
            {addMenuOpen && (
              <>
                <div className="nb-add-backdrop" onClick={() => setAddMenuOpen(false)} />
                <div className="nb-add-menu" role="menu" ref={firstItem} onKeyDown={onMenuKey}>
                  <button role="menuitem" onClick={() => newNotebook(null)}>
                    <span className="nb-add-glyph">▧</span> New notebook
                  </button>
                  <button role="menuitem" onClick={newFolder}>
                    <span className="nb-add-glyph">▤</span> New folder
                  </button>
                  <button role="menuitem" onClick={() => { setAddMenuOpen(false); setScanOpen(true) }}>
                    <span className="nb-add-glyph">⌕</span> Scan folder…
                  </button>
                </div>
              </>
            )}
          </div>
        </div>

        {scanOpen && (
          <form className="nb-scan-form" onSubmit={runScan}>
            <div className="nb-scan-head">
              <span>Scan a folder for bags</span>
              <button type="button" className="nb-scan-x" title="Close" onClick={() => setScanOpen(false)}>×</button>
            </div>
            <input
              className="nb-scan-input"
              autoFocus
              value={scanPath}
              onChange={e => setScanPath(e.target.value)}
              placeholder="/path/to/bags"
              spellCheck={false}
            />
            <button type="submit" className="nb-scan-go" disabled={scanning || !scanPath.trim()}>
              {scanning ? 'Scanning…' : 'Scan + import all'}
            </button>
            <ScanProgress job={scanJob} stopping={stopping} onStop={stopScan} buttonClass="nb-btn nb-btn-sm" />
            {scanLine && <div className="nb-scan-msg" role="status">{scanLine}</div>}
            <ScanErrors errors={scanErrors} damaged={damaged} className="nb-scan-errors" />
          </form>
        )}

        {railLong && (
          <input
            type="search" className="nb-scan-input nb-rail-filter" value={railFilter} onChange={e => setRailFilter(e.target.value)}
            placeholder="Part of a name or folder" aria-label="Filter notebooks" spellCheck={false}
          />
        )}

        <div className="nb-list" ref={listRef}>
          {!storageOk && (
            <div className="nb-rail-note" role="alert">
              This browser isn’t saving notebooks (site storage is blocked or full).
              They last until you leave or reload; Share gives you a link that holds one.
            </div>
          )}
          {notebooks.length === 0 && folders.length === 0 && !loading && !loadError && (
            <div style={{ padding: '10px 11px', fontSize: 12, color: 'var(--nb-text-faint)' }}>
              {scanning ? 'Your bags appear here as they are read.'
                : <>No indexed bags yet. Use <strong>+ → Scan folder</strong> to import a directory of bags.</>}
            </div>
          )}

          {/* Folder groups first, each collapsible with its own new-notebook + */}
          {folders.map(f => {
            const kids = listed.filter(n => n.folderId === f.id)
            if (filtering && !kids.length) return null
            const isCollapsed = !!f.collapsed && !filtering
            return (
              <div className="nb-folder" key={f.id}>
                <div className="nb-folder-head">
                  {renamingFolderId === f.id ? (
                    // Not inside the toggle: a space typed in a button presses it.
                    <div className="nb-folder-toggle">
                      <span className="nb-folder-chevron">{isCollapsed ? '▸' : '▾'}</span>
                      <input
                        className="nb-folder-rename"
                        autoFocus
                        aria-label="Folder name"
                        defaultValue={f.name}
                        onFocus={e => e.currentTarget.select()}
                        onKeyDown={e => {
                          if (e.key === 'Enter') commitFolderName(f.id, e.currentTarget.value)
                          else if (e.key === 'Escape') setRenamingFolderId(null)
                        }}
                        onBlur={e => commitFolderName(f.id, e.target.value)}
                      />
                    </div>
                  ) : (
                    <button
                      className="nb-folder-toggle"
                      onClick={() => toggleFolder(f.id)}
                      onKeyDown={e => { if (e.key === 'F2') setRenamingFolderId(f.id) }}
                      aria-expanded={!isCollapsed}
                      title={isCollapsed ? 'Expand' : 'Collapse'}
                    >
                      <span className="nb-folder-chevron">{isCollapsed ? '▸' : '▾'}</span>
                      <span
                        className="nb-folder-name"
                        onDoubleClick={e => { e.stopPropagation(); setRenamingFolderId(f.id) }}
                        title="Double-click to rename"
                      >{f.name}</span>
                      <span className="nb-folder-count">{kids.length}</span>
                    </button>
                  )}
                  <span className="nb-folder-actions">
                    <button className="nb-folder-btn" title="New notebook in folder" onClick={() => newNotebook(f.id)}>+</button>
                    <button className="nb-folder-btn" title="Rename folder" aria-label={`Rename folder ${f.name}`} onClick={() => setRenamingFolderId(f.id)}>✎</button>
                    <button className="nb-folder-btn" title="Delete folder (keeps notebooks)" onClick={() => deleteFolder(f.id)}>×</button>
                  </span>
                </div>
                {!isCollapsed && (
                  <div className="nb-folder-kids">
                    {kids.length === 0
                      ? <div className="nb-folder-empty">Empty — use + to add a notebook</div>
                      : kids.map(renderItem)}
                  </div>
                )}
              </div>
            )
          })}

          {/* Ungrouped notebooks below the folders */}
          {topLevel.map(renderItem)}
          {filtering && !listed.length && (
            <div className="nb-folder-empty" role="status">No notebook matches “{railFilter.trim()}”</div>
          )}
        </div>

        {/* Classic workflows without a notebook-cell equivalent yet. */}
        <nav className="nb-railnav">
          <div className="nb-railnav-label">MORE TOOLS</div>
          {RAIL_LINKS.map(l => (
            <Link key={l.to} to={l.to} className="nb-railnav-item" title={l.title ?? `Open ${l.label}`}>
              <span className="nb-railnav-glyph">{l.glyph}</span>{l.label}
            </Link>
          ))}
        </nav>

        <div className="nb-status">
          <div className="nb-status-row">
            <span className="nb-status-label">System status</span>
            <span className="nb-status-doctor">capabilities</span>
          </div>
          {capList.length === 0 ? (
            <div className="nb-status-meta">{capsProblem ? `Couldn’t check: ${capsProblem}` : 'checking…'}</div>
          ) : (
            <>
              <div className="nb-status-bar">
                {capList.map(c => (
                  <span
                    key={c.name}
                    className="nb-status-seg"
                    title={`${c.name}: ${c.available ? 'ready' : 'not installed'} — ${c.description}`}
                    style={{ background: c.available ? 'var(--nb-health-good)' : '#d8cfba' }}
                  />
                ))}
              </div>
              <div className="nb-status-meta">
                {readyCount} of {capList.length} ready
                {readyCount < capList.length && ` · ${capList.length - readyCount} optional not installed`}
              </div>
            </>
          )}
        </div>
      </aside>

      {/* -------------------------------------------------------- Column */}
      <main className="nb-col">
        <header className="nb-header">
          <div>
            {active && renaming ? (
              <input
                className="nb-title nb-title-input" autoFocus aria-label="Notebook name" defaultValue={active.title} maxLength={200}
                onFocus={e => e.currentTarget.select()}
                onKeyDown={e => {
                  if (e.key === 'Enter') rename(active, e.currentTarget.value)
                  else if (e.key === 'Escape') setRenaming(false)
                }}
                onBlur={e => rename(active, e.target.value)}
              />
            ) : active ? (
              <button className="nb-title nb-title-btn" title="Rename this notebook" onClick={() => setRenaming(true)}>
                {active.title}
              </button>
            ) : (
              <div className="nb-title">{loading ? 'Loading…' : notebookId && !loadError ? 'Notebook not found' : 'No notebook'}</div>
            )}
            {active && !active.bagId && (
              <div className="nb-header-meta">
                <span className="nb-bag-chip nb-bag-chip-empty">no bag attached</span>
                <span className="nb-duration">pick one below to begin</span>
              </div>
            )}
            {active && active.bagId && (
              <div className="nb-header-meta">
                <span className="nb-bag-chip" title={active.bagPath}>{active.bag}</span>
                <span
                  className="nb-health-pill"
                  title={active.health.title}
                  style={{ color: TIER_VARS[active.health.tier].color, background: TIER_VARS[active.health.tier].bg }}
                >
                  <span className="nb-dot" style={{ background: TIER_VARS[active.health.tier].color }} />
                  {active.health.label}
                </span>
                <span className="nb-duration">
                  {active.durationLabel} · {count(active.topicCount, 'topic')} · {count(active.messageCount, 'msg')}
                </span>
              </div>
            )}
          </div>
          <div className="nb-header-actions">
            <button
              className="nb-btn"
              disabled={!active}
              title="Copy a link that holds this notebook. It opens in any browser that can reach this dashboard."
              onClick={shareLink}
            >{copied ? 'Copied ✓' : 'Share'}</button>
            <button
              className="nb-btn nb-btn-accent"
              disabled={!active?.bagId || !active.messageCount}
              title={!active?.bagId ? 'Attach a bag first'
                : active.messageCount ? 'Export this bag to Parquet / HDF5 / CSV / LeRobot / RLDS…'
                : 'This bag has no messages to export'}
              onClick={() => setExportOpen(true)}
            >Export</button>
          </div>
        </header>

        {shareText && (
          <div className="nb-share-row" role="alert">
            <label htmlFor="nb-share-link">
              The browser didn’t allow copying. Press {isMac() ? '⌘C' : 'Ctrl+C'} to copy this link:
            </label>
            <input
              id="nb-share-link" readOnly autoFocus value={shareText}
              onFocus={e => e.currentTarget.select()}
              onKeyDown={e => { if (e.key === 'Escape') setShareText(null) }}
            />
            <button className="nb-btn" onClick={() => setShareText(null)}>Close</button>
          </div>
        )}

        <div className="nb-feed" ref={feedRef}>
          <div className="nb-feed-inner">
            {linkProblem && <div className="nb-rail-note" role="alert">{linkProblem}</div>}
            {activeBag?.missing && (
              <div className="nb-rail-note" role="alert">
                There’s no file at {activeBag.path} any more, so its cells can’t load. Put it back, or if you moved
                it, <button className="nb-decoder-link" onClick={() => setScanOpen(true)}>scan the folder it’s in now</button>:
                it keeps this notebook, its tags and its notes. To drop all of
                them, <button className="nb-decoder-link" onClick={() => removeBag(activeBag)}>remove it from the library</button>.
              </div>
            )}
            {activeBag?.changed && (
              <ChangedBag key={`changed-${activeBag.id}`} bag={activeBag} onScanned={refreshBags} className="nb-rail-note" buttonClass="nb-decoder-link" />
            )}
            {activeBagId != null && activeBag && !activeBag.missing && (
              <DecoderNotice
                key={activeBagId}
                topics={undecodable[activeBagId] ?? []}
                bagPath={activeBag.path}
                success={decodedNote[activeBagId] ?? null}
                onDismissSuccess={() => setDecodedNote(prev => {
                  const next = { ...prev }
                  delete next[activeBagId]
                  return next
                })}
                onLoaded={(path, types) => onDefinitionsLoaded(activeBagId, path, types)}
              />
            )}
            {active && !active.bagId ? (
              // Blank investigation — bind it to an indexed bag before analysis.
              <div className="nb-bagpick">
                <div className="nb-bagpick-title">Point this notebook at a bag</div>
                {active.bagPath && (
                  <div className="nb-bagpick-sub">
                    It was made with <strong>{active.bagPath}</strong>, which isn’t in this library.
                    {active.cells.length > 0 && ` Its ${count(active.cells.length, 'cell')} run again on the bag you pick.`}
                  </div>
                )}
                <div className="nb-bagpick-sub">
                  Pick one already in your library, or import a new bag. Either way its
                  topics, health, and duration load in.
                </div>

                {/* Two equal-weight paths: upload a new bag, or pick indexed. */}
                <input
                  ref={fileInputRef}
                  type="file"
                  accept=".mcap,.bag,.db3"
                  style={{ display: 'none' }}
                  onChange={onUploadFile}
                />
                <button
                  className="nb-bagpick-import-card"
                  disabled={uploadBusy}
                  onClick={() => fileInputRef.current?.click()}
                >
                  <span className="nb-bagpick-import-icon">↥</span>
                  <span className="nb-bagpick-import-text">
                    <span className="nb-bagpick-import-head">
                      {uploadBusy ? 'Uploading + indexing…' : 'Upload a new bag'}
                    </span>
                    <span className="nb-bagpick-import-desc">
                      Pick a .mcap / .bag / .db3 from any folder — it gets indexed and attached
                    </span>
                  </span>
                </button>
                {uploadErr && <div className="nb-bagpick-uploaderr" role="alert">{uploadErr}</div>}

                <div className="nb-bagpick-or">
                  <span>{bags.length > 0 ? `or pick from your library (${bags.length})` : 'your library is empty'}</span>
                </div>

                {bags.length === 0 ? (
                  <div className="nb-bagpick-empty">
                    No bags indexed yet — <strong>Upload a new bag</strong> above, or use the rail's <strong>+ → Scan folder</strong> to import a whole directory.
                  </div>
                ) : (
                  <>
                  {bags.length > SHOW_ALL && (
                    <input
                      type="search" className="nb-scan-input" style={{ width: '100%', marginBottom: 8 }}
                      value={bagFilter} onChange={e => setBagFilter(e.target.value)}
                      placeholder="Part of a name or folder" aria-label="Filter bags" spellCheck={false}
                    />
                  )}
                  <div className="nb-bagpick-list">
                    {!offered.length && <div className="nb-bagpick-empty" role="status">No bag matches “{bagFilter.trim()}”</div>}
                    {offered.map(b => {
                      const health = bagHealth(b)
                      return (
                        <button
                          key={b.id} className="nb-bagpick-item" title={b.path} disabled={b.missing}
                          onClick={() => attachBag(active, b)}
                        >
                          <span className="nb-dot" title={health.title} style={{ background: TIER_VARS[health.tier].color }} />
                          <span className="nb-bagpick-name">{bagLabel(b)}</span>
                          <span className="nb-bagpick-meta">
                            {b.missing ? 'file missing' : `${count(b.topics.length, 'topic')} · ${count(b.message_count, 'msg')}`}
                          </span>
                        </button>
                      )
                    })}
                  </div>
                  </>
                )}
              </div>
            ) : loadError ? (
              <div className="nb-empty" role="alert">
                <div className="nb-empty-title">Couldn’t read the library</div>
                <div className="nb-empty-sub" style={{ marginBottom: 14 }}>{loadError}</div>
                <button className="nb-btn nb-btn-accent" onClick={() => setLoads(n => n + 1)}>Try again</button>
              </div>
            ) : !active && notebookId && !loading ? (
              <div className="nb-empty">
                <div className="nb-empty-title">This browser has no notebook “{notebookId}”</div>
                <div className="nb-empty-sub">
                  Notebooks are kept in the browser they were made in. To open one here, use Share
                  there and paste the link. Or pick a notebook on the left.
                </div>
              </div>
            ) : !active && scanning ? (
              <div className="nb-empty">
                <div className="nb-empty-title">Reading your bags</div>
                <div className="nb-empty-sub">The first one opens here once it’s read.</div>
              </div>
            ) : !active && !loading ? (
              <div className="nb-empty">
                <div className="nb-empty-title">Your library has no bags yet</div>
                <div className="nb-empty-sub" style={{ marginBottom: 14 }}>
                  Scan a folder of recordings (they stay where they are), or start with one of these.
                </div>
                <button className="nb-btn nb-btn-accent" onClick={() => setScanOpen(true)}>Scan a folder</button>{' '}
                <AddBag onAdded={refreshBags} />
              </div>
            ) : active?.bagId && !active.cells.length && !active.messageCount ? (
              <div className="nb-empty">
                <div className="nb-empty-title">This bag is empty</div>
                <div className="nb-empty-sub">It has no messages, so there is nothing to plot or export.</div>
              </div>
            ) : !active ? (
              <div className="nb-empty">Loading your bags…</div>
            ) : active.cells.length === 0 ? (
              <div className="nb-empty">
                <div className="nb-empty-title">Start your analysis</div>
                <div className="nb-empty-sub">
                  Type a command below, or pick a suggestion, to add your first cell.
                </div>
              </div>
            ) : (
              <BagFile.Provider value={bagState(activeBag)}>
              <CellFeed
                key={active.id}
                cells={active.cells}
                bagId={active.bagId}
                allBags={bags}
                plottableTopics={plottableTopics(active)}
                syncableTopics={syncableTopics(active)}
                imageTopics={imageTopics(active)}
                pointcloudTopics={pointcloudTopics(active)}
                messageCountFor={t => topicMessageCount(active, t)}
                sceneAtSec={active.durationSec / 2}
                runtime={runtime}
                cursorFor={cursorFor}
                onDelete={removeCell}
                onRuntime={setCellRuntime}
                onPatchCell={patchCell}
                onCursor={moveCursor}
                onToggleLink={toggleLink}
                onOpenFrame={openFrame}
                onPlot={(topic, window) => appendCell({ id: nextCellId(), type: 'plot', topic, window })}
                onOtherFile={checkBags}
              />
              </BagFile.Provider>
            )}
          </div>
        </div>

        <div className="nb-cmdbar">
          <div className="nb-cmdbar-inner">
            {paletteShown && <CommandPalette entries={matches} active={row} onRun={runEntry} />}
            <div className="nb-cmd-input-row">
              <span className="nb-cmd-caret">&gt;</span>
              <input
                ref={inputRef}
                className="nb-cmd-input"
                value={query}
                role="combobox"
                aria-label="Command"
                aria-expanded={paletteShown}
                aria-controls="nb-palette"
                aria-autocomplete="list"
                aria-activedescendant={paletteShown && matches.length ? paletteRowId(row) : undefined}
                onChange={e => { setQuery(e.target.value); setPaletteOpen(!!e.target.value.trim()); setPaletteRow(0) }}
                onFocus={() => { if (query.trim()) setPaletteOpen(true) }}
                onBlur={() => setPaletteOpen(false)}
                onKeyDown={onInputKeyDown}
                disabled={!active?.bagId}
                placeholder={active && !active.bagId
                  ? 'attach a bag above to start querying'
                  : 'type a query — bf["/topic"].plot(), .sync([...]), .health(), search("…")'}
                spellCheck={false}
              />
              <span className="nb-cmd-keyhint" title="⌘K (Ctrl+K) lists the commands, ↑ ↓ choose, ⏎ runs">
                {query.trim() ? '⏎ run' : '⌘K'}
              </span>
            </div>
            <div className="nb-chips">
              {SUGGESTIONS.map(s => {
                const why = active?.bagId ? nothingFor(s.type, active) : 'Attach a bag first'
                return (
                  <button
                    key={s.label}
                    className="nb-chip"
                    disabled={why !== null}
                    title={why ?? `Add a ${s.type} cell`}
                    onClick={() => addCell(s.type)}
                  >
                    <span className="nb-chip-plus">+</span> {s.label}
                  </button>
                )
              })}
            </div>
          </div>
        </div>
      </main>

      {exportOpen && active?.bagId != null && (
        <ExportDialog
          bagId={active.bagId}
          availableTopics={active.bagTopics
            .map(t => t.name)
            .filter(t => !(active.undecodableTopics ?? []).includes(t))}
          undecodableTopics={active.undecodableTopics ?? []}
          imageTopics={imageTopics(active)}
          onClose={() => setExportOpen(false)}
        />
      )}
    </div>
  )
}
