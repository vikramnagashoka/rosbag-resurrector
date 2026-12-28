// Notebook UI overhaul — core types (v0.8).
//
// The notebook model is the design DNA: every analysis capability is one
// more cell type, so the surface scales by adding cell renderers, not pages.

import type { Bag } from '../api'
import { roundSec } from '../lib/format'
import { IMAGE_TYPES } from '../lib/imageTypes'
import { readTolerance, type Tolerance } from '../lib/syncSettings'

export type CellType = 'plot' | 'stats' | 'sync' | 'health' | 'image' | 'search' | 'scene' | 'transform' | 'compare' | 'query'

export interface Cell {
  id: string
  type: CellType
  topic?: string
  topics?: string[]
  frame?: number
  // search cell; unset = the slider's own start
  query?: string
  minSimilarity?: number
  // transform cell: derived-series op on one topic column
  op?: string
  column?: string
  expression?: string
  // ... and the op's numbers (factor, window, alpha, periods)
  params?: Record<string, number>
  // compare cell: overlay one topic across these bags. Paths, since ids are
  // given out again when an index is rebuilt.
  bagPaths?: string[]
  // sync cell; unset = the defaults of bf.sync
  method?: string
  toleranceMs?: Tolerance
  toleranceTyped?: string    // in its field, and not what the rows were matched with
  anchor?: string
  // plot cell: the lines shown, by field name (unset = signals only), and
  // the brushed time window, in seconds from the bag's start
  shown?: string[]
  window?: [number, number]
  // any cell: folded away; on its own time instead of the shared cursor's
  collapsed?: boolean
  ownTime?: boolean
}

// none: there is no score to show, which is not the same as a bad one.
export type HealthTier = 'good' | 'warn' | 'bad' | 'none'

// A bag's health as the rail, the header, the bag pickers and the Library
// show it: a color, a short label and a sentence for the tooltip.
export interface BagHealth { tier: HealthTier; label: string; title: string }

// A rail folder for organizing notebooks. Kept in this browser, with the
// notebooks (store.ts).
export interface Folder {
  id: string
  name: string
  collapsed?: boolean
}

export interface Notebook {
  id: string
  title: string
  folderId?: string | null  // null / undefined = top level (ungrouped)
  bag: string          // the bag's label, shown in the rail + header chip
  bagPath?: string     // full path: what a saved notebook finds its bag by
  fingerprint?: string // the bag's: what finds it once it was moved
  bagId?: number       // backend bag id
  missing?: boolean    // the bag's file was moved or deleted
  health: BagHealth
  durationLabel: string // e.g. "42.8s"
  durationSec: number
  topicCount: number
  messageCount: number
  bagTopics: { name: string; messageType: string; messageCount: number }[]
  // Topics whose message type has no decoder (GET /api/bags/{id}/decoders):
  // their fields can't be read, so no cell is offered them.
  undecodableTopics?: string[]
  cells: Cell[]
}

const POINTCLOUD_TYPES = new Set(['sensor_msgs/msg/PointCloud2'])

// Image topics aren't line-plottable, and undecodable ones have no fields;
// everything else is offered in the plot/stats topic dropdown (numeric
// extraction happens after fetch).
export function plottableTopics(nb: Pick<Notebook, 'bagTopics' | 'undecodableTopics'>): string[] {
  const blocked = new Set(nb.undecodableTopics ?? [])
  return nb.bagTopics
    .filter(t => !IMAGE_TYPES.has(t.messageType) && !blocked.has(t.name))
    .map(t => t.name)
}
export function imageTopics(nb: Pick<Notebook, 'bagTopics'>): string[] {
  return nb.bagTopics.filter(t => IMAGE_TYPES.has(t.messageType)).map(t => t.name)
}
export function pointcloudTopics(nb: Pick<Notebook, 'bagTopics'>): string[] {
  return nb.bagTopics.filter(t => POINTCLOUD_TYPES.has(t.messageType)).map(t => t.name)
}
// Sync takes a camera too, for a row per frame. Those come last.
export function syncableTopics(nb: Pick<Notebook, 'bagTopics' | 'undecodableTopics'>): string[] {
  return [...plottableTopics(nb), ...imageTopics(nb).filter(t => !nb.undecodableTopics?.includes(t))]
}
// Why this bag has nothing for a cell of this type, or null.
export function nothingFor(type: CellType, nb: Pick<Notebook, 'bagTopics' | 'undecodableTopics'>): string | null {
  if (type === 'health') return null
  if (!nb.bagTopics.length) return 'This bag has no topics'
  if (type === 'image' || type === 'search') return imageTopics(nb).length ? null : 'This bag has no camera topics'
  if (type === 'scene') return pointcloudTopics(nb).length ? null : 'This bag has no point clouds'
  const readable = (type === 'sync' ? syncableTopics(nb) : plottableTopics(nb)).length
  if (!readable) return 'This bag has no topics with fields to read'
  return type === 'sync' && readable < 2 ? 'Synchronize needs two topics, and this bag has one to read' : null
}
// The topics a new cell of this type starts on: those with messages first, or
// it would open on "no messages in this bag" beside a topic that has some.
export function startingTopics(nb: Pick<Notebook, 'bagTopics' | 'undecodableTopics'>, type: CellType): string[] {
  const names = type === 'image' ? imageTopics(nb) : type === 'scene' ? pointcloudTopics(nb)
    : type === 'sync' ? syncableTopics(nb) : plottableTopics(nb)
  const silent = (name: string) => Number(topicMessageCount(nb, name) === 0)
  return [...names].sort((a, b) => silent(a) - silent(b))
}
export function topicMessageCount(nb: Pick<Notebook, 'bagTopics'>, topic: string): number | undefined {
  return nb.bagTopics.find(t => t.name === topic)?.messageCount
}

export function tierForScore(score: number): HealthTier {
  if (score >= 90) return 'good'
  if (score >= 80) return 'warn'
  return 'bad'
}

export const NO_BAG_HEALTH: BagHealth = { tier: 'none', label: '—', title: 'No bag attached' }

// The score of a bag that is part of a recording says nothing of the rest.
export const incompleteTitle = (missingPart: string, score: number | null) =>
  missingPart + (score == null ? '' : ` This file alone: health score ${score} of 100.`)

export function bagHealth(
  { health_score: score, damage, message_count, missing, changed, missing_part }:
    Pick<Bag, 'health_score' | 'damage' | 'message_count' | 'missing' | 'changed' | 'missing_part'>,
): BagHealth {
  // The server stores 0 for a bag without messages, and -1 for a lost file.
  if (missing || (score != null && score < 0)) return { tier: 'none', label: 'NO FILE', title: 'The file isn’t where it was indexed any more' }
  if (changed) return { tier: 'none', label: 'CHANGED', title: 'The file changed since its last scan. Scan its folder again to score it.' }
  if (damage) return { tier: 'bad', label: 'DAMAGED', title: `Not scored: ${damage}` }
  if (missing_part) return { tier: 'bad', label: 'INCOMPLETE', title: incompleteTitle(missing_part, score) }
  if (message_count === 0) return { tier: 'none', label: 'EMPTY', title: 'Empty: this bag has no messages to score' }
  if (score == null) return { tier: 'none', label: 'NOT SCORED', title: 'Not scored yet: a Health report shows its score' }
  return { tier: tierForScore(score), label: String(score), title: `Health score ${score} of 100` }
}

// The ops with a number to set, and what it starts at.
export interface OpParam { name: string; label: string; initial: number; step: number; min?: number; max?: number }
export const OP_PARAM: Record<string, OpParam | undefined> = {
  scale: { name: 'factor', label: 'Factor', initial: 1, step: 0.1 },
  moving_average: { name: 'window', label: 'Window', initial: 5, step: 1, min: 1 },
  low_pass: { name: 'alpha', label: 'Alpha', initial: 0.1, step: 0.05, min: 0.01, max: 1 },
  shift: { name: 'periods', label: 'Periods', initial: 1, step: 1 },
}

// Where the search cell's similarity slider stands at first, and ends.
export const LEAST_SIMILAR = 0.15
export const MOST_SIMILAR = 0.5

// What's typed for an op's number, or null: an empty field isn't a 0.
export function typedNumber(typed: string): number | null {
  const n = Number(typed)
  return typed.trim() && Number.isFinite(n) ? n : null
}
export const enterNumber = (param: OpParam) => `Enter a number for ${param.label}.`

// The mono command string shown in each cell header. Mirrors the
// pandas-like API the cell represents; the command bar reads it back
// (parseCommand in commands.ts).
export function cellCommand(cell: Cell): string {
  switch (cell.type) {
    case 'health': return 'bf.health().report()'
    case 'plot': return cell.window
      // A brushed plot shows its window.
      ? `bf["${cell.topic ?? '…'}"].select(${roundSec(cell.window[0])}, ${roundSec(cell.window[1])})`
      : `bf["${cell.topic ?? '…'}"].plot()`
    case 'stats': return `bf["${cell.topic ?? '…'}"].stats()`
    case 'sync': {
      const tolerance = cell.toleranceTyped === undefined ? cell.toleranceMs : readTolerance(cell.toleranceTyped)
      const options = [
        cell.method ? `, method="${cell.method}"` : '',
        tolerance === undefined ? '' : `, tolerance_ms=${tolerance === null ? '…' : JSON.stringify(tolerance)}`,
        cell.anchor ? `, anchor=${JSON.stringify(cell.anchor)}` : '',
      ].join('')
      return `bf.sync([${(cell.topics ?? []).map(t => `"${t}"`).join(', ')}]${options}).head()`
    }
    case 'image': return `bf["${cell.topic ?? '…'}"].frame(${cell.frame ?? 0})`
    case 'search':
      return `search(${JSON.stringify(cell.query ?? '')}${cell.minSimilarity == null ? '' : `, min_similarity=${cell.minSimilarity}`})`
    case 'scene': return `bf["${cell.topic ?? '…'}"].scene()`
    case 'transform': {
      const t = cell.topic ?? '…'
      if (cell.expression) return `bf["${t}"].transform(${JSON.stringify(cell.expression)})`
      const op = cell.op ?? 'derivative'
      const param = OP_PARAM[op]
      const args = [
        ...(cell.column ? [`"${cell.column}"`] : []),
        ...(cell.column && param ? [`${param.name}=${cell.params?.[param.name] ?? param.initial}`] : []),
      ]
      return `bf["${t}"].${op}(${args.join(', ')})`
    }
    case 'compare': {
      const n = cell.bagPaths?.length ?? 0
      return `compare(bf["${cell.topic ?? '…'}"], ${n} bag${n === 1 ? '' : 's'})`
    }
    case 'query': {
      const e = (cell.expression ?? '').trim().replace(/\s+/g, ' ')
      return `bf["${cell.topic ?? '…'}"].query(${e || '…'})`
    }
  }
}

let _cellSeq = 0
export function nextCellId(): string {
  return `cell-${Date.now()}-${_cellSeq++}`
}

let _folderSeq = 0
export function nextFolderId(): string {
  return `folder-${Date.now()}-${_folderSeq++}`
}
