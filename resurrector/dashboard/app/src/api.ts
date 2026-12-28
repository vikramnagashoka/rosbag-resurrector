// Typed client for the dashboard REST API.
//
// Centralizes:
//  - URL construction
//  - JSON parsing
//  - error handling — 4xx/5xx throw `ApiError` instead of being silently
//    swallowed as arbitrary data
//
// Every page in the dashboard imports from this module. When we add a
// new endpoint, it goes here first; pages only deal with typed helpers.

import type { ScanResult } from './lib/scanSummary'
import type { Tolerance } from './lib/syncSettings'

export class ApiError extends Error {
  readonly status: number
  readonly detail: unknown
  constructor(status: number, detail: unknown, fallback: string) {
    super(extractErrorMessage(detail, fallback))
    this.name = 'ApiError'
    this.status = status
    this.detail = detail
  }
}

// A 409 about files an export would replace: the same request with
// `overwrite` goes ahead.
export function isOutputInUse(e: unknown): boolean {
  return e instanceof ApiError && (e.detail as any)?.detail?.kind === 'output_in_use'
}

// A 400 about an action topic with data that an action has no place for: why, and
// the same request with `allow_any_action` goes ahead. Null for anything else.
export function whyNotAnAction(e: unknown): string | null {
  const detail = e instanceof ApiError ? (e.detail as any)?.detail : null
  return detail?.kind === 'not_an_action' ? detail.why : null
}

// Pulls a human-readable message out of whatever the server returned.
// FastAPI default: {detail: "string"}. Our structured 4xx/5xx: {detail: {kind, message, ...}}.
// A value FastAPI refuses: {detail: [{loc, msg}, ...]}.
// Bridge subprocess: {error: "string"}. Plain strings just return themselves.
// Anything else falls back to JSON.stringify so users never see "[object Object]".
function extractErrorMessage(detail: unknown, fallback: string): string {
  if (typeof detail === 'string') return detail
  if (detail && typeof detail === 'object') {
    const d: any = detail
    if (typeof d.detail === 'string') return d.detail
    if (Array.isArray(d.detail) && d.detail.length && d.detail.every((e: any) => typeof e?.msg === 'string')) {
      // loc is ["query", "limit"]: where it was, then its name.
      return d.detail.map((e: any) => `${(e.loc ?? []).slice(1).join('.') || 'request'}: ${e.msg}`).join('. ')
    }
    if (d.detail && typeof d.detail === 'object' && typeof d.detail.message === 'string') {
      return d.detail.message
    }
    if (typeof d.error === 'string') return d.error
    if (typeof d.message === 'string') return d.message
    try { return JSON.stringify(detail) } catch { /* fall through */ }
  }
  return fallback
}

// Every request goes through here: the browser's own words for a server that
// doesn't answer ("Failed to fetch") don't say what to do about it.
export const NOT_RUNNING = "The dashboard isn't running. Start it again with resurrector dashboard, then try again."

// The index this page's bag numbers are from: the first one that answered. An
// index that is deleted and built again hands the numbers out anew, so the
// server refuses a request that names another (dashboard/same_index.py).
let indexId: string | null = null
let rebuilt = false
const onRebuilt = new Set<() => void>()

export const indexRebuilt = {
  subscribe: (listener: () => void) => { onRebuilt.add(listener); return () => { onRebuilt.delete(listener) } },
  get: () => rebuilt,
}

export async function send(url: string, init: RequestInit = {}): Promise<Response> {
  try {
    const res = await fetch(url, indexId ? { ...init, headers: { ...init.headers, 'X-Index-Id': indexId } } : init)
    const from = res.headers?.get('X-Index-Id')
    indexId ??= from
    if (from && from !== indexId && !rebuilt) {
      rebuilt = true
      onRebuilt.forEach(listener => listener())
    }
    return res
  } catch (e) {
    if ((e as Error)?.name === 'AbortError') throw e
    throw new ApiError(0, NOT_RUNNING, NOT_RUNNING)
  }
}

// By its exact name: a bag can have both imu and /imu.
const topicAddress = (bagId: number, topic: string) =>
  `/api/bags/${bagId}/topics/${topic.split('/').map(encodeURIComponent).join('/')}`

// An address the browser opens itself, which can't send the header.
function addressOf(path: string, query: Record<string, string | number | undefined>): string {
  const given = Object.entries({ ...query, index: indexId ?? undefined }).filter(([, v]) => v !== undefined)
  return given.length ? `${path}?${given.map(([k, v]) => `${k}=${encodeURIComponent(v!)}`).join('&')}` : path
}

async function request<T>(
  method: string,
  path: string,
  opts?: {
    body?: unknown
    query?: Record<string, string | string[] | number | boolean | undefined | null>
    expectBlob?: boolean
    signal?: AbortSignal
  },
): Promise<T> {
  const q = opts?.query
    ? '?' +
      Object.entries(opts.query)
        .filter(([, v]) => v !== undefined && v !== null)
        // Keep an empty selection explicit. Omitting it would export every topic.
        .flatMap(([k, v]) => (Array.isArray(v) && v.length ? v : [v])
          .map(item => `${encodeURIComponent(k)}=${encodeURIComponent(String(item))}`))
        .join('&')
    : ''
  const init: RequestInit = { method, headers: {}, signal: opts?.signal }
  if (opts?.body !== undefined) {
    ;(init.headers as Record<string, string>)['Content-Type'] = 'application/json'
    init.body = JSON.stringify(opts.body)
  }
  const res = await send(path + q, init)
  if (!res.ok) {
    let detail: unknown = res.statusText
    try {
      detail = await res.json()
    } catch {
      // not JSON; keep statusText
    }
    throw new ApiError(res.status, detail, `${method} ${path} failed (${res.status})`)
  }
  if (opts?.expectBlob) {
    return (await res.blob()) as unknown as T
  }
  return (await res.json()) as T
}

// ---------- Types ----------

export interface Bag {
  id: number
  path: string
  // The file's name, with its folder when another bag in the index has the
  // same name. Absent from backends older than the field: use bagLabel().
  label?: string
  missing?: boolean   // the file was moved or deleted
  changed?: boolean   // the file isn't the one that was scanned
  missing_part?: string | null   // which other files of a split recording aren't there
  file?: string       // its version: another one once it is written again
  fingerprint?: string   // of its content: the same wherever the file is
  duration_sec: number
  size_bytes: number
  message_count: number
  start_time_ns?: number
  end_time_ns?: number
  health_score: number | null
  damage?: string | null   // what of it can't be read, of a bag that has no score because of it
  topics: { name: string; message_type: string; message_count: number }[]
  tags: { key: string; value: string }[]
}

// A bag as the page last had it. Another one: what was read is out of date.
export function bagState(bag: Bag | null | undefined): string {
  return bag ? [bag.path, bag.file, bag.fingerprint, bag.missing, bag.changed].join(' ') : ''
}

// By bag, for the addresses of its pictures: the browser shows the one it has
// for an address, also when the file behind it is another by now.
const states = new Map<number, string>()
function noted<T extends Bag | Bag[]>(got: T): T {
  for (const bag of Array.isArray(got) ? got : [got]) {
    states.set(bag.id, bag.file + (bag.changed ? '-changed' : ''))
  }
  return got
}

export function bagLabel(bag: Pick<Bag, 'path' | 'label'>): string {
  return bag.label ?? (bag.path.split(/[/\\]/).pop() || bag.path)
}

// What stands after a bag's name in a list when its file isn't the one the list is about.
export function fileNote(bag: Pick<Bag, 'missing' | 'changed'>): string {
  return bag.missing ? ' (file missing)' : bag.changed ? ' (changed since its scan)' : ''
}

// GET /api/bags/{id}/decoders: topics whose message type has no decoder.
// Every endpoint that reads their fields answers 422 `undecodable_topics`
// until a folder of .msg definitions is loaded (POST /api/decoders).
export interface UndecodableTopicInfo {
  topic: string
  message_type: string
  reason: string
  loadable: boolean   // whether definitions could help
  damaged: boolean    // its definition was in a part of the bag that is damaged
}

export interface BagDecoders {
  undecodable: UndecodableTopicInfo[]
  loaded_paths: string[]
}

export interface LoadDecodersResponse {
  path: string
  message_types: string[]
  loaded_paths: string[]
}

export interface TopicRow {
  [column: string]: unknown
}

export interface TopicDataResponse {
  topic: string
  total: number
  columns: string[]
  data: TopicRow[]
  downsampled: boolean
  max_points?: number
  offset?: number
  limit?: number
  t_sec?: number[]     // of a page of rows: each one's time, seconds from the bag's start
  exact?: Record<string, (string | null)[]>    // integers too long for a JS number, as text
  notes?: string[]     // what to know about the rows, such as messages that failed to decode
}

// One line to draw: seconds from the bag's start, and the recorded values.
// null is a gap (no value in that message, or NaN).
export interface SeriesLine {
  t: number[]
  v: (number | null)[]
}

// GET /topics/{name}?layout=series
export interface TopicSeriesResponse {
  topic: string
  total: number               // messages in the window asked for
  downsampled: boolean        // false: every message is there, as recorded
  max_points: number
  first_sec: number | null    // when the topic runs, in the whole bag
  last_sec: number | null
  reach_sec: number           // how far from a message its value still holds; past it, the topic was silent
  left_out: Record<string, string>  // message fields with no column, and what they hold
  text: string[]              // the fields that hold text; frame names aside
  damaged: { start_sec: number; end_sec: number }[]  // parts that can't be read; not in total or series
  file: string                // which version of the bag file this is from
  series: Record<string, SeriesLine>
  notes?: string[]            // messages that failed to decode
}

// GET /api/bags/{id}/value: the message recorded nearest to a time, or nulls
// where the topic was silent.
export interface RecordedValue {
  topic: string
  t_sec: number | null   // the message's own time
  values: Record<string, number | null>
  file: string           // as in TopicSeriesResponse; another one: the bag was replaced since
}

export interface FieldStats {
  name: string
  count: number      // finite values, the ones the statistics cover
  missing: number    // messages with no value for the field, or NaN
  infinite: number
  min: number | null
  mean: number | null
  max: number | null
  std: number | null
  exact?: { min?: string; max?: string }   // integers too long for a JS number
}

export interface TopicStatsResponse {
  topic: string
  messages: number
  first_sec: number | null
  last_sec: number | null
  left_out: Record<string, string>
  fields: FieldStats[]
  notes?: string[]
}

export interface SyncedDataResponse extends TopicDataResponse {
  first_row?: number                           // the place of the first row here, from 0
  t_sec?: number[]                             // each row's time, seconds from the bag's start
  exact?: Record<string, (string | null)[]>    // integers too long for a JS number, as text
  notes?: string[]                             // where a topic's first or last value fills other rows
  anchor?: string | null                       // what the sync used, also when it was left out; null without rows
  tolerance_ms?: Tolerance
  left_out?: Record<string, Record<string, string>>   // each topic's fields with no column, and what they hold
}

export interface HealthReport {
  score: number
  issues: Array<{
    check: string
    severity: string
    message: string
    topic?: string
    start_sec?: number | null   // seconds from the bag's start
    end_sec?: number | null
    start_time?: number         // the same moment as a recorded time, epoch seconds
    end_time?: number
    details?: unknown
  }>
  recommendations: string[]
  // empty: the topic recorded no messages, so its score means nothing.
  topic_scores: Record<string, { score: number; issue_count: number; empty?: boolean }>
  // Added v0.8: per-check breakdown + aggregate counts (optional so older
  // backends / cached responses without them still type-check).
  checks?: Array<{ check: string; score: number; passed: boolean; issue_count: number }>
  summary?: { errors: number; warnings: number; topics_checked: number }
}

export interface Annotation {
  id: number
  bag_id: number
  topic?: string | null
  timestamp_ns: number
  t_sec: number        // seconds from the bag's start; timestamp_ns is rounded by JSON.parse
  in_recording: boolean   // false: outside it, e.g. of what the file held before
  text: string
  created_at?: string
  updated_at?: string
}

export interface Dataset {
  id: number
  name: string
  description: string
  created_at: string
  updated_at: string
  versions?: DatasetVersion[]
}

// POST /api/datasets/{name}/versions
export interface NewDatasetVersion {
  version: string
  bag_refs: { path: string }[]
  topics: string[]
  action_topics: string[]
  allow_any_action?: boolean   // see whyNotAnAction
  sync_config: { method: string; tolerance_ms: Tolerance | null; anchor?: string } | null
  export_format: string
  downsample_hz: number | null
  metadata: { task?: string }
}

export interface DatasetVersion {
  version: string
  created_at: string
  export_format: string
  bags: string[]              // paths
  missing: string[]           // of them, those whose file is gone
  changed: string[]           // and those with another recording in their place
  incomplete?: Record<string, string>   // path -> which file of its split recording isn't there
  topics: string[] | null     // null: every topic of each bag
  sync: { method: string; tolerance_ms: Tolerance | null; anchor?: string | null } | null   // as the export uses it
  downsample_hz: number | null
  problem?: string | null     // why it can't be exported as it was stored
}

export interface BridgeStatus {
  running: boolean
  bag?: string | null   // the path it plays; null for a live bridge
  mode?: string
  port?: number
  pid?: number
  exited?: boolean
  return_code?: number
}

// The bridge's own /api/status, read through the proxy.
export interface BridgePlayback {
  mode: string
  state: 'stopped' | 'playing' | 'paused' | 'running'
  speed: number
  progress: number
  position_sec?: number
  duration_sec?: number
  waiting?: string[]
  error?: string
}

// v0.5.0 — 3D scene types
export interface SceneTopics {
  tf: string[]
  tf_static: string[]
  pointclouds: string[]
  images: string[]
  markers: string[]
  silent: string[]   // those of the above without a message
}

export interface SceneTfEdge {
  parent_frame: string
  child_frame: string
  timestamp_ns: number
  translation: [number, number, number]
  rotation: [number, number, number, number]
  is_static: boolean
}

export interface SceneTfTree {
  time_ns: number
  edges: SceneTfEdge[]
  frames: string[]
  roots: string[]
  static_count: number
  dynamic_count: number
  ignored: Record<string, number>   // child frame → its transforms with NaN or infinite numbers
  failed: number       // messages that didn't decode; what is there of them is used
  left_out: string[]   // topics with transforms that aren't read, like /robot1/tf
}

// What a cloud or marker message is placed with: when it was recorded, and the
// transforms of that time (null: they can't be read).
export interface SceneRecorded {
  t_sec: number
  transforms: SceneTfTree | null
}

export interface ScenePointCloud extends SceneRecorded {
  frame_id: string
  time_ns: number
  n_points: number
  n_recorded: number                           // `points` are some of these
  points: [number, number, number][]
  warning?: string
}

// v0.6.0 — Marker types
// A number that is NaN or infinite in the bag is null here.
export interface SceneMarker {
  frame_id: string
  timestamp_ns: number
  ns: string
  id: number
  type: number
  type_name: string
  action: number
  action_name: string
  position: [number, number, number]
  orientation: [number, number, number, number]
  scale: [number, number, number]
  color: [number, number, number, number]
  lifetime_sec: number
  frame_locked: boolean
  text: string
  mesh_resource: string
  mesh_use_embedded_materials: boolean
  n_points: number                             // in the bag; `points` can be some of them
  points: [number, number, number][]
  colors: [number, number, number, number][]   // one a point, or none
}

export interface SceneMarkers extends SceneRecorded {
  topic: string
  time_ns: number
  n_markers: number
  markers: SceneMarker[]
  warning?: string
}

export interface ExportPreset {
  name: string
  format: string
  sync: boolean
  sync_method: string
  downsample_hz: number | null
  topic_filter: string | null
  description: string
  extras_required: string[]
  available: boolean
  // Why the preset can't run on this install, or null when it can. Names
  // the fix: usually an extra's pip command, but a prerequisite comes first
  // where pip can't deliver the dependency ("Use Python 3.10-3.13 on ...,
  // then: pip install ..."). See export_dependency_problem in
  // resurrector/core/export.py.
  unavailable_reason: string | null
  // True when the preset is unavailable and running its gating capability's
  // install_command is the whole fix (list_export_presets in
  // resurrector/dashboard/api.py). Absent from backends older than the
  // field; installWontFix then reads unavailable_reason instead.
  install_fixes?: boolean
}

// POST /api/bags/{id}/export (export_bag in resurrector/dashboard/api.py).
// Not `output` like the trim and dataset-export endpoints.
export interface ExportBagResponse extends ExportLeftovers {
  status: string
  output_path: string
}

// What a finished export has no data for: whole topics, and the message
// fields a table can't hold (pixels, points, long arrays).
export interface ExportLeftovers {
  // `bag` or `split` is there when the export has several.
  skipped_topics: { topic: string; reason: string; bag?: string; split?: string }[]
  // `note` says what the fields hold and what gets them.
  fields_left_out: { topic: string; fields: string[]; note: string }[]
  // It took the place of an earlier export in that folder.
  replaced?: boolean
  // Files of earlier exports of this recording that are still in the folder.
  beside?: string[]
  // How its topics were aligned, also what was picked for you. `anchors` has
  // one for each bag or split when they differ.
  sync?: { method: string; tolerance_ms: Tolerance; anchor: string | null; anchors?: Record<string, string> } | null
  // Anything else to know: numbers that were rounded, a bag modified since
  // its dataset version was made.
  notes?: string[]
}

// GET /api/search/frames. `*offset_sec` is seconds from the start of the bag;
// `*timestamp_sec` is the recorded time in epoch seconds.
interface SearchHit {
  bag_id: number
  bag_name: string   // the bag's label in the Library
  bag_path: string
  missing: boolean   // its file is gone: there is no picture to show
  changed: boolean   // its file isn't the one whose frames were searched
  topic: string
}

export interface FrameHit extends SearchHit {
  frame_index: number
  offset_sec: number
  timestamp_sec: number
  similarity: number
}

export interface ClipHit extends SearchHit {
  start_offset_sec: number
  end_offset_sec: number
  start_timestamp_sec: number
  duration_sec: number
  frame_count: number
  peak_similarity: number
  avg_similarity: number
  peak_frame_index: number
}

export type FrameSearchResult = {
  query: string
  // How many matched. `results` holds the best of them, up to top_k.
  total: number
} & ({ mode: 'frames'; results: FrameHit[] } | { mode: 'clips'; results: ClipHit[] })

export interface FrameIndexStatus {
  bag_id: number
  indexed: boolean
  frame_count: number
  topics_indexed: string[]
  // Image topics index-frames hasn't been run on: a search can't see them.
  topics_missing: string[]
}

export interface ExplainEvidenceTopic {
  topic: string
  message_type: string
  count_in_window: number
  rate_in_window_hz: number | null  // null: the window has no length
  overall_rate_hz: number | null
  // Only when it happens inside the window; the rate is for the part in between.
  starts_sec?: number
  ends_sec?: number
}

export interface ExplainResult {
  narrative: string
  source: 'llm' | 'rule_based'
  note: string | null  // why there's no AI narrative though it's set up, or that it's cut short
  start_sec: number
  end_sec: number
  evidence: {
    window: { start_sec: number; end_sec: number; duration_sec: number; bag_duration_sec: number }
    totals: { messages_in_window: number; active_topics: number; silent_topics: string[] }
    topics: ExplainEvidenceTopic[]
    health_issues: Array<{ check: string; severity: string; topic: string | null; message: string; start_sec?: number }>
    health_score: number | null
  }
}

export interface SearchIndexBagEntry {
  bag_id: number
  name: string
  path: string
  image_topics: string[]
  missing_topics: string[]
  frame_count: number
}

export interface SearchIndexStatus {
  vision_available: boolean
  install_command: string
  indexed_bags: SearchIndexBagEntry[]
  unindexed_bags: SearchIndexBagEntry[]
}

export interface ScanError {
  file: string
  name: string   // no other bag of the scan has it
  error: string
  kind: 'ros1_convert_unavailable' | 'ros2_convert_unavailable' | 'unknown'
}

export interface ScanJob {
  id: string
  status: 'queued' | 'running' | 'succeeded' | 'failed' | 'cancelled'
  progress: number   // 0 to 1
  message: string    // "3 of 56: run_3.mcap"
  result: ScanResult | null
  error: string | null
}

export interface Capability {
  name: string
  available: boolean
  install_command: string
  // Shown beside install_command ('' when none). For the desktop app, uvx
  // and `uv run --with` it says why running the command and restarting
  // won't clear the banner. Absent from backends older than the field.
  install_note?: string
  // False when restarting this dashboard after install_command won't turn
  // the feature on: the desktop app, uvx, `uv run --with` and `pipx run`
  // get the extra in another copy, and install_note says which. Absent
  // from backends older than the field: the restart line shows.
  restart_applies?: boolean
  description: string
}

export type CapabilityName = 'vision' | 'bridge_live' | 'ros1_convert' | 'all_exports' | 'lerobot'
export type CapabilityMap = Record<CapabilityName, Capability>

// ---------- Endpoints ----------

export const api = {
  // Bags
  listBags: (query?: { search?: string; after?: string; before?: string; has_topic?: string; min_health?: number }) =>
    request<Bag[]>('GET', '/api/bags', { query }).then(noted),
  getBag: (id: number) => request<Bag>('GET', `/api/bags/${id}`).then(noted),
  // The bag an address names (/classic/bag/12), which may be anything.
  getBagAt: async (id: string | undefined): Promise<Bag> => {
    if (!/^\d+$/.test(id ?? '')) throw new ApiError(404, `“${id}” isn't a bag. Open one from the Library.`, '')
    return api.getBag(Number(id))
  },
  // Out of the index, with its tags and notes; its file isn't touched.
  removeBag: (id: number) => request<{ removed: string }>('DELETE', `/api/bags/${id}`),
  getBagDecoders: (id: number) => request<BagDecoders>('GET', `/api/bags/${id}/decoders`),
  loadDecoders: (path: string) =>
    request<LoadDecodersResponse>('POST', '/api/decoders', { body: { path } }),
  getBagHealth: (id: number) => request<HealthReport>('GET', `/api/bags/${id}/health`),
  getTopicData: (
    bagId: number,
    topic: string,
    opts?: { startSec?: number; endSec?: number; maxPoints?: number; limit?: number; offset?: number },
  ) =>
    request<TopicDataResponse>('GET', topicAddress(bagId, topic), {
      query: {
        start_sec: opts?.startSec,
        end_sec: opts?.endSec,
        max_points: opts?.maxPoints,
        limit: opts?.limit,
        offset: opts?.offset,
      },
    }),
  getTopicSeries: (
    bagId: number,
    topic: string,
    opts?: { startSec?: number; endSec?: number; maxPoints?: number },
  ) =>
    request<TopicSeriesResponse>('GET', topicAddress(bagId, topic), {
      query: {
        layout: 'series',
        start_sec: opts?.startSec,
        end_sec: opts?.endSec,
        max_points: opts?.maxPoints,
      },
    }),
  getValueAt: (bagId: number, topic: string, tSec: number, signal?: AbortSignal) =>
    request<RecordedValue>('GET', `/api/bags/${bagId}/value`, { query: { topic, t_sec: tSec }, signal }),
  getTopicStats: (bagId: number, topic: string) =>
    request<TopicStatsResponse>('GET', `/api/bags/${bagId}/stats`, { query: { topic } }),
  // aroundSec: the rows around that time, instead of the first ones.
  getSyncedData: (
    bagId: number, topics: string[], method = 'nearest', toleranceMs?: Tolerance, limit = 5000, aroundSec?: number,
    signal?: AbortSignal, anchor?: string,
  ) =>
    request<SyncedDataResponse>('GET', `/api/bags/${bagId}/sync`, {
      query: { topic: topics, method, tolerance_ms: toleranceMs, limit, around_sec: aroundSec, anchor },
      signal,
    }),
  exportBag: (
    bagId: number,
    body: {
      topics: string[]
      format?: string
      output_dir: string
      sync?: boolean
      sync_method?: string
      sync_tolerance_ms?: Tolerance
      sync_anchor?: string
      downsample_hz?: number
      preset?: string
      overwrite?: boolean
    },
  ) => request<ExportBagResponse>('POST', `/api/bags/${bagId}/export`, { query: {
    topic: body.topics,
    format: body.format,
    output_dir: body.output_dir,
    sync: body.sync,
    sync_method: body.sync_method,
    sync_tolerance_ms: body.sync_tolerance_ms,
    sync_anchor: body.sync_anchor,
    downsample_hz: body.downsample_hz,
    preset: body.preset,
    overwrite: body.overwrite,
  } }),
  // v0.5.0 — list named export presets for the ExportDialog dropdown
  listExportPresets: () =>
    request<ExportPreset[]>('GET', `/api/export-presets`),
  // v0.5.0 — 3D scene endpoints (Option 3.1+3.2)
  listSceneTopics: (bagId: number) =>
    request<SceneTopics>('GET', `/api/bags/${bagId}/scene/topics`),
  // Times are seconds from the bag's start: a recorded time in nanoseconds is
  // longer than a JavaScript number, and half of them round to before the start.
  getSceneTfTree: (bagId: number, tSec?: number) =>
    request<SceneTfTree>('GET', `/api/bags/${bagId}/scene/tf-tree`, {
      query: { t_sec: tSec },
    }),
  getScenePointCloud: (
    bagId: number,
    topic: string,
    opts?: { tSec?: number; maxPoints?: number },
  ) =>
    request<ScenePointCloud>('GET', `/api/bags/${bagId}/scene/pointcloud`, {
      query: {
        topic,
        t_sec: opts?.tSec,
        max_points: opts?.maxPoints,
      },
    }),
  // v0.6.0 — URDF loading
  getUrdfByPath: (path: string) =>
    request<{ urdf: string; path: string }>('GET', `/api/scene/urdf`, {
      query: { path },
    }),
  getUrdfFromBag: (bagId: number, topic: string = '/robot_description') =>
    request<{ urdf: string; topic: string }>(
      'GET', `/api/bags/${bagId}/scene/urdf-from-bag`, { query: { topic } },
    ),
  // v0.6.0 — Markers
  getSceneMarkers: (
    bagId: number, topic: string, opts?: { tSec?: number; maxPoints?: number },
  ) =>
    request<SceneMarkers>('GET', `/api/bags/${bagId}/scene/markers`, {
      query: { topic, t_sec: opts?.tSec, max_points: opts?.maxPoints },
    }),
  // v0.6.0 — Camera frame at time
  getCameraFrameAt: (bagId: number, topic: string, tSec: number) =>
    request<{ frame_index: number; t_sec: number; dt_ns: number }>(
      'GET', `/api/bags/${bagId}/scene/camera-frame-at`,
      { query: { topic, t_sec: tSec } },
    ),
  getCameraFrameTime: (bagId: number, topic: string, frame: number) =>
    request<{ t_sec: number; frames: number }>('GET', `/api/bags/${bagId}/scene/camera-frame-at`, { query: { topic, frame } }),
  frameUrl: (bagId: number, topic: string, frameIndex: number, width?: number) =>
    addressOf(`${topicAddress(bagId, topic)}/frame/${frameIndex}`, { width, file: states.get(bagId) }),
  reportUrl: (bagId: number, startSec: number, endSec: number) =>
    addressOf(`/api/bags/${bagId}/report`, { start_sec: startSec, end_sec: endSec, fmt: 'html' }),

  // Scan
  // The same as a job, which reports progress and can be stopped (src/lib/useScan.ts).
  startScan: (path: string) => request<{ job_id: string }>('POST', `/api/jobs/scan`, { body: { path } }),
  listScanJobs: () => request<{ jobs: ScanJob[] }>('GET', `/api/jobs`, { query: { kind: 'scan' } }),
  getScanJob: (id: string) => request<ScanJob>('GET', `/api/jobs/${id}`),
  cancelJob: (id: string) => request<{ cancelled: boolean }>('POST', `/api/jobs/${id}/cancel`),

  // Upload a single bag file (raw body — the generic request() helper
  // JSON-encodes bodies, so this goes straight through fetch). Returns the
  // indexed Bag record so the caller can attach it to a notebook.
  uploadBag: async (file: File): Promise<Bag> => {
    const q = `?filename=${encodeURIComponent(file.name)}`
    const res = await send(`/api/bags/upload${q}`, {
      method: 'POST',
      body: file,
      headers: { 'Content-Type': 'application/octet-stream' },
    })
    if (!res.ok) {
      let detail: unknown = res.statusText
      try { detail = await res.json() } catch { /* keep statusText */ }
      throw new ApiError(res.status, detail, `Upload failed (${res.status})`)
    }
    return (await res.json()) as Bag
  },

  // Search
  searchFrames: (
    q: string,
    opts?: { topK?: number; bagId?: number; minSimilarity?: number; clips?: boolean; clipDuration?: number },
  ) =>
    request<FrameSearchResult>('GET', `/api/search/frames`, {
      query: {
        q,
        top_k: opts?.topK,
        bag_id: opts?.bagId,
        min_similarity: opts?.minSimilarity,
        clips: opts?.clips,
        clip_duration: opts?.clipDuration,
      },
    }),
  getFrameIndexStatus: (bagId: number) =>
    request<FrameIndexStatus>('GET', `/api/bags/${bagId}/frame-index-status`),
  getSearchIndexStatus: () =>
    request<SearchIndexStatus>('GET', `/api/search/index-status`),
  getCapabilities: () =>
    request<CapabilityMap>('GET', `/api/system/capabilities`),
  // The server uses the AI narrative when it's set up there.
  explainTimeRange: (bagId: number, startSec: number, endSec: number) =>
    request<ExplainResult>('GET', `/api/bags/${bagId}/explain`, {
      query: { start_sec: startSec, end_sec: endSec },
    }),

  // Annotations
  listAnnotations: (bagId: number, topic?: string) =>
    request<{ annotations: Annotation[] }>('GET', `/api/bags/${bagId}/annotations`, {
      query: { topic },
    }),
  createAnnotation: (bagId: number, body: { t_sec: number; text: string; topic?: string }) =>
    request<Annotation>('POST', `/api/bags/${bagId}/annotations`, { body }),
  updateAnnotation: (id: number, text: string) =>
    request<Annotation>('PATCH', `/api/annotations/${id}`, { body: { text } }),
  deleteAnnotation: (id: number) => request<{ deleted: number }>('DELETE', `/api/annotations/${id}`),

  // Datasets
  listDatasets: () => request<{ datasets: Dataset[] }>('GET', `/api/datasets`),
  getDataset: (name: string) => request<Dataset>('GET', `/api/datasets/${encodeURIComponent(name)}`),
  createDataset: (body: { name: string; description?: string }) =>
    request<Dataset>('POST', `/api/datasets`, { body }),
  deleteDataset: (name: string) =>
    request<{ deleted: string }>('DELETE', `/api/datasets/${encodeURIComponent(name)}`),
  createDatasetVersion: (name: string, body: NewDatasetVersion) =>
    request<{ name: string; version: string; notes: string[] }>(
      'POST', `/api/datasets/${encodeURIComponent(name)}/versions`, { body },
    ),
  deleteDatasetVersion: (name: string, version: string) =>
    request<{ deleted: { name: string; version: string } }>(
      'DELETE', `/api/datasets/${encodeURIComponent(name)}/versions/${encodeURIComponent(version)}`,
    ),
  exportDatasetVersion: (name: string, version: string, outputDir: string, overwrite = false) =>
    request<{ output: string } & ExportLeftovers>(
      'POST',
      `/api/datasets/${encodeURIComponent(name)}/versions/${encodeURIComponent(version)}/export`,
      { body: { output_dir: outputDir, overwrite } },
    ),

  // Bridge
  startBridge: (body: {
    mode: 'playback' | 'live'
    bag_path?: string
    topics?: string[]
    speed?: number
    port?: number
  }) => request<{ mode: string; port: number; pid: number }>('POST', `/api/bridge/start`, { body }),
  stopBridge: () => request<{ stopped: boolean }>('POST', `/api/bridge/stop`),
  bridgeStatus: () => request<BridgeStatus>('GET', `/api/bridge/status`),
  bridgeProxy: <T>(method: string, path: string, body?: unknown) =>
    request<T>(method, `/api/bridge/proxy/${path.startsWith('/') ? path.slice(1) : path}`, { body }),

  // ---------- v0.3.1: power features ----------

  // Per-topic message density histograms for the timeline ribbon.
  getDensity: (bagId: number, opts?: { bins?: number; topic?: string }) =>
    request<DensityResponse>('GET', `/api/bags/${bagId}/density`, {
      query: { bins: opts?.bins, topic: opts?.topic },
    }),

  // Trim a time-range to a chosen export format.
  trimRange: (
    bagId: number,
    body: {
      start_sec: number
      end_sec: number
      topics: string[]
      format: 'mcap' | 'parquet' | 'csv' | 'hdf5' | 'numpy' | 'zarr' | 'mp4'
      output_path: string
      overwrite?: boolean
    },
  ) => request<TrimResponse>('POST', `/api/bags/${bagId}/trim`, { body }),

  // Apply a transform (menu op or expression) and get downsampled preview.
  previewTransform: (body: TransformPreviewRequest) =>
    request<TransformPreviewResponse>('POST', `/api/transforms/preview`, { body }),

  // Cross-bag overlay of one topic.
  compareTopicSeries: (body: CompareTopicsRequest) =>
    request<CompareSeriesResponse>('POST', `/api/compare/topics`, { body: { ...body, layout: 'series' } }),

  // Server-side absolute paths the browser can safely include in
  // output_path values (avoids the "browser can't expand ~" trap), and
  // the command that runs this install (use src/lib/cliCommand.ts).
  getSystemPaths: () => request<SystemPaths>('GET', `/api/system/paths`),

  // Generate a synthetic demo bag and index it. Lets users create
  // sample data without a working `resurrector` CLI on PATH.
  generateDemoBag: (body?: { name?: string; duration_sec?: number }) =>
    request<{ bag_id: number; path: string; duration_sec: number }>(
      'POST', `/api/system/generate-demo-bag`, { body: body ?? {} },
    ),
}

// ---------- v0.3.1 types ----------

export interface DensityBucket {
  bins: number[]
  start_time_ns: number
  end_time_ns: number
  total: number
  bin_width_ns: number
}

export interface DensityResponse {
  bag_id: number
  bins: number
  density: Record<string, DensityBucket>
  // The parts of the bag that can't be read, in seconds from its start.
  damaged: { start_sec: number; end_sec: number }[]
}

export interface TrimResponse extends ExportLeftovers {
  bag_id: number
  format: string
  start_sec: number
  end_sec: number
  output: string
}

export type TransformOp =
  | 'derivative'
  | 'integral'
  | 'moving_average'
  | 'low_pass'
  | 'scale'
  | 'abs'
  | 'shift'

export interface TransformPreviewRequest {
  bag_id: number
  topic: string
  max_points?: number
  // Only this part of the result, in seconds from the bag's start.
  start_sec?: number
  end_sec?: number
  // Menu mode:
  op?: TransformOp
  column?: string
  params?: Record<string, number | string | boolean>
  // Expression mode:
  expression?: string
}

export interface TransformPreviewResponse {
  topic: string
  label: string
  total: number
  recorded: boolean      // the result is one of the topic's columns, as it is
  downsampled: boolean
  data: Array<Record<string, unknown>>
  t_sec?: number[]                               // each data row's time, seconds from the bag's start
  head?: Array<{ t_sec: number } & Record<string, unknown>>  // the first messages, as computed
  scalar?: number | string | boolean | null      // an aggregate's one value; data is empty then
  exact?: Record<string, (string | null)[]>      // head or scalar, integers too long for a JS number, as text
  notes?: string[]
}

export interface CompareTopicsRequest {
  // With two bags: also the second minus the first in this column.
  diff?: string
  bag_ids: number[]
  topic: string
  offsets_sec?: number[]
  labels?: string[]
  max_points_per_bag?: number
}

// POST /compare/topics with layout "series": per bag, in the order asked for,
// each column's line in seconds from that bag's start.
export interface CompareSeriesResponse {
  topic: string
  bag_ids: number[]
  labels: string[]
  series: Record<string, SeriesLine>[]
  totals: number[]            // messages per bag
  downsampled: boolean[]      // per bag, as in TopicSeriesResponse
  diff?: SeriesLine & { column: string }
  notes?: string[]
}

export interface SystemPaths {
  home: string
  tmp: string
  cwd: string
  resurrector_cache: string
  jupyter_folder: string
  output_base: string
  allowed_roots: string[]
  // Shell-ready start of a command that runs this install (full path to
  // the script or app binary, or `<python> -P -m resurrector`), and the
  // shell to quote appended arguments for. See src/lib/cliCommand.ts.
  cli_command: string
  cli_shell: 'posix' | 'powershell'
}
