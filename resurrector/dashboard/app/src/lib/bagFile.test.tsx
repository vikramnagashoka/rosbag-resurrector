// A page that's open when its bag's file is written again: everything it had
// read is read from the new file, and nothing the person typed or picked goes.

import React from 'react'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
vi.mock('plotly.js-cartesian-dist-min', () => ({ default: {} }))
vi.mock('react-plotly.js', () => ({ default: () => null }))
import { api, ApiError, type Bag } from '../api'
import { ErrorToastProvider } from '../ErrorToast'
import { NOTHING_LEFT_OUT } from '../exportPresetFixtures'
import BookmarkDialog from '../components/BookmarkDialog'
import DensityRibbon from '../components/DensityRibbon'
import ClassicExportDialog from '../components/ExportDialog'
import ExplainPanel from '../components/ExplainPanel'
import ImageViewer from '../components/ImageViewer'
import Messages from '../components/Messages'
import SceneViewer from '../components/SceneViewer'
import SyncView from '../components/SyncView'
import TransformEditor from '../components/TransformEditor'
import TrimExportPopover from '../components/TrimExportPopover'
import CellFeed from '../notebook/CellFeed'
import PlotCell from '../notebook/cells/PlotCell'
import TransformCell from '../notebook/cells/TransformCell'
import NotebookExportDialog from '../notebook/ExportDialog'
import NotebookWorkspace from '../notebook/NotebookWorkspace'
import type { Cell } from '../notebook/types'
import Explorer from '../pages/Explorer'
import CompareRuns from '../pages/CompareRuns'
import Health from '../pages/Health'
import { memoryStorage } from '../test-setup'
import { BagFile } from './bagFile'

// What the server says of each file: "2" has another value everywhere.
let file = '1'
const lines = () => ({ data: { t: [0, 1, 2], v: [0, 1, Number(file) * 10] } })
const rows = () => [0, 1].map(i => ({ timestamp_ns: i, data: Number(file) * 10 + i }))
const answers: Record<string, () => unknown> = {
  getTopicSeries: () => ({
    topic: '/a', total: 60_000, downsampled: true, max_points: 800, first_sec: 0, last_sec: 2, reach_sec: 1,
    left_out: {}, text: [], damaged: [], file, series: lines(),
  }),
  getValueAt: () => ({ topic: '/a', t_sec: 1, values: { data: Number(file) * 10 }, file }),
  getTopicStats: () => ({ topic: '/a', messages: 3, left_out: {}, fields: [
    { name: 'data', count: 3, min: 0, mean: 1, max: Number(file) * 10, std: 1, missing: 0, infinite: 0 }] }),
  getBagHealth: () => ({ score: 50 + Number(file), issues: [], recommendations: [], topic_scores: {} }),
  getSyncedData: () => ({ topic: '', total: 2, downsampled: false, columns: ['timestamp_ns', 'data'], data: rows(), t_sec: [0, 1] }),
  getTopicData: () => ({ topic: '/a', total: 2, downsampled: false, columns: ['timestamp_ns', 'data'], data: rows(), t_sec: [0, 1] }),
  previewTransform: () => ({ topic: '/a', label: `result ${file}`, total: 2, recorded: false, downsampled: false,
    data: [0, 1].map(i => ({ [`result ${file}`]: i })), t_sec: [0, 1] }),
  compareTopicSeries: () => ({ labels: ['a', 'b'], series: [lines(), lines()], totals: [2, 2], downsampled: [false, false] }),
  getCameraFrameTime: () => ({ t_sec: Number(file), frames: 5 }),
  getCameraFrameAt: () => ({ frame_index: Number(file), dt_ns: 0 }),
  getSceneTfTree: () => ({ time_ns: 0, edges: [], frames: [], roots: [], static_count: 0, dynamic_count: 0, ignored: {}, failed: 0, left_out: [] }),
  getScenePointCloud: () => ({ frame_id: 'm', time_ns: 0, n_points: 0, n_recorded: 0, points: [] }),
  getSceneMarkers: () => ({ markers: [] }),
  getUrdfFromBag: () => ({ urdf: '<robot/>', topic: '/robot_description' }),
  listSceneTopics: () => ({ tf: ['/tf'], tf_static: [], pointclouds: ['/a'], images: ['/a'], markers: ['/a'], silent: [] }),
  getFrameIndexStatus: () => ({ bag_id: 1, indexed: true, frame_count: 5, topics_indexed: ['/a'], topics_missing: [] }),
  searchFrames: () => ({ results: [], total: 0 }),
  explainTimeRange: () => ({
    narrative: `about file ${file}`, source: 'rule_based', note: null, start_sec: 0, end_sec: 1,
    evidence: { totals: { messages_in_window: 1, active_topics: 1, silent_topics: [] }, topics: [], health_issues: [] } }),
  getDensity: () => ({ bag_id: 1, bins: 1, damaged: [], density: { '/a': { bins: [1], start_time_ns: 0, end_time_ns: 1 } } }),
  getBagDecoders: () => ({ undecodable: file === '1' ? [] : [{ topic: '/b' }] }),
  listAnnotations: () => ({ annotations: [] }),
  listScanJobs: () => ({ jobs: [] }),
  getCapabilities: () => ({ vision: { available: true } }),
  getBag: () => bag(),
  listBags: () => [bag(), { ...bag(), id: 2, path: '/b.mcap', label: 'b.mcap' }],
}
let topics = ['/a', '/b'], changed = false, missing = false
const bag = () => ({
  id: 1, path: '/a.mcap', label: 'a.mcap', file, fingerprint: 'f', changed, missing, duration_sec: 2, size_bytes: 1, message_count: 3,
  start_time_ns: 0, health_score: 90, tags: [], topics: topics.map(name => ({ name, message_type: 'x/msg/X', message_count: 3 })),
} as Bag)

let asked: string[] = []
beforeEach(() => {
  file = '1'; topics = ['/a', '/b']; changed = false; missing = false; asked = []
  vi.useFakeTimers()
  vi.stubGlobal('localStorage', memoryStorage())
  vi.stubGlobal('fetch', () => new Promise(() => {}))   // what isn't about a bag
  window.scrollTo = () => {}
  Element.prototype.scrollIntoView = Element.prototype.scrollTo = () => {}
  for (const [name, answer] of Object.entries(answers)) {
    vi.spyOn(api, name as 'getBag').mockImplementation(async () => { asked.push(name); return answer() as Bag })
  }
})
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals() })
const settle = async () => { for (let i = 0; i < 6; i++) await act(async () => { await vi.advanceTimersByTimeAsync(400) }) }
const since = () => { const names = [...new Set(asked)].sort(); asked = []; return names }

// The file the page has, as a page passes it on.
const on = (what: React.ReactNode) => (
  <ErrorToastProvider><MemoryRouter><BagFile.Provider value={file}>{what}</BagFile.Provider></MemoryRouter></ErrorToastProvider>)

const feed = (cell: Partial<Cell>) => (
  <CellFeed
    cells={[{ id: 'c', topic: '/a', ...cell } as Cell]} bagId={1} allBags={answers.listBags() as Bag[]}
    plottableTopics={['/a', '/b']} imageTopics={['/a']} pointcloudTopics={['/a']} messageCountFor={() => 5}
    sceneAtSec={0} runtime={{}} cursorFor={() => 1} onDelete={() => {}} onRuntime={() => {}} onPatchCell={() => {}}
    onCursor={() => {}} onToggleLink={() => {}} onOpenFrame={() => {}} onPlot={() => {}} onOtherFile={() => {}}
  />
)

describe('another file', () => {
  const COLUMN = { op: 'derivative', column: 'data' }
  it.each<[string, () => React.ReactNode, string[]]>([
    ['health cell', () => feed({ type: 'health' }), ['getBagHealth']],
    ['plot cell', () => feed({ type: 'plot' }), ['getTopicSeries', 'getValueAt']],
    ['stats cell', () => feed({ type: 'stats' }), ['getTopicStats']],
    ['sync cell', () => feed({ type: 'sync', topics: ['/a', '/b'] }), ['getSyncedData']],
    ['image cell', () => feed({ type: 'image' }), ['getCameraFrameAt', 'getCameraFrameTime']],
    ['scene cell', () => feed({ type: 'scene' }), ['getScenePointCloud', 'getSceneTfTree']],
    ['search cell', () => feed({ type: 'search', query: 'a cup' }), ['getFrameIndexStatus', 'searchFrames']],
    ['transform cell', () => feed({ type: 'transform', ...COLUMN }), ['getTopicSeries', 'previewTransform']],
    ['compare cell', () => feed({ type: 'compare', bagPaths: ['/a.mcap', '/b.mcap'] }), ['compareTopicSeries']],
    ['query cell', () => feed({ type: 'query', expression: 'pl.col("data")' }), ['getTopicSeries', 'previewTransform']],
    ['ribbon', () => <DensityRibbon bagId={1} />, ['getDensity']],
    ['explanation', () => <ExplainPanel bagId={1} startSec={0} endSec={1} onClose={() => {}} />, ['explainTimeRange']],
    ['pictures', () => <ImageViewer bagId={1} topic="/a" totalFrames={5} />, ['getCameraFrameTime']],
    ['messages', () => <Messages bagId={1} topic="/a" />, ['getTopicData']],
    ['scene', () => <SceneViewer bagId={1} bagDurationSec={2} />,
      ['getCameraFrameAt', 'getSceneMarkers', 'getScenePointCloud', 'getSceneTfTree', 'getUrdfFromBag', 'listSceneTopics']],
    ['transform dialog', () => (
      <TransformEditor bagId={1} topic="/a" numericColumns={['data']} onSave={() => {}} onClose={() => {}} />), ['previewTransform']],
  ])('%s: all it had read is read again, where it stands', async (_, what, reads) => {
    // Would catch: one request that doesn't know of the new file, so that half
    // of a cell is the old recording's.
    const { container, rerender } = render(on(what()))
    await settle()
    const first = container.firstElementChild
    expect(since()).toEqual(expect.arrayContaining(reads))
    rerender(on(what()))
    await settle()
    expect(since()).toEqual([])          // the same file: nothing to ask
    file = '2'
    rerender(on(what()))
    expect(container.textContent).not.toMatch(/Loading|Computing|Aligning|Running health|Overlaying/)
    await settle()
    expect(since()).toEqual(expect.arrayContaining(reads))
    expect(container.firstElementChild).toBe(first)
  })
})

describe('what was typed', () => {
  it('in a query cell stays, and the result is the expression’s that was run', async () => {
    const { rerender } = render(on(feed({ type: 'query', expression: 'pl.col("data")' })))
    await settle()
    const box = screen.getByLabelText('Polars expression') as HTMLTextAreaElement
    fireEvent.change(box, { target: { value: 'pl.col("data").diff(' } })
    box.focus()
    file = '2'
    rerender(on(feed({ type: 'query', expression: 'pl.col("data")' })))
    expect(screen.getAllByText('result 1').length).toBeGreaterThan(0)
    await settle()
    expect(box.value).toBe('pl.col("data").diff(')
    expect(document.activeElement).toBe(box)
    expect(screen.getAllByText('result 2').length).toBeGreaterThan(0)
    expect(vi.mocked(api.previewTransform).mock.lastCall![0].expression).toBe('pl.col("data")')
  })

  it('in a transform cell stays, also when all of it was just deleted', async () => {
    const cell = () => feed({ type: 'transform', op: 'derivative', column: 'data', expression: 'pl.col("data") * 3' })
    const { rerender } = render(on(cell()))
    await settle()
    const box = screen.getByPlaceholderText(/pl\.col/) as HTMLInputElement
    fireEvent.change(box, { target: { value: '' } })
    file = '2'
    rerender(on(cell()))
    await settle()
    expect(box.value).toBe('')
  })
})

it('a problem goes once the file can be read again', async () => {
  // Would catch: "There is no file" over a cell for ever, after a copy that took a while.
  for (const [type, name] of [
    ['health', 'getBagHealth'], ['plot', 'getTopicSeries'], ['stats', 'getTopicStats'], ['sync', 'getSyncedData'],
    ['compare', 'compareTopicSeries'], ['transform', 'getTopicSeries'], ['query', 'getTopicSeries'],
  ] as const) {
    file = '1'
    vi.mocked(api[name] as unknown as typeof api.getBag).mockRejectedValueOnce(new Error('There is no file.'))
    const cell = () => feed({ type, topics: ['/a', '/b'], bagPaths: ['/a.mcap', '/b.mcap'] })
    const { rerender, container } = render(on(cell()))
    await settle()
    expect(screen.getByRole('alert').textContent, type).toBe('There is no file.')
    file = '2'
    rerender(on(cell()))
    await settle()
    expect(container.textContent, type).not.toContain('There is no file.')
    cleanup()
  }
})

it('a page of messages that the new file doesn’t have is its first page', async () => {
  // Would catch: nothing at all under "Its messages:".
  let total = 120
  vi.mocked(api.getTopicData).mockImplementation(async (_, topic, opts) => {
    const at = Array.from({ length: Math.max(0, Math.min(50, total - opts!.offset!)) }, (_, i) => opts!.offset! + i)
    return { topic, total, downsampled: false, columns: ['timestamp_ns', 'msg'], data: at.map(i => ({ msg: `line ${i}` })), t_sec: at }
  })
  const { rerender } = render(on(<Messages bagId={1} topic="/a" />))
  await settle()
  fireEvent.click(screen.getByText('Next 50'))
  await settle()
  file = '2'
  rerender(on(<Messages bagId={1} topic="/a" />))
  await settle()
  expect(screen.getByText('Messages 51 to 100 of 120')).toBeTruthy()   // the place is kept
  total = 40; file = '3'
  rerender(on(<Messages bagId={1} topic="/a" />))
  await settle()
  expect([screen.getByText('40 messages'), screen.getByText('line 0')]).toHaveLength(2)
})

it('an explanation goes with its file, and one still being written never comes', async () => {
  // Would catch: the old recording's story under the new one's chart.
  const panel = () => <ExplainPanel bagId={1} startSec={0} endSec={1} onClose={() => {}} />
  const opened = render(on(panel()))
  await settle()
  expect(screen.getByText('about file 1')).toBeTruthy()
  file = '2'
  opened.rerender(on(panel()))
  expect(screen.queryByText('about file 1')).toBeNull()
  await settle()
  expect(screen.getByText('about file 2')).toBeTruthy()
  cleanup()
  file = '1'

  const cell = () => feed({ type: 'plot', window: [0, 1] })
  const { rerender, container } = render(on(cell()))
  await settle()
  fireEvent.click(screen.getByText('✦ Explain'))
  await settle()
  expect(screen.getByText('about file 1')).toBeTruthy()
  file = '2'
  rerender(on(cell()))
  await settle()
  expect(screen.queryByText('about file 1')).toBeNull()

  let answer: (r: never) => void
  vi.mocked(api.explainTimeRange).mockReturnValueOnce(new Promise(done => { answer = done }))
  fireEvent.click(screen.getByText('✦ Explain'))
  file = '3'
  rerender(on(cell()))
  await act(async () => answer({ ...answers.explainTimeRange() as object, narrative: 'about file 2' } as never))
  expect(container.textContent).not.toContain('about file 2')
})

it('the 3D scene keeps what was hidden and picked', async () => {
  // Would catch: the cloud that was just hidden, back after another program wrote the file.
  const scene = () => <SceneViewer bagId={1} bagDurationSec={2} />
  const { rerender } = render(on(scene()))
  await settle()
  const clouds = vi.mocked(api.getScenePointCloud)
  expect(clouds.mock.lastCall![1]).toBe('/a')
  vi.mocked(api.listSceneTopics).mockResolvedValue({ tf: ['/tf'], tf_static: [], pointclouds: ['/first', '/a'], images: ['/new'], markers: ['/a'], silent: [] })
  file = '2'
  rerender(on(scene()))
  await settle()
  expect(clouds.mock.lastCall![1]).toBe('/a')
  expect(vi.mocked(api.getCameraFrameAt).mock.lastCall![1]).toBe('/new')   // the old one isn't there
})

it('the classic Sync tab aligns the same topics again, without those that went', async () => {
  const view = (names: string[]) => <SyncView bagId={1} availableTopics={names} />
  const { rerender } = render(on(view(['/a', '/b', '/c'])))
  file = '2'
  rerender(on(view(['/a', '/b', '/c'])))
  await settle()
  expect(since()).toEqual([])            // nothing was aligned yet
  for (const name of ['/a', '/b', '/c']) fireEvent.click(screen.getByLabelText(name))
  fireEvent.click(screen.getByText('Synchronize'))
  await settle()
  since()
  file = '3'
  rerender(on(view(['/a', '/c'])))
  await settle()
  expect(since()).toEqual(['getSyncedData'])
  expect(screen.getByText('30')).toBeTruthy()
  fireEvent.click(screen.getByText('Synchronize'))
  await settle()
  expect(vi.mocked(api.getSyncedData).mock.lastCall![1]).toEqual(['/a', '/c'])

  // The new file's rows are here before the old one's: those come too late.
  const sync = vi.mocked(api.getSyncedData)
  let late: (r: never) => void
  sync.mockReturnValueOnce(new Promise(done => { late = done }))
  file = '4'
  rerender(on(view(['/a', '/c'])))
  file = '5'
  rerender(on(view(['/a', '/c'])))
  await settle()
  await act(async () => late({ ...answers.getSyncedData() as object, data: [{ timestamp_ns: 0, data: 777 }] } as never))
  expect([screen.queryByText('777'), screen.getByText('50')]).toEqual([null, expect.anything()])
  // Asked for by hand, the old table goes at once.
  fireEvent.click(screen.getByText('Synchronize'))
  expect(screen.queryByText('50')).toBeNull()
})

it('a camera’s frames are counted and timed again', async () => {
  // Would catch: the slider ending at the old recording's last frame.
  const view = () => <ImageViewer bagId={1} topic="/a" totalFrames={9} />
  const { rerender } = render(on(view()))
  await settle()
  expect(screen.getByText(/^frame 0 \/ 4 at 1\.0+s/)).toBeTruthy()
  let answer: (r: never) => void
  vi.mocked(api.getCameraFrameTime).mockReturnValue(new Promise(done => { answer = done }))
  file = '2'
  rerender(on(view()))
  await settle()
  expect(screen.queryByText(/can’t be shown/)).toBeNull()   // the old file's count says nothing about this one
  await act(async () => answer({ t_sec: 7, frames: 3 } as never))
  expect(screen.getByText(/^frame 0 \/ 2 at 7\.0+s/)).toBeTruthy()
})

it('a plot reads its lines once for another file, and tells nobody', async () => {
  // Would catch: the value beside the cursor, still the old file's, taken for
  // a second replacement.
  const onOtherFile = vi.fn()
  const cell = () => <PlotCell bagId={1} topic="/a" cursor={1} onOtherFile={onOtherFile} />
  const { rerender } = render(on(cell()))
  await settle()
  since()
  file = '2'
  rerender(on(cell()))
  await settle()
  expect(asked.filter(name => name === 'getTopicSeries')).toHaveLength(1)
  expect(onOtherFile).not.toHaveBeenCalled()
})

it('another topic is not another file: nothing of the old one stays', async () => {
  // Would catch: one topic's numbers under the next one's name.
  const cells: [Cell['type'], string, RegExp][] = [
    ['plot', 'getTopicSeries', /^data|60,000/], ['stats', 'getTopicStats', /σ/], ['compare', 'compareTopicSeries', /a10/],
    ['query', 'previewTransform', /result 1/], ['transform', 'previewTransform', /result 1/],
  ]
  for (const [type, name, old] of cells) {
    const cell = (topic: string) => feed({
      type, topic, bagPaths: ['/a.mcap', '/b.mcap'], op: 'derivative', column: 'data', expression: type === 'query' ? 'pl.col("data")' : undefined })
    const { rerender, container } = render(on(cell('/a')))
    await settle()
    const body = () => container.querySelector('.nb-cell-body')?.textContent ?? container.textContent
    expect(body(), type).toMatch(old)
    vi.mocked(api[name as 'getBag']).mockReturnValueOnce(new Promise(() => {}))
    rerender(on(cell('/b')))
    expect(body(), type).not.toMatch(old)
    cleanup()
    if (type !== 'query') continue
    // Nor is the last topic's expression run on this one, when the file changes.
    const query = render(on(cell('/a')))
    await settle()
    query.rerender(on(cell('/b')))
    await settle()
    since()
    file = '2'
    query.rerender(on(cell('/b')))
    await settle()
    expect(since()).toEqual(['getTopicSeries'])
    cleanup()
    file = '1'
  }
})

it('a transform picked while the columns load is not put back', async () => {
  // Would catch: "Absolute value" jumping to "Derivative" on a slow disk.
  let answer: (r: never) => void
  vi.mocked(api.getTopicSeries).mockReturnValueOnce(new Promise(done => { answer = done }))
  const onPatch = vi.fn()
  const { rerender } = render(on(<TransformCell bagId={1} topic="/a" onPatch={onPatch} />))
  rerender(on(<TransformCell bagId={1} topic="/a" op="abs" onPatch={onPatch} />))
  await act(async () => answer(answers.getTopicSeries() as never))
  expect(onPatch.mock.calls).toEqual([[{ op: 'abs', column: 'data' }]])
})

describe('a dialog that is open when its topics or fields go', () => {
  it.each([['classic', ClassicExportDialog], ['notebook', NotebookExportDialog]])('%s export: takes the topics there are', async (_, Dialog) => {
    // Would catch: "Topics (3 of 2 selected)" and an export that is refused
    // for a topic with no box to untick.
    vi.spyOn(api, 'listExportPresets').mockResolvedValue([])
    const send = vi.spyOn(api, 'exportBag').mockResolvedValue({ status: 'completed', output_path: '/out', ...NOTHING_LEFT_OUT })
    const dialog = (names: string[]) => on(<Dialog bagId={1} availableTopics={names} imageTopics={[]} onClose={() => {}} />)
    const { rerender } = render(dialog(['/a', '/b', '/c']))
    await settle()
    const sent = async (names: string[]) => {
      rerender(dialog(names))
      fireEvent.click(screen.getByRole('button', { name: 'Export' }))
      await settle()
      return send.mock.lastCall![1].topics
    }
    expect(await sent(['/a', '/c', '/new'])).toEqual(['/a', '/c', '/new'])   // all were ticked: all are
    fireEvent.click(screen.getByLabelText('/a'))
    expect(await sent(['/a', '/c', '/new'])).toEqual(['/c', '/new'])
    expect(await sent(['/a', '/c', '/other'])).toEqual(['/c'])
    expect(screen.getByText(/Topics \(1 of 3/)).toBeTruthy()
    fireEvent.click(screen.getByLabelText('/a'))
    expect(await sent(['/a', '/c', '/other'])).toEqual(['/c', '/a'])
    fireEvent.click(screen.getByRole('button', { name: 'None' }))
    fireEvent.click(screen.getByLabelText('/other'))
    expect(await sent(['/a', '/c', '/other'])).toEqual(['/other'])
    fireEvent.click(screen.getByRole('button', { name: 'All' }))
    expect(await sent(['/a', '/c'])).toEqual(['/a', '/c'])
  })

  it('trim: takes the topics there are', async () => {
    const send = vi.spyOn(api, 'trimRange').mockResolvedValue({ output: '/out', ...NOTHING_LEFT_OUT } as never)
    const popover = (names: string[]) => on(
      <TrimExportPopover bagId={1} startSec={0} endSec={1} availableTopics={names} onClose={() => {}} />)
    const { rerender } = render(popover(['/a', '/b', '/c']))
    rerender(popover(['/a', '/c']))
    fireEvent.click(screen.getByRole('button', { name: 'Export' }))
    await settle()
    expect(send.mock.lastCall![1].topics).toEqual(['/a', '/c'])
  })

  it('transform: takes a field there is', async () => {
    // Would catch: "no such column" under a menu that shows another one.
    const dialog = (names: string[]) => on(
      <TransformEditor bagId={1} topic="/a" numericColumns={names} onSave={() => {}} onClose={() => {}} />)
    const { rerender } = render(dialog(['x', 'y']))
    await settle()
    fireEvent.change(screen.getByLabelText('Column'), { target: { value: 'y' } })
    const of = async (names: string[]) => {
      rerender(dialog(names))
      await settle()
      return vi.mocked(api.previewTransform).mock.lastCall![0].column
    }
    expect(await of(['x', 'y'])).toBe('y')
    expect(await of([])).toBe('y')           // not known yet
    expect(await of(['x', 'z'])).toBe('x')
    expect((screen.getByLabelText('Column') as HTMLSelectElement).value).toBe('x')
  })

  it('query: offers no field of a file that can’t be read', async () => {
    const cell = () => feed({ type: 'query', expression: '' })
    const { rerender } = render(on(cell()))
    await settle()
    expect(screen.getByTitle(/^Insert/)).toBeTruthy()
    vi.mocked(api.getTopicSeries).mockRejectedValue(new Error('There is no file.'))
    file = '2'
    rerender(on(cell()))
    await settle()
    expect([screen.queryByTitle(/^Insert/), screen.getByRole('alert').textContent]).toEqual([null, 'There is no file.'])
  })

  it('bookmark: only at a time the recording has', () => {
    // Would catch: a note at 12 s of a recording that now ends at 5 s.
    const onSave = vi.fn()
    const dialog = (lastSec: number | null) => <BookmarkDialog at={12.00049} lastSec={lastSec} topic={null} onSave={onSave} onClose={() => {}} />
    const { rerender } = render(dialog(12))
    fireEvent.change(screen.getByLabelText('Note'), { target: { value: 'a bump' } })
    const save = screen.getByRole('button', { name: 'Save' }) as HTMLButtonElement
    expect([save.disabled, screen.queryByRole('alert')]).toEqual([false, null])
    rerender(dialog(5))
    expect([save.disabled, screen.getByRole('alert').textContent]).toEqual([true, 'Type a time from 0 to 5.000 s.'])
    rerender(dialog(null))     // changed since the scan: only the server knows where it ends
    expect(save.disabled).toBe(false)
    fireEvent.click(save)
    expect(onSave).toHaveBeenCalledWith(12.00049, 'a bump')
    fireEvent.change(screen.getByLabelText('Time (sec)'), { target: { value: '-1' } })
    expect(screen.getByRole('alert').textContent).toBe('Type a time from 0 s on.')
  })
})

describe('a page', () => {
  const at = (path: string) => render(
    <ErrorToastProvider>
      <MemoryRouter initialEntries={[path]}>
        <Routes>
          <Route path="/classic/bag/:id" element={<Explorer />} />
          <Route path="/classic/bag/:id/health" element={<Health />} />
          <Route path="/classic/compare" element={<CompareRuns />} />
          <Route path="/n/:id" element={<NotebookWorkspace />} />
        </Routes>
      </MemoryRouter>
    </ErrorToastProvider>)
  const back = async () => { await act(async () => { window.dispatchEvent(new Event('focus')) }); await settle() }

  it('the Explorer keeps a half-typed bookmark, and asks for everything again', async () => {
    // Would catch: the note gone, the dialog closed, the derived line to be
    // made again, because the file's time changed.
    at('/classic/bag/1?topic=%2Fa')
    await settle()
    const reads = since()
    expect(reads).toEqual(expect.arrayContaining(['getBagDecoders', 'getDensity', 'getTopicSeries', 'listAnnotations']))
    fireEvent.click(screen.getByText('Transform…'))
    await settle()
    fireEvent.click(screen.getByText('Add to plot'))
    await settle()
    expect(screen.getByLabelText('Derived series')).toBeTruthy()
    fireEvent.click(screen.getAllByRole('button', { name: /Add bookmark/ })[0])
    fireEvent.change(screen.getByLabelText('Note'), { target: { value: 'the arm hit the table' } })
    since()

    file = '2'; changed = true
    await back()
    expect(since()).toEqual(expect.arrayContaining([...reads, 'previewTransform']))
    expect((screen.getByLabelText('Note') as HTMLInputElement).value).toBe('the arm hit the table')
    expect(screen.getByLabelText('Derived series')).toBeTruthy()
    expect(screen.getByText(/This file changed since its last scan/)).toBeTruthy()

    file = '3'                             // and once more, before it was scanned
    await back()
    expect(since()).toEqual(expect.arrayContaining(reads))
  })

  it('the Explorer says why the file couldn’t be scanned again', async () => {
    // Would catch: the same notice again, and no reason.
    changed = true
    vi.spyOn(api, 'startScan').mockResolvedValue({ job_id: 'j' } as never)
    vi.spyOn(api, 'getScanJob').mockResolvedValue({ status: 'succeeded', progress: 1, result: {
      scanned: 1, indexed: 0, errors: [{ path: '/a.mcap', error: 'it was cut off.' }] } } as never)
    at('/classic/bag/1')
    await settle()
    fireEvent.click(screen.getByText('Scan it again'))
    await settle()
    expect(screen.getByRole('alert').textContent).toContain('It was cut off.')
  })

  it('the Explorer closes a topic that the new recording hasn’t', async () => {
    // Would catch: its window and its derived lines, on the next topic opened.
    vi.mocked(api.listAnnotations).mockResolvedValue({ annotations: [
      { id: 1, bag_id: 1, timestamp_ns: 1e9, t_sec: 1, in_recording: true, topic: null, text: 'look here', created_at: '', updated_at: '' }] } as never)
    at('/classic/bag/1?topic=%2Fa&start=0&end=2')
    await settle()
    fireEvent.click(screen.getByText('Transform…'))
    await settle()
    fireEvent.click(screen.getByText('Add to plot'))
    await settle()
    file = '2'; topics = ['/c']
    await back()
    expect(screen.getByText(/^Select a topic to view its data/)).toBeTruthy()
    fireEvent.click(screen.getByText('look here'))
    await settle()
    expect(vi.mocked(api.getTopicSeries).mock.lastCall!.slice(1)).toEqual(['/c', expect.objectContaining({ startSec: 0.5 })])
    expect(screen.queryByLabelText('Derived series')).toBeNull()
  })

  it('the Explorer closes what was open on it, for good', async () => {
    // Would catch: the Transform dialog or the explanation, back by itself on
    // the next topic that is opened.
    vi.mocked(api.listAnnotations).mockResolvedValue({ annotations: [
      { id: 1, bag_id: 1, timestamp_ns: 1e9, t_sec: 1, in_recording: true, topic: null, text: 'look here', created_at: '', updated_at: '' }] } as never)
    for (const open of ['Transform…', 'Explain ✨']) {
      file = '1'; topics = ['/a', '/b']
      at('/classic/bag/1?topic=%2Fa&start=0&end=2')
      await settle()
      const about = () => [screen.queryByLabelText('Column'), screen.queryByText(/^about file/)].filter(Boolean).length
      fireEvent.click(screen.getByText(open))
      await settle()
      expect(about(), open).toBe(1)
      file = '2'; topics = ['/c']
      await back()
      expect(about(), open).toBe(0)
      fireEvent.click(screen.getByText('look here'))   // opens /c, with a window
      await settle()
      expect(about(), open).toBe(0)
      cleanup()
    }
  })

  it('the Explorer lets the server say where a changed recording ends', async () => {
    at('/classic/bag/1?topic=%2Fa')
    await settle()
    const type = (value: string) => fireEvent.change(screen.getByLabelText('Time (sec)'), { target: { value } })
    fireEvent.click(screen.getAllByRole('button', { name: /Add bookmark/ })[0])
    type('9')
    expect(screen.getByText('Type a time from 0 to 2.000 s.')).toBeTruthy()
    file = '2'; changed = true
    await back()
    expect(screen.queryByText(/^Type a time/)).toBeNull()
  })

  it('the Explorer opens the next topic from its start', async () => {
    at('/classic/bag/1?topic=%2Fa&start=0&end=1')
    await settle()
    file = '2'; topics = ['/b']
    await back()
    fireEvent.click(screen.getByRole('button', { name: /^\/b x/ }))
    await settle()
    expect(vi.mocked(api.getTopicSeries).mock.lastCall!.slice(1)).toEqual(['/b', { maxPoints: 2000, startSec: undefined, endSec: undefined }])
  })

  it('the Health page shows the new file’s report', async () => {
    at('/classic/bag/1/health')
    await settle()
    expect(screen.getByText('51/100')).toBeTruthy()
    file = '2'
    await back()
    expect(screen.getByText('52/100')).toBeTruthy()
    const shown = () => [screen.queryByText(/^5.\/100/)?.textContent, screen.queryByRole('alert')?.textContent]
    vi.mocked(api.getBagHealth).mockRejectedValue(new ApiError(503, 'The index is busy.', ''))
    file = '3'
    await back()
    expect(shown()).toEqual(['52/100', undefined])
    vi.mocked(api.getBagHealth).mockRejectedValue(new ApiError(422, 'It was cut off.', ''))
    await back()
    expect(shown()).toEqual([undefined, expect.stringContaining('It was cut off.')])
    // Would catch: the reason still there once the copy is done.
    vi.mocked(api.getBagHealth).mockImplementation(async () => answers.getBagHealth() as never)
    file = '4'
    await back()
    expect(shown()).toEqual(['54/100', undefined])
  })

  it('Compare runs overlays the new file, with the offsets that were typed', async () => {
    at('/classic/compare')
    await settle()
    for (const name of ['a.mcap', 'b.mcap']) fireEvent.click(screen.getByRole('button', { name }))
    fireEvent.change(screen.getByLabelText('Topic'), { target: { value: '/a' } })
    await settle()
    fireEvent.change(screen.getByLabelText('Offset of b in seconds'), { target: { value: '0.4' } })
    since()
    file = '2'
    await back()
    expect(since()).toEqual(expect.arrayContaining(['compareTopicSeries', 'getTopicStats']))
    expect((screen.getByLabelText('Offset of b in seconds') as HTMLInputElement).value).toBe('0.4')
  })

  it('the notebook asks again which topics have no decoder', async () => {
    at('/n/nb-bag-1')
    await settle()
    expect(screen.queryByText(/can't be decoded/)).toBeNull()
    file = '2'; changed = true
    await back()
    expect(screen.getByText("1 topic can't be decoded")).toBeTruthy()
  })

  it('the notebook’s cells stay, and read the new file', async () => {
    at('/n/nb-bag-1')
    await settle()
    const command = screen.getByLabelText('Command')
    fireEvent.change(command, { target: { value: 'bf["/a"].query("pl.col(\'data\')")' } })
    fireEvent.keyDown(command, { key: 'Enter' })
    await settle()
    const box = screen.getByLabelText('Polars expression') as HTMLTextAreaElement
    fireEvent.change(box, { target: { value: 'pl.col(' } })
    file = '2'; changed = true
    await back()
    expect(screen.getByLabelText('Polars expression')).toBe(box)
    expect(box.value).toBe('pl.col(')
    expect(screen.getAllByText('result 2').length).toBeGreaterThan(0)
  })

  it('the notebook knows of a new file under any bag of a compare cell', async () => {
    // Would catch: the overlay of a recording that was replaced, until a reload.
    let other = '1'
    const both = () => [bag(), { ...bag(), id: 2, path: '/b.mcap', label: 'b.mcap', file: other }]
    vi.mocked(api.listBags).mockImplementation(async () => both())
    vi.mocked(api.getBag).mockImplementation(async id => both().find(b => b.id === id)!)
    at('/n/nb-bag-1')
    await settle()
    const command = screen.getByLabelText('Command')
    fireEvent.change(command, { target: { value: 'compare' } })
    fireEvent.keyDown(command, { key: 'Enter' })
    await settle()
    expect(vi.mocked(api.compareTopicSeries)).toHaveBeenCalledTimes(1)
    await back()
    expect(vi.mocked(api.compareTopicSeries)).toHaveBeenCalledTimes(1)
    other = '2'
    await back()
    expect(vi.mocked(api.compareTopicSeries)).toHaveBeenCalledTimes(2)
  })
})
