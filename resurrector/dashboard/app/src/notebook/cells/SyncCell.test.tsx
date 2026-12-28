// The sync cell's requests while the cursor moves over the plot above it.

import React from 'react'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { api, type SyncedDataResponse } from '../../api'
import { cellCommand, type Cell } from '../types'
import SyncCell from './SyncCell'

beforeEach(() => { vi.useFakeTimers() })
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks() })

it('explains an empty anchor and keeps the selection when a different topic is removed', () => {
  const getRows = vi.spyOn(api, 'getSyncedData')
  const patch = vi.fn()
  render(<SyncCell bagId={1} topics={['/a', '/b', '/c']} choices={[]} anchor="/a"
    messageCountFor={topic => topic === '/a' ? 0 : 1} onPatch={patch} />)
  expect(screen.getByText(/Choose another anchor/).textContent).toContain('/a')
  expect(getRows).not.toHaveBeenCalled()
  fireEvent.click(screen.getByLabelText('Leave out /b'))
  expect(patch).toHaveBeenCalledWith({ topics: ['/a', '/c'], anchor: '/a' })
})

const ROW = { topics: [], method: '', total: 1, first_row: 0, columns: ['a__x'],
  exact: {}, notes: [], data: [{ a__x: 1 }], t_sec: [0] } as unknown as SyncedDataResponse

// The cell in a notebook that keeps what it changes, as the page does.
function Kept({ start }: { start: Partial<Cell> }) {
  const [cell, setCell] = React.useState({ topics: ['/a', '/b', '/c'], ...start })
  kept = cell
  React.useLayoutEffect(() => { painted.push(shown()) }, [cell])   // what is there first, before any effect has run
  return <SyncCell bagId={1} choices={['/a', '/b', '/c']} messageCountFor={() => 1} {...cell}
    onPatch={change => setCell(now => ({ ...now, ...change }))} />
}
let kept: Partial<Cell>
let painted: boolean[][] = []
const field = (name: string) => screen.getByLabelText(name) as HTMLInputElement
const change = (name: string, value: string) => act(async () => { fireEvent.change(field(name), { target: { value } }) })
const enter = () => act(async () => { fireEvent.keyDown(field('Tolerance (ms)'), { key: 'Enter' }) })
const shown = () => [screen.queryByRole('table') !== null, screen.queryByText(/^The settings changed\./) !== null]
const [ROWS, PRESS_ENTER, NEITHER] = [[true, false], [false, true], [false, false]]

it('shows rows only under the settings that made them, and keeps what is typed over a reload', async () => {
  // Would catch: 50 typed over 3 with the rows of 3 under it, 2O with the
  // header still at 3, and both gone after a reload with the old rows back.
  const getRows = vi.spyOn(api, 'getSyncedData').mockResolvedValue(ROW)
  const asked = () => { const [, topics, method, tolerance, , , , anchor] = getRows.mock.lastCall!; return [topics, method, tolerance, anchor] }
  const command = () => cellCommand({ id: 'c', type: 'sync', ...kept } as Cell)
  let page = render(<Kept start={{ toleranceMs: 3 }} />)
  const reload = async () => {
    page.unmount()
    page = render(<Kept start={JSON.parse(JSON.stringify(kept))} />)
    await act(async () => {})
  }
  await act(async () => {})
  expect(shown()).toEqual(ROWS)

  for (const [typed, state, says] of [['50', PRESS_ENTER, 'tolerance_ms=50'], ['2O', NEITHER, 'tolerance_ms=…'], ['-1', NEITHER, 'tolerance_ms=…'],
    ['No limit', PRESS_ENTER, 'tolerance_ms="no limit"'], ['3.0', ROWS, 'tolerance_ms=3']] as const) {
    await change('Tolerance (ms)', typed)
    for (const again of [async () => {}, reload]) {
      await again()
      expect([typed, field('Tolerance (ms)').value, shown()]).toEqual([typed, typed, state])
      expect(command()).toContain(says)
    }
    if (state === NEITHER) {
      await enter()   // it stays, with the reason
      expect([field('Tolerance (ms)').value, shown()]).toEqual([typed, NEITHER])
      expect(field('Tolerance (ms)')).toHaveAccessibleDescription(/must be a number of milliseconds/)
    }
  }
  expect(getRows.mock.calls.map(call => call[3]).every(tolerance => tolerance === 3)).toBe(true)

  for (const [typed, sent] of [['50', 50], ['no limit', 'no limit'], ['Infinity', 'no limit'], ['0', 0], ['', undefined]] as const) {
    await change('Tolerance (ms)', typed)
    const same = kept.toleranceMs === sent
    painted = []
    await enter()
    expect([shown(), asked()[2], kept.toleranceMs, kept.toleranceTyped]).toEqual([ROWS, sent, sent, undefined])
    expect(painted).toEqual([same ? ROWS : NEITHER])   // not the last rows, for a moment
  }
})

it('clears the rows as soon as the method, anchor or topics change', async () => {
  // Would catch: the last table under the new settings until the server answers.
  const getRows = vi.spyOn(api, 'getSyncedData').mockResolvedValue(ROW)
  render(<Kept start={{ topics: ['/a', '/b'] }} />)
  const changes: [() => Promise<void>, unknown[]][] = [
    [() => change('Method', 'interpolate'), [['/a', '/b'], 'interpolate', undefined, undefined]],
    [() => change('Anchor', '/a'), [['/a', '/b'], 'interpolate', undefined, '/a']],
    [() => change('Add a topic', '/c'), [['/a', '/b', '/c'], 'interpolate', undefined, '/a']],
    // /a isn't aligned any more, so it can't be the anchor.
    [() => act(async () => { fireEvent.click(field('Leave out /a')) }), [['/b', '/c'], 'interpolate', undefined, undefined]],
  ]
  for (const [make, sent] of changes) {
    await act(async () => {})
    expect(shown()).toEqual(ROWS)
    let answer = (_: SyncedDataResponse) => {}
    getRows.mockImplementationOnce(() => new Promise(resolve => { answer = resolve }))
    painted = []
    await make()
    expect(painted).toEqual([NEITHER])
    const [, topics, method, tolerance, , , , anchor] = getRows.mock.lastCall!
    expect([topics, method, tolerance, anchor]).toEqual(sent)
    expect(shown()).toEqual(NEITHER)
    expect(screen.getByText(/^Aligning /)).toBeTruthy()
    await act(async () => answer(ROW))
  }
})

it('gives up on the rows it no longer needs', async () => {
  // Would catch: a request for every place the cursor rested, each one
  // running to its end on the server and the table jumping through them all.
  const asked: { around?: number; signal: AbortSignal; answer: (first: number) => Promise<void> }[] = []
  vi.spyOn(api, 'getSyncedData').mockImplementation((_bag, topics, method, _tolerance, limit, around, signal) =>
    new Promise(resolve => asked.push({
      around, signal: signal!,
      answer: first => act(async () => resolve({
        topics, method, total: 1000, first_row: first, columns: ['timestamp_ns'], exact: {}, notes: [],
        data: Array.from({ length: limit! }, (_, i) => ({ timestamp_ns: first + i })),
        t_sec: Array.from({ length: limit! }, (_, i) => first + i),
      } as unknown as SyncedDataResponse)),
    })))
  const cell = (cursor: number, method = 'nearest') => (
    <SyncCell bagId={1} topics={['/a', '/b']} choices={[]} messageCountFor={() => 1000} method={method} cursor={cursor} onPatch={() => {}} />)
  const wait = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })

  const { rerender } = render(cell(0))
  await asked[0].answer(0)
  for (const sec of [200, 300, 400]) { rerender(cell(sec)); await wait(50) }
  expect(asked.length).toBe(1)                     // on its way
  await wait(200)
  rerender(cell(700))
  await wait(250)
  expect(asked.map(a => a.around)).toEqual([undefined, 400, 700])
  expect(asked.slice(1).map(a => a.signal.aborted)).toEqual([true, false])
  await asked[1].answer(375)                       // overtaken: not shown
  expect(screen.getByText(/of 1,000/).textContent).not.toContain('376')
  await asked[2].answer(675)
  expect(screen.getByText(/of 1,000/).textContent).toContain('676')

  rerender(cell(700, 'interpolate'))               // another table: the old one's request goes too
  expect(asked[2].signal.aborted).toBe(true)
})
