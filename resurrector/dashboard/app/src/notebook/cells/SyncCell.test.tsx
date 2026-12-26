// The sync cell's requests while the cursor moves over the plot above it.

import React from 'react'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { api, type SyncedDataResponse } from '../../api'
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

it('takes a method, an anchor and a tolerance, and says why a mistyped one isn’t taken', async () => {
  const patch = vi.fn()
  vi.spyOn(api, 'getSyncedData').mockResolvedValue({ topics: [], method: '', total: 1, first_row: 0, columns: ['a__x'],
    exact: {}, notes: [], data: [{ a__x: 1 }], t_sec: [0] } as unknown as SyncedDataResponse)
  render(<SyncCell bagId={1} topics={['/a', '/b']} choices={[]} anchor="/a" toleranceMs={20}
    messageCountFor={() => 1} onPatch={patch} />)
  await act(async () => {})
  const tolerance = screen.getByLabelText('Tolerance (ms)') as HTMLInputElement
  const type = (value: string) => { fireEvent.change(tolerance, { target: { value } }); fireEvent.blur(tolerance) }
  fireEvent.change(screen.getByLabelText('Method'), { target: { value: 'interpolate' } })
  fireEvent.change(screen.getByLabelText('Anchor'), { target: { value: '' } })
  type('7.5')
  type('')
  expect(patch.mock.calls.map(([change]) => change)).toEqual(
    [{ method: 'interpolate' }, { anchor: undefined }, { toleranceMs: 7.5 }, { toleranceMs: undefined }])
  // Would catch: 2O and Enter leaving an empty field, with rows matched within another tolerance.
  expect(screen.getByRole('table')).toBeTruthy()
  for (const wrong of ['2O', '-1', 'Infinity']) {
    type(wrong)
    expect(tolerance.value).toBe(wrong)
    expect(tolerance).toHaveAccessibleDescription(/must be a number of milliseconds/)
    expect(screen.queryByRole('table')).toBeNull()
  }
  expect(patch).toHaveBeenCalledTimes(4)
  type('20')
  expect(tolerance).toBeValid()
  expect(screen.getByRole('table')).toBeTruthy()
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
