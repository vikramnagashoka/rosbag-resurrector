// The classic Explorer's Sync tab: what it asks the server for.

import React from 'react'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { api, type SyncedDataResponse } from '../api'
import { BagFile } from '../lib/bagFile'
import { HeldView } from '../lib/useKept'
import SyncView from './SyncView'

const none = { topics: [], method: '', total: 0, first_row: 0, columns: ['timestamp_ns'], data: [], t_sec: [], exact: {}, notes: [] }
beforeEach(() => { vi.spyOn(api, 'getSyncedData').mockResolvedValue(none as unknown as SyncedDataResponse) })
afterEach(() => { cleanup(); vi.restoreAllMocks() })

const field = (name: string) => screen.getByLabelText(name) as HTMLInputElement
const set = (name: string, value: string) => fireEvent.change(field(name), { target: { value } })
const run = async () => { await act(async () => { fireEvent.click(screen.getByText('Synchronize')) }) }
const asked = () => {
  const [, topics, method, tolerance, , , , anchor] = vi.mocked(api.getSyncedData).mock.lastCall!
  return [topics, method, tolerance, anchor]
}

// Would catch: a Sync tab with a method only, a mistyped tolerance that goes
// out as the default, and an anchor that isn't one of the topics.
it('aligns with the tolerance and anchor you set, and leaves what is empty to the server', async () => {
  render(<SyncView bagId={1} availableTopics={['/a', '/b', '/c']} />)
  for (const name of ['/a', '/b', '/c']) fireEvent.click(field(name))
  await run()
  expect(asked()).toEqual([['/a', '/b', '/c'], 'nearest', undefined, undefined])
  expect(screen.getByText('No rows: these topics have no messages.')).toBeTruthy()

  set('Method', 'interpolate')
  set('Tolerance (ms)', '20')
  set('Anchor', '/c')
  vi.mocked(api.getSyncedData).mockResolvedValueOnce({ ...none, anchor: '/c' } as unknown as SyncedDataResponse)
  await run()
  expect(asked()).toEqual([['/a', '/b', '/c'], 'interpolate', 20, '/c'])
  expect(screen.getByText(/^\/c has no messages.*Choose another anchor/)).toBeTruthy()

  set('Tolerance (ms)', 'no limit')
  await run()
  expect(asked()[2]).toBe('no limit')
  set('Tolerance (ms)', '20')

  fireEvent.click(field('/c'))
  expect(field('Anchor').value).toBe('')
  await run()
  expect(asked()).toEqual([['/a', '/b'], 'interpolate', 20, undefined])

  set('Tolerance (ms)', '2O')
  expect(screen.getByText('Synchronize')).toBeDisabled()
  expect(field('Tolerance (ms)')).toHaveAccessibleDescription(/must be a number of milliseconds/)
})

// Would catch: rows matched within 50 ms under a field that says 20.
it('shows no rows of other settings than those on screen', async () => {
  vi.mocked(api.getSyncedData).mockResolvedValue({ ...none, total: 1, data: [{ timestamp_ns: 1 }], t_sec: [0] } as unknown as SyncedDataResponse)
  render(<SyncView bagId={1} availableTopics={['/a', '/b', '/c']} />)
  const says = (text: RegExp) => screen.queryByText(text) !== null
  expect(says(/needs at least two topics/)).toBe(true)
  for (const name of ['/b', '/a']) fireEvent.click(field(name))
  await run()
  expect(asked()[0]).toEqual(['/a', '/b'])   // in the order of the list
  const changes: [() => void, () => void][] = [
    [() => set('Tolerance (ms)', '20'), () => set('Tolerance (ms)', '')],
    [() => set('Method', 'interpolate'), () => set('Method', 'nearest')],
    [() => set('Anchor', '/a'), () => set('Anchor', '')],
    [() => fireEvent.click(field('/c')), () => fireEvent.click(field('/c'))],
  ]
  for (const [change, back] of changes) {
    expect([screen.queryByRole('table') !== null, says(/settings changed/)]).toEqual([true, false])
    change()
    expect([screen.queryByRole('table') !== null, says(/settings changed/)]).toEqual([false, true])
    back()
  }
  set('Tolerance (ms)', '2O')   // the field says why there is nothing to press
  expect([screen.queryByRole('table'), says(/settings changed/)]).toEqual([null, false])
  set('Tolerance (ms)', '')
  fireEvent.click(field('/a'))
  expect([screen.queryByRole('table'), says(/needs at least two topics/)]).toEqual([null, true])
  fireEvent.click(field('/a'))
  expect(screen.getByRole('table')).toBeTruthy()

  vi.mocked(api.getSyncedData).mockRejectedValue(new Error('no such luck'))
  await run()
  expect(screen.getByRole('alert')).toHaveTextContent('no such luck')
  set('Tolerance (ms)', '20')
  expect(screen.queryByRole('alert')).toBeNull()
})

it('keeps its rows until those of a new file are here, unless that file lacks one of the topics', async () => {
  // Would catch: the rows aligned to /c under /a and /b alone.
  const rows = { ...none, total: 1, data: [{ timestamp_ns: 1 }], t_sec: [0] } as unknown as SyncedDataResponse
  vi.mocked(api.getSyncedData).mockResolvedValue(rows)
  const tab = (file: string, topics: string[]) => (
    <BagFile.Provider value={file}><SyncView bagId={1} availableTopics={topics} /></BagFile.Provider>)
  const { rerender } = render(tab('1', ['/a', '/b', '/c']))
  for (const name of ['/a', '/b', '/c']) fireEvent.click(field(name))
  set('Anchor', '/c')
  await run()
  for (const [file, topics, anchor, stay] of [['2', ['/a', '/b', '/c'], '/c', true], ['3', ['/a', '/b'], undefined, false]] as const) {
    let answer = (_: SyncedDataResponse) => {}
    vi.mocked(api.getSyncedData).mockImplementationOnce(() => new Promise(resolve => { answer = resolve }))
    await act(async () => rerender(tab(file, [...topics])))
    expect([asked()[0], asked()[3], screen.queryByRole('table') !== null]).toEqual([topics, anchor, stay])
    await act(async () => answer(rows))
    expect(screen.getByRole('table')).toBeTruthy()
  }
})

it('comes back with the settings it had', () => {
  const view: Record<string, unknown> = {}
  const tab = () => (
    <HeldView.Provider value={{ view, keep: (name, value) => { view[name] = value } }}>
      <SyncView bagId={1} availableTopics={['/a', '/b']} />
    </HeldView.Provider>
  )
  render(tab())
  for (const name of ['/a', '/b']) fireEvent.click(field(name))
  set('Method', 'sample_and_hold'); set('Tolerance (ms)', '5'); set('Anchor', '/b')
  cleanup()
  render(tab())
  expect(['Method', 'Tolerance (ms)', 'Anchor'].map(name => field(name).value)).toEqual(['sample_and_hold', '5', '/b'])
})
