// The classic Explorer's Sync tab: what it asks the server for.

import React from 'react'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { api, type SyncedDataResponse } from '../api'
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
  await run()
  expect(asked()).toEqual([['/a', '/b', '/c'], 'interpolate', 20, '/c'])
  expect(screen.getByText(/^\/c has no messages.*Choose another anchor/)).toBeTruthy()

  fireEvent.click(field('/c'))
  expect(field('Anchor').value).toBe('')
  await run()
  expect(asked()).toEqual([['/a', '/b'], 'interpolate', 20, undefined])

  set('Tolerance (ms)', '2O')
  expect(screen.getByText('Synchronize')).toBeDisabled()
  expect(field('Tolerance (ms)')).toHaveAccessibleDescription(/must be a number of milliseconds/)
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
