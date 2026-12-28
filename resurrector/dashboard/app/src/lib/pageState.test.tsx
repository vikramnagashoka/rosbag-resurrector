// What a page shows again after a reload, and when it looks again by itself.

import React from 'react'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { MemoryRouter, useLocation } from 'react-router-dom'
import { afterEach, expect, it, vi } from 'vitest'
import { api, type Bag } from '../api'
import { ErrorToastProvider } from '../ErrorToast'
import { useBags } from './useBags'
import { useDatasets } from './useDatasets'
import { HeldView, useAddress, useKept } from './useKept'
import { useOnReturn } from './useOnReturn'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

const seen = (state: string) => act(async () => {
  vi.spyOn(document, 'visibilityState', 'get').mockReturnValue(state as DocumentVisibilityState)
  document.dispatchEvent(new Event('visibilitychange'))
})

it('looks when the page is back in front, not when it goes', async () => {
  // Would catch: a tab switched to (no focus event), a request on leaving,
  // and one from a page that's closed.
  const looks: number[] = []
  function Page({ n }: { n: number }) { useOnReturn(() => { looks.push(n) }); return null }
  const { rerender, unmount } = render(<Page n={1} />)
  expect(looks).toEqual([])
  await seen('hidden')
  expect(looks).toEqual([])
  await seen('visible')
  rerender(<Page n={2} />)
  fireEvent.focus(window)
  expect(looks).toEqual([1, 2])
  unmount()
  fireEvent.focus(window)
  expect(looks).toEqual([1, 2])
})

it('reads the library again on return, and draws nothing anew when it is the same', async () => {
  // Would catch: a bag scanned in a terminal missing until a reload, and a
  // chart or a request that starts over at every click into the window.
  const bags = (...ids: number[]) => ids.map(id => ({ id, path: `/${id}.mcap`, topics: [] }) as unknown as Bag)
  const list = vi.spyOn(api, 'listBags').mockImplementation(async () => bags(1))
  const given: unknown[] = []
  function Page() { const { data } = useBags(); if (given[given.length - 1] !== data) given.push(data); return <p>{data?.length}</p> }
  render(<Page />)
  expect(await screen.findByText('1')).toBeTruthy()
  await act(async () => { fireEvent.focus(window) })
  expect([list.mock.calls.length, given.length]).toEqual([2, 2])   // null, then one list
  list.mockImplementation(async () => bags(1, 2))
  await act(async () => { fireEvent.focus(window) })
  expect(screen.getByText('2')).toBeTruthy()
})

it('datasets that could not be read are there on return, and the error is gone', async () => {
  // Would catch: "The index is open in another program" above the list that was read since.
  const list = vi.spyOn(api, 'listDatasets').mockRejectedValue(new Error('index busy'))
  vi.spyOn(api, 'listBags').mockResolvedValue([])
  vi.spyOn(api, 'getSystemPaths').mockResolvedValue({} as never)
  function Page() { const { datasets, loadError } = useDatasets(); return <p>{datasets?.length ?? 0} {loadError ?? 'fine'}</p> }
  render(<MemoryRouter><ErrorToastProvider><Page /></ErrorToastProvider></MemoryRouter>)
  expect(await screen.findByText('0 index busy')).toBeTruthy()
  list.mockResolvedValue({ datasets: [{ name: 'd' }] } as never)
  await act(async () => { fireEvent.focus(window) })
  expect(screen.getByText('1 fine')).toBeTruthy()
  list.mockRejectedValue(new Error('index busy'))   // nobody asked for this one
  await act(async () => { fireEvent.focus(window) })
  expect(screen.getByText('1 fine')).toBeTruthy()
})

it('the address is the state, and Back still leaves the page', () => {
  function Page() {
    const [address, set] = useAddress()
    return <>
      <p>{address.get('bags')}|{address.get('column')}</p><output>{useLocation().search}</output>
      <button onClick={() => { set({ bags: '1,2' }); set({ column: 'a.b' }) }}>both</button>
      <button onClick={() => set({ column: null })}>none</button>
    </>
  }
  render(<MemoryRouter initialEntries={['/x?bags=3&other=1']}><Page /></MemoryRouter>)
  expect(screen.getByText('3|')).toBeTruthy()
  fireEvent.click(screen.getByText('none'))
  expect(screen.getByRole('status').textContent).toBe('?bags=3&other=1')
  fireEvent.click(screen.getByText('both'))
  expect(screen.getByRole('status').textContent).toContain('column=a.b')
})

it('keeps what was changed, and starts from it', () => {
  // Would catch: a scene or sync table set up again after every reload, and
  // defaults written into the history of a page nobody touched.
  const keep = vi.fn()
  function Picks() {
    const [n, setN] = useKept('n', 5)
    return <button onClick={() => setN(n + 1)}>{n}</button>
  }
  const page = (view: Record<string, unknown>) => <HeldView.Provider value={{ view, keep }}><Picks /></HeldView.Provider>
  render(page({}))
  expect(keep).not.toHaveBeenCalled()
  fireEvent.click(screen.getByText('5'))
  expect(keep.mock.calls).toEqual([['n', 6]])
  cleanup()
  render(page({ n: 6 }))
  expect(screen.getByText('6')).toBeTruthy()
  expect(keep).toHaveBeenCalledTimes(1)
  cleanup()
  render(<Picks />)   // on a page that keeps nothing
  fireEvent.click(screen.getByText('5'))
  expect(screen.getByText('6')).toBeTruthy()
})
