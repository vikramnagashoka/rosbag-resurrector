import { act, fireEvent, render, screen } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { expect, it, vi } from 'vitest'
import { api } from '../api'
import Search from './Search'

const hits = (path: string) => ({ mode: 'frames', total: 1, results: [{
  bag_id: 1, bag_path: path, bag_name: path, topic: '/cam', thumbnail_url: '/x', similarity: 0.3, frame_index: 2, offset_sec: 1,
  timestamp_sec: 0,
}] })

it('runs the last query typed, and asks again whether there is an index', async () => {
  // Would catch: Enter during a search dropped, with the first query's
  // pictures under the second one's words; and a page that still says to run
  // index-frames after it ran.
  const status = { vision_available: true, indexed_bags: [] as object[], unindexed_bags: [] }
  vi.spyOn(api, 'getSearchIndexStatus').mockImplementation(async () => ({ ...status }) as any)
  vi.spyOn(api, 'getCapabilities').mockResolvedValue({} as any)
  const answers: Record<string, (r: any) => void> = {}
  const search = vi.spyOn(api, 'searchFrames').mockImplementation(q => new Promise(done => { answers[q] = done }) as any)
  render(<MemoryRouter><Search /></MemoryRouter>)
  const box = screen.getByLabelText('What to look for') as HTMLInputElement
  await vi.waitFor(() => expect(box.disabled).toBe(true))
  status.indexed_bags = [{ bag_id: 1, path: '/a.mcap', frames: 3 }]
  fireEvent.focus(window)
  await vi.waitFor(() => expect(box.disabled).toBe(false))

  const send = (query: string) => {
    fireEvent.change(box, { target: { value: query } })
    fireEvent.submit(box.form!)
  }
  send('blue')
  fireEvent.submit(box.form!)
  expect(search.mock.calls.map(([q]) => q)).toEqual(['blue'])
  send('green')
  expect(search.mock.calls.map(([q]) => q)).toEqual(['blue', 'green'])
  await act(async () => { answers.blue(hits('/blue.mcap')) })
  expect(screen.queryByText(/matching frame/)).toBeNull()
  await act(async () => { answers.green(hits('/green.mcap')) })
  expect(screen.getByText(/1 matching frame for “green”/)).toBeTruthy()
})
