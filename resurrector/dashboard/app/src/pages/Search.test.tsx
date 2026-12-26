import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, expect, it, vi } from 'vitest'
import { api } from '../api'
import Search from './Search'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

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

it('says which results are of a file that is gone or was replaced', async () => {
  // Would catch: a broken picture with nothing to say why, and the frame of
  // another recording under a match for the old one.
  vi.spyOn(api, 'getSearchIndexStatus').mockResolvedValue({ vision_available: true, indexed_bags: [{ bag_id: 1, path: '/a', frames: 3 }], unindexed_bags: [] } as any)
  vi.spyOn(api, 'getCapabilities').mockResolvedValue({} as any)
  const [hit] = hits('/data/run.mcap').results
  vi.spyOn(api, 'searchFrames').mockResolvedValue({ mode: 'frames', total: 3, results: [
    hit, { ...hit, bag_id: 2, bag_name: 'gone', bag_path: '/data/gone.mcap', missing: true }, { ...hit, bag_id: 3, bag_name: 'new', changed: true },
  ] } as any)
  const { container } = render(<MemoryRouter><Search /></MemoryRouter>)
  const box = screen.getByLabelText('What to look for') as HTMLInputElement
  await vi.waitFor(() => expect(box.disabled).toBe(false))
  fireEvent.change(box, { target: { value: 'red' } })
  fireEvent.submit(box.form!)
  expect(await screen.findByText('File missing')).toBeTruthy()
  expect(screen.getByText("It isn't at /data/gone.mcap any more")).toBeTruthy()
  expect(screen.getByText('Changed since its frames were indexed')).toBeTruthy()
  expect(container.querySelectorAll('img')).toHaveLength(2)
})
