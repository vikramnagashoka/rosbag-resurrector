// The two Library pages (classic and notebook) scan, list and remove bags
// the same way. The API is stubbed at the module boundary.

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { api, ApiError, type Bag, type ScanJob } from './api'
import { ErrorToastProvider } from './ErrorToast'
import NotebookLibrary from './notebook/pages/LibraryPage'
import ClassicLibrary from './pages/Library'

function bag(id: number, more: Partial<Bag> = {}): Bag {
  return {
    id, path: `/data/run_${id}.mcap`, duration_sec: 10, size_bytes: 1000, message_count: 10,
    health_score: 95, topics: [], tags: [], ...more,
  }
}

const job = (more: Partial<ScanJob>): ScanJob => ({
  id: 'j1', status: 'running', progress: 0, message: '', result: null, error: null, ...more,
})

describe.each([
  ['classic', ClassicLibrary, 'Scan'],
  ['notebook', NotebookLibrary, 'Scan folder'],
])('%s Library', (name, Page, scanButton) => {
  beforeEach(() => {
    vi.spyOn(api, 'getCapabilities').mockRejectedValue(new Error('not needed here'))
    vi.spyOn(api, 'listScanJobs').mockResolvedValue({ jobs: [] })
    vi.spyOn(api, 'listBags').mockResolvedValue([bag(1)])
  })

  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
  })

  const open = (address = '/') => render(
    <MemoryRouter initialEntries={[address]}><ErrorToastProvider><Page /></ErrorToastProvider></MemoryRouter>)

  // The notebook's Library has a second one: how many bags are listed.
  const scanLine = () => screen.getAllByRole('status')[0]

  async function scan(path: string) {
    await screen.findByText('run_1.mcap')
    if (name === 'classic') fireEvent.click(screen.getByRole('button', { name: '+ Scan folder' }))
    fireEvent.change(screen.getByPlaceholderText(/^\/path\/to\/bags/), { target: { value: path } })
    fireEvent.click(screen.getByRole('button', { name: scanButton }))
  }

  it('says which bag a scan is on, stops it, and counts what it did', async () => {
    // Would catch: "Scanning…" for minutes with no way to stop, and a
    // stopped scan that doesn't say what's in the library now.
    vi.spyOn(api, 'startScan').mockResolvedValue({ job_id: 'j1' })
    let status = job({ progress: 0.25, message: 'Reading 2 of 4: run_2.mcap' })
    vi.spyOn(api, 'getScanJob').mockImplementation(async () => status)
    const cancel = vi.spyOn(api, 'cancelJob').mockImplementation(async () => {
      status = job({
        status: 'cancelled',
        result: { scanned: 2, indexed: 1, total: 4, errors: [{ file: '/d/bad.mcap', name: 'bad.mcap', error: 'the file is empty', kind: 'unknown' }] },
      })
      return { cancelled: true }
    })
    open()
    await scan('/d')
    expect(await screen.findByText('Reading 2 of 4: run_2.mcap')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Stop' }))
    expect(await screen.findByText('Stopping after this bag. Reading 2 of 4: run_2.mcap')).toBeInTheDocument()
    await waitFor(() => expect(scanLine())
      .toHaveTextContent('Stopped. Indexed 1 of 4 bags. One couldn’t be read:'))
    expect(screen.getByRole('listitem')).toHaveTextContent('bad.mcap: the file is empty')
    expect(cancel).toHaveBeenCalledWith('j1')
    expect(api.listBags).toHaveBeenCalledTimes(2)  // the bags it did index
  })

  it('picks up a scan that was running when the page was left', async () => {
    // Would catch: coming back to a page with no sign of the scan it started.
    vi.mocked(api.listScanJobs).mockResolvedValue({ jobs: [job({ id: 'j0', status: 'succeeded' }), job({})] })
    vi.spyOn(api, 'getScanJob').mockResolvedValue(job({ message: 'Reading 3 of 9: run_3.mcap' }))
    open()
    expect(await screen.findByText('Reading 3 of 9: run_3.mcap')).toBeInTheDocument()
    expect(api.getScanJob).toHaveBeenCalledWith('j1')
  })

  it('shows the bags as they come in, and keeps the search that is on', async () => {
    // Would catch: "No indexed bags yet" until the last of 56 bags was read.
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      vi.spyOn(api, 'startScan').mockResolvedValue({ job_id: 'j1' })
      let n = 1
      vi.spyOn(api, 'getScanJob').mockImplementation(async () => job({ progress: n++ / 100, message: `Reading ${n} of 100: x` }))
      open()
      await scan('/d')
      vi.mocked(api.listBags).mockResolvedValue([bag(1), bag(2)])
      await vi.advanceTimersByTimeAsync(3000)
      expect(await screen.findByText('run_2.mcap')).toBeInTheDocument()
      expect(screen.getByRole('button', { name: 'Stop' })).toBeInTheDocument()
      expect(vi.mocked(api.listBags).mock.calls.length).toBeLessThan(4)   // not at every poll
    } finally {
      vi.useRealTimers()
    }
  })

  it('keeps why a scan did not start on the page', async () => {
    vi.spyOn(api, 'startScan').mockRejectedValue(new ApiError(400, { detail: "There's no file or folder at /nope." }, ''))
    open()
    await scan('/nope')
    await waitFor(() => expect(scanLine()).toHaveTextContent("There's no file or folder at /nope."))
    expect(screen.queryByRole('button', { name: 'Stop' })).toBeNull()
  })

  it('doesn’t show an old score for a bag that changed since its scan', async () => {
    // Would catch: a green 93 for a file that was recorded again.
    vi.mocked(api.listBags).mockResolvedValueOnce([bag(1, { health_score: 93, changed: true }), bag(2, { health_score: 71 })])
    open()
    expect(await screen.findByText(/^changed/i)).toBeInTheDocument()
    expect(screen.getByText(/71/)).toBeInTheDocument()
    expect(screen.queryByText(/93/)).toBeNull()
  })

  it('marks a bag whose file is gone and removes it when told to', async () => {
    // Would catch: a dead entry that looks like the others and stays for good,
    // and two run.mcap that look the same.
    vi.mocked(api.listBags).mockResolvedValueOnce([
      bag(1), bag(2, { path: '/a/run.mcap', label: 'a/run.mcap' }),
      bag(3, { path: '/b/run.mcap', label: 'b/run.mcap', missing: true }),
    ])
    const remove = vi.spyOn(api, 'removeBag').mockResolvedValue({ removed: '/b/run.mcap' })
    const ask = vi.spyOn(window, 'confirm').mockReturnValue(false)
    open()
    expect(await screen.findByText('a/run.mcap')).toBeInTheDocument()
    expect(screen.getByText(/scan the folder it.s in now/)).toHaveTextContent('/b/run.mcap')
    const button = screen.getByRole('button', { name: /^Remove/ })  // the others have none
    expect(button).toHaveAccessibleName('Remove b/run.mcap from the library')
    fireEvent.click(button)
    expect(ask.mock.calls[0][0]).toBe(
      'Remove b/run.mcap from the library? Its tags and notes are deleted too; its notebook comes back if you scan it again. No file is touched.')
    expect(remove).not.toHaveBeenCalled()
    ask.mockReturnValue(true)
    fireEvent.click(button)
    await waitFor(() => expect(screen.queryByText('b/run.mcap')).toBeNull())
    expect(remove).toHaveBeenCalledWith(3)
  })

  it('opens on the search in its address', async () => {
    // Would catch: Back from a bag listing the whole library again.
    open('/?search=topic%3A%2Fimu')
    expect(await screen.findByText('run_1.mcap')).toBeInTheDocument()
    expect(vi.mocked(api.listBags).mock.calls).toEqual([[{ search: 'topic:/imu' }]])
    expect(screen.getByDisplayValue('topic:/imu')).toBeInTheDocument()
  })

  it('keeps the list beside a search that can’t be read', async () => {
    // Would catch: "No bags match" or an empty page for a typo in a filter.
    open()
    await screen.findByText('run_1.mcap')
    vi.mocked(api.listBags).mockRejectedValue(new ApiError(400, { detail: 'health: takes a number, such as health:>80.' }, ''))
    const box = screen.getByPlaceholderText(/health:/)
    fireEvent.change(box, { target: { value: 'health:x' } })
    fireEvent.submit(box.closest('form')!)
    expect(await screen.findByText(/health: takes a number, such as health:>80\./)).toBeInTheDocument()
    expect(screen.queryByText(/Couldn’t read the library/)).toBeNull()
    expect(screen.getByText('run_1.mcap')).toBeInTheDocument()
  })

  it('says that the library can’t be read, and has it once it can', async () => {
    vi.mocked(api.listBags).mockRejectedValue(new ApiError(503, { detail: 'The index is open in Python (PID 4242).' }, ''))
    open()
    expect(await screen.findByText(/Couldn’t read the library\. The index is open in Python/)).toBeInTheDocument()
    vi.mocked(api.listBags).mockResolvedValue([bag(1), bag(2)])
    fireEvent.focus(window)
    expect(await screen.findByText('run_2.mcap')).toBeInTheDocument()
    expect(screen.queryByText(/Couldn’t read the library/)).toBeNull()
  })
})
