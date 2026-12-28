// The Health page's per-topic scores: a topic that recorded nothing has no
// score to show.

import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { api, Bag } from '../api'
import { ErrorToastProvider } from '../ErrorToast'
import Health from './Health'

afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
})

// Catches a green 100/100 next to a topic with 0 messages.
const page = (
  <ErrorToastProvider>
    <MemoryRouter initialEntries={['/classic/bag/1/health']}>
      <Routes><Route path="/classic/bag/:id/health" element={<Health />} /></Routes>
    </MemoryRouter>
  </ErrorToastProvider>
)

beforeEach(() => {
  vi.spyOn(api, 'getBagAt').mockResolvedValue({ id: 1, path: '/data/run_1.mcap' } as Bag)
})

it('shows EMPTY instead of a score for a topic that recorded nothing', async () => {
  vi.spyOn(api, 'getBagHealth').mockResolvedValue({
    score: 97,
    issues: [{ check: 'topic_completeness', severity: 'info', message: 'Recorded no messages', topic: '/tf' }],
    recommendations: [],
    topic_scores: {
      '/imu/data': { score: 97, issue_count: 0, empty: false },
      '/tf': { score: 100, issue_count: 1, empty: true },
    },
  })
  render(page)
  const card = (await screen.findAllByText('/tf'))[0].closest('div')!
  expect(card.textContent).toBe('/tfEMPTY')
  // Which bag this is, on the page and in the browser's tab.
  expect(screen.getByText('run_1.mcap')).toBeTruthy()
  await waitFor(() => expect(document.title).toBe('Health of run_1.mcap · RosBag Resurrector'))
  expect(screen.queryByText('100/100')).toBeNull()
  expect(screen.getAllByText('97/100')).toHaveLength(2)
})

// Catches an issue's time shown as 1700000005.00s, the recorded epoch time.
it('gives the time of an issue from the start of the bag', async () => {
  vi.spyOn(api, 'getBagHealth').mockResolvedValue({
    score: 80,
    issues: [{
      check: 'message_gaps', severity: 'warning', message: 'Gap of 2.0s', topic: '/imu/data',
      start_time: 1_700_000_005, start_sec: 5,
    }],
    recommendations: [],
    topic_scores: {},
  })
  render(page)
  // Would also catch: a time that leads nowhere.
  expect((await screen.findByText('5.00s')).getAttribute('href')).toBe('/classic/bag/1?topic=%2Fimu%2Fdata&start=4.5&end=5.5')
  expect(screen.queryByText(/1700000005/)).toBeNull()
})

// Catches "Loading health report..." for ever when there's no such bag.
it('says why there is no report, with a way out and a retry', async () => {
  vi.spyOn(api, 'getBagAt').mockRejectedValueOnce(new Error("Bag 1 isn't in the index."))
  vi.spyOn(api, 'getBagHealth').mockResolvedValue({ score: 91, issues: [], recommendations: [], topic_scores: {} })
  render(page)
  expect((await screen.findByRole('alert')).textContent).toContain("Bag 1 isn't in the index.")
  expect(screen.getByRole('link', { name: 'Go to the Library' }).getAttribute('href')).toBe('/classic')
  fireEvent.click(screen.getByRole('button', { name: 'Try again' }))
  expect(await screen.findByText('91/100')).toBeTruthy()
})
