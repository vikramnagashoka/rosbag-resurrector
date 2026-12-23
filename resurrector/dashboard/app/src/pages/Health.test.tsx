// The Health page's per-topic scores: a topic that recorded nothing has no
// score to show.

import { afterEach, expect, it, vi } from 'vitest'
import { cleanup, render, screen } from '@testing-library/react'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { api } from '../api'
import { ErrorToastProvider } from '../ErrorToast'
import Health from './Health'

afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
})

// Catches a green 100/100 next to a topic with 0 messages.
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
  render(
    <ErrorToastProvider>
      <MemoryRouter initialEntries={['/classic/bag/1/health']}>
        <Routes><Route path="/classic/bag/:id/health" element={<Health />} /></Routes>
      </MemoryRouter>
    </ErrorToastProvider>,
  )
  const card = (await screen.findAllByText('/tf'))[0].closest('div')!
  expect(card.textContent).toBe('/tfEMPTY')
  expect(screen.queryByText('100/100')).toBeNull()
  expect(screen.getAllByText('97/100')).toHaveLength(2)
})
