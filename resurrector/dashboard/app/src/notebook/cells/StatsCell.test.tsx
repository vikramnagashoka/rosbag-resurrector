import React from 'react'
import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { api, type TopicStatsResponse } from '../../api'
import StatsCell from './StatsCell'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

it('shows the ends of huge integers as they were recorded', async () => {
  // Would catch: 4611686018427388000 for a lowest value of 4611686018427387904.
  vi.spyOn(api, 'getTopicStats').mockResolvedValue({
    topic: '/id', messages: 2, first_sec: 0, last_sec: 1, left_out: {},
    fields: [{
      name: 'data', count: 2, missing: 0, infinite: 0, min: 2 ** 62, mean: 2 ** 62, max: 2 ** 62, std: 0.5,
      exact: { min: '4611686018427387904', max: '4611686018427387905' },
    }],
  } as TopicStatsResponse)
  render(<StatsCell bagId={1} topic="/id" />)
  expect(await screen.findByText('4611686018427387904')).toBeTruthy()
  expect(screen.getByText('4611686018427387905')).toBeTruthy()
})
