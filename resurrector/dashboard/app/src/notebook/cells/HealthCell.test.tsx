import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { api, type HealthReport } from '../../api'
import HealthCell from './HealthCell'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

const report = (fields: Partial<HealthReport>) => vi.spyOn(api, 'getBagHealth').mockResolvedValue({
  score: 0, issues: [], recommendations: [], topic_scores: {}, ...fields } as unknown as HealthReport)

describe('HealthCell', () => {
  it('a bag without messages has no score, not a score of 0', async () => {
    // Would catch: a red ring with 0 for a recording there was nothing to judge.
    report({ topic_scores: { '/imu': { score: 100, issue_count: 1, empty: true } } })
    render(<HealthCell bagId={1} />)
    expect((await screen.findByRole('img')).textContent).toBe('—')
    expect(screen.getByRole('img').getAttribute('aria-label')).toBe('Not scored: this bag has no messages')
  })

  it('a real 0 stays a 0', async () => {
    report({ topic_scores: { '/imu': { score: 0, issue_count: 1 }, '/gps': { score: 100, issue_count: 1, empty: true } } })
    render(<HealthCell bagId={1} />)
    expect((await screen.findByRole('img', { name: 'Health score 0 of 100' })).textContent).toBe('0')
  })
})
