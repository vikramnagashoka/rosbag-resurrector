import { cleanup, fireEvent, render, screen } from '@testing-library/react'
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

  it('says when a gap happened', async () => {
    // Would catch: "Gap of 1505.0ms detected" with no time to go and look at.
    report({ score: 80, issues: [
      { check: 'time_gaps', severity: 'error', topic: '/imu', message: 'Gap of 1505.0ms detected', start_sec: 4 },
      { check: 'topic_completeness', severity: 'warning', topic: '/late', message: 'Topic starts 8.0s after bag start', start_sec: 0 },
    ] as unknown as HealthReport['issues'] })
    render(<HealthCell bagId={1} />)
    expect((await screen.findByText('/imu')).parentElement!.textContent).toBe('/imu — Gap of 1505.0ms detected, at 4.00s')
    expect(screen.getByText('/late').parentElement!.textContent).toBe('/late — Topic starts 8.0s after bag start')
  })

  it('says there are more issues than it shows, and shows them', async () => {
    // Would catch: a bag with 12 issues looking like one with 8.
    const issues = Array.from({ length: 12 }, (_, i) => ({ check: 'gap', severity: 'warning', topic: `/t${i}`, message: 'has a gap' }))
    report({ score: 60, issues: issues as unknown as HealthReport['issues'] })
    render(<HealthCell bagId={1} />)
    expect(await screen.findByText('/t7')).toBeTruthy()
    expect(screen.queryByText('/t11')).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Show all 12 issues' }))
    expect(screen.getByText('/t11')).toBeTruthy()
  })
})
