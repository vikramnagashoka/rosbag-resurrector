// The value beside the cursor: the one recorded there, not a drawn low or high.

import React from 'react'
import { act, cleanup, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { api, type RecordedValue, type TopicSeriesResponse } from '../../api'
import PlotCell from './PlotCell'

beforeEach(() => { vi.useFakeTimers() })
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks() })

const series = (over: Partial<TopicSeriesResponse>) => vi.spyOn(api, 'getTopicSeries').mockResolvedValue({
  topic: '/sine', total: 60_000, downsampled: true, max_points: 800, first_sec: 0, last_sec: 600, reach_sec: 0.05,
  left_out: {}, text: [], damaged: [], file: '1', series: { data: { t: [0, 1, 2, 3, 600], v: [0, 0.9, -0.9, 0.8, 0.1] } }, ...over,
})
const wait = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })
const shown = () => document.querySelector('.nb-legend-val')!.textContent
const dot = () => document.querySelector('circle')

it('asks for the message at the cursor on a topic drawn by its lows and highs', async () => {
  // Would catch: 0.90 under a cursor at 1.4 s, where the bag holds 0.12.
  series({})
  const asked: { sec: number; signal: AbortSignal; answer: (r: RecordedValue) => void }[] = []
  vi.spyOn(api, 'getValueAt').mockImplementation((_bag, _topic, sec, signal) =>
    new Promise(answer => { asked.push({ sec, signal: signal!, answer }) }))
  const { rerender } = render(<PlotCell bagId={1} topic="/sine" cursor={1.2} />)
  await wait(20)
  rerender(<PlotCell bagId={1} topic="/sine" cursor={1.4} />)
  await wait(20)
  expect(asked).toEqual([])                      // still moving
  expect(shown()).toBe('…')                      // a drawn point's value isn't the cursor's
  expect(dot()!.getAttribute('cx')).toBe(String(1000 / 600))   // and its dot is at its own time

  await wait(60)
  expect(asked.map(a => a.sec)).toEqual([1.4])
  await act(async () => { asked[0].answer({ topic: '/sine', t_sec: 1.39, values: { data: 0.12 }, file: '1' }) })
  expect(shown()).toBe('0.1200')
  expect(Number(dot()!.getAttribute('cx'))).toBeCloseTo(1390 / 600)

  // Moved on before the answer: the request is given up and its answer dropped.
  rerender(<PlotCell bagId={1} topic="/sine" cursor={2.5} />)
  await wait(60)
  rerender(<PlotCell bagId={1} topic="/sine" cursor={2.6} />)
  expect(asked[1].signal.aborted).toBe(true)
  await act(async () => { asked[1].answer({ topic: '/sine', t_sec: 2.5, values: { data: 7 }, file: '1' }) })
  expect(shown()).toBe('…')

  // Nothing recorded there: no value, no dot.
  await wait(60)
  await act(async () => { asked[2].answer({ topic: '/sine', t_sec: null, values: {}, file: '1' }) })
  expect(shown()).toBe('—')
  expect(dot()).toBeNull()
})

it('reads a short topic’s values off its line, and none where it was silent', async () => {
  // Would catch: a request for every rest on a topic that is all here, and
  // a value 2 s after the last message before an outage.
  series({ downsampled: false, series: { data: { t: [0, 0.1, 5, 9.9, 10], v: [1, 2, null, 3, 4] } } })
  const ask = vi.spyOn(api, 'getValueAt')
  const { rerender } = render(<PlotCell bagId={1} topic="/sine" cursor={0.09} />)
  await wait(100)
  expect([shown(), Number(dot()!.getAttribute('cx'))]).toEqual(['2', 10])
  rerender(<PlotCell bagId={1} topic="/sine" cursor={2} />)
  expect([shown(), dot()]).toEqual(['—', null])
  await wait(100)
  expect(ask).not.toHaveBeenCalled()
})

it('says why the value can’t be read', async () => {
  series({})
  vi.spyOn(api, 'getValueAt').mockRejectedValue(new Error('The dashboard isn’t running.'))
  render(<PlotCell bagId={1} topic="/sine" cursor={1.4} />)
  await wait(0)
  await wait(60)
  expect(screen.getByRole('alert').textContent).toBe('Couldn’t read the value at the cursor: The dashboard isn’t running.')
  expect(shown()).toBe('—')
})

it('draws a bag that was replaced again, and says so', async () => {
  // Would catch: 1002 in the legend of a line that ends at 0.9, from the
  // recording that took the file's place.
  const get = series({})
  vi.spyOn(api, 'getValueAt').mockResolvedValue({ topic: '/sine', t_sec: 1.4, values: { data: 1002 }, file: '2' })
  render(<PlotCell bagId={1} topic="/sine" cursor={1.4} />)
  await wait(20)
  expect(document.body.textContent).not.toContain('replaced')
  series({ file: '2', series: { data: { t: [0, 1, 2, 3, 600], v: [1000, 1001, 1003, 1002, 1009] } } })
  for (let i = 0; i < 4; i++) await wait(100)   // the answer, the plot, its answer
  expect(get).toHaveBeenCalledTimes(2)
  expect(document.querySelector('.nb-chart-y')!.textContent).toBe('1,009')
  expect(shown()).toBe('1,002')
  expect(screen.getByRole('status').textContent).toContain('The bag file was replaced while this page was open')
})
