import { cleanup, render } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { api } from '../api'

let plot: { data: { text: string[][] }[]; layout: { yaxis: { ticktext: string[] }; shapes: { x0: number; x1: number }[] } } | undefined
vi.mock('plotly.js-cartesian-dist-min', () => ({ default: {} }))
vi.mock('react-plotly.js', () => ({ default: (props: NonNullable<typeof plot>) => { plot = props; return null } }))
import DensityRibbon from './DensityRibbon'

afterEach(() => { cleanup(); plot = undefined; vi.restoreAllMocks() })

async function ribbon(topic: string, seconds: number, damaged: { start_sec: number; end_sec: number }[] = []) {
  const read = (_: unknown, i: number) => Number(!damaged.some(d => (i + 0.5) * seconds / 200 > d.start_sec && i * seconds / 200 < d.end_sec))
  const row = { bins: Array(200).fill(1).map(read), total: 200, start_time_ns: 0, end_time_ns: seconds * 1e9, bin_width_ns: seconds * 5e6 }
  vi.spyOn(api, 'getDensity').mockResolvedValue({ bag_id: 1, bins: 200, density: { [topic]: row }, damaged })
  render(<DensityRibbon bagId={1} />)
  await vi.waitFor(() => expect(plot).toBeDefined())
  return plot!
}

it('writes a topic name as it is', async () => {
  // Would catch: Plotly reading /a<b>c as bold, and showing /ac.
  const { data, layout } = await ribbon('/a<b>c', 10)
  expect(layout.yaxis.ticktext).toEqual(['/a&lt;b>c'])
  expect(data[0].text[0][0]).toMatch(/^\/a&lt;b>c<br>/)
})

it.each([[0.004], [0.5], [10], [3600]])('gives no two bins of %d s the same time', async seconds => {
  // Would catch: 0.00s under the pointer all along a 4 ms recording.
  const { data } = await ribbon('/imu', seconds)
  expect(new Set(data[0].text[0]).size).toBe(200)
})

it('marks the part of the bag that is damaged', async () => {
  // Would catch: no strip at all for a bag with one damaged part, and
  // "0 msgs" there, as if nothing had been recorded.
  const { data, layout } = await ribbon('/imu', 100, [{ start_sec: 20, end_sec: 30 }])
  expect(layout.shapes).toMatchObject([{ x0: 20, x1: 30 }])
  const said = (sec: number) => data[0].text[0][sec * 2].split('<br>')[2]
  expect([19, 20, 29, 30].map(said)).toEqual(['1 msg', 'damaged, can’t be read', 'damaged, can’t be read', '1 msg'])
})
