import { cleanup, render } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { api } from '../api'

let plot: { data: { text: string[][] }[]; layout: { yaxis: { ticktext: string[] } } } | undefined
vi.mock('plotly.js-cartesian-dist-min', () => ({ default: {} }))
vi.mock('react-plotly.js', () => ({ default: (props: NonNullable<typeof plot>) => { plot = props; return null } }))
import DensityRibbon from './DensityRibbon'

afterEach(() => { cleanup(); plot = undefined; vi.restoreAllMocks() })

async function ribbon(topic: string, seconds: number) {
  const row = { bins: Array(200).fill(1), total: 200, start_time_ns: 0, end_time_ns: seconds * 1e9, bin_width_ns: seconds * 5e6 }
  vi.spyOn(api, 'getDensity').mockResolvedValue({ bag_id: 1, bins: 200, density: { [topic]: row } })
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
