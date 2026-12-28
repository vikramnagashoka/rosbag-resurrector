import React from 'react'
import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { api, type Bag, type CompareSeriesResponse } from '../../api'
import CompareCell from './CompareCell'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

const bag = (id: number, name: string, messages: number) => ({
  id, path: `/data/${name}`, label: name, topics: [{ name: '/imu', message_type: '', message_count: messages }],
}) as unknown as Bag

it('names the bags whose topic has no messages', async () => {
  // Would catch: "No numeric series to overlay for /imu", or one line of two
  // with nothing said about the other.
  const line = { data: { t: [0, 1], v: [1, 2] } }
  const overlay = vi.spyOn(api, 'compareTopicSeries').mockResolvedValue(
    { labels: ['a', 'b'], series: [line, {}], totals: [2, 0], downsampled: [false, false] } as unknown as CompareSeriesResponse)
  const cell = (bags: Bag[]) => (
    <CompareCell key={bags[0].id} topic="/imu" bagPaths={bags.map(b => b.path)} allBags={bags} onPatch={() => {}} />)
  const { container, rerender } = render(cell([bag(1, 'a.mcap', 2), bag(2, 'b.mcap', 0)]))
  expect(await screen.findByText('/imu has no messages in b.mcap.')).toBeTruthy()
  expect(container.querySelector('polyline')).toBeTruthy()

  overlay.mockResolvedValue({ labels: ['c', 'd'], series: [{}, {}], totals: [0, 0], downsampled: [false, false] } as unknown as CompareSeriesResponse)
  rerender(cell([bag(3, 'c.mcap', 0), bag(4, 'd.mcap', 0)]))
  expect(await screen.findByText('/imu has no messages in c.mcap and d.mcap.')).toBeTruthy()
})
