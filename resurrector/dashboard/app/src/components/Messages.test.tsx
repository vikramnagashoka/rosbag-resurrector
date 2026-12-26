import React from 'react'
import { afterEach, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { api } from '../api'
import Messages from './Messages'
import PlotCell from '../notebook/cells/PlotCell'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

const rows = (total: number) => vi.spyOn(api, 'getTopicData').mockImplementation(async (_, topic, opts) => {
  const at = Array.from({ length: Math.min(50, total - opts!.offset!) }, (_, i) => opts!.offset! + i)
  return {
    topic, total, downsampled: false, columns: ['timestamp_ns', 'header.frame_id', 'msg'],
    data: at.map(i => ({ timestamp_ns: i, 'header.frame_id': '', msg: `line ${i}` })), t_sec: at.map(i => i / 10),
  }
})

it('reads a text topic page by page, with each message at its time', async () => {
  rows(120)
  render(<Messages bagId={1} topic="/rosout" />)
  expect(await screen.findByText('Messages 1 to 50 of 120')).toBeTruthy()
  expect(screen.queryByText('Earlier 50')).toBeNull()
  fireEvent.click(screen.getByText('Next 50'))
  expect(await screen.findByText('Messages 51 to 100 of 120')).toBeTruthy()
  fireEvent.click(screen.getByText('Next 20'))
  expect((await screen.findByText('line 119')).closest('tr')?.textContent).toBe('11.900sline 119')
  expect(screen.queryByText(/^Next/)).toBeNull()
})

const series = (over: object) => vi.spyOn(api, 'getTopicSeries').mockResolvedValue({
  topic: '/rosout', total: 2, downsampled: false, max_points: 800, first_sec: 0, last_sec: 1, reach_sec: 1,
  left_out: {}, text: ['msg'], damaged: [], file: '1', series: {}, ...over,
})

it('a plot of a text topic is its messages', async () => {
  // Would catch: "No numeric series to plot on /rosout." and nothing more.
  rows(2); series({})
  render(<PlotCell bagId={1} topic="/rosout" />)
  expect(await screen.findByText('line 1')).toBeTruthy()
})

it('a topic with numbers and text offers the text under its plot', async () => {
  rows(2); series({ series: { level: { t: [0, 1], v: [20, 40] } } })
  render(<PlotCell bagId={1} topic="/rosout" />)
  fireEvent.click(await screen.findByRole('button', { name: 'Show the messages (msg: text)' }))
  expect(await screen.findByText('line 0')).toBeTruthy()
})

it('shows the integers a JS number would round as the bag has them', async () => {
  // Would catch: 9.007e+15 on every row of a counter beside a text field.
  vi.spyOn(api, 'getTopicData').mockResolvedValue({
    topic: '/count', total: 2, downsampled: false, columns: ['timestamp_ns', 'name', 'data'],
    data: [{ timestamp_ns: 1, name: 'a', data: 9007199254740992 }, { timestamp_ns: 2, name: 'b', data: 9007199254740992 }],
    exact: { data: ['9007199254740992', '9007199254740993'] }, t_sec: [0, 0.1],
  })
  render(<Messages bagId={1} topic="/count" />)
  expect((await screen.findByText('b')).closest('tr')?.textContent).toBe('0.100sb9007199254740993')
})
