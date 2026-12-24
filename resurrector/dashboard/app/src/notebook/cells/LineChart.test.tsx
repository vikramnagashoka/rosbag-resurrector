// The notebook's chart: gaps, its time axis, and a brush in bag seconds.

import React from 'react'
import { afterEach, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import LineChart, { chartScale, segments } from './LineChart'

afterEach(cleanup)

it('breaks the line at a missing value and dots a lone one', () => {
  // Would catch: a NaN drawn as zero, or bridged as if data were there.
  const line = { t: [0, 1, 2, 3, 4], v: [0, 1, null, 2, null] }
  const parts = segments(line, chartScale([line])!)
  expect(parts).toEqual(['0.00,190.00 250.00,100.00', '750.00,10.00 750.00,10.00'])
})

it('centres a constant and a single message', () => {
  const scale = chartScale([{ t: [3], v: [7] }])!
  expect([scale.x(3), scale.y(7)]).toEqual([500, 100])
  expect(chartScale([{ t: [0, 1], v: [null, null] }])).toBeNull()
})

it('draws a result that differs by rounding only as the constant it is', () => {
  // Would catch: the derivative of a steady slope as full-height noise, with
  // 0.3000 at both ends of its axis.
  const t = [0, 1, 2, 3], v = [0.3, 0.3000000000001, 0.2999999999999, 0.3]
  const { container, rerender } = render(<LineChart computed lines={[{ label: 'd', color: '#000', t, v }]} />)
  const heights = () => container.querySelector('polyline')!.getAttribute('points')!.split(' ').map(p => p.split(',')[1])
  const labels = () => [...container.querySelectorAll('.nb-chart-y')].map(e => e.textContent)
  expect([heights(), labels()]).toEqual([['100.00', '100.00', '100.00', '100.00'], ['0.3000']])

  // A recorded value that moved by as little did move.
  const moved = [47.397712, 47.39771201, 47.397712]
  rerender(<LineChart lines={[{ label: 'latitude', color: '#000', t: [0, 1, 2], v: moved }]} />)
  expect([heights(), labels()]).toEqual([['190.00', '10.00', '190.00'], ['47.3977120100', '47.3977120000']])
})

it('a brush on a topic that starts at 8 s gives seconds of the bag', () => {
  // Would catch: the window taken as a fraction of the bag, 10-12 s here
  // instead of 14-15.2 s.
  const t = Array.from({ length: 1201 }, (_, i) => 8 + i / 100)
  const onSelect = vi.fn()
  const { container } = render(
    <LineChart lines={[{ label: 'data', color: '#000', t, v: t }]} onSelect={onSelect} />)
  expect(screen.getByText('8.0s')).toBeTruthy()
  const wrap = container.querySelector('.nb-chart-wrap')!
  wrap.getBoundingClientRect = () => ({ left: 0, width: 1000 }) as DOMRect
  fireEvent.mouseDown(wrap, { clientX: 500 })
  fireEvent.mouseMove(wrap, { clientX: 600 })
  fireEvent.mouseUp(wrap, { clientX: 600 })
  expect(onSelect).toHaveBeenCalledWith([14, 15.2])

  // Would catch: a quick drag off the edge ending at its last move, so
  // "to the end" left the end out.
  fireEvent.mouseDown(wrap, { clientX: 500 })
  fireEvent.mouseMove(wrap, { clientX: 900 })
  fireEvent.mouseLeave(wrap, { clientX: 1300 })
  expect(onSelect).toHaveBeenLastCalledWith([14, 20])
})

it('one dot per line, also when lines share a colour', () => {
  // Would catch: dots of lines 13 and up left behind where the cursor was
  // when a line was hidden, since the colours start over after twelve.
  const t = [0, 10]
  const lines = Array.from({ length: 14 }, (_, i) => ({ label: `q${i}`, color: `#${i % 12}`, t, v: [i, i] }))
  const at = (sec: number, which: typeof lines) => (
    <LineChart lines={which} cursor={sec} dots={which.map(l => ({ label: l.label, t: sec, v: l.v[0], color: l.color }))} />
  )
  const { container, rerender } = render(at(3, lines))
  rerender(at(6, lines.slice(4)))
  rerender(at(8, lines))
  expect([...container.querySelectorAll('circle')].map(c => c.getAttribute('cx'))).toEqual(Array(14).fill('800'))
})
