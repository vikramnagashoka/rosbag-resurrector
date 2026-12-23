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
