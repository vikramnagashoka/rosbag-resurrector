import { act, cleanup, render } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'

// Plotly itself needs a real browser; here only the events it sends matter.
let plot: { onClick: (e: object) => void; onDoubleClick: () => void; onHover: (e: object) => void }
vi.mock('plotly.js-cartesian-dist-min', () => ({ default: {} }))
vi.mock('react-plotly.js', () => ({ default: (props: typeof plot) => { plot = props; return null } }))
import TopicPlot from './TopicPlot'

const onZoom = vi.fn(), onMark = vi.fn(), onPoint = vi.fn()
beforeEach(() => {
  vi.useFakeTimers()
  vi.clearAllMocks()
  render(
    <TopicPlot series={[{ label: 'data', t: [0, 1], v: [0, 1] }]}
      annotations={[]} onZoom={onZoom} onMark={onMark} onPoint={onPoint} />,
  )
})
afterEach(() => { cleanup(); vi.useRealTimers() })

const click = (detail: number) => plot.onClick({ points: [{ x: 1, data: { name: 'data' } }], event: { detail } })
const settle = () => act(() => { vi.advanceTimersByTime(2000) })

it('one click starts a bookmark', () => {
  act(() => click(1)); settle()
  expect(onMark.mock.calls).toEqual([[1]])
})

it('a double-click zooms out and starts no bookmark', () => {
  // Would catch: the bookmark dialog opening over the chart after a double-click.
  act(() => { click(1); plot.onDoubleClick(); click(2) }); settle()
  expect(onZoom).toHaveBeenCalledWith(null, null)
  expect(onMark).not.toHaveBeenCalled()
})

it('a click right after a drag, which Plotly takes for a double-click, starts none either', () => {
  act(() => { plot.onDoubleClick(); click(1) }); settle()
  expect(onMark).not.toHaveBeenCalled()
  act(() => click(1)); settle()   // the next one does
  expect(onMark).toHaveBeenCalledOnce()
})

it('says which time the pointer is at', () => {
  // Would catch: the bookmark key opening at 0 s whatever the pointer is on.
  plot.onHover({ points: [{ x: 0.5 }] })
  expect(onPoint).toHaveBeenCalledWith(0.5)
})
