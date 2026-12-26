import { act, cleanup, render } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'

// Plotly itself needs a real browser; here only the events it sends matter.
let plot: { data: { name: string; hovertemplate: string }[]; layout: { annotations: { text: string }[] }; onClick: (e: object) => void; onDoubleClick: () => void; onHover: (e: object) => void }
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

it('writes names and notes as they are, and times that differ differently', () => {
  // Would catch: a derived line named by its expression, `x < 3`, or a note
  // with <b> in it read by Plotly as HTML; and one time for every message of
  // a 1 ms window.
  cleanup()
  render(
    <TopicPlot series={[{ label: 'data', t: [0, 1], v: [0, 1] }]} range={{ start: 1, end: 1.001 }}
      derivedSeries={[{ label: 'x <b> y & z', t: [0, 1], v: [0, 1] }]}
      annotations={[{ id: 1, bag_id: 1, timestamp_ns: 1, t_sec: 1, in_recording: true, text: '<b>bumped</b>' }]}
      onZoom={onZoom} onMark={onMark} onPoint={onPoint} />,
  )
  expect(plot.data[1].name).toBe('x &lt;b> y &amp; z')
  expect(plot.layout.annotations[0].text).toBe('&lt;b>bumped&lt;/b>')
  expect(plot.data[0].hovertemplate).toContain('t=%{x:.6f}s')
})
