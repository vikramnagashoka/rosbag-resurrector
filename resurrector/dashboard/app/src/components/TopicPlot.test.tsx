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

it.each([25, 40])('keeps %i subplot domains distinct, including derived lines', n => {
  // A 4% gap in the whole plot consumed a full row at 25 lines. Plotly then
  // fell back to the full plot for each axis and drew them over one another.
  const lines = Array.from({ length: n }, (_, i) => ({ label: String(i), t: [0, 1], v: [0, i] }))
  render(<TopicPlot series={lines.slice(0, -1)} derivedSeries={lines.slice(-1)} annotations={[]} />)
  const layout = plot.layout as typeof plot.layout & Record<string, { domain: number[] }>
  let ceiling = 1
  for (let i = 0; i < n; i++) {
    const [bottom, top] = layout[i ? `yaxis${i + 1}` : 'yaxis'].domain
    expect(top).toBeLessThanOrEqual(ceiling)
    expect(bottom).toBeGreaterThanOrEqual(0)
    expect(top).toBeGreaterThan(bottom)
    ceiling = bottom
  }
})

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
