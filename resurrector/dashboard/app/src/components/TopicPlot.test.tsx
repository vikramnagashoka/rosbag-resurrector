import { act, cleanup, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { ErrorToastProvider } from '../ErrorToast'

// Plotly itself needs a real browser; here only the events it sends matter.
let plot: { onClick: (e: object) => void; onDoubleClick: () => void }
vi.mock('plotly.js-cartesian-dist-min', () => ({ default: {} }))
vi.mock('react-plotly.js', () => ({ default: (props: typeof plot) => { plot = props; return null } }))
import TopicPlot from './TopicPlot'

const onZoom = vi.fn()
beforeEach(() => {
  vi.useFakeTimers()
  onZoom.mockReset()
  render(
    <ErrorToastProvider>
      <TopicPlot bagId={1} topicName="/ramp" series={[{ label: 'data', t: [0, 1], v: [0, 1] }]}
        annotations={[]} onAnnotationsChanged={() => {}} onZoom={onZoom} />
    </ErrorToastProvider>,
  )
})
afterEach(() => { cleanup(); vi.useRealTimers() })

const click = (detail: number) => plot.onClick({ points: [{ x: 1, data: { name: 'data' } }], event: { detail } })
const settle = () => act(() => { vi.advanceTimersByTime(2000) })

it('one click starts a note', () => {
  act(() => click(1)); settle()
  expect(screen.getByRole('dialog', { name: 'Add annotation' }).textContent).toContain('t=1.000s')
})

it('a double-click zooms out and starts no note', () => {
  // Would catch: the note dialog opening over the chart after a double-click.
  act(() => { click(1); plot.onDoubleClick(); click(2) }); settle()
  expect(onZoom).toHaveBeenCalledWith(null, null)
  expect(screen.queryByRole('dialog')).toBeNull()
})

it('a click right after a drag, which Plotly takes for a double-click, starts no note either', () => {
  act(() => { plot.onDoubleClick(); click(1) }); settle()
  expect(screen.queryByRole('dialog')).toBeNull()
  act(() => click(1)); settle()   // the next one does
  expect(screen.getByRole('dialog', { name: 'Add annotation' })).toBeTruthy()
})
