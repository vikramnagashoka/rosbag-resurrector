// The two places a transform's number is typed: the Explorer's editor and the
// notebook's cell.

import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { api, type TransformPreviewRequest } from './api'
import { ErrorToastProvider } from './ErrorToast'

vi.mock('react-plotly.js', () => ({ default: () => <div data-testid="chart" /> }))
import TransformEditor from './components/TransformEditor'
import TransformCell from './notebook/cells/TransformCell'

const preview = vi.fn(async (_: TransformPreviewRequest) => ({
  topic: '/ramp', label: 'data*2', total: 2, downsampled: false, t_sec: [0, 1], data: [{ 'data*2': 1 }, { 'data*2': 2 }],
}))

beforeEach(() => {
  preview.mockClear()
  vi.spyOn(api, 'previewTransform').mockImplementation(preview as any)
  vi.spyOn(api, 'getTopicSeries').mockResolvedValue({
    topic: '/ramp', total: 2, downsampled: false, max_points: 200, first_sec: 0, last_sec: 1, reach_sec: 1, left_out: {}, text: [], damaged: [], file: '1',
    series: { data: { t: [0, 1], v: [1, 2] } },
  })
})
afterEach(() => { cleanup(); vi.restoreAllMocks() })

it('an empty factor is asked for, not taken as 0, in the Explorer', async () => {
  // Would catch: "Added data*0.0 to the plot", a flat line at 0.
  const onSave = vi.fn()
  render(
    <ErrorToastProvider>
      <TransformEditor bagId={1} topic="/ramp" numericColumns={['data']} onSave={onSave} onClose={() => {}} />
    </ErrorToastProvider>,
  )
  fireEvent.change(screen.getByLabelText('Operation'), { target: { value: 'scale' } })
  const add = screen.getByRole('button', { name: 'Add to plot' })
  await waitFor(() => expect(add).toHaveProperty('disabled', false))
  fireEvent.change(screen.getByLabelText('Factor'), { target: { value: '' } })
  expect(screen.getByRole('alert').textContent).toBe('Enter a number for Factor.')
  expect(add).toHaveProperty('disabled', true)
  fireEvent.change(screen.getByLabelText('Factor'), { target: { value: '3' } })
  await waitFor(() => expect(add).toHaveProperty('disabled', false))
  expect(preview.mock.lastCall![0].params).toEqual({ factor: 3 })
  expect(preview.mock.calls.every(([r]) => r.params?.factor !== 0)).toBe(true)
})

it('and in the notebook, whose cell keeps the last factor', async () => {
  const onPatch = vi.fn()
  render(<TransformCell bagId={1} topic="/ramp" op="scale" column="data" params={{ factor: 2 }} onPatch={onPatch} />)
  await waitFor(() => expect(preview).toHaveBeenCalled())
  onPatch.mockClear()
  const factor = screen.getByLabelText('Factor')
  fireEvent.change(factor, { target: { value: '' } })
  expect(factor).toHaveProperty('value', '')
  expect(screen.getByRole('alert').textContent).toBe('Enter a number for Factor.')
  expect(onPatch).not.toHaveBeenCalled()
  fireEvent.change(factor, { target: { value: '4' } })
  expect(onPatch).toHaveBeenCalledWith({ params: { factor: 4 } })
})
