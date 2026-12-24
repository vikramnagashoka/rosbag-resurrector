import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { api } from '../api'
import { ErrorToastProvider } from '../ErrorToast'
import JupyterButton from './JupyterButton'

const trim = vi.fn<typeof api.trimRange>()
const open = vi.fn()
beforeEach(() => {
  trim.mockReset().mockImplementation(async (_, body) => ({ output: body.output_path } as Awaited<ReturnType<typeof api.trimRange>>))
  vi.spyOn(api, 'trimRange').mockImplementation(trim)
  vi.spyOn(api, 'getSystemPaths').mockResolvedValue(
    { resurrector_cache: '/cache' } as Awaited<ReturnType<typeof api.getSystemPaths>>)
  vi.stubGlobal('open', open)
  open.mockReset()
})
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals() })

async function click(running: boolean, window: [number, number] | [] = []) {
  vi.stubGlobal('fetch', vi.fn(async () => { if (!running) throw new TypeError('refused'); return new Response() }))
  render(<ErrorToastProvider><JupyterButton bagId={3} startSec={window[0]} endSec={window[1]} topics={['/imu/data']} /></ErrorToastProvider>)
  const button = screen.getByRole('button')
  await waitFor(() => expect(button).toBeEnabled())
  fireEvent.click(button)
  await waitFor(() => expect(trim).toHaveBeenCalled())
  await waitFor(() => expect(button).toBeEnabled())
}

it('opens no tab when Jupyter is not running, and says how to go on', async () => {
  // Would catch: a new tab at localhost:8888 that can't connect.
  await click(false)
  expect(open).not.toHaveBeenCalled()
  const said = screen.getAllByRole('alert').map(a => a.textContent).join()
  expect(said).toContain('Start it with "jupyter lab"')
  expect(said).toContain('/cache/jupyter_export_3_imu_data.parquet')
})

it('writes the same data to the same file, however often it is clicked', async () => {
  // Would catch: one more jupyter_export_…parquet in ~/.resurrector per click.
  await click(true, [2, 4.5])
  expect(open).toHaveBeenCalledWith('http://localhost:8888/', '_blank')
  fireEvent.click(screen.getByRole('button', { name: /Jupyter/ }))
  await waitFor(() => expect(trim).toHaveBeenCalledTimes(2))
  expect(trim.mock.calls.map(c => [c[1].output_path, c[1].overwrite]))
    .toEqual(Array(2).fill(['/cache/jupyter_export_3_imu_data_2-4.5s.parquet', true]))
})
