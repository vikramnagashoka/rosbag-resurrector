import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { api } from '../api'
import { ErrorToastProvider } from '../ErrorToast'
import JupyterButton from './JupyterButton'

const trim = vi.fn<typeof api.trimRange>()
const open = vi.fn()
beforeEach(() => {
  trim.mockReset().mockImplementation(async (_, body) => ({ output: body.output_path, skipped_topics: [], fields_left_out: [] } as unknown as Awaited<ReturnType<typeof api.trimRange>>))
  vi.spyOn(api, 'trimRange').mockImplementation(trim)
  vi.spyOn(api, 'getSystemPaths').mockResolvedValue(
    { jupyter_folder: '/cache/jupyter' } as Awaited<ReturnType<typeof api.getSystemPaths>>)
  vi.stubGlobal('open', open)
  open.mockReset()
})
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals() })

async function click(running: boolean, window: [number, number] | [] = [], topics = ['/imu/data']) {
  vi.stubGlobal('fetch', vi.fn(async () => { if (!running) throw new TypeError('refused'); return new Response() }))
  render(<ErrorToastProvider><JupyterButton bagId={3} startSec={window[0]} endSec={window[1]} topics={topics} /></ErrorToastProvider>)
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
  expect(said).toContain('/cache/jupyter/3_imu_data-')
})

it('writes the same data to the same file, however often it is clicked', async () => {
  // Would catch: one more file in ~/.resurrector per click.
  await click(true, [2, 4.5])
  expect(open).toHaveBeenCalledWith('http://localhost:8888/', '_blank')
  fireEvent.click(screen.getByRole('button', { name: /Jupyter/ }))
  await waitFor(() => expect(trim).toHaveBeenCalledTimes(2))
  const [first, second] = trim.mock.calls.map(c => c[1])
  expect(first.output_path).toMatch(/^\/cache\/jupyter\/3_imu_data-[0-9a-f]{8}_2-4\.5s\.parquet$/)
  expect(second.output_path).toBe(first.output_path)
  expect([first.overwrite, second.overwrite]).toEqual([true, true])
})

it('gives two selections two files', async () => {
  // Would catch: /arm_temp opening the file written for /arm/temp.
  for (const topics of [['/arm/temp'], ['/arm_temp'], ['/Arm/temp'], ['/a', '/b'], ['/a+b']]) {
    await click(true, [], topics)
    cleanup()
  }
  const files = trim.mock.calls.map(c => c[1].output_path.toLowerCase())
  expect(new Set(files).size).toBe(5)
})

it('passes on what the file is short of', async () => {
  trim.mockImplementation(async (_, body) => ({
    output: body.output_path, skipped_topics: [], fields_left_out: [], notes: ['3 of 40 messages on /imu/data failed to decode'],
  } as unknown as Awaited<ReturnType<typeof api.trimRange>>))
  await click(true)
  expect(screen.getAllByRole('alert').map(a => a.textContent).join()).toContain('3 of 40 messages on /imu/data failed to decode')
})
