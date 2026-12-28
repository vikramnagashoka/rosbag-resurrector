import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { api, type Bag, type BridgeStatus } from '../api'
import { ErrorToastProvider } from '../ErrorToast'
import ClassicBridge from '../pages/Bridge'
import BridgePage from '../notebook/pages/BridgePage'
import { MemoryRouter } from 'react-router-dom'

const RUNNING: BridgeStatus = { running: true, mode: 'playback', port: 9091, pid: 7, bag: '/data/run_1.mcap' }
let status: BridgeStatus

beforeEach(() => {
  vi.useFakeTimers()
  status = RUNNING
  vi.spyOn(api, 'bridgeStatus').mockImplementation(async () => status)
  vi.spyOn(api, 'bridgeProxy').mockResolvedValue(null as never)
  vi.spyOn(api, 'getCapabilities').mockResolvedValue({ bridge_live: { available: false, install_command: 'install ros' } } as never)
  vi.spyOn(api, 'listBags').mockResolvedValue([
    { id: 1, path: '/data/run_1.mcap', topics: [] }, { id: 2, path: '/data/run_2.mcap', topics: [] },
  ] as unknown as Bag[])
})
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.useRealTimers() })

const pass = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms))
const toasts = () => screen.queryAllByTestId('toast').map(t => t.textContent)

describe.each([['classic', ClassicBridge], ['notebook', BridgePage]])('%s Bridge page', (_name, Page) => {
  const open = async () => {
    render(<MemoryRouter><ErrorToastProvider><Page /></ErrorToastProvider></MemoryRouter>)
    await pass(10)
  }

  it('names the bag, gives one address, and a stop is not a surprise', async () => {
    // Would catch: "Bridge stopped unexpectedly" after pressing Stop, and
    // ws://localhost:9091/ws above ws://127.0.0.1:9091.
    await open()
    const text = document.body.textContent!
    expect(text).toContain('run_1.mcap')
    expect(text.match(/ws:\/\/[^\s.]*[\w.:]*\d/g)).toEqual(['ws://127.0.0.1:9091'])
    // A poll that lands while the bridge is shutting down, and one after.
    vi.spyOn(api, 'stopBridge').mockImplementation(async () => {
      status = { running: false, exited: true, return_code: -15 }
      await new Promise(r => setTimeout(r, 4000))
      return { stopped: true } as never
    })
    fireEvent.click(screen.getByRole('button', { name: 'Stop' }))
    await pass(3100)
    expect(toasts()).toEqual([])
    status = { running: false }
    await pass(2000)
    expect(toasts()).toEqual([expect.stringContaining('Bridge stopped')])
  })

  it('says when the bridge dies by itself', async () => {
    await open()
    status = { running: false, exited: true, return_code: 1 }
    await pass(3100)
    expect(toasts()).toEqual([expect.stringContaining('Bridge exited with code 1')])
  })

  it('takes a bag from the library or a path', async () => {
    status = { running: false }
    const start = vi.spyOn(api, 'startBridge').mockResolvedValue({ mode: 'playback', port: 9090, pid: 1 })
    await open()
    fireEvent.click(screen.getByText('run_2.mcap'))
    expect((screen.getByLabelText('Bag path') as HTMLInputElement).value).toBe('/data/run_2.mcap')
    fireEvent.click(screen.getByRole('button', { name: 'Start bridge' }))
    await pass(10)
    expect(start).toHaveBeenCalledWith({ mode: 'playback', port: 9090, bag_path: '/data/run_2.mcap', speed: 1 })
  })
})
