// DecoderNotice (topics with no decoder) and the topic lists it keeps them
// out of. api.loadDecoders is stubbed at the module boundary; the rest is
// the real component.

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { api, ApiError } from '../api'
import DecoderNotice from './DecoderNotice'
import { resetCliPrefixForTests } from '../lib/cliCommand'
import { memoryStorage } from '../test-setup'
import { cellCommand, nothingFor, plottableTopics } from './types'
import CellFeed from './CellFeed'

// GET /api/bags/{id}/decoders `undecodable`, as resurrector/dashboard/api.py
// bag_decoders returns it.
const GIZMO = {
  topic: '/gizmo',
  message_type: 'acme_msgs/msg/Gizmo',
  reason: 'the bag has only a ros2idl definition of it',
  loadable: true,
  damaged: false,
}
const LOST = { ...GIZMO, message_type: 'unknown', reason: 'its definition was in a damaged part of the bag', loadable: false, damaged: true }

function renderNotice(over: Partial<React.ComponentProps<typeof DecoderNotice>> = {}) {
  const props = {
    topics: [GIZMO],
    bagPath: '/bags/gizmo.mcap',
    success: null,
    onDismissSuccess: vi.fn(),
    onLoaded: vi.fn(async () => {}),
    ...over,
  }
  render(<DecoderNotice {...props} />)
  return props
}

beforeEach(() => { vi.stubGlobal('localStorage', memoryStorage()) })
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  resetCliPrefixForTests()
})

describe('DecoderNotice', () => {
  it('names each topic, its type and why', () => {
    renderNotice()
    expect(screen.getByText("1 topic can't be decoded")).toBeTruthy()
    expect(screen.getByText('/gizmo')).toBeTruthy()
    expect(screen.getByText('acme_msgs/msg/Gizmo')).toBeTruthy()
    expect(screen.getByText(GIZMO.reason)).toBeTruthy()
  })

  it('asks for a copy of the bag, not for definitions, where a damaged part had them', () => {
    // Would catch: "Point it at a folder of .msg files" for a type nobody can name.
    renderNotice({ topics: [LOST] })
    expect(screen.getByText(LOST.reason)).toBeTruthy()
    expect(screen.getByText(/^Copy the bag again/).textContent).toMatch(/no definitions can help with that/)
    expect(screen.queryByLabelText('Folder of .msg files')).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Hide' }))
    fireEvent.click(screen.getByRole('button', { name: 'Why?' }))
    expect(screen.getByText(LOST.reason)).toBeTruthy()
    cleanup()
    renderNotice({ topics: [{ ...LOST, damaged: false }] })
    expect(screen.queryByText(/Copy the bag again/)).toBeNull()
    cleanup()
    renderNotice({ topics: [GIZMO, LOST] })
    expect(screen.getByText(/^Copy the bag again/)).toBeTruthy()
    expect(screen.getByLabelText('Folder of .msg files')).toBeTruthy()
  })

  it('folds to one line after Health only, for this bag, until it is reopened', () => {
    // Would catch: the full notice back above the cells on every reload.
    renderNotice()
    fireEvent.click(screen.getByRole('button', { name: 'Health only' }))
    cleanup()
    renderNotice()
    expect(screen.getByText(/health only, no decoder/)).toBeTruthy()
    expect(screen.queryByLabelText('Folder of .msg files')).toBeNull()
    cleanup()
    renderNotice({ bagPath: '/bags/other.mcap' })
    expect(screen.getByLabelText('Folder of .msg files')).toBeTruthy()
    cleanup()
    renderNotice()
    fireEvent.click(screen.getByRole('button', { name: 'Load definitions…' }))
    cleanup()
    renderNotice()
    expect(screen.getByLabelText('Folder of .msg files')).toBeTruthy()
  })

  it('offers the folder that loaded last time, and how to keep it', async () => {
    // Would catch: definitions gone after a restart, with an empty field and
    // no word about it.
    vi.spyOn(api, 'getSystemPaths').mockResolvedValue({ cli_command: '/opt/resurrector', cli_shell: 'posix' } as any)
    vi.spyOn(api, 'loadDecoders').mockResolvedValue({
      path: '/home/me/my ws', message_types: ['acme_msgs/msg/Gizmo'], loaded_paths: ['/home/me/my ws'],
    })
    const p = renderNotice()
    expect(screen.queryByText(/To keep them/)).toBeNull()
    fireEvent.change(screen.getByLabelText('Folder of .msg files'), { target: { value: '~/my ws' } })
    fireEvent.click(screen.getByRole('button', { name: 'Load definitions' }))
    await waitFor(() => expect(p.onLoaded).toHaveBeenCalled())
    cleanup()
    renderNotice()   // after the restart
    expect(screen.getByLabelText<HTMLInputElement>('Folder of .msg files').value).toBe('/home/me/my ws')
    expect(screen.getByText(/last until the dashboard stops/)).toBeTruthy()
    expect(await screen.findByText("/opt/resurrector dashboard --decoders '/home/me/my ws'")).toBeTruthy()
  })

  it('asks for a path before calling the server', async () => {
    const load = vi.spyOn(api, 'loadDecoders')
    renderNotice()
    fireEvent.click(screen.getByRole('button', { name: 'Load definitions' }))
    expect(await screen.findByText(/Enter the path of a folder of .msg files/)).toBeTruthy()
    expect(load).not.toHaveBeenCalled()
  })

  it('loads the folder and reports it to the parent', async () => {
    const load = vi.spyOn(api, 'loadDecoders').mockResolvedValue({
      path: '/home/me/ws/src', message_types: ['acme_msgs/msg/Gizmo'], loaded_paths: ['/home/me/ws/src'],
    })
    const p = renderNotice()
    fireEvent.change(screen.getByLabelText('Folder of .msg files'), { target: { value: ' ~/ws/src ' } })
    fireEvent.click(screen.getByRole('button', { name: 'Load definitions' }))
    await waitFor(() => expect(p.onLoaded).toHaveBeenCalledWith('/home/me/ws/src', ['acme_msgs/msg/Gizmo']))
    expect(load).toHaveBeenCalledWith('~/ws/src')
  })

  it("shows the server's reason when the folder can't be loaded", async () => {
    vi.spyOn(api, 'loadDecoders').mockRejectedValue(
      new ApiError(400, { detail: 'No .msg files under /tmp/x (looked for <package>/msg/<Type>.msg)' }, 'x'),
    )
    const p = renderNotice()
    fireEvent.change(screen.getByLabelText('Folder of .msg files'), { target: { value: '/tmp/x' } })
    fireEvent.click(screen.getByRole('button', { name: 'Load definitions' }))
    expect(await screen.findByText(/No .msg files under \/tmp\/x/)).toBeTruthy()
    expect(p.onLoaded).not.toHaveBeenCalled()
    expect(screen.getByLabelText('Folder of .msg files').getAttribute('aria-invalid')).toBe('true')
  })

  it('renders the success line once nothing is left, and nothing without one', () => {
    renderNotice({ topics: [], success: { text: 'Loaded 1 message type from /ws. /gizmo decodes now.', path: '/ws' } })
    expect(screen.getByText(/gizmo decodes now/)).toBeTruthy()
    expect(screen.getByText('resurrector dashboard --decoders /ws')).toBeTruthy()
    cleanup()
    const { container } = render(
      <DecoderNotice topics={[]} bagPath="/b.mcap" success={null} onDismissSuccess={() => {}} onLoaded={async () => {}} />,
    )
    expect(container.innerHTML).toBe('')
  })
})

describe('plottableTopics', () => {
  it('leaves out undecodable and image topics', () => {
    const nb = {
      bagTopics: [
        { name: '/gizmo', messageType: 'acme_msgs/msg/Gizmo', messageCount: 5 },
        { name: '/widget', messageType: 'acme_msgs/msg/Widget', messageCount: 5 },
        { name: '/cam', messageType: 'sensor_msgs/msg/Image', messageCount: 5 },
      ],
    }
    expect(plottableTopics(nb)).toEqual(['/gizmo', '/widget'])
    expect(plottableTopics({ ...nb, undecodableTopics: ['/gizmo'] })).toEqual(['/widget'])
  })
})

it('says why a bag has nothing for a cell, and makes no topic up', () => {
  // Would catch: + 3D scene adding bf["/lidar/points"].scene() to a bag
  // without point clouds.
  const topic = (name: string, messageType: string) => ({ name, messageType, messageCount: 5 })
  const one = { bagTopics: [topic('/imu', 'sensor_msgs/msg/Imu')] }
  expect(nothingFor('scene', one)).toBe('This bag has no point clouds')
  expect(nothingFor('image', one)).toBe('This bag has no camera topics')
  expect(nothingFor('search', one)).toBe('This bag has no camera topics')
  expect(nothingFor('sync', one)).toMatch(/needs two topics/)
  expect(nothingFor('plot', one)).toBeNull()
  expect(nothingFor('plot', { ...one, undecodableTopics: ['/imu'] })).toBe('This bag has no topics with fields to read')
  expect(nothingFor('plot', { bagTopics: [] })).toBe('This bag has no topics')
  expect(nothingFor('health', { bagTopics: [] })).toBeNull()
  expect(cellCommand({ id: 'c', type: 'scene' })).toBe('bf["…"].scene()')
})

it("a cell's topic list shows the cell's topic, though the bag can't offer it", async () => {
  // Would catch: /widget in the list over a command that says /gizmo, after
  // the definitions were gone.
  vi.spyOn(api, 'getTopicSeries').mockRejectedValue(new Error('no decoder for /gizmo'))
  render(
    <CellFeed
      cells={[{ id: 'a', type: 'plot', topic: '/gizmo' }]} bagId={1} allBags={[]} syncableTopics={[]} plottableTopics={['/widget']}
      imageTopics={[]} pointcloudTopics={[]} messageCountFor={() => 0} sceneAtSec={0} runtime={{}} cursorFor={() => null}
      onDelete={() => {}} onRuntime={() => {}} onPatchCell={() => {}} onCursor={() => {}} onToggleLink={() => {}}
      onOpenFrame={() => {}} onPlot={() => {}} onOtherFile={() => {}}
    />,
  )
  expect(screen.getByLabelText<HTMLSelectElement>('Cell topic').value).toBe('/gizmo')
  expect((await screen.findByRole('alert')).textContent).toBe('no decoder for /gizmo')
})
