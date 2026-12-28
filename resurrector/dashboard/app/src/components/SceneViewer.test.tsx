// The scene's own controls, when the bag's file is written again. jsdom has no
// WebGL, so the canvas is left out and the check for it is told there is one.

import React from 'react'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
vi.hoisted(() => {
  HTMLCanvasElement.prototype.getContext = (() => ({})) as never
})
vi.mock('three', async real => ({
  ...await real<object>(),
  WebGLRenderer: class { setSize() {} clear() {} dispose() {} },
}))
vi.mock('@react-three/fiber', () => ({ Canvas: () => null, useFrame: () => {}, useThree: () => ({}) }))
vi.mock('@react-three/drei', () => ({ OrbitControls: () => null, Grid: () => null, Html: () => null }))
import { api } from '../api'
import { BagFile } from '../lib/bagFile'
import SceneViewer from './SceneViewer'

const topics = (over: object = {}) => ({ tf: ['/tf'], tf_static: [], pointclouds: ['/lidar', '/depth'], images: ['/cam'], markers: [], silent: [], ...over })
beforeEach(() => {
  vi.spyOn(api, 'listSceneTopics').mockResolvedValue(topics())
  vi.spyOn(api, 'getSceneTfTree').mockResolvedValue({ time_ns: 0, edges: [], frames: [], roots: [], static_count: 0, dynamic_count: 0, ignored: {}, failed: 0, left_out: [] })
  vi.spyOn(api, 'getScenePointCloud').mockResolvedValue({ frame_id: '', time_ns: 0, n_points: 0, n_recorded: 0, points: [], t_sec: 0, transforms: null })
  vi.spyOn(api, 'getCameraFrameAt').mockResolvedValue({ frame_index: 0, dt_ns: 0 } as never)
  vi.spyOn(api, 'getUrdfFromBag').mockResolvedValue({ urdf: '<robot/>', topic: '/robot_description' } as never)
  vi.spyOn(api, 'getUrdfByPath').mockResolvedValue({ urdf: '<robot/>', path: '/r.urdf' } as never)
})
afterEach(() => { cleanup(); vi.restoreAllMocks() })

const scene = (file: string) => <BagFile.Provider value={file}><SceneViewer bagId={1} bagDurationSec={2} /></BagFile.Provider>
const answered = () => act(async () => { await new Promise(done => setTimeout(done)) })
const cloud = () => (screen.getByLabelText(/^Cloud/) as HTMLSelectElement).value

it('keeps the part that was hidden and the one that was picked', async () => {
  // Would catch: the point cloud back in the scene that it was hidden from.
  const { rerender } = render(scene('1'))
  await answered()
  expect(cloud()).toBe('/lidar')
  fireEvent.change(screen.getByLabelText(/^Cloud/), { target: { value: '/depth' } })
  rerender(scene('2'))
  await answered()
  expect(cloud()).toBe('/depth')
  fireEvent.click(screen.getByTitle('Hide point cloud'))
  rerender(scene('3'))
  await answered()
  expect(cloud()).toBe('')
})

it('says which transforms are not read, also where nothing is drawn', async () => {
  // Would catch: "No /tf ..." for a bag with /robot1/tf, and not a word about it.
  const tree = { time_ns: 0, edges: [], frames: [], roots: [], static_count: 0, dynamic_count: 0, ignored: {}, failed: 0, left_out: ['/robot1/tf'] }
  vi.mocked(api.getSceneTfTree).mockResolvedValue(tree)
  for (const t of [topics(), topics({ tf: [], pointclouds: [], images: [] })]) {
    vi.mocked(api.listSceneTopics).mockResolvedValue(t)
    const { container, unmount } = render(scene('1'))
    await answered()
    expect(container.textContent).toContain('/robot1/tf left out: only /tf and /tf_static are read.')
    unmount()
  }
})

it('says that a marker message was cut short, beside what of it is not drawn', async () => {
  // Would catch: half a map's markers drawn without a word.
  const warning = 'This message was cut short: only what is there of its markers is drawn'
  vi.mocked(api.listSceneTopics).mockResolvedValue(topics({ markers: ['/marks'] }))
  vi.spyOn(api, 'getSceneMarkers').mockResolvedValue({ time_ns: 0, t_sec: 0, transforms: null, n_markers: 0, markers: [], warning } as never)
  const { container } = render(scene('1'))
  await answered()
  if (!container.textContent!.includes(warning)) {
    fireEvent.change(screen.getByLabelText(/^Markers/), { target: { value: '/marks' } })
    await answered()
  }
  expect(container.textContent).toContain(warning)
})

it('keeps the robot model hidden', async () => {
  const { rerender } = render(scene('1'))
  await answered()
  fireEvent.click(screen.getByText('Hide URDF'))
  rerender(scene('2'))
  await answered()
  expect(screen.queryByText('Hide URDF')).toBeNull()
})

it('keeps the robot model that was loaded', async () => {
  // Would catch: the bag's own model in place of the one typed in.
  const { rerender } = render(scene('1'))
  await answered()
  expect(screen.getByText('auto-loaded from /robot_description')).toBeTruthy()
  const path = screen.getByPlaceholderText(/robot\.urdf/)
  fireEvent.change(path, { target: { value: '/r.urdf' } })
  fireEvent.keyDown(path, { key: 'Enter' })
  await answered()
  rerender(scene('2'))
  await answered()
  expect(screen.getByText('loaded from /r.urdf')).toBeTruthy()

  // One that couldn't be read is no choice: the new file's own is shown.
  vi.mocked(api.getUrdfByPath).mockRejectedValue(new Error('no such file'))
  fireEvent.keyDown(path, { key: 'Enter' })
  await answered()
  expect(screen.getByText('error: Error: no such file')).toBeTruthy()
  rerender(scene('4'))
  await answered()
  expect(screen.getByText('auto-loaded from /robot_description')).toBeTruthy()
})

it('ends where a shorter recording ends', async () => {
  // Would catch: a time past the end, which shows a scene with nothing in it.
  const at = (sec: number, file: string) => (
    <BagFile.Provider value={file}><SceneViewer bagId={1} bagDurationSec={sec} /></BagFile.Provider>)
  const { rerender } = render(at(20, '1'))
  await answered()
  fireEvent.change(screen.getByLabelText(/^Time/), { target: { value: '12' } })
  rerender(at(5, '2'))
  await answered()
  expect(screen.getByText('5.00s')).toBeTruthy()
  expect(vi.mocked(api.getScenePointCloud).mock.lastCall![2]!.tSec).toBe(5)
})
