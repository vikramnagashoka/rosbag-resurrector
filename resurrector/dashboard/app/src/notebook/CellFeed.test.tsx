// One cell that fails is that cell's trouble. They are kept in the browser, so
// a failure that takes the page away takes it away again after a reload.

import React from 'react'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { Cell } from './types'

let broken = true
vi.mock('./cells/SceneCell', () => ({ default: ({ topic }: { topic: string }) => {
  if (broken) throw new TypeError("Cannot read properties of null (reading 'isVector3')")
  return <p>the scene of {topic}</p>
} }))
vi.mock('./cells/StatsCell', () => ({ default: () => <p>the numbers</p> }))
import CellFeed from './CellFeed'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

it('shows the other cells beside one that fails, and that one once it can', () => {
  vi.spyOn(console, 'error').mockImplementation(() => {})
  const no = () => {}
  const feed = (topic: string) => (
    <CellFeed
      cells={[{ id: 'a', type: 'scene', topic }, { id: 'b', type: 'stats', topic: '/imu' }] as Cell[]}
      bagId={1} allBags={[]} syncableTopics={[]} plottableTopics={['/imu']} imageTopics={[]} pointcloudTopics={['/a', '/b']} messageCountFor={() => 1}
      sceneAtSec={1} runtime={{}} cursorFor={() => null} onDelete={no} onRuntime={no} onPatchCell={no} onCursor={no}
      onToggleLink={no} onOpenFrame={no} onPlot={no} onOtherFile={no}
    />)
  const { rerender } = render(feed('/a'))
  expect(screen.getByRole('alert').textContent).toContain("Cannot read properties of null (reading 'isVector3')")
  expect(screen.getByText('the numbers')).toBeTruthy()
  broken = false
  rerender(feed('/b'))   // another topic picked in its header
  expect(screen.getByText('the scene of /b')).toBeTruthy()
  broken = true
  rerender(feed('/a'))
  broken = false
  fireEvent.click(screen.getByText('Try again'))
  expect(screen.getByText('the scene of /a')).toBeTruthy()
})
