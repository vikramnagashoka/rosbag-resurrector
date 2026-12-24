// The camera slider of a damaged bag ends at the last frame there is.

import React from 'react'
import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { api } from '../../api'
import ImageCell from './ImageCell'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

const cell = (frame: number) => <ImageCell bagId={1} topic="/cam" frameCount={150} frame={frame} onSetFrame={() => {}} />

it('offers the frames that can be shown and says how many can’t', async () => {
  // Would catch: 24 positions at the end of the slider that all fail, on a
  // bag whose damage took 24 of 150 frames.
  const ask = vi.spyOn(api, 'getCameraFrameTime').mockResolvedValue({ t_sec: 1, frames: 126 })
  render(cell(149))
  expect((await screen.findByRole('alert')).textContent).toBe(
    '24 of the 150 frames can’t be shown: they are in damaged parts of the bag.')
  const slider = screen.getByLabelText('Frame scrubber') as HTMLInputElement
  expect([slider.max, slider.value]).toEqual(['125', '125'])
  expect(screen.getByRole('img').getAttribute('src')).toContain('/frame/125')
  cleanup()

  ask.mockResolvedValue({ t_sec: 1, frames: 150 })
  render(cell(149))
  await vi.waitFor(() => expect(ask).toHaveBeenCalledTimes(3))
  expect((screen.getByLabelText('Frame scrubber') as HTMLInputElement).max).toBe('149')
  expect(screen.queryByRole('alert')).toBeNull()
})
