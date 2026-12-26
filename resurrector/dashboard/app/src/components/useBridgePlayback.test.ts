import { expect, it } from 'vitest'
import type { BridgePlayback } from '../api'
import { playbackText } from './useBridgePlayback'

it.each([
  [20, 12, 'Playing: 12.0 s of 20.0 s, 1x'],
  [0.039, 0.012, 'Playing: 0.012 s of 0.039 s, 1x'],  // it said 0.0 s of 0.0 s
])('a bag of %d s', (duration_sec, position_sec, text) => {
  const p = { mode: 'playback', state: 'playing', progress: 0.5, speed: 1, duration_sec, position_sec } as BridgePlayback
  expect(playbackText(p)).toBe(text)
})
