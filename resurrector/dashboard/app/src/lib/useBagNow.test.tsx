// When a page asks whether its bag is still the one it shows.

import React from 'react'
import { act, cleanup, render } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { api, type Bag } from '../api'
import { useBagNow } from './useBagNow'

beforeEach(() => { vi.useFakeTimers() })
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks() })

const bag = (over: Partial<Bag> = {}) => ({ id: 1, path: '/a.mcap', fingerprint: 'f', file: '1', changed: false, missing: false, ...over } as Bag)
const wait = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })
const back = () => act(async () => { window.dispatchEvent(new Event('focus')) })

function Page({ held, at, onOther }: { held: Bag | null; at?: number | null; onOther: () => void }) {
  useBagNow(held, onOther, at)
  return null
}

it('asks when the page is back in front, and tells of another file only', async () => {
  // Would catch: the numbers of a recording that was replaced while the
  // person was in the program that wrote the new one.
  const ask = vi.spyOn(api, 'getBag').mockResolvedValue(bag())
  const onOther = vi.fn()
  const { rerender } = render(<Page held={bag()} onOther={onOther} />)
  await back()
  expect([ask.mock.calls.length, onOther.mock.calls.length]).toEqual([1, 0])
  for (const [i, now] of [bag({ file: '2', changed: true }), bag({ missing: true, file: '' }), bag({ path: '/b.mcap' })].entries()) {
    ask.mockResolvedValue(now)
    await back()
    expect(onOther).toHaveBeenCalledTimes(i + 1)
  }

  // An answer about a bag the page has left, and a dashboard that's gone.
  let answer: (b: Bag) => void
  ask.mockReturnValue(new Promise(done => { answer = done }))
  await back()
  rerender(<Page held={bag({ id: 2 })} onOther={onOther} />)
  await act(async () => answer(bag({ file: '3' })))
  ask.mockRejectedValue(new Error('gone'))
  await back()
  rerender(<Page held={null} onOther={onOther} />)
  await back()
  expect([ask.mock.calls.length, onOther.mock.calls.length]).toEqual([6, 3])
})

it('asks when the time cursor rests, every few seconds at most', async () => {
  // Would catch: a request for every move of the mouse.
  const ask = vi.spyOn(api, 'getBag').mockResolvedValue(bag())
  const held = bag(), onOther = vi.fn()
  const { rerender } = render(<Page held={held} at={null} onOther={onOther} />)
  await wait(10_000)
  expect(ask).not.toHaveBeenCalled()
  for (let i = 0; i < 10; i++) { rerender(<Page held={held} at={i} onOther={onOther} />); await wait(50) }
  expect(ask).not.toHaveBeenCalled()
  await wait(300)
  expect(ask).toHaveBeenCalledTimes(1)
  for (let i = 0; i < 8; i++) { rerender(<Page held={held} at={20 + i} onOther={onOther} />); await wait(500) }
  expect(ask).toHaveBeenCalledTimes(1)
  await wait(5_000)
  expect(ask).toHaveBeenCalledTimes(2)
})
