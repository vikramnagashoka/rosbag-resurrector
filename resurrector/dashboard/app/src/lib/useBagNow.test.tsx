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
  useBagNow(held ? [held] : [], onOther, at)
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

it('a page behind another one doesn’t ask', async () => {
  const ask = vi.spyOn(api, 'getBag').mockResolvedValue(bag())
  render(<Page held={bag()} onOther={() => {}} />)
  const seen = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden')
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')) })
  expect(ask).not.toHaveBeenCalled()
  seen.mockReturnValue('visible')
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')) })
  expect(ask).toHaveBeenCalledTimes(1)
})

it('a file replaced twice before it is scanned is another file twice', async () => {
  // Would catch: the second recording's numbers under the third one's name.
  vi.spyOn(api, 'getBag').mockResolvedValue(bag({ file: '3', changed: true }))
  const onOther = vi.fn()
  render(<Page held={bag({ file: '2', changed: true })} onOther={onOther} />)
  await back()
  expect(onOther).toHaveBeenCalledTimes(1)
})

it('asks about every bag on the page, and tells once', async () => {
  // Would catch: a comparison that only knows of its own notebook's bag.
  const two = [bag(), bag({ id: 2 })]
  let now = [...two]
  const ask = vi.spyOn(api, 'getBag').mockImplementation(async id => now.find(b => b.id === id)!)
  const onOther = vi.fn()
  function Both() { useBagNow(two, onOther); return null }
  render(<Both />)
  await back()
  expect([ask.mock.calls.flat(), onOther.mock.calls.length]).toEqual([[1, 2], 0])
  now = [two[0], bag({ id: 2, file: '2' })]
  await back()
  expect(onOther).toHaveBeenCalledTimes(1)
  now = [bag({ file: '2' }), bag({ id: 2, file: '2' })]
  await back()
  expect(onOther).toHaveBeenCalledTimes(2)
})

it('after a change it asks until the file stays as it is', async () => {
  // Would catch: half a recording on the page for good, because it was still
  // being copied when the page got the focus.
  let file = 1
  const ask = vi.spyOn(api, 'getBag').mockImplementation(async () => bag({ file: String(file) }))
  const onOther = vi.fn()
  function Follows() {
    const [held, setHeld] = React.useState(bag())
    useBagNow([held], () => { onOther(); setHeld(bag({ file: String(file) })) })
    return null
  }
  const { unmount } = render(<Follows />)
  const asked = () => { const n = ask.mock.calls.length; ask.mockClear(); return n }
  await back()
  await wait(300_000)
  expect(asked()).toBe(1)              // nothing changed: nothing to follow

  file = 2
  await back()
  asked()
  file = 3
  await wait(4_900)
  expect([asked(), onOther.mock.calls.length]).toEqual([0, 1])
  await wait(100)
  expect([asked(), onOther.mock.calls.length]).toEqual([1, 2])
  file = 4
  await wait(9_900)                    // twice as long each time
  expect(asked()).toBe(0)
  await wait(100)
  expect([asked(), onOther.mock.calls.length]).toEqual([1, 3])
  await wait(300_000)
  expect([asked(), onOther.mock.calls.length]).toEqual([1, 3])

  // A recording that goes on: once a minute at most.
  const goesOn = window.setInterval(() => { file++ }, 1_000)
  for (let i = 0; i < 3; i++) { file++; await back() }   // one of them follows it, not three
  await wait(300_000)
  asked()
  await wait(600_000)
  expect(asked()).toBe(10)
  const seen = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden')
  await wait(600_000)
  expect(asked()).toBe(0)
  seen.mockReturnValue('visible')
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')) })
  expect(asked()).toBe(1)
  unmount()
  await wait(300_000)
  expect(asked()).toBe(0)
  window.clearInterval(goesOn)
})
