import React from 'react'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { ApiError } from '../api'
import { useLoad } from './useLoad'

afterEach(cleanup)

it('retry starts over; refresh keeps what is there until the answer, and when there is none', async () => {
  // Would catch: a page taken down, and what was typed in it, by asking again.
  const load = vi.fn(async (): Promise<string> => 'one')
  function Page({ id }: { id: number }) {
    const { data, problem, retry, refresh } = useLoad(load, [id])
    return <><p>{data ?? problem ?? 'loading'}</p><button onClick={retry}>retry</button><button onClick={refresh}>refresh</button></>
  }
  const { container, rerender } = render(<Page id={1} />)
  const says = () => container.querySelector('p')!.textContent
  const click = async (name: string) => {
    fireEvent.click(screen.getByText(name))
    const meanwhile = says()
    await act(async () => {})
    return [meanwhile, says()]
  }
  expect(says()).toBe('loading')
  await act(async () => {})
  expect(says()).toBe('one')
  load.mockResolvedValue('two')
  expect(await click('refresh')).toEqual(['one', 'two'])
  load.mockRejectedValue(new Error('gone'))
  expect(await click('refresh')).toEqual(['two', 'two'])
  expect(await click('retry')).toEqual(['loading', 'gone'])
  expect(await click('refresh')).toEqual(['gone', 'gone'])
  load.mockResolvedValue('three')
  expect(await click('refresh')).toEqual(['gone', 'three'])

  // Another bag after a refresh is loaded as another bag. Asked for again
  // before the first answer, it still says what's wrong.
  load.mockReturnValueOnce(new Promise(() => {}))
  rerender(<Page id={2} />)
  expect(says()).toBe('loading')
  load.mockRejectedValue(new Error('no such bag'))
  expect(await click('refresh')).toEqual(['loading', 'no such bag'])
})

it('a refresh keeps the page when the dashboard can’t say, not when it says no', async () => {
  // Would catch: the report of a bag that was deleted or cut off since, with
  // nothing to tell; and a page taken down by an index that's busy.
  const load = vi.fn(async (): Promise<string> => 'one')
  function Page() {
    const { data, problem, refresh } = useLoad(load, [])
    return <button onClick={refresh}>{data ?? problem}</button>
  }
  render(<Page />)
  const says = async () => { await act(async () => {}); return screen.getByRole('button').textContent }
  expect(await says()).toBe('one')
  const after = async (status: number) => {
    load.mockRejectedValueOnce(new ApiError(status, `${status}`, ''))
    fireEvent.click(screen.getByRole('button'))
    return says()
  }
  for (const status of [0, 500, 503]) expect(await after(status)).toBe('one')
  expect(await after(404)).toBe('404')
  fireEvent.click(screen.getByRole('button'))
  expect(await says()).toBe('one')
  expect(await after(422)).toBe('422')
})
