import React from 'react'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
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
