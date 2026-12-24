import { useCallback, useEffect, useRef } from 'react'
import { api, Bag, bagState } from '../api'

const REST_MS = 300
const PAUSE_MS = 5000

// A bag's file can be replaced, moved or scanned while a page shows it. This
// asks how it is when the page gets the focus back and when the time cursor
// (`at`) rests, at most every few seconds, and calls `onOther` when it isn't
// as `bag` any more. The function it returns asks at once.
export function useBagNow(bag: Bag | null | undefined, onOther: () => void, at?: number | null): () => void {
  const held = useRef(bag), tell = useRef(onOther), asked = useRef(0)
  held.current = bag
  tell.current = onOther

  const ask = useCallback(() => {
    const id = held.current?.id
    if (id === undefined) return
    asked.current = Date.now()
    api.getBag(id).then(
      now => { if (held.current?.id === id && bagState(held.current) !== bagState(now)) tell.current() },
      () => { /* what the page shows says what's wrong */ },
    )
  }, [])

  useEffect(() => {
    const back = () => { if (document.visibilityState === 'visible') ask() }
    window.addEventListener('focus', back)
    document.addEventListener('visibilitychange', back)
    return () => {
      window.removeEventListener('focus', back)
      document.removeEventListener('visibilitychange', back)
    }
  }, [ask])

  useEffect(() => {
    if (at == null) return
    const timer = window.setTimeout(ask, Math.max(REST_MS, asked.current + PAUSE_MS - Date.now()))
    return () => window.clearTimeout(timer)
  }, [ask, at])

  return ask
}
