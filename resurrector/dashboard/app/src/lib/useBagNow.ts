import { useCallback, useEffect, useRef } from 'react'
import { api, Bag, bagState } from '../api'

const REST_MS = 300
const PAUSE_MS = 5000
const LONGEST_MS = 60_000

// A bag's file can be replaced, moved or scanned while a page shows it. This
// asks how the page's bags are when it gets the focus back and when the time
// cursor (`at`) rests, at most every few seconds, and calls `onOther` when one
// isn't as in `bags` any more. Then it asks again until the file stays as it
// is: one that is being copied reads only once it's all there. The function
// it returns asks at once.
export function useBagNow(bags: Bag[], onOther: () => void, at?: number | null): () => void {
  const held = useRef(bags), tell = useRef(onOther), asked = useRef(0), next = useRef(0)
  held.current = bags
  tell.current = onOther

  const look = useCallback((wait: number) => {
    if (!held.current.length || document.visibilityState !== 'visible') return
    asked.current = Date.now()
    let told = false
    for (const { id } of held.current) {
      api.getBag(id).then(
        now => {
          const was = held.current.find(b => b.id === id)
          if (!was || told || bagState(was) === bagState(now)) return
          told = true   // once for all of them
          tell.current()
          window.clearTimeout(next.current)
          next.current = window.setTimeout(() => look(Math.min(2 * wait, LONGEST_MS)), wait)
        },
        () => { /* what the page shows says what's wrong */ },
      )
    }
  }, [])
  const ask = useCallback(() => look(PAUSE_MS), [look])

  useEffect(() => {
    window.addEventListener('focus', ask)
    document.addEventListener('visibilitychange', ask)
    return () => {
      window.removeEventListener('focus', ask)
      document.removeEventListener('visibilitychange', ask)
      window.clearTimeout(next.current)
    }
  }, [ask])

  useEffect(() => {
    if (at == null) return
    const timer = window.setTimeout(ask, Math.max(REST_MS, asked.current + PAUSE_MS - Date.now()))
    return () => window.clearTimeout(timer)
  }, [ask, at])

  return ask
}
