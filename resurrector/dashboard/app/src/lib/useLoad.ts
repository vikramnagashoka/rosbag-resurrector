import { useCallback, useEffect, useRef, useState } from 'react'
import { ApiError } from '../api'

interface State<T> {
  data: T | null
  problem: string | null   // why there's no data
  answered: boolean        // the problem is with what was asked for: isAnswer
}
interface Loaded<T> extends State<T> {
  retry: () => void
  refresh: () => void      // retry, with what's there on screen until the answer
}

// Whether this error is about what was asked for. One of a stopped dashboard or
// a busy index says nothing about it.
export const isAnswer = (e: unknown): e is ApiError => e instanceof ApiError && e.status >= 400 && e.status < 500

// `next`, or `prev` when nothing in it changed, so nothing is drawn or asked for again.
export const kept = <T>(prev: T, next: T): T => (JSON.stringify(prev) === JSON.stringify(next) ? prev : next)

const NOTHING = { data: null, problem: null, answered: false }

// The request a page can't do without: its data, or why there is none.
// Neither while it's running. A page that only toasts the error has nothing
// to show once the toast is gone, and says "Loading..." for ever.
export function useLoad<T>(load: () => Promise<T>, deps: unknown[]): Loaded<T> {
  const [state, setState] = useState<State<T>>(NOTHING)
  const [attempt, setAttempt] = useState(0)
  const quiet = useRef(false)
  useEffect(() => {
    let live = true
    const keep = quiet.current
    quiet.current = false
    if (!keep) setState(NOTHING)
    load().then(
      data => { if (live) setState(prev => kept(prev, { data, problem: null, answered: false })) },
      e => {
        if (live) {
          setState(prev => (keep && !isAnswer(e) && prev.data !== null ? prev
            : { data: null, problem: String(e?.message ?? e), answered: isAnswer(e) }))
        }
      },
    )
    return () => { live = false }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [...deps, attempt])
  const retry = useCallback(() => setAttempt(n => n + 1), [])
  const refresh = useCallback(() => { quiet.current = true; retry() }, [retry])
  return { ...state, retry, refresh }
}
