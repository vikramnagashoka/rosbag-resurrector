import { useEffect, useState } from 'react'

interface AtRest<T> {
  data: T | null
  problem: string | null   // why there's no data
  loading: boolean
}

// useLatest for a request that follows the mouse: it's sent once `deps` have
// stood still for `ms`, and given up on as soon as they change. What was last
// answered stays until the next answer, so `data` says what it's about.
export function useAtRest<T>(
  load: ((signal: AbortSignal) => Promise<T>) | null, ms: number, deps: unknown[],
): AtRest<T> {
  const [state, setState] = useState<AtRest<T>>({ data: null, problem: null, loading: false })
  useEffect(() => {
    if (!load) {
      setState({ data: null, problem: null, loading: false })
      return
    }
    const request = new AbortController()
    const timer = window.setTimeout(() => {
      setState(prev => ({ ...prev, loading: true }))
      load(request.signal).then(
        data => { if (!request.signal.aborted) setState({ data, problem: null, loading: false }) },
        e => {
          if (!request.signal.aborted) setState({ data: null, problem: String(e?.message ?? e), loading: false })
        },
      )
    }, ms)
    return () => { window.clearTimeout(timer); request.abort() }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps)
  return state
}
