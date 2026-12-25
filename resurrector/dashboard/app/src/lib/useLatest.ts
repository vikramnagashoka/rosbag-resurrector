import { useEffect, useState } from 'react'

interface Latest<T> {
  data: T | null
  problem: string | null   // why there's no data
  loading: boolean
}

// useLoad for a part of a view that follows a slider: what it shows stays
// until the next answer, an answer that comes late is dropped, and a problem
// is gone once a later request works. `load` is null when there's nothing to
// ask for.
export function useLatest<T>(load: (() => Promise<T>) | null, deps: unknown[]): Latest<T> {
  const [state, setState] = useState<Latest<T>>({ data: null, problem: null, loading: false })
  useEffect(() => {
    if (!load) {
      setState({ data: null, problem: null, loading: false })
      return
    }
    let live = true
    setState(prev => ({ ...prev, loading: true }))
    load().then(
      data => { if (live) setState({ data, problem: null, loading: false }) },
      e => { if (live) setState({ data: null, problem: String(e?.message ?? e), loading: false }) },
    )
    return () => { live = false }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps)
  return state
}
