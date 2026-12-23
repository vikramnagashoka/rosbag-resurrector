import { useCallback, useEffect, useState } from 'react'

interface Loaded<T> {
  data: T | null
  problem: string | null   // why there's no data
  retry: () => void
}

// The request a page can't do without: its data, or why there is none.
// Neither while it's running. A page that only toasts the error has nothing
// to show once the toast is gone, and says "Loading..." for ever.
export function useLoad<T>(load: () => Promise<T>, deps: unknown[]): Loaded<T> {
  const [state, setState] = useState<{ data: T | null; problem: string | null }>({ data: null, problem: null })
  const [attempt, setAttempt] = useState(0)
  useEffect(() => {
    let live = true
    setState({ data: null, problem: null })
    load().then(
      data => { if (live) setState({ data, problem: null }) },
      e => { if (live) setState({ data: null, problem: String(e?.message ?? e) }) },
    )
    return () => { live = false }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [...deps, attempt])
  const retry = useCallback(() => setAttempt(n => n + 1), [])
  return { ...state, retry }
}
