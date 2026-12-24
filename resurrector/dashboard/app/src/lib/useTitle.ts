import { useEffect } from 'react'

// Names what a page shows in the browser's tab, history and bookmarks: two
// bags open in two tabs read the same without it.
export function useTitle(what: string | null | undefined) {
  useEffect(() => {
    if (!what) return
    const before = document.title
    document.title = `${what} · RosBag Resurrector`
    return () => { document.title = before }
  }, [what])
}
