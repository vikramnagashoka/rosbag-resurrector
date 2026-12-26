import { useEffect, useRef } from 'react'

// Calls `look` when the page is back in front. Bags, datasets and frame
// indexes are made in a terminal too, and the page shouldn't need a reload to
// show them.
export function useOnReturn(look: () => void) {
  const now = useRef(look)
  now.current = look
  useEffect(() => {
    const back = () => { if (document.visibilityState === 'visible') now.current() }
    window.addEventListener('focus', back)
    document.addEventListener('visibilitychange', back)
    return () => {
      window.removeEventListener('focus', back)
      document.removeEventListener('visibilitychange', back)
    }
  }, [])
}
