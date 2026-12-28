import { createContext, useContext, useEffect, useState } from 'react'
import { useSearchParams } from 'react-router-dom'

// The address as a page's state: a reload, Back and a copied link show the
// same. Replaced, not added to, so Back still leaves the page.
export function useAddress() {
  const [params, setParams] = useSearchParams()
  const set = (change: Record<string, string | null>) => setParams(now => {
    const next = new URLSearchParams(now)
    for (const [name, value] of Object.entries(change)) {
      if (value) next.set(name, value)
      else next.delete(name)
    }
    return next
  }, { replace: true })
  return [params, set] as const
}

// What a reload, Back and another tab of the page keep, and a copied address
// leaves out: how a view is set up. The page holds it in its history entry.
interface Held {
  view: Record<string, unknown>   // as it was when the page opened, and since
  keep: (name: string, value: unknown) => void
}
export const HeldView = createContext<Held>({ view: {}, keep: () => {} })

export function useKept<T>(name: string, first: T, own?: Held) {
  const page = useContext(HeldView)
  const { view, keep } = own ?? page
  const [value, setValue] = useState<T>(() => (name in view ? view[name] as T : first))
  useEffect(() => {
    if (value !== (name in view ? view[name] : first)) keep(name, value)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [value])
  return [value, setValue] as const
}
