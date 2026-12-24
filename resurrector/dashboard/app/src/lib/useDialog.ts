import { RefObject, useEffect, useRef, useState } from 'react'

const FOCUSABLE = 'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), '
  + 'textarea:not([disabled]), [tabindex]:not([tabindex="-1"])'

// What makes an overlay a dialog for keyboard and screen-reader users: it
// takes the focus when it opens, Tab stays inside, Escape closes it, and the
// focus goes back to what opened it. Spread the result on the dialog's box
// and give it an aria-label or aria-labelledby.
export function useDialog(onClose: () => void): {
  ref: RefObject<HTMLDivElement>
  role: 'dialog'
  'aria-modal': true
  tabIndex: -1
} {
  const ref = useRef<HTMLDivElement>(null)
  // Read while rendering: an autoFocus field inside takes it before any effect.
  const [opener] = useState(() => document.activeElement as HTMLElement | null)
  const close = useRef(onClose)
  close.current = onClose

  useEffect(() => {
    if (!ref.current?.contains(document.activeElement)) ref.current?.focus()

    function onKey(e: KeyboardEvent) {
      const box = ref.current
      if (!box || e.defaultPrevented) return
      if (e.key === 'Escape') {
        e.preventDefault()
        close.current()
      } else if (e.key === 'Tab') {
        const stops = [...box.querySelectorAll<HTMLElement>(FOCUSABLE)]
        const first = stops[0], last = stops[stops.length - 1]
        const at = document.activeElement
        const inside = box.contains(at)
        if (!stops.length) e.preventDefault()
        else if (e.shiftKey && (!inside || at === first || at === box)) { e.preventDefault(); last.focus() }
        else if (!e.shiftKey && (!inside || at === last)) { e.preventDefault(); first.focus() }
      }
    }
    document.addEventListener('keydown', onKey)
    return () => {
      document.removeEventListener('keydown', onKey)
      if (opener?.isConnected && !opener.closest('[role="dialog"]')) opener.focus()
    }
  }, [])

  return { ref, role: 'dialog', 'aria-modal': true, tabIndex: -1 }
}
