import { useEffect, useLayoutEffect, useRef, useState } from 'react'

// A command on one line with a copy button (SearchCell's install banners,
// the Help page's agent card).
//
// The clipboard API is missing on plain http from a LAN address (it needs a
// secure context), and writeText can reject (permissions, an unfocused
// document). Then the command is selected in place and the button says
// which keys copy it, so the user is never left with a button that did
// nothing.

export const COPIED_MS = 1400
export const MANUAL_MS = 4000

export function isMac(): boolean {
  const nav = navigator as Navigator & { userAgentData?: { platform?: string } }
  const platform = nav.userAgentData?.platform || navigator.platform || navigator.userAgent
  return /mac|iphone|ipad/i.test(platform)
}

type CopyState = 'idle' | 'copied' | 'manual'

export default function CopyCommand({
  cmd, rowClassName, copyClassName,
}: {
  cmd: string
  // Extra class names, so older selectors (.nb-cell-banner-cmd/-copy) keep matching.
  rowClassName?: string
  copyClassName?: string
}) {
  const [state, setState] = useState<CopyState>('idle')
  const [scrolls, setScrolls] = useState(false)
  const codeRef = useRef<HTMLElement>(null)
  const timer = useRef<number | undefined>(undefined)
  useEffect(() => () => window.clearTimeout(timer.current), [])

  // A command wider than its row scrolls sideways; keyboard users reach the
  // scroller only if it takes focus.
  useLayoutEffect(() => {
    const el = codeRef.current
    if (!el) return
    const measure = () => setScrolls(el.scrollWidth > el.clientWidth)
    measure()
    const observer = new ResizeObserver(measure)
    observer.observe(el)
    return () => observer.disconnect()
  }, [cmd])

  const keys = isMac() ? '⌘C' : 'Ctrl+C'

  function show(next: CopyState, ms: number) {
    window.clearTimeout(timer.current)
    setState(next)
    timer.current = window.setTimeout(() => setState('idle'), ms)
  }

  function selectCommand() {
    const el = codeRef.current
    const selection = window.getSelection()
    if (!el || !selection) return
    const range = document.createRange()
    range.selectNodeContents(el)
    selection.removeAllRanges()
    selection.addRange(range)
  }

  function fail() {
    selectCommand()
    show('manual', MANUAL_MS)
  }

  function copy() {
    const clipboard = navigator.clipboard
    if (!clipboard?.writeText) { fail(); return }
    let written: Promise<void>
    try {
      written = clipboard.writeText(cmd)
    } catch {
      fail(); return
    }
    Promise.resolve(written).then(() => show('copied', COPIED_MS), fail)
  }

  const label = state === 'copied' ? 'copied ✓' : state === 'manual' ? `press ${keys}` : 'copy'
  const announcement = state === 'copied' ? 'Copied' : state === 'manual' ? `Press ${keys} to copy` : ''

  return (
    <div className={['nb-cmd-row', rowClassName].filter(Boolean).join(' ')}>
      <code ref={codeRef} tabIndex={scrolls ? 0 : undefined}>{cmd}</code>
      <button
        type="button"
        className={['nb-cmd-copy', copyClassName].filter(Boolean).join(' ')}
        aria-label={`Copy: ${cmd}`}
        onClick={copy}
      >{label}</button>
      <span className="nb-sr-only" aria-live="polite">{announcement}</span>
    </div>
  )
}
