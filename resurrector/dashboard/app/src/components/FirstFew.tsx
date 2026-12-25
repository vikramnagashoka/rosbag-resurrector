import React, { useState } from 'react'

// A list's first entries and a button for the rest, so it stays short
// without hiding that there is more: a box that scrolls looks complete where
// the system hides its scroll bars.

/** The entries to show, and the button (null when they are all of them). */
export function useFirstFew<T>(items: T[], count: number, what: string): [T[], React.ReactNode] {
  const [all, setAll] = useState(false)
  if (items.length <= count) return [items, null]
  return [all ? items : items.slice(0, count), (
    <button type="button" className="nb-more" aria-expanded={all} onClick={() => setAll(a => !a)}>
      {all ? `Show the first ${count} only` : `Show all ${items.length} ${what}`}
    </button>
  )]
}

export default function FirstFew<T>({ items, count, what, children }: {
  items: T[]
  count: number
  what: string                                   // plural, for the button: "issues"
  children: (item: T, index: number) => React.ReactNode
}) {
  const [shown, more] = useFirstFew(items, count, what)
  return <>{shown.map(children)}{more}</>
}
