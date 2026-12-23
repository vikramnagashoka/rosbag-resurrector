import React, { useState } from 'react'

// A list's first entries and a button for the rest, so a cell stays short
// without hiding that there is more.
export default function FirstFew<T>({ items, count, what, children }: {
  items: T[]
  count: number
  what: string                                   // plural, for the button: "issues"
  children: (item: T, index: number) => React.ReactNode
}) {
  const [all, setAll] = useState(false)
  return (
    <>
      {(all ? items : items.slice(0, count)).map(children)}
      {items.length > count && (
        <button type="button" className="nb-more" aria-expanded={all} onClick={() => setAll(a => !a)}>
          {all ? `Show the first ${count} only` : `Show all ${items.length} ${what}`}
        </button>
      )}
    </>
  )
}
