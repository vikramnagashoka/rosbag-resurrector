import React, { useEffect, useRef } from 'react'
import { CommandEntry } from './commands'

// The list floating above the command input. The highlighted row is what
// Enter runs; the arrow keys move it (NotebookWorkspace), and clicking a row
// runs that one. The input keeps the focus and names the row through
// aria-activedescendant.

// Enough to browse a bag with many topics; typing narrows the rest.
export const PALETTE_ROWS = 60

export const paletteRowId = (i: number) => `nb-palette-row-${i}`

export default function CommandPalette({
  entries, active, onRun,
}: {
  entries: CommandEntry[]
  active: number
  onRun: (e: CommandEntry) => void
}) {
  const activeRef = useRef<HTMLButtonElement>(null)
  useEffect(() => { activeRef.current?.scrollIntoView?.({ block: 'nearest' }) }, [active, entries])
  const more = entries.length - PALETTE_ROWS

  return (
    <div className="nb-palette" id="nb-palette" role="listbox" aria-label="Command palette">
      {entries.slice(0, PALETTE_ROWS).map((e, i) => (
        <button
          key={e.id}
          id={paletteRowId(i)}
          ref={i === active ? activeRef : undefined}
          className={`nb-palette-row${i === active ? ' top' : ''}${e.makeCell ? '' : ' problem'}`}
          role="option"
          tabIndex={-1}
          aria-selected={i === active}
          aria-disabled={!e.makeCell}
          // mousedown (not click) so it fires before the input's blur closes us.
          onMouseDown={ev => { ev.preventDefault(); onRun(e) }}
        >
          <span className="nb-palette-kind">{e.kind}</span>
          <span className="nb-palette-cmd">{e.cmd}</span>
          <span className="nb-palette-desc">{e.description}</span>
        </button>
      ))}
      {more > 0 && <div className="nb-palette-empty">{more} more. Type part of a topic&apos;s name to narrow the list.</div>}
    </div>
  )
}
