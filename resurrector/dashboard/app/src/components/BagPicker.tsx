import React, { useState } from 'react'
import { Bag, bagLabel } from '../api'

// The bags to work with, as chips: a click puts one in, another takes it out.
// A long library shows the chosen ones and the first matches of a filter:
// four hundred chips can't be read.

const SHOW_ALL = 12
const FIRST = 8

const CLASSIC: Record<'chip' | 'on' | 'input' | 'note', React.CSSProperties> = {
  chip: {
    background: '#21262d', border: '1px solid #30363d', borderRadius: 16, padding: '6px 14px',
    color: '#e1e4e8', cursor: 'pointer', fontSize: 12, overflowWrap: 'anywhere',
  },
  on: { background: '#1f6feb22', border: '1px solid #1f6feb' },
  input: {
    background: '#0d1117', border: '1px solid #30363d', borderRadius: 6, padding: '6px 10px',
    color: '#e1e4e8', fontSize: 12, minWidth: 0,
  },
  note: { color: '#8b949e', fontSize: 12 },
}

export default function BagPicker({ bags, chosen, onToggle, label, classic = false }: {
  bags: Bag[]
  chosen: number[]
  onToggle: (bag: Bag) => void
  label: string        // what the group is, for screen readers
  classic?: boolean    // the dark pages' look
}) {
  const [filter, setFilter] = useState('')
  const long = bags.length > SHOW_ALL
  const words = filter.toLowerCase().split(/\s+/).filter(Boolean)
  const isOn = (b: Bag) => chosen.includes(b.id)
  const rest = bags.filter(b => !isOn(b))
  const matches = words.length
    ? rest.filter(b => words.every(w => `${bagLabel(b)} ${b.path}`.toLowerCase().includes(w)))
    : rest
  const shown = long ? [...bags.filter(isOn), ...matches.slice(0, FIRST)] : bags
  const more = matches.length - FIRST

  return (
    <div role="group" aria-label={label} className={classic ? undefined : 'nb-cmp-bags'} style={classic ? { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 8 } : undefined}>
      {!classic && <span className="nb-cmp-lbl">Bags</span>}
      {long && (
        <input
          type="search" value={filter} onChange={e => setFilter(e.target.value)}
          placeholder="Part of a name or folder" aria-label={`Filter ${label.toLowerCase()}`} spellCheck={false}
          // In a form, Enter would send it.
          onKeyDown={e => { if (e.key === 'Enter') e.preventDefault() }}
          className={classic ? undefined : 'nb-scan-input'} style={classic ? CLASSIC.input : undefined}
        />
      )}
      {shown.map(b => {
        const gone = !!b.missing && !isOn(b)   // one that's chosen can still be taken out
        return (
          <button
            key={b.id} type="button" onClick={() => onToggle(b)} disabled={gone} aria-pressed={isOn(b)}
            title={b.missing ? `The file isn’t at ${b.path} any more` : b.path}
            className={classic ? undefined : `nb-cmp-bagchip${isOn(b) ? ' on' : ''}`}
            style={classic ? {
              ...CLASSIC.chip, ...(isOn(b) && CLASSIC.on), ...(gone && { color: '#8b949e', cursor: 'not-allowed' }),
            } : undefined}
          >
            {bagLabel(b)}{b.missing && ' (file missing)'}
          </button>
        )
      })}
      {long && (more > 0 || !matches.length) && (
        <span role="status" className={classic ? undefined : 'nb-panel-sub'} style={classic ? CLASSIC.note : { fontSize: 12 }}>
          {more > 0 ? `and ${more.toLocaleString('en-US')} more` : words.length ? `No other bag matches “${filter.trim()}”` : ''}
        </span>
      )}
    </div>
  )
}
