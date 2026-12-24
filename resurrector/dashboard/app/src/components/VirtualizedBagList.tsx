// Virtualized bag list — v0.6.0 (Sub-feature C.7)
//
// Library scrolls smoothly past thousands of indexed bags by rendering
// only the rows currently in view. Uses react-window v2's List
// component with a fixed row height.
//
// Activation threshold: when bags.length > VIRTUALIZE_AT, switches to
// virtualized rendering. Below that, the original flat map is fine —
// virtualization adds DOM-recycling overhead that's only worth it on
// large lists.

import { CSSProperties, memo, useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { List, type RowComponentProps } from 'react-window'

import { Bag, bagLabel } from '../api'
import { count } from '../lib/format'
import HealthBadge from './HealthBadge'

const VIRTUALIZE_AT = 100  // < 100 bags: render flat. >= 100: virtualize.
const ROW_HEIGHT = 92      // the bag card and the space under it
const NARROW = 560         // px: on a phone the numbers take two lines
const NARROW_ROW_HEIGHT = 114

function useRowHeight(): number {
  const [narrow, setNarrow] = useState(window.innerWidth < NARROW)
  useEffect(() => {
    const onResize = () => setNarrow(window.innerWidth < NARROW)
    window.addEventListener('resize', onResize)
    return () => window.removeEventListener('resize', onResize)
  }, [])
  return narrow ? NARROW_ROW_HEIGHT : ROW_HEIGHT
}

function formatSize(bytes: number): string {
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let size = bytes
  for (const unit of units) {
    if (size < 1024) return `${size.toFixed(1)} ${unit}`
    size /= 1024
  }
  return `${size.toFixed(1)} PB`
}

interface BagRowProps {
  bag: Bag
  height: number
  onRemove?: (bag: Bag) => void
}

const nameStyle: CSSProperties = {
  fontSize: 'var(--text-lg)',
  fontWeight: 600,
  color: 'var(--color-text)',
  marginBottom: 'var(--space-1)',
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
}

/** A single bag's clickable card. Memoized so virtualized re-renders
 *  during scroll don't repaint every visible row. */
const BagRow = memo(function BagRow({ bag, height, onRemove }: BagRowProps) {
  return (
    <div
      style={{
        background: 'var(--color-bg-card)',
        border: '1px solid var(--color-border)',
        borderRadius: 'var(--radius-lg)',
        margin: '0 0 var(--space-3) 0',
        display: 'flex',
        alignItems: 'center',
        transition: 'border-color var(--duration-fast) var(--easing)',
        height: height - 12,
        boxSizing: 'border-box',
      }}
      onMouseEnter={e => (e.currentTarget.style.borderColor = 'var(--color-accent)')}
      onMouseLeave={e => (e.currentTarget.style.borderColor = 'var(--color-border)')}
    >
      <Link
        to={`/classic/bag/${bag.id}`}
        title={bag.path}
        style={{
          textDecoration: 'none', color: 'inherit', flex: 1, minWidth: 0, padding: 'var(--space-4)',
          display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 'var(--space-3)',
        }}
      >
        <div style={{ flex: 1, overflow: 'hidden' }}>
          <div style={nameStyle}>{bagLabel(bag)}</div>
          <div
            style={{
              display: 'flex', flexWrap: 'wrap', gap: '0 var(--space-4)', whiteSpace: 'nowrap',
              color: 'var(--color-text-secondary)', fontSize: 'var(--text-base)',
            }}
          >
            {bag.missing ? (
              <span style={{ color: 'var(--color-warning)', overflow: 'hidden', textOverflow: 'ellipsis', maxWidth: '100%' }}>
                File missing: it isn't at {bag.path} any more
              </span>
            ) : (
              <>
                <span>{bag.duration_sec?.toFixed(1)}s</span>
                <span>{formatSize(bag.size_bytes)}</span>
                <span>{count(bag.topics.length, 'topic')}</span>
                <span>{count(bag.message_count, 'msg')}</span>
                {bag.changed && (
                  <span style={{ color: 'var(--color-warning)' }}>Changed since its last scan: scan its folder again</span>
                )}
              </>
            )}
          </div>
        </div>
        {!bag.missing && !bag.changed && <HealthBadge score={bag.health_score} empty={bag.message_count === 0} />}
      </Link>
      {bag.missing && onRemove && (
        <button
          type="button"
          aria-label={`Remove ${bagLabel(bag)} from the library`}
          onClick={() => onRemove(bag)}
          style={{
            flexShrink: 0, marginRight: 'var(--space-4)', padding: '6px 12px', cursor: 'pointer',
            background: 'var(--color-bg-elevated)', color: 'var(--color-text)',
            border: '1px solid var(--color-border)', borderRadius: 'var(--radius-md)', fontSize: 'var(--text-base)',
          }}
        >
          Remove
        </button>
      )}
    </div>
  )
})

interface Props {
  bags: Bag[]
  /** For a bag whose file is gone. */
  onRemove?: (bag: Bag) => void
  /** Pixel height of the scrollable viewport when virtualized. */
  height?: number
}

// react-window v2 types `rowComponent` props as: caller-supplied
// rowProps merged with the runtime `index` + `style` props the
// list provides per row.
type Row = RowComponentProps<{ bags: Bag[]; height: number; onRemove?: (bag: Bag) => void }>

function VirtualizedRow({ index, style, bags, height, onRemove }: Row) {
  return (
    <div style={style as CSSProperties}>
      <BagRow bag={bags[index]} height={height} onRemove={onRemove} />
    </div>
  )
}

export default function VirtualizedBagList({ bags, onRemove, height = 600 }: Props) {
  const rowHeight = useRowHeight()
  // Below the threshold, flat-map (lighter, no DOM recycling) — react-window
  // adds overhead that's not worth it for short lists.
  if (bags.length < VIRTUALIZE_AT) {
    return (
      <div>
        {bags.map(b => (
          <BagRow key={b.id} bag={b} height={rowHeight} onRemove={onRemove} />
        ))}
      </div>
    )
  }
  // Virtualized path — only renders rows in the visible window.
  return (
    <List
      rowComponent={VirtualizedRow}
      rowCount={bags.length}
      rowHeight={rowHeight}
      rowProps={{ bags, height: rowHeight, onRemove }}
      defaultHeight={height}
      overscanCount={5}
      // Its own scroll box: as tall as its content, it would render every row.
      style={{ overflow: 'auto', height: 'calc(100vh - 170px)', minHeight: 320 }}
    />
  )
}
