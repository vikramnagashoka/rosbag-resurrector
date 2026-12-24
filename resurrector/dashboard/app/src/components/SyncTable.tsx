import React, { useEffect, useRef } from 'react'
import type { SyncedDataResponse } from '../api'
import { count, fmtRecorded, fmtSec } from '../lib/format'
import { leftOutLine } from '../lib/plotSeries'

// Synced rows as a table, for the notebook's sync cell and the classic Sync
// tab: every column under the name bf.sync gives it, timestamps to the
// nanosecond, and which rows out of how many. The row at the time cursor is
// highlighted and kept in view.

// Enough to read down; the whole table is an export away.
const MAX_ROWS = 200

function cellText(resp: SyncedDataResponse, column: string, row: number): string {
  const exact = resp.exact?.[column]
  if (exact) return exact[row] ?? '—'
  const value = resp.data[row][column]
  if (value === null || value === undefined) return '—'
  return typeof value === 'number' && !Number.isInteger(value) ? fmtRecorded(value) : String(value)
}

interface Props {
  resp: SyncedDataResponse
  // Seconds from the bag's start: the row nearest to it is highlighted.
  cursor?: number | null
  tableClass?: string
  scrollClass?: string
  footClass?: string
}

export default function SyncTable({ resp, cursor, tableClass, scrollClass, footClass }: Props) {
  const rows = Math.min(resp.data.length, MAX_ROWS)
  const times = resp.t_sec ?? []

  const first = resp.first_row ?? 0
  const box = useRef<HTMLDivElement>(null)

  // Only when the cursor is inside the rows shown: highlighting the last row
  // for every later time says nothing.
  let cursorRow = -1
  if (cursor != null && rows > 0 && cursor >= times[0] && cursor <= times[rows - 1]) {
    let best = Infinity
    for (let i = 0; i < rows; i++) {
      const away = Math.abs(times[i] - cursor)
      if (away < best) { best = away; cursorRow = i }
    }
  }

  // Scrolls the table only, never the page, and only for a row out of view.
  useEffect(() => {
    const row = box.current?.querySelector('.nb-row-cursor')?.getBoundingClientRect()
    if (!box.current || !row) return
    const view = box.current.getBoundingClientRect()
    const head = box.current.querySelector('thead')?.getBoundingClientRect().height ?? 0
    if (row.top >= view.top + head && row.bottom <= view.bottom) return
    box.current.scrollTop += row.top - view.top - (view.height + head) / 2
  }, [resp, cursorRow])

  const total = resp.total.toLocaleString('en-US')
  let which = count(resp.total, 'row')
  if (first > 0) which = `Rows ${(first + 1).toLocaleString('en-US')} to ${(first + rows).toLocaleString('en-US')} of ${total}`
  else if (rows < resp.total) which = `First ${rows} of ${count(resp.total, 'row')}`

  return (
    <div>
      <div ref={box} className={scrollClass} tabIndex={0} role="region" aria-label="Synced rows">
        <table className={tableClass}>
          <thead>
            <tr>
              <th>time in bag</th>
              {resp.columns.map(c => <th key={c}>{c}</th>)}
            </tr>
          </thead>
          <tbody>
            {Array.from({ length: rows }, (_, i) => (
              <tr key={i} className={i === cursorRow ? 'nb-row-cursor' : undefined}>
                <td>{times[i] === undefined ? '—' : fmtSec(times[i], 0.1)}</td>
                {resp.columns.map(c => <td key={c}>{cellText(resp, c, i)}</td>)}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className={footClass}>
        {`${which}, ${count(resp.columns.length, 'column')}. — means no match at that time, or no value in the message.`}
      </div>
      {resp.notes?.map(note => <div key={note} className={footClass}>{note}</div>)}
      {Object.entries(resp.left_out ?? {}).map(([topic, fields]) => (
        <div key={topic} className={footClass}>{leftOutLine(fields, `Not in the table, from ${topic}`)}</div>
      ))}
    </div>
  )
}
