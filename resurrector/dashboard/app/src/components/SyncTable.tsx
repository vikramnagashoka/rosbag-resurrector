import React from 'react'
import type { SyncedDataResponse } from '../api'
import { fmtSec } from '../lib/format'

// Synced rows as a table, for the notebook's sync cell and the classic Sync
// tab: every column under the name bf.sync gives it, timestamps to the
// nanosecond, and which rows out of how many.

// Enough to read down; the whole table is an export away.
const MAX_ROWS = 200

function cellText(resp: SyncedDataResponse, column: string, row: number): string {
  const exact = resp.exact?.[column]
  if (exact) return exact[row] ?? '—'
  const value = resp.data[row][column]
  if (value === null || value === undefined) return '—'
  // Ten significant digits: 0.1 + 0.2 reads 0.3, and nothing measured is lost.
  if (typeof value === 'number' && !Number.isInteger(value)) return String(Number(value.toPrecision(10)))
  return String(value)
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

  // Only when the cursor is inside the rows shown: the table is the start of
  // the bag, and highlighting its last row for every later time says nothing.
  let cursorRow = -1
  if (cursor != null && rows > 0 && cursor >= times[0] && cursor <= times[rows - 1]) {
    let best = Infinity
    for (let i = 0; i < rows; i++) {
      const away = Math.abs(times[i] - cursor)
      if (away < best) { best = away; cursorRow = i }
    }
  }

  return (
    <div>
      <div className={scrollClass} tabIndex={0} role="region" aria-label="Synced rows">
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
        {rows < resp.total ? `First ${rows} of ${resp.total.toLocaleString('en-US')} rows` : `${resp.total.toLocaleString('en-US')} rows`}
        {`, ${resp.columns.length} columns. — means no match within the tolerance, or no value in the message.`}
      </div>
      {resp.notes?.map(note => <div key={note} className={footClass}>{note}</div>)}
    </div>
  )
}
