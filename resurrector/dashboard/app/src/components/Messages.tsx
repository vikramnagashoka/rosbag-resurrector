import React, { useEffect, useState } from 'react'
import { api, TopicDataResponse } from '../api'
import { useBagFile } from '../lib/bagFile'
import { count, fmtRecorded, fmtSec, fmtValue } from '../lib/format'

// A topic's messages as recorded, a page at a time: the only way to read
// text, which has no line to plot. Nothing when its messages have no field
// that fits a table (then the page says what was left out).

const PAGE = 50

function cellText(value: unknown): string {
  if (typeof value !== 'number') return value == null ? '—' : String(value)
  return Number.isInteger(value) ? fmtValue(value) : fmtRecorded(value)
}

const CLASSIC_BUTTON: React.CSSProperties = {
  background: 'none', border: 0, padding: '2px 0', color: '#58a6ff', cursor: 'pointer', fontSize: 12,
}

export default function Messages({ bagId, topic, range, classic = false }: {
  bagId: number
  topic: string
  range?: { start: number; end: number } | null
  classic?: boolean    // the dark pages' look
}) {
  const [offset, setOffset] = useState(0)
  const [resp, setResp] = useState<TopicDataResponse | null>(null)
  const [error, setError] = useState<string | null>(null)
  const { start, end } = range ?? {}
  const file = useBagFile()

  useEffect(() => setOffset(0), [bagId, topic, start, end])
  useEffect(() => {
    let live = true
    setError(null)
    api.getTopicData(bagId, topic, { limit: PAGE, offset, startSec: start, endSec: end })
      .then(r => {
        if (!live) return
        if (offset && !r.data.length) setOffset(0)   // the new file isn't that long
        else setResp(r)
      })
      .catch(e => { if (live) { setResp(null); setError(String(e?.message ?? e)) } })
    return () => { live = false }
  }, [bagId, topic, offset, start, end, file])

  if (error) return <div role="alert" className={classic ? undefined : 'nb-cell-loading'}>{error}</div>
  if (!resp) return <div className={classic ? 'sync-table-foot' : 'nb-cell-loading'}>Loading messages…</div>
  const columns = resp.columns.filter(c => c !== 'timestamp_ns' && !c.startsWith('header.'))
  if (!columns.length || !resp.data.length) return null

  const last = offset + resp.data.length
  const page = (to: number, label: string) => (
    <button type="button" className={classic ? undefined : 'nb-more'} style={classic ? CLASSIC_BUTTON : undefined}
            onClick={() => setOffset(to)}>
      {label}
    </button>
  )
  return (
    <div style={{ marginTop: 8, textAlign: 'left' }}>
      <div className={classic ? 'sync-table-scroll' : 'nb-table-scroll nb-sync-scroll'} tabIndex={0} role="region" aria-label={`Messages on ${topic}`}>
        <table className={`messages-table ${classic ? 'sync-table' : 'nb-table'}`}>
          <thead>
            <tr><th>time in bag</th>{columns.map(c => <th key={c}>{c}</th>)}</tr>
          </thead>
          <tbody>
            {resp.data.map((row, i) => (
              <tr key={offset + i}>
                <td>{resp.t_sec?.[i] === undefined ? '—' : fmtSec(resp.t_sec[i], 0.1)}</td>
                {columns.map(c => <td key={c}>{cellText(row[c])}</td>)}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className={classic ? 'sync-table-foot' : 'nb-table-foot'} style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 12 }}>
        {resp.total <= PAGE
          ? count(resp.total, 'message')
          : `Messages ${(offset + 1).toLocaleString('en-US')} to ${last.toLocaleString('en-US')} of ${resp.total.toLocaleString('en-US')}`}
        {offset > 0 && page(offset - PAGE, `Earlier ${PAGE}`)}
        {last < resp.total && page(last, `Next ${Math.min(PAGE, resp.total - last)}`)}
      </div>
    </div>
  )
}

/** A button that shows them, for a topic that has a plot and text too. */
export function TextFields({ fields, ...rest }: { fields: string[] } & React.ComponentProps<typeof Messages>) {
  const [open, setOpen] = useState(false)
  if (!fields.length) return null
  return (
    <div style={{ marginTop: 8 }}>
      <button type="button" aria-expanded={open} onClick={() => setOpen(o => !o)}
              className={rest.classic ? undefined : 'nb-more'} style={rest.classic ? CLASSIC_BUTTON : undefined}>
        {open ? 'Hide the messages' : `Show the messages (${fields.slice(0, 3).join(', ')}${fields.length > 3 ? ', …' : ''}: text)`}
      </button>
      {open && <Messages {...rest} />}
    </div>
  )
}
