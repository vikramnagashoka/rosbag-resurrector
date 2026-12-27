import React, { useEffect, useState } from 'react'
import { api, SyncedDataResponse } from '../../api'
import { useBagFile } from '../../lib/bagFile'
import { noMessages } from '../../lib/format'
import SyncTable from '../../components/SyncTable'
import type { Cell } from '../types'

// `sync` cell body: two or more topics aligned in time, via
// /api/bags/:id/sync. Shows a page of rows, the ones around the linked time
// cursor once it rests somewhere else, with the row at the cursor
// highlighted.

const ROWS = 50
const REST_MS = 200   // how long the cursor stands still before rows are fetched

const METHODS = [
  { value: 'nearest', label: 'nearest' },
  { value: 'interpolate', label: 'interpolate' },
  { value: 'sample_and_hold', label: 'sample and hold' },
]

export default function SyncCell({
  bagId, topics = [], choices, messageCountFor, method = 'nearest', toleranceMs, anchor, cursor, onRuntime, onPatch,
}: {
  bagId?: number
  topics?: string[]
  choices: string[]          // the bag's topics that can be aligned
  messageCountFor: (topic: string) => number | undefined
  method?: string
  toleranceMs?: number
  anchor?: string
  cursor?: number | null
  onRuntime?: (ms: number) => void
  onPatch: (patch: Partial<Cell>) => void
}) {
  const [resp, setResp] = useState<SyncedDataResponse | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [around, setAround] = useState<number | undefined>(undefined)
  const [typed, setTyped] = useState(toleranceMs == null ? '' : String(toleranceMs))

  const file = useBagFile()
  const topicKey = JSON.stringify(topics)
  const enough = topics.length >= 2
  const empty = topics.every(t => messageCountFor(t) === 0)
  const emptyAnchor = anchor && messageCountFor(anchor) === 0

  // Another table: nothing of the old one stays. Another file: until its rows are here.
  useEffect(() => { setResp(null); setError(null) }, [bagId, topicKey, method, toleranceMs, anchor])

  useEffect(() => {
    if (bagId == null || !enough || empty || emptyAnchor) return
    const request = new AbortController(), { signal } = request
    const t0 = performance.now()
    api.getSyncedData(bagId, topics, method, toleranceMs, ROWS, around, signal, anchor)
      .then(r => { if (!signal.aborted) { setResp(r); setError(null); onRuntime?.(performance.now() - t0) } })
      .catch(e => { if (!signal.aborted) setError(String(e?.message ?? e)) })
    return () => request.abort()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagId, topicKey, method, toleranceMs, anchor, empty, emptyAnchor, around, file])

  // The cursor is past the rows here, and the table has rows there.
  const times = resp?.t_sec ?? []
  const first = resp?.first_row ?? 0
  const elsewhere = cursor != null && times.length > 0 && (
    (cursor < times[0] && first > 0)
    || (cursor > times[times.length - 1] && first + times.length < resp!.total))
  useEffect(() => {
    if (!elsewhere || cursor == null) return
    const timer = window.setTimeout(() => setAround(cursor), REST_MS)
    return () => window.clearTimeout(timer)
  }, [elsewhere, cursor])

  function commitTolerance() {
    const ms = Number(typed)
    if (typed.trim() === '') onPatch({ toleranceMs: undefined })
    else if (Number.isFinite(ms) && ms >= 0) onPatch({ toleranceMs: ms })
    else setTyped(toleranceMs == null ? '' : String(toleranceMs))
  }

  const more = choices.filter(t => !topics.includes(t))
  return (
    <div>
      <div className="nb-sync-controls">
        {topics.map(t => (
          <span className="nb-sync-topic" key={t}>
            {t}
            <button
              aria-label={`Leave out ${t}`} title={`Leave out ${t}`}
              onClick={() => onPatch({ topics: topics.filter(x => x !== t), anchor: t === anchor ? undefined : anchor })}
            >×</button>
          </span>
        ))}
        {more.length > 0 && (
          <select
            className="nb-cell-select" aria-label="Add a topic" value=""
            onChange={e => onPatch({ topics: [...topics, e.target.value] })}
          >
            <option value="">Add topic…</option>
            {more.map(t => <option key={t} value={t}>{t}</option>)}
          </select>
        )}
        <label>
          Anchor{' '}
          <select
            className="nb-cell-select" value={anchor ?? ''}
            title="One row per message on this topic"
            onChange={e => onPatch({ anchor: e.target.value || undefined })}
          >
            <option value="">Auto (most messages)</option>
            {topics.map(t => <option key={t} value={t}>{t}</option>)}
          </select>
        </label>
        <label>
          Method{' '}
          <select className="nb-cell-select" value={method} onChange={e => onPatch({ method: e.target.value })}>
            {METHODS.map(m => <option key={m.value} value={m.value}>{m.label}</option>)}
          </select>
        </label>
        <label>
          Tolerance{' '}
          <input
            className="nb-cell-select nb-sync-tolerance" inputMode="decimal" value={typed}
            placeholder={method === 'nearest' ? '50' : 'no limit'}
            onChange={e => setTyped(e.target.value)}
            onBlur={commitTolerance}
            onKeyDown={e => { if (e.key === 'Enter') commitTolerance() }}
          />{' '}
          ms
        </label>
      </div>
      {!enough ? (
        <div className="nb-cell-loading">
          {topics.length + more.length < 2 ? 'Sync aligns two or more topics, and this bag has fewer it can align.' : 'Sync needs at least two topics.'}
        </div>
      ) : empty ? (
        <div className="nb-cell-loading">{topics.map(t => noMessages(t)).join(' ')}</div>
      ) : anchor && emptyAnchor ? (
        <div className="nb-cell-loading">{noMessages(anchor)} Choose another anchor to see rows.</div>
      ) : error ? (
        <div className="nb-cell-loading" role="alert">{error}</div>
      ) : !resp ? (
        <div className="nb-cell-loading">Aligning {topics.join(', ')}…</div>
      ) : !resp.data.length ? (
        <div className="nb-cell-loading">No aligned rows.</div>
      ) : (
        <SyncTable
          resp={resp} cursor={cursor}
          tableClass="nb-table" scrollClass="nb-table-scroll nb-sync-scroll" footClass="nb-table-foot"
        />
      )}
    </div>
  )
}
