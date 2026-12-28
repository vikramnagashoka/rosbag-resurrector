import React, { useEffect, useState } from 'react'
import { api, SyncedDataResponse } from '../../api'
import { useBagFile } from '../../lib/bagFile'
import { noMessages } from '../../lib/format'
import SyncSettings from '../../components/SyncSettings'
import SyncTable from '../../components/SyncTable'
import { readTolerance, type Tolerance } from '../../lib/syncSettings'
import type { Cell } from '../types'

// `sync` cell body: two or more topics aligned in time, via
// /api/bags/:id/sync. Shows a page of rows, the ones around the linked time
// cursor once it rests somewhere else, with the row at the cursor
// highlighted.

const ROWS = 50
const REST_MS = 200   // how long the cursor stands still before rows are fetched

export default function SyncCell({
  bagId, topics = [], choices, messageCountFor, method = 'nearest', toleranceMs, toleranceTyped, anchor, cursor, onRuntime, onPatch,
}: {
  bagId?: number
  topics?: string[]
  choices: string[]          // the bag's topics that can be aligned
  messageCountFor: (topic: string) => number | undefined
  method?: string
  toleranceMs?: Tolerance
  toleranceTyped?: string    // what the field says, when that isn't toleranceMs
  anchor?: string
  cursor?: number | null
  onRuntime?: (ms: number) => void
  onPatch: (patch: Partial<Cell>) => void
}) {
  const [answer, setAnswer] = useState<{ table: string; resp: SyncedDataResponse | null; error: string | null } | null>(null)
  const [around, setAround] = useState<number | undefined>(undefined)

  const file = useBagFile()
  const enough = topics.length >= 2
  const empty = topics.every(t => messageCountFor(t) === 0)
  const emptyAnchor = anchor && messageCountFor(anchor) === 0

  // An answer is shown only for the table that asked for it. When only the file changed, its old rows stay until the new ones are here.
  const table = JSON.stringify([bagId, topics, method, toleranceMs, anchor])
  const { resp, error } = answer?.table === table ? answer : { resp: null, error: null }

  useEffect(() => {
    if (bagId == null || !enough || empty || emptyAnchor) return
    const request = new AbortController(), { signal } = request
    const t0 = performance.now()
    api.getSyncedData(bagId, topics, method, toleranceMs, ROWS, around, signal, anchor)
      .then(r => { if (!signal.aborted) { setAnswer({ table, resp: r, error: null }); onRuntime?.(performance.now() - t0) } })
      .catch(e => { if (!signal.aborted) setAnswer({ table, resp, error: String(e?.message ?? e) }) })
    return () => request.abort()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [table, empty, emptyAnchor, around, file])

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

  // It stays as typed, after a reload too, and the rows of another tolerance aren't shown under it.
  const typed = toleranceTyped ?? String(toleranceMs ?? '')
  const read = readTolerance(typed)
  function commitTolerance() {
    if (read !== null && toleranceTyped !== undefined) onPatch({ toleranceMs: read, toleranceTyped: undefined })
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
        <SyncSettings
          topics={topics} value={{ method, tolerance: typed, anchor: anchor ?? '' }}
          onChange={change => {
            if (change.tolerance !== undefined) onPatch({ toleranceTyped: change.tolerance })
            if (change.anchor !== undefined) onPatch({ anchor: change.anchor || undefined })
            if (change.method !== undefined) onPatch({ method: change.method })
          }}
          onToleranceDone={commitTolerance}
          row={{ className: 'nb-sync-settings' }}
          input={{ className: 'nb-cell-select' }}
          tolerance={{ className: 'nb-cell-select nb-sync-tolerance' }}
          error={{ className: 'nb-export-hint is-error', style: { flexBasis: '100%', margin: 0 } }}
        />
      </div>
      {!enough ? (
        <div className="nb-cell-loading">
          {topics.length + more.length < 2 ? 'Sync aligns two or more topics, and this bag has fewer it can align.' : 'Sync needs at least two topics.'}
        </div>
      ) : empty ? (
        <div className="nb-cell-loading">{topics.map(t => noMessages(t)).join(' ')}</div>
      ) : anchor && emptyAnchor ? (
        <div className="nb-cell-loading">{noMessages(anchor)} Choose another anchor to see rows.</div>
      ) : read === null ? null : read !== toleranceMs ? (
        <div className="nb-cell-loading" role="status">The settings changed. Press Enter to see their rows.</div>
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
