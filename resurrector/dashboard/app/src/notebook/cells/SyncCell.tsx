import React, { useEffect, useState } from 'react'
import { api, SyncedDataResponse } from '../../api'
import SyncTable from '../../components/SyncTable'

// `sync` cell body: the first rows of two or more topics aligned in time, via
// /api/bags/:id/sync. The row at the linked time cursor is highlighted.

const HEAD_ROWS = 50

export default function SyncCell({
  bagId, topics, method, toleranceMs, cursor, onRuntime,
}: {
  bagId?: number
  topics?: string[]
  method?: string
  toleranceMs?: number
  cursor?: number | null
  onRuntime?: (ms: number) => void
}) {
  const [resp, setResp] = useState<SyncedDataResponse | null>(null)
  const [error, setError] = useState<string | null>(null)

  const topicKey = (topics ?? []).join(',')
  useEffect(() => {
    if (bagId == null || !topics || topics.length < 2) return
    let cancelled = false
    setResp(null); setError(null)
    const t0 = performance.now()
    api.getSyncedData(bagId, topics, method ?? 'nearest', toleranceMs, HEAD_ROWS)
      .then(r => { if (!cancelled) { setResp(r); onRuntime?.(performance.now() - t0) } })
      .catch(e => { if (!cancelled) setError(String(e?.message ?? e)) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagId, topicKey, method, toleranceMs])

  if (bagId == null || !topics || topics.length < 2)
    return <div className="nb-cell-loading">Sync needs at least two topics.</div>
  if (error) return <div className="nb-cell-loading" role="alert">{error}</div>
  if (!resp) return <div className="nb-cell-loading">Aligning {topics.join(', ')}…</div>
  if (!resp.data.length) return <div className="nb-cell-loading">No aligned rows.</div>
  return (
    <SyncTable
      resp={resp} cursor={cursor}
      tableClass="nb-table" scrollClass="nb-table-scroll nb-sync-scroll" footClass="nb-table-foot"
    />
  )
}
