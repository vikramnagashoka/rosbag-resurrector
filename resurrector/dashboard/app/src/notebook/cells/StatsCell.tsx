import React, { useEffect, useMemo, useState } from 'react'
import { api, FieldStats, TopicStatsResponse } from '../../api'
import { useBagFile } from '../../lib/bagFile'
import { count, fmtValue, noMessages } from '../../lib/format'
import Messages from '../../components/Messages'
import Notes from '../../components/Notes'
import { isClockName, leftOutLine } from '../../lib/plotSeries'

// `stats` cell body: count / min / mean / max / σ per numeric field, computed
// by the server from every message (GET /api/bags/:id/stats). Never from plot
// points: those are each time bucket's extremes.

const spread = (f: FieldStats) => (f.max ?? 0) - (f.min ?? 0)

export default function StatsCell({
  bagId, topic, onRuntime,
}: { bagId?: number; topic?: string; onRuntime?: (ms: number) => void }) {
  const [resp, setResp] = useState<TopicStatsResponse | null>(null)
  const [error, setError] = useState<string | null>(null)
  const file = useBagFile()

  // Another topic: nothing of the old one stays. Another file: until its answer.
  useEffect(() => { setResp(null); setError(null) }, [bagId, topic])
  useEffect(() => {
    if (bagId == null || !topic) return
    let cancelled = false
    const t0 = performance.now()
    api.getTopicStats(bagId, topic)
      .then(r => { if (!cancelled) { setResp(r); setError(null); onRuntime?.(performance.now() - t0) } })
      .catch(e => { if (!cancelled) setError(String(e?.message ?? e)) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagId, topic, file])

  const fields = useMemo(() => {
    // Header stamps and counters go last: their mean says nothing.
    const all = resp?.fields ?? []
    return [...all.filter(f => !isClockName(f.name)), ...all.filter(f => isClockName(f.name))]
  }, [resp])

  if (bagId == null || !topic) return <div className="nb-cell-loading">No topic selected.</div>
  if (error) return <div className="nb-cell-loading" role="alert">{error}</div>
  if (!resp) return <div className="nb-cell-loading">Computing statistics for {topic}…</div>
  if (!resp.messages) return <div className="nb-cell-loading">{noMessages(topic)}</div>
  const leftOut = leftOutLine(resp.left_out, 'No statistics for')
  if (!fields.length) {
    return (
      <div className="nb-cell-loading">
        No numeric fields on {topic}.
        <Messages bagId={bagId} topic={topic} />
        <Notes notes={resp.notes} />
        {leftOut && <div className="nb-plot-note">{leftOut}</div>}
      </div>
    )
  }
  // Only worth a column when some field has them.
  const missing = fields.some(f => f.missing), infinite = fields.some(f => f.infinite)

  return (
    <div>
      <div className="nb-table-scroll">
        <table className="nb-table">
          <thead>
            <tr>
              <th>field</th><th>count</th><th>min</th><th>mean</th><th>max</th><th>σ</th>
              {infinite && <th title="Infinite values, which the other numbers leave out">infinite</th>}
              {missing && <th title="Messages without a value for the field: absent or NaN">no value</th>}
            </tr>
          </thead>
          <tbody>
            {fields.map(f => (
              <tr key={f.name}>
                <td>{f.name}</td>
                <td>{f.count.toLocaleString('en-US')}</td>
                <td>{f.exact?.min ?? fmtValue(f.min, spread(f))}</td>
                <td>{fmtValue(f.mean, spread(f))}</td>
                <td>{f.exact?.max ?? fmtValue(f.max, spread(f))}</td>
                <td>{fmtValue(f.std, f.std ?? 0)}</td>
                {infinite && <td>{f.infinite.toLocaleString('en-US')}</td>}
                {missing && <td>{f.missing.toLocaleString('en-US')}</td>}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="nb-table-foot">
        {resp.messages === 1 ? 'From its one message.' : `From all ${count(resp.messages, 'message')}.`} σ is the population standard deviation.
      </div>
      <Notes notes={resp.notes} />
      {leftOut && <div className="nb-plot-note">{leftOut}</div>}
    </div>
  )
}
