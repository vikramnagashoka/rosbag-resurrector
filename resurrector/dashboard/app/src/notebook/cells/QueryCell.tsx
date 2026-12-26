import React, { useEffect, useMemo, useRef, useState } from 'react'
import { api, TransformPreviewResponse } from '../../api'
import { useBagFile } from '../../lib/bagFile'
import { cellText, count, fmtTimes, noMessages, scalarText } from '../../lib/format'
import { drawnLine, resultLine, signalsFirst, toLines } from '../../lib/plotSeries'
import Messages from '../../components/Messages'
import Notes from '../../components/Notes'
import { isMac } from '../CopyCommand'
import LineChart from './LineChart'

// `query` cell body — the free-form exploration cell. The user writes their
// own Polars expression against one topic and runs it on demand (button or
// ⌘⏎). Powered by the same server-side sandboxed evaluator the transform
// cell uses (/api/transforms/preview): pl.col / pl.lit, arithmetic, chained
// methods; imports, dunders, and IO are rejected server-side.
//
// Output is a chart of the resulting series plus a table of the first
// messages: chart for shape, table for exact values. An aggregate (a mean, a
// count) is one value. Unlike the transform cell there is no op dropdown: the
// expression IS the interface.

const QUERY_COLOR = '#3f6fb0'

interface Props {
  bagId?: number
  topic?: string
  expression?: string
  onRuntime?: (ms: number) => void
  onPatch: (patch: { expression?: string }) => void
}

export default function QueryCell({ bagId, topic, expression, onRuntime, onPatch }: Props) {
  const [draft, setDraft] = useState(expression ?? '')
  const [columns, setColumns] = useState<string[] | null>(null)
  const [columnsProblem, setColumnsProblem] = useState<string | null>(null)
  const [empty, setEmpty] = useState(false)
  const [resp, setResp] = useState<TransformPreviewResponse | null>(null)
  const [running, setRunning] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const taRef = useRef<HTMLTextAreaElement>(null)
  const ranOnce = useRef(false)
  const latest = useRef(0)
  const file = useBagFile()

  // Discover the topic's numeric columns — shown as clickable chips so the
  // user can see what's queryable without guessing field names.
  useEffect(() => { setColumns(null); setColumnsProblem(null); setEmpty(false) }, [bagId, topic])
  useEffect(() => {
    if (bagId == null || !topic) return
    let cancelled = false
    api.getTopicSeries(bagId, topic, { maxPoints: 200 })
      .then(r => {
        if (cancelled) return
        setColumns(signalsFirst(toLines(r.series)).map(l => l.label))
        setColumnsProblem(null)
        setEmpty(!r.total)
      })
      .catch(err => { if (!cancelled) { setColumns(null); setColumnsProblem(String(err?.message ?? err)) } })
    return () => { cancelled = true }
  }, [bagId, topic, file])

  const ran = useRef<string | null>(null)   // the expression whose result is shown
  function run(expr?: string) {
    const e = (expr ?? draft).trim()
    if (bagId == null || !topic || !e) return
    onPatch({ expression: e })
    send(e)
  }
  function send(e: string) {
    ran.current = e
    setRunning(true); setError(null)
    const run = ++latest.current   // only the newest run's answer counts
    const t0 = performance.now()
    api.previewTransform({ bag_id: bagId!, topic: topic!, expression: e, max_points: 800 })
      .then(r => { if (run === latest.current) { setResp(r); onRuntime?.(performance.now() - t0) } })
      .catch(err => { if (run === latest.current) { setError(String(err?.message ?? err)); setResp(null) } })
      .finally(() => { if (run === latest.current) setRunning(false) })
  }

  // Another topic's result doesn't belong under this one's name.
  useEffect(() => {
    latest.current++
    ran.current = null
    setResp(null); setError(null); setRunning(false)
  }, [bagId, topic])

  // Another file: the same expression on it. What is being typed waits for Run.
  useEffect(() => {
    if (ran.current) send(ran.current)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [file])

  // A cell created from the command bar arrives with an expression already
  // typed — run it once so the user sees a result, not a second input box.
  useEffect(() => {
    if (!ranOnce.current && expression?.trim() && bagId != null && topic) {
      ranOnce.current = true
      run(expression)
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagId, topic])

  function insertCol(col: string) {
    const snippet = `pl.col("${col}")`
    const ta = taRef.current
    if (!ta) { setDraft(d => d + snippet); return }
    const a = ta.selectionStart ?? draft.length
    const b = ta.selectionEnd ?? draft.length
    const next = draft.slice(0, a) + snippet + draft.slice(b)
    setDraft(next)
    requestAnimationFrame(() => {
      ta.focus()
      ta.selectionStart = ta.selectionEnd = a + snippet.length
    })
  }

  function onKeyDown(e: React.KeyboardEvent) {
    if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') { e.preventDefault(); run() }
  }

  const lines = useMemo(() => (resp ? [{ ...resultLine(resp), color: QUERY_COLOR }] : []), [resp])
  const hasValues = lines.some(l => l.v.some(v => v !== null))
  const head = resp?.head ?? []
  const headTimes = fmtTimes(head.map(row => row.t_sec), 4)

  if (bagId == null || !topic) return <div className="nb-cell-loading">No topic selected.</div>

  return (
    <div className="nb-query">
      <div className="nb-query-cols">
        <span className="nb-cmp-lbl">Columns</span>
        {columnsProblem && <span className="nb-query-colhint" role="alert">{columnsProblem}</span>}
        {columns == null && !columnsProblem && <span className="nb-query-colhint">loading…</span>}
        {columns?.length === 0 && (
          <span className="nb-query-colhint">{empty ? noMessages(topic) : `no numeric columns on ${topic}`}</span>
        )}
        {columns?.map(c => (
          <button key={c} className="nb-query-col" title={`Insert pl.col("${c}")`} onClick={() => insertCol(c)}>
            {c}
          </button>
        ))}
      </div>

      <textarea
        ref={taRef}
        className="nb-query-editor"
        value={draft}
        spellCheck={false}
        placeholder={'pl.col("linear_acceleration.z").rolling_mean(25)'}
        onChange={e => setDraft(e.target.value)}
        onKeyDown={onKeyDown}
        aria-label="Polars expression"
      />
      <div className="nb-query-actions">
        <span className="nb-query-hint">
          Polars: <code>pl.col()</code>, <code>pl.lit()</code>, arithmetic, <code>.abs()</code>, <code>.diff()</code>, <code>.rolling_mean(N)</code>, <code>.pow(2)</code>… (imports + IO blocked)
        </span>
        <button className="nb-search-go" onClick={() => run()} disabled={running || empty || !draft.trim()}>
          {running ? 'Running…' : `Run ${isMac() ? '⌘' : 'Ctrl+'}⏎`}
        </button>
      </div>

      {error && !empty && <div className="nb-cell-loading nb-query-error" role="alert">{error}</div>}
      {columns?.length === 0 && !empty && <Messages bagId={bagId} topic={topic} />}

      {resp && !error && resp.scalar !== undefined && (
        <div className="nb-query-out">
          <div className="nb-query-scalar">
            {scalarText(resp)}
            <span className="nb-plot-meta">one value for {resp.total === 1 ? 'the one message' : `all ${count(resp.total, 'message')}`}</span>
          </div>
        </div>
      )}
      {resp && !error && resp.scalar === undefined && (
        <div className="nb-query-out">
          <div className="nb-tf-legend">
            <span className="nb-legend-swatch" style={{ background: QUERY_COLOR }} />
            {resp.label}
            <span className="nb-plot-meta">{drawnLine(resp.total, resp.downsampled, lines)}</span>
          </div>
          {hasValues
            ? <LineChart lines={lines} computed={!resp.recorded} />
            : <div className="nb-cell-loading">The result holds no values: every message is missing one, or gives NaN.</div>}
          {head.length > 0 && (
            <>
              <table className="nb-table nb-query-table">
                <thead><tr><th>time in bag</th><th>{resp.label}</th></tr></thead>
                <tbody>
                  {head.map((row, i) => (
                    <tr key={i}>
                      <td>{headTimes[i]}</td>
                      <td>{cellText(row[resp.label], resp.exact?.[resp.label]?.[i])}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
              <div className="nb-table-foot">{resp.total === 1 ? 'The only message.' : `The first ${head.length} of ${count(resp.total, 'message')}.`}</div>
            </>
          )}
        </div>
      )}
      {!error && <Notes notes={resp?.notes} />}
    </div>
  )
}
