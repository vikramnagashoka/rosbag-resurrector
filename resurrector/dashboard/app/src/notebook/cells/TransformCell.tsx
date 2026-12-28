import React, { useEffect, useId, useMemo, useRef, useState } from 'react'
import { api, TransformOp, TransformPreviewResponse } from '../../api'
import { useBagFile } from '../../lib/bagFile'
import { defaultColumn, drawnLine, resultLine, signalsFirst, toLines } from '../../lib/plotSeries'
import { noMessages, scalarText } from '../../lib/format'
import { enterNumber, OP_PARAM, typedNumber } from '../types'
import LineChart from './LineChart'
import Notes from '../../components/Notes'
import { Tabs, type TabItem } from '../Tabs'

// `transform` cell body — the notebook home for the classic Transform editor.
// Apply a math op (derivative / integral / MA / low-pass / scale / abs /
// shift) to one numeric column of a topic, or a free-form Polars expression,
// and render the derived series inline. Live-previews via
// /api/transforms/preview. Unlike the classic modal there's no "add to plot"
// — the transform cell *is* the plot of the derived series.

const OP_LABELS: Record<TransformOp, string> = {
  derivative: 'Derivative (d/dt)',
  integral: 'Integral (∫ dt)',
  moving_average: 'Moving average',
  low_pass: 'Low-pass filter',
  scale: 'Scale (multiply)',
  abs: 'Absolute value',
  shift: 'Shift (lag/lead)',
}
const OPS = Object.keys(OP_LABELS) as TransformOp[]

const MODE_TABS: TabItem<'common' | 'expression'>[] = [
  { id: 'common', label: 'Common' },
  { id: 'expression', label: 'Expression' },
]

const DERIVED_COLOR = '#5a57d6'

interface Props {
  bagId?: number
  topic?: string
  op?: string
  column?: string
  expression?: string
  params?: Record<string, number>   // the op's numbers: factor, window, alpha, periods
  onRuntime?: (ms: number) => void
  onPatch: (patch: {
    op?: string; column?: string; expression?: string; params?: Record<string, number>
  }) => void
}

export default function TransformCell({
  bagId, topic, op, column, expression, params, onRuntime, onPatch,
}: Props) {
  const [mode, setMode] = useState<'common' | 'expression'>(expression ? 'expression' : 'common')
  const [columns, setColumns] = useState<string[] | null>(null)
  const [colErr, setColErr] = useState<string | null>(null)
  const [empty, setEmpty] = useState(false)

  const [expr, setExpr] = useState(expression ?? '')
  const [preview, setPreview] = useState<TransformPreviewResponse | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const curOp = (op as TransformOp) ?? 'derivative'
  const param = OP_PARAM[curOp]
  const paramValue = param ? params?.[param.name] ?? param.initial : 0
  // The number's text while it isn't one (emptied, to type another). The cell
  // keeps the last number.
  const [typed, setTyped] = useState<string | null>(null)
  const problemId = useId()
  useEffect(() => { setTyped(null) }, [curOp])
  const missing = mode === 'common' && param && typed !== null ? enterNumber(param) : null

  // The topic's numeric columns, signals first. It opens on one whose values
  // change, not on header.stamp_sec.
  // Another topic: nothing of the old one stays. Another file: until its answer.
  const file = useBagFile()
  const now = useRef({ op, column, expr })
  now.current = { op, column, expr }
  const opened = useRef('')   // the topic that has its first column and expression
  useEffect(() => {
    opened.current = ''
    setColumns(null); setColErr(null); setPreview(null); setError(null); setEmpty(false)
  }, [bagId, topic])
  useEffect(() => {
    if (bagId == null || !topic) return
    let cancelled = false
    api.getTopicSeries(bagId, topic, { maxPoints: 200 })
      .then(r => {
        if (cancelled) return
        const lines = signalsFirst(toLines(r.series))
        const cols = lines.map(l => l.label)
        const first = defaultColumn(lines)
        setColumns(cols)
        setColErr(null)
        setEmpty(!r.total)
        // One that was asked for by name stays, with a note if it isn't here:
        // another field's curve under this command would pass for its own.
        const { op, column, expr } = now.current
        if (!op || !column) onPatch({ op: op ?? 'derivative', column: column ?? first })
        if (opened.current !== topic && !expr && first) setExpr(`pl.col("${first}") * 2`)
        opened.current = topic
      })
      .catch(e => { if (!cancelled) setColErr(String(e?.message ?? e)) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagId, topic, file])

  const body = useMemo(() => {
    if (mode === 'expression') {
      return { bag_id: bagId!, topic: topic!, expression: expr, max_points: 800 }
    }
    return {
      bag_id: bagId!, topic: topic!, op: curOp, column: column ?? '',
      params: param ? { [param.name]: paramValue } : {}, max_points: 800,
    }
  }, [mode, bagId, topic, expr, curOp, column, param, paramValue])

  // Debounced live preview.
  const timer = useRef<number | undefined>(undefined)
  useEffect(() => {
    if (bagId == null || !topic) return
    // Wait for the columns: a column picked on the last topic isn't one here.
    if (mode === 'common' && (!column || !columns?.includes(column))) return
    if (mode === 'expression' && !expr.trim()) return
    window.clearTimeout(timer.current)
    let cancelled = false   // a slow answer to older controls must not win
    timer.current = window.setTimeout(() => {
      setLoading(true); setError(null)
      const t0 = performance.now()
      api.previewTransform(body)
        .then(r => { if (!cancelled) { setPreview(r); onRuntime?.(performance.now() - t0) } })
        .catch(e => { if (!cancelled) { setError(String(e?.message ?? e)); setPreview(null) } })
        .finally(() => { if (!cancelled) setLoading(false) })
    }, 300)
    return () => { cancelled = true; window.clearTimeout(timer.current) }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [body, columns])

  const unknown = mode === 'common' && column && columns && !columns.includes(column)
    ? `${topic} has no number field ${column}. ${columns.length ? `It has ${columns.slice(0, 12).join(', ')}${columns.length > 12 ? ` and ${columns.length - 12} more` : ''}.` : ''}`
    : null
  const lines = useMemo(
    () => (preview ? [{ ...resultLine(preview), color: DERIVED_COLOR }] : []),
    [preview],
  )
  const hasValues = lines.some(l => l.v.some(v => v !== null))

  if (bagId == null || !topic) return <div className="nb-cell-loading">No topic selected.</div>

  return (
    <div className="nb-transform">
      <Tabs
        label="Transform mode"
        tabs={MODE_TABS}
        selected={mode}
        onSelect={m => {
          setMode(m)
          onPatch({ expression: m === 'common' ? undefined : expr })
        }}
      >
      {mode === 'common' ? (
        <div className="nb-tf-controls">
          <label className="nb-tf-field">
            <span>Operation</span>
            <select value={curOp} onChange={e => onPatch({ op: e.target.value })}>
              {OPS.map(o => <option key={o} value={o}>{OP_LABELS[o]}</option>)}
            </select>
          </label>
          <label className="nb-tf-field">
            <span>Column</span>
            <select value={column ?? ''} onChange={e => onPatch({ column: e.target.value })}>
              {colErr && <option value="">couldn’t load</option>}
              {columns == null && !colErr && <option value="">loading…</option>}
              {columns?.length === 0 && <option value="">no numeric columns</option>}
              {unknown && <option value={column}>{column} (not in this topic)</option>}
              {columns?.map(c => <option key={c} value={c}>{c}</option>)}
            </select>
          </label>
          {param && (
            <label className="nb-tf-field nb-tf-param">
              <span>{param.label}</span>
              <input
                type="number" step={param.step} min={param.min} max={param.max} value={typed ?? paramValue}
                aria-invalid={missing ? true : undefined} aria-describedby={missing ? problemId : undefined}
                onChange={e => {
                  const n = typedNumber(e.target.value)
                  setTyped(n === null ? e.target.value : null)
                  if (n !== null) onPatch({ params: { ...params, [param.name]: n } })
                }}
              />
            </label>
          )}
        </div>
      ) : (
        <div className="nb-tf-expr">
          <input
            className="nb-tf-expr-input"
            value={expr}
            spellCheck={false}
            placeholder='pl.col("...") * 2'
            onChange={e => { setExpr(e.target.value); onPatch({ expression: e.target.value }) }}
          />
          <div className="nb-tf-expr-hint">
            Polars: <code>pl.col()</code>, <code>pl.lit()</code>, arithmetic, <code>.abs()</code>, <code>.rolling_mean(N)</code>… (IO + <code>__</code> blocked)
          </div>
        </div>
      )}
      </Tabs>

      <div className="nb-tf-preview">
        {empty ? (
          <div className="nb-cell-loading">{noMessages(topic)}</div>
        ) : missing || error || colErr || unknown ? (
          <div id={problemId} className="nb-cell-loading" role="alert">{missing ?? error ?? colErr ?? unknown}</div>
        ) : preview && preview.scalar !== undefined ? (
          <div className="nb-query-scalar">{preview.label} = {scalarText(preview)}</div>
        ) : preview && !hasValues ? (
          <div className="nb-cell-loading">The result holds no values: every message is missing one, or gives NaN.</div>
        ) : preview ? (
          <>
            <div className="nb-tf-legend">
              <span className="nb-legend-swatch" style={{ background: DERIVED_COLOR }} />
              {preview.label}
              <span className="nb-plot-meta">
                {drawnLine(preview.total, preview.downsampled, lines)}
                {loading && ', updating…'}
              </span>
            </div>
            <LineChart lines={lines} computed={!preview.recorded} />
          </>
        ) : (
          <div className="nb-cell-loading">{loading ? 'Computing transform…' : 'Adjust the controls to preview.'}</div>
        )}
        {!empty && !missing && !error && !colErr && !unknown && <Notes notes={preview?.notes} />}
      </div>
    </div>
  )
}
