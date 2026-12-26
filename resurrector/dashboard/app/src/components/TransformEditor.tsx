// TransformEditor — apply derived signals to a topic.
//
// Two tabs:
//   1. Common: dropdown menu (derivative / integral / MA / low_pass /
//      scale / abs / shift) with appropriate parameter inputs
//   2. Expression: free-form Polars expression with a server-sandboxed
//      eval (sandbox lives in core/transforms.py:apply_polars_expression)
//
// Live preview hits POST /api/transforms/preview and shows a small
// thumbnail chart of the transformed signal. Save adds a derived series
// to the parent Explorer's plot.

import React, { useEffect, useId, useMemo, useRef, useState } from 'react'
import Plot from 'react-plotly.js'
import {
  api,
  TransformOp,
  TransformPreviewResponse,
} from '../api'
import { useErrorToast } from '../ErrorToast'
import { useBagFile } from '../lib/bagFile'
import { count, scalarText } from '../lib/format'
import { flatRange, resultLine, trace, VALUE_AXIS } from '../lib/plotSeries'
import type { Derived } from '../lib/useDerived'
import Notes from './Notes'
import { useDialog } from '../lib/useDialog'
import { enterNumber, OP_PARAM, typedNumber } from '../notebook/types'

interface Props {
  bagId: number
  topic: string
  // The numeric columns available on this topic (timestamp_ns excluded),
  // and the one to start on.
  numericColumns: string[]
  initialColumn?: string
  onSave: (derived: Omit<Derived, 'id'>) => void
  onClose: () => void
}

type Tab = 'common' | 'expression'

const OP_LABELS: Record<TransformOp, string> = {
  derivative: 'Derivative (d/dt)',
  integral: 'Integral (∫ dt)',
  moving_average: 'Moving average',
  low_pass: 'Low-pass filter',
  scale: 'Scale (multiply)',
  abs: 'Absolute value',
  shift: 'Shift (lag/lead)',
}

const PARAM_LABELS: Partial<Record<TransformOp, string>> = {
  moving_average: 'Window (samples)',
  low_pass: 'Alpha (smaller = more smoothing)',
}

export default function TransformEditor({
  bagId,
  topic,
  numericColumns,
  initialColumn = numericColumns[0] ?? '',
  onSave,
  onClose,
}: Props) {
  const toast = useErrorToast()
  const dialog = useDialog(onClose)
  const file = useBagFile()
  const [tab, setTab] = useState<Tab>('common')

  // Common-mode state
  const [op, setOp] = useState<TransformOp>('derivative')
  const [picked, setColumn] = useState<string>(initialColumn)
  // The file can be another by now, without that field.
  const column = numericColumns.length && !numericColumns.includes(picked) ? initialColumn : picked
  const [params, setParams] = useState<Record<string, string>>({})
  const param = OP_PARAM[op]
  const typed = param ? params[param.name] ?? String(param.initial) : '0'
  const paramValue = typedNumber(typed)

  // Expression-mode state
  const [expression, setExpression] = useState(
    initialColumn ? `pl.col("${initialColumn}") * 2` : 'pl.col("timestamp_ns")',
  )

  // The answer, and what it answers.
  const [preview, setPreview] = useState<TransformPreviewResponse | null>(null)
  const [previewed, setPreviewed] = useState('')
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const missing = tab === 'common' && param && paramValue === null ? enterNumber(param) : null
  const request = tab === 'common'
    ? { bag_id: bagId, topic, op, column, params: param ? { [param.name]: paramValue ?? 0 } : {} }
    : { bag_id: bagId, topic, expression }

  const missingId = useId()

  const latest = useRef(0)   // a slow answer to older inputs must not win
  async function runPreview() {
    const run = ++latest.current
    setLoading(true)
    setError(null)
    try {
      const r = await api.previewTransform({ ...request, max_points: 800 })
      if (run === latest.current) { setPreview(r); setPreviewed(JSON.stringify(request)) }
    } catch (e: any) {
      if (run !== latest.current) return
      setError(e?.message ?? String(e))
      setPreview(null)
    }
    if (run === latest.current) setLoading(false)
  }

  // Auto-preview when inputs change; debounce 350ms so typing in
  // expression mode doesn't fire a request per keystroke.
  useEffect(() => {
    if (missing) return
    const timer = setTimeout(runPreview, 350)
    return () => clearTimeout(timer)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [tab, op, column, paramValue, expression, file])

  // One value for the whole topic (a mean, a count) is not a line.
  const scalar = preview?.scalar !== undefined
  const line = useMemo(() => (preview && !scalar ? resultLine(preview) : null), [preview, scalar])
  const canSave = !!line && !error && !missing && previewed === JSON.stringify(request) && line.v.some(v => v !== null)

  function handleSave() {
    if (!line || !canSave) return
    // Every expression's result is called "result"; on the plot it goes by
    // what was typed.
    const label = tab === 'common' ? line.label : expression.trim().replace(/\s+/g, ' ')
    onSave({ label, request })
    toast.push('info', `Added "${label}" to the plot`)
    onClose()
  }

  const overlayStyle: React.CSSProperties = {
    position: 'fixed',
    inset: 0,
    background: 'rgba(0, 0, 0, 0.7)',
    display: 'flex',
    alignItems: 'center',
    justifyContent: 'center',
    zIndex: 100,
  }
  const dialogStyle: React.CSSProperties = {
    background: '#161b22',
    border: '1px solid #30363d',
    borderRadius: 12,
    padding: 20,
    width: 640,
    maxWidth: 'calc(100vw - 16px)',
    maxHeight: '85vh',
    overflow: 'auto',
  }
  const tabStyle = (active: boolean): React.CSSProperties => ({
    background: active ? '#1f6feb22' : '#21262d',
    border: active ? '1px solid #1f6feb' : '1px solid #30363d',
    borderRadius: 6,
    padding: '6px 14px',
    color: '#e1e4e8',
    cursor: 'pointer',
    fontSize: 13,
  })
  const inputStyle: React.CSSProperties = {
    background: '#0d1117',
    border: '1px solid #30363d',
    borderRadius: 6,
    padding: '6px 10px',
    color: '#e1e4e8',
    fontSize: 13,
  }

  return (
    <div style={overlayStyle} onClick={onClose}>
      <div {...dialog} aria-label="Transform editor" style={dialogStyle} onClick={e => e.stopPropagation()}>
        <h2 style={{ fontSize: 18, fontWeight: 600, marginBottom: 4 }}>
          Transform editor
        </h2>
        <p style={{ color: '#8b949e', fontSize: 13, marginBottom: 16 }}>
          Apply a math op to <code>{topic}</code> and add the result as a
          new derived series.
        </p>

        <div style={{ display: 'flex', gap: 8, marginBottom: 16 }}>
          <button onClick={() => setTab('common')} style={tabStyle(tab === 'common')}>
            Common
          </button>
          <button onClick={() => setTab('expression')} style={tabStyle(tab === 'expression')}>
            Expression
          </button>
        </div>

        {tab === 'common' && (
          <div style={{ marginBottom: 16 }}>
            <label style={{ display: 'block', marginBottom: 12 }}>
              <span style={{ fontSize: 13, color: '#8b949e' }}>Operation</span>
              <select
                value={op}
                onChange={e => setOp(e.target.value as TransformOp)}
                style={{ ...inputStyle, width: '100%', marginTop: 4 }}
              >
                {(Object.keys(OP_LABELS) as TransformOp[]).map(o => (
                  <option key={o} value={o}>
                    {OP_LABELS[o]}
                  </option>
                ))}
              </select>
            </label>
            <label style={{ display: 'block', marginBottom: 12 }}>
              <span style={{ fontSize: 13, color: '#8b949e' }}>Column</span>
              <select
                value={column}
                onChange={e => setColumn(e.target.value)}
                style={{ ...inputStyle, width: '100%', marginTop: 4 }}
              >
                {numericColumns.map(c => (
                  <option key={c} value={c}>
                    {c}
                  </option>
                ))}
              </select>
            </label>
            {param && (
              <label style={{ display: 'block', marginBottom: 12 }}>
                <span style={{ fontSize: 13, color: '#8b949e' }}>{PARAM_LABELS[op] ?? param.label}</span>
                <input
                  type="number"
                  value={typed}
                  step={param.step}
                  min={param.min}
                  max={param.max}
                  aria-invalid={missing ? true : undefined}
                  aria-describedby={missing ? missingId : undefined}
                  onChange={e => setParams(prev => ({ ...prev, [param.name]: e.target.value }))}
                  style={{ ...inputStyle, width: 120, marginTop: 4 }}
                />
              </label>
            )}
          </div>
        )}

        {tab === 'expression' && (
          <div style={{ marginBottom: 16 }}>
            <label style={{ display: 'block', marginBottom: 12 }}>
              <span style={{ fontSize: 13, color: '#8b949e' }}>Polars expression</span>
              <textarea
                value={expression}
                onChange={e => setExpression(e.target.value)}
                style={{
                  ...inputStyle,
                  width: '100%',
                  marginTop: 4,
                  minHeight: 90,
                  fontFamily: 'monospace',
                  resize: 'vertical',
                }}
              />
            </label>
            <p style={{ fontSize: 11, color: '#8b949e' }}>
              Allowed: <code>pl.col(...)</code>, <code>pl.lit(...)</code>, arithmetic,
              chained methods (<code>.abs()</code>, <code>.pow(2)</code>,
              <code>.sqrt()</code>, <code>.rolling_mean(N)</code>, etc.). Forbidden:
              imports, <code>__</code> attributes, <code>pl.read_csv</code> and other
              IO functions.
            </p>
          </div>
        )}

        <div
          style={{
            background: '#0d1117',
            border: '1px solid #30363d',
            borderRadius: 6,
            padding: 8,
            marginBottom: 16,
          }}
        >
          <div style={{ display: 'flex', justifyContent: 'space-between', marginBottom: 4 }}>
            <span style={{ fontSize: 12, color: '#8b949e' }}>Preview</span>
            {loading && <span style={{ fontSize: 11, color: '#8b949e' }}>updating…</span>}
          </div>
          {missing ? (
            <div id={missingId} role="alert" style={{ color: '#f85149', fontSize: 12, padding: 8 }}>{missing}</div>
          ) : error ? (
            <div role="alert" style={{ color: '#f85149', fontSize: 12, padding: 8 }}>
              {error}
            </div>
          ) : preview && scalar ? (
            <div style={{ color: '#e1e4e8', fontSize: 13, padding: 8 }}>
              {preview.label} = {scalarText(preview)}
              <div style={{ color: '#8b949e', fontSize: 12, marginTop: 4 }}>
                One value for {preview.total === 1 ? 'the one message' : `all ${count(preview.total, 'message')}`}, so there is no line to add.
              </div>
            </div>
          ) : line && !canSave ? (
            <div style={{ color: '#8b949e', fontSize: 12, padding: 16, textAlign: 'center' }}>
              The result holds no values: every message is missing one, or gives NaN.
            </div>
          ) : line ? (
            <Plot
              data={[
                {
                  ...trace(line),
                  line: { color: '#58a6ff', width: 1.2 },
                  hoverinfo: 'skip',
                },
              ]}
              layout={{
                autosize: true,
                height: 180,
                margin: { l: 40, r: 8, t: 8, b: 36 },
                paper_bgcolor: '#0d1117',
                plot_bgcolor: '#0d1117',
                font: { color: '#8b949e', size: 10 },
                xaxis: {
                  gridcolor: '#21262d', color: '#8b949e',
                  title: { text: "seconds from the bag's start", font: { size: 10 } },
                },
                yaxis: { gridcolor: '#21262d', color: '#8b949e', range: flatRange(line), ...VALUE_AXIS },
                showlegend: false,
              }}
              style={{ width: '100%' }}
              useResizeHandler
              config={{ displayModeBar: false, responsive: true }}
            />
          ) : (
            <div style={{ color: '#8b949e', fontSize: 12, padding: 16, textAlign: 'center' }}>
              {loading ? '' : 'Adjust inputs above to preview the transform.'}
            </div>
          )}
          {!missing && !error && <Notes classic notes={preview?.notes} />}
        </div>

        <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
          <button
            onClick={onClose}
            style={{
              background: '#21262d',
              border: '1px solid #30363d',
              borderRadius: 6,
              padding: '8px 16px',
              color: '#e1e4e8',
              cursor: 'pointer',
            }}
          >
            Cancel
          </button>
          <button
            onClick={handleSave}
            disabled={!canSave}
            style={{
              background: canSave ? '#238636' : '#21262d',
              color: '#fff',
              border: 'none',
              borderRadius: 6,
              padding: '8px 16px',
              cursor: canSave ? 'pointer' : 'not-allowed',
              fontWeight: 600,
            }}
          >
            Add to plot
          </button>
        </div>
      </div>
    </div>
  )
}
