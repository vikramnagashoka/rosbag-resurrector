import React, { useEffect, useMemo, useState } from 'react'
import { api, ExplainResult, TopicSeriesResponse } from '../../api'
import { count, fmtValue, fmtWindow } from '../../lib/format'
import { damagedLine, drawnLine, leftOutLine, nearestIndex, shownLines, signalsFirst, toLines } from '../../lib/plotSeries'
import { ExplainNote } from '../../components/ExplainNote'
import FirstFew from '../../components/FirstFew'
import Messages, { TextFields } from '../../components/Messages'
import LineChart, { TimeWindow } from './LineChart'
import { SERIES_COLORS } from './series'

// `plot` cell body: a line per numeric field, at the times the messages were
// recorded. Hovering sets the linked time cursor; clicking a legend entry
// hides or shows its line; dragging brushes a time window with a toolbar:
// ✦ Explain (the grounded copilot), Export range (the incident report) and
// Clear. The window is seconds from the bag's start, the same numbers in the
// readout, the header command and both requests.

// The chart is about 800 pixels wide; more points can't be told apart.
const MAX_POINTS = 800

interface Props {
  bagId?: number
  topic?: string
  shown?: string[]                    // the lines the user picked; undefined = the default
  window?: TimeWindow                 // the brushed window, kept on the cell
  cursor?: number | null              // seconds from the bag's start
  onRuntime?: (ms: number) => void
  onCursor?: (sec: number | null) => void
  onShown?: (labels: string[] | undefined) => void
  onWindow?: (window: TimeWindow | undefined) => void
}

export default function PlotCell({
  bagId, topic, shown, window: selected, cursor, onRuntime, onCursor, onShown, onWindow,
}: Props) {
  const [explainState, setExplainState] = useState<'idle' | 'loading' | 'done' | 'error'>('idle')
  const [explain, setExplain] = useState<ExplainResult | null>(null)
  const [explainErr, setExplainErr] = useState<string | null>(null)
  const [resp, setResp] = useState<TopicSeriesResponse | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    if (bagId == null || !topic) return
    let cancelled = false
    setResp(null); setError(null)
    const t0 = performance.now()
    api.getTopicSeries(bagId, topic, { maxPoints: MAX_POINTS })
      .then(r => { if (!cancelled) { setResp(r); onRuntime?.(performance.now() - t0) } })
      .catch(e => { if (!cancelled) setError(String(e?.message ?? e)) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagId, topic])

  // An explanation belongs to the window it was asked for.
  const windowKey = selected?.join()
  useEffect(() => { setExplainState('idle'); setExplain(null); setExplainErr(null) }, [windowKey, topic])

  const all = useMemo(
    () => signalsFirst(resp ? toLines(resp.series) : [])
      .map((line, i) => ({ ...line, color: SERIES_COLORS[i % SERIES_COLORS.length] })),
    [resp],
  )
  const on = useMemo(() => shownLines(all, shown), [all, shown])
  const lines = useMemo(() => all.filter(l => on.has(l.label)), [all, on])

  function runExplain() {
    if (bagId == null || !selected) return
    setExplainState('loading'); setExplain(null); setExplainErr(null)
    api.explainTimeRange(bagId, selected[0], selected[1])
      .then(r => { setExplain(r); setExplainState('done') })
      .catch(e => { setExplainErr(String(e?.message ?? e)); setExplainState('error') })
  }
  function exportRange() {
    if (bagId == null || !selected) return
    window.open(`/api/bags/${bagId}/report?start_sec=${selected[0]}&end_sec=${selected[1]}&fmt=html`, '_blank')
  }
  function toggle(label: string) {
    const next = all.filter(l => (l.label === label ? !on.has(label) : on.has(l.label))).map(l => l.label)
    onShown?.(next)
  }

  if (bagId == null || !topic) return <div className="nb-cell-loading">No topic selected.</div>
  if (error) return <div className="nb-cell-loading" role="alert">{error}</div>
  if (!resp) return <div className="nb-cell-loading">Loading {topic}…</div>
  const leftOut = leftOutLine(resp.left_out)
  const damaged = damagedLine(resp.damaged)
  if (!all.length) {
    return (
      <div className="nb-cell-loading">
        {resp.text.length ? `${topic} holds no numbers to plot. Its messages:` : `No numeric series to plot on ${topic}.`}
        {resp.text.length > 0 && <Messages bagId={bagId} topic={topic} />}
        {damaged && <div className="nb-plot-note" role="alert">{damaged}</div>}
        {leftOut && <div className="nb-plot-note">{leftOut}</div>}
      </div>
    )
  }

  const valueAt = (line: typeof all[number]): number | null => {
    if (!line.t.length) return null
    if (cursor != null) {
      return cursor < line.t[0] || cursor > line.t[line.t.length - 1] ? null : line.v[nearestIndex(line.t, cursor)]
    }
    for (let i = line.v.length - 1; i >= 0; i--) if (line.v[i] !== null) return line.v[i]
    return null
  }

  return (
    <div>
      <div className="nb-plot-legend">
        {all.map(line => {
          const isOn = on.has(line.label)
          return (
            <button
              type="button"
              className={`nb-legend-chip${isOn ? '' : ' off'}`}
              key={line.label}
              aria-pressed={isOn}
              title={isOn ? `Hide ${line.label}` : `Show ${line.label}`}
              onClick={() => toggle(line.label)}
            >
              <span className="nb-legend-swatch" style={{ background: line.color }} />
              {line.label}
              {isOn && <span className="nb-legend-val">{fmtValue(valueAt(line))}</span>}
            </button>
          )
        })}
        {all.length > 1 && (
          <span className="nb-legend-all">
            <button type="button" onClick={() => onShown?.(all.map(l => l.label))}>All</button>
            <button type="button" onClick={() => onShown?.([])}>None</button>
            {shown && <button type="button" onClick={() => onShown?.(undefined)}>Default</button>}
          </span>
        )}
        <span className="nb-plot-meta">{drawnLine(resp.total, resp.downsampled, lines)}</span>
      </div>

      {lines.length === 0 ? (
        <div className="nb-cell-loading">Every line is hidden. Click a name above to show it.</div>
      ) : lines.every(l => l.v.every(v => v === null)) ? (
        <div className="nb-cell-loading">
          {lines.map(l => l.label).join(', ')} {lines.length === 1 ? 'holds' : 'hold'} no values in this bag (missing or NaN throughout).
        </div>
      ) : (
        <LineChart
          lines={lines}
          cursor={cursor}
          onCursor={onCursor}
          selection={selected}
          onSelect={w => onWindow?.(w ?? undefined)}
        />
      )}
      {damaged && <div className="nb-plot-note" role="alert">{damaged}</div>}
      {leftOut && <div className="nb-plot-note">{leftOut}</div>}
      <TextFields key={topic} fields={resp.text} bagId={bagId} topic={topic} />

      {selected && (
        <div className="nb-sel-toolbar">
          <span className="nb-sel-readout">{fmtWindow(selected)}</span>
          <button className="nb-sel-btn accent" onClick={runExplain}>✦ Explain</button>
          <button className="nb-sel-btn" onClick={exportRange}>Export range</button>
          <button className="nb-sel-btn nb-sel-spacer" onClick={() => onWindow?.(undefined)}>Clear</button>
        </div>
      )}

      {explainState !== 'idle' && selected && (
        <div className="nb-explain">
          {explainState === 'loading' && (
            <div className="nb-explain-loading">✦ Analyzing {fmtWindow(selected)}…</div>
          )}
          {explainState === 'error' && (
            <div className="nb-explain-body">Couldn’t explain this window: {explainErr}</div>
          )}
          {explainState === 'done' && explain && (
            <>
              <div className="nb-explain-head">
                <span className="nb-explain-spark">✦</span>
                <span className="nb-explain-title">Explanation</span>
                <span className="nb-explain-badge">
                  {explain.source === 'llm' ? 'AI narrative' : 'rule-based'}
                </span>
              </div>
              <ExplainNote result={explain} className="nb-explain-note" />
              <div className="nb-explain-body">{explain.narrative}</div>
              <div className="nb-explain-evidence">
                {count(explain.evidence.totals.messages_in_window, 'msg')} ·{' '}
                {count(explain.evidence.totals.active_topics, 'active topic')}
              </div>
              <FirstFew items={explain.evidence.health_issues} count={3} what="findings">
                {(h, i) => (
                  <div className="nb-explain-finding" key={i}>
                    {h.severity.toUpperCase()} {h.check}{h.topic ? ` [${h.topic}]` : ''}: {h.message}
                  </div>
                )}
              </FirstFew>
            </>
          )}
        </div>
      )}
    </div>
  )
}
