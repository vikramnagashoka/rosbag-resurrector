import React, { useEffect, useMemo, useRef, useState } from 'react'
import { api, ExplainResult, TopicSeriesResponse } from '../../api'
import { useBagFile } from '../../lib/bagFile'
import { count, fmtValue, fmtWindow, noMessages } from '../../lib/format'
import { damagedLine, drawnLine, leftOutLine, pointAt, shownLines, signalsFirst, spreadOf, toLines } from '../../lib/plotSeries'
import { useAtRest } from '../../lib/useAtRest'
import { ExplainNote } from '../../components/ExplainNote'
import FirstFew from '../../components/FirstFew'
import Messages, { TextFields } from '../../components/Messages'
import Notes from '../../components/Notes'
import LineChart, { Dot, TimeWindow } from './LineChart'
import { SERIES_COLORS } from './series'

// `plot` cell body: a line per numeric field, at the times the messages were
// recorded. Hovering sets the linked time cursor; clicking a legend entry
// hides or shows its line; dragging brushes a time window with a toolbar:
// ✦ Explain (the grounded copilot), Export range (the incident report) and
// Clear. The window is seconds from the bag's start, the same numbers in the
// readout, the header command and both requests.

// The chart is about 800 pixels wide; more points can't be told apart.
const MAX_POINTS = 800

// How long the cursor stands still before the value under it is read.
const REST_MS = 60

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
  onOtherFile?: () => void            // the bag's file isn't the one that the lines are from
}

export default function PlotCell({
  bagId, topic, shown, window: selected, cursor, onRuntime, onCursor, onShown, onWindow, onOtherFile,
}: Props) {
  const [explainState, setExplainState] = useState<'idle' | 'loading' | 'done' | 'error'>('idle')
  const [explain, setExplain] = useState<ExplainResult | null>(null)
  const [explainErr, setExplainErr] = useState<string | null>(null)
  const [resp, setResp] = useState<TopicSeriesResponse | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [reads, setReads] = useState(0)
  const file = useBagFile()

  // Another topic: nothing of the old one stays. Another file: until its lines are here.
  useEffect(() => { setResp(null); setError(null) }, [bagId, topic])
  useEffect(() => {
    if (bagId == null || !topic) return
    let cancelled = false
    const t0 = performance.now()
    api.getTopicSeries(bagId, topic, { maxPoints: MAX_POINTS })
      .then(r => { if (!cancelled) { setResp(r); setError(null); onRuntime?.(performance.now() - t0) } })
      .catch(e => { if (!cancelled) setError(String(e?.message ?? e)) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagId, topic, file, reads])

  // An explanation belongs to the window it was asked for, of the file that was there.
  const windowKey = selected?.join()
  const explaining = useRef(0)
  useEffect(() => {
    explaining.current++   // an answer still to come is about the old one
    setExplainState('idle'); setExplain(null); setExplainErr(null)
  }, [windowKey, topic, file, reads])

  const all = useMemo(
    () => signalsFirst(resp ? toLines(resp.series) : [])
      .map((line, i) => ({ ...line, color: SERIES_COLORS[i % SERIES_COLORS.length], spread: spreadOf(line) })),
    [resp],
  )
  const on = useMemo(() => shownLines(all, shown), [all, shown])
  const lines = useMemo(() => all.filter(l => on.has(l.label)), [all, on])

  // A topic drawn by its lows and highs has no line through most messages, so
  // the one at the cursor is asked for. Without a cursor, the last.
  const sec = cursor ?? resp?.last_sec ?? null
  const asked = resp?.downsampled && sec !== null && all.some(l => sec >= l.t[0] && sec <= l.t[l.t.length - 1])
  const recorded = useAtRest(
    asked ? signal => api.getValueAt(bagId!, topic!, sec, signal).then(at => ({ ...at, sec, lines: resp!.file })) : null,
    REST_MS, [bagId, topic, asked, sec, resp?.file],
  )
  // Read from another file than the lines: draw them again, from that one.
  const value = recorded.data?.lines === resp?.file ? recorded.data : null
  const other = !!value && value.file !== resp!.file
  useEffect(() => {
    if (!other) return
    setReads(n => n + 1)
    onOtherFile?.()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [other])
  const answer = !other && value?.sec === sec ? value : null

  function runExplain() {
    if (bagId == null || !selected) return
    const ask = ++explaining.current
    setExplainState('loading'); setExplain(null); setExplainErr(null)
    api.explainTimeRange(bagId, selected[0], selected[1])
      .then(r => { if (ask === explaining.current) { setExplain(r); setExplainState('done') } })
      .catch(e => { if (ask === explaining.current) { setExplainErr(String(e?.message ?? e)); setExplainState('error') } })
  }
  function exportRange() {
    if (bagId == null || !selected) return
    window.open(api.reportUrl(bagId, ...selected), '_blank')
  }
  function toggle(label: string) {
    const next = all.filter(l => (l.label === label ? !on.has(label) : on.has(l.label))).map(l => l.label)
    onShown?.(next)
  }

  if (bagId == null || !topic) return <div className="nb-cell-loading">No topic selected.</div>
  if (error) return <div className="nb-cell-loading" role="alert">{error}</div>
  if (!resp) return <div className="nb-cell-loading">Loading {topic}…</div>
  if (!resp.total && !resp.damaged.length) return <div className="nb-cell-loading">{noMessages(topic)}</div>
  const leftOut = leftOutLine(resp.left_out)
  const damaged = damagedLine(resp.damaged)
  if (!all.length) {
    return (
      <div className="nb-cell-loading">
        {resp.text.length ? `${topic} holds no numbers to plot. Its messages:` : `No numeric series to plot on ${topic}.`}
        {resp.text.length > 0 && <Messages bagId={bagId} topic={topic} />}
        <Notes notes={resp.notes} />
        {damaged && <div className="nb-plot-note" role="alert">{damaged}</div>}
        {leftOut && <div className="nb-plot-note">{leftOut}</div>}
      </div>
    )
  }

  // The message at the cursor on each line, or null where there is none.
  const recordedAt = (line: typeof all[number]) => {
    if (answer) {
      const v = answer.values[line.label] ?? null
      return v === null || answer.t_sec === null ? null : { t: answer.t_sec, v }
    }
    return asked || cursor == null ? null : pointAt(line, cursor, resp.reach_sec)
  }
  const valueText = (line: typeof all[number]) => {
    if (asked && !answer) return recorded.problem ? '—' : '…'
    if (asked || cursor != null) return fmtValue(recordedAt(line)?.v, line.spread)
    return fmtValue(line.v.filter(v => v !== null).pop(), line.spread)
  }
  // Until the answer is there, the dot sits on the nearest drawn point.
  const dots = cursor == null ? [] : lines.flatMap((line): Dot[] => {
    const at = asked && !answer ? pointAt(line, cursor) : recordedAt(line)
    return at ? [{ ...at, label: line.label, color: line.color }] : []
  })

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
              {isOn && <span className="nb-legend-val">{valueText(line)}</span>}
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
          dots={dots}
          onCursor={onCursor}
          selection={selected}
          onSelect={w => onWindow?.(w ?? undefined)}
        />
      )}
      {recorded.problem && (
        <div className="nb-plot-note" role="alert">Couldn’t read the value at the cursor: {recorded.problem}</div>
      )}
      <Notes notes={resp.notes} />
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
