import React, { useMemo, useState } from 'react'
import type { SeriesLine } from '../../api'
import { axisLabels, fmtSec, fmtValue, snapWindow } from '../../lib/format'
import { isRounding } from '../../lib/plotSeries'

// The notebook's line chart (inline SVG): plot, transform, query and compare
// cells draw with it, so they agree on the time axis, the value scale and
// what a gap looks like. Times are seconds from the bag's start.

export interface ChartLine extends SeriesLine {
  label: string
  color: string
}

export type TimeWindow = [number, number]

export interface ChartScale {
  tMin: number
  tMax: number
  vMin: number
  vMax: number
  x: (sec: number) => number     // 0-1000, the viewBox's width
  y: (value: number) => number   // 0-200, the viewBox's height
}

export function chartScale(lines: SeriesLine[], computed = false): ChartScale | null {
  let tMin = Infinity, tMax = -Infinity, vMin = Infinity, vMax = -Infinity
  for (const { t, v } of lines) {
    if (t.length) { tMin = Math.min(tMin, t[0]); tMax = Math.max(tMax, t[t.length - 1]) }
    for (const value of v) {
      if (value === null) continue
      vMin = Math.min(vMin, value); vMax = Math.max(vMax, value)
    }
  }
  if (vMin > vMax) return null   // nothing but gaps
  if (computed && isRounding(vMax - vMin, Math.max(Math.abs(vMin), Math.abs(vMax)))) vMin = vMax
  // A single message or a constant sits in the middle, not on an edge.
  const x = tMax > tMin ? (sec: number) => ((sec - tMin) / (tMax - tMin)) * 1000 : () => 500
  const y = vMax > vMin ? (value: number) => 10 + (1 - (value - vMin) / (vMax - vMin)) * 180 : () => 100
  return { tMin, tMax, vMin, vMax, x, y }
}

// The line's unbroken stretches as polyline points. A null ends one; a value
// alone between two gaps is doubled so its round cap still draws a dot.
export function segments({ t, v }: SeriesLine, scale: ChartScale): string[] {
  const out: string[] = []
  let run: string[] = []
  const flush = () => {
    if (run.length) out.push((run.length === 1 ? [run[0], run[0]] : run).join(' '))
    run = []
  }
  for (let i = 0; i < t.length; i++) {
    const value = v[i]
    if (value === null) flush()
    else run.push(`${scale.x(t[i]).toFixed(2)},${scale.y(value).toFixed(2)}`)
  }
  flush()
  return out
}

// A message on one of the lines, at the time it was recorded.
export interface Dot { label: string; t: number; v: number; color: string }

interface Props {
  lines: ChartLine[]
  // A formula's results: ones that differ by rounding only are drawn flat.
  computed?: boolean
  // Seconds; the dashed line and its readout. Outside the axis it's not drawn.
  cursor?: number | null
  // The messages at the cursor.
  dots?: Dot[]
  onCursor?: (sec: number | null) => void
  // A brushed window. With onSelect, dragging makes one.
  selection?: TimeWindow | null
  onSelect?: (window: TimeWindow | null) => void
}

export default function LineChart({ lines, computed, cursor, dots, onCursor, selection, onSelect }: Props) {
  // Where the drag started, and the band while it lasts.
  const [dragFrom, setDragFrom] = useState<number | null>(null)
  const [dragging, setDragging] = useState<TimeWindow | null>(null)

  // Recomputed when the data changes, not on hover.
  const scale = useMemo(() => chartScale(lines, computed), [lines, computed])
  const drawn = useMemo(
    () => (scale ? lines.map(line => ({ line, parts: segments(line, scale) })) : []),
    [lines, scale],
  )
  if (!scale) return null

  const { tMin, tMax } = scale
  const span = tMax - tMin
  const interactive = !!onCursor || !!onSelect

  function secAt(e: React.MouseEvent): number {
    const rect = e.currentTarget.getBoundingClientRect()
    return Math.min(tMax, tMin + Math.max(0, Math.min(1, (e.clientX - rect.left) / rect.width)) * span)
  }
  function move(e: React.MouseEvent) {
    const sec = secAt(e)
    if (dragFrom === null) onCursor?.(sec)
    else setDragging([Math.min(dragFrom, sec), Math.max(dragFrom, sec)])
  }
  // Ends where the mouse is, not at its last move: a quick drag past the
  // edge would stop short of it.
  function finish(e: React.MouseEvent) {
    if (dragFrom === null) return
    const sec = secAt(e)
    const width = Math.abs(sec - dragFrom)
    // A near-zero drag is a click, which clears the selection.
    onSelect?.(width > span * 0.01 ? snapWindow([Math.min(dragFrom, sec), Math.max(dragFrom, sec)]) : null)
    setDragFrom(null); setDragging(null)
  }

  const band = dragging ?? selection ?? null
  const showCursor = cursor != null && cursor >= tMin && cursor <= tMax
  const pct = (sec: number) => scale.x(sec) / 10

  return (
    <div
      className="nb-chart-wrap"
      style={interactive ? { cursor: 'crosshair' } : undefined}
      onMouseMove={interactive ? move : undefined}
      onMouseDown={onSelect ? e => { e.preventDefault(); setDragFrom(secAt(e)); setDragging(null) } : undefined}
      onMouseUp={onSelect ? finish : undefined}
      onMouseLeave={onSelect ? finish : undefined}
    >
      {band && (
        <div className="nb-sel-band" style={{ left: `${pct(band[0])}%`, width: `${pct(band[1]) - pct(band[0])}%` }} />
      )}
      <svg className="nb-chart" viewBox="0 0 1000 200" preserveAspectRatio="none">
        {[50, 100, 150].map(gy => (
          <line key={gy} x1="0" x2="1000" y1={gy} y2={gy} stroke="#f0ebe1" strokeWidth="1" />
        ))}
        {drawn.map(({ line, parts }) => (
          <g key={line.label} data-series={line.label}>
            {parts.map((points, i) => (
              <polyline key={i} points={points} fill="none" stroke={line.color}
                strokeWidth="2" strokeLinejoin="round" strokeLinecap="round" vectorEffect="non-scaling-stroke" />
            ))}
          </g>
        ))}
        {showCursor && (
          <>
            <line
              x1={scale.x(cursor)} x2={scale.x(cursor)} y1="0" y2="200"
              stroke="#2563c9" strokeWidth="1" strokeDasharray="4 3" vectorEffect="non-scaling-stroke"
            />
            {dots?.map(dot => (
              <circle key={dot.label} cx={scale.x(dot.t)} cy={scale.y(dot.v)} r="3.5"
                fill={dot.color} stroke="#fffdf9" strokeWidth="1" vectorEffect="non-scaling-stroke" />
            ))}
          </>
        )}
      </svg>
      <span className="nb-chart-y top">{fmtValue(scale.vMax, scale.vMax - scale.vMin)}</span>
      {scale.vMax > scale.vMin && <span className="nb-chart-y bottom">{fmtValue(scale.vMin, scale.vMax - scale.vMin)}</span>}
      {showCursor && (
        <div className="nb-cursor-readout" style={{ left: `${pct(cursor)}%` }}>{fmtSec(cursor, span)}</div>
      )}
      <div className="nb-chart-xaxis">
        {(span > 0 ? axisLabels(tMin, tMax) : [fmtSec(tMin)]).map((label, i) => <span key={i}>{label}</span>)}
      </div>
    </div>
  )
}
