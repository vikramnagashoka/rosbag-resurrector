// Plotly-based multi-topic plot with linked cursors, brush zoom,
// and user annotations. Every time here is seconds from the bag's start.
//
// Architecture
// ════════════
//
//   parent Explorer
//     │ passes `topics: PlotSeries[]` — one per selected topic/column
//     ▼
//   TopicPlot
//     │
//     ├── Plotly figure with one subplot per series, shared x-axis
//     │
//     ├── onRelayout(xrange) ──▶ parent re-fetches topic data
//     │                         (downsampled inside new range)
//     │
//     ├── onPoint(x) ──▶ the time under the pointer, for a bookmark
//     │                 made by key
//     │
//     ├── onDoubleClick ──▶ parent goes back to the whole topic
//     │
//     └── onMark(x) ──▶ a click: parent opens the bookmark dialog

import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import Plot from 'react-plotly.js'
// Use the lighter cartesian bundle to keep page weight down.
// plotly.js-cartesian-dist-min is ~1MB gz vs ~3MB for full plotly.
// @ts-ignore — the package exports ES modules but has no types.
import Plotly from 'plotly.js-cartesian-dist-min'
import type { ModeBarDefaultButtons } from 'plotly.js'
import { Annotation } from '../api'
import { hoverDigits, plotText } from '../lib/format'
import { flatRange, hoverValues, Line, trace, VALUE_AXIS } from '../lib/plotSeries'

// One object for all renders: with another one the chart is drawn again from the
// layout it has, and forgets which range is the user's.
const CONFIG = {
  displaylogo: false,
  responsive: true,
  // Leave 'select2d' visible — paired with the "Select range"
  // toolbar button it gives users two ways to enter select mode.
  // Plotly's own resets go back to the zoomed window it was given.
  modeBarButtonsToRemove: ['lasso2d', 'autoScale2d', 'resetScale2d'] as ModeBarDefaultButtons[],
  doubleClick: false as const,
}

interface Props {
  series: Line[]
  // Optional derived series (from the TransformEditor). They render as
  // an extra subplot at the bottom, dashed line so the user can tell
  // which is the original.
  derivedSeries?: Line[]
  // The zoomed window, or null for the whole topic.
  range?: { start: number; end: number } | null
  onZoom?: (startSec: number | null, endSec: number | null) => void
  // Shift-drag range selection (separate from zoom). The parent uses
  // this to drive the trim-export popover.
  onRangeSelected?: (startSec: number, endSec: number) => void
  // Drawn as dashed lines; the parent keeps them for the list as well.
  annotations: Annotation[]
  // The time of the message under the pointer, and of a click on the chart.
  onPoint?: (sec: number) => void
  onMark?: (sec: number) => void
  // When true, switch the chart drag mode from zoom to box-select so
  // the next horizontal drag fires onRangeSelected. Toggled by the
  // "Select range" button in the parent toolbar.
  selectMode?: boolean
}

// Plotly's own limit between the two clicks of a double-click, and a bit.
const DOUBLE_CLICK_MS = 320

export default function TopicPlot({
  series,
  derivedSeries,
  range,
  onZoom,
  onRangeSelected,
  annotations,
  onPoint,
  onMark,
  selectMode = false,
}: Props) {
  // A y zoom, which the parent never hears of, holds while its line is there:
  // through a new bookmark, or more points for the window. Bumped by a
  // double-click, which drops it.
  const [resets, setResets] = useState(0)
  // Going back to the whole topic does the same.
  const [zoomed, setZoomed] = useState(!!range)
  if (zoomed !== !!range) {
    setZoomed(!!range)
    if (!range) setResets(n => n + 1)
  }

  const digits = range ? hoverDigits(range.end - range.start) : 3
  const plotData = useMemo(() => {
    const all = [
      ...series.map((s, i) => ({
        ...trace(s),
        name: plotText(s.label),
        xaxis: 'x',
        yaxis: i === 0 ? 'y' : `y${i + 1}`,
        customdata: hoverValues(s),
        hovertemplate: `<b>%{fullData.name}</b><br>t=%{x:.${digits}f}s<br>v=%{customdata}<extra></extra>`,
        line: { width: 1.2 },
      })),
      // Derived series live in their own subplot at the bottom so they
      // don't visually compete with the primary series.
      ...(derivedSeries ?? []).map((s, i) => ({
        ...trace(s),
        name: plotText(s.label),
        xaxis: 'x',
        yaxis: `y${series.length + i + 1}`,
        customdata: hoverValues(s),
        hovertemplate: `<b>%{fullData.name} (derived)</b><br>t=%{x:.${digits}f}s<br>v=%{customdata}<extra></extra>`,
        line: { width: 1.2, dash: 'dot' as const },
      })),
    ]
    return all
  }, [series, derivedSeries, digits])

  const plotLayout = useMemo(() => {
    const totalRows = series.length + (derivedSeries?.length ?? 0)
    const axes: Record<string, unknown> = {}
    // Each subplot needs enough vertical space for at least the y-axis
    // title text. With many rows (e.g. /imu/data has ~13 numeric columns
    // plus a derived series) the per-row domain shrinks below the label
    // height and the label collides with the next subplot's plot area.
    // Cap title font + tick font sizes proportionally.
    const tightStack = totalRows >= 8
    const titleFontSize = tightStack ? 9 : 11
    const tickFontSize = tightStack ? 9 : 10
    const subplotHeight = 1 / Math.max(totalRows, 1)
    // Domains are fractions of the whole figure. A fixed gap can consume
    // an entire row, making Plotly draw each subplot over the others.
    const verticalGap = Math.min(totalRows >= 6 ? 0.04 : 0.02, subplotHeight / 4)
    series.forEach((_, i) => {
      const domainTop = 1 - i * subplotHeight
      const domainBottom = 1 - (i + 1) * subplotHeight + verticalGap
      axes[`yaxis${i === 0 ? '' : i + 1}`] = {
        domain: [domainBottom, domainTop],
        title: { text: plotText(series[i].label), font: { size: titleFontSize } },
        tickfont: { size: tickFontSize },
        gridcolor: '#30363d',
        zerolinecolor: '#30363d',
        color: '#8b949e',
        automargin: true,
        uirevision: `${series[i].label} ${resets}`,
        ...VALUE_AXIS,
      }
    })
    // Derived series occupy the bottom slots.
    ;(derivedSeries ?? []).forEach((s, i) => {
      const slot = series.length + i
      const domainTop = 1 - slot * subplotHeight
      const domainBottom = 1 - (slot + 1) * subplotHeight + verticalGap
      axes[`yaxis${slot + 1}`] = {
        domain: [domainBottom, domainTop],
        title: { text: plotText(s.label.length > 28 ? `${s.label.slice(0, 27)}…` : s.label), font: { size: titleFontSize, color: '#a371f7' } },
        tickfont: { size: tickFontSize },
        gridcolor: '#30363d',
        zerolinecolor: '#30363d',
        color: '#a371f7',
        automargin: true,
        range: flatRange(s),
        uirevision: `${s.label} ${resets}`,
        ...VALUE_AXIS,
      }
    })
    // Translate annotations to shapes (vertical dashed lines).
    const shapes = annotations.map(a => ({
      type: 'line' as const,
      xref: 'x' as const,
      yref: 'paper' as const,
      x0: a.t_sec,
      x1: a.t_sec,
      y0: 0,
      y1: 1,
      line: { color: '#f85149', width: 1, dash: 'dash' as const },
    }))
    const annotationLabels = annotations.map(a => {
      return {
        x: a.t_sec,
        y: 1,
        xref: 'x' as const,
        yref: 'paper' as const,
        text: plotText(a.text.length > 40 ? a.text.slice(0, 37) + '…' : a.text),
        showarrow: true,
        arrowhead: 2,
        arrowsize: 0.7,
        ax: 0,
        ay: -20,
        font: { size: 10, color: '#f85149' },
        bgcolor: 'rgba(13,17,23,0.9)',
        bordercolor: '#f85149',
        borderpad: 3,
      }
    })
    // Per-subplot floor of 140px so even tight stacks stay legible. The
    // left margin widens with row count because tighter rows need more
    // automargin headroom for the y-axis labels.
    const perRowHeight = totalRows >= 8 ? 140 : 180
    const leftMargin = totalRows >= 8 ? 110 : 80
    return {
      autosize: true,
      paper_bgcolor: '#161b22',
      plot_bgcolor: '#0d1117',
      font: { color: '#e1e4e8', size: 11 },
      margin: { l: leftMargin, r: 12, t: annotations.length ? 32 : 12, b: 40 },   // room for the note labels
      height: Math.max(200, totalRows * perRowHeight),
      hovermode: 'x unified' as const,
      xaxis: {
        // Under the last subplot, not the first.
        anchor: (totalRows > 1 ? `y${totalRows}` : 'y') as 'y',
        title: { text: "seconds from the bag's start", font: { size: 11 } },
        // The window asked for, not the span of what came back: a gap at its
        // edge is information.
        ...(range ? { range: [range.start, range.end] } : { autorange: true as const }),
        gridcolor: '#30363d',
        zerolinecolor: '#30363d',
        color: '#8b949e',
        rangeslider: totalRows === 1 ? { visible: false } : undefined,
      },
      ...axes,
      shapes,
      annotations: annotationLabels,
      showlegend: false,
      // Drag-mode is toggled by the parent's "Select range" button. In
      // 'zoom' (default) drag pans/zooms the time axis; in 'select' a
      // horizontal drag fires onSelected which the parent uses to open
      // the trim popover. Plotly's `selectdirection: 'h'` constrains
      // the brush to the time axis so y-coords don't matter.
      dragmode: (selectMode ? 'select' : 'zoom') as 'select' | 'zoom',
      selectdirection: 'h' as const,
    }
  }, [series, derivedSeries, annotations, range, selectMode, resets])

  // onRelayout fires on zoom/brush AND on box-select (Plotly 2.x emits
  // a `selections` array on relayout for the new persistent selections).
  // We forward both: zoom -> onZoom, select -> onRangeSelected.
  const handleRelayout = useCallback(
    (event: any) => {
      // Selection path: when dragmode='select', completing a drag emits
      // event.selections = [{x0, x1, y0, y1, ...}]. Empty array on
      // deselect.
      const sel = event?.selections
      if (Array.isArray(sel) && sel.length > 0 && onRangeSelected) {
        const last = sel[sel.length - 1]
        const a = Number(last.x0)
        const b = Number(last.x1)
        if (isFinite(a) && isFinite(b) && Math.abs(b - a) > 1e-6) {
          onRangeSelected(Math.min(a, b), Math.max(a, b))
          return
        }
      }
      // Zoom path.
      if (!onZoom) return
      if (event['xaxis.autorange']) {
        onZoom(null, null)
      } else if (
        'xaxis.range[0]' in event &&
        'xaxis.range[1]' in event
      ) {
        onZoom(Number(event['xaxis.range[0]']), Number(event['xaxis.range[1]']))
      }
    },
    [onZoom, onRangeSelected],
  )

  // The first click of a double-click looks like any other. Its bookmark dialog
  // waits this long, or it would cover the chart before the second one.
  const clickTimer = useRef<number | undefined>(undefined)
  const lastDoubleClick = useRef(-Infinity)
  useEffect(() => () => window.clearTimeout(clickTimer.current), [])

  const handleDoubleClick = useCallback(() => {
    window.clearTimeout(clickTimer.current)
    lastDoubleClick.current = performance.now()
    setResets(n => n + 1)
    onZoom?.(null, null)
  }, [onZoom])

  const handleClick = useCallback(
    (event: any) => {
      if (!event?.points?.length || event.event?.detail > 1) return
      // Plotly reports the double-click first and its click after. It also
      // counts a drag and a quick click as one, whose click has detail 1.
      if (performance.now() - lastDoubleClick.current < DOUBLE_CLICK_MS) return
      const xSec = Number(event.points[0].x)
      if (!isFinite(xSec)) return
      window.clearTimeout(clickTimer.current)
      clickTimer.current = window.setTimeout(() => onMark?.(xSec), DOUBLE_CLICK_MS)
    },
    [onMark],
  )

  const handleHover = useCallback((event: any) => {
    const xSec = Number(event?.points?.[0]?.x)
    if (isFinite(xSec)) onPoint?.(xSec)
  }, [onPoint])

  // Box-selection (shift-drag): forward the time range to the parent
  // for trim-export. Plotly returns null on deselect; we ignore that.
  const handleSelected = useCallback(
    (event: any) => {
      if (!onRangeSelected) return
      const xRange = event?.range?.x
      if (!Array.isArray(xRange) || xRange.length < 2) return
      const a = Number(xRange[0])
      const b = Number(xRange[1])
      if (!isFinite(a) || !isFinite(b)) return
      const start = Math.min(a, b)
      const end = Math.max(a, b)
      if (end - start < 1e-6) return
      onRangeSelected(start, end)
    },
    [onRangeSelected],
  )

  if (series.length === 0) {
    return (
      <div
        style={{
          background: '#161b22',
          border: '1px solid #30363d',
          borderRadius: 8,
          padding: 24,
          color: '#8b949e',
          textAlign: 'center',
        }}
      >
        No numeric data to plot for this topic.
      </div>
    )
  }

  return (
    <div
      style={{
        background: '#161b22',
        border: '1px solid #30363d',
        borderRadius: 8,
        padding: 12,
      }}
    >
      <Plot
        data={plotData}
        layout={plotLayout}
        style={{ width: '100%' }}
        useResizeHandler
        config={CONFIG}
        onRelayout={handleRelayout}
        onClick={handleClick}
        onDoubleClick={handleDoubleClick}
        onHover={handleHover}
        onSelected={handleSelected}
      />
    </div>
  )
}
