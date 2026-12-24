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
//     ├── onHover(x) ──▶ rAF-throttled cursor lines drawn across
//     │                  every subplot (linked cursors)
//     │
//     ├── onDoubleClick ──▶ parent goes back to the whole topic
//     │
//     └── onClick(x, y) ──▶ opens annotation popup; POST to
//                           /api/bags/{id}/annotations; re-render
//                           as pinned note.

import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import Plot from 'react-plotly.js'
// Use the lighter cartesian bundle to keep page weight down.
// plotly.js-cartesian-dist-min is ~1MB gz vs ~3MB for full plotly.
// @ts-ignore — the package exports ES modules but has no types.
import Plotly from 'plotly.js-cartesian-dist-min'
import { api, Annotation } from '../api'
import { runWithToast, useErrorToast } from '../ErrorToast'
import { flatRange, hasLonePoint, hoverValues, Line, VALUE_AXIS } from '../lib/plotSeries'
import { useDialog } from '../lib/useDialog'

interface Props {
  bagId: number
  topicName: string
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
  // Lifted annotations state — managed by the parent (Explorer) so
  // TopicPlot and BookmarksPanel see the same source of truth. When
  // either component mutates, the parent updates these and both
  // re-render together.
  annotations: Annotation[]
  onAnnotationsChanged: (next: Annotation[]) => void
  // When true, switch the chart drag mode from zoom to box-select so
  // the next horizontal drag fires onRangeSelected. Toggled by the
  // "Select range" button in the parent toolbar.
  selectMode?: boolean
}

// Plotly's own limit between the two clicks of a double-click, and a bit.
const DOUBLE_CLICK_MS = 320

// A missing value is a null, which Plotly draws as a gap. A value alone
// between two gaps has no line to sit on, so such a series gets dots.
const drawMode = (s: Line) => (hasLonePoint(s) ? 'lines+markers' as const : 'lines' as const)

export default function TopicPlot({
  bagId,
  topicName,
  series,
  derivedSeries,
  range,
  onZoom,
  onRangeSelected,
  annotations,
  onAnnotationsChanged,
  selectMode = false,
}: Props) {
  const toast = useErrorToast()
  const [pendingNote, setPendingNote] = useState<{ t_sec: number; label: string } | null>(null)
  const [noteText, setNoteText] = useState('')
  const hoverRef = useRef<number | null>(null) // rAF id
  // Bumped by a double-click: a fresh layout drops a y zoom, which the
  // parent never hears of.
  const [resets, setResets] = useState(0)

  const plotData = useMemo(() => {
    const all = [
      ...series.map((s, i) => ({
        type: 'scattergl' as const,
        mode: drawMode(s),
        marker: { size: 4 },
        name: s.label,
        x: s.t,
        y: s.v,
        xaxis: 'x',
        yaxis: i === 0 ? 'y' : `y${i + 1}`,
        customdata: hoverValues(s),
        hovertemplate: `<b>${s.label}</b><br>t=%{x:.3f}s<br>v=%{customdata}<extra></extra>`,
        line: { width: 1.2 },
      })),
      // Derived series live in their own subplot at the bottom so they
      // don't visually compete with the primary series.
      ...(derivedSeries ?? []).map((s, i) => ({
        type: 'scattergl' as const,
        mode: drawMode(s),
        marker: { size: 4 },
        name: s.label,
        x: s.t,
        y: s.v,
        xaxis: 'x',
        yaxis: `y${series.length + i + 1}`,
        customdata: hoverValues(s),
        hovertemplate: `<b>${s.label} (derived)</b><br>t=%{x:.3f}s<br>v=%{customdata}<extra></extra>`,
        line: { width: 1.2, dash: 'dot' as const },
      })),
    ]
    return all
  }, [series, derivedSeries])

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
    const verticalGap = totalRows >= 6 ? 0.04 : 0.02
    const subplotHeight = 1 / Math.max(totalRows, 1)
    series.forEach((_, i) => {
      const domainTop = 1 - i * subplotHeight
      const domainBottom = 1 - (i + 1) * subplotHeight + verticalGap
      axes[`yaxis${i === 0 ? '' : i + 1}`] = {
        domain: [domainBottom, domainTop],
        title: { text: series[i].label, font: { size: titleFontSize } },
        tickfont: { size: tickFontSize },
        gridcolor: '#30363d',
        zerolinecolor: '#30363d',
        color: '#8b949e',
        automargin: true,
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
        title: { text: s.label.length > 28 ? `${s.label.slice(0, 27)}…` : s.label, font: { size: titleFontSize, color: '#a371f7' } },
        tickfont: { size: tickFontSize },
        gridcolor: '#30363d',
        zerolinecolor: '#30363d',
        color: '#a371f7',
        automargin: true,
        range: flatRange(s),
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
        text: a.text.length > 40 ? a.text.slice(0, 37) + '…' : a.text,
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
    // eslint-disable-next-line react-hooks/exhaustive-deps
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

  // The first click of a double-click looks like any other. Its note dialog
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

  // Click-to-annotate. The server turns the time into the message's
  // nanosecond timestamp, which wouldn't survive as a JS number.
  const handleClick = useCallback(
    (event: any) => {
      if (!event?.points?.length || event.event?.detail > 1) return
      // Plotly reports the double-click first and its click after. It also
      // counts a drag and a quick click as one, whose click has detail 1.
      if (performance.now() - lastDoubleClick.current < DOUBLE_CLICK_MS) return
      const p = event.points[0]
      const xSec = Number(p.x)
      if (!isFinite(xSec)) return
      window.clearTimeout(clickTimer.current)
      clickTimer.current = window.setTimeout(() => {
        setPendingNote({ t_sec: xSec, label: p.data.name })
        setNoteText('')
      }, DOUBLE_CLICK_MS)
    },
    [],
  )

  // Throttle hover events via rAF for linked-cursor performance.
  // We don't currently draw an overlay ourselves (Plotly's unified
  // hovermode provides linked behavior for subplots with shared x-axis)
  // but keeping the ref prevents any future listener from firing at
  // raw mouse-move rate.
  const handleHover = useCallback((_event: any) => {
    if (hoverRef.current != null) return
    hoverRef.current = requestAnimationFrame(() => {
      hoverRef.current = null
    })
  }, [])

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

  async function saveAnnotation() {
    if (!pendingNote || !noteText.trim()) {
      setPendingNote(null)
      return
    }
    const created = await runWithToast(toast, () =>
      api.createAnnotation(bagId, {
        t_sec: pendingNote.t_sec,
        text: noteText.trim(),
        topic: topicName,
      }),
    )
    if (created) {
      const next = [...annotations, created].sort(
        (a, b) => a.timestamp_ns - b.timestamp_ns,
      )
      onAnnotationsChanged(next)
    }
    setPendingNote(null)
  }

  // (Annotation deletion lives in BookmarksPanel; TopicPlot only adds.)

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
        config={{
          displaylogo: false,
          responsive: true,
          // Leave 'select2d' visible — paired with the "Select range"
          // toolbar button it gives users two ways to enter select mode.
          // Plotly's own resets go back to the zoomed window it was given.
          modeBarButtonsToRemove: ['lasso2d', 'autoScale2d', 'resetScale2d'],
          doubleClick: false,
        }}
        onRelayout={handleRelayout}
        onClick={handleClick}
        onDoubleClick={handleDoubleClick}
        onHover={handleHover}
        onSelected={handleSelected}
      />

      {/* Annotation list lives in the right-rail BookmarksPanel now —
          duplicate would show the same data twice. */}

      {pendingNote && (
        <NoteDialog
          at={pendingNote}
          text={noteText}
          onText={setNoteText}
          onSave={saveAnnotation}
          onClose={() => setPendingNote(null)}
        />
      )}
    </div>
  )
}

function NoteDialog({ at, text, onText, onSave, onClose }: {
  at: { t_sec: number; label: string }
  text: string
  onText: (text: string) => void
  onSave: () => void
  onClose: () => void
}) {
  const dialog = useDialog(onClose)
  return (
    <div
      onClick={onClose}
      style={{
        position: 'fixed',
        inset: 0,
        background: 'rgba(0,0,0,0.7)',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        zIndex: 100,
      }}
    >
      <div
        {...dialog}
        aria-label="Add annotation"
        onClick={e => e.stopPropagation()}
        style={{
          background: '#161b22',
          border: '1px solid #30363d',
          borderRadius: 8,
          padding: 20,
          width: 360,
        }}
      >
        <h3 style={{ fontSize: 14, fontWeight: 600, marginBottom: 8 }}>Add annotation</h3>
        <div style={{ fontSize: 12, color: '#8b949e', marginBottom: 12 }}>
          t={at.t_sec.toFixed(3)}s on{' '}
          <span style={{ color: '#58a6ff' }}>{at.label}</span>
        </div>
        <textarea
          autoFocus
          aria-label="Note"
          value={text}
          onChange={e => onText(e.target.value)}
          placeholder="What happened here?"
          style={{
            width: '100%',
            background: '#0d1117',
            border: '1px solid #30363d',
            borderRadius: 6,
            padding: 8,
            color: '#e1e4e8',
            fontSize: 13,
            minHeight: 72,
            fontFamily: 'inherit',
          }}
        />
        <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end', marginTop: 12 }}>
          <button
            onClick={onClose}
            style={{
              background: '#21262d',
              border: '1px solid #30363d',
              borderRadius: 6,
              padding: '6px 14px',
              color: '#e1e4e8',
              cursor: 'pointer',
            }}
          >
            Cancel
          </button>
          <button
            onClick={onSave}
            style={{
              background: '#238636',
              border: 'none',
              borderRadius: 6,
              padding: '6px 14px',
              color: '#fff',
              cursor: 'pointer',
            }}
          >
            Save
          </button>
        </div>
      </div>
    </div>
  )
}
