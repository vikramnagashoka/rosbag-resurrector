// DensityRibbon — per-topic message-density mini-heatmap above the chart.
//
// One row per topic. Each row shows the message count in N time bins
// across the bag's full duration. Visualizes drops (gaps), bursts, and
// uneven recordings at a glance — the "rqt_bag pattern that aged well"
// from the v0.4.0 plan.
//
// Renders as a Plotly heatmap with one trace, since we already pull
// plotly.js-cartesian-dist-min for the main chart.

import React, { useMemo, useState } from 'react'
import Plot from 'react-plotly.js'
import { api } from '../api'
import { count, fmtTimes, plotText, shortNames } from '../lib/format'
import { useBagFile } from '../lib/bagFile'
import { useLatest } from '../lib/useLatest'

interface Props {
  bagId: number
  // Highlight one topic visually (the topic the user is currently
  // plotting). Other topics dim slightly so the active one stands out.
  highlightTopic?: string | null
  // When set, the parent (Explorer) is showing a zoomed-in time window;
  // we draw vertical lines at these seconds-from-start to mark the
  // viewport on the ribbon.
  zoomRangeSec?: { start: number; end: number } | null
  // Click-to-jump callback. Receives a relative-seconds value derived
  // from where the user clicked on the ribbon.
  onJumpToTimestampSec?: (relativeSec: number) => void
  // A drag along the ribbon zooms the chart to that window. The ribbon
  // itself always shows the whole bag.
  onZoom?: (startSec: number, endSec: number) => void
  // The page says what's wrong with the bag, or is about to: not here too.
  quiet?: boolean
}

const RIBBON_BINS = 200
const ROW_PX = 18

export default function DensityRibbon({
  bagId,
  highlightTopic,
  zoomRangeSec,
  onJumpToTimestampSec,
  onZoom,
  quiet = false,
}: Props) {
  const [, setDrags] = useState(0)
  const { data, problem } = useLatest(() => api.getDensity(bagId, { bins: RIBBON_BINS }), [bagId, useBagFile()])

  const { topics, durationSec, z, hover } = useMemo(() => {
    if (!data)
      return {
        topics: [] as string[],
        durationSec: 0,
        z: [] as number[][],
        hover: [] as string[][],
      }
    // Sort topics so the highlighted one is on top, then alphabetical.
    const allTopics = Object.keys(data.density).sort((a, b) => {
      if (a === highlightTopic) return -1
      if (b === highlightTopic) return 1
      return a.localeCompare(b)
    })
    const sample = allTopics.length > 0 ? data.density[allTopics[0]] : null
    const dur = sample
      ? (sample.end_time_ns - sample.start_time_ns) / 1e9
      : 0
    // z is a 2D array — one row per topic, RIBBON_BINS columns.
    const z2d: number[][] = []
    const hoverTexts: string[][] = []
    // The middle of each bin, no two of them written the same.
    const middle = sample?.bins.map((_, i, all) => ((i + 0.5) / all.length) * dur) ?? []
    const at = fmtTimes(middle, 2)
    const lost = middle.map(sec => data.damaged.some(d => sec >= d.start_sec && sec < d.end_sec))
    for (const t of allTopics) {
      const info = data.density[t]
      const row = info.bins
      // Normalize to [0, 1] per row so each topic uses its full
      // dynamic range. Dim topics have a small max; busy topics fill.
      const max = Math.max(1, ...row)
      z2d.push(row.map(c => c / max))
      hoverTexts.push(
        row.map((c, i) => `${plotText(t)}<br>${at[i]}<br>${lost[i] && !c ? 'damaged, can’t be read' : count(c, 'msg')}`),
      )
    }
    return { topics: allTopics, durationSec: dur, z: z2d, hover: hoverTexts }
  }, [data, highlightTopic])

  const shapes = useMemo(() => {
    const damaged = (data?.damaged ?? []).map(d => ({
      type: 'rect' as const, xref: 'x' as const, yref: 'paper' as const,
      x0: d.start_sec, x1: d.end_sec, y0: 0, y1: 1,
      line: { width: 0 }, fillcolor: 'rgba(248, 81, 73, 0.35)',
    }))
    if (!zoomRangeSec || !data) return damaged
    return [
      ...damaged,
      {
        type: 'rect' as const,
        xref: 'x' as const,
        yref: 'paper' as const,
        x0: zoomRangeSec.start,
        x1: zoomRangeSec.end,
        y0: 0,
        y1: 1,
        line: { color: '#58a6ff', width: 1 },
        fillcolor: 'rgba(88, 166, 255, 0.15)',
      },
    ]
  }, [zoomRangeSec, data])

  if (problem && quiet) return null
  if (!data || topics.length === 0) {
    return (
      <div
        role={problem ? 'alert' : undefined}
        style={{
          background: '#161b22',
          border: '1px solid #30363d',
          borderRadius: 6,
          padding: 8,
          color: '#8b949e',
          fontSize: 11,
          marginBottom: 8,
        }}
      >
        {problem ? `No message density. ${problem}` : data ? 'No density data available.' : 'Loading density…'}
      </div>
    )
  }

  return (
    <div
      style={{
        background: '#161b22',
        border: '1px solid #30363d',
        borderRadius: 6,
        padding: 4,
        marginBottom: 8,
      }}
    >
      <div
        style={{ maxHeight: 156, overflowY: 'auto' }}
        tabIndex={0} role="region" aria-label="Messages over time, per topic"
      >
      <Plot
        data={[
          {
            type: 'heatmap',
            z,
            // Pseudo-x: bin centers in seconds.
            x: Array.from(
              { length: RIBBON_BINS },
              (_, i) => ((i + 0.5) / RIBBON_BINS) * durationSec,
            ),
            y: topics,
            colorscale: [
              [0, '#0d1117'],
              [0.001, '#1f2937'],
              [0.5, '#1f6feb'],
              [1, '#58a6ff'],
            ],
            showscale: false,
            hoverinfo: 'text',
            // The plotly types declare text as string | string[], but
            // the runtime accepts 2D for heatmap; cast through unknown
            // to keep TS happy without losing the per-cell hover text.
            text: hover as unknown as string[],
            xgap: 0,
            ygap: 1,
          },
        ]}
        layout={{
          autosize: true,
          // Every row keeps its height and the box scrolls: squeezed into a
          // fixed height, a few hundred rows were all gap.
          height: 26 + topics.length * ROW_PX,
          margin: { l: 140, r: 14, t: 22, b: 4 },
          paper_bgcolor: '#161b22',
          plot_bgcolor: '#0d1117',
          font: { color: '#8b949e', size: 10 },
          xaxis: {
            // On top, where it stays in view with the plotted topic's row.
            side: 'top',
            ticksuffix: 's',
            color: '#8b949e',
            gridcolor: '#30363d',
            zeroline: false,
            range: [0, durationSec],
          },
          dragmode: 'zoom',
          yaxis: {
            autorange: 'reversed',   // the first topic is the top row
            // Every row labelled, and the bars get most of the width.
            tickvals: topics,
            ticktext: shortNames(topics, 30).map(plotText),
            color: '#8b949e',
            tickfont: { size: 10 },
            automargin: true,
            fixedrange: true,        // a drag picks a time, never topics
          },
          shapes,
        }}
        style={{ width: '100%' }}
        useResizeHandler
        config={{
          displaylogo: false,
          responsive: true,
          displayModeBar: false,
          doubleClick: false,
        }}
        onRelayout={(event: any) => {
          const [from, to] = [Number(event['xaxis.range[0]']), Number(event['xaxis.range[1]'])]
          if (!isFinite(from) || !isFinite(to)) return
          setDrags(n => n + 1)   // a fresh layout: the whole bag again
          onZoom?.(Math.min(from, to), Math.max(from, to))
        }}
        onClick={(event: any) => {
          if (!event?.points?.length || !onJumpToTimestampSec) return
          const x = Number(event.points[0].x)
          if (isFinite(x)) onJumpToTimestampSec(x)
        }}
      />
      </div>
    </div>
  )
}
