// Topic data as lines, shared by the notebook's cells and the classic
// Explorer. Times are seconds from the bag's start everywhere; the server
// converts them (resurrector/dashboard/series.py), since a nanosecond
// timestamp doesn't fit a JavaScript number.

import type { CompareSeriesResponse, SeriesLine, TopicSeriesResponse, TransformPreviewResponse } from '../api'
import { count, fmtValue, justAfter, secText } from './format'

export interface Line extends SeriesLine {
  label: string
  recorded?: boolean   // a result that is one of the topic's columns, as it is
}

export function toLines(series: Record<string, SeriesLine>): Line[] {
  return Object.entries(series).map(([label, { t, v }]) => ({ label, t, v }))
}

// Columns that count time or messages rather than measure something:
// header stamps, PX4's timestamp and timestamp_sample, sequence numbers, where
// an image's bytes are. One of them on a shared y axis (1.7e9 seconds)
// flattens every signal into a line.
const CLOCK_NAME = /((^|[._])stamp([._](sec|secs|nsec|nsecs|nanosec|nanoseconds))?$|(^|[._])(seq|sequence)$|(^|\.)timestamp(_(sample|ns|us|ms|s|sec))?$|(^|\.)(stamp|time)_ns$|^_\w+_data_(offset|length)$|^data_length$)/i
const EPOCH_SEC = 1e9

export function isClockName(label: string): boolean {
  return CLOCK_NAME.test(label)
}

function risesFromEpoch(line: Line): boolean {
  let prev = EPOCH_SEC, first: number | null = null, n = 0
  for (const v of line.v) {
    if (v === null) continue
    if (v < prev) return false
    if (first === null) first = v
    prev = v
    n++
  }
  return n > 1 && first !== null && prev > first
}

export function isClock(line: Line): boolean {
  return isClockName(line.label) || risesFromEpoch(line)
}

// Signals in the topic's order, then the clock-like columns.
export function signalsFirst(lines: Line[]): Line[] {
  const clocks = new Set(lines.filter(isClock))
  return [...lines.filter(l => !clocks.has(l)), ...clocks]
}

// A chart opens on at most this many lines; the rest are one click away.
export const MAX_SHOWN = 12

// The lines a plot opens on: signals only, or everything there is when a
// topic has nothing but clocks.
export function defaultShown(lines: Line[]): string[] {
  const signals = lines.filter(l => !isClock(l))
  return (signals.length ? signals : lines).slice(0, MAX_SHOWN).map(l => l.label)
}

// The user's choice where they made one, and it still names columns here.
export function shownLines(lines: Line[], chosen: string[] | undefined): Set<string> {
  const known = new Set(lines.map(l => l.label))
  const kept = chosen?.filter(c => known.has(c))
  return new Set(kept && (kept.length || chosen!.length === 0) ? kept : defaultShown(lines))
}

// The column a picker starts on: the first signal whose values change, so a
// transform or overlay opens on something to see.
export function defaultColumn(lines: Line[]): string | undefined {
  const ranked = signalsFirst(lines)
  const varies = ranked.filter(l => !isClock(l)).find(l => {
    const first = l.v.find(v => v !== null)
    return l.v.some(v => v !== null && v !== first)
  })
  return (varies ?? ranked[0])?.label
}

// fmtValue's numbers on a Plotly axis: 0.0002 and 12,000, not 200μ and 12k.
export const VALUE_AXIS = { exponentformat: 'e', minexponent: 6, separatethousands: true } as const

function extent(lines: SeriesLine[]): [number, number] {
  let low = Infinity, high = -Infinity
  for (const { v } of lines) {
    for (const value of v) {
      if (value === null) continue
      low = Math.min(low, value); high = Math.max(high, value)
    }
  }
  return [low, high]
}

// How far apart the lines' lowest and highest values are.
export function spreadOf(...lines: SeriesLine[]): number {
  const [low, high] = extent(lines)
  return Math.max(0, high - low)
}

// Whether values of `size` that are `spread` apart differ by the arithmetic's
// rounding alone (1e-13 on a derivative of 0.3). Zoomed in on, that looks like
// a wild signal. Only for what was computed: a recorded latitude that moves
// 5 mm did move.
export function isRounding(spread: number, size: number): boolean {
  return spread < 1e-9 * size
}

// The Plotly range that draws a computed line flat when it's only rounding.
export function flatRange(line: SeriesLine & { recorded?: boolean }): [number, number] | undefined {
  if (line.recorded) return undefined
  const [low, high] = extent([line])
  const size = Math.max(Math.abs(low), Math.abs(high))
  return high >= low && isRounding(high - low, size) ? [low - size / 100, high + size / 100] : undefined
}

// A trace's values as its hover box writes them, with %{customdata}. The
// other lines are those it's compared with.
export function hoverValues(line: SeriesLine, ...others: SeriesLine[]): string[] {
  const spread = spreadOf(line, ...others)
  return line.v.map(v => fmtValue(v, spread))
}

// A value with a gap on both sides. A line can't show it; a dot can.
export function hasLonePoint({ v }: SeriesLine): boolean {
  return v.some((value, i) => value !== null && (v[i - 1] ?? null) === null && (v[i + 1] ?? null) === null)
}

// A line as every Plotly chart here draws it. A missing value is a null,
// which is a gap; a series with a value alone between two gets dots.
export function trace(line: SeriesLine) {
  return {
    type: 'scattergl' as const,
    mode: hasLonePoint(line) ? 'lines+markers' as const : 'lines' as const,
    marker: { size: 4 },
    x: line.t,
    y: line.v,
  }
}

// Index of the point nearest `sec`; times ascend.
export function nearestIndex(t: number[], sec: number): number {
  let lo = 0, hi = t.length - 1
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (t[mid] < sec) lo = mid + 1
    else hi = mid
  }
  return lo > 0 && sec - t[lo - 1] < t[lo] - sec ? lo - 1 : lo
}

// The message a line draws nearest `sec`, or null where it has none: before
// its first, after its last, in a gap, or further than `reach` from any.
export function pointAt({ t, v }: SeriesLine, sec: number, reach = Infinity): { t: number; v: number } | null {
  if (!t.length || sec < t[0] || sec > t[t.length - 1]) return null
  const i = nearestIndex(t, sec), value = v[i]
  return value === null || Math.abs(t[i] - sec) > reach ? null : { t: t[i], v: value }
}

// "Not plotted: ranges (360 numbers), names (6 texts)." for the fields that
// have no column, or null when every field does.
export function leftOutLine(leftOut: Record<string, string> | undefined, what = 'Not plotted'): string | null {
  const fields = Object.entries(leftOut ?? {})
  if (!fields.length) return null
  const named = fields.slice(0, 4).map(([name, holds]) => `${name} (${holds})`).join(', ')
  return `${what}: ${named}${fields.length > 4 ? ` and ${fields.length - 4} more` : ''}.`
}

// Where the lines break because the bag is damaged there, or null.
export function damagedLine(damaged: TopicSeriesResponse['damaged']): string | null {
  if (!damaged.length) return null
  const parts = damaged.slice(0, 3).map(d => `${secText(d.start_sec, 3)} s to ${secText(d.end_sec, 3)} s`).join(', ')
  return `The bag's data from ${parts}${damaged.length > 3 ? ` and in ${damaged.length - 3} more places` : ''} is damaged and not shown.`
}

// The longest stretch of the topic that reads: all of it, its last message
// included, unless part of the bag is damaged.
export function readablePart(
  { first_sec, last_sec, damaged }: TopicSeriesResponse, bagSec: number,
): { start: number; end: number } {
  const edges = [
    { end: Math.floor((first_sec ?? 0) * 1000) / 1000 },
    ...damaged.map(d => ({ start: d.start_sec, end: d.end_sec })),
    { start: justAfter(last_sec ?? bagSec) },
  ]
  return edges.slice(1)
    .map((edge, i) => ({ start: edges[i].end!, end: edge.start! }))
    .reduce((best, part) => (part.end - part.start > best.end - best.start ? part : best))
}

// "2,001 messages", or how many points stand for them.
export function drawnLine(total: number, downsampled: boolean, lines: Line[]): string {
  const messages = count(total, 'message')
  if (!downsampled) return messages
  const points = Math.max(0, ...lines.map(l => l.t.length))
  return `${messages}, drawn as ${count(points, 'point')} (lows and highs)`
}

// The same for an overlay, where each line has its own messages.
export function overlayLine({ totals, downsampled }: CompareSeriesResponse, lines: SeriesLine[]): string {
  const messages = totals.reduce((sum, n) => sum + n, 0)
  return drawnLine(messages, downsampled.some(Boolean), [{ label: '', t: lines.flatMap(l => l.t), v: [] }])
}

// A transform's or query's result as a line. Missing values stay gaps:
// Number(null) would draw them as zeros.
export function resultLine(resp: TransformPreviewResponse): Line {
  return {
    label: resp.label,
    recorded: resp.recorded,
    t: resp.t_sec ?? [],
    v: resp.data.map(row => {
      const value = row[resp.label]
      return typeof value === 'number' ? value : null
    }),
  }
}
