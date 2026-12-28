// Numbers and times as the dashboard writes them.

import type { TransformPreviewResponse } from '../api'

// "topic", or "topics" for any number but one.
export function noun(n: number, what: string): string {
  return n === 1 ? what : `${what}s`
}

// What every cell says of a topic with no message to show.
export const noMessages = (topic: string, where = 'this bag') => `${topic} has no messages in ${where}.`

// "12,345", whatever the browser's language: one page writes numbers one way.
export const whole = (n: number) => n.toLocaleString('en-US')

// "1 message", "12,345 messages".
export function count(n: number, what: string): string {
  return `${whole(n)} ${noun(n, what)}`
}

// A topic name in at most `max` characters: its middle goes first, since
// topics of one robot share a long start and differ at either end.
export function shortName(name: string, max: number): string {
  if (name.length <= max) return name
  const parts = name.replace(/^\//, '').split('/')
  let head = '/', tail = `/${parts.pop()}`
  if (tail.length + 1 > max) return `…${name.slice(1 - max)}`
  const fits = (part: string) => head.length + part.length + 1 + tail.length + 1 <= max
  while (parts.length && fits(parts[0])) {
    head += `${parts.shift()}/`
    if (parts.length && fits(parts[parts.length - 1])) tail = `/${parts.pop()}${tail}`
  }
  return `${head}…${tail}`
}

// The names of one list, those that would read the same a bit longer.
export function shortNames(names: string[], max: number): string[] {
  const out = [...names]
  let left = names.map((_, i) => i)
  for (let size = max; left.length; size += 8) {
    const short = left.map(i => shortName(names[i], size))
    left.forEach((i, j) => { out[i] = short[j] })
    left = left.filter((i, j) => short[j] !== names[i] && short.indexOf(short[j]) !== short.lastIndexOf(short[j]))
  }
  return out
}

// Four significant digits at least, so 0.00012 isn't "0.00", and as many more
// as tell the value from its neighbours: `spread` is how far apart those are,
// highest minus lowest. Without a spread (one number, or a field that never
// changes) up to seven, which is what a float32 holds.
export function fmtValue(v: number | null | undefined, spread = 0): string {
  if (v === null || v === undefined || !Number.isFinite(v)) return '—'
  if (v === 0) return '0'   // and never "-0"
  const abs = Math.abs(v)
  if (Number.isSafeInteger(v)) return v.toLocaleString('en-US')
  const power = Math.floor(Math.log10(abs))
  // Digits after the point. A spread that is the arithmetic's own noise
  // (0.1 and 0.1 + 1e-17) is none, and a double has 16 digits in all.
  const apart = spread > abs * 1e-13 ? Math.ceil(2 - Math.log10(spread)) : decimals(v)
  const digits = Math.min(15 - power, Math.max(3 - power, apart))
  if (abs >= 1e15 || abs < 1e-4 || (abs >= 1e7 && digits + power === 3)) return v.toExponential(digits + power)
  return v.toFixed(Math.max(abs >= 1e7 ? 0 : 2, digits))
}

function decimals(v: number): number {
  const [mantissa, power] = Number(v.toPrecision(7)).toExponential().split('e')
  return Math.max(0, mantissa.replace('-', '').length - 2) - Number(power)
}

// A measurement in a table of what was recorded. Ten significant digits, so
// 0.1 + 0.2 reads 0.3, and six decimals at least: a clock in seconds has ten
// before the point.
export const fmtRecorded = (v: number) =>
  String(Number(v.toPrecision(Math.min(17, Math.max(10, Math.floor(Math.log10(Math.abs(v) || 1)) + 7)))))

// An aggregate's one value.
export function scalarText({ label, scalar, exact }: Pick<TransformPreviewResponse, 'label' | 'scalar' | 'exact'>): string {
  return exact?.[label]?.[0] ?? (typeof scalar === 'number' ? fmtValue(scalar) : String(scalar ?? 'no value'))
}

// One cell of a table of recorded values. `exact` is the server's text for an
// integer that a JS number would round.
export function cellText(value: unknown, exact?: string | null): string {
  if (exact != null) return exact
  if (value === null || value === undefined) return '—'
  return typeof value === 'number' ? fmtRecorded(value) : String(value)
}

// A topic's rate, as the findings write it: under 1 Hz with two digits that
// count, so a camera with a frame every 80 s isn't at 0 Hz.
export const fmtRate = (hz: number) => `${tenths(hz)} Hz`

// How long something lasts, in seconds: 4.2s, and a recording of 40 ms is
// 0.04s, not 0.0s.
export const fmtLength = (sec: number) => `${tenths(sec)}s`

const tenths = (v: number) => v >= 0.95 || !v ? v.toFixed(1) : String(Number(v.toPrecision(2)))

// Decimals that tell two times apart in a window this long.
export function timeDigits(spanSec: number): number {
  if (spanSec >= 1) return 2
  if (spanSec >= 0.1) return 3
  if (spanSec >= 0.01) return 4
  return 6
}

// The same for a value under the mouse in a plot this wide, where two
// messages are closer than two labels: never less than a millisecond.
export const hoverDigits = (spanSec: number) => Math.max(3, timeDigits(spanSec))

// Seconds with this many decimals, and a small number with as many as show two
// of its digits: 3 ms isn't 0.00. (sec_text in the backend's core/bag_text.py.)
export const secText = (sec: number, digits = 2) => sec.toFixed(secDigits(sec, digits))
export function secDigits(sec: number, digits = 2): number {
  const size = Math.abs(sec)
  return size > 0 && size < 1 ? Math.min(Math.max(digits, 1 - Math.floor(Math.log10(size))), 9) : digits
}

// A time. In a window or a plot this long, with the decimals that tell its times apart.
export function fmtSec(sec: number, spanSec?: number): string {
  return `${spanSec === undefined ? secText(sec) : sec.toFixed(timeDigits(spanSec))}s`
}

// The times of a table's rows: with as many decimals as tell each from the next.
export function fmtTimes(secs: number[], least = 3): string[] {
  let digits = least
  while (digits < 9 && secs.some((s, i) => i > 0 && s !== secs[i - 1] && s.toFixed(digits) === secs[i - 1].toFixed(digits))) digits++
  return secs.map(s => `${s.toFixed(digits)}s`)
}

// A name for a Plotly label, which reads <b> and &amp; as HTML.
export const plotText = (name: string) => name.replace(/&/g, '&amp;').replace(/</g, '&lt;')

interface Finding { check: string; message: string; start_sec?: number | null; end_sec?: number | null }

// When a health finding happened, or null where its message says so: how late
// a topic starts, how early it ends.
export function issueSec(issue: Finding): number | null {
  const says = issue.check === 'topic_completeness' || issue.message.includes(', from ')
  return says ? null : issue.start_sec ?? null
}

export function issueText(issue: Finding): string {
  const sec = issueSec(issue)
  return sec === null ? issue.message : `${issue.message}, at ${fmtSec(sec)}`
}

// The finding's time with some of what's around it, to plot.
export function issueWindow(issue: Finding): [number, number] {
  const start = issue.start_sec ?? 0, end = Math.max(start, issue.end_sec ?? start)
  const around = Math.max(0.5, end - start)
  return snapWindow([Math.max(0, start - around), end + around])
}

// "14.00s – 15.20s"
export function fmtWindow([start, end]: [number, number]): string {
  return `${fmtSec(start, end - start)} – ${fmtSec(end, end - start)}`
}

// Five labels across an axis, with as few decimals as say the truth: 1.25,
// never 1.3.
export function axisLabels(start: number, end: number): string[] {
  const at = [0, 0.25, 0.5, 0.75, 1].map(f => start + f * (end - start))
  const span = end - start || 1
  const digits = [1, 2, 3].find(d => at.every(s => Math.abs(Number(s.toFixed(d)) - s) < span / 1000))
  return at.map(s => `${s.toFixed(digits ?? timeDigits(span))}s`)
}

// Microseconds are plenty, and 14.000000000000002 helps nobody.
export function roundSec(sec: number): number {
  return Math.round(sec * 1e6) / 1e6
}

// A dragged window at the precision it's written with, so the readout, the
// command, Explain and the report all name the same two times.
export function snapWindow([start, end]: [number, number]): [number, number] {
  const digits = timeDigits(end - start)
  return [Number(start.toFixed(digits)), Number(end.toFixed(digits))]
}

// The first whole millisecond after a message, to end a window that holds
// it: windows leave their end time out.
export function justAfter(sec: number): number {
  return (Math.floor(sec * 1000 + 1e-6) + 1) / 1000
}

// When something was made, from the server's time without a zone, which is
// this computer's: 2026-12-23 14:05.
export function fmtWhen(stamp: string): string {
  const at = /^(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d)/.exec(stamp)
  return at ? `${at[1]} ${at[2]}` : stamp
}

// A recording's length: 4.2s, 2m 05s, 3h 04m. Rounded before it's split, so
// 119.7 seconds is 2m 00s and not 1m 60s.
export function fmtDuration(sec: number): string {
  if (sec < 59.95) return fmtLength(sec)
  const whole = Math.round(sec)
  const two = (n: number) => String(n).padStart(2, '0')
  if (whole < 3600) return `${Math.floor(whole / 60)}m ${two(whole % 60)}s`
  const minutes = Math.round(sec / 60)
  return `${Math.floor(minutes / 60)}h ${two(minutes % 60)}m`
}

// Whether every word typed in a filter is somewhere in the text.
export function matchesWords(filter: string, text: string): boolean {
  return filter.toLowerCase().split(/\s+/).every(word => text.toLowerCase().includes(word))
}
