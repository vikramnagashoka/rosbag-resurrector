// Topic data as lines: what a plot opens on, where its gaps are, what it
// says it left out.

import { describe, expect, it } from 'vitest'
import type { TopicSeriesResponse } from '../api'
import {
  damagedLine, defaultColumn, defaultShown, drawnLine, flatRange, hasLonePoint, leftOutLine, nearestIndex, overlayLine,
  readablePart, resultLine, shownLines, signalsFirst, toLines, trace,
} from './plotSeries'

const at = (v: (number | null)[]) => ({ t: v.map((_, i) => i), v })

// A stamped message, columns in the order the server sends them.
const IMU = toLines({
  'header.stamp_sec': at([1.7e9, 1.7e9 + 1, 1.7e9 + 2]),
  'header.stamp_nsec': at([0, 5, 9]),
  seq: at([1, 2, 3]),
  'orientation.w': at([1, 1, 1]),
  'angular_velocity.x': at([0.1, null, 0.3]),
})

describe('which lines show', () => {
  it('starts with the signals; clocks are there, last and off', () => {
    // Would catch: header.stamp_sec sharing the y axis, which flattens every
    // signal into a line at the bottom.
    expect(defaultShown(IMU)).toEqual(['orientation.w', 'angular_velocity.x'])
    expect(signalsFirst(IMU).map(l => l.label)).toEqual(
      ['orientation.w', 'angular_velocity.x', 'header.stamp_sec', 'header.stamp_nsec', 'seq'])
  })

  it('knows a clock by its values too, not a slow signal', () => {
    // Would catch: a custom message's receive time (`t`, epoch seconds)
    // drawn by default, or a rising position mistaken for a clock.
    const lines = toLines({ t: at([1.7e9, 1.7e9 + 1]), x: at([1, 2]) })
    expect(defaultShown(lines)).toEqual(['x'])
  })

  it('knows PX4’s clocks', () => {
    // Would catch: a drone's attitude opening on two lines of 1.2e8 with the
    // quaternion flat at the bottom.
    const lines = toLines({ timestamp: at([1.2e8, 1.21e8]), timestamp_sample: at([1.19e8, 1.2e8]), 'q.0': at([1, 0.9]) })
    expect([defaultShown(lines), defaultColumn(lines)]).toEqual([['q.0'], 'q.0'])
  })

  it('shows clock quality signals alongside other measurements', () => {
    const lines = toLines({ timestamp_us: at([10, 20]), timestamp_error: at([4, 5]), timestamp_valid: at([0, 1]) })
    expect(defaultShown(lines)).toEqual(['timestamp_error', 'timestamp_valid'])
  })

  it('knows the bytes of an image from a measured offset', () => {
    // Would catch: steering_offset and latency_ns left out of the plot, and
    // last in every picker.
    const lines = toLines(Object.fromEntries([
      'steering_offset', 'latency_ns', 'height', 'exposure_time_ns', 'data_length', '_pixel_data_offset', '_pointcloud_data_length',
    ].map(name => [name, at([1, 2])])))
    expect(defaultShown(lines)).toEqual(['steering_offset', 'latency_ns', 'height', 'exposure_time_ns'])
  })

  it('shows the clock of a topic that has nothing else', () => {
    // Would catch: an empty chart for a topic of header stamps.
    expect(defaultShown(toLines({ 'header.stamp_sec': at([1.7e9, 1.7e9 + 1]) }))).toEqual(['header.stamp_sec'])
  })

  it('keeps the user’s pick, even an empty one, and drops names of another topic', () => {
    // Would catch: hiding every line bringing the default back, or a saved
    // pick from another topic leaving the chart blank.
    expect([...shownLines(IMU, ['seq'])]).toEqual(['seq'])
    expect([...shownLines(IMU, [])]).toEqual([])
    expect([...shownLines(IMU, ['gone'])]).toEqual(['orientation.w', 'angular_velocity.x'])
  })

  it('picks a column whose values change', () => {
    // Would catch: a transform opening on header.stamp_sec or on a constant.
    expect(defaultColumn(IMU)).toBe('angular_velocity.x')
  })
})

describe('gaps', () => {
  it('reads a missing result as a gap, not a zero', () => {
    // Would catch: Number(null) === 0 drawing NaN results along zero.
    const line = resultLine({
      label: 'y', total: 3, downsampled: false, columns: ['timestamp_ns', 'y'],
      data: [{ y: 1 }, { y: null }, { y: 3 }], t_sec: [0, 1, 2],
    } as unknown as Parameters<typeof resultLine>[0])
    expect(line.v).toEqual([1, null, 3])
    expect(line.t).toEqual([0, 1, 2])
  })

  it('finds a value alone between gaps', () => {
    expect(hasLonePoint(at([null, 1, null, 2, 3]))).toBe(true)
    expect(hasLonePoint(at([1, 2, null, 3, 4]))).toBe(false)
    expect(hasLonePoint(at([5]))).toBe(true)
  })
})

it('finds the message nearest a time', () => {
  // Would catch: the readout showing the message after the cursor.
  const t = [8, 8.1, 8.2, 20]
  expect([0, 8.04, 8.06, 14, 14.2, 99].map(s => nearestIndex(t, s))).toEqual([0, 0, 1, 2, 3, 3])
})

it('gives the classic charts a range that hides rounding', () => {
  const line = (v: (number | null)[]) => ({ t: v.map((_, i) => i), v })
  expect(flatRange(line([0.3, null, 0.3 + 1e-13]))![0]).toBeCloseTo(0.297)
  expect(flatRange(line([-2, -2]))).toEqual([-2.02, -1.98])
  expect(flatRange({ ...line([0.3, 0.3 + 1e-13]), recorded: true })).toBeUndefined()   // it did move
  expect([line([1, 1.001]), line([0, 0]), line([null]), line([])].map(flatRange)).toEqual(Array(4).fill(undefined))
})

it('names the fields it doesn’t plot', () => {
  // Would catch: a laser scan's page saying nothing about its ranges.
  expect(leftOutLine({ ranges: '360 numbers' })).toBe('Not plotted: ranges (360 numbers).')
  expect(leftOutLine({ a: '1 text', b: '1 text', c: '1 text', d: '1 text', e: '1 text', f: '1 text' }))
    .toBe('Not plotted: a (1 text), b (1 text), c (1 text), d (1 text) and 2 more.')
  expect(leftOutLine({})).toBeNull()
})

describe('a damaged bag', () => {
  const plot = (...damaged: [number, number][]) => ({
    first_sec: 0.0004, last_sec: 20, damaged: damaged.map(([start_sec, end_sec]) => ({ start_sec, end_sec })),
  } as TopicSeriesResponse)

  it('names the parts that are not drawn', () => {
    expect(damagedLine([])).toBeNull()
    expect(damagedLine(plot([14, 20.001]).damaged)).toBe('The bag\'s data from 14.000 s to 20.001 s is damaged and not shown.')
    expect(damagedLine(plot([1, 2], [3, 4], [5, 6], [7, 8], [9, 10]).damaged)).toContain('5.000 s to 6.000 s and in 2 more places is')
  })

  it('is cut to its longest readable part, last message included', () => {
    // Would catch: Trim manually starting on a window that can't be exported.
    const whole = readablePart(plot(), 20)
    expect(whole.start).toBe(0)
    expect(whole.end).toBeGreaterThan(20)
    expect(readablePart(plot([14, 20.001]), 20)).toEqual({ start: 0, end: 14 })
    expect(readablePart(plot([1, 2], [18, 19]), 20)).toEqual({ start: 2, end: 18 })
  })
})

it('says how many messages the points stand for', () => {
  // Would catch: "1,000 messages · downsampled to 2000".
  expect(drawnLine(1000, false, IMU)).toBe('1,000 messages')
  expect(drawnLine(10001, true, IMU)).toBe('10,001 messages, drawn as 3 points (lows and highs)')
})

it('draws a value that stands alone as a dot', () => {
  // Would catch: a transform or overlay of a topic with a value now and then
  // that shows an empty chart.
  expect(trace(at([1, null, 2, 3]))).toMatchObject({ mode: 'lines+markers', x: [0, 1, 2, 3], y: [1, null, 2, 3] })
  expect(trace(at([1, 2, null, 3, 4])).mode).toBe('lines')
})

it('says of an overlay how many messages its lines stand for', () => {
  const answer = { totals: [300_000, 100], downsampled: [true, false] } as any
  expect(overlayLine(answer, [at([1, 2]), at([3, 4, 5])])).toBe(drawnLine(300_100, true, [{ label: '', ...at([0, 1, 0, 1, 2]) }]))
  expect(overlayLine(answer, [at([1, 2])])).toContain('300,100')
  expect(overlayLine({ ...answer, downsampled: [false, false] }, [at([1, 2])])).toBe('300,100 messages')
})
