import { describe, expect, it } from 'vitest'
import { axisLabels, fmtValue, fmtWindow, justAfter, snapWindow, fmtDuration } from './format'

describe('values', () => {
  it('keeps four digits of small ones and never prints NaN', () => {
    // Would catch: 0.00012 shown as 0.00.
    expect([0, 1234, 0.5, 0.00012, 0.00001, 15.606, null, NaN].map(fmtValue))
      .toEqual(['0', '1,234', '0.5000', '0.0001200', '1.000e-5', '15.61', '—', '—'])
  })
})

describe('times', () => {
  it('labels an axis with the times it has', () => {
    // Would catch: rounding 1.25 s to 1.3 s, and an axis from 0 for a topic
    // that starts at 8 s.
    expect(axisLabels(8, 20)).toEqual(['8.0s', '11.0s', '14.0s', '17.0s', '20.0s'])
    expect(axisLabels(0, 5)).toEqual(['0.00s', '1.25s', '2.50s', '3.75s', '5.00s'])
  })

  it('snaps a dragged window to the numbers it prints', () => {
    // Would catch: the readout saying 14.00 while the request asks for
    // 13.9971.
    const w = snapWindow([13.99712, 15.20044])
    expect(w).toEqual([14, 15.2])
    expect(fmtWindow(w)).toBe('14.00s – 15.20s')
    expect(fmtWindow(snapWindow([1.23456, 1.29]))).toBe('1.2346s – 1.2900s')
  })

  it('ends a window just after the last message, so it is in it', () => {
    // Would catch: "Trim" on a whole topic losing its last message.
    expect([20, 4.995, 0.0005].map(justAfter)).toEqual([20.001, 4.996, 0.001])
  })

  it('never writes 60 seconds or 60 minutes', () => {
    // Would catch: 119.7 s shown as "1m 60s".
    expect([4.21, 59.97, 119.7, 3599.7, 11050].map(fmtDuration)).toEqual(['4.2s', '1m 00s', '2m 00s', '1h 00m', '3h 04m'])
  })
})
