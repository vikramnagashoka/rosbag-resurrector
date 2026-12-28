/// <reference types="vite/client" />
import { describe, expect, it } from 'vitest'
import {
  axisLabels, cellText, count, fmtDuration, fmtLength, fmtRate, fmtRecorded, fmtValue, fmtWindow, issueText, issueWindow, justAfter, scalarText, secText, shortNames, snapWindow,
} from './format'

describe('values', () => {
  it('keeps four digits of small ones and never prints NaN', () => {
    // Would catch: 0.00012 shown as 0.00.
    expect([0, 1234, 0.5, 0.00012, 0.00001, 15.606, 1.7e9 + 0.5, null, NaN].map(v => fmtValue(v, 40)))
      .toEqual(['0', '1,234', '0.5000', '0.0001200', '1.000e-5', '15.61', '1700000000.5', '—', '—'])
    expect(fmtValue(1.7e9 + 0.5, 1e9)).toBe('1.700e+9')
  })

  it('has the digits that tell a field’s values apart', () => {
    // Would catch: a drone's whole flight at latitude 47.40, lowest, mean
    // and highest alike.
    const track = [47.397712, 47.397742, 47.397772]
    expect(track.map(v => fmtValue(v, 0.00006))).toEqual(['47.3977120', '47.3977420', '47.3977720'])
    expect([101325.12, 101325.98].map(v => fmtValue(v, 0.86))).toEqual(['101325.120', '101325.980'])
    expect([1.00001e-5, 1.00002e-5].map(v => fmtValue(v, 1e-10))).toEqual(['1.0000100e-5', '1.0000200e-5'])
    expect(fmtValue(1700000000.123456, 1e-3)).toBe('1700000000.12346')
  })

  it('writes one number out, but not its rounding', () => {
    // Would catch: two parked robots both at 47.40, or 0.30000001192 for
    // a float32's 0.3.
    expect([47.397712, 47.397772].map(v => fmtValue(v))).toEqual(['47.39771', '47.39777'])
    expect([2.5, 0.3, 0.30000001192092896, 1 / 3, -9.80665, 12.5].map(v => fmtValue(v)))
      .toEqual(['2.500', '0.3000', '0.3000', '0.3333333', '-9.80665', '12.50'])
    expect(fmtValue(0.1 + 0.2, 5e-17)).toBe('0.3000')
  })

  it('has every digit of what a table says was recorded', () => {
    // Would catch: a clock in seconds, 1700000000.123456, written 1700000000;
    // one in microseconds written 1.700e+15; the last digits of a counter.
    expect([1700000000.123456, 1700000000123456, 4182345.678901, 0.1 + 0.2, 0, 'ok', null].map(v => cellText(v)))
      .toEqual(['1700000000.123456', '1700000000123456', '4182345.678901', '0.3', '0', 'ok', '—'])
    expect(cellText(9007199254740992, '9007199254740993')).toBe('9007199254740993')
    expect(fmtValue(1700000000123456)).toBe('1,700,000,000,123,456')
  })

  it('never writes a rate as none', () => {
    // Would catch: "5 · 0Hz" for a topic with a message every 80 seconds.
    expect([200, 99.96, 1, 0.94, 0.5, 0.1, 0.0125, 0].map(fmtRate))
      .toEqual(['200.0 Hz', '100.0 Hz', '1.0 Hz', '0.94 Hz', '0.5 Hz', '0.1 Hz', '0.013 Hz', '0.0 Hz'])
  })

  it('writes the one value of an aggregate', () => {
    // Would catch: 9007199254740993 as 9.007e+15.
    expect(scalarText({ label: 'max', scalar: 9007199254740992, exact: { max: ['9007199254740993'] } })).toBe('9007199254740993')
    expect([1234, 1 / 3, true, null].map(scalar => scalarText({ label: 'x', scalar, exact: {} })))
      .toEqual(['1,234', '0.3333333', 'true', 'no value'])
  })

  it('has no minus on a zero', () => {
    // Would catch: "-0" as the highest value of a topic that starts at zero and falls.
    expect([fmtValue(-0), fmtValue(-0, 5), fmtRecorded(-0)]).toEqual(['0', '0', '0'])
  })
})

describe('topic names', () => {
  it('loses its middle when it is long, so names of one robot stay apart', () => {
    // Would catch: 18 rows that all read "/garmi/left/franka_robot_state_br…".
    const at = '/franka_robot_state_broadcaster'
    expect(shortNames([
      `/garmi/left${at}/measured_joint_states`, `/garmi/right${at}/measured_joint_states`,
      `/garmi/left${at}/robot_state`, '/tf', '/one_long_name_without_another_slash_in_it',
    ], 36)).toEqual([
      '/garmi/left/…/measured_joint_states', '/garmi/right/…/measured_joint_states',
      '/garmi/left/…/robot_state', '/tf', '…ng_name_without_another_slash_in_it',
    ])
  })

  it('is as long as it takes to tell two topics apart', () => {
    const long = ['left', 'right'].map(side => `/garmi/${side}/franka_robot_state_broadcaster/measured_joint_states`)
    expect(shortNames(long, 20)).toEqual(['/garmi/left/…/measured_joint_states', '/garmi/right/…/measured_joint_states'])
    const cameras = ['left', 'right'].map(side => `/camera_${side}/camera_${side}/color/image_raw/compressed`)
    expect(shortNames(cameras, 30)).toEqual(['/camera_left/…/compressed', '/camera_right/…/compressed'])
  })
})

describe('counts', () => {
  it('has one topic, and any other number of topics', () => {
    // Would catch: "1 topics · 1 msgs" and "1 version(s)".
    expect([count(1, 'topic'), count(0, 'topic'), count(12345, 'msg')]).toEqual(['1 topic', '0 topics', '12,345 msgs'])
  })

  it('writes them one way everywhere', () => {
    // Would catch: "12.345" beside "12,345" on one page in a German browser.
    const files = import.meta.glob('../**/*.{ts,tsx}', { query: '?raw', import: 'default', eager: true }) as Record<string, string>
    const sources = Object.entries(files).filter(([name]) => !name.includes('.test.'))
    expect(sources.length).toBeGreaterThan(80)
    expect(sources.filter(([, text]) => /toLocaleString\(\)/.test(text)).map(([name]) => name)).toEqual([])
  })
})

describe('health findings', () => {
  it('gives a gap a window with the recording around it', () => {
    // Would catch: a link that zooms to the gap alone, an empty plot.
    const gap = { check: 'time_gaps', message: 'Gap of 137.4ms detected', start_sec: 19.89, end_sec: 20.03 }
    expect(issueText(gap)).toBe('Gap of 137.4ms detected, at 19.89s')
    expect(issueText({ ...gap, start_sec: 0.003 })).toBe('Gap of 137.4ms detected, at 0.0030s')
    expect(issueWindow(gap)).toEqual([19.39, 20.53])
    expect(issueWindow({ ...gap, start_sec: 0.2, end_sec: null })).toEqual([0, 0.7])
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

it('a small time keeps the digits that count, as sec_text in core/bag_text.py does', () => {
  expect([0, 4e-7, 0.0024, 0.05, 0.5, 1.234, -0.003].map(s => secText(s))).toEqual(
    ['0.00', '0.00000040', '0.0024', '0.050', '0.50', '1.23', '-0.0030'])
  expect(secText(1e-9, 3)).toBe('0.000000001')
})

it('never gives a short recording no length', () => {
  // Would catch: 0.0s for a 40 ms recording, on the Library card and in Compare.
  expect([0, 0.0004, 0.04, 0.5, 0.96, 4.23, 61.2].map(fmtLength)).toEqual(
    ['0.0s', '0.0004s', '0.04s', '0.5s', '1.0s', '4.2s', '61.2s'])
  expect(fmtDuration(0.04)).toBe('0.04s')
})
