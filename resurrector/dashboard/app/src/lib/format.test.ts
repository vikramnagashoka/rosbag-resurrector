import { describe, expect, it } from 'vitest'
import {
  axisLabels, count, fmtDuration, fmtValue, fmtWindow, issueText, issueWindow, justAfter, shortNames, snapWindow,
} from './format'

describe('values', () => {
  it('keeps four digits of small ones and never prints NaN', () => {
    // Would catch: 0.00012 shown as 0.00.
    expect([0, 1234, 0.5, 0.00012, 0.00001, 15.606, null, NaN].map(fmtValue))
      .toEqual(['0', '1,234', '0.5000', '0.0001200', '1.000e-5', '15.61', '—', '—'])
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
})

describe('health findings', () => {
  it('gives a gap a window with the recording around it', () => {
    // Would catch: a link that zooms to the gap alone, an empty plot.
    const gap = { check: 'time_gaps', message: 'Gap of 137.4ms detected', start_sec: 19.89, end_sec: 20.03 }
    expect(issueText(gap)).toBe('Gap of 137.4ms detected, at 19.89s')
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
