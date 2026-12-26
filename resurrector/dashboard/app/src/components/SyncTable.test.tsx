// Synced rows on screen: names, exact timestamps, notes.

import React from 'react'
import { afterEach, expect, it } from 'vitest'
import { cleanup, render, screen } from '@testing-library/react'
import SyncTable from './SyncTable'

afterEach(cleanup)

it('tells rows apart that are microseconds from each other', () => {
  // Would catch: 1.000s on every row of a 100 kHz topic.
  render(
    <SyncTable resp={{
      columns: ['x'], data: [{ x: 1 }, { x: 2 }, { x: 3 }], total: 3, downsampled: false, t_sec: [1, 1.00001, 1.00002],
    } as unknown as React.ComponentProps<typeof SyncTable>['resp']} />)
  expect(['1.00000s', '1.00001s', '1.00002s'].map(t => screen.getAllByText(t).length)).toEqual([1, 1, 1])
})

// Would catch: "Auto (most messages)" with no word on which topic that was.
it.each([
  ['/imu', 50, 'One row per message on /imu, matched within 50 ms.'],
  ['/imu', 'no limit', 'One row per message on /imu, with no limit on the time between matches.'],
])('names the anchor and the tolerance used: %s, %s', (anchor, tolerance_ms, says) => {
  render(
    <SyncTable resp={{ columns: ['x'], data: [{ x: 1 }], total: 1, t_sec: [1], anchor, tolerance_ms,
    } as unknown as React.ComponentProps<typeof SyncTable>['resp']} />)
  expect(screen.getByText(new RegExp(`^1 row, 1 column\\. ${says.replace(/[./]/g, '\\$&')} —`))).toBeTruthy()
})

it('keeps column names and nanoseconds, and marks what is missing', () => {
  // Would catch: 1700000000123456789 shown as ...456800, ramp__data shown as
  // ramp..data, columns past the 12th left out, and no word about held rows.
  const extra = Object.fromEntries(Array.from({ length: 14 }, (_, i) => [`arm__position.${i}`, 0.1 + 0.2]))
  render(
    <SyncTable resp={{
      columns: ['timestamp_ns', 'late_ramp__data', ...Object.keys(extra)],
      data: [{ timestamp_ns: 1700000000123456800, late_ramp__data: null, ...extra }],
      total: 900, downsampled: false, t_sec: [0.123456789],
      exact: { timestamp_ns: ['1700000000123456789'] },
      notes: ['/late_ramp starts at 8 s.'],
      left_out: { '/joint_states': { name: '6 strings' } },
    } as unknown as React.ComponentProps<typeof SyncTable>['resp']} />)
  expect(screen.getByText('1700000000123456789')).toBeTruthy()
  expect(screen.getByRole('columnheader', { name: 'late_ramp__data' })).toBeTruthy()
  expect(screen.getAllByText('0.3')).toHaveLength(14)
  expect(screen.getByText('—')).toBeTruthy()
  expect(screen.getByText('0.123s')).toBeTruthy()
  expect(screen.getByText(/First 1 of 900 rows, 16 columns/)).toBeTruthy()
  expect(screen.getByText('/late_ramp starts at 8 s.')).toBeTruthy()
  expect(screen.getByText('Not in the table, from /joint_states: name (6 strings).')).toBeTruthy()
})
