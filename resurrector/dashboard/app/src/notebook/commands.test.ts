// The command bar runs what the cell headers and its placeholder show.

import { describe, expect, it } from 'vitest'
import { buildCatalog, matchCommands, parseCommand, splitArgs } from './commands'
import { Cell, Notebook, cellCommand } from './types'

const topic = (name: string, messageType: string) => ({ name, messageType, messageCount: 10 })
const NB: Notebook = {
  id: 'nb-1', title: 'run', bag: 'run.mcap', bagId: 1, health: { tier: 'good', label: '90', title: '' }, durationLabel: '20.0s',
  durationSec: 20, startNs: 0, topicCount: 4, messageCount: 40, cells: [], undecodableTopics: ['/gizmo'],
  bagTopics: [
    topic('/imu', 'sensor_msgs/msg/Imu'), topic('/odom', 'nav_msgs/msg/Odometry'),
    topic('/cam', 'sensor_msgs/msg/Image'), topic('/points', 'sensor_msgs/msg/PointCloud2'),
    topic('/gizmo', 'acme_msgs/msg/Gizmo'),
  ],
}

function cellOf(text: string): Omit<Cell, 'id'> {
  const parsed = parseCommand(text, NB)
  if (!parsed || !('cell' in parsed)) throw new Error(`${text} → ${JSON.stringify(parsed)}`)
  const { id: _id, ...cell } = JSON.parse(JSON.stringify(parsed.cell))
  return cell
}
const problemOf = (text: string) => {
  const parsed = parseCommand(text, NB)
  return parsed && 'problem' in parsed ? parsed.problem : parsed
}

describe('parseCommand', () => {
  it.each([
    ['bf["/imu"].plot()', { type: 'plot', topic: '/imu' }],
    ["bf['/imu'].stats()", { type: 'stats', topic: '/imu' }],
    ['.sync(["/imu", "/odom"])', { type: 'sync', topics: ['/imu', '/odom'] }],
    ['bf.sync(["/imu", "/odom"], "sample_and_hold", 20, "/odom")',
      { type: 'sync', topics: ['/imu', '/odom'], method: 'sample_and_hold', toleranceMs: 20, anchor: '/odom' }],
    ['.health()', { type: 'health' }],
    ['search("a red cup")', { type: 'search', query: 'a red cup' }],
    ['compare(bf["/imu"], bags)', { type: 'compare', topic: '/imu' }],
    ['bf["/imu"].query(pl.col("x").mean())', { type: 'query', topic: '/imu', expression: 'pl.col("x").mean()' }],
  ])('runs the placeholder form %s', (text, cell) => {
    // Would catch: an example from the placeholder answered with "Internal
    // server error".
    expect(cellOf(text)).toEqual(cell)
  })

  it.each<Omit<Cell, 'id'>>([
    { type: 'health' },
    { type: 'plot', topic: '/imu' },
    { type: 'plot', topic: '/imu', window: [14, 15.2] },
    { type: 'stats', topic: '/odom' },
    { type: 'sync', topics: ['/imu', '/odom'], method: 'interpolate', toleranceMs: 20, anchor: '/odom' },
    { type: 'image', topic: '/cam', frame: 7 },
    { type: 'scene', topic: '/points' },
    { type: 'search', query: 'gripper' },
    { type: 'transform', topic: '/imu', op: 'moving_average', column: 'x', params: { window: 9 } },
    { type: 'transform', topic: '/imu', op: 'abs', column: 'x' },
    { type: 'transform', topic: '/imu', expression: 'pl.col("a,b") * 2' },
    { type: 'query', topic: '/imu', expression: 'pl.col("x")' },
  ])('reads back the header of $type $op', cell => {
    // Would catch: a header nobody can paste into the bar.
    expect(cellOf(cellCommand({ id: 'c', ...cell } as Cell))).toEqual(cell)
  })

  it('says in a sentence why a command can’t run', () => {
    // Would catch: a typo ending up as a Polars error in a new cell.
    expect(problemOf('bf["/imuu"].plot()')).toMatch(/^This bag has no topic \/imuu\./)
    expect(problemOf('bf["/gizmo"].plot()')).toMatch(/has no decoder/)
    expect(problemOf('bf["/cam"].plot()')).toMatch(/is a camera topic\. .*frame\(0\)/)
    expect(problemOf('bf["/imu"].frame(0)')).toMatch(/isn't a camera topic/)
    expect(problemOf('bf["/imu"].filter()')).toMatch(/There is no \.filter\(\) here/)
    expect(problemOf('bf["/imu"].select(5, 2)')).toMatch(/a later end/)
    expect(problemOf('bf.sync(["/imu"])')).toMatch(/two or more topics/)
    expect(problemOf('bf.sync(["/imu", "/odom"], "nearest", method="interpolate")')).toMatch(/only once/)
    expect(problemOf('bf.sync(["/imu", "/odom"], anchro="/imu")')).toMatch(/supports/)
    expect(problemOf('bf.sync(["/imu", "/odom"], anchor="/points")')).toMatch(/anchor from the selected topics/)
    expect(problemOf('bf.sync(["/imu", "/odom"], anchor=12)')).toMatch(/anchor from the selected topics/)
    expect(problemOf('bf.sync(["/imu", "/odom"], method="fast")')).toMatch(/"nearest", "interpolate"/)
  })

  it('leaves words, unfinished commands and free expressions alone', () => {
    for (const text of ['imu plot', 'bf["/im', 'bf["/imu"].pl', 'bf["/imu"].query(pl.col("x")', 'pl.col("x").abs()']) {
      expect(parseCommand(text, NB)).toBeNull()
    }
  })
})

it('splits arguments outside quotes and brackets', () => {
  expect(splitArgs('"a,b", [1, 2], f(x, y), k=3')).toEqual(['"a,b"', '[1, 2]', 'f(x, y)', 'k=3'])
  expect(splitArgs('"open')).toBeNull()
})

describe('matchCommands', () => {
  const rows = (text: string) => matchCommands(text, buildCatalog(NB), NB)

  it('lists everything for an empty line, to browse with the arrow keys', () => {
    expect(rows('').length).toBe(buildCatalog(NB).length)
  })

  it('offers a typed command alone, and a wrong one can’t be run', () => {
    expect(rows('bf["/imu"].plot()').map(r => r.id)).toEqual(['__typed'])
    const [row, ...rest] = rows('bf["/nope"].plot()')
    expect(rest).toEqual([])
    expect(row.makeCell).toBeUndefined()
  })

  it('keeps the free-expression row last', () => {
    expect(rows('imu plot').map(r => r.id)).toEqual(['plot:/imu', '__query'])
    expect(rows('pl.col("x").abs()').map(r => r.id)).toEqual(['__query'])
  })
})
