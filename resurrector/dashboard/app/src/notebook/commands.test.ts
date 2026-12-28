// The command bar runs what the cell headers and its placeholder show.

import { describe, expect, it } from 'vitest'
import { buildCatalog, matchCommands, parseCommand, splitArgs } from './commands'
import { Cell, Notebook, cellCommand } from './types'

const topic = (name: string, messageType: string) => ({ name, messageType, messageCount: 10 })
const NB: Notebook = {
  id: 'nb-1', title: 'run', bag: 'run.mcap', bagId: 1, health: { tier: 'good', label: '90', title: '' }, durationLabel: '20.0s',
  durationSec: 20, topicCount: 4, messageCount: 40, cells: [], undecodableTopics: ['/gizmo'],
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
    ['bf.sync(["/imu", "/cam"], anchor="/cam")', { type: 'sync', topics: ['/imu', '/cam'], anchor: '/cam' }],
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
    { type: 'sync', topics: ['/imu', '/odom'], toleranceMs: 'no limit' },
    { type: 'image', topic: '/cam', frame: 7 },
    { type: 'scene', topic: '/points' },
    { type: 'search', query: 'gripper' },
    { type: 'search', query: 'a "red, or blue" box', minSimilarity: 0.25 },
    { type: 'transform', topic: '/imu', op: 'moving_average', column: 'x', params: { window: 9 } },
    { type: 'transform', topic: '/imu', op: 'abs', column: 'x' },
    { type: 'transform', topic: '/imu', expression: 'pl.col("a,b") * 2' },
    { type: 'query', topic: '/imu', expression: 'pl.col("x")' },
    { type: 'query', topic: '/imu', expression: 'pl.col("x").clip(0, 1) == pl.lit("a, b=c")' },
    { type: 'compare', topic: '/imu' },
  ])('reads back the header of $type $op', cell => {
    // Would catch: a header nobody can paste into the bar.
    expect(cellOf(cellCommand({ id: 'c', ...cell } as Cell))).toEqual(cell)
  })

  it.each(['"no limit"', 'float("inf")', "float('inf')", 'math.inf', '"inf"'])('takes %s as no limit, as Python does', none => {
    expect(cellOf(`bf.sync(["/imu", "/odom"], tolerance_ms=${none})`)).toMatchObject({ toleranceMs: 'no limit' })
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
    expect(problemOf('bf.sync(["/imu", "/gizmo"])')).toMatch(/has no decoder/)
    expect(problemOf('bf.sync(["/imu", "/odom"], "nearest", method="interpolate")')).toMatch(/only once/)
    expect(problemOf('bf.sync(["/imu", "/odom"], anchro="/imu")')).toMatch(/supports/)
    expect(problemOf('bf.sync(["/imu", "/odom"], anchor="/points")')).toBe("The anchor /points isn't one of the synced topics: /imu, /odom.")
    expect(problemOf('bf.sync(["/imu", "/odom"], anchor=12)')).toMatch(/anchor in quotes/)
    // Would catch: an answer about method for a tolerance left empty.
    for (const name of ['tolerance_ms', 'method', 'anchor']) {
      expect(problemOf(`bf.sync(["/imu", "/odom"], ${name}=)`)).toBe(`Give ${name} a value, or leave it out.`)
    }
    for (const wrong of ['-1', 'fast', '"2O"', 'float("nan")']) {
      expect(problemOf(`bf.sync(["/imu", "/odom"], tolerance_ms=${wrong})`)).toMatch(/^tolerance_ms is a number of milliseconds, 0 or more, or "no limit"/)
    }
    expect(problemOf('bf.sync(["/imu", "/odom"], method="fast")')).toMatch(/"nearest", "interpolate"/)
  })

  it.each<[string, Omit<Cell, 'id'>]>([
    ['bf["/imu"].derivative(column="x")', { type: 'transform', topic: '/imu', op: 'derivative', column: 'x' }],
    ['bf["/imu"].low_pass(alpha=0.2, column="x")', { type: 'transform', topic: '/imu', op: 'low_pass', column: 'x', params: { alpha: 0.2 } }],
    ['bf["/imu"].shift("x", 3)', { type: 'transform', topic: '/imu', op: 'shift', column: 'x', params: { periods: 3 } }],
    ['bf["/imu"].transform(expression="pl.col(\'x\')")', { type: 'transform', topic: '/imu', expression: "pl.col('x')" }],
    ['bf["/imu"].query(expression=pl.col("x"))', { type: 'query', topic: '/imu', expression: 'pl.col("x")' }],
    ['bf["/imu"].select(end=5, start=2)', { type: 'plot', topic: '/imu', window: [2, 5] }],
    ['bf["/cam"].frame(index=7)', { type: 'image', topic: '/cam', frame: 7 }],
    ['search(query="a red cup")', { type: 'search', query: 'a red cup' }],
  ])('takes arguments by name: %s', (text, cell) => {
    // Would catch: column="x" left out, so the derivative of another field;
    // index=7 left out, so frame 0.
    expect(cellOf(text)).toEqual(cell)
  })

  it.each([
    'bf["/imu"].plot(column="x")', 'bf["/imu"].stats("x")', 'bf["/imu"].select(1, 2, 3)', 'bf["/imu"].select(1, 2, step=2)',
    'bf["/imu"].derivative("x", 5)', 'bf["/imu"].low_pass("x", window=5)', 'bf["/imu"].low_pass("x", alpha=0.1, alpha=0.2)',
    'bf["/imu"].transform("pl.col(\'x\')", 5)', 'bf["/imu"].query(pl.col("x"), pl.col("y"))',
    'bf["/cam"].frame(0, 5)', 'bf["/cam"].frame(0, width=320)', 'bf["/points"].scene(5)',
    'compare(bf["/imu"], bags, offsets=[1])', 'compare(bf["/imu"], ["a.mcap", "b.mcap"])', 'compare(bf["/imu"], bf["/odom"])',
    'search("a red cup", top_k=5)', 'search("a", "b")', '.health(topics=["/imu"])',
    'bf.sync(["/imu", "/odom"], engine="streaming")',
  ])('refuses an argument it can’t use: %s', text => {
    // Would catch: a cell that ignores part of the command without a word.
    expect(problemOf(text)).toMatch(/supports|takes no arguments|only once|choose the bags|is a number/)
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
