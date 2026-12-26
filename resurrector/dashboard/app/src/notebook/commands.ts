import {
  Cell, MOST_SIMILAR, Notebook, OP_PARAM, nextCellId,
  plottableTopics, syncableTopics, imageTopics, pointcloudTopics, startingTopics,
} from './types'
import { NO_LIMIT, readTolerance } from '../lib/syncSettings'

// A runnable command in the palette. Each maps to a cell it appends.
export interface CommandEntry {
  id: string
  cmd: string          // display command, e.g. bf["/imu/data"].plot()
  kind: string         // cell kind tag
  description: string
  keywords: string     // extra match terms
  // Undefined for a row that only says why the command can't run.
  makeCell?: () => Cell
}

// Build the topic-aware command catalog for the active notebook. Filtering
// happens in the palette against cmd + description + keywords.
export function buildCatalog(nb: Notebook | null): CommandEntry[] {
  if (!nb) return []
  const out: CommandEntry[] = []

  out.push({
    id: 'health', cmd: 'bf.health().report()', kind: 'health',
    description: 'Health report — score, checks, issues',
    keywords: 'health quality score checks report',
    makeCell: () => ({ id: nextCellId(), type: 'health' }),
  })

  for (const t of plottableTopics(nb)) {
    out.push({
      id: `plot:${t}`, cmd: `bf["${t}"].plot()`, kind: 'plot',
      description: `Line chart of ${t}`, keywords: `plot chart graph ${t}`,
      makeCell: () => ({ id: nextCellId(), type: 'plot', topic: t }),
    })
    out.push({
      id: `stats:${t}`, cmd: `bf["${t}"].stats()`, kind: 'stats',
      description: `min / mean / max / σ of ${t}`, keywords: `stats describe summary ${t}`,
      makeCell: () => ({ id: nextCellId(), type: 'stats', topic: t }),
    })
    out.push({
      id: `transform:${t}`, cmd: `bf["${t}"].derivative()`, kind: 'transform',
      description: `Derived signal from ${t} — derivative, integral, filter…`,
      keywords: `transform derivative integral derived filter moving average low pass expression ${t}`,
      makeCell: () => ({ id: nextCellId(), type: 'transform', topic: t, op: 'derivative' }),
    })
  }

  const two = startingTopics(nb, 'sync').slice(0, 2)
  if (two.length >= 2) {
    out.push({
      id: 'sync', cmd: `bf.sync([${two.map(t => `"${t}"`).join(', ')}]).head()`, kind: 'sync',
      description: 'Time-align topics', keywords: 'sync align synchronize merge',
      makeCell: () => ({ id: nextCellId(), type: 'sync', topics: two }),
    })
  }

  const firstPlottable = startingTopics(nb, 'compare')[0]
  if (firstPlottable) {
    out.push({
      id: 'compare', cmd: `compare(bf["${firstPlottable}"], bags)`, kind: 'compare',
      description: 'Overlay one topic across multiple bags',
      keywords: 'compare overlay cross-bag runs across bags versus diff',
      makeCell: () => ({ id: nextCellId(), type: 'compare', topic: firstPlottable }),
    })
  }

  for (const t of imageTopics(nb)) {
    out.push({
      id: `image:${t}`, cmd: `bf["${t}"].frame(0)`, kind: 'image',
      description: `Camera frames from ${t}`, keywords: `image camera frame video ${t}`,
      makeCell: () => ({ id: nextCellId(), type: 'image', topic: t, frame: 0 }),
    })
  }

  for (const t of pointcloudTopics(nb)) {
    out.push({
      id: `scene:${t}`, cmd: `bf["${t}"].scene()`, kind: 'scene',
      description: `3D point cloud + TF for ${t}`, keywords: `scene 3d pointcloud lidar ${t}`,
      makeCell: () => ({ id: nextCellId(), type: 'scene', topic: t }),
    })
  }

  if (imageTopics(nb).length) {
    out.push({
      id: 'search', cmd: 'search("…")', kind: 'search',
      description: 'CLIP semantic frame search', keywords: 'search semantic clip find frame',
      makeCell: () => ({ id: nextCellId(), type: 'search' }),
    })
  }

  return out
}

export function filterCatalog(catalog: CommandEntry[], query: string): CommandEntry[] {
  const q = query.trim().toLowerCase()
  if (!q) return catalog
  const terms = q.split(/\s+/)
  return catalog.filter(e => {
    const hay = `${e.cmd} ${e.kind} ${e.description} ${e.keywords}`.toLowerCase()
    return terms.every(t => hay.includes(t))
  })
}

// ---- Typed commands --------------------------------------------------------
//
// The command bar runs what the cell headers and its own placeholder show:
// bf["/topic"].plot(), .sync(["/a", "/b"]), .health(), search("…").

// What each method of a topic takes.
const METHODS: Record<string, string[]> = {
  plot: [], stats: [], scene: [], frame: ['index'], select: ['start', 'end'], time_slice: ['start', 'end'],
  query: ['expression'], transform: ['expression'],
  ...Object.fromEntries(['derivative', 'integral', 'moving_average', 'low_pass', 'scale', 'abs', 'shift']
    .map(op => [op, ['column', OP_PARAM[op]?.name ?? []].flat()])),
}
const TOPIC_METHODS = '.plot(), .stats(), .select(start, end), .query(…), .transform("…"), .derivative("field"), .frame(N) or .scene()'

export type Parsed = { cell: Cell } | { problem: string }

// Arguments split at the commas between them, not those inside quotes or
// brackets. Null when a quote or bracket is still open.
export function splitArgs(text: string): string[] | null {
  const args: string[] = []
  let depth = 0, quote = '', start = 0
  for (let i = 0; i < text.length; i++) {
    const c = text[i]
    if (quote) {
      if (c === '\\') i++
      else if (c === quote) quote = ''
    } else if (c === '"' || c === "'") quote = c
    else if ('([{'.includes(c)) depth++
    else if (')]}'.includes(c)) { if (--depth < 0) return null }
    else if (c === ',' && depth === 0) { args.push(text.slice(start, i)); start = i + 1 }
  }
  if (quote || depth) return null
  args.push(text.slice(start))
  return args.map(a => a.trim()).filter(Boolean)
}

function readString(arg: string | undefined): string | null {
  const m = /^(["'])(.*)\1$/s.exec(arg ?? '')
  return m ? m[2].replace(/\\(.)/g, '$1') : null
}

function readNumber(arg: string | undefined): number | null {
  return arg && Number.isFinite(Number(arg)) ? Number(arg) : null
}

// A command's arguments by name, those without one in the order of `keys`; a
// sentence about one it can't use, which would otherwise be left out without
// a word; null when a quote or bracket is still open.
function readArgs(text: string, command: string, keys: string[]): { args: Record<string, string> } | { problem: string } | null {
  const parts = splitArgs(text)
  if (!parts) return null
  const args: Record<string, string> = {}
  let next = 0
  for (const part of parts) {
    const m = /^([A-Za-z_]\w*)\s*=(?!=)\s*(.*)$/s.exec(part)
    const key = m ? m[1] : keys[next++]
    if (!keys.includes(key)) {
      const known = keys.join(', ').replace(/, (?=[^,]*$)/, ' and ')
      return { problem: keys.length ? `This notebook supports ${known} for ${command}.` : `${command}() takes no arguments here.` }
    }
    if (m && !m[2]) return { problem: `Give ${key} a value, or leave it out.` }
    if (key in args) return { problem: `Give each ${command} argument only once.` }
    args[key] = m ? m[2] : part
  }
  return { args }
}

// The cell a typed command stands for, a sentence saying why it can't run,
// or null when the text isn't a command (words to search the list with, or a
// free Polars expression).
export function parseCommand(text: string, nb: Notebook): Parsed | null {
  const typed = text.trim()
  const cell = (fields: Omit<Cell, 'id'>): Parsed => ({ cell: { id: nextCellId(), ...fields } })
  const topicProblem = (name: string, wanted: string[], what: string): string | null => {
    if (wanted.includes(name)) return null
    if (!nb.bagTopics.some(t => t.name === name)) return `This bag has no topic ${name}. Type part of a name to see its topics.`
    if ((nb.undecodableTopics ?? []).includes(name)) return `${name} has no decoder, so its fields can't be read. Load its .msg definitions from the notice above.`
    return what
  }

  const search = /^search\((.*)\)$/s.exec(typed)
  if (search) {
    if (!imageTopics(nb).length) return { problem: 'This bag has no camera topics to search.' }
    const read = readArgs(search[1], 'search', ['query', 'min_similarity'])
    if (!read || 'problem' in read) return read
    const query = readString(read.args.query)
    if (query === null) return { problem: 'Put what to look for in quotes: search("a red cup")' }
    const least = read.args.min_similarity
    const minSimilarity = least === undefined ? undefined : readNumber(least)
    return minSimilarity === null || minSimilarity! < 0 || minSimilarity! > MOST_SIMILAR
      ? { problem: `min_similarity is a number from 0 to ${MOST_SIMILAR}, such as min_similarity=0.25.` }
      : cell({ type: 'search', query, minSimilarity })
  }

  const health = /^(?:bf)?\.health(?:_report)?\((.*)\)$/s.exec(typed.replace(/\.report\(\)$/, ''))
  if (health) {
    const read = readArgs(health[1], 'health', [])
    return !read || 'problem' in read ? read : cell({ type: 'health' })
  }

  const sync = /^(?:bf)?\.sync\((.*)\)$/s.exec(typed.replace(/\.head\(\d*\)$/, ''))
  if (sync) {
    const read = readArgs(sync[1], 'sync', ['topics', 'method', 'tolerance_ms', 'anchor'])
    if (!read || 'problem' in read) return read
    const named = read.args
    const example = `bf.sync([${startingTopics(nb, 'sync').slice(0, 2).map(t => `"${t}"`).join(', ')}])`
    const list = /^\[(.*)\]$/s.exec(named.topics ?? '')
    const topics = (list && splitArgs(list[1]) || []).map(readString)
    if (topics.length < 2 || topics.includes(null)) return { problem: `Name two or more topics to align: ${example}` }
    for (const name of topics as string[]) {
      const problem = topicProblem(name, syncableTopics(nb), '')
      if (problem) return { problem }
    }
    const method = named.method === undefined ? undefined : readString(named.method)
    if (method === null || (method && !['nearest', 'interpolate', 'sample_and_hold'].includes(method))) {
      return { problem: 'method is "nearest", "interpolate" or "sample_and_hold".' }
    }
    const asked = named.tolerance_ms ?? 'None'
    const toleranceMs = asked === 'None' ? undefined
      : /^(math\.inf|float\((["'])inf(inity)?\2\))$/.test(asked) ? NO_LIMIT : readTolerance(readString(asked) ?? asked)
    if (toleranceMs === null) return { problem: `tolerance_ms is a number of milliseconds, 0 or more, or "${NO_LIMIT}", such as tolerance_ms=50.` }
    const anchor = named.anchor === undefined || named.anchor === 'None' ? undefined : readString(named.anchor)
    if (anchor === null) return { problem: `Put the anchor in quotes, such as anchor="${topics[0]}".` }
    if (anchor !== undefined && !topics.includes(anchor)) {
      return { problem: `The anchor ${anchor} isn't one of the synced topics: ${topics.join(', ')}.` }
    }
    return cell({ type: 'sync', topics: topics as string[], method, toleranceMs, anchor })
  }

  const compare = /^compare\((.*)\)$/s.exec(typed)
  if (compare) {
    const read = readArgs(compare[1], 'compare', ['topic', 'bags'])
    if (!read || 'problem' in read) return read
    const topic = /^bf\[\s*(["'])(.+?)\1\s*\]$/s.exec(read.args.topic ?? '')?.[2]
    // A cell's header says how many bags it has.
    if (!topic || !/^(bags|\d+ bags?)$/.test(read.args.bags ?? 'bags')) {
      return { problem: `Name one topic, and choose the bags in the cell: compare(bf["${startingTopics(nb, 'compare')[0] ?? '/topic'}"], bags)` }
    }
    const problem = topicProblem(topic, plottableTopics(nb), `${topic} is a camera topic; compare draws number fields.`)
    return problem ? { problem } : cell({ type: 'compare', topic })
  }

  const onTopic = /^bf\[\s*(["'])(.+?)\1\s*\]\s*(?:\.([a-z_]+)\((.*)\))?$/s.exec(typed)
  if (!onTopic) return null
  const [, , topic, method, argText] = onTopic
  if (method === undefined) {
    // Still typing: the list shows what this topic can do, if it can.
    const problem = topicProblem(topic, [...plottableTopics(nb), ...imageTopics(nb)], '')
    return problem ? { problem } : null
  }
  if (!METHODS[method]) return { problem: `There is no .${method}() here. A topic has ${TOPIC_METHODS}.` }
  const read = readArgs(argText, method, METHODS[method])
  if (!read) return null
  const problem = method === 'frame' ? topicProblem(topic, imageTopics(nb), `${topic} isn't a camera topic, so it has no frames.`)
    : method === 'scene' ? topicProblem(topic, pointcloudTopics(nb), `${topic} isn't a point cloud.`)
      : topicProblem(topic, plottableTopics(nb), `${topic} is a camera topic. See its pictures with bf["${topic}"].frame(0)`)
  if (problem) return { problem }
  if ('problem' in read) return read
  const { args } = read
  switch (method) {
    case 'scene': return cell({ type: 'scene', topic })
    case 'frame': {
      const frame = args.index === undefined ? 0 : readNumber(args.index)
      return frame === null || frame < 0 || !Number.isInteger(frame)
        ? { problem: `Give a frame number, counted from 0: bf["${topic}"].frame(0)` }
        : cell({ type: 'image', topic, frame })
    }
    case 'plot': return cell({ type: 'plot', topic })
    case 'stats': return cell({ type: 'stats', topic })
    case 'select':
    case 'time_slice': {
      const from = readNumber(args.start), to = readNumber(args.end)
      return from === null || to === null || from >= to
        ? { problem: `Give a start and a later end, in seconds from the bag's start: bf["${topic}"].select(1, 2.5)` }
        : cell({ type: 'plot', topic, window: [from, to] })
    }
    case 'query': {
      const expression = readString(args.expression) ?? args.expression ?? ''
      return cell({ type: 'query', topic, expression: expression === '…' ? '' : expression })
    }
    case 'transform': {
      const expression = readString(args.expression) ?? args.expression
      return expression
        ? cell({ type: 'transform', topic, expression })
        : { problem: `Give a Polars expression: bf["${topic}"].transform("pl.col('x') * 2")` }
    }
  }
  const column = args.column === undefined ? undefined : readString(args.column)
  if (column === null) return { problem: `Put the field's name in quotes: bf["${topic}"].${method}("field")` }
  const param = OP_PARAM[method]
  const value = param && args[param.name] !== undefined ? readNumber(args[param.name]) : undefined
  if (value === null) return { problem: `${param!.name} is a number, such as ${param!.name}=${param!.initial}.` }
  return cell({ type: 'transform', topic, op: method, column, params: value === undefined ? undefined : { [param!.name]: value } })
}

// What the command bar lists for a text, best first. Enter runs the
// highlighted row.
export function matchCommands(text: string, catalog: CommandEntry[], nb: Notebook): CommandEntry[] {
  const typed = text.trim()
  const parsed = typed ? parseCommand(typed, nb) : null
  if (parsed && 'problem' in parsed) {
    return [{ id: '__problem', kind: 'command', cmd: typed, description: parsed.problem, keywords: '' }]
  }
  if (parsed) {
    return [{
      id: '__typed', kind: parsed.cell.type, cmd: typed, description: 'Run this command', keywords: '',
      makeCell: () => ({ ...parsed.cell, id: nextCellId() }),
    }]
  }
  const rows = filterCatalog(catalog, typed)
  // Whatever was typed can run as a free Polars expression. Last, so a match
  // keeps the Enter key; on its own when nothing matches.
  if (typed) {
    rows.push({
      id: '__query', kind: 'query',
      cmd: `query(${typed.length > 30 ? `${typed.slice(0, 30)}…` : typed})`,
      description: 'Run as a free Polars expression in a query cell',
      keywords: '',
      makeCell: () => ({ id: nextCellId(), type: 'query', topic: startingTopics(nb, 'query')[0], expression: typed }),
    })
  }
  return rows
}
