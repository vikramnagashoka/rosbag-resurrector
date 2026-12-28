// What to know about a finished export, under its "Exported to ..." line:
// above all what it doesn't hold.
//
// Nothing failed: a topic without messages gets no file, one of text has no
// place in a LeRobot dataset, and a table has no column for pixels, points or
// long arrays. Without this the files look complete, and the only word is in
// the terminal the dashboard runs in.

import React from 'react'
import type { ExportLeftovers as Leftovers } from '../api'
import { count } from '../lib/format'
import { NO_LIMIT } from '../lib/syncSettings'
import { useFirstFew } from './FirstFew'

const MANY = 3 // bags or splits named in full

// The topics left out, by why: "no messages", "no numeric fields".
function byReason(skipped: Leftovers['skipped_topics']): [string, Leftovers['skipped_topics']][] {
  return [...new Set(skipped.map(s => s.reason))].map(why => [why, skipped.filter(s => s.reason === why)])
}

// "/tf", "/tf in run_3.mcap" or "/tf in 12 bags": one entry per topic.
function skippedTopics(skipped: Leftovers['skipped_topics']): string[] {
  const where = new Map<string, { kind: string; names: string[] }>()
  for (const s of skipped) {
    const at = where.get(s.topic) ?? { kind: s.bag ? 'bags' : 'splits', names: [] }
    const name = s.bag ?? s.split
    if (name) at.names.push(name)
    where.set(s.topic, at)
  }
  return [...where].map(([topic, { kind, names }]) => {
    if (!names.length) return topic
    return `${topic} in ${names.length > MANY ? `${names.length} ${kind}` : names.join(', ')}`
  })
}

function someOf(names: string[]): string {
  const more = names.length - 5
  return names.slice(0, 5).join(', ') + (more > 0 ? ` and ${more} more` : '')
}

/** The success toast, which may be all that's left on screen: where the
 * files went and, in short, what isn't in them. */
export function exportedMessage(output: string, r: Leftovers): string {
  const parts = [
    ...byReason(r.skipped_topics).map(([why, of]) => `${count(new Set(of.map(s => s.topic)).size, 'topic')} with ${why}`),
    r.fields_left_out.length && `some fields of ${r.fields_left_out.map(f => f.topic).slice(0, MANY).join(', ')}` +
      (r.fields_left_out.length > MANY ? ` and ${r.fields_left_out.length - MANY} more` : ''),
  ].filter(Boolean)
  const where = `Exported to ${output}${r.replaced ? ', in place of the earlier export there' : ''}`
  return `${where}${parts.length ? `. Not in it: ${parts.join('; ')}.` : ''}`
}

export default function ExportLeftovers({ result, className, style }: {
  result: Leftovers
  className?: string
  style?: React.CSSProperties
}) {
  const skipped = byReason(result.skipped_topics)
  const [shown, more] = useFirstFew(result.fields_left_out, 5, 'topics with fields left out')
  const { sync } = result
  const anchors = sync?.anchor ?? Object.entries(sync?.anchors ?? {}).map(([part, topic]) => `${topic} in ${part}`).join(', ')
  const notes = [
    ...(sync ? [`Aligned to ${anchors} (${sync.method.replace(/_/g, ' ')}, ${
      sync.tolerance_ms === NO_LIMIT ? `${NO_LIMIT} on the tolerance` : `within ${sync.tolerance_ms} ms`}).`] : []),
    ...(result.replaced ? ['Took the place of the earlier export there.'] : []),
    ...(result.beside?.length ? [`Beside it, from earlier exports: ${someOf(result.beside)}.`] : []),
    ...(result.notes ?? []),
  ]
  if (!skipped.length && !result.fields_left_out.length && !notes.length) return null
  return (
    <div className={className} style={{ overflowWrap: 'anywhere', ...style }} data-testid="export-leftovers">
      {skipped.map(([why, of]) => (
        <p key={why} style={{ margin: 0 }}>
          {why[0].toUpperCase() + why.slice(1)}, so no data: {skippedTopics(of).join('; ')}.
        </p>
      ))}
      {shown.map(f => (
        <p key={f.topic} style={{ margin: 0 }}><strong>{f.topic}</strong>: {f.note}</p>
      ))}
      {more}
      {notes.map(note => <p key={note} style={{ margin: 0 }}>{note}</p>)}
    </div>
  )
}

// The classic (dark) pages' look; the notebook uses .nb-export-left.
export const CLASSIC_LEFTOVERS_STYLE: React.CSSProperties = {
  display: 'grid', gap: 6,
  color: '#8b949e', fontSize: 12, lineHeight: 1.45, marginBottom: 16,
}
