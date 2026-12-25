// What to know about a finished export, under its "Exported to ..." line:
// above all what it doesn't hold.
//
// Nothing failed: a topic without messages gets no file, and a table has no
// column for pixels, points or long arrays. Without this the files look
// complete, and the only word is in the terminal the dashboard runs in.

import React from 'react'
import type { ExportLeftovers as Leftovers } from '../api'
import { useFirstFew } from './FirstFew'

const MANY = 3 // bags or splits named in full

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
  const topics = new Set(r.skipped_topics.map(s => s.topic)).size
  const parts = [
    topics && `${topics} topic${topics === 1 ? '' : 's'} with no messages`,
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
  const skipped = skippedTopics(result.skipped_topics)
  const [shown, more] = useFirstFew(result.fields_left_out, 5, 'topics with fields left out')
  const notes = [
    ...(result.replaced ? ['Took the place of the earlier export there.'] : []),
    ...(result.beside?.length ? [`Beside it, from earlier exports: ${someOf(result.beside)}.`] : []),
    ...(result.notes ?? []),
  ]
  if (!skipped.length && !result.fields_left_out.length && !notes.length) return null
  return (
    <div className={className} style={{ overflowWrap: 'anywhere', ...style }} data-testid="export-leftovers">
      {skipped.length > 0 && <p style={{ margin: 0 }}>No messages, so no data: {skipped.join('; ')}.</p>}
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
