import { Bag, bagLabel } from '../api'
import { fmtDuration } from '../lib/format'
import { bagHealth, Notebook } from './types'

export const UNTITLED = 'Untitled investigation'

// "explain-demo.mcap" -> "explain-demo", the title a bag's notebook starts
// with.
export function defaultTitle(label: string): string {
  return label.replace(/\.(mcap|bag|db3)$/i, '')
}

// The bag-derived fields of a notebook (everything except id / folderId /
// title / cells). Shared by the starter-notebook builder and by attaching a
// bag to a blank investigation.
export function bagFields(b: Bag) {
  return {
    bag: bagLabel(b),
    bagPath: b.path,
    fingerprint: b.fingerprint,
    bagId: b.id,
    missing: b.missing,
    health: bagHealth(b),
    durationLabel: fmtDuration(b.duration_sec),
    durationSec: b.duration_sec,
    startNs: b.start_time_ns ?? 0,
    topicCount: b.topics.length,
    messageCount: b.message_count,
    bagTopics: b.topics.map(t => ({
      name: t.name, messageType: t.message_type, messageCount: t.message_count,
    })),
  }
}

// One starter notebook per indexed bag. The rail's "+" adds blank
// investigations on top of these.
export function notebooksFromBags(bags: Bag[]): Notebook[] {
  return bags.map(b => ({
    id: `nb-bag-${b.id}`,
    title: defaultTitle(bagLabel(b)),
    ...bagFields(b),
    cells: [],
  }))
}

// Attach an indexed bag to an existing (usually blank) notebook, preserving
// its identity, folder, and any cells. A still-default title adopts the bag
// stem so the rail stops reading "Untitled investigation", with a number
// where another notebook has that title.
export function attachBagToNotebook(nb: Notebook, b: Bag, taken: string[] = []): Notebook {
  const stem = defaultTitle(bagLabel(b))
  let title = nb.title
  if (title === UNTITLED) {
    title = stem
    for (let n = 2; taken.includes(title); n++) title = `${stem} (${n})`
  }
  return { ...nb, ...bagFields(b), title }
}

// The notebook with its bag's facts as they are now. A title nobody changed
// follows the bag's name: with a second run.mcap indexed, it's "a/run".
export function withBagFacts(nb: Notebook, b: Bag): Notebook {
  const title = nb.title === defaultTitle(nb.bag) ? defaultTitle(bagLabel(b)) : nb.title
  return { ...nb, ...bagFields(b), title }
}
