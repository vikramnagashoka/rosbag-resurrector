import React from 'react'
import type { Bag, DatasetVersion } from '../api'
import { bagLabel, fileNote } from '../api'
import { count } from '../lib/format'
import { NO_LIMIT } from '../lib/syncSettings'

/** "3 bags, 5 topics, nearest within 25 ms, anchor /imu, 30 Hz" */
export function versionSummary(v: DatasetVersion): string {
  const tolerance = v.sync?.tolerance_ms
  return [
    count(v.bags.length, 'bag'),
    v.topics ? count(v.topics.length, 'topic') : 'all topics',
    v.sync && v.sync.method.replace(/_/g, ' ') + (tolerance == null ? '' : tolerance === NO_LIMIT ? ' with no limit' : ` within ${tolerance} ms`),
    v.sync?.anchor && `anchor ${v.sync.anchor}`,
    v.downsample_hz && `${v.downsample_hz} ${v.export_format === 'lerobot' ? 'fps' : 'Hz'}`,
  ].filter(Boolean).join(', ')
}

// What a dataset's version holds, in one line; the names unfold.
export default function VersionContents({ version, bags }: { version: DatasetVersion; bags: Bag[] }) {
  const name = (path: string) => bagLabel(bags.find(b => b.path === path) ?? { path })
  const state = (path: string) => fileNote({ missing: version.missing.includes(path) })
    || (version.changed.includes(path) ? ' (another recording is there now)' : '')
    || (version.incomplete?.[path] ? `. ${version.incomplete[path]}` : '')
  const lost = [
    ...([
      [version.missing, 'missing'], [version.changed, 'changed'], [Object.keys(version.incomplete ?? {}), 'incomplete'],
    ] as const).filter(([paths]) => paths.length)
      .map(([paths, what]) => `${count(paths.length, 'bag')} ${what}`),
    ...(version.problem ? ["can't be exported"] : []),
  ].join(', ')
  return (
    <details>
      <summary style={{ cursor: 'pointer' }}>
        {versionSummary(version)}
        {lost && <span style={{ color: 'var(--color-warning, #d29922)' }}> · {lost}</span>}
      </summary>
      {version.problem && <p style={{ margin: '6px 0 0', fontSize: 12, overflowWrap: 'anywhere' }}>
        Can’t be exported: {version.problem}. Make a new version with a value that works.
      </p>}
      <ul style={{ margin: '6px 0 0', paddingLeft: 18, fontSize: 12, overflowWrap: 'anywhere' }}>
        {version.bags.map((path, i) => <li key={i} title={path}>{name(path)}{state(path)}</li>)}
      </ul>
      {version.topics && <p style={{ margin: '6px 0 0', fontSize: 12, overflowWrap: 'anywhere' }}>{version.topics.join(', ')}</p>}
    </details>
  )
}

/** What to know about a version that was just added, over the list of datasets. */
export function AddedNotes({ added, className, style }: {
  added: { name: string; version: string; notes: string[] } | null
  className?: string
  style?: React.CSSProperties
}) {
  if (!added?.notes.length) return null
  return (
    <div role="status" className={className} style={{ overflowWrap: 'anywhere', ...style }}>
      <p style={{ margin: 0 }}>Added {added.name}@{added.version}.</p>
      {added.notes.map(note => <p key={note} style={{ margin: 0 }}>{note}</p>)}
    </div>
  )
}
