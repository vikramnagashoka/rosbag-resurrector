import React from 'react'
import type { Bag, DatasetVersion } from '../api'
import { bagLabel, fileNote } from '../api'
import { count } from '../lib/format'

/** "3 bags, 5 topics, nearest within 25 ms, anchor /imu, 30 Hz" */
export function versionSummary(v: DatasetVersion): string {
  const tolerance = v.sync?.tolerance_ms
  return [
    count(v.bags.length, 'bag'),
    v.topics ? count(v.topics.length, 'topic') : 'all topics',
    v.sync && v.sync.method.replace(/_/g, ' ') + (tolerance == null ? '' : tolerance === 'no limit' ? ' with no limit' : ` within ${tolerance} ms`),
    v.sync?.anchor && `anchor ${v.sync.anchor}`,
    v.downsample_hz && `${v.downsample_hz} ${v.export_format === 'lerobot' ? 'fps' : 'Hz'}`,
  ].filter(Boolean).join(', ')
}

// What a dataset's version holds, in one line; the names unfold.
export default function VersionContents({ version, bags }: { version: DatasetVersion; bags: Bag[] }) {
  const name = (path: string) => bagLabel(bags.find(b => b.path === path) ?? { path })
  const state = (path: string) => fileNote({ missing: version.missing.includes(path) })
    || (version.changed.includes(path) ? ' (another recording is there now)' : '')
  const lost = [[version.missing, 'missing'], [version.changed, 'changed']].filter(([paths]) => paths.length)
    .map(([paths, what]) => `${count(paths.length, 'bag')} ${what}`).join(', ')
  return (
    <details>
      <summary style={{ cursor: 'pointer' }}>
        {versionSummary(version)}
        {lost && <span style={{ color: 'var(--color-warning, #d29922)' }}> · {lost}</span>}
      </summary>
      <ul style={{ margin: '6px 0 0', paddingLeft: 18, fontSize: 12, overflowWrap: 'anywhere' }}>
        {version.bags.map((path, i) => <li key={i} title={path}>{name(path)}{state(path)}</li>)}
      </ul>
      {version.topics && <p style={{ margin: '6px 0 0', fontSize: 12, overflowWrap: 'anywhere' }}>{version.topics.join(', ')}</p>}
    </details>
  )
}
