import React from 'react'
import type { Bag, DatasetVersion } from '../api'
import { bagLabel } from '../api'

const count = (n: number, what: string) => `${n.toLocaleString('en-US')} ${what}${n === 1 ? '' : 's'}`

/** "3 bags, 5 topics, nearest within 25 ms, 30 Hz" */
export function versionSummary(v: DatasetVersion): string {
  return [
    count(v.bags.length, 'bag'),
    v.topics ? count(v.topics.length, 'topic') : 'all topics',
    v.sync && v.sync.method.replace(/_/g, ' ') + (v.sync.tolerance_ms != null ? ` within ${v.sync.tolerance_ms} ms` : ''),
    v.downsample_hz && `${v.downsample_hz} ${v.export_format === 'lerobot' ? 'fps' : 'Hz'}`,
  ].filter(Boolean).join(', ')
}

// What a dataset's version holds, in one line; the names unfold.
export default function VersionContents({ version, bags }: { version: DatasetVersion; bags: Bag[] }) {
  const name = (path: string) => bagLabel(bags.find(b => b.path === path) ?? { path })
  return (
    <details>
      <summary style={{ cursor: 'pointer' }}>{versionSummary(version)}</summary>
      <ul style={{ margin: '6px 0 0', paddingLeft: 18, fontSize: 12, overflowWrap: 'anywhere' }}>
        {version.bags.map((path, i) => <li key={i} title={path}>{name(path)}</li>)}
      </ul>
      {version.topics && <p style={{ margin: '6px 0 0', fontSize: 12, overflowWrap: 'anywhere' }}>{version.topics.join(', ')}</p>}
    </details>
  )
}
