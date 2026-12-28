import React from 'react'
import type { ExportPreset } from '../api'

// What the presets that can't run here need, under the preset picker of both
// export dialogs: folded away, since most exports need none of it, and open
// when the format picked is one of theirs.
export default function ExportExtras({ presets, format, style, children }: {
  presets: ExportPreset[]
  format: string
  style?: React.CSSProperties
  children: React.ReactNode
}) {
  const off = presets.filter(p => !p.available)
  if (off.length === 0) return null
  return (
    <details open={off.some(p => p.format === format)} style={style}>
      <summary style={{ cursor: 'pointer', fontSize: 12.5, marginBottom: 8 }}>
        {off.length} of {presets.length} presets can’t run yet: what {off.length === 1 ? 'it needs' : 'they need'}
      </summary>
      {children}
    </details>
  )
}
