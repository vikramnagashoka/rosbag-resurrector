import React from 'react'
import type { ScanJob } from '../api'

// Which bag a running scan is on, and a way to stop it. Not a live region:
// a screen reader would read out every bag of the folder.
export default function ScanProgress({ job, stopping, onStop, buttonClass, style }: {
  job: ScanJob | null
  stopping: boolean
  onStop: () => void
  buttonClass?: string
  style?: React.CSSProperties
}) {
  if (!job) return null
  return (
    <div style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 10, flexBasis: '100%', fontSize: 13, ...style }}>
      <progress value={job.progress} max={1} aria-label="Scan progress" style={{ width: 160 }} />
      {/* Under the bar where there's no room beside it, as in the notebook's rail. */}
      <span style={{ flex: '1 1 140px', minWidth: 0, overflowWrap: 'anywhere' }}>
        {stopping && 'Stopping after this bag. '}{job.message}
      </span>
      <button
        type="button" className={buttonClass} onClick={onStop} disabled={stopping}
        style={buttonClass ? undefined : {
          background: '#21262d', color: '#e1e4e8', border: '1px solid #30363d', borderRadius: 6, padding: '6px 14px', cursor: 'pointer',
        }}
      >
        Stop
      </button>
    </div>
  )
}
