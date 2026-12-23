import React from 'react'
import type { ScanError } from '../api'

// Each bag a scan couldn't read, with the reason. All of them: the list
// scrolls when it's long.
export default function ScanErrors({ errors, className, style }: {
  errors: ScanError[]
  className?: string
  style?: React.CSSProperties
}) {
  if (!errors.length) return null
  return (
    <ul className={className} style={style} aria-label="Bags that couldn’t be read">
      {errors.map(e => (
        <li key={e.file} title={e.file}>
          <strong>{e.file.split(/[/\\]/).pop() || e.file}</strong>: {e.error}
        </li>
      ))}
    </ul>
  )
}
