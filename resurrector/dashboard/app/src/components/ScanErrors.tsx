import React from 'react'
import type { ScanError } from '../api'
import { useFirstFew } from './FirstFew'

// Each bag a scan couldn't read, with the reason.
export default function ScanErrors({ errors, className, style }: {
  errors: ScanError[]
  className?: string
  style?: React.CSSProperties
}) {
  const [shown, more] = useFirstFew(errors, 5, 'bags that couldn’t be read')
  if (!errors.length) return null
  return (
    <>
      <ul className={className} style={style} aria-label="Bags that couldn’t be read">
        {shown.map(e => (
          <li key={e.file} title={e.file}>
            <strong>{e.file.split(/[/\\]/).pop() || e.file}</strong>: {e.error}
          </li>
        ))}
      </ul>
      {more}
    </>
  )
}
