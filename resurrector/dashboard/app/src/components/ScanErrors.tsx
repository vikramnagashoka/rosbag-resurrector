import React from 'react'
import type { ScanError } from '../api'
import { count } from '../lib/format'
import type { DamagedBag } from '../lib/scanSummary'
import { useFirstFew } from './FirstFew'

interface Look { className?: string; style?: React.CSSProperties }

function BagList({ bags, label, className, style }: Look & { bags: { file: string; why: string }[]; label: string }) {
  const [shown, more] = useFirstFew(bags, 5, label.toLowerCase())
  if (!bags.length) return null
  return (
    <>
      <ul className={className} style={style} aria-label={label}>
        {shown.map(b => (
          <li key={b.file} title={b.file}>
            <strong>{b.file.split(/[/\\]/).pop() || b.file}</strong>: {b.why}
          </li>
        ))}
      </ul>
      {more}
    </>
  )
}

// Each bag a scan couldn't read, with the reason, then each one it could only
// read in part. scanLine() introduces the first list.
export default function ScanErrors({ errors, damaged = [], ...look }: Look & {
  errors: ScanError[]
  damaged?: DamagedBag[]
}) {
  return (
    <>
      <BagList bags={errors.map(e => ({ file: e.file, why: e.error }))} label="Bags that couldn’t be read" {...look} />
      {damaged.length > 0 && (
        <div className={look.className} style={look.style}>
          {count(damaged.length, 'bag')} {damaged.length === 1 ? 'has a damaged part. The rest of it reads' : 'have a damaged part. The rest of each reads'}:
        </div>
      )}
      <BagList bags={damaged.map(d => ({ file: d.file, why: d.damage }))} label="Bags with a damaged part" {...look} />
    </>
  )
}
