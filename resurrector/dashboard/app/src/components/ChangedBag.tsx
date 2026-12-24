import React from 'react'
import { Bag } from '../api'
import { useScan } from '../lib/useScan'

// What a page says of a bag whose file was written again since its last scan:
// its values are the new file's, but what the index knows is the old one's.
export default function ChangedBag({ bag, onScanned, buttonClass, ...look }: {
  bag: Bag
  onScanned: () => unknown
  className?: string
  style?: React.CSSProperties
  buttonClass?: string
}) {
  const { scan, scanning, line, errors } = useScan(onScanned, () => {})
  const problem = errors[0]?.error ?? line
  return (
    <div role="alert" {...look}>
      This file changed since its last scan. Its values are read from the new one, but its topics, camera frames and
      score are still the old one’s.{' '}
      <button type="button" className={buttonClass} disabled={scanning} onClick={() => scan(bag.path)}>
        {scanning ? 'Scanning…' : 'Scan it again'}
      </button>
      {problem && <div>{problem[0].toUpperCase() + problem.slice(1)}</div>}
    </div>
  )
}
