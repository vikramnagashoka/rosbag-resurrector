import React from 'react'
import type { Bag } from '../api'
import { incompleteTitle } from '../notebook/types'

interface Props {
  score: number | null
  empty?: boolean   // no messages, so nothing to score: the server's 0 isn't a bad mark
  size?: 'small' | 'medium' | 'large'
}

// The badge of a bag as the index has it.
export function BagBadge({ bag, size }: { bag: Bag; size?: Props['size'] }) {
  if (bag.damage || bag.missing_part) {
    return (
      <span
        title={bag.damage ? `Not scored: ${bag.damage}` : incompleteTitle(bag.missing_part!, bag.health_score)}
        style={{ color: '#f85149', fontSize: size === 'small' ? '11px' : '13px', whiteSpace: 'nowrap' }}
      >
        {bag.damage ? 'DAMAGED' : 'INCOMPLETE'}
      </span>
    )
  }
  return <HealthBadge score={bag.health_score} empty={bag.message_count === 0} size={size} />
}

export default function HealthBadge({ score, empty = false, size = 'medium' }: Props) {
  if (empty || score === null || score === undefined) {
    return (
      <span
        title={empty ? 'No messages to score' : 'Not scored yet: the health report shows its score'}
        style={{ color: '#8b949e', fontSize: size === 'small' ? '11px' : '13px', whiteSpace: 'nowrap' }}
      >
        {empty ? 'EMPTY' : 'NOT SCORED'}
      </span>
    )
  }

  let bg: string
  let color: string
  if (score >= 90) {
    bg = '#238636'
    color = '#fff'
  } else if (score >= 70) {
    bg = '#9e6a03'
    color = '#fff'
  } else if (score >= 50) {
    bg = '#bd561d'
    color = '#fff'
  } else {
    bg = '#da3633'
    color = '#fff'
  }

  const sizes = {
    small: { fontSize: '11px', padding: '2px 6px' },
    medium: { fontSize: '13px', padding: '4px 10px' },
    large: { fontSize: '18px', padding: '6px 16px' },
  }

  return (
    <span style={{
      background: bg,
      color,
      borderRadius: '12px',
      fontWeight: 700,
      display: 'inline-block',
      ...sizes[size],
    }}>
      {score}/100
    </span>
  )
}
