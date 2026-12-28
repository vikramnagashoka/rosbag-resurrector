import React from 'react'

const link: React.CSSProperties = {
  background: 'none', border: 'none', padding: '0 4px', font: 'inherit', color: 'inherit',
  textDecoration: 'underline', cursor: 'pointer',
}

// Above a list of checkboxes with one per topic: a robot has dozens.
export default function AllOrNone({ onAll, onNone }: { onAll: () => void; onNone: () => void }) {
  return (
    <span>
      <button type="button" style={link} onClick={onAll}>All</button>
      <button type="button" style={link} onClick={onNone}>None</button>
    </span>
  )
}
