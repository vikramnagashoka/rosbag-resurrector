import React from 'react'

// What the server says about the data beside it: above all, how many of its
// messages failed to decode. Without it a plot, a mean or a table of the rest
// looks like all of them.
export default function Notes({ notes, classic = false }: {
  notes?: string[]
  classic?: boolean    // the dark pages' look
}) {
  return (
    <>
      {[...new Set(notes)].map(note => (
        <div
          key={note} role="alert" className={classic ? undefined : 'nb-plot-note'}
          style={{ overflowWrap: 'anywhere', ...(classic && { fontSize: 12, color: '#d29922', margin: '8px 0' }) }}
        >{note}</div>
      ))}
    </>
  )
}
