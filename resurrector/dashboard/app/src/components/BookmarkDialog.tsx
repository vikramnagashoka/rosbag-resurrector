import React, { useId, useState } from 'react'
import { secText } from '../lib/format'
import { useDialog } from '../lib/useDialog'

interface Props {
  at: number            // seconds from the bag's start, to change here
  lastSec: number | null  // the bag's last second; null when its file changed since the scan
  topic: string | null  // null: the note is about the whole bag
  onSave: (sec: number, text: string) => void
  onClose: () => void
}

const field: React.CSSProperties = {
  background: '#0d1117',
  border: '1px solid #30363d',
  borderRadius: 6,
  padding: 8,
  color: '#e1e4e8',
  fontSize: 13,
  fontFamily: 'inherit',
}

const button: React.CSSProperties = {
  background: '#21262d',
  border: '1px solid #30363d',
  borderRadius: 6,
  padding: '6px 14px',
  color: '#e1e4e8',
  cursor: 'pointer',
}

export default function BookmarkDialog({ at, lastSec, topic, onSave, onClose }: Props) {
  const dialog = useDialog(onClose)
  const [time, setTime] = useState(at.toFixed(3))
  const [text, setText] = useState('')
  const outsideId = useId()
  // Untouched, it's the message's own time, to more digits than are shown.
  const sec = time === at.toFixed(3) ? at : time.trim() === '' ? NaN : Number(time)
  const inBag = sec >= 0 && sec <= (lastSec ?? Infinity) + 0.0005   // the end as it's written below
  const ready = inBag && text.trim() !== ''
  return (
    <div
      onClick={onClose}
      style={{
        position: 'fixed',
        inset: 0,
        background: 'rgba(0,0,0,0.7)',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        zIndex: 100,
      }}
    >
      <div
        {...dialog}
        aria-label="Add bookmark"
        onClick={e => e.stopPropagation()}
        style={{
          background: '#161b22',
          border: '1px solid #30363d',
          borderRadius: 8,
          padding: 20,
          width: 360,
          maxWidth: 'calc(100vw - 16px)',
        }}
      >
        <h2 style={{ fontSize: 14, fontWeight: 600, marginBottom: 8 }}>Add bookmark</h2>
        <div style={{ fontSize: 12, color: '#8b949e', marginBottom: 12, overflowWrap: 'anywhere' }}>
          <label>
            At{' '}
            <input
              aria-label="Time (sec)"
              value={time}
              aria-invalid={inBag ? undefined : true}
              aria-describedby={inBag ? undefined : outsideId}
              inputMode="decimal"
              onChange={e => setTime(e.target.value)}
              style={{ ...field, width: 96, padding: '4px 8px' }}
            />
          </label>
          {' '}s from the bag&apos;s start{topic && <>, on <span style={{ color: '#58a6ff' }}>{topic}</span></>}
          {!inBag && (
            <div id={outsideId} role="alert" style={{ color: '#f85149', marginTop: 6 }}>
              Type a time from 0 {lastSec === null ? 's on' : `to ${secText(lastSec, 3)} s`}.
            </div>
          )}
        </div>
        <textarea
          autoFocus
          aria-label="Note"
          value={text}
          onChange={e => setText(e.target.value)}
          placeholder="What happened here?"
          style={{ ...field, width: '100%', minHeight: 72 }}
        />
        <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end', marginTop: 12 }}>
          <button onClick={onClose} style={button}>Cancel</button>
          <button
            onClick={() => onSave(sec, text.trim())}
            disabled={!ready}
            title={inBag && !ready ? 'Write a note first' : undefined}
            style={ready
              ? { ...button, background: '#238636', borderColor: '#238636', color: '#fff' }
              : { ...button, color: '#484f58', cursor: 'not-allowed' }}
          >
            Save
          </button>
        </div>
      </div>
    </div>
  )
}
