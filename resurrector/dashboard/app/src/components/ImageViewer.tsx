import React, { useEffect, useMemo, useState } from 'react'
import { api } from '../api'
import { useFrameError } from '../lib/useFrameError'
import { useFrameLine } from '../lib/useFrameLine'
import { useFrames } from '../lib/useFrames'

interface Props {
  bagId: number
  topic: string
  totalFrames: number
  initialFrame?: number
  onFrame?: (frame: number) => void
}

// Camera frames of one topic. The parent keys it by topic, so another topic
// starts at its own first frame.
export default function ImageViewer({ bagId, topic, totalFrames: recorded, initialFrame = 0, onFrame }: Props) {
  const { frames: totalFrames, missing } = useFrames(bagId, topic, recorded)
  const [asked, setCurrentFrame] = useState(() => Math.max(0, Math.trunc(initialFrame) || 0))
  const currentFrame = Math.min(asked, Math.max(0, totalFrames - 1))
  useEffect(() => onFrame?.(currentFrame), [currentFrame])   // eslint-disable-line react-hooks/exhaustive-deps
  const [loading, setLoading] = useState(false)

  const url = api.frameUrl(bagId, topic, currentFrame, 640)

  const { error, onError } = useFrameError(url)
  const line = useFrameLine(bagId, topic, currentFrame, Math.max(0, totalFrames - 1))

  // Thumbnail strip — up to 10 evenly-spaced frames across the recording.
  const thumbs = useMemo(
    () => [...new Set(Array.from({ length: 10 }, (_, i) =>
      Math.floor((i / 9) * Math.max(0, totalFrames - 1))))],
    [totalFrames],
  )

  return (
    <div
      style={{
        background: '#161b22',
        border: '1px solid #30363d',
        borderRadius: 8,
        padding: 16,
      }}
    >
      <h2 style={{ fontSize: 14, fontWeight: 600, marginBottom: 12 }}>
        Image Viewer — {topic}
      </h2>

      <div
        style={{
          background: '#0d1117',
          borderRadius: 6,
          minHeight: 320,
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          overflow: 'hidden',
          marginBottom: 12,
        }}
      >
        {error ? (
          <div role="alert" style={{ color: '#f85149', fontSize: 13, padding: 16 }}>{error}</div>
        ) : (
          <img
            key={url}
            src={url}
            alt={`Frame ${currentFrame}`}
            style={{ maxWidth: '100%', maxHeight: 480 }}
            onLoad={() => setLoading(false)}
            onLoadStart={() => setLoading(true)}
            onError={() => {
              setLoading(false)
              onError()
            }}
          />
        )}
      </div>

      <div
        style={{
          display: 'flex',
          justifyContent: 'center',
          gap: 12,
          marginBottom: 12,
        }}
      >
        <button
          onClick={() => setCurrentFrame(Math.max(0, currentFrame - 1))}
          disabled={currentFrame === 0}
          style={{
            background: '#21262d',
            border: '1px solid #30363d',
            borderRadius: 6,
            padding: '6px 16px',
            color: '#e1e4e8',
            cursor: currentFrame === 0 ? 'not-allowed' : 'pointer',
          }}
        >
          Prev
        </button>
        <input
          type="range"
          aria-label="Frame"
          min={0}
          max={totalFrames - 1}
          value={currentFrame}
          onChange={e => setCurrentFrame(Number(e.target.value))}
          style={{ flex: 1, maxWidth: 400 }}
        />
        <button
          onClick={() => setCurrentFrame(Math.min(totalFrames - 1, currentFrame + 1))}
          disabled={currentFrame >= totalFrames - 1}
          style={{
            background: '#21262d',
            border: '1px solid #30363d',
            borderRadius: 6,
            padding: '6px 16px',
            color: '#e1e4e8',
            cursor:
              currentFrame >= totalFrames - 1 ? 'not-allowed' : 'pointer',
          }}
        >
          Next
        </button>
      </div>

      <div style={{ fontSize: 12, color: '#8b949e', textAlign: 'center', marginBottom: 12 }}>
        {line}
        {loading && ' (loading...)'}
        {missing && <div role="alert" style={{ color: '#d29922', marginTop: 4 }}>{missing}</div>}
      </div>

      <div
        style={{
          display: 'flex',
          gap: 4,
          overflowX: 'auto',
          paddingBottom: 4,
        }}
      >
        {thumbs.map(idx => (
          <button
            key={idx}
            onClick={() => setCurrentFrame(idx)}
            aria-label={`Go to frame ${idx}`}
            aria-current={currentFrame === idx}
            style={{
              padding: 0,
              flexShrink: 0,
              background: '#0d1117',
              cursor: 'pointer',
              border:
                currentFrame === idx
                  ? '2px solid #58a6ff'
                  : '1px solid #30363d',
              borderRadius: 4,
              opacity: currentFrame === idx ? 1 : 0.7,
            }}
          >
            <img
              src={api.frameUrl(bagId, topic, idx, 120)}
              alt=""
              style={{ display: 'block', width: 80, height: 60, objectFit: 'contain' }}
            />
          </button>
        ))}
      </div>
    </div>
  )
}
