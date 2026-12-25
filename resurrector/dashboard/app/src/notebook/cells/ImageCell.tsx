import React, { useEffect, useState } from 'react'
import { api } from '../../api'
import { useBagFile } from '../../lib/bagFile'
import { noMessages } from '../../lib/format'
import { useFrameError } from '../../lib/useFrameError'
import { useFrameLine } from '../../lib/useFrameLine'
import { useFrames } from '../../lib/useFrames'

// `image` cell body: a camera-frame viewer with a scrubber over the topic's
// frames. On shared time it shows the frame recorded nearest the linked
// cursor: a camera that starts late, or drops frames, isn't spread evenly
// over the bag.

export default function ImageCell({
  bagId, topic, frameCount, frame, cursor, following, onSetFrame,
}: {
  bagId?: number
  topic?: string
  frameCount: number
  frame: number
  cursor?: number | null   // seconds from the bag's start
  following?: boolean      // linked to the shared cursor (vs own-time slider)
  onSetFrame: (n: number) => void
}) {
  const file = useBagFile()
  const target = following && cursor != null ? cursor : null
  const [atCursor, setAtCursor] = useState<{ topic: string; frame: number } | null>(null)
  useEffect(() => {
    if (bagId == null || !topic || target === null) return
    let cancelled = false
    // The cursor moves with the mouse; ask once it rests for a moment.
    const timer = window.setTimeout(() => {
      api.getCameraFrameAtSec(bagId, topic, target)
        .then(r => { if (!cancelled) setAtCursor({ topic, frame: r.frame_index }) })
        .catch(() => { /* keep the frame that's there */ })
    }, 60)
    return () => { cancelled = true; window.clearTimeout(timer) }
  }, [bagId, topic, target, file])

  const { frames, missing } = useFrames(bagId, topic, frameCount)
  const maxIdx = Math.max(0, frames - 1)
  const followed = target !== null && atCursor?.topic === topic ? atCursor : null
  const idx = Math.min(followed ? followed.frame : frame, maxIdx)
  const src = bagId == null || !topic ? '' : api.frameUrl(bagId, topic, idx, 480)
  const { error, onError } = useFrameError(src)
  const line = useFrameLine(bagId, frameCount ? topic : undefined, idx, maxIdx)

  if (bagId == null || !topic) return <div className="nb-cell-loading">No image topic on this bag.</div>
  if (frameCount === 0) return <div className="nb-cell-loading">{noMessages(topic)}</div>

  return (
    <div>
      <div className="nb-image-frame">
        {error
          ? <span className="nb-image-placeholder" role="alert">{error}</span>
          : <img src={src} alt={`${topic} frame ${idx}`} onError={onError} />}
      </div>
      <div className="nb-image-controls">
        <input
          className="nb-image-range"
          type="range"
          min={0}
          max={maxIdx}
          value={idx}
          disabled={target !== null}
          onChange={e => onSetFrame(Number(e.target.value))}
          aria-label="Frame scrubber"
        />
        <span className="nb-image-count">
          {target !== null
            ? <span className="nb-image-follow">↳ following linked cursor{followed && `: ${line}`}</span>
            : line}
        </span>
      </div>
      {missing && <div className="nb-plot-note" role="alert">{missing}</div>}
    </div>
  )
}
