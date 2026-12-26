import React, { useState } from 'react'
import { count, noMessages } from '../../lib/format'
import { seconds } from '../../components/sceneMath'
import SceneCanvas from './SceneCanvas'

// `scene` cell body — a live 3D render (point cloud + TF triads) sized to
// the cell, with a metadata caption. Uses the slim SceneCanvas (react-three-
// fiber) rather than the full classic SceneViewer chrome. Renders the scene
// at the bag's mid-time; drag to orbit.

export default function SceneCell({
  bagId, topic, empty, atSec, onRuntime,
}: {
  bagId?: number
  topic?: string
  empty: boolean
  atSec: number
  onRuntime?: (ms: number) => void
}) {
  const [stats, setStats] = useState<{ nPoints: number; nFrames: number; cloudSec?: number } | null>(null)

  if (bagId == null) return <div className="nb-cell-loading">No bag bound.</div>
  if (!topic) return <div className="nb-cell-loading">No point cloud topics on this bag.</div>
  if (empty) return <div className="nb-cell-loading">{noMessages(topic)}</div>

  const caption = [
    topic,
    stats ? count(stats.nPoints, 'pt') : null,
    stats?.cloudSec != null ? `recorded at ${seconds(stats.cloudSec)}` : null,
    stats && stats.nFrames ? `TF ${count(stats.nFrames, 'frame')}` : null,
  ].filter(Boolean).join(' · ')

  return (
    <div>
      <div className="nb-scene-box nb-scene-live">
        <SceneCanvas
          bagId={bagId}
          topic={topic}
          atSec={atSec}
          onRuntime={onRuntime}
          onStats={setStats}
        />
      </div>
      <div className="nb-scene-caption">[ {caption} · drag to orbit ]</div>
    </div>
  )
}
