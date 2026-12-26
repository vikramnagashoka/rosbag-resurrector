import { useEffect, useMemo, useRef } from 'react'
import { api } from '../../api'
import { framePose, Poses, posesThen, resolveFramePoses, sceneRoot, treeNote, unplaced } from '../../components/sceneMath'
import { InFrame, PointCloud, Stage, WEBGL_AVAILABLE } from '../../components/sceneParts'
import { useBagFile } from '../../lib/bagFile'
import { useLatest } from '../../lib/useLatest'

// The notebook scene cell's render: a point cloud and the transforms at one
// time. The same drawing as the full SceneViewer, without its controls. One
// WebGL canvas per scene cell.

export interface SceneStats { nPoints: number; nRecorded: number; nFrames: number; cloudSec?: number }

export default function SceneCanvas({
  bagId, topic, atSec, maxPoints = 8000, onRuntime, onStats,
}: {
  bagId: number
  topic: string
  atSec: number
  maxPoints?: number
  onRuntime?: (ms: number) => void
  onStats?: (s: SceneStats) => void
}) {
  const file = useBagFile()
  const started = useRef(0)
  const tf = useLatest(() => { started.current = performance.now(); return api.getSceneTfTree(bagId, atSec) }, [bagId, atSec, file])
  const points = useLatest(() => api.getScenePointCloud(bagId, topic, { tSec: atSec, maxPoints }), [bagId, topic, atSec, maxPoints, file])
  const tree = tf.data
  const cloud = points.data
  const settled = !tf.loading && !points.loading && (tree !== null || cloud !== null)
  useEffect(() => {
    if (!settled) return
    onRuntime?.(performance.now() - started.current)
    onStats?.({ nPoints: cloud?.n_points ?? 0, nRecorded: cloud?.n_recorded ?? 0, nFrames: tree?.frames.length ?? 0, cloudSec: cloud?.t_sec })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [settled, tree, cloud])

  const frames = useMemo(() => (cloud ? [cloud.frame_id] : []), [cloud])
  const poses = useMemo<Poses>(() => (tree ? resolveFramePoses(tree, sceneRoot(tree, frames)) : new Map()), [tree, frames])
  const seen = useMemo(() => posesThen(poses, cloud, frames), [poses, cloud, frames])

  if (!WEBGL_AVAILABLE) {
    return <div className="nb-scene-label" style={{ margin: 'auto' }}>WebGL unavailable — 3D render disabled</div>
  }
  const pose = cloud ? framePose(seen.poses, cloud.frame_id) : undefined
  const cloudProblem = points.problem ?? cloud?.warning ?? (tree && cloud && (unplaced(seen.poses, frames) ?? seen.late))
  const tfProblem = tf.problem ?? (tree && treeNote(tree, poses))
  const problems = [cloudProblem && `${topic}: ${cloudProblem}`, tfProblem && `Transforms: ${tfProblem}`].filter(Boolean)
  // Nothing at all to draw: the reasons take the scene's place. Else they are over it.
  const why = problems.length > 0 && (
    <div className="nb-scene-problem" role="alert">{[...new Set(problems)].map(p => <div key={String(p)}>{p}</div>)}</div>
  )
  if (why && !cloud?.points.length && !tree?.frames.length) return why

  return (
    <>
    {why}
    <Stage poses={poses} focus={pose} background="#141821">
      {cloud && cloud.points.length > 0 && <InFrame pose={pose}><PointCloud points={cloud.points} /></InFrame>}
    </Stage>
    </>
  )
}
