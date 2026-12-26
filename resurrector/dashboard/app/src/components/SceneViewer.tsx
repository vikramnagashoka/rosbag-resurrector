// 3D scene viewer (v0.6.0)
//
// Three.js / react-three-fiber renderer for the bag's TF tree and an
// optional PointCloud2 snapshot at a chosen timestamp. Replaces the
// Plotly 3D viewer that shipped in v0.5.0. Wires to the same backend
// scene endpoints — no API changes.
//
// Why Three.js: Plotly 3D worked for v0.5.0 but tops out around 10-25k
// points and can't load mesh / URDF assets. Three.js + react-three-fiber
// gives us actual scene-graph composition and is the foundation for
// URDF (A.2), markers (A.3), and camera-overlay (A.4) sub-features.

import { useEffect, useMemo, useRef, useState } from 'react'
import * as THREE from 'three'
import URDFLoader from 'urdf-loader'
import {
  api,
  ApiError,
  SceneMarker,
  SceneTopics,
} from '../api'
import { count, fmtSec, secText } from '../lib/format'
import { useFrameError } from '../lib/useFrameError'
import { useBagFile } from '../lib/bagFile'
import { useKept } from '../lib/useKept'
import { useLatest } from '../lib/useLatest'
import {
  ARROW, cloudCount, framePose, markerNote, markersCenter, MESH, ofPoints, Poses, poseRobot, posesThen, resolveFramePoses, rotation, sceneRoot, seconds,
  TEXT, treeNote, unplaced, whyNotDrawn,
} from './sceneMath'
import { InFrame, Label, PointCloud, PointShapes, Stage, WEBGL_AVAILABLE } from './sceneParts'

interface Props {
  bagId: number
  bagDurationSec: number
}

// One marker, in its frame.
function MarkerShape({ marker }: { marker: SceneMarker }) {
  const { type, position, scale, text } = marker
  const quaternion = useMemo(() => rotation(marker.orientation), [marker.orientation])
  const color = useMemo(() => new THREE.Color(...(marker.color.slice(0, 3) as [number, number, number])), [marker.color])
  if (type === TEXT) return <Label at={position} color={`#${color.getHexString()}`}>{text}</Label>
  if (ofPoints(marker)) return <group position={position} quaternion={quaternion}><PointShapes marker={marker} /></group>
  const material = type === MESH
    ? <meshBasicMaterial color={color} wireframe transparent opacity={marker.color[3]} />
    : <meshStandardMaterial color={color} transparent opacity={marker.color[3]} />
  return (
    <group position={position} quaternion={quaternion} scale={scale}>
      {type === ARROW && ( // from the position along x
        <mesh position={[0.5, 0, 0]} rotation={[0, 0, -Math.PI / 2]}><coneGeometry args={[0.5, 1, 12]} />{material}</mesh>
      )}
      {(type === 1 || type === MESH) && <mesh><boxGeometry args={[1, 1, 1]} />{material}</mesh>}
      {type === 2 && <mesh><sphereGeometry args={[0.5, 16, 12]} />{material}</mesh>}
      {type === 3 && ( // CYLINDER: along z; Three.js has them along y
        <mesh rotation={[Math.PI / 2, 0, 0]}><cylinderGeometry args={[0.5, 0.5, 1, 16]} />{material}</mesh>
      )}
    </group>
  )
}

// A robot from its URDF, with its links where /tf had them. Meshes in other
// files aren't loaded. `onNote` hears how many those are, that there's no
// transform to the robot, or that the text isn't a URDF.
function UrdfModel({ urdfXml, poses, onNote }: {
  urdfXml: string
  poses: Poses
  onNote: (note: string | null) => void
}) {
  const [robot, meshes, problem] = useMemo(() => {
    let meshes = 0
    try {
      const xml = new DOMParser().parseFromString(urdfXml, 'text/xml')
      if (xml.documentElement.nodeName !== 'robot') throw new Error('it isn\'t XML with a <robot> element.')
      const broken = xml.querySelector('parsererror div')
      if (broken) throw new Error(broken.textContent ?? '')
      const loader = new URDFLoader()
      loader.loadMeshCb = (_path, _manager, done) => { meshes++; done(new THREE.Object3D()) }
      return [loader.parse(urdfXml), meshes, null]
    } catch (e) {
      return [null, 0, `This URDF can't be drawn: ${e instanceof Error ? e.message : e}`]
    }
  }, [urdfXml])

  useEffect(() => {
    if (robot) poseRobot(robot, poses)
    onNote(problem ?? [
      meshes && `${meshes} mesh${meshes === 1 ? " isn't" : "es aren't"} drawn: only boxes, cylinders and spheres are.`,
      robot && unplaced(poses, [robot.name]),
    ].filter(Boolean).join(' '))
    return () => onNote(null)
  }, [robot, meshes, problem, poses, onNote])

  return robot && <primitive object={robot} />
}

type Picked = Record<'cloud' | 'markers' | 'camera', string | null>

export default function SceneViewer({ bagId, bagDurationSec }: Props) {
  const [topics, setTopics] = useState<SceneTopics | null>(null)
  // What's drawn: null hides that kind. Undefined until the topics are known.
  const [picked, setPicked] = useKept<Partial<Picked>>('scene.topics', {})
  const { cloud: selectedPointCloudTopic = null, markers: selectedMarkerTopic = null, camera: selectedCameraTopic = null } = picked
  const show = (kind: keyof Picked, topic: string | null) => setPicked(now => ({ ...now, [kind]: topic }))
  const [askedSec, setTimeOffsetSec] = useKept<number>('scene.sec', bagDurationSec)
  const timeOffsetSec = Math.max(0, Math.min(askedSec, bagDurationSec))   // the file can be a shorter one by now
  const [maxPoints, setMaxPoints] = useKept<number>('scene.points', 5000)
  const [error, setError] = useState<string | null>(null)
  const [urdfXml, setUrdfXml] = useState<string | null>(null)
  const [urdfStatus, setUrdfStatus] = useState<string | null>(null)
  const [urdfNote, setUrdfNote] = useState<string | null>(null)

  // The first of each kind that has messages. After another scan of the bag,
  // what was picked stays, hidden parts too, unless it isn't there any more.
  const file = useBagFile()
  useEffect(() => {
    let live = true
    api.listSceneTopics(bagId).then(t => {
      if (!live) return
      const pick = (names: string[], now: string | null | undefined) =>
        (now === null || (now && names.includes(now)) ? now : names.find(n => !t.silent.includes(n)) ?? null)
      setTopics(t)
      setError(null)
      setPicked(now => ({
        cloud: pick(t.pointclouds, now.cloud), markers: pick(t.markers, now.markers), camera: pick(t.images, now.camera),
      }))
    }).catch(e => {
      if (live) setError(e instanceof ApiError ? e.message : String(e))
    })
    return () => { live = false }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagId, file])

  // Each part loads by itself, so a topic that can't be shown says why and
  // the rest of the scene stays.
  const at = timeOffsetSec
  const tf = useLatest(() => api.getSceneTfTree(bagId, at), [bagId, at, file])
  const cloud = useLatest(selectedPointCloudTopic
    ? () => api.getScenePointCloud(bagId, selectedPointCloudTopic, { tSec: at, maxPoints })
    : null, [bagId, selectedPointCloudTopic, at, maxPoints, file])
  const marked = useLatest(selectedMarkerTopic
    ? () => api.getSceneMarkers(bagId, selectedMarkerTopic, { tSec: at, maxPoints })
    : null, [bagId, selectedMarkerTopic, at, maxPoints, file])
  const frame = useLatest(selectedCameraTopic
    ? () => api.getCameraFrameAt(bagId, selectedCameraTopic, at)
        .then(r => ({ url: api.frameUrl(bagId, selectedCameraTopic, r.frame_index, 320), dtNs: r.dt_ns }))
    : null, [bagId, selectedCameraTopic, at, file])
  const tree = tf.data
  const pointCloud = cloud.data
  // Not the ones that take another marker away.
  const markers = useMemo(() => (marked.data?.markers ?? []).filter(m => m.action < 2), [marked.data])
  const drawn = useMemo(() => markers.filter(m => !whyNotDrawn(m)), [markers])
  const notDrawn = useMemo(() => markerNote(markers), [markers])
  const picture = useFrameError(frame.data?.url ?? '')
  const poses = useMemo<Poses>(() => (tree
    ? resolveFramePoses(tree, sceneRoot(tree, [pointCloud?.frame_id ?? [], drawn.map(m => m.frame_id)].flat())) : new Map()),
  [tree, pointCloud, drawn])
  const seen = useMemo(() => posesThen(poses, pointCloud, pointCloud ? [pointCloud.frame_id] : []), [poses, pointCloud])
  // A marker that is locked to its frame moves along with it; the others stay where they were put.
  const put = useMemo(
    () => posesThen(poses, marked.data, drawn.filter(m => !m.frame_locked).map(m => m.frame_id)), [poses, marked.data, drawn])
  const poseOf = (m: SceneMarker) => framePose(m.frame_locked ? poses : put.poses, m.frame_id)
  const focus = useMemo(() => (pointCloud?.points.length ? framePose(seen.poses, pointCloud.frame_id)
    : poses.size ? undefined : markersCenter(drawn)), [poses, seen, pointCloud, drawn])
  const problems = [
    ['Transforms', tf.problem ?? (tree && treeNote(tree, poses))],
    [selectedPointCloudTopic, cloud.problem ?? pointCloud?.warning
      ?? (tree && pointCloud && (unplaced(seen.poses, [pointCloud.frame_id]) ?? seen.late))],
    [selectedMarkerTopic, marked.problem ?? marked.data?.warning],
    [selectedMarkerTopic, notDrawn],
    [selectedMarkerTopic, tree && unplaced(put.poses, drawn.map(m => m.frame_id))],
    [selectedMarkerTopic, tree && put.late],
    [selectedCameraTopic, frame.problem ?? picture.error],
  ].filter(([, why]) => why)

  // Try once per bag to auto-load a URDF from /robot_description.
  // Soft-fail — most bags don't have one and that's fine.
  // What the user did about it stays: another one loaded, or none.
  const [urdfPath, setUrdfPath] = useKept<string | null>('scene.urdf', null)
  const ownUrdf = useRef(false)
  useEffect(() => { if (urdfPath) loadUrdfByPath(urdfPath) }, [])   // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => {
    let live = true
    api.getUrdfFromBag(bagId).then(r => [r.urdf, `auto-loaded from ${r.topic}`], e => (
      // 404: no /robot_description in this bag, which is most of them.
      [null, e instanceof ApiError && e.status === 404 ? null : `error: ${e?.message ?? e}`]
    )).then(([urdf, status]) => {
      if (!live || ownUrdf.current) return
      setUrdfXml(urdf)
      setUrdfStatus(status)
    })
    return () => { live = false }
  }, [bagId, file])

  // User-supplied URDF path (manual load)
  const loadUrdfByPath = async (path: string) => {
    ownUrdf.current = true
    setUrdfStatus('loading…')
    try {
      const r = await api.getUrdfByPath(path)
      setUrdfXml(r.urdf)
      setUrdfStatus(`loaded from ${r.path}`)
      setUrdfPath(path)
    } catch (e) {
      ownUrdf.current = false
      setUrdfStatus(`error: ${e instanceof ApiError ? e.message : String(e)}`)
      setUrdfXml(null)
    }
  }

  // WebGL availability gate — must run BEFORE any <Canvas> mounts.
  // @react-three/fiber v8's WebGL error bypasses React error boundaries
  // (internal portal quirk), so synchronous detection up-front is the
  // only reliable way to avoid blanking the parent React tree.
  if (!WEBGL_AVAILABLE) {
    return (
      <div
        style={{
          padding: 'var(--space-5)',
          background: 'var(--color-bg-card)',
          border: '1px solid var(--color-border)',
          borderRadius: 'var(--radius-lg)',
          color: 'var(--color-text)',
          textAlign: 'center',
        }}
        role="alert"
      >
        <div style={{ fontSize: 'var(--text-xl)', fontWeight: 600, marginBottom: 'var(--space-2)' }}>
          3D scene viewer unavailable
        </div>
        <div
          style={{
            color: 'var(--color-text-secondary)',
            fontSize: 'var(--text-base)',
            maxWidth: 560,
            margin: '0 auto',
          }}
        >
          WebGL is not available in this browser. The 3D scene viewer needs it
          for rendering. Try enabling hardware acceleration, updating your GPU
          driver, or using a different browser. The other Explorer tabs still work.
        </div>
      </div>
    )
  }
  if (error) {
    return (
      <div style={{ color: '#f85149', padding: 24, fontFamily: 'monospace' }}>
        Scene viewer error: {error}
      </div>
    )
  }
  if (!topics) {
    return <div style={{ color: '#8b949e', padding: 24 }}>Loading scene topics…</div>
  }
  if (
    topics.tf.length === 0 &&
    topics.tf_static.length === 0 &&
    topics.pointclouds.length === 0 &&
    topics.markers.length === 0
  ) {
    return (
      <div style={{ color: '#8b949e', padding: 24, fontFamily: 'monospace' }}>
        No /tf, /tf_static, PointCloud2 or marker topics in this bag.
        <br />
        The 3D scene viewer needs at least one of these to render anything useful.
        {tree && treeNote(tree, poses) && <><br />{treeNote(tree, poses)}</>}
      </div>
    )
  }

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
      <div
        style={{
          display: 'flex', alignItems: 'center', gap: 16,
          fontSize: 12, color: '#e1e4e8', flexWrap: 'wrap',
        }}
      >
        <label style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
          Time:
          <input
            type="range"
            min={0}
            max={bagDurationSec}
            step={Math.min(0.05, bagDurationSec / 100) || 0.05}
            value={timeOffsetSec}
            onChange={e => setTimeOffsetSec(Number(e.target.value))}
            style={{ width: 240 }}
          />
          <span style={{ fontFamily: 'monospace', minWidth: 60 }}>
            {fmtSec(timeOffsetSec, bagDurationSec)}
          </span>
        </label>
        {topics.pointclouds.length > 0 && (
          <label style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
            Cloud:
            <select
              value={selectedPointCloudTopic ?? ''}
              onChange={e => show('cloud', e.target.value || null)}
              style={{ padding: 4, background: '#0d1117', color: '#e1e4e8', border: '1px solid #30363d' }}
            >
              <option value="">(none)</option>
              {topics.pointclouds.map(t => (
                <option key={t} value={t}>{t}{topics.silent.includes(t) && ' (no messages)'}</option>
              ))}
            </select>
            {selectedPointCloudTopic && (
              <button
                type="button"
                onClick={() => show('cloud', null)}
                title="Hide point cloud"
                style={{
                  padding: '2px 7px', background: '#21262d', color: '#e1e4e8',
                  border: '1px solid #30363d', borderRadius: 3, cursor: 'pointer',
                  fontSize: 11, fontFamily: 'monospace',
                }}
              >Hide</button>
            )}
            {pointCloud && (
              <span style={{ color: '#8b949e', fontSize: 11 }}>
                {cloudCount(pointCloud.n_points, pointCloud.n_recorded)}, recorded at {seconds(pointCloud.t_sec)}
              </span>
            )}
          </label>
        )}
        {topics.images.length > 0 && (
          <label style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
            Camera:
            <select
              value={selectedCameraTopic ?? ''}
              onChange={e => show('camera', e.target.value || null)}
              style={{ padding: 4, background: '#0d1117', color: '#e1e4e8', border: '1px solid #30363d' }}
            >
              <option value="">(none)</option>
              {topics.images.map(t => (
                <option key={t} value={t}>{t}{topics.silent.includes(t) && ' (no messages)'}</option>
              ))}
            </select>
            {selectedCameraTopic && (
              <button
                type="button"
                onClick={() => show('camera', null)}
                title="Hide camera overlay"
                style={{
                  padding: '2px 7px', background: '#21262d', color: '#e1e4e8',
                  border: '1px solid #30363d', borderRadius: 3, cursor: 'pointer',
                  fontSize: 11, fontFamily: 'monospace',
                }}
              >Hide</button>
            )}
          </label>
        )}
        {topics.markers.length > 0 && (
          <label style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
            Markers:
            <select
              value={selectedMarkerTopic ?? ''}
              onChange={e => show('markers', e.target.value || null)}
              style={{ padding: 4, background: '#0d1117', color: '#e1e4e8', border: '1px solid #30363d' }}
            >
              <option value="">(none)</option>
              {topics.markers.map(t => (
                <option key={t} value={t}>{t}{topics.silent.includes(t) && ' (no messages)'}</option>
              ))}
            </select>
            {selectedMarkerTopic && (
              <button
                type="button"
                onClick={() => show('markers', null)}
                title="Hide markers"
                style={{
                  padding: '2px 7px', background: '#21262d', color: '#e1e4e8',
                  border: '1px solid #30363d', borderRadius: 3, cursor: 'pointer',
                  fontSize: 11, fontFamily: 'monospace',
                }}
              >Hide</button>
            )}
            {marked.data && (
              <span style={{ color: '#8b949e', fontSize: 11 }}>
                {count(markers.length, 'marker')} in the message of {seconds(marked.data.t_sec)}
              </span>
            )}
          </label>
        )}
        <label style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
          Max points:
          <select
            value={maxPoints}
            onChange={e => setMaxPoints(Number(e.target.value))}
            style={{ padding: 4, background: '#0d1117', color: '#e1e4e8', border: '1px solid #30363d' }}
          >
            <option value={1000}>1k</option>
            <option value={5000}>5k</option>
            <option value={10000}>10k</option>
            <option value={25000}>25k</option>
            <option value={50000}>50k</option>
            <option value={100000}>100k</option>
          </select>
        </label>
        {tree && (
          <span style={{ color: '#8b949e' }}>
            {count(tree.frames.length, 'frame')} · {tree.dynamic_count} dynamic + {tree.static_count} static
          </span>
        )}
        {tf.loading && <span style={{ color: '#8b949e' }}>(loading…)</span>}
      </div>

      <div
        style={{
          display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap',
          fontSize: 12, color: '#e1e4e8', overflowWrap: 'anywhere',
        }}
      >
        <span style={{ color: '#8b949e' }}>URDF:</span>
        <input
          type="text"
          placeholder="/path/to/robot.urdf (optional — auto-loads from /robot_description if present)"
          onKeyDown={e => {
            if (e.key === 'Enter') {
              const v = (e.target as HTMLInputElement).value.trim()
              if (v) loadUrdfByPath(v)
            }
          }}
          style={{
            flex: 1, padding: 4, background: '#0d1117',
            color: '#e1e4e8', border: '1px solid #30363d', borderRadius: 4,
            fontFamily: 'monospace', fontSize: 12,
          }}
        />
        {urdfXml && (
          <button
            onClick={() => { ownUrdf.current = true; setUrdfXml(null); setUrdfStatus(null) }}
            style={{
              padding: '4px 10px', background: '#21262d', color: '#e1e4e8',
              border: '1px solid #30363d', borderRadius: 4, cursor: 'pointer',
              fontSize: 12,
            }}
          >Hide URDF</button>
        )}
        {urdfStatus && (
          <span style={{ color: urdfStatus.startsWith('error') ? '#f85149' : '#8b949e', fontSize: 11 }}>
            {urdfStatus}
          </span>
        )}
        {urdfNote && <span role="alert" style={{ color: '#d29922', fontSize: 11 }}>{urdfNote}</span>}
      </div>
      {problems.map(([what, why]) => (
        <div key={`${what} ${why}`} role="alert" style={{ color: '#d29922', fontSize: 12, overflowWrap: 'anywhere' }}>
          {what}: {why}
        </div>
      ))}
      <div
        style={{
          width: '100%', height: 600, background: '#0d1117',
          borderRadius: 6, position: 'relative',
        }}
      >
        {frame.data && !picture.error && (
          <div
            style={{
              position: 'absolute', bottom: 12, right: 12, zIndex: 5,
              background: 'rgba(13,17,23,0.85)',
              border: '1px solid #30363d', borderRadius: 4,
              padding: 4, pointerEvents: 'none',
            }}
          >
            <img
              src={frame.data.url}
              onError={picture.onError}
              alt="camera frame"
              style={{
                display: 'block', maxWidth: 320, maxHeight: 240,
                borderRadius: 2,
              }}
            />
            <div style={{
              fontSize: 10, color: '#8b949e', fontFamily: 'monospace',
              marginTop: 2, textAlign: 'right',
            }}>
              {selectedCameraTopic} · Δt = {secText(frame.data.dtNs / 1e6, 1)} ms
            </div>
          </div>
        )}
        <Stage
          poses={poses}
          focus={focus}
          background="#0d1117"
        >
          {pointCloud && pointCloud.points.length > 0 && (
            <InFrame pose={framePose(seen.poses, pointCloud.frame_id)}><PointCloud points={pointCloud.points} /></InFrame>
          )}
          {urdfXml && <UrdfModel urdfXml={urdfXml} poses={poses} onNote={setUrdfNote} />}
          {drawn.map((m, i) => (
            <InFrame key={`${m.ns}-${m.id}-${i}`} pose={poseOf(m)}><MarkerShape marker={m} /></InFrame>
          ))}
        </Stage>
      </div>
    </div>
  )
}
