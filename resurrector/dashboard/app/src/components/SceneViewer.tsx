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
import { Canvas, useFrame } from '@react-three/fiber'
import { OrbitControls, Grid, Html } from '@react-three/drei'
import * as THREE from 'three'
import URDFLoader from 'urdf-loader'

/**
 * Synchronous Three.js WebGL availability check. Runs once on first import.
 *
 * @react-three/fiber's <Canvas> throws "Error creating WebGL context"
 * asynchronously when Three.js's WebGLRenderer can't initialize, and
 * the error bypasses React error boundaries (fiber v8 internal portal
 * quirk). The fix is to detect availability up-front and skip mounting
 * the Canvas entirely when it's not supported — the user sees a
 * friendly fallback instead of a blank page.
 *
 * We probe exactly what fiber will do later: instantiate a
 * THREE.WebGLRenderer. A naive `getContext('webgl')` check is not
 * sufficient — some headless / software-rasterizer environments
 * (e.g. SwiftShader) return a non-null GL context but fail at the
 * actual renderer setup, blanking the page anyway.
 *
 * Returns true if Three.js can actually create a renderer, false otherwise.
 */
function detectWebGL(): boolean {
  if (typeof document === 'undefined') return false  // SSR safety
  try {
    const c = document.createElement('canvas')
    c.width = 1; c.height = 1
    // Fast-path: bail if even a raw context fails to create. Some
    // privacy extensions, GPU driver issues, and locked-down corporate
    // browsers refuse all WebGL contexts.
    const gl = c.getContext('webgl2') || c.getContext('webgl')
    if (!gl) return false
    // Deeper check: can Three.js actually instantiate AND render with a
    // renderer? Construction alone passes in some software-rasterizer
    // headless environments (SwiftShader / ANGLE fallback) where actual
    // rendering then fails. Force a 1x1 clear() to exercise the GL
    // pipeline so we catch this failure mode synchronously instead of
    // having fiber blank the page later.
    const renderer = new THREE.WebGLRenderer({ canvas: c, antialias: false })
    renderer.setSize(1, 1, false)
    renderer.clear()
    renderer.dispose()
    return true
  } catch {
    return false
  }
}

const WEBGL_AVAILABLE = detectWebGL()

import {
  api,
  ApiError,
  SceneMarker,
  SceneTopics,
} from '../api'
import { count } from '../lib/format'
import { useFrameError } from '../lib/useFrameError'
import { useBagFile } from '../lib/bagFile'
import { useLatest } from '../lib/useLatest'
import { resolveFramePoses, posesCentroid } from './sceneMath'

interface Props {
  bagId: number
  bagDurationSec: number
  bagStartNs: number
}

const AXIS_LENGTH = 0.3 // meters — drawn for each frame's local x/y/z axes

// One frame's coordinate triad (red X / green Y / blue Z) + label.
function FrameTriad({
  pose, name,
}: { pose: THREE.Matrix4; name: string }) {
  const origin = useMemo(() => {
    const v = new THREE.Vector3()
    v.setFromMatrixPosition(pose)
    return v
  }, [pose])

  const axisEnds = useMemo(() => {
    const xLocal = new THREE.Vector3(AXIS_LENGTH, 0, 0).applyMatrix4(pose)
    const yLocal = new THREE.Vector3(0, AXIS_LENGTH, 0).applyMatrix4(pose)
    const zLocal = new THREE.Vector3(0, 0, AXIS_LENGTH).applyMatrix4(pose)
    return { x: xLocal, y: yLocal, z: zLocal }
  }, [pose])

  return (
    <group>
      <Line start={origin} end={axisEnds.x} color="#ff5454" />
      <Line start={origin} end={axisEnds.y} color="#54ff54" />
      <Line start={origin} end={axisEnds.z} color="#5454ff" />
      <mesh position={origin}>
        <sphereGeometry args={[0.015, 12, 12]} />
        <meshBasicMaterial color="#e1e4e8" />
      </mesh>
      <Html position={[origin.x, origin.y + 0.05, origin.z]} center>
        <div style={{
          color: '#67e8f9',
          fontSize: 11,
          fontWeight: 600,
          fontFamily: 'monospace',
          background: 'rgba(0,0,0,0.85)',
          padding: '2px 6px',
          borderRadius: 3,
          border: '1px solid rgba(103,232,249,0.5)',
          whiteSpace: 'nowrap',
          pointerEvents: 'none',
          textShadow: '0 0 4px rgba(0,0,0,0.9)',
        }}>{name}</div>
      </Html>
    </group>
  )
}

// Drei doesn't expose a simple <Line> for 3D segments out of the box in
// the 9.x line, so we render a thin BufferGeometry segment manually.
function Line({
  start, end, color,
}: { start: THREE.Vector3; end: THREE.Vector3; color: string }) {
  const ref = useRef<THREE.BufferGeometry>(null)
  useEffect(() => {
    if (!ref.current) return
    const positions = new Float32Array([
      start.x, start.y, start.z,
      end.x, end.y, end.z,
    ])
    ref.current.setAttribute(
      'position',
      new THREE.BufferAttribute(positions, 3),
    )
    ref.current.computeBoundingSphere()
  }, [start, end])

  return (
    <line>
      <bufferGeometry ref={ref} />
      <lineBasicMaterial color={color} linewidth={2} />
    </line>
  )
}

// Point cloud rendered as THREE.Points with z-color gradient.
function PointCloud({ points }: { points: [number, number, number][] }) {
  const geometry = useMemo(() => {
    const geom = new THREE.BufferGeometry()
    const positions = new Float32Array(points.length * 3)
    const colors = new Float32Array(points.length * 3)

    let zMin = Infinity, zMax = -Infinity
    for (const [, , z] of points) {
      if (z < zMin) zMin = z
      if (z > zMax) zMax = z
    }
    const zRange = zMax - zMin || 1

    for (let i = 0; i < points.length; i++) {
      const [x, y, z] = points[i]
      positions[i * 3] = x
      positions[i * 3 + 1] = y
      positions[i * 3 + 2] = z
      // Viridis-ish: blue (low Z) → cyan → green → yellow (high Z)
      const t = (z - zMin) / zRange
      colors[i * 3] = Math.max(0, Math.min(1, t * 1.2))            // R rises with t
      colors[i * 3 + 1] = Math.max(0, Math.min(1, 0.5 + t * 0.5))  // G high
      colors[i * 3 + 2] = Math.max(0, Math.min(1, 1.0 - t))         // B falls with t
    }

    geom.setAttribute('position', new THREE.BufferAttribute(positions, 3))
    geom.setAttribute('color', new THREE.BufferAttribute(colors, 3))
    return geom
  }, [points])

  return (
    <points geometry={geometry}>
      <pointsMaterial size={0.025} vertexColors sizeAttenuation />
    </points>
  )
}

// Render one marker as the appropriate Three.js primitive. v0.6.0 covers
// CUBE / SPHERE / CYLINDER / ARROW; LINE_STRIP / LINE_LIST / POINTS /
// MESH_RESOURCE / TEXT_VIEW_FACING / TRIANGLE_LIST are decoded but
// rendered as a wireframe placeholder so they're visible without being
// pretty. Frontend-only — no API surface depends on this.
function MarkerMesh({ marker }: { marker: SceneMarker }) {
  const position = marker.position
  const q = marker.orientation
  const scale = marker.scale
  const color = marker.color

  const quaternion = useMemo(
    () => new THREE.Quaternion(q[0], q[1], q[2], q[3]),
    [q],
  )

  // CUBE / CUBE_LIST — single cube at marker pose
  if (marker.type === 1 || marker.type === 6) {
    return (
      <mesh
        position={position}
        quaternion={quaternion}
        scale={scale}
      >
        <boxGeometry args={[1, 1, 1]} />
        <meshStandardMaterial color={new THREE.Color(color[0], color[1], color[2])} transparent opacity={color[3]} />
      </mesh>
    )
  }
  // SPHERE / SPHERE_LIST
  if (marker.type === 2 || marker.type === 7) {
    return (
      <mesh
        position={position}
        quaternion={quaternion}
        scale={scale}
      >
        <sphereGeometry args={[0.5, 16, 12]} />
        <meshStandardMaterial color={new THREE.Color(color[0], color[1], color[2])} transparent opacity={color[3]} />
      </mesh>
    )
  }
  // CYLINDER
  if (marker.type === 3) {
    return (
      <mesh
        position={position}
        quaternion={quaternion}
        scale={scale}
      >
        <cylinderGeometry args={[0.5, 0.5, 1, 16]} />
        <meshStandardMaterial color={new THREE.Color(color[0], color[1], color[2])} transparent opacity={color[3]} />
      </mesh>
    )
  }
  // ARROW — render as a tapered cylinder for now
  if (marker.type === 0) {
    return (
      <mesh
        position={position}
        quaternion={quaternion}
        scale={scale}
      >
        <coneGeometry args={[0.3, 1, 12]} />
        <meshStandardMaterial color={new THREE.Color(color[0], color[1], color[2])} transparent opacity={color[3]} />
      </mesh>
    )
  }
  // POINTS / LINE_STRIP / LINE_LIST / MESH_RESOURCE / TEXT_VIEW_FACING / TRIANGLE_LIST
  // — render a wireframe cube placeholder so the user sees something
  return (
    <mesh
      position={position}
      quaternion={quaternion}
      scale={scale}
    >
      <boxGeometry args={[1, 1, 1]} />
      <meshBasicMaterial color={new THREE.Color(color[0], color[1], color[2])} wireframe transparent opacity={color[3]} />
    </mesh>
  )
}

// URDF loader component — parses a URDF XML string with `urdf-loader`,
// applies optional joint angles, and adds the resulting THREE.Group to
// the scene. The loader walks `<link>` and `<visual>` children; built-in
// primitives (box / cylinder / sphere) render natively. Mesh-file
// references (`<mesh filename="package://…">`) require a working
// resolver — for v0.6.0 we punt on external meshes and only render
// primitive-shape URDFs cleanly. `onNote` hears how many meshes aren't
// drawn, or that the text isn't a URDF.
function UrdfModel({
  urdfXml, onNote, jointStates,
}: {
  urdfXml: string
  onNote: (note: string | null) => void
  jointStates?: Record<string, number>
}) {
  const groupRef = useRef<THREE.Group>(null)
  const robotRef = useRef<any>(null)

  useEffect(() => {
    if (!groupRef.current || !urdfXml) return
    const loader = new URDFLoader()
    let meshes = 0
    loader.loadMeshCb = (_path, _manager, done) => {
      meshes++
      // Returning an empty Object3D = "no mesh available, render nothing"
      done(new THREE.Object3D())
    }
    try {
      const root = new DOMParser().parseFromString(urdfXml, 'text/xml').documentElement
      if (root.nodeName !== 'robot') throw new Error('it isn\'t XML with a <robot> element.')
      const robot = loader.parse(urdfXml)
      robotRef.current = robot
      // Clear any previously-loaded robot
      while (groupRef.current.children.length) {
        groupRef.current.remove(groupRef.current.children[0])
      }
      groupRef.current.add(robot)
      onNote(meshes ? `${meshes} mesh${meshes === 1 ? " isn't" : "es aren't"} drawn: only boxes, cylinders and spheres are.` : null)
    } catch (e) {
      onNote(`This URDF can't be drawn: ${e instanceof Error ? e.message : e}`)
    }
  }, [urdfXml, onNote])

  // Apply joint states whenever they change
  useEffect(() => {
    const robot = robotRef.current
    if (!robot || !jointStates) return
    for (const [name, value] of Object.entries(jointStates)) {
      try {
        if (robot.joints && robot.joints[name]) {
          robot.joints[name].setJointValue(value)
        }
      } catch {
        // setJointValue can throw if the value is outside joint limits;
        // ignore — the next frame may have a valid value
      }
    }
  }, [jointStates])

  return <group ref={groupRef} />
}

// Tiny widget that auto-fits the OrbitControls target to the scene's
// bounding sphere on every TF tree change so the user doesn't have to
// hunt for the scene with the mouse.
function CameraAutoFit({ poses }: { poses: Map<string, THREE.Matrix4> }) {
  useFrame((state) => {
    const c = posesCentroid(poses)
    if (!c) return
    state.camera.lookAt(c.x, c.y, c.z)
  })
  return null
}

export default function SceneViewer({ bagId, bagDurationSec, bagStartNs }: Props) {
  const [topics, setTopics] = useState<SceneTopics | null>(null)
  const [selectedPointCloudTopic, setSelectedPointCloudTopic] = useState<string | null>(null)
  const [askedSec, setTimeOffsetSec] = useState<number>(bagDurationSec)
  const timeOffsetSec = Math.min(askedSec, bagDurationSec)   // the file can be a shorter one by now
  const [maxPoints, setMaxPoints] = useState<number>(5000)
  const [error, setError] = useState<string | null>(null)
  const [urdfXml, setUrdfXml] = useState<string | null>(null)
  const [urdfStatus, setUrdfStatus] = useState<string | null>(null)
  const [urdfNote, setUrdfNote] = useState<string | null>(null)
  const [selectedMarkerTopic, setSelectedMarkerTopic] = useState<string | null>(null)
  const [selectedCameraTopic, setSelectedCameraTopic] = useState<string | null>(null)

  const timeNs = useMemo(
    () => bagStartNs + Math.max(0, timeOffsetSec) * 1e9,
    [bagStartNs, timeOffsetSec],
  )

  // The first of each kind. After another scan of the bag, what was picked
  // stays, hidden parts too, unless it isn't there any more.
  const file = useBagFile()
  useEffect(() => {
    let live = true
    const again = topics !== null
    api.listSceneTopics(bagId).then(t => {
      if (!live) return
      const pick = (names: string[]) => (now: string | null) =>
        (again && (now === null || names.includes(now)) ? now : names[0] ?? null)
      setTopics(t)
      setError(null)
      setSelectedPointCloudTopic(pick(t.pointclouds))
      setSelectedMarkerTopic(pick(t.markers))
      setSelectedCameraTopic(pick(t.images))
    }).catch(e => {
      if (live) setError(e instanceof ApiError ? e.message : String(e))
    })
    return () => { live = false }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagId, file])

  // Each part loads by itself, so a topic that can't be shown says why and
  // the rest of the scene stays.
  const at = Math.round(timeNs)
  const tf = useLatest(() => api.getSceneTfTree(bagId, at), [bagId, at, file])
  const cloud = useLatest(selectedPointCloudTopic
    ? () => api.getScenePointCloud(bagId, selectedPointCloudTopic, { timeNs: at, maxPoints })
    : null, [bagId, selectedPointCloudTopic, at, maxPoints, file])
  const marked = useLatest(selectedMarkerTopic
    ? () => api.getSceneMarkers(bagId, selectedMarkerTopic, { timeNs: at })
    : null, [bagId, selectedMarkerTopic, at, file])
  const frame = useLatest(selectedCameraTopic
    ? () => api.getCameraFrameAt(bagId, selectedCameraTopic, at)
        .then(r => ({ url: api.frameUrl(bagId, selectedCameraTopic, r.frame_index, 320), dtNs: r.dt_ns }))
    : null, [bagId, selectedCameraTopic, at, file])
  const tree = tf.data
  const pointCloud = cloud.data
  const markers = marked.data
  const picture = useFrameError(frame.data?.url ?? '')
  const problems = [
    ['Transforms', tf.problem],
    [selectedPointCloudTopic, cloud.problem ?? pointCloud?.warning],
    [selectedMarkerTopic, marked.problem],
    [selectedCameraTopic, frame.problem ?? picture.error],
  ].filter(([, why]) => why)

  // Try once per bag to auto-load a URDF from /robot_description.
  // Soft-fail — most bags don't have one and that's fine.
  // What the user did about it stays: another one loaded, or none.
  const ownUrdf = useRef(false)
  useEffect(() => {
    let live = true
    api.getUrdfFromBag(bagId).then(r => [r.urdf, `auto-loaded from ${r.topic}`], e => (
      // 404: no /robot_description in this bag, which is most of them.
      [null, e instanceof ApiError && e.status === 404 ? null : `error: ${e?.message ?? e}`]
    )).then(([urdf, status]) => {
      if (!live || ownUrdf.current) return
      setUrdfXml(urdf)
      setUrdfStatus(status)
      setUrdfNote(null)
    })
    return () => { live = false }
  }, [bagId, file])

  // User-supplied URDF path (manual load)
  const loadUrdfByPath = async (path: string) => {
    ownUrdf.current = true
    setUrdfStatus('loading…')
    setUrdfNote(null)
    try {
      const r = await api.getUrdfByPath(path)
      setUrdfXml(r.urdf)
      setUrdfStatus(`loaded from ${r.path}`)
    } catch (e) {
      ownUrdf.current = false
      setUrdfStatus(`error: ${e instanceof ApiError ? e.message : String(e)}`)
      setUrdfXml(null)
    }
  }

  const poses = useMemo(() => tree ? resolveFramePoses(tree) : new Map(), [tree])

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
    topics.pointclouds.length === 0
  ) {
    return (
      <div style={{ color: '#8b949e', padding: 24, fontFamily: 'monospace' }}>
        No /tf, /tf_static, or PointCloud2 topics in this bag.
        <br />
        The 3D scene viewer needs at least one of these to render anything useful.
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
            step={0.05}
            value={timeOffsetSec}
            onChange={e => setTimeOffsetSec(Number(e.target.value))}
            style={{ width: 240 }}
          />
          <span style={{ fontFamily: 'monospace', minWidth: 60 }}>
            {timeOffsetSec.toFixed(2)}s
          </span>
        </label>
        {topics.pointclouds.length > 0 && (
          <label style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
            Cloud:
            <select
              value={selectedPointCloudTopic ?? ''}
              onChange={e =>
                setSelectedPointCloudTopic(e.target.value || null)
              }
              style={{ padding: 4, background: '#0d1117', color: '#e1e4e8', border: '1px solid #30363d' }}
            >
              <option value="">(none)</option>
              {topics.pointclouds.map(t => (
                <option key={t} value={t}>{t}</option>
              ))}
            </select>
            {selectedPointCloudTopic && (
              <button
                type="button"
                onClick={() => setSelectedPointCloudTopic(null)}
                title="Hide point cloud"
                style={{
                  padding: '2px 7px', background: '#21262d', color: '#e1e4e8',
                  border: '1px solid #30363d', borderRadius: 3, cursor: 'pointer',
                  fontSize: 11, fontFamily: 'monospace',
                }}
              >Hide</button>
            )}
          </label>
        )}
        {topics.images.length > 0 && (
          <label style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
            Camera:
            <select
              value={selectedCameraTopic ?? ''}
              onChange={e =>
                setSelectedCameraTopic(e.target.value || null)
              }
              style={{ padding: 4, background: '#0d1117', color: '#e1e4e8', border: '1px solid #30363d' }}
            >
              <option value="">(none)</option>
              {topics.images.map(t => (
                <option key={t} value={t}>{t}</option>
              ))}
            </select>
            {selectedCameraTopic && (
              <button
                type="button"
                onClick={() => setSelectedCameraTopic(null)}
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
              onChange={e =>
                setSelectedMarkerTopic(e.target.value || null)
              }
              style={{ padding: 4, background: '#0d1117', color: '#e1e4e8', border: '1px solid #30363d' }}
            >
              <option value="">(none)</option>
              {topics.markers.map(t => (
                <option key={t} value={t}>{t}</option>
              ))}
            </select>
            {selectedMarkerTopic && (
              <button
                type="button"
                onClick={() => setSelectedMarkerTopic(null)}
                title="Hide markers"
                style={{
                  padding: '2px 7px', background: '#21262d', color: '#e1e4e8',
                  border: '1px solid #30363d', borderRadius: 3, cursor: 'pointer',
                  fontSize: 11, fontFamily: 'monospace',
                }}
              >Hide</button>
            )}
            {markers && markers.n_markers > 0 && (
              <span style={{ color: '#8b949e', fontSize: 11 }}>
                {markers.n_markers} marker{markers.n_markers === 1 ? '' : 's'}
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
          display: 'flex', alignItems: 'center', gap: 8,
          fontSize: 12, color: '#e1e4e8',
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
            onClick={() => { ownUrdf.current = true; setUrdfXml(null); setUrdfStatus(null); setUrdfNote(null) }}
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
        <div key={what} role="alert" style={{ color: '#d29922', fontSize: 12, overflowWrap: 'anywhere' }}>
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
              {selectedCameraTopic} · Δt = {(frame.data.dtNs / 1e6).toFixed(1)} ms
            </div>
          </div>
        )}
        <Canvas
          camera={{ position: [3, 3, 3], fov: 50, near: 0.01, far: 1000 }}
          gl={{ antialias: true }}
        >
          <color attach="background" args={['#0d1117']} />
          <ambientLight intensity={0.5} />
          <directionalLight position={[5, 10, 5]} intensity={0.8} />
          <Grid
            args={[20, 20]}
            cellColor="#30363d"
            sectionColor="#484f58"
            sectionSize={5}
            fadeDistance={30}
            infiniteGrid
          />
          {tree && Array.from(poses.entries()).map(([frame, pose]) => (
            <FrameTriad key={frame} pose={pose} name={frame} />
          ))}
          {pointCloud && pointCloud.points.length > 0 && (
            <PointCloud points={pointCloud.points} />
          )}
          {urdfXml && <UrdfModel urdfXml={urdfXml} onNote={setUrdfNote} />}
          {markers && markers.markers.map((m, i) => (
            <MarkerMesh key={`${m.ns}-${m.id}-${i}`} marker={m} />
          ))}
          <OrbitControls makeDefault />
          <CameraAutoFit poses={poses} />
        </Canvas>
      </div>
    </div>
  )
}
