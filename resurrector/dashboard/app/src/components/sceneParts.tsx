// What the classic 3D scene and the notebook's scene cell both draw.

import { ReactNode, useEffect, useMemo, useRef } from 'react'
import { Canvas, useThree } from '@react-three/fiber'
import { OrbitControls, Grid, Html } from '@react-three/drei'
import * as THREE from 'three'
import { SceneMarker } from '../api'
import { drawPoints, FOV, posesCentroid } from './sceneMath'

/**
 * Whether Three.js can draw here, tried once on import: fiber's <Canvas>
 * fails after mounting, past every error boundary, and takes the page with it.
 *
 * It does what fiber will do. A context alone isn't enough: some software
 * renderers give one and fail when it is used.
 */
function detectWebGL(): boolean {
  if (typeof document === 'undefined') return false
  try {
    const canvas = document.createElement('canvas')
    if (!(canvas.getContext('webgl2') || canvas.getContext('webgl'))) return false
    const renderer = new THREE.WebGLRenderer({ canvas, antialias: false })
    renderer.setSize(1, 1, false)
    renderer.clear()
    renderer.dispose()
    return true
  } catch {
    return false
  }
}
export const WEBGL_AVAILABLE = detectWebGL()

const AXIS_LENGTH = 0.3 // meters

function Segment({ to, color }: { to: [number, number, number]; color: string }) {
  const geometry = useMemo(
    () => new THREE.BufferGeometry().setFromPoints([new THREE.Vector3(), new THREE.Vector3(...to)]), [])
  useEffect(() => () => geometry.dispose(), [geometry])
  return <line><primitive object={geometry} attach="geometry" /><lineBasicMaterial color={color} /></line>
}

export function Label({ at = [0, 0, 0], color = '#67e8f9', children }: {
  at?: [number, number, number]; color?: string; children: ReactNode
}) {
  return (
    <Html position={at} center>
      <div style={{
        color, fontSize: 11, fontWeight: 600, fontFamily: 'monospace', whiteSpace: 'nowrap', pointerEvents: 'none',
        background: 'rgba(0,0,0,0.85)', padding: '2px 6px', borderRadius: 3, border: '1px solid currentColor',
      }}>{children}</div>
    </Html>
  )
}

/** Its children where a frame was; without a pose, at the origin. */
export function InFrame({ pose, children }: { pose?: THREE.Matrix4; children: ReactNode }) {
  const [position, quaternion] = useMemo(() => {
    const at = new THREE.Vector3(), turn = new THREE.Quaternion()
    pose?.decompose(at, turn, new THREE.Vector3())
    return [at, turn]
  }, [pose])
  return <group position={position} quaternion={quaternion}>{children}</group>
}

/** Points in color by their height. */
export function PointCloud({ points }: { points: [number, number, number][] }) {
  const geometry = useMemo(() => {
    const colors = new Float32Array(points.length * 3)
    let zMin = Infinity, zMax = -Infinity
    for (const [, , z] of points) {
      if (z < zMin) zMin = z
      if (z > zMax) zMax = z
    }
    points.forEach(([, , z], i) => {
      const t = (z - zMin) / (zMax - zMin || 1)
      colors.set([Math.min(1, t * 1.2), 0.5 + t * 0.5, 1 - t], i * 3)
    })
    const geometry = new THREE.BufferGeometry()
    geometry.setAttribute('position', new THREE.BufferAttribute(new Float32Array(points.flat()), 3))
    geometry.setAttribute('color', new THREE.BufferAttribute(colors, 3))
    return geometry
  }, [points])
  useEffect(() => () => geometry.dispose(), [geometry])
  return <points geometry={geometry}><pointsMaterial size={0.025} vertexColors sizeAttenuation /></points>
}

/** The lines, triangles, cubes, ... that a marker's points make. */
export function PointShapes({ marker }: { marker: SceneMarker }) {
  const object = useMemo(() => drawPoints(marker), [marker])
  useEffect(() => () => { object.geometry.dispose(); (object.material as THREE.Material).dispose() }, [object])
  return <primitive object={object} />
}

// Moves with `at`, from where and as near as the user looks.
function Follow({ at }: { at: THREE.Vector3 | null }) {
  const { camera, controls } = useThree() as unknown as { camera: THREE.Camera; controls: { target: THREE.Vector3; update(): void } | null }
  useEffect(() => {
    if (!at || !controls) return
    camera.position.add(at).sub(controls.target)
    controls.target.copy(at)
    controls.update()
  }, [at?.x, at?.y, at?.z, camera, controls])   // eslint-disable-line react-hooks/exhaustive-deps
  return null
}

/** The canvas with the bag's frames in it, z up as in ROS, looking at `focus`
 * or else at the middle of the frames. */
export function Stage({ poses, focus, background, children }: {
  poses: Map<string, THREE.Matrix4>; focus?: THREE.Matrix4; background: string; children: ReactNode
}) {
  const at = useMemo(
    () => (focus ? new THREE.Vector3().setFromMatrixPosition(focus) : posesCentroid(poses)), [focus, poses])
  return (
    <Canvas
      camera={{ position: [3, -3, 3], up: [0, 0, 1], fov: FOV, near: 0.01, far: 1000 }}
      gl={{ antialias: true }}
    >
      <color attach="background" args={[background]} />
      <ambientLight intensity={0.5} />
      <directionalLight position={[5, -5, 10]} intensity={0.8} />
      <Grid
        rotation={[Math.PI / 2, 0, 0]}
        args={[20, 20]}
        cellColor="#30363d"
        sectionColor="#484f58"
        sectionSize={5}
        fadeDistance={30}
        infiniteGrid
      />
      {Array.from(poses.entries()).map(([frame, pose]) => (
        <InFrame key={frame} pose={pose}>
          <Segment to={[AXIS_LENGTH, 0, 0]} color="#ff5454" />
          <Segment to={[0, AXIS_LENGTH, 0]} color="#54ff54" />
          <Segment to={[0, 0, AXIS_LENGTH]} color="#5454ff" />
          <mesh><sphereGeometry args={[0.015, 12, 12]} /><meshBasicMaterial color="#e1e4e8" /></mesh>
          <Label at={[0, 0, 0.05]}>{frame}</Label>
        </InFrame>
      ))}
      {children}
      <OrbitControls makeDefault />
      <Follow at={at} />
    </Canvas>
  )
}
