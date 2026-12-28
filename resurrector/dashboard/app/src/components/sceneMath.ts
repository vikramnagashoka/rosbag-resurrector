// Pure math + tree-walk helpers for the 3D scene viewer.
//
// Lives in its own module so it can be unit-tested without spinning up
// React or Three.js, and so future scene sub-features (URDF, markers,
// camera overlay) can reuse the TF-pose composition without duplicating
// the walk.

import * as THREE from 'three'
import { SceneMarker, SceneRecorded, SceneTfTree } from '../api'
import { count, secText, whole } from '../lib/format'

/** Frame → where it is in the scene. The first is the frame the scene is drawn from. */
export type Poses = Map<string, THREE.Matrix4>

/** ROS 1 wrote some frame names with a slash in front. */
const otherName = (frame: string) => (frame.startsWith('/') ? frame.slice(1) : `/${frame}`)

/**
 * A recorded quaternion (x, y, z, w) as a rotation. Three.js scales and skews
 * what one of another length turns; all zeros, as a message that sets none
 * has, is no rotation.
 */
export function rotation(q: number[]): THREE.Quaternion {
  return new THREE.Quaternion(q[0], q[1], q[2], q[3]).normalize()
}

/** The frame at the top of the tree that has the first of `frames` that is in
 * one, of what there is to draw; else of the tree with the most frames. */
export function sceneRoot(tree: SceneTfTree, frames: string[] = []): string | undefined {
  const parent = new Map(tree.edges.map(e => [e.child_frame, e.parent_frame]))
  const top = (frame: string) => {
    for (const seen = new Set<string>(); parent.has(frame) && !seen.has(frame); frame = parent.get(frame)!) seen.add(frame)
    return frame
  }
  const known = new Map((tree.frames ?? []).map(f => [f, top(f)]))
  for (const f of frames) {
    const root = known.get(f) ?? known.get(otherName(f))
    if (root !== undefined) return root
  }
  const sizes = new Map<string, number>()
  for (const root of known.values()) sizes.set(root, (sizes.get(root) ?? 0) + 1)
  return [...sizes].reduce<[string, number] | undefined>((a, b) => (a && a[1] >= b[1] ? a : b), undefined)?.[0]
}

/**
 * Compute the 4x4 world-pose of every frame in the tree by walking
 * child→parent edges, starting from the root frame as the identity.
 *
 * Returns a Map<frame_name, THREE.Matrix4>. Frames that nothing connects
 * to the root aren't in it: they have no meaningful world pose.
 *
 * Cycle-safe: bounds the walk to ``frames.length + 4`` iterations.
 */
export function resolveFramePoses(tree: SceneTfTree, root = sceneRoot(tree)): Poses {
  const out: Poses = new Map()
  if (!tree.frames?.length || root === undefined) return out
  out.set(root, new THREE.Matrix4().identity())

  const safetyMax = tree.frames.length + 4
  let progress = true
  let iterations = 0
  while (progress && iterations < safetyMax) {
    progress = false
    iterations++
    for (const e of tree.edges) {
      if (out.has(e.child_frame)) continue
      const parentPose = out.get(e.parent_frame)
      if (!parentPose) continue

      // Edge transform: translation + quaternion (x, y, z, w)
      const edge = new THREE.Matrix4()
      edge.makeRotationFromQuaternion(rotation(e.rotation))
      edge.setPosition(e.translation[0], e.translation[1], e.translation[2])

      // Compose with parent's world pose
      const childPose = new THREE.Matrix4().multiplyMatrices(parentPose, edge)
      out.set(e.child_frame, childPose)
      progress = true
    }
  }
  return out
}

/** Where a frame was. */
export function framePose(poses: Poses, frame: string): THREE.Matrix4 | undefined {
  return poses.get(frame) ?? poses.get(otherName(frame))
}

const list = (names: string[]) => [...new Set(names)].map(n => n || '(no name)').join(', ')

/** Said of what is drawn at the origin because no transform leads to its
 * frame. A single frame in a bag without transforms has nothing to be off from. */
export function unplaced(poses: Poses, frames: string[]): string | null {
  const missing = frames.filter(f => !framePose(poses, f))
  if (!missing.length || (!poses.size && new Set(frames).size < 2)) return null
  const from = poses.size ? ` from ${[...poses.keys()][0]}` : ''
  return `No transform${from} to ${list(missing)} at this time: drawn at the origin.`
}

/**
 * Where the frames were when a cloud or marker was recorded, which is nearest
 * to the time the scene shows and can be seconds from it: a robot that drove
 * on since doesn't take the wall it saw along. `poses` are the scene's own; a
 * frame without a transform by then is where they have it, and `late` says so.
 */
export function posesThen(poses: Poses, recorded: SceneRecorded | null, frames: string[]): { poses: Poses; late: string | null } {
  const tree = recorded?.transforms
  if (!tree) return { poses, late: null }
  const [root = sceneRoot(tree, frames)] = poses.keys()
  const then = resolveFramePoses(tree, root)
  const late = frames.filter(f => framePose(poses, f) && !framePose(then, f))
  return {
    poses: new Map([...poses, ...then]),
    late: late.length ? `No transform to ${list(late)} by ${seconds(recorded.t_sec)}, when this was recorded: drawn with a later one.` : null,
  }
}

export const seconds = (t: number) => `${secText(t)} s`

/** Said of the frames that nothing connects to the one the scene starts from,
 * and of the transforms that place nothing. */
export function treeNote(tree: SceneTfTree, poses: Poses): string | null {
  const missing = tree.frames.filter(f => !poses.has(f)), bad = Object.entries(tree.ignored)
  return [
    missing.length && `Nothing connects ${list(missing)} to ${[...poses.keys()][0]}: not drawn.`,
    bad.length && `${count(bad.reduce((sum, [, n]) => sum + n, 0), 'transform')} to ${list(bad.map(([frame]) => frame))} left out: `
      + 'NaN or infinite numbers. The one before holds on.',
    tree.failed && `${count(tree.failed, 'message')} with transforms damaged: only what could be read of ${tree.failed === 1 ? 'it' : 'them'} is used.`,
    tree.left_out.length && `${list(tree.left_out)} left out: only /tf and /tf_static are read.`,
  ].filter(Boolean).join(' ') || null
}

/** Marker.type */
export const ARROW = 0, LINE_STRIP = 4, LINE_LIST = 5, CUBE_LIST = 6, SPHERE_LIST = 7, POINTS = 8
export const TEXT = 9, MESH = 10, TRIANGLE_LIST = 11, ARROW_STRIP = 12

/** What a marker's `points` make: how many each shape takes, and how many on the next one starts. */
const SHAPES: Record<number, [number, number]> = {
  [ARROW]: [2, 2], [LINE_STRIP]: [2, 1], [LINE_LIST]: [2, 2], [CUBE_LIST]: [1, 1], [SPHERE_LIST]: [1, 1],
  [POINTS]: [1, 1], [TRIANGLE_LIST]: [3, 3], [ARROW_STRIP]: [2, 1],
}
// "7,500 of 30,000 pts": a big cloud is drawn thinned.
export const cloudCount = (drawn: number, recorded: number) =>
  (drawn < recorded ? `${whole(drawn)} of ${count(recorded, 'pt')}` : count(drawn, 'pt'))

export const ofPoints = (m: SceneMarker) => m.type in SHAPES && (m.type !== ARROW || m.n_points > 0)

const finite = (numbers: number[]) => numbers.every(Number.isFinite)

/** Why a marker can't be seen, or null. */
export function whyNotDrawn(m: SceneMarker): string | null {
  if (m.type < 0 || m.type > ARROW_STRIP) return "ROS has no such type"
  if (!finite([...m.position, ...m.orientation, ...m.scale, ...m.color])) return 'NaN or infinite numbers'
  if (ofPoints(m) && m.n_points < SHAPES[m.type][0]) return m.n_points ? 'too few points' : 'no points'
  if (ofPoints(m) && !m.points.length) return 'point limit reached'
  if (!(m.colors.length ? m.colors.some(c => c[3] !== 0) : m.color[3])) return 'an alpha of 0'
  const sizes = m.scale.filter(Boolean).length
  if (m.type === POINTS || (ofPoints(m) && [ARROW, ARROW_STRIP].includes(m.type))) return sizes ? null : 'a scale of 0'
  return [LINE_STRIP, LINE_LIST, TEXT].includes(m.type) || sizes > 1 ? null : 'a scale of 0'
}

/** Each shape's points one after the other, and their colors. `left`: shapes with NaN or infinite numbers, which aren't here. */
function shapes(m: SceneMarker) {
  const [size, step] = SHAPES[m.type]
  const points: THREE.Vector3[] = [], colors: number[] = []
  let left = 0
  for (let i = 0; i + size <= m.points.length; i += step) {
    const its = m.points.slice(i, i + size)
    const paint = m.colors.length ? m.colors.slice(i, i + size) : its.map(() => m.color)
    if (![...its, ...paint].every(finite)) { left++; continue }
    points.push(...its.map(p => new THREE.Vector3(...p)))
    colors.push(...paint.flat())
  }
  return { points, colors, left }
}

export const FOV = 50 // degrees, of the scene's camera

/** What a marker's points make, to go into its pose. */
export function drawPoints(m: SceneMarker): THREE.Mesh | THREE.LineSegments | THREE.Points {
  const { points, colors } = shapes(m)
  const paint = { vertexColors: true, transparent: true }
  const geometry = new THREE.BufferGeometry().setFromPoints(points)
    .setAttribute('color', new THREE.Float32BufferAttribute(colors, 4))
  switch (m.type) {
    case LINE_STRIP: case LINE_LIST:
      return new THREE.LineSegments(geometry, new THREE.LineBasicMaterial(paint))
    case POINTS:   // Three.js sizes them as for a field of view of 90 degrees
      return new THREE.Points(geometry, new THREE.PointsMaterial(
        { ...paint, size: Math.max(...m.scale.slice(0, 2)) / Math.tan(FOV * Math.PI / 360) }))
    case TRIANGLE_LIST: {
      geometry.computeVertexNormals()
      const mesh = new THREE.Mesh(geometry, new THREE.MeshStandardMaterial({ ...paint, side: THREE.DoubleSide }))
      mesh.scale.set(...m.scale)
      return mesh
    }
  }
  const arrows = SHAPES[m.type][0] === 2
  const shape = arrows ? new THREE.ConeGeometry(0.5, 1, 12)
    : m.type === CUBE_LIST ? new THREE.BoxGeometry() : new THREE.SphereGeometry(0.5, 12, 8)
  const each = arrows ? points.length / 2 : points.length
  // Each arrow has the color of the point it starts from.
  shape.setAttribute('color', new THREE.InstancedBufferAttribute(
    new Float32Array(arrows ? colors.filter((_, i) => i % 8 < 4) : colors), 4))
  const mesh = new THREE.InstancedMesh(shape, new THREE.MeshStandardMaterial(paint), each)
  const size = new THREE.Vector3(...m.scale), turn = new THREE.Quaternion(), place = new THREE.Matrix4()
  for (let i = 0; i < each; i++) {
    if (arrows) {
      const along = points[2 * i + 1].clone().sub(points[2 * i]), width = m.scale[1] || m.scale[0]
      points[i] = points[2 * i].clone().addScaledVector(along, 0.5)
      size.set(width, along.length(), width)
      turn.setFromUnitVectors(new THREE.Vector3(0, 1, 0), along.normalize())
    }
    mesh.setMatrixAt(i, place.compose(points[i], turn, size))
  }
  return mesh
}

/** The middle of the markers, for a bag without transforms or clouds to look at. */
export function markersCenter(markers: SceneMarker[]): THREE.Matrix4 | undefined {
  if (!markers.length) return undefined
  const sum = new THREE.Vector3()
  for (const m of markers) {
    if (ofPoints(m)) sum.add((shapes(m).points[0] ?? new THREE.Vector3()).applyQuaternion(rotation(m.orientation)))
    sum.add(new THREE.Vector3(...m.position))
  }
  return new THREE.Matrix4().setPosition(sum.divideScalar(markers.length))
}

/** Said of the markers that aren't drawn, or not as they are. */
export function markerNote(markers: SceneMarker[]): string | null {
  const why = new Map<string, SceneMarker[]>()
  for (const m of markers) {
    const reason = whyNotDrawn(m)
    if (reason) {
      if (!why.has(reason)) why.set(reason, [])
      why.get(reason)!.push(m)
    }
  }
  const of = (some: SceneMarker[]) => `${some.length} of ${markers.length}`
  const drawn = markers.filter(m => !whyNotDrawn(m)), pointed = drawn.filter(ofPoints)
  const meshes = drawn.filter(m => m.type === MESH)
  const total = (of: (m: SceneMarker) => number) => pointed.reduce((n, m) => n + of(m), 0)
  const [recorded, here, left] = [total(m => m.n_points), total(m => m.points.length), total(m => shapes(m).left)]
  return [
    ...[...why].map(([reason, some]) => `${of(some)} not drawn (${list(some.map(m => m.type_name))}): ${reason}.`),
    here < recorded && `${here.toLocaleString('en-US')} of ${recorded.toLocaleString('en-US')} points drawn.`,
    left && `${count(left, 'shape')} not drawn: NaN or infinite numbers.`,
    meshes.length && `${of(meshes)} drawn as an outline (MESH_RESOURCE).`,
  ].filter(Boolean).join(' ') || null
}

/** Put a URDF's links where /tf had them. A joint between links that aren't
 * both there stays as its file has it. */
export function poseRobot(robot: THREE.Object3D, poses: Poses) {
  const scale = new THREE.Vector3()
  ;(framePose(poses, robot.name) ?? new THREE.Matrix4()).decompose(robot.position, robot.quaternion, scale)
  robot.traverse(joint => {
    if (!('isURDFJoint' in joint) || !joint.parent) return
    const link = joint.children.find(c => 'isURDFLink' in c)
    const from = framePose(poses, joint.parent.name), to = link && framePose(poses, link.name)
    const inFile = joint.userData.inFile ??= new THREE.Matrix4().compose(joint.position, joint.quaternion, joint.scale)
    ;(from && to ? from.clone().invert().multiply(to) : inFile).decompose(joint.position, joint.quaternion, scale)
  })
}

/**
 * Compute the centroid of a set of frame poses' translations. Used by
 * the camera to look at something when there is no point cloud to look at.
 *
 * Returns ``null`` if the input is empty.
 */
export function posesCentroid(
  poses: Poses,
): THREE.Vector3 | null {
  if (poses.size === 0) return null
  const sum = new THREE.Vector3(0, 0, 0)
  poses.forEach((m) => {
    sum.x += m.elements[12]
    sum.y += m.elements[13]
    sum.z += m.elements[14]
  })
  const n = poses.size
  return new THREE.Vector3(sum.x / n, sum.y / n, sum.z / n)
}
