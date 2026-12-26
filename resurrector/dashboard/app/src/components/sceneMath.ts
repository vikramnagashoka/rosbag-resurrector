// Pure math + tree-walk helpers for the 3D scene viewer.
//
// Lives in its own module so it can be unit-tested without spinning up
// React or Three.js, and so future scene sub-features (URDF, markers,
// camera overlay) can reuse the TF-pose composition without duplicating
// the walk.

import * as THREE from 'three'
import { SceneTfTree } from '../api'

/**
 * A recorded quaternion (x, y, z, w) as a rotation. Three.js scales and skews
 * what one of another length turns; all zeros, as a message that sets none
 * has, is no rotation.
 */
export function rotation(q: number[]): THREE.Quaternion {
  return new THREE.Quaternion(q[0], q[1], q[2], q[3]).normalize()
}

/**
 * Compute the 4x4 world-pose of every frame in the tree by walking
 * child→parent edges, starting from the root frame as the identity.
 *
 * Returns a Map<frame_name, THREE.Matrix4>. Disconnected sub-trees
 * (frames whose parent isn't reachable from a root) are silently
 * dropped — they have no meaningful world pose.
 *
 * Cycle-safe: bounds the walk to ``frames.length + 4`` iterations.
 */
export function resolveFramePoses(tree: SceneTfTree): Map<string, THREE.Matrix4> {
  const out = new Map<string, THREE.Matrix4>()
  if (!tree.frames || tree.frames.length === 0) return out

  // Pick a root: prefer the first declared root; fall back to the first
  // frame name (e.g. when roots[] is empty due to disconnected sub-trees).
  const root = tree.roots?.[0] || tree.frames[0]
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

/** Where a frame was. ROS 1 wrote some names with a slash in front. */
export function framePose(poses: Map<string, THREE.Matrix4>, frame: string): THREE.Matrix4 | undefined {
  return poses.get(frame) ?? poses.get(frame.startsWith('/') ? frame.slice(1) : `/${frame}`)
}

const list = (names: string[]) => [...new Set(names)].map(n => n || '(no name)').join(', ')

/** Said of what is drawn at the origin because no transform leads to its
 * frame. A single frame in a bag without transforms has nothing to be off from. */
export function unplaced(poses: Map<string, THREE.Matrix4>, frames: string[]): string | null {
  const missing = frames.filter(f => !framePose(poses, f))
  if (!missing.length || (!poses.size && new Set(frames).size < 2)) return null
  return `No transform to ${list(missing)} at this time: drawn at the origin.`
}

/** Said of the frames that nothing connects to the one the scene starts from. */
export function apart(tree: SceneTfTree, poses: Map<string, THREE.Matrix4>): string | null {
  const missing = tree.frames.filter(f => !poses.has(f))
  return missing.length ? `Nothing connects ${list(missing)} to ${[...poses.keys()][0]}: not drawn.` : null
}

/** Marker.type: ones with a drawing of their own, and those made of `points`. */
export const TEXT = 9
export const MESH = 10
const OF_POINTS = [4, 5, 6, 7, 8, 11, 12]

/** Said of the markers that aren't drawn as they are. */
export function markerNote(markers: { type: number; type_name: string }[]): string | null {
  const points = markers.filter(m => OF_POINTS.includes(m.type))
  const meshes = markers.filter(m => m.type === MESH)
  return [
    points.length && `${points.length} of ${markers.length} not drawn (${list(points.map(m => m.type_name))}): their points aren't read.`,
    meshes.length && `${meshes.length} of ${markers.length} drawn as an outline (MESH_RESOURCE).`,
  ].filter(Boolean).join(' ') || null
}

/** Put a URDF's links where /tf had them. A joint between links that aren't
 * both there stays as its file has it. */
export function poseRobot(robot: THREE.Object3D, poses: Map<string, THREE.Matrix4>) {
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
  poses: Map<string, THREE.Matrix4>,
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
