// Unit tests for sceneMath.ts — the pure math + tree-walk helpers
// powering the 3D SceneViewer.
//
// These tests deliberately exercise rainy-day cases (cycles, dis-
// connected sub-trees, malformed inputs) because if the JS port of
// the TF-walk math diverges from the Python TFTree.chain() logic,
// the dashboard will silently render wrong poses.

import { describe, it, expect } from 'vitest'
import * as THREE from 'three'
import URDFLoader from 'urdf-loader'
import { apart, framePose, markerNote, poseRobot, posesCentroid, resolveFramePoses, rotation, unplaced } from './sceneMath'
import { SceneTfTree, SceneTfEdge } from '../api'

function edge(
  parent: string,
  child: string,
  t: [number, number, number] = [0, 0, 0],
  q: [number, number, number, number] = [0, 0, 0, 1],
  isStatic = false,
): SceneTfEdge {
  return {
    parent_frame: parent,
    child_frame: child,
    timestamp_ns: 0,
    translation: t,
    rotation: q,
    is_static: isStatic,
  }
}

function tree(roots: string[], frames: string[], edges: SceneTfEdge[]): SceneTfTree {
  return {
    time_ns: 0,
    edges,
    frames,
    roots,
    static_count: edges.filter(e => e.is_static).length,
    dynamic_count: edges.filter(e => !e.is_static).length,
  }
}

function approx(a: number, b: number, eps = 1e-9): boolean {
  return Math.abs(a - b) < eps
}

describe('rotation', () => {
  it('turns a marker without changing its size, whatever the length of its quaternion', () => {
    // Would catch: a 1x2x3 m cube with the orientation (0, 0, 1.4, 1.4) drawn 10.8x9.8x3.
    for (const q of [[0, 0, 1.4, 1.4], [0, 0, 0.1, 0.1], [0, 0, Math.SQRT1_2, Math.SQRT1_2]]) {
      const box = new THREE.Mesh(new THREE.BoxGeometry(1, 1, 1))
      box.scale.set(1, 2, 3)
      box.quaternion.copy(rotation(q))
      const size = new THREE.Box3().setFromObject(box).getSize(new THREE.Vector3())
      expect(size.toArray().map(x => +x.toFixed(6))).toEqual([2, 1, 3])
    }
  })

  it('is none for a message that sets no orientation', () => {
    expect(rotation([0, 0, 0, 0]).toArray()).toEqual([0, 0, 0, 1])
  })
})

describe('resolveFramePoses — happy path', () => {
  it('returns identity for the root', () => {
    const t = tree(['world'], ['world'], [])
    const poses = resolveFramePoses(t)
    expect(poses.size).toBe(1)
    const p = poses.get('world')!
    expect(p.equals(new THREE.Matrix4().identity())).toBe(true)
  })

  it('resolves a single child translation', () => {
    const t = tree(['world'], ['world', 'base'], [edge('world', 'base', [1, 2, 3])])
    const poses = resolveFramePoses(t)
    expect(poses.size).toBe(2)
    const p = poses.get('base')!
    expect(approx(p.elements[12], 1)).toBe(true)
    expect(approx(p.elements[13], 2)).toBe(true)
    expect(approx(p.elements[14], 3)).toBe(true)
  })

  it('composes a chain world→base→imu', () => {
    const t = tree(['world'], ['world', 'base', 'imu'], [
      edge('world', 'base', [1, 0, 0]),
      edge('base', 'imu', [0, 0.5, 0.1]),
    ])
    const poses = resolveFramePoses(t)
    const imu = poses.get('imu')!
    // Translation in world: (1, 0.5, 0.1)
    expect(approx(imu.elements[12], 1)).toBe(true)
    expect(approx(imu.elements[13], 0.5)).toBe(true)
    expect(approx(imu.elements[14], 0.1)).toBe(true)
  })

  it('handles sibling chains (one parent, two children)', () => {
    const t = tree(['world'], ['world', 'base', 'imu', 'cam'], [
      edge('world', 'base', [1, 0, 0]),
      edge('base', 'imu', [0, 0.5, 0]),
      edge('base', 'cam', [0.2, 0, 0.3]),
    ])
    const poses = resolveFramePoses(t)
    expect(poses.size).toBe(4)
    const cam = poses.get('cam')!
    // (1+0.2, 0+0, 0+0.3) = (1.2, 0, 0.3)
    expect(approx(cam.elements[12], 1.2)).toBe(true)
    expect(approx(cam.elements[14], 0.3)).toBe(true)
  })

  it('applies a 90° rotation about Z correctly', () => {
    const s = Math.sin(Math.PI / 4)
    const c = Math.cos(Math.PI / 4)
    const t = tree(['world'], ['world', 'rotated'], [
      edge('world', 'rotated', [0, 0, 0], [0, 0, s, c]),
    ])
    const poses = resolveFramePoses(t)
    const r = poses.get('rotated')!
    // Apply r to local x-axis (1, 0, 0). Should land at (0, 1, 0).
    const v = new THREE.Vector3(1, 0, 0).applyMatrix4(r)
    expect(approx(v.x, 0)).toBe(true)
    expect(approx(v.y, 1)).toBe(true)
    expect(approx(v.z, 0)).toBe(true)
  })
})

describe('resolveFramePoses — rainy day', () => {
  it('returns empty map for an empty tree', () => {
    const t = tree([], [], [])
    expect(resolveFramePoses(t).size).toBe(0)
  })

  it('returns empty map when frames list is undefined', () => {
    // Defensive — the API contract is non-null but if it somehow sneaks
    // through, we should not crash.
    const t = { ...tree(['x'], [], []), frames: undefined as unknown as string[] }
    expect(resolveFramePoses(t).size).toBe(0)
  })

  it('drops disconnected sub-trees (parent never reached from root)', () => {
    // a → b is connected; c → d is its own island (parent c has no edge in)
    const t = tree(['a'], ['a', 'b', 'c', 'd'], [
      edge('a', 'b', [1, 0, 0]),
      edge('c', 'd', [5, 0, 0]),
    ])
    const poses = resolveFramePoses(t)
    expect(poses.has('a')).toBe(true)
    expect(poses.has('b')).toBe(true)
    expect(poses.has('c')).toBe(false) // unreachable from root
    expect(poses.has('d')).toBe(false)
  })

  it('falls back to first frame when roots[] is empty', () => {
    const t = tree([], ['x', 'y'], [edge('x', 'y', [1, 0, 0])])
    const poses = resolveFramePoses(t)
    expect(poses.has('x')).toBe(true)
    expect(poses.has('y')).toBe(true)
  })

  it('does not infinite-loop on a cycle a→b→a', () => {
    // Cycle: a→b, b→a. The walk seeds "a" as identity, places "b" as
    // child of a, but then sees "a" already in out — never re-enters.
    // The safety counter caps total iterations; this should terminate.
    const t = tree(['a'], ['a', 'b'], [edge('a', 'b'), edge('b', 'a')])
    const start = Date.now()
    const poses = resolveFramePoses(t)
    const elapsed = Date.now() - start
    expect(elapsed).toBeLessThan(50) // should be near-instant
    expect(poses.has('a')).toBe(true)
    expect(poses.has('b')).toBe(true)
  })

  it('handles a deep linear chain (10 frames)', () => {
    const frames = Array.from({ length: 10 }, (_, i) => `f${i}`)
    const edges = frames.slice(1).map((child, i) => edge(frames[i], child, [1, 0, 0]))
    const t = tree(['f0'], frames, edges)
    const poses = resolveFramePoses(t)
    expect(poses.size).toBe(10)
    const last = poses.get('f9')!
    // 9 translation units of x = 9
    expect(approx(last.elements[12], 9)).toBe(true)
  })

  it('does not pollute output when the same edge appears twice', () => {
    // Duplicates can sneak in if the backend emits both /tf and /tf_static
    // for the same child. We pick the first that wins; subsequent ones
    // are no-ops (skipped because child already in out).
    const t = tree(['world'], ['world', 'base'], [
      edge('world', 'base', [1, 0, 0]),
      edge('world', 'base', [99, 0, 0]),
    ])
    const poses = resolveFramePoses(t)
    expect(approx(poses.get('base')!.elements[12], 1)).toBe(true)
  })

  it('normalizes a slightly drifted quaternion without producing NaN', () => {
    const t = tree(['world'], ['world', 'base'], [
      edge('world', 'base', [0, 0, 0], [0.001, 0, 0, 1.0]), // norm > 1
    ])
    const poses = resolveFramePoses(t)
    const m = poses.get('base')!
    for (const v of m.elements) {
      expect(Number.isFinite(v)).toBe(true)
    }
  })
})

describe('posesCentroid', () => {
  it('returns null for empty', () => {
    expect(posesCentroid(new Map())).toBeNull()
  })

  it('computes centroid of a few translations', () => {
    const m1 = new THREE.Matrix4().setPosition(1, 0, 0)
    const m2 = new THREE.Matrix4().setPosition(0, 2, 0)
    const m3 = new THREE.Matrix4().setPosition(0, 0, 3)
    const c = posesCentroid(new Map([['a', m1], ['b', m2], ['c', m3]]))!
    expect(approx(c.x, 1 / 3)).toBe(true)
    expect(approx(c.y, 2 / 3)).toBe(true)
    expect(approx(c.z, 1)).toBe(true)
  })

  it('handles a single pose', () => {
    const m = new THREE.Matrix4().setPosition(5, 6, 7)
    const c = posesCentroid(new Map([['only', m]]))!
    expect(approx(c.x, 5)).toBe(true)
    expect(approx(c.y, 6)).toBe(true)
    expect(approx(c.z, 7)).toBe(true)
  })
})

const treeOf = (...edges: SceneTfEdge[]): SceneTfTree => {
  const frames = [...new Set(edges.flatMap(e => [e.parent_frame, e.child_frame]))]
  const children = new Set(edges.map(e => e.child_frame))
  return { time_ns: 0, edges, frames, roots: frames.filter(f => !children.has(f)), static_count: 0, dynamic_count: edges.length }
}

describe('what has a frame of its own', () => {
  const poses = resolveFramePoses(treeOf(edge('map', 'base', [20, 0, 0]), edge('base', 'lidar', [0, 0, 1])))

  it('is where that frame was', () => {
    // Would catch: the lidar's points at the map's origin while the robot is 20 m away.
    const at = (frame: string) => new THREE.Vector3().setFromMatrixPosition(framePose(poses, frame)!).toArray()
    expect(at('lidar')).toEqual([20, 0, 1])
    expect(at('/lidar')).toEqual([20, 0, 1])
    expect(framePose(poses, 'gps')).toBeUndefined()
  })

  it('is said to be at the origin without a transform', () => {
    expect(unplaced(poses, ['lidar', 'gps', 'gps', ''])).toBe('No transform to gps, (no name) at this time: drawn at the origin.')
    expect(unplaced(poses, ['lidar', '/base'])).toBeNull()
    expect(unplaced(new Map(), ['lidar', 'lidar'])).toBeNull()
    expect(unplaced(new Map(), ['lidar', 'gps'])).toContain('lidar, gps')
  })

  it('has its frames named when nothing connects them', () => {
    const tree = treeOf(edge('map', 'base'), edge('world', 'arm'))
    expect(apart(tree, resolveFramePoses(tree))).toBe('Nothing connects world, arm to map: not drawn.')
    expect(apart(treeOf(edge('map', 'base')), poses)).toBeNull()
  })
})

it('says which markers are not drawn as they are', () => {
  const kinds = [[1, 'CUBE'], [5, 'LINE_LIST'], [8, 'POINTS'], [8, 'POINTS'], [10, 'MESH_RESOURCE']] as const
  const markers = kinds.map(([type, type_name]) => ({ type, type_name }))
  expect(markerNote(markers)).toBe(
    "3 of 5 not drawn (LINE_LIST, POINTS): their points aren't read. 1 of 5 drawn as an outline (MESH_RESOURCE).")
  expect(markerNote(markers.slice(0, 1))).toBeNull()
  expect(markerNote([])).toBeNull()
})

describe('a robot model', () => {
  const urdf = `<robot name="r"><link name="base"/><link name="arm"/><link name="tool"/>
    <joint name="a" type="revolute"><parent link="base"/><child link="arm"/><origin xyz="0 0 0.5"/><axis xyz="0 0 1"/></joint>
    <joint name="b" type="fixed"><parent link="arm"/><child link="tool"/><origin xyz="1 0 0"/></joint></robot>`
  const at = (robot: THREE.Object3D) => {
    robot.updateMatrixWorld(true)
    return ['base', 'arm', 'tool'].map(name => {
      const link = name === 'base' ? robot : robot.getObjectByName(name)!
      return new THREE.Vector3().setFromMatrixPosition(link.matrixWorld).toArray().map(v => +v.toFixed(6))
    })
  }

  it('has its links where the transforms have them', () => {
    // Would catch: a robot at the map's origin with every joint at zero.
    const robot = new URDFLoader().parse(urdf)
    const turned = [0, 0, Math.SQRT1_2, Math.SQRT1_2] as [number, number, number, number]
    poseRobot(robot, resolveFramePoses(treeOf(edge('map', 'base', [20, 0, 0]), edge('base', 'arm', [0, 0, 0.5], turned))))
    // No transform to the tool: it stays on the arm, which has turned to the left.
    expect(at(robot)).toEqual([[20, 0, 0], [20, 0, 0.5], [20, 1, 0.5]])
    // At a time without transforms it is as its file has it.
    poseRobot(robot, new Map())
    expect(at(robot)).toEqual([[0, 0, 0], [0, 0, 0.5], [1, 0, 0.5]])
  })
})
