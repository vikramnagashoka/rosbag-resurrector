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
import {
  cloudCount, drawPoints, framePose, markerNote, markersCenter, poseRobot, Poses, posesCentroid, posesThen, resolveFramePoses, rotation, sceneRoot,
  treeNote, unplaced,
} from './sceneMath'
import { SceneMarker, SceneTfTree, SceneTfEdge } from '../api'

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
    ignored: {}, failed: 0, left_out: [],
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
  return { time_ns: 0, edges, frames, roots: frames.filter(f => !children.has(f)), static_count: 0, dynamic_count: edges.length, ignored: {}, failed: 0, left_out: [] }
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
    expect(unplaced(poses, ['lidar', 'gps', 'gps', ''])).toBe(
      'No transform from map to gps, (no name) at this time: drawn at the origin.')
    expect(unplaced(poses, ['lidar', '/base'])).toBeNull()
    expect(unplaced(new Map(), ['lidar', 'lidar'])).toBeNull()
    expect(unplaced(new Map(), ['lidar', 'gps'])).toContain('lidar, gps')
  })

  it('has its frames named when nothing connects them', () => {
    const tree = treeOf(edge('map', 'base'), edge('world', 'arm'))
    expect(treeNote(tree, resolveFramePoses(tree))).toBe('Nothing connects world, arm to map: not drawn.')
    expect(treeNote(treeOf(edge('map', 'base')), poses)).toBeNull()
    expect(treeNote({ ...treeOf(), left_out: ['/robot1/tf', '/robot2/tf'] }, new Map())).toBe(
      '/robot1/tf, /robot2/tf left out: only /tf and /tf_static are read.')
    expect(treeNote({ ...treeOf(edge('map', 'base')), ignored: { odom: 1200, arm: 1 } }, poses)).toBe(
      '1,201 transforms to odom, arm left out: NaN or infinite numbers. The one before holds on.')
    expect(treeNote({ ...treeOf(edge('map', 'base')), failed: 1 }, poses)).toBe(
      '1 message with transforms damaged: only what could be read of it is used.')
    expect(treeNote({ ...treeOf(edge('map', 'base')), failed: 2 }, poses)).toContain('2 messages with transforms damaged: only what could be read of them')
  })

  it('is in the tree that the scene starts from', () => {
    // Would catch: the island drawn because its name sorts first, and the cloud
    // at its origin with "No transform to base" though /tf has map to base.
    const two = treeOf(edge('an_island', 'rock'), edge('map', 'odom'), edge('odom', 'base', [3, 0, 0]))
    expect(sceneRoot(two)).toBe('map')                     // the larger one
    expect(sceneRoot(two, ['rock', 'base'])).toBe('an_island')
    expect(sceneRoot(two, ['/base'])).toBe('map')
    expect(sceneRoot(two, ['nowhere', 'rock'])).toBe('an_island')
    expect(sceneRoot(treeOf(edge('b', 'c'), edge('a', 'd')))).toBe('b')
    expect(sceneRoot(treeOf(edge('a', 'b'), edge('b', 'a')), ['b'])).toBe('b')   // a circle has no top
    expect(sceneRoot(treeOf())).toBeUndefined()
    expect([...resolveFramePoses(two).keys()]).toEqual(['map', 'odom', 'base'])
  })

  describe('and was recorded at another time than the one shown', () => {
    const x = (poses: Poses, frame: string) => framePose(poses, frame)?.elements[12]
    const now = resolveFramePoses(treeOf(edge('map', 'base', [2.25, 0, 0]), edge('base', 'lidar')))

    it('is where its frame was then', () => {
      // Would catch: a wall 2.25 m behind where the robot saw it 4.5 s ago.
      const then = posesThen(now, { t_sec: 0, transforms: treeOf(edge('map', 'base', [0, 0, 0]), edge('base', 'lidar')) }, ['/lidar'])
      expect([x(then.poses, '/lidar'), x(now, 'lidar'), then.late]).toEqual([0, 2.25, null])
    })

    it('is where its frame was first seen, and said to be, when that was later', () => {
      const then = posesThen(now, { t_sec: 0.5, transforms: treeOf(edge('map', 'other')) }, ['lidar', 'gps'])
      expect(x(then.poses, 'lidar')).toBe(2.25)
      expect(then.late).toBe('No transform to lidar by 0.50 s, when this was recorded: drawn with a later one.')
      expect(posesThen(now, { t_sec: 0, transforms: null }, ['lidar'])).toEqual({ poses: now, late: null })
      expect(posesThen(now, null, [])).toEqual({ poses: now, late: null })
    })

    it('has a place though the scene has no transforms yet', () => {
      const then = posesThen(new Map(), { t_sec: 1, transforms: treeOf(edge('an_island', 'rock'), edge('map', 'lidar', [5, 0, 0])) }, ['lidar'])
      expect([x(then.poses, 'lidar'), then.late]).toEqual([5, null])
    })
  })
})

const KINDS = ['ARROW', 'CUBE', 'SPHERE', 'CYLINDER', 'LINE_STRIP', 'LINE_LIST', 'CUBE_LIST', 'SPHERE_LIST', 'POINTS',
  'TEXT_VIEW_FACING', 'MESH_RESOURCE', 'TRIANGLE_LIST', 'ARROW_STRIP']
function marker(type: number, more: Partial<SceneMarker> = {}): SceneMarker {
  return {
    frame_id: 'map', timestamp_ns: 0, ns: '', id: 0, type, type_name: KINDS[type] ?? `UNKNOWN_${type}`, action: 0, action_name: 'ADD',
    position: [0, 0, 0], orientation: [0, 0, 0, 1], scale: [0.1, 0.2, 0.4], color: [1, 0, 0, 1], lifetime_sec: 0, frame_locked: false,
    text: '', mesh_resource: '', mesh_use_embedded_materials: false, n_points: more.points?.length ?? 0, points: [], colors: [], ...more,
  }
}
const NOT = null as unknown as number   // what the API has for NaN
const ROW: [number, number, number][] = [[0, 0, 0], [1, 0, 0], [2, 0, 0], [3, 0, 0], [3, 1, 0], [3, 2, 0]]

describe('markers', () => {
  it('says which are not drawn, or not as they are', () => {
    expect(markerNote([marker(1), marker(9, { text: 'a', scale: [0, 0, 1] }), marker(4, { points: ROW, scale: [0, 0, 0] })])).toBeNull()
    expect(markerNote([])).toBeNull()
    expect(markerNote([marker(4, { n_points: 2 })])).toContain('point limit reached')
    expect(markerNote([
      marker(1), marker(10), marker(5), marker(8), marker(4, { points: ROW.slice(0, 1) }), marker(2, { position: [NOT, 0, 0] }),
      marker(3, { scale: [NOT, 1, 1] }), marker(1, { color: [1, 1, 1, 0] }), marker(8, { points: ROW, colors: ROW.map(() => [1, 1, 1, 0]) }),
      marker(1, { scale: [0, 0, 0] }), marker(11, { points: ROW, scale: [0, 0, 0] }), marker(99),
    ])).toBe('2 of 12 not drawn (LINE_LIST, POINTS): no points. 1 of 12 not drawn (LINE_STRIP): too few points. '
      + '2 of 12 not drawn (SPHERE, CYLINDER): NaN or infinite numbers. 2 of 12 not drawn (CUBE, POINTS): an alpha of 0. '
      + '2 of 12 not drawn (CUBE, TRIANGLE_LIST): a scale of 0. 1 of 12 not drawn (UNKNOWN_99): ROS has no such type. '
      + '1 of 12 drawn as an outline (MESH_RESOURCE).')
    // Colors of the points count, not the marker's own, which some leave at 0.
    expect(markerNote([marker(8, { points: ROW, color: [0, 0, 0, 0], colors: ROW.map(() => [1, 1, 1, 1]) })])).toBeNull()
    expect(markerNote([marker(8, { points: ROW, n_points: 20000 }), marker(6, { points: [[NOT, 0, 0], [1, 1, 1]] })])).toBe(
      '8 of 20,002 points drawn. 1 shape not drawn: NaN or infinite numbers.')
  })

  const xs = (type: number, points = ROW) => {
    const position = drawPoints(marker(type, { points })).geometry.getAttribute('position')
    return Array.from({ length: position.count }, (_, i) => position.getX(i) + 10 * position.getY(i))
  }
  it('are drawn as lines, triangles and dots of their points', () => {
    // Would catch: a line list drawn as one line, and a strip with gaps in it.
    expect(xs(4)).toEqual([0, 1, 1, 2, 2, 3, 3, 13, 13, 23])
    expect(xs(5)).toEqual([0, 1, 2, 3, 13, 23])
    expect(xs(8)).toEqual([0, 1, 2, 3, 13, 23])
    expect(xs(11)).toEqual([0, 1, 2, 3, 13, 23])
    expect(xs(5, ROW.slice(0, 5))).toEqual([0, 1, 2, 3])
    // A point that isn't a number takes only the shapes it is in with it.
    const gap = ROW.map((p, i) => (i === 2 ? [NOT, 0, 0] : p)) as typeof ROW
    expect(xs(4, gap)).toEqual([0, 1, 3, 13, 13, 23])
    expect(xs(11, gap)).toEqual([3, 13, 23])
    // Triangles are scaled; the points of lines aren't.
    expect(drawPoints(marker(11, { points: ROW })).scale.toArray()).toEqual([0.1, 0.2, 0.4])
    expect(drawPoints(marker(5, { points: ROW })).scale.toArray()).toEqual([1, 1, 1])
  })

  it('are cubes, balls and arrows at their points', () => {
    const boxes = (type: number, points = ROW) => {
      const mesh = drawPoints(marker(type, { points })) as THREE.InstancedMesh, at = new THREE.Matrix4()
      mesh.geometry.computeBoundingBox()
      return Array.from({ length: mesh.count }, (_, i) => {
        mesh.getMatrixAt(i, at)
        const { min, max } = mesh.geometry.boundingBox!.clone().applyMatrix4(at)
        return [min, max].flatMap(v => v.toArray().map(x => +x.toFixed(6) + 0))
      })
    }
    expect(boxes(6).slice(0, 2)).toEqual([[-0.05, -0.1, -0.2, 0.05, 0.1, 0.2], [0.95, -0.1, -0.2, 1.05, 0.1, 0.2]])
    expect([boxes(6).length, boxes(7).length, boxes(12).length]).toEqual([6, 6, 5])
    // An arrow goes from the first point to the second, as wide as scale.y.
    expect(boxes(0, [[1, 1, 0], [1, 1, 3]])).toEqual([[0.9, 0.9, 0, 1.1, 1.1, 3]])
    expect(boxes(12)[0]).toEqual([0, -0.1, -0.1, 1, 0.1, 0.1])
  })

  it('have the color of each point', () => {
    const colors = ROW.map((_, i) => [i / 8, 0, 0, 0.5] as [number, number, number, number])
    const reds = (type: number, more: Partial<SceneMarker>) => {
      const color = drawPoints(marker(type, { points: ROW, ...more })).geometry.getAttribute('color')
      return Array.from({ length: color.count }, (_, i) => color.getX(i) * 8 + color.getW(i))
    }
    expect(reds(8, { colors })).toEqual([0.5, 1.5, 2.5, 3.5, 4.5, 5.5])
    expect(reds(4, { colors })).toEqual([0.5, 1.5, 1.5, 2.5, 2.5, 3.5, 3.5, 4.5, 4.5, 5.5])
    expect(reds(12, { colors })).toEqual([0.5, 1.5, 2.5, 3.5, 4.5])
    expect(reds(6, {})).toEqual(Array(6).fill(9))
  })

  it('are looked at when nothing else is there', () => {
    const at = (...m: SceneMarker[]) => new THREE.Vector3().setFromMatrixPosition(markersCenter(m)!).toArray()
    expect(at(marker(1, { position: [60, 0, 0] }), marker(1, { position: [62, 2, 0] }))).toEqual([61, 1, 0])
    expect(at(marker(8, { position: [1, 0, 0], points: [[60, 0, 0]] }))).toEqual([61, 0, 0])
    expect(markersCenter([])).toBeUndefined()
  })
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

it('a thinned cloud says how many points were recorded', () => {
  // Would catch: "7,500 pts" for a cloud of 30,000.
  expect([cloudCount(7500, 30_000), cloudCount(30_000, 30_000), cloudCount(1, 1)])
    .toEqual(['7,500 of 30,000 pts', '30,000 pts', '1 pt'])
})
