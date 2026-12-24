import { useEffect, useState } from 'react'
import { api, type TransformPreviewRequest } from '../api'
import { useBagFile } from './bagFile'
import { type Line, resultLine } from './plotSeries'

// A series added in the Transform editor: what it's computed from, and the
// name it goes by.
export interface Derived {
  id: number
  label: string
  request: Omit<TransformPreviewRequest, 'max_points' | 'start_sec' | 'end_sec'>
}

// The derived series' lines for the window on screen. They are asked for
// again with every zoom, like the topic's own: a line drawn for the whole
// topic has only its highs and lows, which up close is another signal.
export function useDerived(
  derived: Derived[], range: { start: number; end: number } | null,
): { lines: Line[]; problems: string[] } {
  const file = useBagFile()
  const [state, setState] = useState<{ lines: Line[]; problems: string[] }>({ lines: [], problems: [] })
  useEffect(() => {
    if (derived.length === 0) {
      setState({ lines: [], problems: [] })
      return
    }
    let live = true
    Promise.all(derived.map(({ label, request }) =>
      api.previewTransform({ ...request, max_points: 2000, start_sec: range?.start, end_sec: range?.end })
        .then(
          r => ({ line: { ...resultLine(r), label }, problem: null }),
          e => ({ line: null, problem: `${label}: ${String(e?.message ?? e)}` }),
        ),
    )).then(all => {
      if (!live) return
      setState({
        lines: all.flatMap(r => r.line ?? []),
        problems: all.flatMap(r => r.problem ?? []),
      })
    })
    return () => { live = false }
  }, [derived, range, file])
  return state
}
