import { useEffect, useState } from 'react'
import { api } from '../api'
import { useBagFile } from './bagFile'
import { fmtSec } from './format'

// "frame 10 / 59 at 77.80s": counted from 0, as .frame(N) and the notes about
// a damaged one are, with when it was recorded once the server has said so.
export function useFrameLine(bagId: number | undefined, topic: string | undefined, frame: number, lastFrame: number): string {
  const file = useBagFile()
  const [taken, setTaken] = useState<{ topic: string; frame: number; tSec: number } | null>(null)
  useEffect(() => {
    if (bagId == null || !topic) return
    let live = true
    // A slider passes many frames; ask about the one it rests on.
    const timer = window.setTimeout(() => {
      api.getCameraFrameTime(bagId, topic, frame)
        .then(r => { if (live) setTaken({ topic, frame, tSec: r.t_sec }) })
        .catch(() => { /* the number alone */ })
    }, 60)
    return () => { live = false; window.clearTimeout(timer) }
  }, [bagId, topic, frame, file])
  const at = taken?.topic === topic && taken?.frame === frame ? ` at ${fmtSec(taken.tSec)}` : ''
  return `frame ${frame} / ${lastFrame}${at}`
}
