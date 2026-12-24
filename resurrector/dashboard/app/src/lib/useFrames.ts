import { useEffect, useState } from 'react'
import { api } from '../api'
import { useBagFile } from './bagFile'

// How many frames of a camera can be shown, and what to say when that isn't
// all of them: those in damaged parts of a bag have no number.
export function useFrames(
  bagId: number | undefined, topic: string | undefined, recorded: number,
): { frames: number; missing: string | null } {
  const file = useBagFile()
  const [read, setRead] = useState<{ bagId: number; topic: string; file: string; frames: number } | null>(null)
  useEffect(() => {
    if (bagId == null || !topic || !recorded) return
    let live = true
    api.getCameraFrameTime(bagId, topic, 0)
      .then(r => { if (live) setRead({ bagId, topic, file, frames: r.frames }) })
      .catch(() => { /* the frame itself says what's wrong */ })
    return () => { live = false }
  }, [bagId, topic, recorded, file])
  const frames = read && read.bagId === bagId && read.topic === topic && read.file === file ? read.frames : recorded
  const lost = recorded - frames
  return {
    frames,
    missing: lost > 0
      ? `${lost.toLocaleString('en-US')} of the ${recorded.toLocaleString('en-US')} frames can’t be shown: they are in damaged parts of the bag.`
      : null,
  }
}
