// What the classic Search page and the notebook's search cell both say about
// frame search results.

import { useEffect, useState } from 'react'
import { secText } from './format'

export const FIRST_SEARCH_NOTE = 'The first search takes a few seconds longer: it loads the CLIP model.'

// Seconds from the start of the bag, as the plots and `resurrector trim` count.
export function secondsText(sec: number, digits = 2): string {
  return `${secText(sec, digits)} s`
}

// The recorded time, for a tooltip.
export function recordedText(epochSec: number): string {
  return `Recorded ${new Date(epochSec * 1000).toISOString().replace('T', ' ').replace('Z', ' UTC')}`
}

export function matchCount(shown: number, total: number, noun: 'frame' | 'clip'): string {
  const matching = `${total.toLocaleString('en-US')} matching ${noun}${total === 1 ? '' : 's'}`
  return shown < total ? `Showing the best ${shown} of ${matching}` : matching
}

// Opens the frame in the Explorer. `frame` counts from 0.
export function frameLink(bagId: number, topic: string, frame: number): string {
  return `/classic/bag/${bagId}?${new URLSearchParams({ topic, frame: String(frame) })}`
}

// True once `loading` has lasted longer than a search with the model in memory.
export function useSlow(loading: boolean, ms = 800): boolean {
  const [slow, setSlow] = useState(false)
  useEffect(() => {
    setSlow(false)
    if (!loading) return
    const timer = window.setTimeout(() => setSlow(true), ms)
    return () => window.clearTimeout(timer)
  }, [loading, ms])
  return slow
}
