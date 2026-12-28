import { useCallback, useEffect, useState } from 'react'
import { api, BridgePlayback } from '../api'
import { secDigits } from '../lib/format'

// What the running bridge is doing, for both Bridge pages. Asked from the
// bridge itself: playback also changes by itself (the end of the bag) and
// from the bridge's own viewer.

const PLAYBACK_POLL_MS = 1000

/** One line for people, in the words of the bridge's own viewer. */
export function playbackText(p: BridgePlayback): string {
  if (p.error) return p.error
  if (p.mode === 'live') {
    return p.waiting?.length ? `Live. Nobody publishes ${p.waiting.join(', ')} yet.` : 'Live'
  }
  const position = p.position_sec ?? 0
  const digits = secDigits(p.duration_sec ?? 0, 1)
  const at = `${position.toFixed(digits)} s of ${(p.duration_sec ?? 0).toFixed(digits)} s, ${p.speed}x`
  if (p.state === 'playing') return `Playing: ${at}`
  if (p.state === 'paused') return `Paused: ${at}`
  if (p.progress >= 1) return `At the end: ${at}. Play starts it again.`
  if (position > 0) return `Stopped: ${at}`
  return `Waiting at the start: ${at}. Press play.`
}

/** The bridge's status while `running`, and a function to ask again now. */
export function useBridgePlayback(running: boolean): [BridgePlayback | null, () => Promise<void>] {
  const [playback, setPlayback] = useState<BridgePlayback | null>(null)
  const refresh = useCallback(async () => {
    try {
      setPlayback(await api.bridgeProxy<BridgePlayback>('GET', 'api/status'))
    } catch {
      setPlayback(null) // the page's own status poll says why
    }
  }, [])
  useEffect(() => {
    if (!running) {
      setPlayback(null)
      return
    }
    refresh()
    const timer = setInterval(refresh, PLAYBACK_POLL_MS)
    return () => clearInterval(timer)
  }, [running, refresh])
  return [playback, refresh]
}
