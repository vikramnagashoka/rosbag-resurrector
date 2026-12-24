import { useEffect, useRef, useState } from 'react'
import { api, Bag, bagLabel, BridgeStatus } from '../api'
import { useCapability } from '../components/InstallBanner'
import { useBridgePlayback } from '../components/useBridgePlayback'
import { runWithToast, useErrorToast } from '../ErrorToast'

// What the two Bridge pages (classic and notebook) do; they differ in looks.

// Asked again while the page is open, so it notices a bridge that dies.
const STATUS_POLL_MS = 3000

export function useBridge() {
  const toast = useErrorToast()
  const [status, setStatus] = useState<BridgeStatus>({ running: false })
  const [mode, setMode] = useState<'playback' | 'live'>('playback')
  const [bags, setBags] = useState<Bag[]>([])
  const [bagPath, setBagPath] = useState('')
  const [topics, setTopics] = useState('')
  // As typed, so an emptied field stays empty; the server checks both.
  const [speed, setSpeed] = useState('1')
  const [port, setPort] = useState('9090')
  const [starting, setStarting] = useState(false)
  const liveCap = useCapability('bridge_live')
  const wasRunning = useRef(false)
  const stopping = useRef(false)   // by this page, whose toast says so
  const [playback, refreshPlayback] = useBridgePlayback(status.running)

  async function refresh() {
    const s = await runWithToast(toast, () => api.bridgeStatus())
    if (!s) return
    if (wasRunning.current && !s.running && !stopping.current) {
      toast.push('warn', s.exited ? `Bridge exited with code ${s.return_code ?? '?'}` : 'The bridge was stopped')
    }
    wasRunning.current = s.running
    setStatus(s)
  }

  useEffect(() => {
    refresh()
    // The path can be typed as well, so without the list the page still works.
    api.listBags().then(setBags, () => {})
    const timer = setInterval(refresh, STATUS_POLL_MS)
    return () => clearInterval(timer)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  async function start() {
    const names = topics.split(',').map(t => t.trim()).filter(Boolean)
    if (mode === 'playback' ? !bagPath.trim() : !names.length) {
      toast.push('error', mode === 'playback' ? 'Pick a bag or give its path' : 'At least one topic is required for live mode')
      return
    }
    setStarting(true)
    const r = await runWithToast(toast, () => api.startBridge({
      mode, port: Number(port),
      ...(mode === 'playback' ? { bag_path: bagPath.trim(), speed: Number(speed) } : { topics: names }),
    }), { errorPrefix: 'Start bridge' })
    if (r) {
      stopping.current = false
      toast.push('info', `Bridge started on port ${r.port}`)
    }
    await refresh()
    setStarting(false)
  }

  async function stop() {
    stopping.current = true
    const r = await runWithToast(toast, () => api.stopBridge())
    if (r?.stopped) toast.push('info', 'Bridge stopped')
    await refresh()
    if (!r) stopping.current = false
  }

  async function control(command: 'play' | 'pause') {
    const r = await runWithToast(
      toast, () => api.bridgeProxy('POST', `api/playback/${command}`), { errorPrefix: command })
    if (r) await refreshPlayback()
  }

  const chosen = bags.filter(b => b.path === bagPath.trim())
  const playing = status.bag ? bags.find(b => b.path === status.bag) ?? { path: status.bag } : null
  const liveBlocked = liveCap !== null && !liveCap.available
  return {
    status, playback, mode, setMode, topics, setTopics, speed, setSpeed, port, setPort,
    bags, chosen: chosen.map(b => b.id), bagPath, setBagPath,
    toggleBag: (bag: Bag) => setBagPath(p => (p.trim() === bag.path ? '' : bag.path)),
    playing: playing && bagLabel(playing),
    liveCap, liveBlocked, starting, startBlocked: mode === 'live' && liveBlocked, start, stop, control,
  }
}
