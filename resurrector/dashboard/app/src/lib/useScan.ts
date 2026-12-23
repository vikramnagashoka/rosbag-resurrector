import { useCallback, useEffect, useRef, useState } from 'react'
import { api, ScanError, ScanJob } from '../api'
import { scanLine } from './scanSummary'

const POLL_MS = 400

// A folder scan as both Library pages run it: a job on the server that says
// which bag it's on and stops when told to. It goes on when the page is left,
// and the page picks it up again when it's back.
export function useScan(onDone: () => unknown) {
  const [job, setJob] = useState<ScanJob | null>(null)   // the one running
  const [starting, setStarting] = useState(false)
  const [stopping, setStopping] = useState(false)
  // What the last scan did, and the bags it couldn't read.
  const [line, setLine] = useState<string | null>(null)
  const [errors, setErrors] = useState<ScanError[]>([])
  const done = useRef(onDone)
  done.current = onDone
  const live = useRef(true)

  const follow = useCallback(async (id: string, path: string) => {
    while (live.current) {
      const now = await api.getScanJob(id)
      if (!live.current) return
      if (now.status === 'queued' || now.status === 'running') {
        setJob(now)
        await new Promise(r => setTimeout(r, POLL_MS))
        continue
      }
      if (now.status === 'failed') setLine(`Scan failed: ${now.error}`)
      else {
        setLine(scanLine(path, now.result ?? { scanned: 0, indexed: 0, errors: [] }, now.status === 'cancelled'))
        setErrors(now.result?.errors ?? [])
      }
      await done.current()
      return
    }
  }, [])

  const finish = useCallback((e?: unknown) => {
    if (!live.current) return
    if (e) setLine(e instanceof Error ? e.message : String(e))
    setJob(null); setStarting(false); setStopping(false)
  }, [])

  useEffect(() => {
    live.current = true
    api.listScanJobs().then(({ jobs }) => {
      const running = jobs.find(j => j.status === 'running' || j.status === 'queued')
      if (running && live.current) return follow(running.id, 'that folder').then(() => finish())
    }).catch(() => { /* the page has said that the dashboard doesn't answer */ })
    return () => { live.current = false }
  }, [follow, finish])

  // Resolves once the scan is over.
  async function scan(path: string) {
    setStarting(true); setLine(null); setErrors([])
    try {
      const { job_id } = await api.startScan(path)
      await follow(job_id, path)
      finish()
    } catch (e) {
      finish(e)
    }
  }

  async function stop() {
    if (!job) return
    setStopping(true)
    // A 409: it finished meanwhile, and the next poll says so.
    await api.cancelJob(job.id).catch(() => {})
  }

  return { scan, stop, job, stopping, scanning: starting || job !== null, line, errors }
}
