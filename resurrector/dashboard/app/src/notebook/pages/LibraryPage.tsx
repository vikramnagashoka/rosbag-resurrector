import React, { useEffect, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { api, Bag, ApiError, ScanError } from '../../api'
import ScanErrors from '../../components/ScanErrors'
import { fmtDuration } from '../../lib/format'
import { scanLine } from '../../lib/scanSummary'
import NotebookPageShell from '../NotebookPageShell'
import { bagHealth } from '../types'

// Warm-themed bag browser — the notebook-native Library. Scan a folder,
// browse indexed bags as cards, click one to open it in the notebook
// workspace (/n/nb-bag-<id>). Replaces the classic dark Library for /n users.

function basename(p: string): string { return p.split(/[/\\]/).pop() || p }
function fmtSize(bytes: number): string {
  const u = ['B', 'KB', 'MB', 'GB', 'TB']; let s = bytes
  for (const unit of u) { if (s < 1024) return `${s.toFixed(1)} ${unit}`; s /= 1024 }
  return `${s.toFixed(1)} PB`
}

export default function LibraryPage() {
  const [bags, setBags] = useState<Bag[]>([])
  const [loading, setLoading] = useState(true)
  const [loadError, setLoadError] = useState<string | null>(null)
  const [scanPath, setScanPath] = useState('')
  const [scanBusy, setScanBusy] = useState(false)
  const [scanMsg, setScanMsg] = useState<string | null>(null)
  const [scanErrors, setScanErrors] = useState<ScanError[]>([])
  const nav = useNavigate()

  async function refresh() {
    try {
      setBags(await api.listBags())
      setLoadError(null)
    } catch (err) {
      setLoadError(err instanceof ApiError ? err.message : String(err))
    } finally { setLoading(false) }
  }
  useEffect(() => { refresh() }, [])

  async function runScan(e: React.FormEvent) {
    e.preventDefault()
    const path = scanPath.trim()
    if (!path || scanBusy) return
    setScanBusy(true); setScanMsg(null); setScanErrors([])
    try {
      const res = await api.triggerScan(path)
      await refresh()
      setScanMsg(scanLine(path, res))
      setScanErrors(res.errors)
      if (res.indexed > 0) setScanPath('')
    } catch (err) {
      setScanMsg(err instanceof ApiError ? err.message : `Scan failed: ${String(err)}`)
    } finally { setScanBusy(false) }
  }

  return (
    <NotebookPageShell
      title="Library"
      subtitle="Browse indexed bags and scan new folders. Open a bag to analyze it in the notebook."
    >
      <form className="nb-lib-scan" onSubmit={runScan}>
        <input
          className="nb-scan-input nb-lib-scan-input"
          value={scanPath}
          onChange={e => setScanPath(e.target.value)}
          placeholder="/path/to/bags — scan a folder to import"
          spellCheck={false}
        />
        <button className="nb-btn nb-btn-accent" type="submit" disabled={scanBusy || !scanPath.trim()}>
          {scanBusy ? 'Scanning…' : 'Scan folder'}
        </button>
        {scanMsg && <span className="nb-lib-scan-msg" role="status">{scanMsg}</span>}
        <ScanErrors errors={scanErrors} className="nb-scan-errors nb-lib-scan-errors" />
      </form>

      {loadError && (
        <div className="nb-panel nb-panel-empty" role="alert">Couldn’t read the library. {loadError}</div>
      )}
      {loading ? (
        <div className="nb-panel nb-panel-empty">Loading…</div>
      ) : bags.length === 0 ? (loadError ? null :
        <div className="nb-panel nb-panel-empty">No indexed bags yet. Scan a folder above to import some.</div>
      ) : (
        <div className="nb-lib-grid">
          {bags.map(b => {
            const health = bagHealth(b)
            return (
              <button key={b.id} className="nb-lib-card" onClick={() => nav(`/n/nb-bag-${b.id}`)}>
                <div className="nb-lib-card-head">
                  <span className="nb-lib-name">{basename(b.path)}</span>
                  <span className={`nb-lib-badge ${health.tier}`} title={health.title}>{health.label}</span>
                </div>
                <div className="nb-lib-meta">
                  {fmtDuration(b.duration_sec)} · {b.topics.length} topics · {b.message_count.toLocaleString()} msgs
                </div>
                <div className="nb-lib-sub">{fmtSize(b.size_bytes)}</div>
              </button>
            )
          })}
        </div>
      )}
    </NotebookPageShell>
  )
}
