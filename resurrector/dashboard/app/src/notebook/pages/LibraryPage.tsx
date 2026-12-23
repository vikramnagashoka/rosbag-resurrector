import React, { useEffect, useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { api, Bag, ApiError, bagLabel } from '../../api'
import ScanErrors from '../../components/ScanErrors'
import ScanProgress from '../../components/ScanProgress'
import { runWithToast, useErrorToast } from '../../ErrorToast'
import { fmtDuration } from '../../lib/format'
import { useRemoveBag } from '../../lib/useRemoveBag'
import { useScan } from '../../lib/useScan'
import NotebookPageShell from '../NotebookPageShell'
import { bagHealth } from '../types'

// Warm-themed bag browser — the notebook-native Library. Scan a folder,
// browse indexed bags as cards, click one to open it in the notebook
// workspace (/n/nb-bag-<id>). Replaces the classic dark Library for /n users.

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
  const [adding, setAdding] = useState(false)   // a demo bag or an upload
  const fileInput = useRef<HTMLInputElement>(null)
  const nav = useNavigate()
  const toast = useErrorToast()

  async function refresh() {
    try {
      setBags(await api.listBags())
      setLoadError(null)
    } catch (err) {
      setLoadError(err instanceof ApiError ? err.message : String(err))
    } finally { setLoading(false) }
  }
  useEffect(() => { refresh() }, [])

  const { scan, stop, job, stopping, scanning, line, errors } = useScan(refresh)
  const removeBag = useRemoveBag(refresh)

  function runScan(e: React.FormEvent) {
    e.preventDefault()
    if (scanPath.trim() && !scanning) scan(scanPath.trim())
  }

  async function add(what: string, get: () => Promise<unknown>) {
    setAdding(true)
    if (await runWithToast(toast, get, { errorPrefix: what })) await refresh()
    setAdding(false)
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
        <button className="nb-btn nb-btn-accent" type="submit" disabled={scanning || !scanPath.trim()}>
          {scanning ? 'Scanning…' : 'Scan folder'}
        </button>
        <ScanProgress job={job} stopping={stopping} onStop={stop} buttonClass="nb-btn nb-btn-sm" />
        {line && <span className="nb-lib-scan-msg" role="status">{line}</span>}
        <ScanErrors errors={errors} className="nb-scan-errors nb-lib-scan-errors" />
      </form>

      {loadError && (
        <div className="nb-panel nb-panel-empty" role="alert">Couldn’t read the library. {loadError}</div>
      )}
      {loading ? (
        <div className="nb-panel nb-panel-empty">Loading…</div>
      ) : bags.length === 0 ? (loadError ? null :
        <div className="nb-panel nb-panel-empty">
          <p style={{ margin: '0 0 12px' }}>
            No indexed bags yet. Scan a folder above, or start with one of these:
          </p>
          <button className="nb-btn" disabled={adding} onClick={() => fileInput.current?.click()}>Upload a bag</button>{' '}
          <button
            className="nb-btn" disabled={adding}
            onClick={() => add('Demo bag', () => api.generateDemoBag({ name: `demo_${Date.now()}`, duration_sec: 5 }))}
          >Make a demo bag</button>
          <input
            ref={fileInput} type="file" accept=".mcap,.bag,.db3" hidden aria-label="Bag file to upload"
            onChange={e => {
              const file = e.target.files?.[0]
              e.target.value = ''
              if (file) add('Upload', () => api.uploadBag(file))
            }}
          />
        </div>
      ) : (
        <div className="nb-lib-grid">
          {bags.map(b => {
            if (b.missing) {
              return (
                <div key={b.id} className="nb-lib-card is-missing" title={b.path}>
                  <div className="nb-lib-card-head">
                    <span className="nb-lib-name">{bagLabel(b)}</span>
                    <span className="nb-lib-badge none">File missing</span>
                  </div>
                  <div className="nb-lib-meta">It isn’t at {b.path} any more.</div>
                  <button
                    className="nb-btn nb-btn-sm" aria-label={`Remove ${bagLabel(b)} from the library`}
                    onClick={() => removeBag(b)}
                  >Remove</button>
                </div>
              )
            }
            const health = bagHealth(b)
            return (
              <button key={b.id} className="nb-lib-card" title={b.path} onClick={() => nav(`/n/nb-bag-${b.id}`)}>
                <div className="nb-lib-card-head">
                  <span className="nb-lib-name">{bagLabel(b)}</span>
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
