import React, { useEffect, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { api, Bag, ApiError, bagLabel } from '../../api'
import ScanErrors from '../../components/ScanErrors'
import ScanProgress from '../../components/ScanProgress'
import { count, fmtDuration } from '../../lib/format'
import { useRemoveBag } from '../../lib/useRemoveBag'
import { useScan } from '../../lib/useScan'
import AddBag from '../AddBag'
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
  const [search, setSearch] = useState('')
  const [searched, setSearched] = useState('')  // what the cards below are filtered by
  const nav = useNavigate()

  async function refresh(query = '') {
    try {
      setBags(await api.listBags(query ? { search: query } : undefined))
      setSearched(query)
      setLoadError(null)
    } catch (err) {
      setLoadError(err instanceof ApiError ? err.message : String(err))
    } finally { setLoading(false) }
  }
  const showAll = () => { setSearch(''); return refresh() }   // new bags are among them
  useEffect(() => { refresh() }, [])

  const { scan, stop, job, stopping, scanning, line, errors, damaged } = useScan(showAll, () => refresh(searched))
  const removeBag = useRemoveBag(() => refresh(searched))

  function runScan(e: React.FormEvent) {
    e.preventDefault()
    if (scanPath.trim() && !scanning) scan(scanPath.trim())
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
        <ScanErrors errors={errors} damaged={damaged} className="nb-scan-errors nb-lib-scan-errors" />
      </form>

      {(bags.length > 0 || searched) && (
        <form className="nb-lib-scan" role="search" onSubmit={e => { e.preventDefault(); refresh(search.trim()) }}>
          <input
            className="nb-scan-input nb-lib-scan-input"
            value={search}
            onChange={e => setSearch(e.target.value)}
            placeholder="topic:/imu/data health:>=80 after:2026-01"
            aria-label="Search bags"
            spellCheck={false}
          />
          <button className="nb-btn" type="submit">Search</button>
          {searched && <button className="nb-btn" type="button" onClick={showAll}>Show all</button>}
          <span className="nb-lib-scan-msg" role="status">
            {searched && bags.length === 0 ? 'No bags' : count(bags.length, 'bag')}
            {searched && ` match${bags.length === 1 ? 'es' : ''} “${searched}”`}
          </span>
        </form>
      )}

      {loadError && (
        <div className="nb-export-error nb-ds-export-error" role="alert">
          {bags.length > 0 ? loadError : `Couldn’t read the library. ${loadError}`}
        </div>
      )}
      {loading ? (
        <div className="nb-panel nb-panel-empty">Loading…</div>
      ) : bags.length === 0 ? (loadError || searched ? null : scanning ? (
        <div className="nb-panel nb-panel-empty">Your bags appear here as they are read.</div>
      ) :
        <div className="nb-panel nb-panel-empty">
          <p style={{ margin: '0 0 12px' }}>
            No indexed bags yet. Scan a folder above, or start with one of these:
          </p>
          <AddBag onAdded={showAll} />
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
                  <div className="nb-lib-meta">It isn’t at {b.path} any more. If you moved it, scan the folder it’s in now.</div>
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
                  {fmtDuration(b.duration_sec)} · {count(b.topics.length, 'topic')} · {count(b.message_count, 'msg')}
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
