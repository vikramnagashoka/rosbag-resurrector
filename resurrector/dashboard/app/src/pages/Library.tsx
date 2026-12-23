import React, { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import HealthBadge from '../components/HealthBadge'
import VirtualizedBagList from '../components/VirtualizedBagList'
import { InstallBanner, useCapabilities } from '../components/InstallBanner'
import ScanErrors from '../components/ScanErrors'
import { api, Bag, ScanError } from '../api'
import { scanLine } from '../lib/scanSummary'
import { runWithToast, useErrorToast } from '../ErrorToast'

const cardStyle: React.CSSProperties = {
  background: '#161b22',
  border: '1px solid #30363d',
  borderRadius: '8px',
  padding: '16px',
  marginBottom: '12px',
  display: 'flex',
  justifyContent: 'space-between',
  alignItems: 'center',
  transition: 'border-color 0.2s',
}

const statStyle: React.CSSProperties = {
  color: '#8b949e',
  fontSize: '13px',
}

const CLASSIC_SCAN_ERRORS_STYLE: React.CSSProperties = {
  margin: 0, padding: 0, listStyle: 'none', display: 'grid', gap: 6,
  maxHeight: 220, overflowY: 'auto', color: '#8b949e', overflowWrap: 'anywhere',
}

function formatSize(bytes: number): string {
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let size = bytes
  for (const unit of units) {
    if (size < 1024) return `${size.toFixed(1)} ${unit}`
    size /= 1024
  }
  return `${size.toFixed(1)} PB`
}

function basename(path: string): string {
  return path.split(/[/\\]/).pop() || path
}

export default function Library() {
  const [bags, setBags] = useState<Bag[]>([])
  const [search, setSearch] = useState('')
  const [searched, setSearched] = useState('')  // what the list below is filtered by
  const [loading, setLoading] = useState(true)
  const [loadError, setLoadError] = useState<string | null>(null)
  const [scanPath, setScanPath] = useState('')
  const [scanning, setScanning] = useState(false)
  // Header scan form is collapsed by default once any bags exist —
  // it'd be loud to show a permanent input above the list. The
  // empty state already exposes the same form prominently.
  const [showHeaderScan, setShowHeaderScan] = useState(false)
  // What the last scan did and the bags it couldn't read, which stay on the
  // page until the next one. A ROS 1 bag also gets an install banner.
  const [scanMsg, setScanMsg] = useState<string | null>(null)
  const [scanErrors, setScanErrors] = useState<ScanError[]>([])
  const caps = useCapabilities()
  const toast = useErrorToast()

  useEffect(() => {
    fetchBags()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  async function fetchBags(query?: string) {
    setLoading(true)
    const result = await runWithToast(toast, () =>
      api.listBags(query ? { search: query } : undefined),
      { onError: setLoadError },
    )
    if (result) {
      setBags(result)
      setSearched(query ?? '')
      setLoadError(null)
    }
    setLoading(false)
  }

  function handleSearch(e: React.FormEvent) {
    e.preventDefault()
    fetchBags(search.trim() || undefined)
  }

  async function handleScan(e: React.FormEvent) {
    e.preventDefault()
    if (!scanPath.trim()) return
    setScanning(true)
    setScanMsg(null)
    setScanErrors([])
    const result = await runWithToast(
      toast,
      () => api.triggerScan(scanPath),
      { errorPrefix: 'Scan failed' },
    )
    if (result) {
      setScanMsg(scanLine(scanPath, result))
      setScanErrors(result.errors)
      setSearch('')  // the list shows every bag again, the new ones too
      await fetchBags()
    }
    setScanning(false)
  }

  async function handleGenerateDemo() {
    setScanning(true)
    const r = await runWithToast(
      toast,
      () =>
        api.generateDemoBag({
          name: `demo_${Date.now()}`,
          duration_sec: 5,
        }),
      { errorPrefix: 'Generate demo' },
    )
    if (r) {
      toast.push('info', `Generated demo bag at ${r.path}`)
      await fetchBags()
    }
    setScanning(false)
  }

  return (
    <div>
      <div
        style={{
          display: 'flex',
          justifyContent: 'space-between',
          alignItems: 'center',
          marginBottom: '24px',
        }}
      >
        <h1 style={{ fontSize: '24px', fontWeight: 600 }}>Bag Library</h1>
        <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
          <button
            onClick={() => setShowHeaderScan(prev => !prev)}
            title="Scan a folder for bag files and add them to the index"
            style={{
              background: showHeaderScan ? '#1f6feb' : '#21262d',
              color: '#fff',
              border: showHeaderScan ? '1px solid #1f6feb' : '1px solid #30363d',
              borderRadius: 6,
              padding: '8px 14px',
              cursor: 'pointer',
              fontSize: 14,
            }}
          >
            {showHeaderScan ? '✕ Close scan' : '+ Scan folder'}
          </button>
          <form onSubmit={handleSearch} style={{ display: 'flex', gap: '8px' }}>
            <input
              type="text"
              value={search}
              onChange={e => setSearch(e.target.value)}
              placeholder="topic:/camera/rgb health:>80 after:2025-01"
              style={{
                background: '#0d1117',
                border: '1px solid #30363d',
                borderRadius: '6px',
                padding: '8px 12px',
                color: '#e1e4e8',
                width: '400px',
                fontSize: '14px',
              }}
            />
            <button
              type="submit"
              style={{
                background: '#238636',
                color: '#fff',
                border: 'none',
                borderRadius: '6px',
                padding: '8px 16px',
                cursor: 'pointer',
                fontSize: '14px',
              }}
            >
              Search
            </button>
          </form>
        </div>
      </div>

      {/* Collapsible header-level scan input. Shown via the
          "+ Scan folder" toggle so users can index more bags without
          having to clear the library first. */}
      {showHeaderScan && (
        <div
          style={{
            background: '#161b22',
            border: '1px solid #1f6feb',
            borderRadius: 8,
            padding: 16,
            marginBottom: 16,
          }}
        >
          <form
            onSubmit={async e => {
              await handleScan(e)
              if (!scanning) setShowHeaderScan(false)
            }}
            style={{ display: 'flex', gap: 8, alignItems: 'center' }}
          >
            <input
              type="text"
              value={scanPath}
              onChange={e => setScanPath(e.target.value)}
              placeholder="/path/to/bags  (or a single .mcap file)"
              autoFocus
              style={{
                flex: 1,
                background: '#0d1117',
                border: '1px solid #30363d',
                borderRadius: 6,
                padding: '8px 12px',
                color: '#e1e4e8',
                fontSize: 14,
              }}
            />
            <button
              type="submit"
              disabled={scanning || !scanPath.trim()}
              style={{
                background: scanning || !scanPath.trim() ? '#21262d' : '#238636',
                color: '#fff',
                border: 'none',
                borderRadius: 6,
                padding: '8px 16px',
                cursor: scanning || !scanPath.trim() ? 'not-allowed' : 'pointer',
                fontSize: 14,
              }}
            >
              {scanning ? 'Scanning...' : 'Scan'}
            </button>
          </form>
          <div
            style={{
              marginTop: 10,
              display: 'flex',
              alignItems: 'center',
              gap: 8,
              fontSize: 12,
              color: '#8b949e',
            }}
          >
            No data handy?
            <button
              onClick={handleGenerateDemo}
              disabled={scanning}
              style={{
                background: scanning ? '#21262d' : '#21262d',
                color: scanning ? '#484f58' : '#58a6ff',
                border: '1px solid #30363d',
                borderRadius: 4,
                padding: '3px 10px',
                cursor: scanning ? 'not-allowed' : 'pointer',
                fontSize: 12,
              }}
            >
              {scanning ? 'Working...' : 'Generate demo bag'}
            </button>
            <span style={{ color: '#484f58' }}>
              · creates ~/.resurrector/demo_TIMESTAMP.mcap and indexes it
            </span>
          </div>
        </div>
      )}

      {scanMsg && (
        <div style={{ marginBottom: 16, fontSize: 13, color: '#c9d1d9' }}>
          <p role="status" style={{ margin: '0 0 6px', overflowWrap: 'anywhere' }}>{scanMsg}</p>
          <ScanErrors errors={scanErrors} style={CLASSIC_SCAN_ERRORS_STYLE} />
        </div>
      )}

      {scanErrors.some(e => e.kind === 'ros1_convert_unavailable') && caps?.ros1_convert && (
        <InstallBanner
          capability={caps.ros1_convert}
          title={`${scanErrors.filter(e => e.kind === 'ros1_convert_unavailable').length} ROS 1 .bag file(s) skipped: they have to be converted to MCAP first.`}
          helperText={
            <>Conversion takes the <code>[ros1]</code> extra or
              the <code>mcap</code> command-line tool, and neither is here.
              After installing one, run the scan again.</>
          }
        />
      )}

      {loading ? (
        <p style={{ color: '#8b949e' }}>Loading...</p>
      ) : loadError && bags.length === 0 ? (
        <p style={{ color: '#8b949e' }}>Couldn't read the library. {loadError}</p>
      ) : bags.length === 0 && searched ? (
        <p style={{ color: '#8b949e' }}>
          No bags match “{searched}”.{' '}
          <button
            type="button"
            onClick={() => { setSearch(''); fetchBags() }}
            style={{ background: 'none', border: 'none', padding: 0, color: '#58a6ff', cursor: 'pointer', font: 'inherit' }}
          >
            Show all bags
          </button>
        </p>
      ) : bags.length === 0 ? (
        <div
          style={{
            background: '#161b22',
            border: '1px solid #30363d',
            borderRadius: '8px',
            padding: '32px',
            textAlign: 'center',
          }}
        >
          <h2 style={{ fontSize: '18px', marginBottom: '8px' }}>
            No bags indexed yet
          </h2>
          <p style={{ color: '#8b949e', marginBottom: '24px' }}>
            Point at a folder of bag files to get started.
          </p>
          <form
            onSubmit={handleScan}
            style={{
              display: 'flex',
              gap: '8px',
              justifyContent: 'center',
              marginBottom: '12px',
            }}
          >
            <input
              type="text"
              value={scanPath}
              onChange={e => setScanPath(e.target.value)}
              placeholder="/path/to/bags"
              style={{
                background: '#0d1117',
                border: '1px solid #30363d',
                borderRadius: '6px',
                padding: '8px 12px',
                color: '#e1e4e8',
                width: '400px',
                fontSize: '14px',
              }}
            />
            <button
              type="submit"
              disabled={scanning}
              style={{
                background: scanning ? '#21262d' : '#238636',
                color: '#fff',
                border: 'none',
                borderRadius: '6px',
                padding: '8px 16px',
                cursor: scanning ? 'not-allowed' : 'pointer',
                fontSize: '14px',
              }}
            >
              {scanning ? 'Scanning...' : 'Scan folder'}
            </button>
          </form>
          <div style={{ marginTop: 16 }}>
            <p style={{ color: '#8b949e', fontSize: 13, marginBottom: 8 }}>
              No data handy? Generate a synthetic bag right here:
            </p>
            <button
              onClick={handleGenerateDemo}
              disabled={scanning}
              style={{
                background: scanning ? '#21262d' : '#1f6feb',
                color: '#fff',
                border: 'none',
                borderRadius: 6,
                padding: '8px 18px',
                cursor: scanning ? 'not-allowed' : 'pointer',
                fontSize: 14,
              }}
            >
              {scanning ? 'Working...' : 'Generate demo bag'}
            </button>
          </div>
        </div>
      ) : (
        // v0.6.0 (C.7): VirtualizedBagList renders all bags inline below
        // its threshold (~100), virtualizes above. Library scrolls
        // smoothly past thousands of indexed bags without re-rendering
        // every row.
        <VirtualizedBagList bags={bags} />
      )}
    </div>
  )
}
