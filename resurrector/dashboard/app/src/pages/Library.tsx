import React, { useEffect, useState } from 'react'
import VirtualizedBagList from '../components/VirtualizedBagList'
import { InstallBanner, useCapabilities } from '../components/InstallBanner'
import ScanErrors from '../components/ScanErrors'
import ScanProgress from '../components/ScanProgress'
import { api, Bag } from '../api'
import { useRemoveBag } from '../lib/useRemoveBag'
import { useScan } from '../lib/useScan'
import { useTitle } from '../lib/useTitle'
import { count } from '../lib/format'
import { runWithToast, useErrorToast } from '../ErrorToast'

const CLASSIC_SCAN_ERRORS_STYLE: React.CSSProperties = {
  margin: 0, padding: 0, listStyle: 'none', display: 'grid', gap: 6,
  color: '#8b949e', overflowWrap: 'anywhere',
}

export default function Library() {
  useTitle('Library')
  const [bags, setBags] = useState<Bag[]>([])
  const [search, setSearch] = useState('')
  const [searched, setSearched] = useState('')  // what the list below is filtered by
  const [loading, setLoading] = useState(true)
  const [loadError, setLoadError] = useState<string | null>(null)
  const [scanPath, setScanPath] = useState('')
  const [makingDemo, setMakingDemo] = useState(false)
  // Header scan form is collapsed by default once any bags exist —
  // it'd be loud to show a permanent input above the list. The
  // empty state already exposes the same form prominently.
  const [showHeaderScan, setShowHeaderScan] = useState(false)
  const { scan, stop, job, stopping, scanning: scanRuns, line: scanMsg, errors: scanErrors, damaged } = useScan(() => {
    setSearch('')  // the list shows every bag again, the new ones too
    return fetchBags()
  }, () => api.listBags(searched ? { search: searched } : undefined).then(setBags, () => {}))
  const removeBag = useRemoveBag(() => fetchBags(searched || undefined))
  const scanning = scanRuns || makingDemo
  const caps = useCapabilities()
  const toast = useErrorToast()

  useEffect(() => {
    fetchBags()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  async function fetchBags(query?: string) {
    setLoading(true)
    try {
      setBags(await api.listBags(query ? { search: query } : undefined))
      setSearched(query ?? '')
      setLoadError(null)
    } catch (e) {
      setLoadError(e instanceof Error ? e.message : String(e))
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
    setShowHeaderScan(false)
    await scan(scanPath.trim())
  }

  async function handleGenerateDemo() {
    setMakingDemo(true)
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
    setMakingDemo(false)
  }

  return (
    <div>
      <div
        style={{
          display: 'flex',
          justifyContent: 'space-between',
          alignItems: 'center',
          flexWrap: 'wrap',
          gap: 12,
          marginBottom: '24px',
        }}
      >
        <h1 style={{ fontSize: '24px', fontWeight: 600 }}>Bag Library</h1>
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8, alignItems: 'center', minWidth: 0 }}>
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
          <form onSubmit={handleSearch} style={{ display: 'flex', gap: '8px', minWidth: 0 }}>
            <input
              type="text"
              value={search}
              onChange={e => setSearch(e.target.value)}
              placeholder="topic:/camera/rgb health:>80 after:2025-01"
              aria-label="Search bags"
              style={{
                background: '#0d1117',
                border: '1px solid #30363d',
                borderRadius: '6px',
                padding: '8px 12px',
                color: '#e1e4e8',
                width: '400px',
                minWidth: 0,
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
            onSubmit={handleScan}
            style={{ display: 'flex', gap: 8, alignItems: 'center' }}
          >
            <input
              type="text"
              value={scanPath}
              onChange={e => setScanPath(e.target.value)}
              placeholder="/path/to/bags  (or a single .mcap file)"
              autoFocus
              aria-label="Folder or bag to scan"
              style={{
                flex: 1,
                minWidth: 0,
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
              · a 5-second bag with an IMU, joints and a camera
            </span>
          </div>
        </div>
      )}

      <ScanProgress job={job} stopping={stopping} onStop={stop} style={{ marginBottom: 16, color: '#c9d1d9' }} />
      {scanMsg && (
        <div style={{ marginBottom: 16, fontSize: 13, color: '#c9d1d9' }}>
          <p role="status" style={{ margin: '0 0 6px', overflowWrap: 'anywhere' }}>{scanMsg}</p>
          <ScanErrors errors={scanErrors} damaged={damaged} style={CLASSIC_SCAN_ERRORS_STYLE} />
        </div>
      )}

      {scanErrors.some(e => e.kind === 'ros1_convert_unavailable') && caps?.ros1_convert && (
        <InstallBanner
          capability={caps.ros1_convert}
          title={`${count(scanErrors.filter(e => e.kind === 'ros1_convert_unavailable').length, 'ROS 1 .bag file')} skipped: they have to be converted to MCAP first.`}
          helperText={
            <>Conversion takes the <code>[ros1]</code> extra or
              the <code>mcap</code> command-line tool, and neither is here.
              After installing one, run the scan again.</>
          }
        />
      )}

      {/* A filter the server can't read, with the last list still there. */}
      {loadError && bags.length > 0 && <p role="alert" style={{ color: '#ffa198', marginBottom: 12 }}>{loadError}</p>}

      {loading ? (
        <p style={{ color: '#8b949e' }}>Loading...</p>
      ) : loadError && bags.length === 0 ? (
        <p role="alert" style={{ color: '#ffa198' }}>Couldn't read the library. {loadError}</p>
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
              aria-label="Folder or bag to scan"
              style={{
                background: '#0d1117',
                border: '1px solid #30363d',
                borderRadius: '6px',
                padding: '8px 12px',
                color: '#e1e4e8',
                width: '400px',
                minWidth: 0,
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
        <VirtualizedBagList bags={bags} onRemove={removeBag} />
      )}
    </div>
  )
}
