// TrimExportPopover — appears when the user shift-drags a region on
// the chart to select a time window. Lets them export that slice to
// any supported format with one click.
//
// Reuses the v0.4.0 backend endpoint POST /api/bags/{id}/trim. The
// brush selection happens in TopicPlot via Plotly's onSelected event;
// the parent forwards the start/end seconds and the available topics
// for the format choices.

import React, { useState } from 'react'
import { api, TrimResponse } from '../api'
import { runWithToast, useErrorToast } from '../ErrorToast'
import { useDialog } from '../lib/useDialog'
import ExportFailure, { CLASSIC_EXPORT_FAILURE_STYLE } from './ExportFailure'
import ExportLeftovers, { CLASSIC_LEFTOVERS_STYLE, exportedMessage } from './ExportLeftovers'

interface Props {
  bagId: number
  startSec: number
  endSec: number
  availableTopics: string[]
  // Topics with no decoder. MCAP copies their messages as they are; every
  // other format needs their fields.
  undecodableTopics?: string[]
  // Pre-checked topics (typically just the topic the user is plotting).
  defaultTopics?: string[]
  onClose: () => void
}

const FORMATS = [
  { value: 'mcap', label: 'MCAP — replayable bag file' },
  { value: 'parquet', label: 'Parquet — columnar table per topic' },
  { value: 'csv', label: 'CSV — quick inspection' },
  { value: 'hdf5', label: 'HDF5 — mixed numeric/image' },
  { value: 'numpy', label: 'NumPy (.npz) — Jupyter friendly' },
  { value: 'zarr', label: 'Zarr — chunked, very large' },
  { value: 'mp4', label: 'MP4 — single image topic only' },
] as const

type FormatStr = typeof FORMATS[number]['value']

// These write the one file you name. The others write a file per topic, so
// they take a folder.
const isOneFile = (f: FormatStr) => f === 'mcap' || f === 'mp4'
const FILE_ENDING = /\.(mcap|mp4|parquet|csv|h5|hdf5|npz|zarr)$/i

export default function TrimExportPopover({
  bagId,
  startSec,
  endSec,
  availableTopics,
  undecodableTopics = [],
  defaultTopics,
  onClose,
}: Props) {
  const toast = useErrorToast()
  const dialog = useDialog(onClose)
  const [format, setFormat] = useState<FormatStr>('mcap')
  // Output directory persists across sessions via localStorage so users
  // who always export to the same place don't have to re-type it.
  // Filename is per-export based on the format.
  const SAVED_DIR_KEY = 'resurrector.exportDir'
  const REMEMBER_KEY = 'resurrector.exportDirRemember'
  const [savedDir, setSavedDir] = useState<string>(() => {
    try {
      return localStorage.getItem(SAVED_DIR_KEY) || './'
    } catch {
      return './'
    }
  })
  const [rememberDir, setRememberDir] = useState<boolean>(() => {
    try {
      return localStorage.getItem(REMEMBER_KEY) === '1'
    } catch {
      return false
    }
  })
  const [outputPath, setOutputPath] = useState(`${savedDir.replace(/\/$/, '')}/trimmed.mcap`)
  const [picked, setPicked] = useState<string[]>(
    defaultTopics ?? availableTopics,
  )
  const canTake = (t: string) => format === 'mcap' || !undecodableTopics.includes(t)
  const topics = picked.filter(canTake)
  const [busy, setBusy] = useState(false)
  const [result, setResult] = useState<TrimResponse | null>(null)
  const [error, setError] = useState<string | null>(null)
  // Editable start/end seeded from props so the user can fine-tune
  // after picking via select-drag, current-zoom, or manual open.
  const [start, setStart] = useState<number>(startSec)
  const [end, setEnd] = useState<number>(endSec)

  function toggleTopic(t: string) {
    setPicked(prev => (prev.includes(t) ? prev.filter(x => x !== t) : [...prev, t]))
  }

  function setFormatWithDefault(newFormat: FormatStr) {
    setFormat(newFormat)
    setOutputPath(prev => {
      const stem = prev.replace(FILE_ENDING, '') || './trimmed'
      return isOneFile(newFormat) ? `${stem}.${newFormat}` : stem
    })
  }

  async function handleExport() {
    if (end <= start) {
      toast.push('error', 'End must be greater than start')
      return
    }
    if (topics.length === 0) {
      toast.push('error', 'Select at least one topic')
      return
    }
    if (format === 'mp4' && topics.length !== 1) {
      toast.push('error', 'MP4 export requires exactly one image topic')
      return
    }
    setBusy(true)
    setResult(null)
    setError(null)
    const r = await runWithToast(
      toast,
      () =>
        api.trimRange(bagId, {
          start_sec: start,
          end_sec: end,
          topics,
          format,
          output_path: outputPath,
        }),
      // Kept in the popover too (ExportFailure): a failed-columns error
      // lists each column and what to do.
      { errorPrefix: 'Trim export', onError: setError },
    )
    if (r) {
      setResult(r)
      toast.push('info', exportedMessage(r.output, r))
      // Persist the directory portion of the path the user actually
      // succeeded with — that's a strong signal of where they want
      // future exports to go.
      if (rememberDir) {
        const dir = outputPath.replace(/[\/\\][^\/\\]*$/, '') || '.'
        try {
          localStorage.setItem(SAVED_DIR_KEY, dir)
          localStorage.setItem(REMEMBER_KEY, '1')
        } catch {
          // localStorage disabled; non-fatal.
        }
        setSavedDir(dir)
      }
    }
    setBusy(false)
  }

  const overlayStyle: React.CSSProperties = {
    position: 'fixed',
    inset: 0,
    background: 'rgba(0, 0, 0, 0.7)',
    display: 'flex',
    alignItems: 'center',
    justifyContent: 'center',
    zIndex: 100,
  }
  const dialogStyle: React.CSSProperties = {
    background: '#161b22',
    border: '1px solid #30363d',
    borderRadius: 12,
    padding: 20,
    width: 520,
    maxHeight: '85vh',
    overflow: 'auto',
  }
  const inputStyle: React.CSSProperties = {
    background: '#0d1117',
    border: '1px solid #30363d',
    borderRadius: 6,
    padding: '6px 10px',
    color: '#e1e4e8',
    fontSize: 13,
  }

  return (
    <div style={overlayStyle} onClick={onClose}>
      <div {...dialog} aria-label="Trim and export" style={dialogStyle} onClick={e => e.stopPropagation()}>
        <h2 style={{ fontSize: 18, fontWeight: 600, marginBottom: 4 }}>
          Trim &amp; export
        </h2>
        <p style={{ color: '#8b949e', fontSize: 13, marginBottom: 12 }}>
          Window:{' '}
          <strong style={{ color: '#e1e4e8' }}>
            {(end - start).toFixed(3)}s
          </strong>
          , in seconds from the bag's start
        </p>

        <div style={{ display: 'flex', gap: 12, marginBottom: 16 }}>
          <label style={{ flex: 1 }}>
            <span style={{ fontSize: 13, color: '#8b949e' }}>Start (sec)</span>
            <input
              type="number"
              value={start}
              step={0.05}
              min={0}
              onChange={e => setStart(Number(e.target.value))}
              style={{ ...inputStyle, width: '100%', marginTop: 4 }}
            />
          </label>
          <label style={{ flex: 1 }}>
            <span style={{ fontSize: 13, color: '#8b949e' }}>End (sec)</span>
            <input
              type="number"
              value={end}
              step={0.05}
              min={0}
              onChange={e => setEnd(Number(e.target.value))}
              style={{ ...inputStyle, width: '100%', marginTop: 4 }}
            />
          </label>
        </div>

        <label style={{ display: 'block', marginBottom: 12 }}>
          <span style={{ fontSize: 13, color: '#8b949e' }}>Format</span>
          <select
            value={format}
            onChange={e => setFormatWithDefault(e.target.value as FormatStr)}
            style={{ ...inputStyle, width: '100%', marginTop: 4 }}
          >
            {FORMATS.map(f => (
              <option key={f.value} value={f.value}>
                {f.label}
              </option>
            ))}
          </select>
        </label>

        <label style={{ display: 'block', marginBottom: 8 }}>
          <span style={{ fontSize: 13, color: '#8b949e' }}>
            {isOneFile(format) ? 'Output file' : 'Output folder (one file per topic)'}
          </span>
          <input
            type="text"
            value={outputPath}
            onChange={e => setOutputPath(e.target.value)}
            placeholder={isOneFile(format) ? `./trimmed.${format}` : './trimmed'}
            style={{ ...inputStyle, width: '100%', marginTop: 4 }}
          />
        </label>
        <div
          style={{
            display: 'flex',
            justifyContent: 'space-between',
            alignItems: 'center',
            marginBottom: 12,
            fontSize: 11,
            color: '#8b949e',
          }}
        >
          <label style={{ display: 'flex', alignItems: 'center', gap: 4, cursor: 'pointer' }}>
            <input
              type="checkbox"
              checked={rememberDir}
              onChange={e => {
                setRememberDir(e.target.checked)
                if (!e.target.checked) {
                  try {
                    localStorage.removeItem(SAVED_DIR_KEY)
                    localStorage.removeItem(REMEMBER_KEY)
                  } catch {
                    // ignore
                  }
                }
              }}
            />
            Remember this directory
          </label>
          <span title="Backend allows writes under your home dir, the OS temp dir, and the dashboard's working directory. Set RESURRECTOR_ALLOWED_ROOTS to broaden.">
            allowed: $HOME, $TMP, dashboard cwd
          </span>
        </div>

        <div style={{ marginBottom: 16 }}>
          <span style={{ fontSize: 13, color: '#8b949e', display: 'block', marginBottom: 6 }}>
            Topics
          </span>
          <div
            style={{
              maxHeight: 160,
              overflowY: 'auto',
              border: '1px solid #30363d',
              borderRadius: 6,
              padding: 8,
              background: '#0d1117',
            }}
          >
            {availableTopics.map(t => (
              <label
                key={t}
                style={{
                  display: 'flex',
                  alignItems: 'center',
                  gap: 6,
                  fontSize: 12,
                  marginBottom: 2,
                  cursor: 'pointer',
                }}
              >
                <input
                  type="checkbox"
                  checked={topics.includes(t)}
                  disabled={!canTake(t)}
                  onChange={() => toggleTopic(t)}
                />
                {t}
                {!canTake(t) && ' (no decoder: MCAP only)'}
              </label>
            ))}
          </div>
        </div>

        {result && (
          <div
            style={{
              background: '#0d2818',
              border: '1px solid #238636',
              borderRadius: 6,
              padding: '8px 12px',
              color: '#3fb950',
              fontSize: 13,
              marginBottom: 16,
              wordBreak: 'break-all',
            }}
          >
            ✓ {result.output}
          </div>
        )}
        {result && <ExportLeftovers result={result} style={CLASSIC_LEFTOVERS_STYLE} />}

        {error && (
          <ExportFailure message={`Export failed: ${error}`} style={CLASSIC_EXPORT_FAILURE_STYLE} />
        )}

        <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
          <button
            onClick={onClose}
            style={{
              background: '#21262d',
              border: '1px solid #30363d',
              borderRadius: 6,
              padding: '8px 16px',
              color: '#e1e4e8',
              cursor: 'pointer',
            }}
          >
            Close
          </button>
          <button
            onClick={handleExport}
            disabled={busy}
            style={{
              background: busy ? '#21262d' : '#238636',
              color: '#fff',
              border: 'none',
              borderRadius: 6,
              padding: '8px 16px',
              cursor: busy ? 'not-allowed' : 'pointer',
              fontWeight: 600,
            }}
          >
            {busy ? 'Exporting...' : 'Export'}
          </button>
        </div>
      </div>
    </div>
  )
}
