// TrimExportPopover: exports a time window to a file or a folder of files.
//
// Opens with the window dragged in the chart, the one zoomed to, or the
// whole bag, and the plotted topic checked (POST /api/bags/{id}/trim).

import React, { useEffect, useState } from 'react'
import { api } from '../api'
import AllOrNone from './AllOrNone'
import { hoverDigits, timeDigits } from '../lib/format'
import { NO_FOLDER } from '../exportOptions'
import { useDialog } from '../lib/useDialog'
import { useExport, useExportFolder } from '../lib/useExport'
import { useSteady, useSystemPaths } from '../lib/useSystemPaths'
import ExportFailure, { CLASSIC_EXPORT_FAILURE_STYLE } from './ExportFailure'
import { NumberField } from './NumberField'
import ExportLeftovers, { CLASSIC_LEFTOVERS_STYLE } from './ExportLeftovers'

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

const ENDING: Record<FormatStr, string> = {
  mcap: 'mcap', parquet: 'parquet', csv: 'csv', hdf5: 'h5', numpy: 'npz', zarr: 'zarr', mp4: 'mp4',
}
const FILE_ENDING = /\.(mcap|mp4|parquet|csv|h5|hdf5|npz|zarr)$/i

// A path as the server takes it (trim_target in core/trim.py): a file with the
// format's ending, or a folder for a file per topic.
function fitPath(path: string, ending: string | null): string {
  if (!path.trim() || /[/\\]\s*$/.test(path)) return path  // a folder, said so
  const stem = path.trim().replace(FILE_ENDING, '')
  return ending ? `${stem}.${ending}` : stem
}

function pathProblem(path: string, format: FormatStr, oneFile: boolean): string | null {
  if (!path.trim()) return oneFile ? 'Enter a file name.' : NO_FOLDER
  const isFolder = /[/\\]\s*$/.test(path)
  return isFolder && (format === 'mcap' || format === 'mp4') ? 'That’s a folder. Add a file name.' : null
}

export default function TrimExportPopover({
  bagId,
  startSec,
  endSec,
  availableTopics,
  undecodableTopics = [],
  defaultTopics,
  onClose,
}: Props) {
  const dialog = useDialog(onClose)
  const [format, setFormat] = useState<FormatStr>('mcap')
  // Output directory persists across sessions via localStorage so users
  // who always export to the same place don't have to re-type it.
  // Filename is per-export based on the format.
  const SAVED_DIR_KEY = 'resurrector.exportDir'
  const REMEMBER_KEY = 'resurrector.exportDirRemember'
  const [savedDir, setSavedDir] = useState<string | null>(() => {
    try {
      return localStorage.getItem(SAVED_DIR_KEY)
    } catch {
      return null
    }
  })
  const [rememberDir, setRememberDir] = useState<boolean>(() => {
    try {
      return localStorage.getItem(REMEMBER_KEY) === '1'
    } catch {
      return false
    }
  })
  const [picked, setPicked] = useState<string[]>(
    defaultTopics ?? availableTopics,
  )
  const canTake = (t: string) => availableTopics.includes(t) && (format === 'mcap' || !undecodableTopics.includes(t))
  const topics = picked.filter(canTake)
  // Editable start/end seeded from props so the user can fine-tune
  // after picking via select-drag, current-zoom, or manual open.
  const [start, setStart] = useState<number>(startSec)
  const [end, setEnd] = useState<number>(endSec)

  function toggleTopic(t: string) {
    setPicked(prev => (prev.includes(t) ? prev.filter(x => x !== t) : [...prev, t]))
  }

  // One file: the bag file or video itself, or the table of one topic.
  const oneFile = format === 'mcap' || format === 'mp4' || topics.length === 1
  const ending = oneFile ? ENDING[format] : null
  const folder = useExportFolder(bagId)
  const allowed = useSystemPaths()?.allowed_roots.join(', ')
  const digits = timeDigits(end - start)
  const what = oneFile && format !== 'mcap' && topics.length === 1
    ? topics[0].replace(/^\//, '').replace(/[^\w.-]+/g, '_') : 'trim'
  // A folder is named after its format: the same window as Parquet and then
  // as CSV are two exports, not one that replaces the other.
  const suggested = fitPath(
    `${(savedDir ?? folder).replace(/[/\\]$/, '')}/${what}_${start.toFixed(digits)}-${end.toFixed(digits)}s${oneFile ? '' : `_${format}`}`,
    ending)
  // Null until the path is edited: the suggestion follows the form.
  const [typedPath, setTypedPath] = useState<string | null>(null)
  const { shown, hold } = useSteady(suggested)
  const outputPath = typedPath ?? shown
  useEffect(() => { setTypedPath(p => p && fitPath(p, ending)) }, [ending])

  const { run, exporting, result, problem } = useExport(
    overwrite => api.trimRange(bagId, {
      start_sec: start, end_sec: end, topics, format, output_path: fitPath(outputPath, ending), overwrite,
    }),
    { outputOf: r => r.output, errorPrefix: 'Trim export', form: [bagId, start, end, JSON.stringify(topics), format, outputPath] },
  )

  // Why Export is off.
  const wrong = end <= start ? 'The end has to be after the start.'
    : topics.length === 0 ? 'Pick at least one topic.'
    : format === 'mp4' && topics.length !== 1 ? 'MP4 takes one image topic.'
    : pathProblem(outputPath, format, oneFile)

  async function handleExport(overwrite = false) {
    // The folder of an export that worked is likely where the next one goes.
    if (await run(overwrite) && rememberDir) {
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
    maxWidth: 'calc(100vw - 16px)',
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
            {(end - start).toFixed(hoverDigits(end - start))}s
          </strong>
          , in seconds from the bag's start
        </p>

        <div style={{ display: 'flex', gap: 12, marginBottom: 16 }}>
          <label style={{ flex: 1 }}>
            <span style={{ fontSize: 13, color: '#8b949e' }}>Start (sec)</span>
            <NumberField
              value={start}
              step={0.05}
              min={0}
              onValue={setStart}
              style={{ ...inputStyle, width: '100%', marginTop: 4 }}
            />
          </label>
          <label style={{ flex: 1 }}>
            <span style={{ fontSize: 13, color: '#8b949e' }}>End (sec)</span>
            <NumberField
              value={end}
              step={0.05}
              min={0}
              onValue={setEnd}
              style={{ ...inputStyle, width: '100%', marginTop: 4 }}
            />
          </label>
        </div>

        <label style={{ display: 'block', marginBottom: 12 }}>
          <span style={{ fontSize: 13, color: '#8b949e' }}>Format</span>
          <select
            value={format}
            onChange={e => setFormat(e.target.value as FormatStr)}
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
            {oneFile ? 'Output file' : 'Output folder (one file per topic)'}
          </span>
          <input
            type="text"
            value={outputPath}
            onChange={e => setTypedPath(e.target.value)}
            onFocus={hold.onFocus}
            onBlur={() => { hold.onBlur(); setTypedPath(p => p && fitPath(p, ending)) }}
            placeholder={suggested}
            style={{ ...inputStyle, width: '100%', marginTop: 4 }}
          />
        </label>
        <div
          style={{
            display: 'flex',
            justifyContent: 'space-between',
            alignItems: 'center',
            gap: 12,
            marginBottom: 12,
            fontSize: 11,
            color: '#8b949e',
          }}
        >
          <label style={{ display: 'flex', alignItems: 'center', gap: 4, cursor: 'pointer', flexShrink: 0 }}>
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
          {allowed && (
            <span title={`The dashboard may write in: ${allowed}`}
              style={{ minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
              allowed: {allowed}
            </span>
          )}
        </div>

        <div style={{ marginBottom: 16 }}>
          <span style={{ fontSize: 13, color: '#8b949e', display: 'block', marginBottom: 6 }}>
            Topics ({topics.length} of {availableTopics.length}){' '}
            <AllOrNone onAll={() => setPicked(availableTopics)} onNone={() => setPicked([])} />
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

        {problem && (
          <ExportFailure
            message={`Export failed: ${problem.message}`}
            onOverwrite={problem.inUse ? () => handleExport(true) : undefined}
            style={CLASSIC_EXPORT_FAILURE_STYLE}
          />
        )}

        <div style={{ display: 'flex', justifyContent: 'flex-end', alignItems: 'center', gap: 8 }}>
          {wrong && <span role="status" style={{ flex: 1, fontSize: 13, color: '#d29922' }}>{wrong}</span>}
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
            onClick={() => handleExport()}
            disabled={exporting || !!wrong}
            style={{
              background: exporting || wrong ? '#21262d' : '#238636',
              color: '#fff',
              border: 'none',
              borderRadius: 6,
              padding: '8px 16px',
              cursor: exporting || wrong ? 'not-allowed' : 'pointer',
              fontWeight: 600,
            }}
          >
            {exporting ? 'Exporting...' : 'Export'}
          </button>
        </div>
      </div>
    </div>
  )
}
