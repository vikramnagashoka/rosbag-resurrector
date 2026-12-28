import React, { useEffect, useId, useState } from 'react'
import { api, ExportPreset } from '../api'
import AllOrNone from './AllOrNone'
import { InstallBanner, useCapabilities } from './InstallBanner'
import ExportExtras from './ExportExtras'
import ExportFailure, { CLASSIC_EXPORT_FAILURE_STYLE } from './ExportFailure'
import ExportLeftovers, { CLASSIC_LEFTOVERS_STYLE } from './ExportLeftovers'
import SyncSettings from './SyncSettings'
import { SYNC_DEFAULTS } from '../lib/syncSettings'
import { count } from '../lib/format'
import { useDialog } from '../lib/useDialog'
import { useExport, useExportFolder, useTicked } from '../lib/useExport'
import { useSteady } from '../lib/useSystemPaths'
import {
  LEROBOT_DEFAULT_FPS,
  LEROBOT_SYNC_NOTE,
  SYNC_NEEDS_TWO,
  alignsTopics,
  exportError,
  extraGap,
  fpsRoundingHint,
  hasGap,
  installWontFix,
  isLerobot,
  NO_FOLDER,
  noTopicsReason,
  presetOptionLabel,
  presetTopics,
  rateError,
  syncAndRateParams,
} from '../exportOptions'

interface Props {
  bagId: number
  availableTopics: string[]
  // Topics with no decoder: left out of the list, named under it. The server
  // refuses an export that asks for one.
  undecodableTopics?: string[]
  // The camera topics, for presets that take only or none of them.
  imageTopics: string[]
  onClose: () => void
}

// "Extras not installed" only for what installing them fixes; presets the
// extra can't unlock on this interpreter are counted apart.
function allExportsTitle(fixable: number, stuck: number): string {
  if (stuck === 0) return `${count(fixable, 'preset')} unavailable — Zarr / RLDS extras not installed.`
  if (fixable === 0) return `${count(stuck, 'preset')} unavailable on this interpreter.`
  return `${count(fixable, 'preset')} unavailable — extras not installed. ` +
    `${stuck} more can't run on this interpreter.`
}

export default function ExportDialog({ bagId, availableTopics, undecodableTopics = [], imageTopics, onClose }: Props) {
  const dialog = useDialog(onClose)
  const [presets, setPresets] = useState<ExportPreset[]>([])
  const [presetsProblem, setPresetsProblem] = useState<string | null>(null)
  const caps = useCapabilities()
  const allExportsCap = caps?.all_exports ?? null
  const lerobotCap = caps?.lerobot ?? null
  // Each banner offers only the install command that fixes something here;
  // presets it can't fix get their own reason under the preset picker.
  const allExportsGap = extraGap(presets, 'all-exports', caps)
  const lerobotGap = extraGap(presets, 'lerobot', caps)
  const stuckPresets = presets.filter(p => installWontFix(p, caps))
  const [selectedPreset, setSelectedPreset] = useState<string>('')   // '' = manual
  const { ticked: selectedTopics, tick, toggle } = useTicked(availableTopics)
  const [format, setFormat] = useState('parquet')
  const [sync, setSync] = useState(false)
  const [settings, setSettings] = useState(SYNC_DEFAULTS)
  const [downsampleHz, setDownsampleHz] = useState<string>('') // string for empty-state UX
  const { shown: folder, hold } = useSteady(useExportFolder(bagId))
  const [typedDir, setTypedDir] = useState<string | null>(null)
  const outputDir = typedDir ?? folder
  const noFolder = !outputDir.trim()
  const { run, exporting, result, problem } = useExport(
    overwrite => api.exportBag(bagId, {
      topics: selectedTopics, format, output_dir: outputDir,
      ...syncAndRateParams(format, sync, downsampleHz, settings, selectedTopics),
      // The preset fills in what isn't sent; the form's own values win.
      preset: selectedPreset || undefined,
      overwrite,
    }),
    {
      outputOf: r => r.output_path, errorPrefix: 'Export failed',
      form: [bagId, JSON.stringify(selectedTopics), format, outputDir, sync, ...Object.values(settings), downsampleHz, selectedPreset],
    },
  )
  const presetId = useId()
  const formatId = useId()
  const outputDirId = useId()
  const folderNoteId = useId()
  const stuckNoteId = useId()
  const rateId = useId()
  const rateNoteId = useId()
  const syncNoteId = useId()
  const lerobot = isLerobot(format)
  const rateErr = rateError(format, downsampleHz)
  const rateNote = rateErr ?? fpsRoundingHint(format, downsampleHz)
  const blocked = exportError(format, downsampleHz, sync, settings, selectedTopics)
  const canExport = !exporting && selectedTopics.length > 0 && blocked === null && !noFolder

  // Fetch available presets once on mount
  useEffect(() => {
    let cancelled = false
    api.listExportPresets()
      .then(ps => { if (!cancelled) setPresets(ps) })
      .catch(e => { if (!cancelled) setPresetsProblem(String(e?.message ?? e)) })
    return () => { cancelled = true }
  }, [])

  // When a preset is selected, fill in its values (user can still override after)
  function applyPreset(presetName: string) {
    setSelectedPreset(presetName)
    if (!presetName) return
    const p = presets.find(x => x.name === presetName)
    if (!p) return
    setFormat(p.format)
    setSync(p.sync)
    setSettings({ ...SYNC_DEFAULTS, method: p.sync_method })
    setDownsampleHz(p.downsample_hz != null ? String(p.downsample_hz) : '')
    tick(presetTopics(availableTopics, p.topic_filter, imageTopics))
  }

  const overlayStyle: React.CSSProperties = {
    position: 'fixed',
    inset: 0,
    background: 'rgba(0,0,0,0.7)',
    display: 'flex',
    alignItems: 'center',
    justifyContent: 'center',
    zIndex: 100,
  }

  const dialogStyle: React.CSSProperties = {
    background: '#161b22',
    border: '1px solid #30363d',
    borderRadius: 12,
    padding: 24,
    width: 540,
    maxWidth: 'calc(100vw - 16px)',
    maxHeight: '80vh',
    overflow: 'auto',
  }

  const labelStyle: React.CSSProperties = {
    fontSize: 13, color: '#8b949e', display: 'block', marginBottom: 8,
  }
  const fieldStyle: React.CSSProperties = {
    background: '#0d1117',
    border: '1px solid #30363d',
    borderRadius: 6,
    padding: '8px 12px',
    color: '#e1e4e8',
    width: '100%',
    fontSize: 13,
  }

  const selectedPresetMeta = selectedPreset
    ? presets.find(p => p.name === selectedPreset)
    : null

  return (
    <div style={overlayStyle} onClick={onClose}>
      <div {...dialog} aria-label="Export data" style={dialogStyle} onClick={e => e.stopPropagation()}>
        <h2 style={{ fontSize: 18, fontWeight: 600, marginBottom: 16 }}>Export Data</h2>

        {presetsProblem && (
          <div role="alert" style={{ fontSize: 12, color: '#f85149', marginBottom: 16 }}>No presets: {presetsProblem}</div>
        )}
        {presets.length > 0 && (
          <div style={{ marginBottom: 16 }}>
            <label htmlFor={presetId} style={labelStyle}>Preset</label>
            <select
              id={presetId}
              value={selectedPreset}
              onChange={e => applyPreset(e.target.value)}
              aria-describedby={stuckPresets.length > 0 ? stuckNoteId : undefined}
              style={fieldStyle}
            >
              <option value="">— Manual configuration —</option>
              {presets.map(p => (
                <option
                  key={p.name}
                  value={p.name}
                  disabled={!p.available}
                  title={p.unavailable_reason ?? undefined}
                >
                  {presetOptionLabel(p, caps)}
                </option>
              ))}
            </select>
            {selectedPresetMeta && (
              <div style={{ fontSize: 12, color: '#8b949e', marginTop: 6 }}>
                {selectedPresetMeta.description}
              </div>
            )}
          </div>
        )}

        <ExportExtras presets={presets} format={format} style={{ color: '#8b949e', marginBottom: 16 }}>
          {lerobotCap && !lerobotCap.available && hasGap(lerobotGap) && (
            <InstallBanner
              capability={lerobotCap}
              installable={lerobotGap.fixable.length > 0}
              title={lerobotGap.fixable.length > 0
                ? 'LeRobot preset unavailable — LeRobot extra not installed (Python 3.12+).'
                : 'LeRobot preset unavailable on this interpreter.'}
              helperText={lerobotGap.stuck.length > 0
                ? lerobotCap.description
                : <>Writes a LeRobot v3 dataset (state, camera video) that loads directly in LeRobot.</>}
            />
          )}
          {allExportsCap && !allExportsCap.available && hasGap(allExportsGap) && (
            <InstallBanner
              capability={allExportsCap}
              installable={allExportsGap.fixable.length > 0}
              title={allExportsTitle(allExportsGap.fixable.length, allExportsGap.stuck.length)}
              helperText={allExportsGap.stuck.length > 0
                // The backend's explanation of what the extra can't install here.
                ? allExportsCap.description
                : <>Parquet, HDF5, and CSV exports work without this. Install if you need
                    Zarr or RLDS dataset output.</>}
            />
          )}
          {stuckPresets.length > 0 && (
            <div id={stuckNoteId}>
              {stuckPresets.map(p => (
                <div key={p.name} style={{ fontSize: 12, color: '#8b949e', marginTop: 6 }}>
                  <strong>{p.name}</strong>: {p.unavailable_reason}
                </div>
              ))}
            </div>
          )}
        </ExportExtras>

        <div style={{ marginBottom: 16 }}>
          <label htmlFor={formatId} style={labelStyle}>Format</label>
          <select
            id={formatId}
            value={format}
            onChange={e => setFormat(e.target.value)}
            style={fieldStyle}
          >
            <option value="parquet">Parquet</option>
            <option value="hdf5">HDF5</option>
            <option value="csv">CSV</option>
            <option value="numpy">NumPy (.npz)</option>
            <option value="zarr">Zarr</option>
            <option value="lerobot">LeRobot</option>
            <option value="rlds">RLDS</option>
          </select>
        </div>

        <div style={{ marginBottom: 16 }}>
          <label htmlFor={outputDirId} style={labelStyle}>Output directory</label>
          <input
            id={outputDirId}
            type="text"
            value={outputDir}
            {...hold}
            onChange={e => setTypedDir(e.target.value)}
            aria-invalid={noFolder || undefined}
            aria-describedby={noFolder ? folderNoteId : undefined}
            style={noFolder ? { ...fieldStyle, border: '1px solid #f85149' } : fieldStyle}
          />
          {noFolder && <div id={folderNoteId} style={{ fontSize: 12, color: '#f85149', marginTop: 6 }}>{NO_FOLDER}</div>}
        </div>

        <div style={{ marginBottom: 16, display: 'flex', gap: 12 }}>
          <div style={{ flex: 1 }}>
            <label htmlFor={rateId} style={labelStyle}>
              {lerobot
                ? `Frame rate (fps, default ${LEROBOT_DEFAULT_FPS})`
                : 'Downsample (Hz, optional)'}
            </label>
            <input
              id={rateId}
              type="text"
              value={downsampleHz}
              placeholder={lerobot ? String(LEROBOT_DEFAULT_FPS) : 'e.g. 50'}
              onChange={e => setDownsampleHz(e.target.value)}
              aria-invalid={rateErr ? true : undefined}
              aria-describedby={rateNote ? rateNoteId : undefined}
              // Swap the whole `border` shorthand. Layering `borderColor` on
              // it made React clear the shorthand's colour when the error
              // went away, leaving a browser-default border.
              style={rateErr ? { ...fieldStyle, border: '1px solid #f85149' } : fieldStyle}
            />
            {rateNote && (
              <div
                id={rateNoteId}
                style={{ fontSize: 12, color: rateErr ? '#f85149' : '#8b949e', marginTop: 6 }}
              >
                {rateNote}
              </div>
            )}
          </div>
        </div>

        <div style={{ marginBottom: 16 }}>
          <div style={labelStyle}>
            Topics ({selectedTopics.length} of {availableTopics.length} selected){' '}
            <AllOrNone onAll={() => tick(null)} onNone={() => tick([])} />
          </div>
          {availableTopics.map(topic => (
            <label
              key={topic}
              style={{
                display: 'flex',
                alignItems: 'center',
                gap: 6,
                fontSize: 13,
                marginBottom: 4,
                cursor: 'pointer',
              }}
            >
              <input
                type="checkbox"
                checked={selectedTopics.includes(topic)}
                onChange={() => toggle(topic)}
              />
              {topic}
            </label>
          ))}
          {selectedTopics.length === 0 && (
            <div style={{ fontSize: 12, color: '#8b949e', marginTop: 6 }}>
              {noTopicsReason(selectedPresetMeta?.topic_filter, imageTopics)}
            </div>
          )}
          {undecodableTopics.length > 0 && (
            <div style={{ fontSize: 12, color: '#8b949e', marginTop: 6 }}>
              Not exportable (no decoder): {undecodableTopics.join(', ')}.{' '}
              <a href={`/n/nb-bag-${bagId}`} style={{ color: '#58a6ff' }}>This bag&apos;s notebook</a> says why, and
              how to include them if they can be.
            </div>
          )}
        </div>

        <label
          style={{
            display: 'flex',
            alignItems: 'center',
            gap: 8,
            fontSize: 13,
            marginBottom: lerobot || sync ? 6 : 16,
            color: lerobot ? '#8b949e' : undefined,
            cursor: lerobot ? 'not-allowed' : 'pointer',
          }}
        >
          <input
            type="checkbox"
            checked={lerobot || sync}
            disabled={lerobot}
            aria-describedby={lerobot ? syncNoteId : undefined}
            onChange={e => setSync(e.target.checked)}
          />
          Synchronize topics before export
        </label>
        {lerobot && (
          <div id={syncNoteId} style={{ fontSize: 12, color: '#8b949e', marginBottom: 16 }}>
            {LEROBOT_SYNC_NOTE}
          </div>
        )}
        {alignsTopics(format, sync, selectedTopics) ? (
          <SyncSettings
            topics={selectedTopics} value={settings} onChange={change => setSettings(now => ({ ...now, ...change }))}
            row={{ style: { display: 'flex', flexWrap: 'wrap', gap: 12, marginBottom: 16 } }}
            field={{ style: { flex: '1 1 130px', minWidth: 0 } }}
            anchorField={{ style: { flex: '2 1 160px', minWidth: 0 } }}
            name={{ style: labelStyle }} input={{ style: fieldStyle }}
            error={{ style: { flexBasis: '100%', fontSize: 12, color: '#f85149' } }}
          />
        ) : !lerobot && sync && (
          <div style={{ fontSize: 12, color: '#8b949e', marginBottom: 16 }}>{SYNC_NEEDS_TWO}</div>
        )}

        {/* No live role: the success toast is the copy that's announced. */}
        {result && (
          <div
            data-testid="export-result"
            style={{
              background: '#0d2818',
              border: '1px solid #238636',
              borderRadius: 6,
              padding: '8px 12px',
              color: '#3fb950',
              fontSize: 13,
              marginBottom: 16,
            }}
          >
            Exported to {result.output_path}
          </div>
        )}
        {result && <ExportLeftovers result={result} style={CLASSIC_LEFTOVERS_STYLE} />}

        {problem && (
          <ExportFailure
            message={`Export failed: ${problem.message}`}
            onOverwrite={problem.inUse ? () => run(true) : undefined}
            style={CLASSIC_EXPORT_FAILURE_STYLE}
          />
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
            onClick={() => run()}
            disabled={!canExport}
            style={{
              background: canExport ? '#238636' : '#21262d',
              border: 'none',
              borderRadius: 6,
              padding: '8px 16px',
              color: '#fff',
              cursor: canExport ? 'pointer' : 'not-allowed',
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
