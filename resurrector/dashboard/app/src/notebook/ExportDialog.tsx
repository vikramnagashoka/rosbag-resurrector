import React, { useEffect, useId, useState } from 'react'
import { api, Capability, ExportPreset } from '../api'
import AllOrNone from '../components/AllOrNone'
import { useCapabilities } from '../components/InstallBanner'
import ExportExtras from '../components/ExportExtras'
import ExportFailure from '../components/ExportFailure'
import ExportLeftovers from '../components/ExportLeftovers'
import SyncSettings from '../components/SyncSettings'
import { SYNC_DEFAULTS } from '../lib/syncSettings'
import { count } from '../lib/format'
import { useDialog } from '../lib/useDialog'
import { useExport, useExportFolder, useTicked } from '../lib/useExport'
import { useSteady } from '../lib/useSystemPaths'
import CopyCommand from './CopyCommand'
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

// Warm-themed export dialog for the notebook. Same workflow as the classic
// ExportDialog (preset / format / topics / sync / downsample → /api/bags/:id/
// export) in the notebook paper palette. Opened from the notebook header.

// An extra's install command and its note: for a uvx copy or the desktop
// app the command alone doesn't make the extra stick.
function InstallCommand({ capability }: { capability: Capability }) {
  return (
    <>
      <CopyCommand cmd={capability.install_command} />
      {capability.install_note && <div className="nb-bridge-banner-note">{capability.install_note}</div>}
    </>
  )
}

export default function ExportDialog({
  bagId, availableTopics, undecodableTopics = [], imageTopics, onClose,
}: {
  bagId: number
  availableTopics: string[]
  // Topics with no decoder: left out of the list, named under it.
  undecodableTopics?: string[]
  // The camera topics, for presets that take only or none of them.
  imageTopics: string[]
  onClose: () => void
}) {
  const dialog = useDialog(onClose)
  const [presets, setPresets] = useState<ExportPreset[]>([])
  const [presetsProblem, setPresetsProblem] = useState<string | null>(null)
  const caps = useCapabilities()
  const allExportsCap = caps?.all_exports ?? null
  const lerobotCap = caps?.lerobot ?? null
  const [selectedPreset, setSelectedPreset] = useState('')
  const { ticked: selectedTopics, tick, toggle } = useTicked(availableTopics)
  const [format, setFormat] = useState('parquet')
  const [sync, setSync] = useState(false)
  const [settings, setSettings] = useState(SYNC_DEFAULTS)
  const [downsampleHz, setDownsampleHz] = useState('')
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
  const stuckNoteId = useId()
  const rateId = useId()
  const folderId = useId()
  const folderNoteId = useId()
  const rateNoteId = useId()
  const syncNoteId = useId()
  const lerobot = isLerobot(format)
  const rateErr = rateError(format, downsampleHz)
  const rateNote = rateErr ?? fpsRoundingHint(format, downsampleHz)
  const blocked = exportError(format, downsampleHz, sync, settings, selectedTopics)

  useEffect(() => {
    let cancelled = false
    api.listExportPresets()
      .then(ps => { if (!cancelled) setPresets(ps) })
      .catch(e => { if (!cancelled) setPresetsProblem(String(e?.message ?? e)) })
    return () => { cancelled = true }
  }, [])

  function applyPreset(name: string) {
    setSelectedPreset(name)
    if (!name) return
    const p = presets.find(x => x.name === name)
    if (!p) return
    setFormat(p.format); setSync(p.sync)
    setSettings({ ...SYNC_DEFAULTS, method: p.sync_method })
    setDownsampleHz(p.downsample_hz != null ? String(p.downsample_hz) : '')
    tick(presetTopics(availableTopics, p.topic_filter, imageTopics))
  }

  const presetMeta = selectedPreset ? presets.find(p => p.name === selectedPreset) : null
  // Split unavailable presets per extra so each banner names the install
  // command that actually unlocks them, and offers it only where it does.
  // Presets it can't unlock on this interpreter get their reason under the
  // preset picker instead.
  const allExportsGap = extraGap(presets, 'all-exports', caps)
  const lerobotGap = extraGap(presets, 'lerobot', caps)
  const stuckPresets = presets.filter(p => installWontFix(p, caps))
  const nAllExports = allExportsGap.fixable.length
  const nAllExportsStuck = allExportsGap.stuck.length
  const needs = nAllExports === 1 ? 'needs' : 'need'

  return (
    <div className="nb-modal-backdrop" onClick={onClose}>
      <div {...dialog} aria-label="Export data" className="nb-modal nb-export" onClick={e => e.stopPropagation()}>
        <h2 className="nb-panel-title">Export data</h2>

        {presetsProblem && <div role="alert" className="nb-export-hint">No presets: {presetsProblem}</div>}
        {presets.length > 0 && (
          // A div, not a wrapping <label>: the notes below must not become
          // part of the select's name.
          <div className="nb-modal-field">
            <label htmlFor={presetId}>Preset</label>
            <select
              id={presetId}
              value={selectedPreset}
              onChange={e => applyPreset(e.target.value)}
              aria-describedby={stuckPresets.length > 0 ? stuckNoteId : undefined}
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
            {presetMeta && <div className="nb-export-hint">{presetMeta.description}</div>}
          </div>
        )}

        <ExportExtras presets={presets} format={format}>
          {lerobotCap && !lerobotCap.available && hasGap(lerobotGap) && (
            <div className="nb-bridge-banner">
              <div className="nb-bridge-banner-title">
                {lerobotGap.fixable.length > 0
                  ? 'The LeRobot preset needs the LeRobot extra.'
                  : 'The LeRobot preset is unavailable on this interpreter.'}
              </div>
              <div className="nb-bridge-banner-body">
                {lerobotGap.stuck.length > 0
                  ? lerobotCap.description
                  : 'Writes a LeRobot v3 dataset (state, camera video) that loads directly in LeRobot. Needs Python 3.12+.'}
              </div>
              {lerobotGap.fixable.length > 0 && <InstallCommand capability={lerobotCap} />}
            </div>
          )}
          {allExportsCap && !allExportsCap.available && hasGap(allExportsGap) && (
            <div className="nb-bridge-banner">
              <div className="nb-bridge-banner-title">
                {nAllExportsStuck === 0
                  ? `${count(nAllExports, 'preset')} ${needs} the Zarr / RLDS extras.`
                  : nAllExports === 0
                    ? `${count(nAllExportsStuck, 'preset')} unavailable on this interpreter.`
                    : `${count(nAllExports, 'preset')} ${needs} the [all-exports] extra; ${nAllExportsStuck} more can't run on this interpreter.`}
              </div>
              <div className="nb-bridge-banner-body">
                {nAllExportsStuck > 0
                  // The backend's explanation of what the extra can't install here.
                  ? allExportsCap.description
                  : 'Parquet, HDF5, and CSV work without them. Install for Zarr or RLDS output.'}
              </div>
              {nAllExports > 0 && <InstallCommand capability={allExportsCap} />}
            </div>
          )}
          {stuckPresets.length > 0 && (
            <div id={stuckNoteId}>
              {stuckPresets.map(p => (
                <div key={p.name} className="nb-export-hint">
                  <strong>{p.name}</strong>: {p.unavailable_reason}
                </div>
              ))}
            </div>
          )}
        </ExportExtras>

        <div className="nb-export-row">
          <label className="nb-modal-field" style={{ flex: 1 }}>
            <span>Format</span>
            <select value={format} onChange={e => setFormat(e.target.value)}>
              <option value="parquet">Parquet</option>
              <option value="hdf5">HDF5</option>
              <option value="csv">CSV</option>
              <option value="numpy">NumPy (.npz)</option>
              <option value="zarr">Zarr</option>
              <option value="lerobot">LeRobot</option>
              <option value="rlds">RLDS</option>
            </select>
          </label>
          {/* A div, not a wrapping <label>: the note below must describe the
              input (aria-describedby), not become part of its name. */}
          <div className="nb-modal-field" style={{ width: 140 }}>
            <label htmlFor={rateId}>{lerobot ? 'Frame rate (fps)' : 'Downsample (Hz)'}</label>
            <input
              id={rateId}
              value={downsampleHz}
              placeholder={lerobot ? `default ${LEROBOT_DEFAULT_FPS}` : 'e.g. 50'}
              onChange={e => setDownsampleHz(e.target.value)}
              aria-invalid={rateErr ? true : undefined}
              aria-describedby={rateNote ? rateNoteId : undefined}
            />
            {rateNote && (
              <div id={rateNoteId} className={rateErr ? 'nb-export-hint is-error' : 'nb-export-hint'}>
                {rateNote}
              </div>
            )}
          </div>
        </div>

        <div className="nb-modal-field">
          <label htmlFor={folderId}>Output directory</label>
          <input
            id={folderId}
            value={outputDir}
            {...hold}
            onChange={e => setTypedDir(e.target.value)}
            aria-invalid={noFolder || undefined}
            aria-describedby={noFolder ? folderNoteId : undefined}
          />
          {noFolder && <div id={folderNoteId} className="nb-export-hint is-error">{NO_FOLDER}</div>}
        </div>

        <div className="nb-modal-field">
          <span>
            Topics ({selectedTopics.length} of {availableTopics.length}){' '}
            <AllOrNone onAll={() => tick(null)} onNone={() => tick([])} />
          </span>
          <div className="nb-export-topics">
            {availableTopics.map(topic => (
              <label key={topic} className="nb-export-topic">
                <input type="checkbox" checked={selectedTopics.includes(topic)} onChange={() => toggle(topic)} />
                {topic}
              </label>
            ))}
          </div>
          {selectedTopics.length === 0 && (
            <div className="nb-export-hint">{noTopicsReason(presetMeta?.topic_filter, imageTopics)}</div>
          )}
          {undecodableTopics.length > 0 && (
            <div className="nb-export-hint">
              Not exportable (no decoder): {undecodableTopics.join(', ')}. The notice above
              the notebook says why, and how to include them if they can be.
            </div>
          )}
        </div>

        <label className={lerobot ? 'nb-export-sync is-disabled' : 'nb-export-sync'}>
          <input
            type="checkbox"
            checked={lerobot || sync}
            disabled={lerobot}
            aria-describedby={lerobot ? syncNoteId : undefined}
            onChange={e => setSync(e.target.checked)}
          />
          Synchronize topics before export
        </label>
        {lerobot && <div id={syncNoteId} className="nb-export-hint">{LEROBOT_SYNC_NOTE}</div>}
        {alignsTopics(format, sync, selectedTopics) ? (
          <SyncSettings
            topics={selectedTopics} value={settings} onChange={change => setSettings(now => ({ ...now, ...change }))}
            row={{ className: 'nb-export-row', style: { flexWrap: 'wrap', rowGap: 0 } }}
            field={{ className: 'nb-modal-field', style: { flex: '1 1 130px', minWidth: 0 } }}
            anchorField={{ className: 'nb-modal-field', style: { flex: '2 1 160px', minWidth: 0 } }}
            error={{ className: 'nb-export-hint is-error', style: { flexBasis: '100%', margin: '0 0 6px' } }}
          />
        ) : !lerobot && sync && <div className="nb-export-hint">{SYNC_NEEDS_TWO}</div>}

        {/* No live role: the success toast is the copy that's announced. */}
        {result && <div className="nb-export-result" data-testid="export-result">Exported to {result.output_path}</div>}
        {result && <ExportLeftovers className="nb-export-left" result={result} />}
        {problem && (
          <ExportFailure
            className="nb-export-error"
            message={`Export failed: ${problem.message}`}
            onOverwrite={problem.inUse ? () => run(true) : undefined}
          />
        )}

        <div className="nb-modal-actions">
          <button className="nb-btn" onClick={onClose}>Close</button>
          <button
            className="nb-btn nb-btn-accent"
            onClick={() => run()}
            disabled={exporting || selectedTopics.length === 0 || blocked !== null || noFolder}
          >{exporting ? 'Exporting…' : 'Export'}</button>
        </div>
      </div>
    </div>
  )
}
