import React, { useState } from 'react'
import { useDatasets } from '../../lib/useDatasets'
import { addVersionHint, useCliPrefix } from '../../lib/cliCommand'
import { useDialog } from '../../lib/useDialog'
import NotebookPageShell from '../NotebookPageShell'
import ExportFailure from '../../components/ExportFailure'
import ExportLeftovers from '../../components/ExportLeftovers'
import NewVersion from '../../components/NewVersion'
import VersionContents, { AddedNotes } from '../../components/VersionContents'
import { count, fmtWhen } from '../../lib/format'
import CopyCommand from '../CopyCommand'

// Warm-themed port of the classic Datasets page. Same workflow (list /
// create / delete / versions / export) in the notebook paper palette.

function NewDataset({ onCreate, onClose }: {
  onCreate: (name: string, description: string) => Promise<boolean>
  onClose: () => void
}) {
  const dialog = useDialog(onClose)
  const [name, setName] = useState('')
  const [description, setDescription] = useState('')

  async function submit(e: React.FormEvent) {
    e.preventDefault()
    if (name.trim() && await onCreate(name.trim(), description)) onClose()
  }

  return (
    <div className="nb-modal-backdrop" onClick={onClose}>
      <div {...dialog} aria-label="New dataset" className="nb-modal" onClick={e => e.stopPropagation()}>
        <form onSubmit={submit}>
          <h2 className="nb-panel-title">New dataset</h2>
          <label className="nb-modal-field">
            <span>Name</span>
            <input value={name} autoFocus placeholder="pick-and-place-v1" onChange={e => setName(e.target.value)} />
          </label>
          <label className="nb-modal-field">
            <span>Description (optional)</span>
            <textarea value={description} onChange={e => setDescription(e.target.value)} />
          </label>
          <div className="nb-modal-actions">
            <button type="button" className="nb-btn" onClick={onClose}>Cancel</button>
            <button type="submit" className="nb-btn nb-btn-accent" disabled={!name.trim()}>Create</button>
          </div>
        </form>
      </div>
    </div>
  )
}

export default function DatasetsPage() {
  const cliPrefix = useCliPrefix()
  const ds = useDatasets()
  const { selected, exported } = ds
  const [creating, setCreating] = useState(false)
  const [adding, setAdding] = useState(false)

  return (
    <NotebookPageShell
      title="Datasets"
      subtitle="Versioned dataset collections for ML training pipelines."
      actions={<button className="nb-btn nb-btn-accent" onClick={() => setCreating(true)}>New dataset</button>}
    >
      {ds.loadError && (
        <div className="nb-export-error nb-ds-export-error" role="alert">Couldn’t read the datasets. {ds.loadError}</div>
      )}
      {/* Page level, not in the selected dataset's panel, so it stays on
          screen whichever dataset is selected. */}
      {ds.failed && (
        <ExportFailure
          className="nb-export-error nb-ds-export-error" message={ds.failed.message} onOverwrite={ds.overwrite}
        />
      )}
      <AddedNotes added={ds.added} className="nb-export-left nb-ds-export-error" />
      {exported && (
        <div className="nb-ds-export-error">
          <div className="nb-export-result" data-testid="export-result">Exported to {exported.output}</div>
          <ExportLeftovers className="nb-export-left" result={exported} />
        </div>
      )}
      <div className="nb-ds-grid">
        <div>
          {ds.datasets.length === 0 ? !ds.loadError && (
            <div className="nb-panel nb-panel-empty">
              No datasets yet. Click “New dataset” to create one.
            </div>
          ) : (
            ds.datasets.map(d => (
              // Two buttons side by side: one inside the other can't be
              // reached with the keyboard.
              <div key={d.id} className={`nb-ds-item${selected?.id === d.id ? ' active' : ''}`}>
                <button className="nb-ds-open" aria-pressed={selected?.id === d.id} onClick={() => ds.select(d.name)}>
                  <span className="nb-ds-name">{d.name}</span>
                  {d.description && <span className="nb-ds-desc">{d.description}</span>}
                  <span className="nb-ds-meta">{count(d.versions?.length ?? 0, 'version')}</span>
                </button>
                <button
                  className="nb-ds-del" aria-label={`Delete ${d.name}`} title="Delete dataset"
                  onClick={() => ds.remove(d.name)}
                >✕</button>
              </div>
            ))
          )}
        </div>

        <div>
          {selected ? (
            <div className="nb-panel">
              <h2 className="nb-panel-title">{selected.name}</h2>
              {selected.description && <p className="nb-panel-sub">{selected.description}</p>}

              <label className="nb-ds-exportrow">
                <span>Export output dir</span>
                <input className="nb-scan-input" value={ds.exportPath} {...ds.holdExportPath} onChange={e => ds.setExportPath(e.target.value)} />
              </label>

              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                <h3 className="nb-panel-h3">Versions</h3>
                <button className="nb-btn nb-btn-sm" onClick={() => setAdding(true)}>New version</button>
              </div>
              {!selected.versions || selected.versions.length === 0 ? (
                <div className="nb-panel-empty nb-panel-empty-dashed">
                  <p style={{ margin: '0 0 10px' }}>No versions yet. A version is a set of bags and how to export them. Add one here, or in a terminal:</p>
                  <CopyCommand cmd={addVersionHint(cliPrefix, selected.name)} />
                </div>
              ) : (
                <table className="nb-dtable">
                  <thead>
                    <tr><th>Version</th><th>Holds</th><th>Format</th><th>Created</th><th /></tr>
                  </thead>
                  <tbody>
                    {selected.versions.map(v => (
                      <tr key={v.version}>
                        <td className="nb-td-accent">{v.version}</td>
                        <td><VersionContents version={v} bags={ds.bags} /></td>
                        <td>{v.export_format}</td>
                        <td className="nb-td-muted">{fmtWhen(v.created_at)}</td>
                        <td className="nb-td-right">
                          <button
                            className="nb-btn nb-btn-accent nb-btn-sm" disabled={ds.exporting}
                            aria-label={`Export ${selected.name} ${v.version}`}
                            onClick={() => ds.exportVersion(selected.name, v.version)}
                          >Export</button>
                          <button
                            className="nb-btn nb-btn-sm" aria-label={`Delete ${selected.name} ${v.version}`}
                            onClick={() => ds.removeVersion(selected.name, v.version)}
                          >Delete</button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </div>
          ) : (
            <div className="nb-panel nb-panel-empty">Select a dataset to view its versions.</div>
          )}
        </div>
      </div>

      {adding && selected && (
        <NewVersion
          dataset={selected.name} taken={(selected.versions ?? []).map(v => v.version)}
          onAdd={body => ds.addVersion(selected.name, body)} onClose={() => setAdding(false)}
        />
      )}
      {creating && <NewDataset onCreate={ds.create} onClose={() => setCreating(false)} />}
    </NotebookPageShell>
  )
}
