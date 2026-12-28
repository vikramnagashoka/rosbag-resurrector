import React, { useState } from 'react'
import { addVersionHint, useCliPrefix } from '../lib/cliCommand'
import { useDatasets } from '../lib/useDatasets'
import { useDialog } from '../lib/useDialog'
import { useTitle } from '../lib/useTitle'
import ExportFailure, { CLASSIC_EXPORT_FAILURE_STYLE } from '../components/ExportFailure'
import ExportLeftovers, { CLASSIC_LEFTOVERS_STYLE } from '../components/ExportLeftovers'
import NewVersion from '../components/NewVersion'
import VersionContents, { AddedNotes } from '../components/VersionContents'
import { count, fmtWhen } from '../lib/format'

const fieldStyle: React.CSSProperties = {
  width: '100%',
  background: '#0d1117',
  border: '1px solid #30363d',
  borderRadius: 6,
  padding: '8px 12px',
  color: '#e1e4e8',
  marginTop: 4,
}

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
    <div
      onClick={onClose}
      style={{
        position: 'fixed',
        inset: 0,
        background: 'rgba(0,0,0,0.7)',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        zIndex: 100,
      }}
    >
      <div
        {...dialog}
        aria-label="New dataset"
        onClick={e => e.stopPropagation()}
        style={{ background: '#161b22', border: '1px solid #30363d', borderRadius: 8, padding: 24, width: 420, maxWidth: '100%' }}
      >
        <form onSubmit={submit}>
          <h2 style={{ fontSize: 18, fontWeight: 600, marginBottom: 16 }}>New dataset</h2>
          <label style={{ display: 'block', marginBottom: 12 }}>
            <span style={{ fontSize: 13, color: '#8b949e' }}>Name</span>
            <input
              value={name} autoFocus placeholder="pick-and-place-v1"
              onChange={e => setName(e.target.value)} style={fieldStyle}
            />
          </label>
          <label style={{ display: 'block', marginBottom: 16 }}>
            <span style={{ fontSize: 13, color: '#8b949e' }}>Description (optional)</span>
            <textarea
              value={description} onChange={e => setDescription(e.target.value)}
              style={{ ...fieldStyle, minHeight: 72, fontFamily: 'inherit' }}
            />
          </label>
          <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
            <button
              type="button"
              onClick={onClose}
              style={{ background: '#21262d', border: '1px solid #30363d', borderRadius: 6, padding: '6px 14px', color: '#e1e4e8', cursor: 'pointer' }}
            >
              Cancel
            </button>
            <button
              type="submit"
              disabled={!name.trim()}
              style={{ background: name.trim() ? '#238636' : '#21262d', border: 'none', borderRadius: 6, padding: '6px 14px', color: name.trim() ? '#fff' : '#8b949e', cursor: name.trim() ? 'pointer' : 'not-allowed' }}
            >
              Create
            </button>
          </div>
        </form>
      </div>
    </div>
  )
}

export default function Datasets() {
  useTitle('Datasets')
  const cliPrefix = useCliPrefix()
  const ds = useDatasets()
  const { selected, exported } = ds
  const [creating, setCreating] = useState(false)
  const [adding, setAdding] = useState(false)

  return (
    <div>
      <div
        style={{
          display: 'flex',
          justifyContent: 'space-between',
          alignItems: 'center',
          marginBottom: 24,
        }}
      >
        <div>
          <h1 style={{ fontSize: 24, fontWeight: 600 }}>Datasets</h1>
          <p style={{ color: '#8b949e', fontSize: 14, marginTop: 4 }}>
            Versioned dataset collections for ML training pipelines.
          </p>
        </div>
        <button
          onClick={() => setCreating(true)}
          style={{
            background: '#238636',
            color: '#fff',
            border: 'none',
            borderRadius: 6,
            padding: '8px 16px',
            cursor: 'pointer',
            fontSize: 14,
          }}
        >
          New dataset
        </button>
      </div>

      {ds.loadError && (
        <p role="alert" style={{ color: '#ffa198', marginBottom: 24, overflowWrap: 'anywhere' }}>
          Couldn't read the datasets. {ds.loadError}
        </p>
      )}
      {/* Page level, not in the selected dataset's panel, so it stays on
          screen whichever dataset is selected. */}
      {ds.failed && (
        <ExportFailure
          message={ds.failed.message}
          onOverwrite={ds.overwrite}
          style={{ ...CLASSIC_EXPORT_FAILURE_STYLE, marginBottom: 24 }}
        />
      )}
      <AddedNotes added={ds.added} style={{ ...CLASSIC_LEFTOVERS_STYLE, marginBottom: 24 }} />
      {exported && (
        <div style={{ marginBottom: 24 }}>
          <div data-testid="export-result" style={{ color: '#3fb950', fontSize: 13, overflowWrap: 'anywhere', marginBottom: 6 }}>
            Exported to {exported.output}
          </div>
          <ExportLeftovers result={exported} style={CLASSIC_LEFTOVERS_STYLE} />
        </div>
      )}

      <div
        style={{
          display: 'grid',
          gridTemplateColumns: 'minmax(0, 1fr) minmax(0, 2fr)',
          gap: 24,
        }}
      >
        <div>
          {ds.datasets.length === 0 ? !ds.loadError && (
            <div
              style={{
                background: '#161b22',
                border: '1px solid #30363d',
                borderRadius: 8,
                padding: 24,
                color: '#8b949e',
                textAlign: 'center',
              }}
            >
              No datasets yet. Click "New dataset" to create one.
            </div>
          ) : (
            ds.datasets.map(d => (
              <div
                key={d.id}
                style={{
                  display: 'flex',
                  alignItems: 'flex-start',
                  background: '#161b22',
                  border: selected?.id === d.id ? '1px solid #1f6feb' : '1px solid #30363d',
                  borderRadius: 8,
                  marginBottom: 8,
                }}
              >
                <button
                  aria-pressed={selected?.id === d.id}
                  onClick={() => ds.select(d.name)}
                  style={{
                    flex: 1, minWidth: 0, padding: 12, textAlign: 'left', overflowWrap: 'anywhere',
                    background: 'transparent', border: 'none', color: '#8b949e', fontSize: 12, cursor: 'pointer',
                  }}
                >
                  <strong style={{ display: 'block', color: '#58a6ff', fontSize: 14 }}>{d.name}</strong>
                  {d.description && <span style={{ display: 'block', marginTop: 4 }}>{d.description}</span>}
                  <span style={{ display: 'block', fontSize: 11, marginTop: 4 }}>{count(d.versions?.length ?? 0, 'version')}</span>
                </button>
                <button
                  aria-label={`Delete ${d.name}`}
                  title="Delete dataset"
                  onClick={() => ds.remove(d.name)}
                  style={{ background: 'transparent', border: 'none', padding: 12, color: '#8b949e', cursor: 'pointer' }}
                >
                  ✕
                </button>
              </div>
            ))
          )}
        </div>

        <div>
          {selected ? (
            <div
              style={{
                background: '#161b22',
                border: '1px solid #30363d',
                borderRadius: 8,
                padding: 16,
              }}
            >
              <h2 style={{ fontSize: 18, fontWeight: 600, marginBottom: 8, overflowWrap: 'anywhere' }}>
                {selected.name}
              </h2>
              {selected.description && (
                <p style={{ color: '#8b949e', fontSize: 14, marginBottom: 16 }}>
                  {selected.description}
                </p>
              )}

              <div style={{ marginBottom: 16 }}>
                <label htmlFor="dataset-export-dir" style={{ fontSize: 13, color: '#8b949e', marginRight: 8 }}>
                  Export output dir:
                </label>
                <input
                  id="dataset-export-dir"
                  value={ds.exportPath}
                  {...ds.holdExportPath}
                  onChange={e => ds.setExportPath(e.target.value)}
                  style={{
                    background: '#0d1117',
                    border: '1px solid #30363d',
                    borderRadius: 6,
                    padding: '4px 10px',
                    color: '#e1e4e8',
                    fontSize: 13,
                    width: 280,
                    maxWidth: '100%',
                  }}
                />
              </div>

              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 8 }}>
                <h3 style={{ fontSize: 14, color: '#8b949e' }}>Versions</h3>
                <button
                  onClick={() => setAdding(true)}
                  style={{ background: '#21262d', border: '1px solid #30363d', borderRadius: 6, padding: '4px 12px', color: '#e1e4e8', cursor: 'pointer', fontSize: 12 }}
                >
                  New version
                </button>
              </div>
              {!selected.versions || selected.versions.length === 0 ? (
                <div
                  style={{
                    background: '#0d1117',
                    border: '1px dashed #30363d',
                    borderRadius: 6,
                    padding: 16,
                    color: '#8b949e',
                    fontSize: 13,
                    textAlign: 'center',
                  }}
                >
                  No versions yet. A version is a set of bags and how to export them. Add one here, or in a terminal:
                  <code style={{ display: 'block', marginTop: 8, overflowWrap: 'anywhere' }}>{addVersionHint(cliPrefix, selected.name)}</code>
                </div>
              ) : (
                <table style={{ width: '100%', borderCollapse: 'collapse', fontSize: 13 }}>
                  <thead>
                    <tr style={{ borderBottom: '1px solid #30363d' }}>
                      <th style={{ padding: '6px 8px', textAlign: 'left', color: '#8b949e' }}>Version</th>
                      <th style={{ padding: '6px 8px', textAlign: 'left', color: '#8b949e' }}>Holds</th>
                      <th style={{ padding: '6px 8px', textAlign: 'left', color: '#8b949e' }}>Format</th>
                      <th style={{ padding: '6px 8px', textAlign: 'left', color: '#8b949e' }}>Created</th>
                      <th style={{ padding: '6px 8px', textAlign: 'right' }} />
                    </tr>
                  </thead>
                  <tbody>
                    {selected.versions.map(v => (
                      <tr key={v.version} style={{ borderBottom: '1px solid #21262d', verticalAlign: 'top' }}>
                        <td style={{ padding: '6px 8px', color: '#58a6ff' }}>{v.version}</td>
                        <td style={{ padding: '6px 8px' }}><VersionContents version={v} bags={ds.bags} /></td>
                        <td style={{ padding: '6px 8px' }}>{v.export_format}</td>
                        <td style={{ padding: '6px 8px', color: '#8b949e' }}>{fmtWhen(v.created_at)}</td>
                        <td style={{ padding: '6px 8px', textAlign: 'right', whiteSpace: 'nowrap' }}>
                          <button
                            onClick={() => ds.exportVersion(selected.name, v.version)}
                            disabled={ds.exporting}
                            aria-label={`Export ${selected.name} ${v.version}`}
                            style={{
                              background: '#238636',
                              color: '#fff',
                              border: 'none',
                              borderRadius: 6,
                              padding: '4px 12px',
                              cursor: 'pointer',
                              fontSize: 12,
                              marginRight: 4,
                            }}
                          >
                            Export
                          </button>
                          <button
                            onClick={() => ds.removeVersion(selected.name, v.version)}
                            aria-label={`Delete ${selected.name} ${v.version}`}
                            style={{
                              background: 'transparent',
                              border: '1px solid #30363d',
                              borderRadius: 6,
                              padding: '4px 8px',
                              color: '#8b949e',
                              cursor: 'pointer',
                              fontSize: 12,
                            }}
                          >
                            Delete
                          </button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </div>
          ) : (
            <div
              style={{
                background: '#161b22',
                border: '1px solid #30363d',
                borderRadius: 8,
                padding: 32,
                color: '#8b949e',
                textAlign: 'center',
              }}
            >
              Select a dataset to view its versions.
            </div>
          )}
        </div>
      </div>

      {adding && selected && (
        <NewVersion
          classic dataset={selected.name} taken={(selected.versions ?? []).map(v => v.version)}
          onAdd={body => ds.addVersion(selected.name, body)} onClose={() => setAdding(false)}
        />
      )}
      {creating && <NewDataset onCreate={ds.create} onClose={() => setCreating(false)} />}
    </div>
  )
}
