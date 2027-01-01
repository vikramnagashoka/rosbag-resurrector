import React, { useEffect, useId, useRef, useState } from 'react'
import { api, Bag, bagLabel, NewDatasetVersion } from '../api'
import { LEROBOT_DEFAULT_FPS, fpsRoundingHint, isLerobot, rateError, syncAndRateParams } from '../exportOptions'
import { useDialog } from '../lib/useDialog'
import { useBags } from '../lib/useBags'
import type { VersionProblem } from '../lib/useDatasets'
import { SYNC_DEFAULTS, SYNC_METHODS, readSettings, toleranceError } from '../lib/syncSettings'
import BagPicker from './BagPicker'
import SyncSettings from './SyncSettings'

// Adds a version to a dataset, for both Datasets pages: which bags, which of
// the topics they share, and how to export them. Writes no data; Export on
// the version's row does. The same as `resurrector dataset add-version`.

const FORMATS: [string, string][] = [
  ['parquet', 'Parquet'], ['hdf5', 'HDF5'], ['csv', 'CSV'], ['numpy', 'NumPy (.npz)'], ['zarr', 'Zarr'],
  ['lerobot', 'LeRobot'], ['rlds', 'RLDS'],
]

const CLASSIC: Record<string, React.CSSProperties> = {
  backdrop: {
    position: 'fixed', inset: 0, background: 'rgba(0,0,0,0.7)', zIndex: 100,
    display: 'flex', alignItems: 'center', justifyContent: 'center',
  },
  box: {
    background: '#161b22', border: '1px solid #30363d', borderRadius: 8, padding: 24,
    width: 560, maxWidth: '100%', maxHeight: '88vh', overflowY: 'auto',
  },
  title: { fontSize: 18, fontWeight: 600, marginBottom: 12, overflowWrap: 'anywhere' },
  field: { display: 'block', margin: '12px 0', minWidth: 0 },
  name: { display: 'block', fontSize: 13, color: '#8b949e', marginBottom: 4 },
  input: {
    width: '100%', background: '#0d1117', border: '1px solid #30363d', borderRadius: 6,
    padding: '8px 12px', color: '#e1e4e8', fontSize: 13,
  },
  topics: { border: '1px solid #30363d', borderRadius: 6, padding: '8px 10px', background: '#0d1117', maxHeight: 200, overflowY: 'auto' },
  topic: { display: 'flex', gap: 8, alignItems: 'center', fontSize: 13, padding: '2px 0', overflowWrap: 'anywhere' },
  note: { fontSize: 12, color: '#8b949e', marginTop: 6 },
  wrong: { fontSize: 12, color: '#f85149', marginTop: 6 },
  error: { fontSize: 13, color: '#e1e4e8', border: '1px solid #f85149', borderRadius: 6, padding: '8px 12px', marginTop: 12, overflowWrap: 'anywhere' },
  button: { background: '#21262d', border: '1px solid #30363d', borderRadius: 6, padding: '6px 14px', color: '#e1e4e8', cursor: 'pointer' },
  primary: { background: '#238636', border: 'none', borderRadius: 6, padding: '6px 14px', color: '#fff', cursor: 'pointer' },
}
const NOTEBOOK: Record<string, string> = {
  backdrop: 'nb-modal-backdrop', box: 'nb-modal nb-export', title: 'nb-panel-title', field: 'nb-modal-field',
  topics: 'nb-export-topics', topic: 'nb-export-topic', note: 'nb-export-hint', wrong: 'nb-export-hint is-error', error: 'nb-export-error',
  button: 'nb-btn', primary: 'nb-btn nb-btn-accent',
}

/** Topics every bag recorded, and those only some of them did. */
export function sharedTopics(bags: Pick<Bag, 'topics'>[]): { shared: string[]; some: string[] } {
  const count = new Map<string, number>()
  for (const bag of bags) for (const t of bag.topics) count.set(t.name, (count.get(t.name) ?? 0) + 1)
  const names = [...count.keys()].sort()
  return {
    shared: names.filter(n => count.get(n) === bags.length),
    some: names.filter(n => count.get(n) !== bags.length),
  }
}

export default function NewVersion({ dataset, taken, onAdd, onClose, classic = false }: {
  dataset: string
  taken: string[]      // the versions it has
  onAdd: (body: NewDatasetVersion) => Promise<VersionProblem | null>   // why it didn't, or null
  onClose: () => void
  classic?: boolean
}) {
  const dialog = useDialog(onClose)
  const { data: bags, problem } = useBags()
  const [version, setVersion] = useState(taken.length ? '' : '1.0')
  const [ids, setIds] = useState<number[]>([])
  const [off, setOff] = useState<string[]>([])          // unticked topics
  const [undecodable, setUndecodable] = useState<string[]>([])
  const [actions, setActions] = useState<string[]>([])
  const [format, setFormat] = useState('parquet')
  const [sync, setSync] = useState('')
  const [settings, setSettings] = useState(SYNC_DEFAULTS)   // but the method, which is `sync`
  const [rate, setRate] = useState('')
  const [task, setTask] = useState('')
  const [adding, setAdding] = useState(false)
  const [error, setError] = useState<(VersionProblem & { of: string }) | null>(null)

  const look = (name: string) => (classic ? { style: CLASSIC[name] } : { className: NOTEBOOK[name] })
  const chosen = ids.flatMap(id => bags?.find(b => b.id === id) ?? [])
  const { shared, some } = sharedTopics(chosen)
  // A type without a decoder can't be exported: the export would refuse.
  useEffect(() => {
    let live = true
    Promise.all(ids.map(id => api.getBagDecoders(id))).then(
      all => { if (live) setUndecodable([...new Set(all.flatMap(d => d.undecodable.map(u => u.topic)))]) },
      () => { /* the export says so */ },
    )
    return () => { live = false }
  }, [ids])
  const topics = shared.filter(t => !undecodable.includes(t))
  const ticked = topics.filter(t => !off.includes(t))
  const episodes = format === 'lerobot' || format === 'rlds'
  const synced = ticked.length > 1 && !isLerobot(format) ? sync : ''   // one topic has nothing to line up with
  const rateErr = rateError(format, rate)
  const rateNote = rateErr ?? fpsRoundingHint(format, rate)
  const rateNoteId = useId()
  const wrong = rateErr ?? (synced ? toleranceError(settings.tolerance) : null)   // said at the field
  const exists = taken.includes(version.trim())
  const missing = !version.trim() ? 'Give the version a name.'
    : exists ? `“${dataset}” already has a version ${version.trim()}.`
      : !chosen.length ? 'Pick at least one bag.'
        : !ticked.length ? 'Tick at least one topic.' : wrong && 'A field above isn’t right yet.'

  const aligned = synced && !wrong ? readSettings({ ...settings, method: synced }, ticked) : null
  const asked = {
    bag_refs: chosen.map(b => ({ path: b.path })),
    topics: ticked,
    action_topics: episodes ? actions.filter(t => ticked.includes(t)) : [],
    sync_config: aligned && { method: aligned.method, tolerance_ms: aligned.toleranceMs ?? null, anchor: aligned.anchor },
    export_format: format,
    downsample_hz: rateErr ? null : syncAndRateParams(format, false, rate).downsample_hz ?? null,
  }
  // What a refused action is about: each of these decides what is in the
  // dataset, so with another one picked, neither the reason nor the offer to
  // take it anyway is about this form.
  const of = JSON.stringify([asked, wrong])
  const shown = error?.notAnAction && error.of !== of ? null : error
  // It is at the end of a form that is often longer than the screen.
  const why = useRef<HTMLDivElement>(null)
  useEffect(() => { why.current?.scrollIntoView?.({ block: 'nearest' }) }, [error])

  async function add(allowAnyAction = false) {
    if (missing) return
    setAdding(true)
    const failed = await onAdd({
      version: version.trim(),
      ...asked,
      ...(allowAnyAction && { allow_any_action: true }),
      metadata: episodes && task.trim() ? { task: task.trim() } : {},
    })
    setAdding(false)
    if (failed === null) onClose()
    else setError({ ...failed, of })
  }

  const field = (name: string, input: React.ReactNode, flex?: number) => (
    <label {...(classic ? { style: { ...CLASSIC.field, flex } } : { className: 'nb-modal-field', style: { flex, minWidth: 0 } })}>
      <span style={classic ? CLASSIC.name : undefined}>{name}</span>
      {input}
    </label>
  )
  const input = classic ? CLASSIC.input : undefined
  const tick = (list: string[], set: (l: string[]) => void, t: string) =>
    set(list.includes(t) ? list.filter(x => x !== t) : [...list, t])

  return (
    <div {...look('backdrop')} onClick={onClose}>
      <div {...dialog} {...look('box')} aria-label={`New version of ${dataset}`} onClick={e => e.stopPropagation()}>
        <form onSubmit={e => { e.preventDefault(); add() }}>
          <h2 {...look('title')}>New version of {dataset}</h2>
          {field('Version', <input value={version} autoFocus placeholder={taken[0] ? `the last one is ${taken[0]}` : '1.0'}
            onChange={e => setVersion(e.target.value)} style={input} />)}

          <div {...look('field')}>
            {problem ? <p {...look('note')}>Couldn’t read the library. {problem}</p>
              : bags?.length === 0 ? <p {...look('note')}>No bags indexed yet. Scan a folder in the Library first.</p>
                : <BagPicker classic={classic} label="Bags in this version" bags={bags ?? []} chosen={ids}
                    onToggle={b => setIds(prev => (prev.includes(b.id) ? prev.filter(i => i !== b.id) : [...prev, b.id]))} />}
          </div>

          {chosen.length > 0 && (
            <div {...look('field')} role="group" aria-label="Topics">
              <span style={classic ? CLASSIC.name : undefined}>
                Topics ({ticked.length} of {topics.length}{chosen.length > 1 ? ' that all these bags have' : ''})
              </span>
              <div {...look('topics')}>
                {topics.map(t => (
                  <label key={t} {...look('topic')}>
                    <input type="checkbox" checked={!off.includes(t)} onChange={() => tick(off, setOff, t)} />
                    {t}
                  </label>
                ))}
              </div>
              {some.length > 0 && <div {...look('note')}>Not in all of these bags, so left out: {some.join(', ')}</div>}
              {undecodable.length > 0 && <div {...look('note')}>Not exportable (no decoder): {undecodable.join(', ')}</div>}
            </div>
          )}

          <div style={{ display: 'flex', gap: 12 }}>
            {field('Format', (
              <select value={format} onChange={e => setFormat(e.target.value)} style={input}>
                {FORMATS.map(([value, name]) => <option key={value} value={value}>{name}</option>)}
              </select>
            ), 1)}
            {field(isLerobot(format) ? 'Frame rate (fps)' : 'Downsample (Hz)', (
              <input value={rate} inputMode="decimal" style={rateErr && input ? { ...input, border: '1px solid #f85149' } : input}
                aria-invalid={rateErr ? true : undefined} aria-describedby={rateNote ? rateNoteId : undefined}
                placeholder={isLerobot(format) ? `default ${LEROBOT_DEFAULT_FPS}` : 'every message'}
                onChange={e => setRate(e.target.value)} />
            ), 1)}
          </div>
          {rateNote && <div id={rateNoteId} {...look(rateErr ? 'wrong' : 'note')}>{rateNote}</div>}
          {!isLerobot(format) && (
            <>
              {field('Synchronize topics', (
                <select value={synced} disabled={ticked.length < 2} onChange={e => setSync(e.target.value)} style={input}>
                  <option value="">{ticked.length < 2 ? 'needs two topics or more' : 'no, a table per topic'}</option>
                  {SYNC_METHODS.map(([method, label]) => <option key={method} value={method}>{label}</option>)}
                </select>
              ))}
              {synced && (
                <SyncSettings
                  ownMethod topics={ticked} value={{ ...settings, method: synced }}
                  onChange={change => setSettings(now => ({ ...now, ...change }))}
                  row={{ style: { display: 'flex', flexWrap: 'wrap', columnGap: 12 } }}
                  field={classic ? { style: { ...CLASSIC.field, flex: 1 } } : { className: 'nb-modal-field', style: { flex: 1, minWidth: 0 } }}
                  name={classic ? { style: CLASSIC.name } : undefined} input={{ style: input }}
                  error={classic ? { style: { ...CLASSIC.wrong, flexBasis: '100%', marginTop: 0 } } : { className: NOTEBOOK.wrong, style: { flexBasis: '100%', margin: '0 0 6px' } }}
                />
              )}
            </>
          )}
          {episodes && (
            <>
              <div {...look('note')}>One dataset with an episode per bag.</div>
              {field('Task (the instruction on every step, optional)', (
                <input value={task} placeholder="pick up the red cube" onChange={e => setTask(e.target.value)} style={input} />
              ))}
              {ticked.length > 0 && (
                <div {...look('field')} role="group" aria-label="Action topics">
                  <span style={classic ? CLASSIC.name : undefined}>Topics that are the action, not the observation</span>
                  <div {...look('topics')}>
                    {ticked.map(t => (
                      <label key={t} {...look('topic')}>
                        <input type="checkbox" checked={actions.includes(t)} onChange={() => tick(actions, setActions, t)} />
                        {t}
                      </label>
                    ))}
                  </div>
                </div>
              )}
            </>
          )}

          {shown && (
            <div ref={why} className={classic ? undefined : NOTEBOOK.error} role="alert"
              style={{ ...(classic && CLASSIC.error), scrollMarginBottom: 80 /* and the buttons under it */ }}>
              {shown.message}
              {shown.notAnAction && (
                <div style={{ marginTop: 8 }}>
                  <button type="button" {...look('button')} disabled={adding || !!missing} onClick={() => add(true)}>
                    Add it anyway
                  </button>
                </div>
              )}
            </div>
          )}
          {missing && <div {...look('note')}>{missing}</div>}
          <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8, marginTop: 16 }}>
            <button type="button" {...look('button')} onClick={onClose}>Cancel</button>
            <button type="submit" {...look('primary')} disabled={adding || !!missing}>{adding ? 'Adding…' : 'Add version'}</button>
          </div>
        </form>
      </div>
    </div>
  )
}
