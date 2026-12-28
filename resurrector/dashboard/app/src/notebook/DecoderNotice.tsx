import React, { useId, useState } from 'react'
import { api, UndecodableTopicInfo } from '../api'
import { useCliCommand } from '../lib/cliCommand'
import { count, noun } from '../lib/format'
import CopyCommand from './CopyCommand'

// Shown above a notebook's cells when its bag has topics whose message
// type has no decoder (GET /api/bags/{id}/decoders). Their fields can't be
// read, so the user chooses: load a folder of .msg definitions from this
// machine, or keep going with health only (the health checks need just
// timestamps and sizes). "Health only" folds the notice to one line that
// can be reopened. Python decoder files aren't offered here: the backend
// refuses them, since loading one runs it.
//
// This browser keeps the choice of health only, per bag, and the last folder
// that loaded: the server forgets its definitions when it stops.

const FOLDER_KEY = 'rr.decoders-folder'
const healthOnlyKey = (bagPath: string) => `rr.health-only.${bagPath}`

function read(key: string): string | null {
  try { return localStorage.getItem(key) } catch { return null }
}
function write(key: string, value: string | null) {
  try {
    if (value === null) localStorage.removeItem(key)
    else localStorage.setItem(key, value)
  } catch { /* lasts until the page is left */ }
}

function KeepLoaded({ path }: { path: string }) {
  const cli = useCliCommand()
  return (
    <div className="nb-decoder-keep">
      Loaded definitions last until the dashboard stops. To keep them, start it with:
      <CopyCommand cmd={cli('dashboard', '--decoders', path)} />
    </div>
  )
}

interface Props {
  topics: UndecodableTopicInfo[]
  bagPath: string
  success: { text: string; path: string } | null   // what a loaded folder did, once every topic decodes
  onDismissSuccess: () => void
  // Called with the load response's types once a folder loads; the parent
  // re-checks the bag and decides what the notice shows next.
  onLoaded: (path: string, messageTypes: string[]) => Promise<void>
}

export default function DecoderNotice({
  topics, bagPath, success, onDismissSuccess, onLoaded,
}: Props) {
  const [healthOnly, setHealthOnly] = useState(() => read(healthOnlyKey(bagPath)) !== null)
  const [before] = useState(() => read(FOLDER_KEY))
  const [path, setPath] = useState(before ?? '')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)
  // Shown when a folder loaded but topics still can't be decoded (a type
  // they use is missing): the reasons in the list say which.
  const [note, setNote] = useState<string | null>(null)
  const inputId = useId()
  const errorId = useId()
  const n = topics.length
  function chooseHealthOnly(on: boolean) {
    write(healthOnlyKey(bagPath), on ? '1' : null)
    setHealthOnly(on)
  }
  const it = n === 1 ? 'it' : 'them'
  // Definitions can't help with a type that isn't known, or with JSON.
  const loadable = topics.some(t => t.loadable)
  const copyAgain = topics.some(t => t.damaged) ? 'Copy the bag again from where it was recorded if you can. ' : ''

  if (n === 0) {
    if (!success) return null
    return (
      <div className="nb-decoder-notice nb-decoder-ok" role="status">
        <span>{success.text}</span>
        <button className="nb-decoder-link" onClick={onDismissSuccess} aria-label="Dismiss">Dismiss</button>
        <KeepLoaded path={success.path} />
      </div>
    )
  }

  if (healthOnly) {
    return (
      <div className="nb-decoder-notice nb-decoder-folded" role="status">
        <span>
          <span className="nb-decoder-mono">{topics.map(t => t.topic).join(', ')}</span>
          {': health only, no decoder.'}
        </span>
        <button className="nb-decoder-link" onClick={() => chooseHealthOnly(false)}>
          {loadable ? 'Load definitions…' : 'Why?'}
        </button>
      </div>
    )
  }

  async function load(ev: React.FormEvent) {
    ev.preventDefault()
    const p = path.trim()
    if (!p) {
      setError('Enter the path of a folder of .msg files, e.g. ~/ros2_ws/src')
      return
    }
    setBusy(true)
    setError(null)
    setNote(null)
    try {
      const r = await api.loadDecoders(p)
      write(FOLDER_KEY, r.path)
      setNote(
        `Loaded ${count(r.message_types.length, 'message type')} from ${r.path}, but the ` +
        'topics above still can\'t be decoded. Their reasons say what is missing.',
      )
      await onLoaded(r.path, r.message_types)
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e))
    } finally {
      setBusy(false)
    }
  }

  return (
    <section className="nb-decoder-notice" aria-label="Topics that can't be decoded">
      <div className="nb-decoder-title">
        {count(n, 'topic')} can't be decoded
      </div>
      <ul className="nb-decoder-list">
        {topics.map(t => (
          <li key={t.topic}>
            <span className="nb-decoder-mono">{t.topic}</span>
            <span className="nb-decoder-type">{t.message_type}</span>
            <span className="nb-decoder-reason">{t.reason}</span>
          </li>
        ))}
      </ul>
      {!loadable && (
        <p className="nb-decoder-body">
          {copyAgain}{n === 1 ? 'Its' : 'Their'} fields can't be plotted, queried or exported, and no
          definitions can help with that.{' '}
          <button type="button" className="nb-decoder-link" onClick={() => chooseHealthOnly(true)}>Hide</button>
        </p>
      )}
      {loadable && <>
      <p className="nb-decoder-body">
        {copyAgain}Resurrector has no decoder for {n === 1 ? 'this message type' : 'these message types'}, so{' '}
        {n === 1 ? 'its' : 'their'} fields can't be plotted, queried or exported. Point it at a folder
        of .msg files (your ROS workspace's src/, or an installed share/ folder) to decode {it}, or keep
        going with health only{copyAgain ? '' : <>: the health checks still cover {it}</>}.
      </p>
      <form className="nb-decoder-form" onSubmit={load}>
        <label htmlFor={inputId} className="nb-decoder-label">Folder of .msg files</label>
        <input
          id={inputId}
          className="nb-decoder-input"
          value={path}
          onChange={e => setPath(e.target.value)}
          placeholder="~/ros2_ws/src"
          spellCheck={false}
          aria-describedby={error ? errorId : undefined}
          aria-invalid={error ? true : undefined}
        />
        <button type="submit" className="nb-btn nb-btn-accent" disabled={busy}>
          {busy ? 'Loading…' : 'Load definitions'}
        </button>
        <button type="button" className="nb-btn" onClick={() => chooseHealthOnly(true)} disabled={busy}>
          Health only
        </button>
      </form>
      {error && <div id={errorId} className="nb-decoder-error">{error}</div>}
      {before && path === before && !note && !error && <KeepLoaded path={before} />}
      {note && !error && <div className="nb-decoder-note">{note}</div>}
      </>}
    </section>
  )
}
