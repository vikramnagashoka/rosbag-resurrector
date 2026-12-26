import React, { useId } from 'react'
import { NO_LIMIT, SYNC_METHODS, defaultTolerance, toleranceError, type SyncSettings as Settings } from '../lib/syncSettings'

// The anchor, method and tolerance fields of every form that aligns topics:
// the sync cell, the classic Sync tab, both export dialogs and a dataset's
// new version. Each passes its page's look.

type Look = Pick<React.HTMLAttributes<HTMLElement>, 'className' | 'style'>

export default function SyncSettings({
  topics, value, onChange, onToleranceDone, ownMethod = false, row, field, anchorField = field, name, input, tolerance, error,
}: {
  topics: string[]                 // the ones being aligned
  value: Settings
  onChange: (patch: Partial<Settings>) => void
  onToleranceDone?: () => void     // it was left, or Enter was pressed
  ownMethod?: boolean              // the form has a method field already
  row?: Look
  field?: Look
  anchorField?: Look               // where it needs more room, for topic names
  name?: Look
  input?: Look
  tolerance?: Look                 // its input, where that's narrower than the others
  error: Look                      // of the reason a tolerance isn't one
}) {
  const errorId = useId(), listId = useId()
  const wrong = toleranceError(value.tolerance)
  const own = tolerance ?? input
  // The classic pages' inline border; the notebook's stylesheet has a rule.
  const style = wrong && own?.style?.border ? { ...own.style, border: '1px solid #f85149' } : own?.style
  return (
    <div {...row}>
      <label {...anchorField}>
        <span {...name}>Anchor</span>{' '}
        <select
          {...input} title="One row per message on this topic"
          value={topics.includes(value.anchor) ? value.anchor : ''}
          onChange={e => onChange({ anchor: e.target.value })}
        >
          <option value="">Auto (most messages)</option>
          {topics.map(t => <option key={t} value={t}>{t}</option>)}
        </select>
      </label>
      {!ownMethod && (
        <label {...field}>
          <span {...name}>Method</span>{' '}
          <select {...input} value={value.method} onChange={e => onChange({ method: e.target.value })}>
            {SYNC_METHODS.map(([method, label]) => <option key={method} value={method}>{label}</option>)}
          </select>
        </label>
      )}
      <label {...field}>
        <span {...name}>Tolerance (ms)</span>{' '}
        <input
          {...own} style={style} value={value.tolerance} list={listId} autoComplete="off"
          title={`The largest time difference that counts as a match, or “${NO_LIMIT}”`}
          placeholder={defaultTolerance(value.method)}
          aria-invalid={wrong ? true : undefined}
          aria-describedby={wrong ? errorId : undefined}
          onChange={e => onChange({ tolerance: e.target.value })}
          onBlur={onToleranceDone}
          onKeyDown={e => { if (e.key === 'Enter') onToleranceDone?.() }}
        />
        <datalist id={listId}><option value={NO_LIMIT} /></datalist>
      </label>
      {wrong && <div id={errorId} {...error}>{wrong}</div>}
    </div>
  )
}
