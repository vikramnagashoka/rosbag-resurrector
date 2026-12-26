// BookmarksPanel — right-rail list of all annotations on the current bag.
//
// Surfaces the existing /api/bags/{id}/annotations data as a searchable,
// click-to-jump sidebar. Click on a bookmark and the parent Explorer opens
// its topic, zoomed to around its time.
//
// Persistence is via the existing annotations API (built in v0.3.0). Adding
// one is the parent's: the same dialog opens from a click on the chart.

import React, { useMemo, useRef, useState } from 'react'
import { api, Annotation, ApiError } from '../api'
import { runWithToast, useErrorToast } from '../ErrorToast'
import { secText } from '../lib/format'

interface Props {
  bagId: number
  // Callback when a user clicks a bookmark to jump to its location.
  // The parent decides how wide a window to render around the click.
  onJump?: (bookmark: Annotation) => void
  // Lifted state — the parent (Explorer) owns the annotations list
  // so this panel and TopicPlot show the same data without
  // independent fetches that diverge after a create/delete.
  annotations: Annotation[]
  loading?: boolean
  onAnnotationsChanged: (change: (now: Annotation[]) => Annotation[]) => void
  onAdd: () => void
}

export default function BookmarksPanel({
  bagId,
  onJump,
  annotations,
  loading = false,
  onAnnotationsChanged,
  onAdd,
}: Props) {
  const toast = useErrorToast()
  const [search, setSearch] = useState('')
  const panel = useRef<HTMLDivElement>(null)
  const deleting = useRef(new Set<number>())   // a key held down asks many times

  const filtered = useMemo(() => {
    if (!search.trim()) return annotations
    const needle = search.toLowerCase()
    return annotations.filter(
      a =>
        a.text.toLowerCase().includes(needle) ||
        (a.topic ?? '').toLowerCase().includes(needle),
    )
  }, [annotations, search])

  async function handleDelete(id: number) {
    if (deleting.current.has(id)) return
    deleting.current.add(id)
    // One that's gone already, deleted in another tab or by a script, is deleted.
    const r = await runWithToast(toast, () => api.deleteAnnotation(id).catch(e => {
      if (e instanceof ApiError && e.status === 404) return { deleted: id }
      throw e
    }))
    deleting.current.delete(id)
    if (r) {
      // Its button goes with it, so the keyboard moves on to the next
      // bookmark: to the entry, not to a button that the same key would press.
      if (document.activeElement?.getAttribute('data-deletes') === String(id)) {
        const at = filtered.findIndex(a => a.id === id)
        const next = filtered[at + 1] ?? filtered[at - 1]
        const entry = next && panel.current?.querySelector<HTMLElement>(`[data-bookmark="${next.id}"]`)
        const place = entry || panel.current
        place?.focus()
      }
      onAnnotationsChanged(now => now.filter(a => a.id !== id))
      toast.push('info', 'Bookmark deleted')
    }
  }

  return (
    <div
      ref={panel}
      tabIndex={-1}
      className="explorer-side explorer-bookmarks"
      style={{
        background: '#161b22',
        border: '1px solid #30363d',
        borderRadius: 8,
        padding: 12,
        height: 'fit-content',
      }}
    >
      <div
        style={{
          display: 'flex',
          justifyContent: 'space-between',
          alignItems: 'center',
          marginBottom: 8,
        }}
      >
        <h2 style={{ fontSize: 13, fontWeight: 600, color: '#8b949e', margin: 0 }}>
          Bookmarks
        </h2>
        <span style={{ fontSize: 11, color: '#8b949e' }}>
          {annotations.length}
        </span>
      </div>

      <button
        onClick={onAdd}
        title="At the time last pointed at on the chart, or one you type (key: B)"
        style={{
          width: '100%',
          background: '#21262d',
          border: '1px solid #30363d',
          borderRadius: 6,
          padding: '6px 8px',
          color: '#e1e4e8',
          cursor: 'pointer',
          fontSize: 12,
          marginBottom: 8,
        }}
      >
        Add bookmark
      </button>

      <input
        type="text"
        value={search}
        onChange={e => setSearch(e.target.value)}
        placeholder="Search bookmarks..."
        aria-label="Search bookmarks"
        style={{
          width: '100%',
          background: '#0d1117',
          border: '1px solid #30363d',
          borderRadius: 6,
          padding: '6px 8px',
          color: '#e1e4e8',
          fontSize: 12,
          marginBottom: 8,
          boxSizing: 'border-box',
        }}
      />

      {loading ? (
        <div style={{ color: '#8b949e', fontSize: 12, padding: 8 }}>Loading...</div>
      ) : filtered.length === 0 ? (
        <div
          style={{
            color: '#8b949e',
            fontSize: 12,
            padding: 12,
            textAlign: 'center',
          }}
        >
          {annotations.length === 0
            ? 'No bookmarks yet. To add one, click the chart, or press B while pointing at it.'
            : 'No bookmarks match your search.'}
        </div>
      ) : (
        <div style={{ maxHeight: 480, overflowY: 'auto' }}>
          {filtered.map(a => (
            <div
              key={a.id}
              data-bookmark={a.id}
              title={a.in_recording ? undefined
                : 'Its time is outside what this file holds now, so there is nothing to show. The file was probably recorded again.'}
              tabIndex={-1}
              style={{
                borderLeft: '3px solid #f85149',
                background: '#0d1117',
                borderRadius: 4,
                marginBottom: 4,
                position: 'relative',
              }}
              onMouseEnter={e => (e.currentTarget.style.background = '#1c2128')}
              onMouseLeave={e => (e.currentTarget.style.background = '#0d1117')}
            >
              <button
                onClick={() => onJump?.(a)}
                disabled={!a.in_recording}
                style={{
                  display: 'block',
                  width: '100%',
                  background: 'none',
                  border: 'none',
                  padding: '6px 8px',
                  textAlign: 'left',
                  cursor: a.in_recording ? 'pointer' : 'default',
                  overflowWrap: 'anywhere',
                }}
              >
                {a.in_recording ? (
                  <div style={{ color: '#f85149', fontSize: 11, fontFamily: 'monospace' }}>
                    t={secText(a.t_sec, 3)}s
                  </div>
                ) : (
                  <div style={{ color: '#8b949e', fontSize: 11 }}>Not in this recording</div>
                )}
                <div style={{ fontSize: 12, color: '#e1e4e8', marginTop: 2 }}>
                  {a.text}
                </div>
                {a.topic && (
                  <div style={{ fontSize: 10, color: '#58a6ff', marginTop: 2 }}>
                    {a.topic}
                  </div>
                )}
              </button>
              <button
                onClick={() => handleDelete(a.id)}
                data-deletes={a.id}
                style={{
                  position: 'absolute',
                  top: 0,
                  right: 0,
                  background: 'transparent',
                  border: 'none',
                  color: '#8b949e',
                  cursor: 'pointer',
                  fontSize: 12,
                  padding: '6px 8px',
                }}
                title="Delete bookmark"
                aria-label={`Delete bookmark ${a.text}`}
              >
                ✕
              </button>
            </div>
          ))}
        </div>
      )}
    </div>
  )
}
