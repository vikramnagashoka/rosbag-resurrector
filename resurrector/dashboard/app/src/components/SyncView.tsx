import React, { useEffect, useRef, useState } from 'react'
import { api, SyncedDataResponse } from '../api'
import { useBagFile } from '../lib/bagFile'
import { noMessages } from '../lib/format'
import { SYNC_DEFAULTS, readSettings, toleranceError } from '../lib/syncSettings'
import { useKept } from '../lib/useKept'
import SyncSettings from './SyncSettings'
import SyncTable from './SyncTable'

interface Props {
  bagId: number
  availableTopics: string[]
  // Topics with no decoder: they have no fields to align.
  undecodableTopics?: string[]
}

const FIELD: React.CSSProperties = {
  background: '#0d1117',
  border: '1px solid #30363d',
  borderRadius: 6,
  padding: '6px 12px',
  color: '#e1e4e8',
  fontSize: 13,
  maxWidth: '100%',
}

export default function SyncView({ bagId, availableTopics, undecodableTopics = [] }: Props) {
  const [picked, setSelectedTopics] = useKept<string[]>('sync.topics', [])
  const selectedTopics = picked.filter(t => availableTopics.includes(t))   // another file can have others
  const [method, setMethod] = useKept('sync.method', SYNC_DEFAULTS.method)
  const [tolerance, setTolerance] = useKept('sync.tolerance', SYNC_DEFAULTS.tolerance)
  const [anchor, setAnchor] = useKept('sync.anchor', SYNC_DEFAULTS.anchor)
  const canSync = selectedTopics.length >= 2 && !toleranceError(tolerance)
  const [data, setData] = useState<SyncedDataResponse & { anchor?: string } | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)

  function toggleTopic(topic: string) {
    setSelectedTopics(prev =>
      prev.includes(topic) ? prev.filter(t => t !== topic) : [...prev, topic],
    )
  }

  type Request = { topics: string[] } & ReturnType<typeof readSettings>
  const asked = useRef<Request | null>(null)
  async function sync() {
    if (!canSync) return
    setData(null)
    await align({ topics: selectedTopics, ...readSettings({ method, tolerance, anchor }, selectedTopics) })
  }
  async function align(request: Request) {
    asked.current = request
    setLoading(true); setError(null)
    try {
      const { topics, method, toleranceMs, anchor } = request
      const got = await api.getSyncedData(bagId, topics, method, toleranceMs, undefined, undefined, undefined, anchor)
      if (asked.current === request) setData({ ...got, anchor })
    } catch (e: any) {
      // A failed sync leaves its reason here, not the last table.
      if (asked.current === request) { setData(null); setError(e?.message ?? String(e)) }
    }
    if (asked.current === request) setLoading(false)
  }
  // The table on screen, from the file that's there now.
  const file = useBagFile()
  useEffect(() => {
    if (asked.current) align({ ...asked.current })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [file])

  return (
    <div
      style={{
        background: '#161b22',
        border: '1px solid #30363d',
        borderRadius: 8,
        padding: 16,
      }}
    >
      <h2 style={{ fontSize: 14, fontWeight: 600, marginBottom: 12 }}>
        Synchronized Multi-Topic View
      </h2>

      <div style={{ display: 'flex', gap: 16, marginBottom: 16, flexWrap: 'wrap' }}>
        {availableTopics.map(topic => (
          <label
            key={topic}
            style={{
              display: 'flex',
              alignItems: 'center',
              gap: 6,
              fontSize: 13,
              cursor: 'pointer',
              color: selectedTopics.includes(topic) ? '#58a6ff' : '#8b949e',
            }}
          >
            <input
              type="checkbox"
              checked={selectedTopics.includes(topic)}
              disabled={undecodableTopics.includes(topic)}
              onChange={() => toggleTopic(topic)}
            />
            {topic}
            {undecodableTopics.includes(topic) && ' (no decoder)'}
          </label>
        ))}
      </div>

      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 12, alignItems: 'center', marginBottom: 16 }}>
        <SyncSettings
          topics={selectedTopics} value={{ method, tolerance, anchor }}
          onChange={change => {
            if (change.method !== undefined) setMethod(change.method)
            if (change.tolerance !== undefined) setTolerance(change.tolerance)
            if (change.anchor !== undefined) setAnchor(change.anchor)
          }}
          row={{ style: { display: 'flex', flexWrap: 'wrap', gap: 12, alignItems: 'center', minWidth: 0 } }}
          field={{ style: { fontSize: 13, color: '#8b949e', maxWidth: '100%' } }}
          input={{ style: FIELD }} tolerance={{ style: { ...FIELD, width: 90 } }}
          error={{ style: { flexBasis: '100%', fontSize: 13, color: '#f85149' } }}
        />
        <button
          onClick={sync}
          disabled={!canSync || loading}
          style={{
            background: canSync ? '#238636' : '#21262d',
            color: '#fff',
            border: 'none',
            borderRadius: 6,
            padding: '6px 16px',
            cursor: canSync ? 'pointer' : 'not-allowed',
            fontSize: 13,
          }}
        >
          {loading ? 'Syncing...' : 'Synchronize'}
        </button>
      </div>

      {error && <div role="alert" style={{ color: '#f85149', fontSize: 13 }}>Couldn’t align these topics: {error}</div>}
      {data && (data.data.length
        ? <SyncTable resp={data} tableClass="sync-table" scrollClass="sync-table-scroll" footClass="sync-table-foot" />
        : (
          <div style={{ color: '#8b949e', fontSize: 13 }}>
            {data.anchor
              ? `${noMessages(data.anchor)} Choose another anchor to see rows.`
              : 'No rows: these topics have no messages.'}
          </div>
        )
      )}
    </div>
  )
}
