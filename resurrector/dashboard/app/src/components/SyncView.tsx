import React, { useState } from 'react'
import { api, SyncedDataResponse } from '../api'
import SyncTable from './SyncTable'

interface Props {
  bagId: number
  availableTopics: string[]
  // Topics with no decoder: they have no fields to align.
  undecodableTopics?: string[]
}

export default function SyncView({ bagId, availableTopics, undecodableTopics = [] }: Props) {
  const [selectedTopics, setSelectedTopics] = useState<string[]>([])
  const [method, setMethod] = useState<'nearest' | 'interpolate' | 'sample_and_hold'>('nearest')
  const [data, setData] = useState<SyncedDataResponse | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)

  function toggleTopic(topic: string) {
    setSelectedTopics(prev =>
      prev.includes(topic) ? prev.filter(t => t !== topic) : [...prev, topic],
    )
  }

  async function sync() {
    if (selectedTopics.length < 2) return
    // A failed sync leaves its reason here, not the last table.
    setLoading(true); setData(null); setError(null)
    try {
      setData(await api.getSyncedData(bagId, selectedTopics, method))
    } catch (e: any) {
      setError(e?.message ?? String(e))
    }
    setLoading(false)
  }

  return (
    <div
      style={{
        background: '#161b22',
        border: '1px solid #30363d',
        borderRadius: 8,
        padding: 16,
      }}
    >
      <h3 style={{ fontSize: 14, fontWeight: 600, marginBottom: 12 }}>
        Synchronized Multi-Topic View
      </h3>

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

      <div style={{ display: 'flex', gap: 12, alignItems: 'center', marginBottom: 16 }}>
        <select
          value={method}
          aria-label="Sync method"
          onChange={e => setMethod(e.target.value as typeof method)}
          style={{
            background: '#0d1117',
            border: '1px solid #30363d',
            borderRadius: 6,
            padding: '6px 12px',
            color: '#e1e4e8',
            fontSize: 13,
          }}
        >
          <option value="nearest">Nearest</option>
          <option value="interpolate">Interpolate</option>
          <option value="sample_and_hold">Sample &amp; Hold</option>
        </select>
        <button
          onClick={sync}
          disabled={selectedTopics.length < 2 || loading}
          style={{
            background: selectedTopics.length >= 2 ? '#238636' : '#21262d',
            color: '#fff',
            border: 'none',
            borderRadius: 6,
            padding: '6px 16px',
            cursor: selectedTopics.length >= 2 ? 'pointer' : 'not-allowed',
            fontSize: 13,
          }}
        >
          {loading ? 'Syncing...' : 'Synchronize'}
        </button>
      </div>

      {error && <div role="alert" style={{ color: '#f85149', fontSize: 13 }}>Couldn’t align these topics: {error}</div>}
      {data && (data.data.length
        ? <SyncTable resp={data} tableClass="sync-table" scrollClass="sync-table-scroll" footClass="sync-table-foot" />
        : <div style={{ color: '#8b949e', fontSize: 13 }}>No rows: no two messages lie within the tolerance of each other.</div>
      )}
    </div>
  )
}
