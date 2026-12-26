import React from 'react'
import { count, fmtRate, shortNames } from '../lib/format'

interface Topic {
  name: string
  message_type: string
  message_count: number
  frequency_hz: number | null
  health_score: number | null
}

interface Props {
  topics: Topic[]
  selectedTopic: string | null
  onSelectTopic: (name: string) => void
}

function healthColor(score: number | null): string {
  if (score === null) return '#30363d'
  if (score >= 90) return '#238636'
  if (score >= 70) return '#9e6a03'
  return '#da3633'
}

export default function Timeline({ topics, selectedTopic, onSelectTopic }: Props) {
  const maxCount = Math.max(...topics.map(t => t.message_count), 1)
  const names = shortNames(topics.map(t => t.name), 44)
  const longest = Math.max(...names.map(n => n.length))
  if (!topics.length) return null

  return (
    <div style={{
      background: '#161b22',
      border: '1px solid #30363d',
      borderRadius: '8px',
      padding: '16px',
    }}>
      <h2 style={{ fontSize: '14px', fontWeight: 600, color: '#8b949e', marginBottom: '12px' }}>
        Messages per topic ({count(topics.length, 'topic')})
      </h2>
      {/* A box of its own height, so a bag with hundreds of topics doesn't
          push the chart off the screen. */}
      <div style={{ maxHeight: 170, overflowY: 'auto' }} tabIndex={0} role="region" aria-label="Messages per topic">
      {topics.map((topic, i) => {
        const widthPct = (topic.message_count / maxCount) * 100
        const isSelected = selectedTopic === topic.name
        return (
          <div
            key={topic.name}
            title={`${topic.name}: ${count(topic.message_count, 'message')}`}
            onClick={() => onSelectTopic(topic.name)}
            style={{
              display: 'flex',
              alignItems: 'center',
              gap: '12px',
              padding: '4px 8px',
              marginBottom: '4px',
              cursor: 'pointer',
              borderRadius: '4px',
              background: isSelected ? '#1f6feb22' : 'transparent',
            }}
          >
            <div style={{
              width: `${longest + 1}ch`,
              minWidth: '80px',
              fontSize: '12px',
              color: '#58a6ff',
              overflow: 'hidden',
              textOverflow: 'ellipsis',
              whiteSpace: 'nowrap',
            }}>
              {names[i]}
            </div>
            <div style={{ flex: 1, height: '16px', background: '#0d1117', borderRadius: '4px', overflow: 'hidden' }}>
              <div style={{
                width: `${widthPct}%`,
                height: '100%',
                background: healthColor(topic.health_score),
                borderRadius: '4px',
                opacity: 0.8,
                transition: 'width 0.3s',
              }} />
            </div>
            <div style={{ width: '140px', fontSize: '11px', color: '#8b949e', textAlign: 'right', flexShrink: 0 }}>
              {topic.message_count.toLocaleString()}
              {topic.frequency_hz ? ` · ${fmtRate(topic.frequency_hz)}` : ''}
            </div>
          </div>
        )
      })}
      </div>
    </div>
  )
}
