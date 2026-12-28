import React from 'react'
import { BagBadge } from '../components/HealthBadge'
import PageProblem from '../components/PageProblem'
import { bagLabel, fileNote } from '../api'
import { fmtLength, whole } from '../lib/format'
import { useBags } from '../lib/useBags'
import { useAddress } from '../lib/useKept'
import { useTitle } from '../lib/useTitle'

function formatSize(bytes: number): string {
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let size = bytes
  for (const unit of units) {
    if (size < 1024) return `${size.toFixed(1)} ${unit}`
    size /= 1024
  }
  return `${size.toFixed(1)} PB`
}

export default function Compare() {
  useTitle('Compare')
  // Everything compared here is in the index, so a bag whose file is gone
  // can still be compared.
  const { data: bags, problem, retry } = useBags()
  const [address, setAddress] = useAddress()
  const bagOf = (which: string) => bags?.find(b => String(b.id) === address.get(which)) ?? null
  const bag1 = bagOf('first')
  const bag2 = bagOf('second')

  const selectStyle: React.CSSProperties = {
    background: '#0d1117',
    border: '1px solid #30363d',
    borderRadius: '6px',
    padding: '8px 12px',
    color: '#e1e4e8',
    fontSize: '14px',
    flex: '0 1 300px',
    minWidth: 0,
  }
  const cell: React.CSSProperties = { padding: '8px 10px', overflowWrap: 'anywhere' }

  const topics1 = new Set(bag1?.topics.map(t => t.name) || [])
  const topics2 = new Set(bag2?.topics.map(t => t.name) || [])
  const shared = bag1 && bag2 ? [...topics1].filter(t => topics2.has(t)) : []
  const only1 = bag1 && bag2 ? [...topics1].filter(t => !topics2.has(t)) : []
  const only2 = bag1 && bag2 ? [...topics2].filter(t => !topics1.has(t)) : []

  if (problem) {
    return <PageProblem title="Can't compare bags" message={`Couldn't read the library. ${problem}`} onRetry={retry} />
  }

  return (
    <div>
      <h1 style={{ fontSize: '24px', fontWeight: 600, marginBottom: '24px' }}>Compare Bags</h1>

      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '12px 24px', marginBottom: '32px' }}>
        <select aria-label="First bag" style={selectStyle} onChange={e => setAddress({ first: e.target.value })} value={bag1?.id ?? ''}>
          <option value="">Select first bag...</option>
          {bags?.map(b => <option key={b.id} value={b.id}>{bagLabel(b)}{fileNote(b)}</option>)}
        </select>
        <span style={{ color: '#8b949e', alignSelf: 'center', fontSize: '18px' }}>vs</span>
        <select aria-label="Second bag" style={selectStyle} onChange={e => setAddress({ second: e.target.value })} value={bag2?.id ?? ''}>
          <option value="">Select second bag...</option>
          {bags?.map(b => <option key={b.id} value={b.id}>{bagLabel(b)}{fileNote(b)}</option>)}
        </select>
      </div>
      {bags && bags.length < 2 && (
        <p style={{ color: '#8b949e' }}>
          {bags.length ? 'Only 1 bag is indexed.' : 'No bags indexed yet.'} Scan a folder in the Library to compare two.
        </p>
      )}

      {bag1 && bag2 && (
        <>
          {[bag1, bag2].filter(b => b.missing).map(b => (
            <p key={b.id} style={{ color: '#d29922', marginBottom: '12px', overflowWrap: 'anywhere' }}>
              {bagLabel(b)}: file missing, it isn't at {b.path} any more. Its numbers are from the last scan.
            </p>
          ))}
          {[bag1, bag2].filter(b => b.changed).map(b => (
            <p key={b.id} style={{ color: '#d29922', marginBottom: '12px', overflowWrap: 'anywhere' }}>
              {bagLabel(b)} changed since its last scan. Its numbers are the old file's until you scan its folder again.
            </p>
          ))}
          {/* Comparison table */}
          <table style={{ width: '100%', borderCollapse: 'collapse', marginBottom: '24px' }}>
            <thead>
              <tr style={{ borderBottom: '1px solid #30363d' }}>
                <th style={{ padding: '10px', textAlign: 'left', color: '#8b949e', width: '20%' }}>Property</th>
                <th style={{ padding: '10px', textAlign: 'left', color: '#58a6ff', overflowWrap: 'anywhere' }}>{bagLabel(bag1)}</th>
                <th style={{ padding: '10px', textAlign: 'left', color: '#3fb950', overflowWrap: 'anywhere' }}>{bagLabel(bag2)}</th>
              </tr>
            </thead>
            <tbody>
              {[
                ['Duration', fmtLength(bag1.duration_sec), fmtLength(bag2.duration_sec)],
                ['Messages', whole(bag1.message_count), whole(bag2.message_count)],
                ['Size', formatSize(bag1.size_bytes), formatSize(bag2.size_bytes)],
                ['Topics', String(bag1.topics.length), String(bag2.topics.length)],
              ].map(([prop, v1, v2]) => (
                <tr key={prop} style={{ borderBottom: '1px solid #21262d' }}>
                  <td style={{ padding: '8px 10px', color: '#8b949e', fontWeight: 500 }}>{prop}</td>
                  <td style={cell}>{v1}</td>
                  <td style={cell}>{v2}</td>
                </tr>
              ))}
              <tr style={{ borderBottom: '1px solid #21262d' }}>
                <td style={{ padding: '8px 10px', color: '#8b949e', fontWeight: 500 }}>Health</td>
                <td style={cell}><BagBadge bag={bag1} size="small" /></td>
                <td style={cell}><BagBadge bag={bag2} size="small" /></td>
              </tr>
            </tbody>
          </table>

          {/* Topic comparison */}
          {shared.length > 0 && (
            <div style={{ marginBottom: '24px' }}>
              <h3 style={{ fontSize: '16px', fontWeight: 600, marginBottom: '12px', color: '#8b949e' }}>
                Shared Topics ({shared.length})
              </h3>
              <table style={{ width: '100%', borderCollapse: 'collapse' }}>
                <thead>
                  <tr style={{ borderBottom: '1px solid #30363d' }}>
                    <th style={{ padding: '8px', textAlign: 'left', color: '#8b949e' }}>Topic</th>
                    <th style={{ padding: '8px', textAlign: 'right', color: '#58a6ff', overflowWrap: 'anywhere' }}>Messages in {bagLabel(bag1)}</th>
                    <th style={{ padding: '8px', textAlign: 'right', color: '#3fb950', overflowWrap: 'anywhere' }}>Messages in {bagLabel(bag2)}</th>
                  </tr>
                </thead>
                <tbody>
                  {shared.sort().map(topic => {
                    const t1 = bag1.topics.find(t => t.name === topic)!
                    const t2 = bag2.topics.find(t => t.name === topic)!
                    return (
                      <tr key={topic} style={{ borderBottom: '1px solid #21262d' }}>
                        <td style={{ padding: '6px 8px', color: '#58a6ff', fontSize: '13px', overflowWrap: 'anywhere' }}>{topic}</td>
                        <td style={{ padding: '6px 8px', textAlign: 'right', fontSize: '13px' }}>{whole(t1.message_count)}</td>
                        <td style={{ padding: '6px 8px', textAlign: 'right', fontSize: '13px' }}>{whole(t2.message_count)}</td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
            </div>
          )}

          {only1.length > 0 && (
            <p style={{ color: '#d29922', marginBottom: '8px', overflowWrap: 'anywhere' }}>
              Only in {bagLabel(bag1)}: {only1.sort().join(', ')}
            </p>
          )}
          {only2.length > 0 && (
            <p style={{ color: '#d29922', overflowWrap: 'anywhere' }}>
              Only in {bagLabel(bag2)}: {only2.sort().join(', ')}
            </p>
          )}
        </>
      )}
    </div>
  )
}
