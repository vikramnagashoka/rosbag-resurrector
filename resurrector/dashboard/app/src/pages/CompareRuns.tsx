// CompareRuns — overlay the same topic across multiple bags.
//
// Workflow:
//   1. Pick 2+ bags
//   2. Pick a topic they all recorded
//   3. /api/compare/topics gives each bag's lines in seconds from its own
//      start; one trace per bag, and with two bags their difference
//   4. Offsets below the chart nudge the alignment by an event
//      (e.g., "the runs started 0.4s apart")
//
// Runs often share a file name, so a bag is known by its position in the
// answer, and shown under the label every other page gives it.

import React, { useEffect, useMemo, useState } from 'react'
import Plot from 'react-plotly.js'
import { api, Bag, bagLabel, bagState, CompareSeriesResponse, FieldStats } from '../api'
import BagPicker from '../components/BagPicker'
import Notes from '../components/Notes'
import { NumberField } from '../components/NumberField'
import { runWithToast, useErrorToast } from '../ErrorToast'
import { fmtValue, hoverDigits, plotText } from '../lib/format'
import { defaultColumn, hoverValues, isClockName, isRounding, Line, overlayLine, trace, VALUE_AXIS } from '../lib/plotSeries'
import { useBagNow } from '../lib/useBagNow'
import { useBags } from '../lib/useBags'
import { useAddress } from '../lib/useKept'
import { useLatest } from '../lib/useLatest'
import { useTitle } from '../lib/useTitle'

const TRACE_COLORS = [
  '#58a6ff',
  '#3fb950',
  '#f85149',
  '#d29922',
  '#a371f7',
  '#ff6cd0',
  '#39c5cf',
  '#ee9a3a',
]
const DIFF_COLOR = '#f0883e'
const NO_LINE = { t: [], v: [] }
const largest = (values: (number | null)[]) => values.reduce<number>((max, v) => Math.max(max, Math.abs(v ?? 0)), 0)
const colorOf = (i: number) => TRACE_COLORS[i % TRACE_COLORS.length]

const card: React.CSSProperties = {
  background: '#161b22',
  border: '1px solid #30363d',
  borderRadius: 8,
  padding: 16,
  marginBottom: 16,
}
const step: React.CSSProperties = { fontSize: 13, color: '#8b949e', marginBottom: 8 }
const select: React.CSSProperties = {
  background: '#0d1117',
  border: '1px solid #30363d',
  borderRadius: 6,
  padding: '8px 12px',
  color: '#e1e4e8',
  fontSize: 13,
  maxWidth: '100%',
}
const primary: React.CSSProperties = {
  background: '#1f6feb',
  color: '#fff',
  border: 'none',
  borderRadius: 6,
  padding: '6px 14px',
  cursor: 'pointer',
  fontSize: 13,
}
const plain: React.CSSProperties = { ...primary, background: '#21262d', color: '#e1e4e8', border: '1px solid #30363d' }

export default function CompareRuns() {
  useTitle('Compare runs')
  const { data: allBags, problem, retry, refresh } = useBags()
  // In the order they were picked: the difference is the second minus the first.
  const [address, setAddress] = useAddress()
  const picked = address.get('bags') ?? '', topic = address.get('topic')
  const chosen = useMemo(
    () => [...new Set(picked.split(','))].flatMap(id => allBags?.find(b => String(b.id) === id) ?? []),
    [picked, allBags],
  )
  const selectedBagIds = chosen.map(b => b.id)
  // Another set of bags or topic starts over: its own columns, offsets, statistics and errors.
  const start = (change: Record<string, string>) => setAddress({ ...change, column: null, diff: null, offsets: null })
  useBagNow(chosen, refresh)
  // Every topic of the chosen bags. Only those they all recorded can be
  // overlaid; they come first.
  const topics = useMemo(() => {
    const count = new Map<string, number>()
    for (const bag of chosen) for (const t of bag.topics) count.set(t.name, (count.get(t.name) ?? 0) + 1)
    return [...count].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
  }, [chosen])
  const without = topic ? chosen.filter(b => !b.topics.some(t => t.name === topic)) : []

  const toggleBag = (id: number) => start({
    bags: (selectedBagIds.includes(id) ? selectedBagIds.filter(x => x !== id) : [...selectedBagIds, id]).join(),
  })

  return (
    <div>
      <h1 style={{ fontSize: 24, fontWeight: 600, marginBottom: 4 }}>
        Compare runs
      </h1>
      <p style={{ color: '#8b949e', fontSize: 14, marginBottom: 24 }}>
        Pick two or more bags + a topic and overlay them on one chart, aligned by
        relative time. Use offsets to nudge alignment if runs started a beat apart.
      </p>

      <div style={card}>
        <h3 style={step}>Step 1 — pick bags</h3>
        {problem ? (
          <div style={{ color: '#8b949e', fontSize: 13 }}>
            <p style={{ marginBottom: 8 }}>Couldn't read the library. {problem}</p>
            <button type="button" onClick={retry} style={plain}>Try again</button>
          </div>
        ) : !allBags ? (
          <div style={{ color: '#8b949e', fontSize: 13 }}>Loading...</div>
        ) : allBags.length === 0 ? (
          <div style={{ color: '#8b949e', fontSize: 13 }}>
            No bags indexed. Open the Library page and use the "+ Scan folder"
            button to index a folder of bags.
          </div>
        ) : allBags.length === 1 ? (
          <OnlyOneBag onGenerated={retry} />
        ) : null}
        <BagPicker classic label="Bags to compare" bags={allBags ?? []} chosen={selectedBagIds} onToggle={b => toggleBag(b.id)} />
      </div>

      {chosen.length >= 1 && (
        <div style={card}>
          <h3 style={step}>
            Step 2 — pick a topic to overlay
            {chosen.length < 2 && (
              <span style={{ color: '#d29922', marginLeft: 8 }}>
                (need at least 2 bags)
              </span>
            )}
          </h3>
          <select
            aria-label="Topic"
            value={topic ?? ''}
            onChange={e => start({ topic: e.target.value })}
            disabled={chosen.length < 2 || topics.length === 0}
            style={{ ...select, minWidth: 'min(320px, 100%)' }}
          >
            <option value="">Choose a topic…</option>
            {topic && !topics.some(([name]) => name === topic) && <option value={topic}>{topic}</option>}
            {topics.map(([name, n]) => (
              <option key={name} value={name} disabled={n < chosen.length && name !== topic}>
                {n < chosen.length ? `${name} (in ${n} of ${chosen.length} bags)` : name}
              </option>
            ))}
          </select>
        </div>
      )}

      {chosen.length >= 2 && topic && (
        <div style={card}>
          <h3 style={step}>Step 3 — overlay</h3>
          {without.length > 0 ? (
            <Message>
              {without.map(bagLabel).join(' and ')} {without.length === 1 ? 'has' : 'have'} no {topic}.
              Pick another topic, or take {without.length === 1 ? 'that bag' : 'those bags'} out.
            </Message>
          ) : (
            <Overlay key={`${selectedBagIds.join()} ${topic}`} bags={chosen} topic={topic} />
          )}
        </div>
      )}
    </div>
  )
}

function Message({ alert = false, children }: { alert?: boolean; children: React.ReactNode }) {
  return (
    <div role={alert ? 'alert' : undefined} style={{ color: alert ? '#e1e4e8' : '#8b949e', padding: 24, textAlign: 'center' }}>
      {children}
    </div>
  )
}

function OnlyOneBag({ onGenerated }: { onGenerated: () => void }) {
  const toast = useErrorToast()
  async function generate() {
    const r = await runWithToast(
      toast,
      () => api.generateDemoBag({ name: `compare_demo_${Date.now()}`, duration_sec: 5 }),
      { errorPrefix: 'Generate demo' },
    )
    if (!r) return
    toast.push('info', `Generated ${r.path}`)
    onGenerated()
  }
  return (
    <div
      style={{
        background: '#1c1c0e',
        border: '1px solid #d29922',
        borderRadius: 8,
        padding: 12,
        color: '#d29922',
        fontSize: 13,
        marginBottom: 8,
      }}
    >
      <strong>Only 1 bag indexed</strong> — Compare runs needs at least 2.
      <div style={{ marginTop: 10, display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 10 }}>
        <button onClick={generate} style={primary}>Generate a demo bag now</button>
        <span style={{ color: '#8b949e', fontSize: 12 }}>a made-up 5 second recording, added to this list</span>
      </div>
    </div>
  )
}

function Overlay({ bags, topic }: { bags: Bag[]; topic: string }) {
  const [resp, setResp] = useState<CompareSeriesResponse | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(true)
  const [attempt, setAttempt] = useState(0)
  const [address, setAddress] = useAddress()
  const column = address.get('column')   // null: the default
  const showDiff = address.get('diff') === '1'
  // Typed in the sliders, and asked for with "Apply offsets": not a request per tick.
  // In the address in the order of its bags, of which some can be gone.
  const [offsets, setOffsets] = useState<number[]>(() => {
    const ids = (address.get('bags') ?? '').split(','), kept = (address.get('offsets') ?? '').split(',').map(Number)
    return bags.map(b => kept[ids.indexOf(String(b.id))] || 0)
  })
  const [applied, setApplied] = useState(offsets)
  function apply() {
    setApplied(offsets)
    setAddress({ bags: bags.map(b => b.id).join(), offsets: offsets.some(Boolean) ? offsets.join() : null })
  }

  // Signals first: a header stamp on the y axis is a straight line.
  const { columns, clocks, valueCol } = useMemo(() => {
    const lines: Line[] = (resp?.series ?? []).flatMap(
      bag => Object.entries(bag).map(([label, line]) => ({ label, ...line })))
    const names = [...new Set(lines.map(l => l.label))]
    return {
      columns: names.filter(n => !isClockName(n)),
      clocks: names.filter(isClockName),
      valueCol: (column && names.includes(column) ? column : defaultColumn(lines)) ?? null,
    }
  }, [resp, column])

  // A field only one of the two has can't be subtracted.
  const inBoth = !!valueCol && !!resp && resp.series.every(bag => valueCol in bag)
  const files = bags.map(bagState).join()
  const diff = showDiff && bags.length === 2 && inBoth ? valueCol! : undefined

  useEffect(() => {
    let cancelled = false
    setLoading(true)
    api.compareTopicSeries({ bag_ids: bags.map(b => b.id), topic, offsets_sec: applied, diff })
      .then(r => { if (!cancelled) { setResp(r); setError(null) } })
      .catch(e => { if (!cancelled) setError(String(e?.message ?? e)) })
      .finally(() => { if (!cancelled) setLoading(false) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [applied, diff, attempt, files])

  // Every message's value, not the points drawn: a long run is drawn as each
  // bucket's low and high, whose mean isn't the run's.
  const { data: stats, problem: statsProblem } = useLatest(
    () => Promise.all(bags.map(b => api.getTopicStats(b.id, topic))), [files])

  if (error) {
    return (
      <Message alert>
        <p style={{ marginBottom: 12, overflowWrap: 'anywhere' }}>{error}</p>
        <button type="button" onClick={() => setAttempt(n => n + 1)} style={plain}>Try again</button>
      </Message>
    )
  }
  if (!resp) return <Message>Loading overlay…</Message>
  if (!valueCol) return <Message>No numeric columns to plot for this topic.</Message>

  const lines = resp.series.map(bag => bag[valueCol] ?? NO_LINE)
  const diffLine = diff && resp.diff?.column === diff ? resp.diff : null
  // The difference's axis always shows 0. Rounding in the subtraction (1e-15)
  // isn't a difference: zoomed in on, two equal runs looked wildly different.
  const size = largest(lines.flatMap(l => l.v))
  const equal = !!diffLine && isRounding(largest(diffLine.v), size)
  const digits = hoverDigits(largest(lines.flatMap(({ t }) => t.slice(-1))))
  const traces = lines.map(({ t, v }, i) => ({
    ...trace({ t, v }),
    name: plotText(resp.labels[i]),
    line: { color: colorOf(i), width: 1.4 },
    customdata: hoverValues({ t, v }, ...lines),
    hovertemplate: `<b>%{fullData.name}</b><br>t=%{x:.${digits}f}s<br>v=%{customdata}<extra></extra>`,
  }))

  return (
    <>
      {/* Column picker + diff toggle row */}
      <div style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 12, marginBottom: 12, fontSize: 12, color: '#8b949e' }}>
        <label style={{ display: 'flex', alignItems: 'center', gap: 6, minWidth: 0 }}>
          Column:
          <select
            value={valueCol}
            onChange={e => setAddress({ column: e.target.value })}
            style={{ ...select, padding: '4px 10px', fontSize: 12, minWidth: 0 }}
          >
            {columns.length > 0 && (
              <optgroup label="Signals">
                {columns.map(c => <option key={c} value={c}>{c}</option>)}
              </optgroup>
            )}
            {clocks.length > 0 && (
              <optgroup label="Times and counters">
                {clocks.map(c => <option key={c} value={c}>{c}</option>)}
              </optgroup>
            )}
          </select>
        </label>
        {bags.length === 2 && (
          <label
            title={inBoth ? undefined : `Only one of the two has ${valueCol}`}
            style={{ display: 'flex', alignItems: 'center', gap: 6, cursor: inBoth ? 'pointer' : 'not-allowed' }}
          >
            <input type="checkbox" checked={!!diff} disabled={!inBoth} onChange={e => setAddress({ diff: e.target.checked ? '1' : null })} />
            Show diff (B − A)
          </label>
        )}
        <span>{overlayLine(resp, lines)}</span>
        {loading && <span role="status">Loading…</span>}
      </div>
      <Notes classic notes={resp.notes} />

      <Plot
        data={diffLine ? [...traces, {
          ...trace(diffLine),
          name: plotText(`${resp.labels[1]} − ${resp.labels[0]}`),
          line: { color: DIFF_COLOR, width: 1.4, dash: 'dash' as const },
          yaxis: 'y2',
          customdata: hoverValues(diffLine),
          hovertemplate: `<b>diff</b><br>t=%{x:.${digits}f}s<br>Δv=%{customdata}<extra></extra>`,
        }] : traces}
        layout={{
          autosize: true,
          height: 460,
          paper_bgcolor: '#161b22',
          plot_bgcolor: '#0d1117',
          font: { color: '#e1e4e8', size: 11 },
          // Wider left margin + automargin so y-axis tick + title
          // labels never collide. Fixes the "00000004B" overlap
          // seen on header.stamp_nsec columns.
          margin: { l: 90, r: diffLine ? 80 : 12, t: 12, b: 40 },
          showlegend: true,
          // The zoom stays when an offset moves the lines; another column has its own values.
          uirevision: valueCol,
          xaxis: {
            uirevision: 'time',
            title: { text: 'seconds (relative to each bag start + offset)' },
            color: '#8b949e',
            gridcolor: '#30363d',
          },
          yaxis: {
            title: { text: plotText(valueCol), standoff: 12 },
            color: '#8b949e',
            gridcolor: '#30363d',
            automargin: true,
            ...VALUE_AXIS,
          },
          yaxis2: {
            title: { text: 'diff', standoff: 12, font: { color: DIFF_COLOR } },
            color: DIFF_COLOR,
            gridcolor: '#30363d',
            overlaying: 'y',
            side: 'right',
            automargin: true,
            rangemode: 'tozero',
            range: equal ? [-size / 100, size / 100] : undefined,
            ...VALUE_AXIS,
          },
          legend: { orientation: 'h', y: -0.15 },
          hovermode: 'x unified',
        }}
        style={{ width: '100%' }}
        useResizeHandler
        config={{
          displaylogo: false,
          responsive: true,
          modeBarButtonsToRemove: ['lasso2d', 'select2d'],
        }}
      />

      {statsProblem ? (
        <Message alert>No statistics. {statsProblem}</Message>
      ) : (
        <StatsTable labels={resp.labels} stats={stats?.map(s => s.fields.find(f => f.name === valueCol) ?? null) ?? null} />
      )}

      <div style={{ marginTop: 16 }}>
        <h4 style={{ fontSize: 12, color: '#8b949e', marginBottom: 8 }}>
          Per-bag offsets (seconds)
        </h4>
        {bags.map((bag, i) => {
          const set = (value: number) => setOffsets(prev => prev.map((o, j) => (j === i ? value : o)))
          return (
            <div key={bag.id} style={{ display: 'flex', alignItems: 'center', gap: 12, marginBottom: 6, fontSize: 12 }}>
              <span style={{ color: colorOf(i), flex: '0 1 200px', minWidth: 60, overflowWrap: 'anywhere' }}>
                {resp.labels[i]}
              </span>
              <input
                type="range"
                aria-label={`Offset of ${resp.labels[i]}, slider`}
                min={-10}
                max={10}
                step={0.05}
                value={offsets[i]}
                onChange={e => set(Number(e.target.value))}
                style={{ flex: 1, minWidth: 0 }}
              />
              <NumberField
                aria-label={`Offset of ${resp.labels[i]} in seconds`}
                value={offsets[i]}
                step={0.05}
                onValue={set}
                style={{ ...select, width: 72, borderRadius: 4, padding: '2px 6px', fontSize: 12 }}
              />
            </div>
          )
        })}
        <button onClick={apply} style={{ ...primary, fontSize: 12, marginTop: 8 }}>
          Apply offsets
        </button>
      </div>
    </>
  )
}

// Per bag, the column's statistics over its messages. Null while they load;
// a null row is a bag without the column.
function StatsTable({ labels, stats }: { labels: string[]; stats: (FieldStats | null)[] | null }) {
  const cell: React.CSSProperties = { padding: '4px 8px', textAlign: 'right' }
  // The same digits for every run, as many as tell them apart.
  const ends = (stats ?? []).flatMap(s => (s ? [s.min, s.max] : [])).filter(v => v !== null)
  const spread = Math.max(0, Math.max(...ends) - Math.min(...ends))
  return (
    <div style={{ marginTop: 12, overflow: 'auto' }}>
      <table style={{ borderCollapse: 'collapse', width: '100%', fontSize: 12 }}>
        <thead>
          <tr style={{ borderBottom: '1px solid #30363d', color: '#8b949e' }}>
            <th style={{ ...cell, textAlign: 'left' }}>run</th>
            <th style={cell} title="Messages with a value in this column">n</th>
            {['mean', 'min', 'max', 'std'].map(h => <th key={h} style={cell}>{h}</th>)}
          </tr>
        </thead>
        <tbody>
          {labels.map((label, i) => {
            const s = stats?.[i]
            return (
              <tr key={i} style={{ borderBottom: '1px solid #21262d' }}>
                <td style={{ ...cell, textAlign: 'left', color: colorOf(i), overflowWrap: 'anywhere' }}>{label}</td>
                {!s ? (
                  <td colSpan={5} style={{ ...cell, color: '#8b949e' }}>
                    {stats ? 'This bag has no such column' : 'Counting…'}
                  </td>
                ) : (
                  <>
                    <td style={cell}>
                      {s.count.toLocaleString('en-US')}
                      {s.missing + s.infinite > 0 && ` of ${(s.count + s.missing + s.infinite).toLocaleString('en-US')}`}
                    </td>
                    {[s.mean, s.min, s.max].map((v, j) => <td key={j} style={cell}>{fmtValue(v, spread)}</td>)}
                    <td style={cell}>{fmtValue(s.std, s.std ?? 0)}</td>
                  </>
                )}
              </tr>
            )
          })}
        </tbody>
      </table>
    </div>
  )
}
