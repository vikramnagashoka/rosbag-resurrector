import React, { useEffect, useMemo, useState } from 'react'
import { api, Bag, bagLabel, bagState, CompareSeriesResponse } from '../../api'
import BagPicker from '../../components/BagPicker'
import Notes from '../../components/Notes'
import { fmtValue, noMessages } from '../../lib/format'
import { defaultColumn, isClockName, Line, overlayLine, spreadOf } from '../../lib/plotSeries'
import LineChart from './LineChart'
import { SERIES_COLORS } from './series'

// `compare` cell body: overlay ONE topic across several bags, each on its own
// seconds from the bag's start. Pick 2+ bags, a topic and a value column, and
// each bag becomes a line. Uses /api/compare/topics.

const MAX_POINTS = 800

interface Props {
  topic?: string
  column?: string
  bagPaths?: string[]
  allBags: Bag[]
  defaultBagId?: number
  onRuntime?: (ms: number) => void
  onPatch: (patch: { topic?: string; column?: string; bagPaths?: string[] }) => void
}

export default function CompareCell({
  topic, column, bagPaths, allBags, defaultBagId, onRuntime, onPatch,
}: Props) {
  const [resp, setResp] = useState<CompareSeriesResponse | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)

  const hasTopic = (b: Bag, name: string) => b.topics.some(t => t.name === name)

  // Seed the selection: the active bag and the first other bag that recorded
  // this topic. Not just any other bag: the cell would open on an error.
  useEffect(() => {
    if (bagPaths?.length) return
    const seed = allBags.filter(b => b.id === defaultBagId)
    const other = allBags.find(b => b.id !== defaultBagId && !b.missing && (!topic || hasTopic(b, topic)))
    if (other) seed.push(other)
    if (seed.length) onPatch({ bagPaths: seed.map(b => b.path) })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  // Bags that are gone from the library can't be compared.
  const selected = useMemo(
    () => (bagPaths ?? []).flatMap(p => allBags.find(b => b.path === p)?.id ?? []),
    [bagPaths, allBags],
  )
  const chosen = allBags.filter(b => selected.includes(b.id))
  const without = topic ? chosen.filter(b => !hasTopic(b, topic)) : []
  const silent = topic
    ? chosen.filter(b => b.topics.some(t => t.name === topic && t.message_count === 0)).map(bagLabel).join(' and ') : ''

  // Every topic of the chosen bags; only those all of them recorded can be
  // overlaid, and they come first.
  const topicOptions = useMemo(() => {
    const count = new Map<string, number>()
    for (const b of allBags) {
      if (selected.includes(b.id)) for (const t of b.topics) count.set(t.name, (count.get(t.name) ?? 0) + 1)
    }
    return [...count].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
  }, [allBags, selected])

  // Other bags or another topic: nothing of the old overlay stays. Another
  // file under one of them: until the new overlay is here.
  useEffect(() => { setResp(null); setError(null); setLoading(false) }, [selected.join(), topic, without.length])
  useEffect(() => {
    if (selected.length < 2 || !topic || without.length) return
    let cancelled = false
    setLoading(true)
    const t0 = performance.now()
    api.compareTopicSeries({ bag_ids: selected, topic, max_points_per_bag: MAX_POINTS })
      .then(r => { if (!cancelled) { setResp(r); setError(null); onRuntime?.(performance.now() - t0) } })
      .catch(e => { if (!cancelled) { setError(String(e?.message ?? e)); setResp(null) } })
      .finally(() => { if (!cancelled) setLoading(false) })
    return () => { cancelled = true }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selected.join(), topic, without.length, chosen.map(bagState).join()])

  // Columns any of the bags has, signals first. The default is the first one
  // whose values change: a constant looks like an empty chart.
  const { valueColumns, valueCol } = useMemo(() => {
    const lines: Line[] = []
    for (const bag of resp?.series ?? []) {
      for (const [label, line] of Object.entries(bag)) lines.push({ label, ...line })
    }
    const names = [...new Set(lines.map(l => l.label))]
    const columns = [...names.filter(n => !isClockName(n)), ...names.filter(isClockName)]
    return { valueColumns: columns, valueCol: column && columns.includes(column) ? column : defaultColumn(lines) }
  }, [resp, column])

  // One line per bag; the server's labels tell two runs of one file name apart.
  const lines = useMemo(() => {
    if (!resp || !valueCol) return []
    return resp.series.map((bag, i) => ({
      label: resp.labels[i],
      color: SERIES_COLORS[i % SERIES_COLORS.length],
      ...(bag[valueCol] ?? { t: [], v: [] }),
    }))
  }, [resp, valueCol])
  const hasValues = lines.some(l => l.v.some(v => v !== null))
  const spread = useMemo(() => spreadOf(...lines), [lines])   // the same digits for every bag
  const lastValue = (v: (number | null)[]) => {
    for (let i = v.length - 1; i >= 0; i--) if (v[i] !== null) return v[i]
    return null
  }

  function toggleBag(bag: Bag) {
    const paths = bagPaths ?? []
    onPatch({ bagPaths: paths.includes(bag.path) ? paths.filter(p => p !== bag.path) : [...paths, bag.path] })
  }

  return (
    <div className="nb-compare">
      <BagPicker label="Bags to compare" bags={allBags} chosen={selected} onToggle={toggleBag} />

      <div className="nb-cmp-controls">
        <label className="nb-tf-field">
          <span>Topic</span>
          <select value={topic ?? ''} onChange={e => onPatch({ topic: e.target.value })}>
            {!topic && <option value="">select…</option>}
            {topic && !topicOptions.some(([name]) => name === topic) && <option value={topic}>{topic}</option>}
            {topicOptions.map(([name, n]) => (
              // Bags without the topic make it unusable here; say so in the list.
              <option key={name} value={name} disabled={n < chosen.length && name !== topic}>
                {n < chosen.length ? `${name} (in ${n} of ${chosen.length} bags)` : name}
              </option>
            ))}
          </select>
        </label>
        {valueColumns.length > 0 && (
          <label className="nb-tf-field">
            <span>Value</span>
            <select value={valueCol ?? ''} onChange={e => onPatch({ column: e.target.value })}>
              {valueColumns.map(c => <option key={c} value={c}>{c}</option>)}
            </select>
          </label>
        )}
      </div>

      {selected.length < 2 ? (
        <div className="nb-cell-loading">Select at least two bags to overlay.</div>
      ) : without.length ? (
        <div className="nb-cell-loading">
          {without.map(bagLabel).join(' and ')} {without.length === 1 ? 'has' : 'have'} no {topic}.
          Pick another topic, or take {without.length === 1 ? 'that bag' : 'those bags'} out.
        </div>
      ) : error ? (
        <div className="nb-cell-loading" role="alert">{error}</div>
      ) : !hasValues ? (
        <div className="nb-cell-loading">
          {loading ? 'Overlaying…'
            : topic && silent ? noMessages(topic, silent)
              : `No numeric series to overlay for ${topic ?? 'this topic'}.`}
        </div>
      ) : (
        <>
          <div className="nb-plot-legend">
            {lines.map(l => (
              <span className="nb-legend-chip" key={l.label}>
                <span className="nb-legend-swatch" style={{ background: l.color }} />
                {l.label}
                <span className="nb-legend-val">{fmtValue(lastValue(l.v), spread)}</span>
              </span>
            ))}
            <span className="nb-plot-meta">{valueCol} · {overlayLine(resp!, lines)}</span>
          </div>
          <LineChart lines={lines} />
          {topic && silent && <div className="nb-plot-note">{noMessages(topic, silent)}</div>}
        </>
      )}
      <Notes notes={resp?.notes} />
    </div>
  )
}
