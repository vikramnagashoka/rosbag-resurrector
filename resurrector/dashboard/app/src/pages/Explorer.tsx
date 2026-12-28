import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { useLocation, useParams, useSearchParams, Link } from 'react-router-dom'
import TopicPlot from '../components/TopicPlot'
import Messages, { TextFields } from '../components/Messages'
import Timeline from '../components/Timeline'
import { BagBadge } from '../components/HealthBadge'
import ExportDialog from '../components/ExportDialog'
import { IMAGE_TYPES } from '../lib/imageTypes'
import SyncView from '../components/SyncView'
import ImageViewer from '../components/ImageViewer'
import SceneViewer from '../components/SceneViewer'
import ErrorBoundary from '../components/ErrorBoundary'
import BookmarkDialog from '../components/BookmarkDialog'
import BookmarksPanel from '../components/BookmarksPanel'
import ChangedBag from '../components/ChangedBag'
import DensityRibbon from '../components/DensityRibbon'
import TransformEditor from '../components/TransformEditor'
import TrimExportPopover from '../components/TrimExportPopover'
import JupyterButton from '../components/JupyterButton'
import Notes from '../components/Notes'
import ExplainPanel from '../components/ExplainPanel'
import PageProblem from '../components/PageProblem'
import { api, Annotation, Bag, bagLabel, bagState, TopicSeriesResponse } from '../api'
import { runWithToast, useErrorToast } from '../ErrorToast'
import { BagFile, useBagFile } from '../lib/bagFile'
import { useBagNow } from '../lib/useBagNow'
import { useDerived, type Derived } from '../lib/useDerived'
import { HeldView, useKept } from '../lib/useKept'
import { useLoad } from '../lib/useLoad'
import { useTitle } from '../lib/useTitle'
import { count, fmtLength, fmtSec, fmtWindow, justAfter, snapWindow } from '../lib/format'
import {
  Line, damagedLine, defaultColumn, drawnLine, leftOutLine, readablePart, shownLines, signalsFirst, toLines,
} from '../lib/plotSeries'


function formatSize(bytes: number): string {
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let size = bytes
  for (const unit of units) {
    if (size < 1024) return `${size.toFixed(1)} ${unit}`
    size /= 1024
  }
  return `${size.toFixed(1)} PB`
}

// Each shown line gets its own subplot; past this many the page is all chart.
const MAX_SUBPLOTS = 40

// What the plot tab has for a topic: its lines in the window asked for, or
// why it has none. Kept with the topic's name, so one topic's chart or error
// never shows under another's.
interface Loaded {
  topic: string
  resp: TopicSeriesResponse | null
  error: string | null
}

const TABS = ['plot', 'sync', 'images', 'scene'] as const
type Tab = typeof TABS[number]

export default function Explorer() {
  const { id } = useParams<{ id: string }>()
  const { data: bag, problem, retry, refresh } = useLoad(() => api.getBagAt(id), [id])
  useTitle(bag && bagLabel(bag))
  useBagNow(bag ? [bag] : [], refresh)

  if (problem) return <PageProblem title="Can't open this bag" message={problem} onRetry={retry} />
  if (!bag) return <p style={{ color: '#8b949e' }}>Loading...</p>
  if (bag.missing) {
    return (
      <PageProblem
        title={`${bagLabel(bag)}: file missing`}
        message={`It isn't at ${bag.path} any more. Put it back and try again, or scan the folder it's in now. To drop it, remove it in the Library.`}
        onRetry={retry}
      />
    )
  }
  return (
    <BagFile.Provider value={bagState(bag)}>
      <BagExplorer key={bag.id} bag={bag} onScanned={refresh} />
    </BagFile.Provider>
  )
}

function BagExplorer({ bag, onScanned }: { bag: Bag; onScanned: () => void }) {
  const bagId = bag.id
  const file = useBagFile()
  const toast = useErrorToast()
  // What the address opens: a topic, a window of it (start, end), one frame (a
  // search result's link) and a tab. The page keeps them up to date, so a
  // reload or a copied address shows the same view. How the view is set up
  // (derived series, lines shown, the scene) isn't in a copied address.
  const [params, setParams] = useSearchParams()
  const [linked] = useState(() => fromAddress(params, bag))
  const { state } = useLocation()
  const [view, setView] = useState<Record<string, unknown>>(() => (linked.topic && state?.view) || {})
  const keep = useCallback((name: string, value: unknown) => setView(now => ({ ...now, [name]: value })), [])
  const held = useMemo(() => ({ view, keep }), [view, keep])

  const [selectedTopic, setSelectedTopic] = useState<string | null>(linked.topic)
  const [loaded, setLoaded] = useState<Loaded | null>(null)
  // The lines picked for this topic; undefined = the default (signals only).
  const [shown, setShown] = useKept<string[] | undefined>('shown', undefined, held)
  const [undecodable, setUndecodable] = useState<string[]>([])
  const [showExport, setShowExport] = useState(false)
  const [activeTab, setActiveTab] = useState<Tab>(linked.tab)
  const [frame, setFrame] = useState(linked.frame)   // on the images tab
  // The zoomed window, in seconds from the bag's start. Null = all of it.
  const [xRangeSec, setXRangeSec] = useState<{ start: number; end: number } | null>(linked.range)
  const [showExplain, setShowExplain] = useState(false)

  // v0.3.1 state
  const [showTransformEditor, setShowTransformEditor] = useState(false)
  const [derived, setDerived] = useKept<Derived[]>('derived', [], held)
  const nextDerivedId = useRef(Math.max(-1, ...derived.map(d => d.id)) + 1)
  const { lines: derivedSeries, problems: derivedProblems, notes: derivedNotes } = useDerived(derived, xRangeSec)
  const [trimRange, setTrimRange] = useState<{ start: number; end: number } | null>(null)
  // When true, the chart's drag-mode switches to box-select so the
  // user's next drag opens the trim popover. Auto-disengages after a
  // selection succeeds so subsequent drags are pan/zoom again.
  const [selectMode, setSelectMode] = useState(false)

  // Lifted annotations state — owned here so TopicPlot and BookmarksPanel
  // share one source of truth. Without this, the panel's internal cache
  // diverged from TopicPlot's after a click-to-add and the panel kept
  // showing "0 bookmarks" while the chart drew them just fine.
  const [annotations, setAnnotations] = useState<Annotation[]>([])
  const [annotationsLoading, setAnnotationsLoading] = useState(true)
  // One from before the file was recorded again would stretch the time axis to it.
  const marks = useMemo(() => annotations.filter(a => a.in_recording), [annotations])

  const write = useRef(() => {}), written = useRef(view), writtenAt = useRef(0)
  write.current = () => {
    const next = new URLSearchParams(params)
    const now = {
      topic: selectedTopic, start: xRangeSec?.start, end: xRangeSec?.end,
      tab: activeTab === firstTab(bag, selectedTopic) ? null : activeTab, frame: isImageTopic && frame ? frame : null,
    }
    for (const [name, value] of Object.entries(now)) {
      if (value == null) next.delete(name)
      else next.set(name, String(value))
    }
    if (next.toString() === params.toString() && view === written.current) return
    written.current = view
    writtenAt.current = Date.now()
    setParams(next, { replace: true, state: { view } })
  }
  useEffect(() => write.current(), [selectedTopic, xRangeSec, activeTab])
  // Safari lets a page write its address 100 times in 30 s, and a slider moves
  // more often: at once, then again after a pause.
  useEffect(() => {
    const timer = window.setTimeout(() => write.current(), Math.max(0, writtenAt.current + 350 - Date.now()))
    return () => window.clearTimeout(timer)
  }, [frame, view])

  useEffect(() => {
    let cancelled = false
    api.getBagDecoders(bagId)
      .then(r => { if (!cancelled) setUndecodable(r.undecodable.map(t => t.topic)) })
      .catch(() => { /* the server still refuses them, with the reason */ })
    return () => { cancelled = true }
  }, [bagId, file])

  // Scanned again, and the topic isn't in the new recording.
  useEffect(() => {
    if (!selectedTopic || bag.topics.some(t => t.name === selectedTopic)) return
    setSelectedTopic(null)
    setXRangeSec(null)
    setDerived([])
    // Closed with it, or they'd open again by themselves on the next topic.
    setShowTransformEditor(false)
    setShowExplain(false)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bag])

  const selectedTopicInfo = useMemo(
    () => bag.topics.find(t => t.name === selectedTopic) || null,
    [bag, selectedTopic],
  )
  const isImageTopic =
    selectedTopicInfo && IMAGE_TYPES.has(selectedTopicInfo.message_type)

  // Fetch the lines on topic change OR zoom. An image topic has pictures to
  // show; its header fields are only read when its plot is asked for.
  const skipPlot = !!isImageTopic && activeTab !== 'plot'
  const readOf = useRef(file)
  useEffect(() => {
    // The file can be another one since the page last looked. It looks again
    // then, but not for each read that causes: a bag being recorded is another
    // file every time.
    const sameFile = readOf.current === file
    readOf.current = file
    if (!selectedTopic || skipPlot) return
    let cancelled = false
    api.getTopicSeries(bagId, selectedTopic, {
      maxPoints: 2000,
      startSec: xRangeSec?.start,
      endSec: xRangeSec?.end,
    })
      .then(resp => {
        if (cancelled) return
        setLoaded({ topic: selectedTopic, resp, error: null })
        if (sameFile && resp.file !== bag.file) onScanned()
      })
      .catch(e => { if (!cancelled) setLoaded({ topic: selectedTopic, resp: null, error: String(e?.message ?? e) }) })
    return () => { cancelled = true }
  }, [bagId, selectedTopic, xRangeSec, skipPlot, file])

  const plot = loaded?.topic === selectedTopic ? loaded : null
  const topicData = plot?.resp ?? null

  // Both TopicPlot and BookmarksPanel consume this state via props. Read again
  // for another file: the times count from its start.
  useEffect(() => {
    runWithToast(toast, () => api.listAnnotations(bagId)).then(r => {
      if (r) setAnnotations(r.annotations)
      setAnnotationsLoading(false)
    })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bagId, file])

  const lines = useMemo(() => (topicData ? signalsFirst(toLines(topicData.series)) : []), [topicData])
  const on = useMemo(() => shownLines(lines, shown), [lines, shown])
  const series = useMemo(() => lines.filter(l => on.has(l.label)).slice(0, MAX_SUBPLOTS), [lines, on])
  const numericColumns = useMemo(() => lines.map(l => l.label), [lines])

  // When the user picks an image topic, switch to the images tab.
  const wasImage = useRef(isImageTopic)
  useEffect(() => {
    if (wasImage.current === isImageTopic) return
    wasImage.current = isImageTopic
    if (isImageTopic) setActiveTab('images')
    else if (activeTab === 'images') setActiveTab('plot')
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [isImageTopic])

  // Another topic: its own lines, in the window that's open, to see one
  // moment on several topics. Derived series go, since they are computed from
  // the last topic's columns.
  const centerRef = useRef<HTMLDivElement>(null)
  function selectTopic(name: string) {
    if (name !== selectedTopic) {
      setSelectedTopic(name)
      setFrame(0)
      setShown(undefined)
      setDerived([])
    }
    // With many topics the row clicked can be far from the chart it changes.
    requestAnimationFrame(() => centerRef.current?.scrollIntoView({ block: 'nearest' }))
  }

  // Zoom to a window: at the precision it's written with, and inside the bag.
  function zoomTo(start: number | null, end: number | null) {
    if (start === null || end === null) { setXRangeSec(null); return }
    const [a, b] = snapWindow([Math.max(0, start), Math.min(justAfter(bag.duration_sec ?? Infinity), end)])
    setXRangeSec(b > a ? { start: a, end: b } : null)
  }

  // Notes made in Python or on another topic can be about a topic that isn't
  // here, or none: those keep the plot that's open.
  function openBookmark(mark: Annotation) {
    if (mark.topic && bag.topics.some(t => t.name === mark.topic)) selectTopic(mark.topic)
    handleJumpToTimestamp(mark.t_sec, mark.topic)
  }

  // A new bookmark's time: the click on the chart, or for the button and the
  // key the time last pointed at there, if that's in view.
  const pointedAt = useRef<number | null>(null)
  const [marking, setMarking] = useState<number | null>(null)
  function startBookmark() {
    const at = pointedAt.current, from = xRangeSec?.start ?? 0
    setMarking(at !== null && at >= from && at <= (xRangeSec?.end ?? Infinity) ? at : from)
  }
  async function saveBookmark(sec: number, text: string) {
    const made = await runWithToast(toast, () =>
      api.createAnnotation(bagId, { t_sec: sec, text, topic: selectedTopic ?? undefined }))
    if (!made) return   // the dialog stays, with the note in it
    setAnnotations(now => [...now, made].sort((a, b) => a.timestamp_ns - b.timestamp_ns))
    setMarking(null)
  }
  const onKey = useRef<(e: KeyboardEvent) => void>()
  onKey.current = e => {
    if (e.key.toLowerCase() !== 'b' || e.metaKey || e.ctrlKey || e.altKey) return
    if ((e.target as HTMLElement).closest('input, textarea, select') || document.querySelector('[role="dialog"]')) return
    e.preventDefault()   // or the note starts with a b
    startBookmark()
  }
  useEffect(() => {
    const listen = (e: KeyboardEvent) => onKey.current?.(e)
    document.addEventListener('keydown', listen)
    return () => document.removeEventListener('keydown', listen)
  }, [])

  function handleJumpToTimestamp(relativeSec: number, topic: string | null = null) {
    // Set a small window centered on the bookmark / ribbon click so the
    // user sees what's around the point. ~1 second window by default.
    const half = 0.5
    zoomTo(relativeSec - half, relativeSec + half)
    if (!selectedTopic && !bag.topics.some(t => t.name === topic)) {
      // Need a topic selected to render anything; pick the first
      // numeric-looking topic.
      const first = bag.topics.find(t => t.message_count > 0 && !IMAGE_TYPES.has(t.message_type) && !undecodable.includes(t.name))
      if (first) setSelectedTopic(first.name)
    }
  }

  return (
    <HeldView.Provider value={held}>
      <div
        style={{
          display: 'flex',
          flexWrap: 'wrap',
          justifyContent: 'space-between',
          alignItems: 'center',
          gap: '12px',
          marginBottom: '24px',
        }}
      >
        <div style={{ minWidth: 0 }}>
          <h1 title={bag.path} style={{ fontSize: '24px', fontWeight: 600, overflowWrap: 'anywhere' }}>{bagLabel(bag)}</h1>
          <div style={{ color: '#8b949e', fontSize: '14px', marginTop: '4px' }}>
            {fmtLength(bag.duration_sec)} | {formatSize(bag.size_bytes)} | {count(bag.message_count, 'message')}
          </div>
          {bag.changed && (
            <ChangedBag bag={bag} onScanned={onScanned} style={{ color: '#d29922', fontSize: '14px', marginTop: '4px' }} />
          )}
          {bag.damage && !bag.changed && (
            <div style={{ color: '#d29922', fontSize: '14px', marginTop: '4px', overflowWrap: 'anywhere' }}>
              Damaged: {bag.damage}
            </div>
          )}
          {bag.missing_part && (
            <div style={{ color: '#d29922', fontSize: '14px', marginTop: '4px', overflowWrap: 'anywhere' }}>{bag.missing_part}</div>
          )}
        </div>
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: '12px', alignItems: 'center' }}>
          <button
            onClick={() => setShowTransformEditor(true)}
            disabled={!selectedTopic || numericColumns.length === 0}
            style={{
              background: '#21262d',
              border: '1px solid #30363d',
              borderRadius: 6,
              padding: '6px 12px',
              color: !selectedTopic || numericColumns.length === 0 ? '#484f58' : '#e1e4e8',
              cursor:
                !selectedTopic || numericColumns.length === 0
                  ? 'not-allowed'
                  : 'pointer',
              fontSize: 13,
            }}
          >
            Transform…
          </button>
          {selectedTopic && (
            <JupyterButton
              bagId={bagId}
              startSec={xRangeSec?.start}
              endSec={xRangeSec?.end}
              topics={[selectedTopic]}
            />
          )}
          <button
            onClick={() => setShowExplain(true)}
            disabled={!xRangeSec}
            title={xRangeSec ? 'Explain the selected time range' : 'Brush a range on the plot first'}
            style={{
              background: xRangeSec ? '#1f6feb22' : '#21262d',
              border: xRangeSec ? '1px solid #1f6feb' : '1px solid #30363d',
              borderRadius: 6,
              padding: '6px 12px',
              color: xRangeSec ? '#e1e4e8' : '#484f58',
              cursor: xRangeSec ? 'pointer' : 'not-allowed',
              fontSize: 13,
            }}
          >
            Explain ✨
          </button>
          <button
            onClick={() => setShowExport(true)}
            disabled={bag.message_count === 0}
            title={bag.message_count === 0 ? 'This bag has no messages to export' : undefined}
            style={{
              background: '#21262d',
              border: '1px solid #30363d',
              borderRadius: '6px',
              padding: '6px 12px',
              color: bag.message_count === 0 ? '#484f58' : '#e1e4e8',
              cursor: bag.message_count === 0 ? 'not-allowed' : 'pointer',
              fontSize: '13px',
            }}
          >
            Export
          </button>
          <Link
            to={`/classic/bag/${bagId}/health`}
            style={{
              background: '#21262d',
              border: '1px solid #30363d',
              borderRadius: '6px',
              padding: '6px 12px',
              color: '#e1e4e8',
              fontSize: '13px',
              textDecoration: 'none',
            }}
          >
            View Health Report
          </Link>
          <BagBadge bag={bag} />
        </div>
      </div>

      <Timeline
        topics={bag.topics as any}
        onSelectTopic={selectTopic}
        selectedTopic={selectedTopic}
      />

      <div className="explorer-grid">
        <TopicList
          topics={bag.topics}
          undecodable={undecodable}
          selected={selectedTopic}
          onSelect={selectTopic}
        />

        {/* Center: tabbed data view */}
        <div ref={centerRef} style={{ minWidth: 0, scrollMarginTop: 64 }}>
          {!selectedTopic ? (
            <div
              style={{
                background: '#161b22',
                border: '1px solid #30363d',
                borderRadius: '8px',
                padding: '48px',
                textAlign: 'center',
                color: '#8b949e',
              }}
            >
              {bag.message_count === 0
                ? 'This bag has no messages, so there is nothing to show.'
                : 'Select a topic to view its data, or a bookmark to see what was recorded around it.'}
            </div>
          ) : (
            <>
              <div style={{ display: 'flex', gap: 8, marginBottom: 12 }}>
                {TABS.map(t => {
                  const enabled =
                    t === 'plot' || (t === 'sync' && true) || (t === 'images' && isImageTopic) || t === 'scene'
                  return (
                    <button
                      key={t}
                      disabled={!enabled}
                      onClick={() => setActiveTab(t)}
                      style={{
                        background: activeTab === t ? '#1f6feb22' : '#21262d',
                        border:
                          activeTab === t ? '1px solid #1f6feb' : '1px solid #30363d',
                        borderRadius: 6,
                        padding: '6px 14px',
                        color: enabled ? '#e1e4e8' : '#484f58',
                        cursor: enabled ? 'pointer' : 'not-allowed',
                        fontSize: 13,
                      }}
                    >
                      {t.charAt(0).toUpperCase() + t.slice(1)}
                    </button>
                  )
                })}
              </div>

              {activeTab === 'plot' && (
                <>
                  {/* Density ribbon spans the full bag duration so the
                      user sees the global picture even when zoomed in. */}
                  <DensityRibbon
                    bagId={bagId}
                    highlightTopic={selectedTopic}
                    zoomRangeSec={xRangeSec}
                    onJumpToTimestampSec={handleJumpToTimestamp}
                    onZoom={zoomTo}
                    quiet={!plot || plot.error !== null || plot.resp!.damaged.length > 0}
                  />

                  {!plot ? (
                    <PlotMessage>Loading {selectedTopic}…</PlotMessage>
                  ) : plot.error !== null ? (
                    <PlotMessage alert>
                      {plot.error}
                      {xRangeSec && (
                        <div style={{ marginTop: 8 }}>
                          <button onClick={() => setXRangeSec(null)} style={toolButtonStyle}>Reset zoom</button>
                        </div>
                      )}
                      {undecodable.includes(selectedTopic) && (
                        <div style={{ marginTop: 8 }}>
                          <Link to={`/n/nb-bag-${bagId}`} style={{ color: '#58a6ff' }}>Open this bag&apos;s notebook</Link>
                        </div>
                      )}
                    </PlotMessage>
                  ) : topicData && (
                    <>
                      <div
                        style={{
                          display: 'flex',
                          flexWrap: 'wrap',
                          alignItems: 'center',
                          gap: 8,
                          fontSize: 12,
                          color: '#8b949e',
                          marginBottom: 8,
                        }}
                      >
                        <span>
                          {drawnLine(topicData.total, topicData.downsampled, lines)}
                          {xRangeSec && ` · zoomed to ${fmtWindow([xRangeSec.start, xRangeSec.end])}`}
                        </span>
                        <span style={{ flex: 1 }} />
                        {xRangeSec && (
                          <button
                            onClick={() => setXRangeSec(null)}
                            title="Or double-click the chart"
                            style={toolButtonStyle}
                          >
                            Reset zoom
                          </button>
                        )}
                        <button
                          onClick={() => setSelectMode(prev => !prev)}
                          title={
                            selectMode
                              ? 'Click to exit select mode (back to zoom)'
                              : 'Click, then drag horizontally on the chart to pick a range'
                          }
                          style={{
                            ...toolButtonStyle,
                            ...(selectMode ? { background: '#1f6feb', color: '#fff', border: '1px solid #1f6feb' } : {}),
                          }}
                        >
                          {selectMode ? '✓ Drag to select range' : 'Select range…'}
                        </button>
                        <button
                          onClick={() => setTrimRange(xRangeSec ?? readablePart(topicData, bag.duration_sec ?? 1))}
                          title={
                            xRangeSec
                              ? 'Use the current zoom range'
                              : 'Export this topic, or type the times to cut at'
                          }
                          style={toolButtonStyle}
                        >
                          {xRangeSec ? 'Trim current zoom…' : 'Trim manually…'}
                        </button>
                      </div>
                      {damagedLine(topicData.damaged) && (
                        <div role="alert" style={{ fontSize: 12, color: '#d29922', marginBottom: 8 }}>
                          {damagedLine(topicData.damaged)} To save the rest as a bag of its own, use Trim manually.
                        </div>
                      )}
                      <Notes classic notes={[...topicData.notes ?? [], ...derivedNotes]} />
                      <SeriesPicker lines={lines} on={on} shown={shown} onShown={setShown} />
                      {on.size > series.length && (
                        <div style={{ fontSize: 12, color: '#8b949e', marginBottom: 8 }}>
                          Charts for the first {series.length} of the {on.size} names picked above. Take some out to see the others.
                        </div>
                      )}
                      {derived.length > 0 && (
                        <DerivedList derived={derived} onRemove={id => setDerived(prev => prev.filter(d => d.id !== id))} />
                      )}
                      {derivedProblems.map(problem => (
                        <div key={problem} role="alert" style={{ fontSize: 12, color: '#f85149', marginBottom: 8 }}>{problem}</div>
                      ))}
                      {leftOutLine(topicData.left_out) && (
                        <div style={{ fontSize: 12, color: '#8b949e', marginBottom: 8 }}>
                          {leftOutLine(topicData.left_out)}
                        </div>
                      )}
                      {topicData.total === 0 ? (
                        <PlotMessage>
                          No messages on {selectedTopic}{xRangeSec && ` between ${fmtWindow([xRangeSec.start, xRangeSec.end])}`}.
                          {topicData.first_sec !== null && topicData.last_sec !== null &&
                            ` It runs from ${fmtSec(topicData.first_sec)} to ${fmtSec(topicData.last_sec)}.`}
                        </PlotMessage>
                      ) : lines.length === 0 && topicData.text.length > 0 ? (
                        <PlotMessage>
                          {selectedTopic} holds no numbers to plot. Its messages:
                          <Messages classic bagId={bagId} topic={selectedTopic} range={xRangeSec} />
                        </PlotMessage>
                      ) : series.length === 0 && derivedSeries.length === 0 && lines.length > 0 ? (
                        <PlotMessage>Every line is hidden. Click a name above to show it.</PlotMessage>
                      ) : (
                        <TopicPlot
                          series={series}
                          derivedSeries={derivedSeries}
                          range={xRangeSec}
                          onZoom={zoomTo}
                          onRangeSelected={(s, e) => {
                            const [start, end] = snapWindow([Math.max(0, s), e])
                            setTrimRange({ start, end })
                            // Auto-exit select mode after a successful pick
                            // so subsequent drags pan/zoom rather than re-
                            // opening the popover.
                            setSelectMode(false)
                          }}
                          selectMode={selectMode}
                          annotations={marks}
                          onPoint={sec => { pointedAt.current = sec }}
                          onMark={setMarking}
                        />
                      )}
                      {lines.length > 0 && (
                        <TextFields classic key={selectedTopic} fields={topicData.text} bagId={bagId} topic={selectedTopic} range={xRangeSec} />
                      )}
                    </>
                  )}
                </>
              )}

              {activeTab === 'sync' && (
                <SyncView
                  bagId={bagId}
                  availableTopics={bag.topics.map(t => t.name)}
                  undecodableTopics={undecodable}
                />
              )}

              {activeTab === 'images' && isImageTopic && (
                <ImageViewer
                  key={selectedTopic}
                  bagId={bagId}
                  topic={selectedTopic}
                  totalFrames={selectedTopicInfo!.message_count}
                  initialFrame={frame}
                  onFrame={setFrame}
                />
              )}

              {activeTab === 'scene' && (
                // Three.js can throw "Error creating WebGL context" on
                // browsers/systems without WebGL. Without this boundary
                // the exception unmounts the entire Explorer tree (caught
                // by /qa in v0.6 — ISSUE-001). Boundary contains the
                // failure to just the Scene tab and lets the user
                // navigate to other tabs without reloading.
                <ErrorBoundary
                  fallback={(error, reset) => {
                    const isWebGL = /WebGL/i.test(error.message)
                    return (
                      <div
                        style={{
                          padding: 'var(--space-5)',
                          background: 'var(--color-bg-card)',
                          border: '1px solid var(--color-border)',
                          borderRadius: 'var(--radius-lg)',
                          color: 'var(--color-text)',
                          textAlign: 'center',
                        }}
                        role="alert"
                      >
                        <div style={{ fontSize: 'var(--text-xl)', fontWeight: 600, marginBottom: 'var(--space-2)' }}>
                          {isWebGL
                            ? '3D scene viewer unavailable'
                            : 'Scene viewer error'}
                        </div>
                        <div
                          style={{
                            color: 'var(--color-text-secondary)',
                            fontSize: 'var(--text-base)',
                            marginBottom: 'var(--space-4)',
                            maxWidth: 560,
                            margin: '0 auto var(--space-4)',
                          }}
                        >
                          {isWebGL
                            ? 'WebGL is not available in this browser. The 3D scene viewer needs it for rendering. Try enabling hardware acceleration, updating your GPU driver, or using a different browser. The other Explorer tabs still work.'
                            : error.message}
                        </div>
                        <button
                          onClick={reset}
                          style={{
                            padding: 'var(--space-2) var(--space-4)',
                            background: 'var(--color-bg-elevated)',
                            color: 'var(--color-text)',
                            border: '1px solid var(--color-border)',
                            borderRadius: 'var(--radius-md)',
                            cursor: 'pointer',
                            fontSize: 'var(--text-base)',
                          }}
                        >
                          Try again
                        </button>
                      </div>
                    )
                  }}
                >
                  <SceneViewer
                    bagId={bagId}
                    bagDurationSec={bag.duration_sec}
                  />
                </ErrorBoundary>
              )}
            </>
          )}
        </div>

        {/* Right rail: bookmarks */}
        <BookmarksPanel
          bagId={bagId}
          onJump={openBookmark}
          annotations={annotations}
          loading={annotationsLoading}
          onAnnotationsChanged={setAnnotations}
          onAdd={startBookmark}
        />
      </div>

      {marking !== null && (
        <BookmarkDialog
          at={marking}
          lastSec={bag.changed ? null : bag.duration_sec ?? 0}
          topic={selectedTopic}
          onSave={saveBookmark}
          onClose={() => setMarking(null)}
        />
      )}

      {showExport && (
        <ExportDialog
          bagId={bagId}
          availableTopics={bag.topics.map(t => t.name).filter(t => !undecodable.includes(t))}
          undecodableTopics={undecodable}
          imageTopics={bag.topics.filter(t => IMAGE_TYPES.has(t.message_type)).map(t => t.name)}
          onClose={() => setShowExport(false)}
        />
      )}

      {showExplain && xRangeSec && (
        <ExplainPanel
          bagId={bagId}
          startSec={xRangeSec.start}
          endSec={xRangeSec.end}
          onClose={() => setShowExplain(false)}
        />
      )}

      {showTransformEditor && selectedTopic && (
        <TransformEditor
          bagId={bagId}
          topic={selectedTopic}
          numericColumns={numericColumns}
          initialColumn={defaultColumn(lines)}
          onSave={added => setDerived(prev => [...prev, { ...added, id: nextDerivedId.current++ }])}
          onClose={() => setShowTransformEditor(false)}
        />
      )}

      {trimRange && (
        <TrimExportPopover
          bagId={bagId}
          startSec={trimRange.start}
          endSec={trimRange.end}
          availableTopics={bag.topics.map(t => t.name)}
          undecodableTopics={undecodable}
          defaultTopics={selectedTopic ? [selectedTopic] : []}
          onClose={() => setTrimRange(null)}
        />
      )}
    </HeldView.Provider>
  )
}

// Where a topic opens: a camera's on its pictures.
const firstTab = (bag: Bag, topic: string | null): Tab =>
  (bag.topics.some(t => t.name === topic && IMAGE_TYPES.has(t.message_type)) ? 'images' : 'plot')

function fromAddress(params: URLSearchParams, bag: Bag) {
  const name = params.get('topic')
  const topic = bag.topics.some(t => t.name === name) ? name : null
  const [start, end] = [Number(params.get('start') ?? NaN), Number(params.get('end') ?? NaN)]
  return {
    topic,
    range: topic && start >= 0 && end > start && end !== Infinity ? { start, end } : null,
    frame: Number(params.get('frame')) || 0,
    tab: TABS.find(t => t === params.get('tab') && (t !== 'images' || firstTab(bag, topic) === t)) ?? firstTab(bag, topic),
  }
}

const toolButtonStyle: React.CSSProperties = {
  background: '#21262d',
  color: '#e1e4e8',
  border: '1px solid #30363d',
  borderRadius: 6,
  padding: '4px 12px',
  cursor: 'pointer',
  fontSize: 12,
}

// What stands where the chart would.
function PlotMessage({ alert = false, children }: { alert?: boolean; children: React.ReactNode }) {
  return (
    <div
      role={alert ? 'alert' : undefined}
      style={{
        background: '#161b22',
        border: `1px solid ${alert ? '#f85149' : '#30363d'}`,
        borderRadius: 8,
        padding: 24,
        color: alert ? '#e1e4e8' : '#8b949e',
        textAlign: 'center',
        fontSize: 13,
      }}
    >
      {children}
    </div>
  )
}

// The series added in the Transform editor, each with a way out.
function DerivedList({ derived, onRemove }: { derived: Derived[]; onRemove: (id: number) => void }) {
  return (
    <div
      role="group" aria-label="Derived series"
      style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 6, marginBottom: 8, fontSize: 11, color: '#8b949e' }}
    >
      Derived:
      {derived.map(({ id, label }) => (
        <span
          key={id}
          style={{
            display: 'inline-flex', alignItems: 'center', gap: 4, padding: '2px 4px 2px 10px', maxWidth: '100%',
            border: '1px solid #a371f7', borderRadius: 12, color: '#e1e4e8', overflowWrap: 'anywhere',
          }}
        >
          {label}
          <button
            aria-label={`Remove ${label}`} title={`Remove ${label}`} onClick={() => onRemove(id)}
            style={{ background: 'none', border: 'none', color: '#8b949e', cursor: 'pointer', padding: '0 6px', fontSize: 13 }}
          >×</button>
        </span>
      ))}
    </div>
  )
}

// The topic's fields as buttons that hide or show their line. Header stamps
// and sequence numbers start hidden (plotSeries.ts says why).
function SeriesPicker({ lines, on, shown, onShown }: {
  lines: Line[]
  on: Set<string>
  shown: string[] | undefined
  onShown: (labels: string[] | undefined) => void
}) {
  if (lines.length < 2) return null
  const set = (keep: (label: string) => boolean) => onShown(lines.map(l => l.label).filter(keep))
  const chip = (isOn: boolean): React.CSSProperties => ({
    background: isOn ? '#1f6feb22' : 'transparent',
    border: `1px solid ${isOn ? '#1f6feb' : '#30363d'}`,
    borderRadius: 12,
    padding: '2px 10px',
    color: isOn ? '#e1e4e8' : '#8b949e',
    cursor: 'pointer',
    fontSize: 11,
  })
  return (
    <div
      role="group"
      aria-label="Lines shown"
      style={{ display: 'flex', flexWrap: 'wrap', gap: 6, marginBottom: 8, maxHeight: 92, overflowY: 'auto' }}
    >
      {lines.map(({ label }) => (
        <button
          key={label}
          aria-pressed={on.has(label)}
          title={on.has(label) ? `Hide ${label}` : `Show ${label}`}
          onClick={() => set(l => (l === label ? !on.has(label) : on.has(l)))}
          style={chip(on.has(label))}
        >
          {label}
        </button>
      ))}
      {lines.length <= MAX_SUBPLOTS && <button onClick={() => set(() => true)} style={{ ...chip(false), border: 'none' }}>All</button>}
      <button onClick={() => set(() => false)} style={{ ...chip(false), border: 'none' }}>None</button>
      {shown && <button onClick={() => onShown(undefined)} style={{ ...chip(false), border: 'none' }}>Default</button>}
    </div>
  )
}

// Past this many topics the list gets a filter.
const FILTER_FROM = 12

// The sidebar: a box that scrolls on its own, so the chart stays put, with
// one Tab stop and arrow keys between the topics.
function TopicList({ topics, undecodable, selected, onSelect }: {
  topics: Bag['topics']
  undecodable: string[]
  selected: string | null
  onSelect: (name: string) => void
}) {
  const [filter, setFilter] = useState('')
  const needle = filter.trim().toLowerCase()
  const listed = needle
    ? topics.filter(t => `${t.name} ${t.message_type}`.toLowerCase().includes(needle))
    : topics
  const tabStop = listed.some(t => t.name === selected) ? selected : listed[0]?.name

  function onKeyDown(e: React.KeyboardEvent<HTMLDivElement>) {
    const rows = [...e.currentTarget.querySelectorAll<HTMLButtonElement>('button')]
    const at = rows.indexOf(document.activeElement as HTMLButtonElement)
    const to = { ArrowDown: at + 1, ArrowUp: at - 1, Home: 0, End: rows.length - 1 }[e.key]
    if (at < 0 || to === undefined) return
    e.preventDefault()
    rows[Math.max(0, Math.min(rows.length - 1, to))].focus()
  }

  return (
    <div
      className="explorer-side explorer-topics"
      style={{
        background: '#161b22',
        border: '1px solid #30363d',
        borderRadius: '8px',
        padding: '12px',
        height: 'fit-content',
        display: 'flex',
        flexDirection: 'column',
      }}
    >
      <h2
        style={{
          fontSize: '14px',
          fontWeight: 600,
          marginBottom: '12px',
          color: '#8b949e',
        }}
      >
        Topics
      </h2>
      {topics.length > FILTER_FROM && (
        <input
          type="search"
          value={filter}
          onChange={e => setFilter(e.target.value)}
          placeholder={`Filter ${topics.length} topics…`}
          aria-label="Filter topics"
          style={{
            background: '#0d1117',
            border: '1px solid #30363d',
            borderRadius: 6,
            padding: '6px 8px',
            color: '#e1e4e8',
            fontSize: 12,
            marginBottom: 8,
          }}
        />
      )}
      <div style={{ overflowY: 'auto', minHeight: 0 }} onKeyDown={onKeyDown}>
        {listed.map(topic => (
          <button
            key={topic.name}
            tabIndex={topic.name === tabStop ? 0 : -1}
            aria-pressed={selected === topic.name}
            onClick={() => onSelect(topic.name)}
            style={{
              display: 'block',
              width: '100%',
              textAlign: 'left',
              fontFamily: 'inherit',
              padding: '8px 12px',
              borderRadius: '6px',
              cursor: 'pointer',
              marginBottom: '4px',
              background: selected === topic.name ? '#1f6feb22' : 'transparent',
              border:
                selected === topic.name
                  ? '1px solid #1f6feb'
                  : '1px solid transparent',
            }}
          >
            <div
              style={{
                fontSize: '13px',
                fontWeight: 500,
                color: '#58a6ff',
                overflowWrap: 'anywhere',
              }}
            >
              {topic.name}
            </div>
            <div style={{ fontSize: '12px', color: '#8b949e', overflowWrap: 'anywhere' }}>
              {topic.message_type} | {count(topic.message_count, 'msg')}
              {undecodable.includes(topic.name) && ' | no decoder'}
            </div>
          </button>
        ))}
        {listed.length === 0 && (
          <div style={{ fontSize: 12, color: '#8b949e', padding: 8 }}>
            {topics.length ? `No topic matches “${filter}”.` : 'This bag has no topics.'}
          </div>
        )}
      </div>
    </div>
  )
}
