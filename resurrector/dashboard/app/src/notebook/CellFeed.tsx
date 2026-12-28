import React from 'react'
import { Bag } from '../api'
import { Cell, cellCommand } from './types'
import NotebookCell from './NotebookCell'
import ErrorBoundary from '../components/ErrorBoundary'
import { CELL_GUIDES } from './guides'
import HealthCell from './cells/HealthCell'
import PlotCell from './cells/PlotCell'
import StatsCell from './cells/StatsCell'
import SyncCell from './cells/SyncCell'
import ImageCell from './cells/ImageCell'
import SceneCell from './cells/SceneCell'
import SearchCell from './cells/SearchCell'
import TransformCell from './cells/TransformCell'
import CompareCell from './cells/CompareCell'
import QueryCell from './cells/QueryCell'

// Renders the active notebook's cell list. Maps each cell to the shared
// NotebookCell shell wrapping its type-specific body + optional header
// extras (topic dropdowns). New cell types plug in here.

interface Props {
  cells: Cell[]
  bagId?: number
  allBags: Bag[]
  plottableTopics: string[]
  syncableTopics: string[]
  imageTopics: string[]
  pointcloudTopics: string[]
  messageCountFor: (topic: string) => number | undefined   // undefined: another bag's
  sceneAtSec: number
  runtime: Record<string, number>
  // The time a cell shows, in seconds from the bag's start: the shared
  // cursor, or its own.
  cursorFor: (cell: Cell) => number | null
  onDelete: (id: string) => void
  onRuntime: (id: string, ms: number) => void
  onPatchCell: (id: string, patch: Partial<Cell>) => void
  onCursor: (cell: Cell, sec: number | null) => void
  onToggleLink: (cell: Cell) => void
  onOpenFrame: (bagId: number, topic: string, frameIndex: number) => void
  onPlot: (topic: string, window: [number, number]) => void
  onOtherFile: () => void   // a cell found that the bag's file was replaced
}

// The clock pill in a time-based cell's header: Shared time ⇄ Own time.
function timeToggle(unlinked: boolean, onToggle: () => void) {
  return (
    <button
      className={`nb-time-toggle ${unlinked ? 'own' : 'shared'}`}
      onClick={onToggle}
      title={unlinked ? 'On its own time — click to relink' : 'Following the shared cursor — click to detach'}
    >
      ◷ {unlinked ? 'Own time' : 'Shared time'}
    </button>
  )
}

function topicSelect(
  value: string | undefined,
  options: string[],
  onChange: (v: string) => void,
) {
  return (
    <select
      className="nb-cell-select"
      value={value ?? ''}
      onChange={e => onChange(e.target.value)}
      aria-label="Cell topic"
    >
      {/* The cell's own topic, though the bag can't offer it (no decoder, another bag's). */}
      {!options.includes(value ?? '') && <option value={value ?? ''}>{value ?? 'Pick a topic'}</option>}
      {options.map(t => <option key={t} value={t}>{t}</option>)}
    </select>
  )
}

export default function CellFeed(props: Props) {
  const {
    cells, bagId, allBags, plottableTopics, syncableTopics, imageTopics, pointcloudTopics, messageCountFor,
    sceneAtSec, runtime, cursorFor, onDelete, onRuntime, onPatchCell,
    onCursor, onToggleLink, onOpenFrame, onPlot, onOtherFile,
  } = props

  return (
    <>
      {cells.map((cell, i) => {
        let body: React.ReactNode
        let headerExtras: React.ReactNode = null
        const rt = (ms: number) => onRuntime(cell.id, ms)
        const patch = (p: Partial<Cell>) => onPatchCell(cell.id, p)
        // The lines, column and window picked on one topic aren't the next one's.
        const setTopic = (topic: string) => patch({ topic, shown: undefined, column: undefined, window: undefined })
        const linkToggle = timeToggle(!!cell.ownTime, () => onToggleLink(cell))

        switch (cell.type) {
          case 'health':
            body = <HealthCell bagId={bagId} plottable={plottableTopics} onRuntime={rt} onPlot={onPlot} />
            break
          case 'plot':
            body = (
              <PlotCell
                bagId={bagId} topic={cell.topic} onRuntime={rt}
                shown={cell.shown} onShown={shown => patch({ shown })}
                window={cell.window} onWindow={window => patch({ window })}
                cursor={cursorFor(cell)} onCursor={sec => onCursor(cell, sec)}
                onOtherFile={onOtherFile}
              />
            )
            headerExtras = (
              <>
                {topicSelect(cell.topic, plottableTopics, setTopic)}
                {linkToggle}
              </>
            )
            break
          case 'stats':
            body = <StatsCell bagId={bagId} topic={cell.topic} onRuntime={rt} />
            headerExtras = topicSelect(cell.topic, plottableTopics, setTopic)
            break
          case 'sync':
            body = (
              <SyncCell
                bagId={bagId} topics={cell.topics} choices={syncableTopics} messageCountFor={messageCountFor}
                method={cell.method} toleranceMs={cell.toleranceMs} toleranceTyped={cell.toleranceTyped} anchor={cell.anchor}
                onRuntime={rt} onPatch={patch} cursor={cursorFor(cell)}
              />
            )
            headerExtras = linkToggle
            break
          case 'image':
            body = (
              <ImageCell
                bagId={bagId} topic={cell.topic}
                frameCount={cell.topic ? messageCountFor(cell.topic) ?? 0 : 0}
                frame={cell.frame ?? 0}
                onSetFrame={frame => patch({ frame })}
                cursor={cursorFor(cell)}
                following={!cell.ownTime}
              />
            )
            headerExtras = (
              <>
                {imageTopics.length > 1 ? topicSelect(cell.topic, imageTopics, setTopic) : null}
                {linkToggle}
              </>
            )
            break
          case 'scene':
            body = (
              <SceneCell
                bagId={bagId} topic={cell.topic} empty={!!cell.topic && messageCountFor(cell.topic) === 0}
                atSec={sceneAtSec} onRuntime={rt}
              />
            )
            headerExtras = pointcloudTopics.length > 1
              ? topicSelect(cell.topic, pointcloudTopics, setTopic)
              : null
            break
          case 'search':
            body = (
              <SearchCell
                bagId={bagId}
                bagPath={allBags.find(b => b.id === bagId)?.path}
                query={cell.query} minSimilarity={cell.minSimilarity} onOpenFrame={onOpenFrame} onRuntime={rt} onPatch={patch}
              />
            )
            break
          case 'transform':
            body = (
              <TransformCell
                bagId={bagId} topic={cell.topic}
                op={cell.op} column={cell.column} expression={cell.expression} params={cell.params}
                onRuntime={rt}
                onPatch={patch}
              />
            )
            headerExtras = topicSelect(cell.topic, plottableTopics, setTopic)
            break
          case 'compare':
            body = (
              <CompareCell
                topic={cell.topic} column={cell.column} bagPaths={cell.bagPaths}
                allBags={allBags} defaultBagId={bagId}
                onRuntime={rt}
                onPatch={patch}
              />
            )
            break
          case 'query':
            body = (
              <QueryCell
                bagId={bagId} topic={cell.topic} expression={cell.expression}
                onRuntime={rt}
                onPatch={patch}
              />
            )
            headerExtras = topicSelect(cell.topic, plottableTopics, setTopic)
            break
          default:
            body = <div className="nb-cell-loading">{cell.type} cell — coming in a later slice.</div>
        }

        return (
          <NotebookCell
            key={cell.id}
            index={i + 1}
            command={cellCommand(cell)}
            runtimeMs={runtime[cell.id] ?? null}
            collapsed={!!cell.collapsed}
            onToggleCollapse={() => patch({ collapsed: !cell.collapsed })}
            onDelete={() => onDelete(cell.id)}
            headerExtras={headerExtras}
            guide={CELL_GUIDES[cell.type]}
          >
            {/* A cell is kept in the browser: one that fails outside of this would take the page away for good. */}
            <ErrorBoundary resetKey={`${bagId} ${JSON.stringify(cell)}`}>{body}</ErrorBoundary>
          </NotebookCell>
        )
      })}
    </>
  )
}
