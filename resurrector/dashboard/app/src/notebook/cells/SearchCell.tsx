import React, { useEffect, useRef, useState } from 'react'
import { api, ApiError, FrameHit } from '../../api'
import { installFollowUp, useCapabilityCheck } from '../../components/InstallBanner'
import { useBagFile } from '../../lib/bagFile'
import { useCliCommand } from '../../lib/cliCommand'
import { FIRST_SEARCH_NOTE, matchCount, recordedText, secondsText, useSlow } from '../../lib/frameSearch'
import CopyCommand from '../CopyCommand'
import { LEAST_SIMILAR, MOST_SIMILAR } from '../types'

// `search` cell body — CLIP semantic frame search via /api/search/frames.
// Query input + min-similarity slider + result grid. "Open frame" adds an
// image cell at that timestamp. Degrades gracefully when the vision extras
// aren't installed or no frames are indexed (the honest empty states). A
// cell that comes with a query (typed in the command bar, or saved with the
// notebook) runs it.

interface Search { query: string; minSim: number; limit: number }

const FIRST_PAGE = 24
const MOST = 100 // the server's largest top_k

// Copyable install/setup command inside a cell banner.
function CmdRow({ cmd }: { cmd: string }) {
  return <CopyCommand cmd={cmd} rowClassName="nb-cell-banner-cmd" copyClassName="nb-cell-banner-copy" />
}

export default function SearchCell({
  bagId, bagPath, query, minSimilarity, onOpenFrame, onRuntime, onPatch,
}: {
  bagId?: number
  // Full path: the copied command runs from whatever folder the terminal is in.
  bagPath?: string
  query?: string
  minSimilarity?: number
  onOpenFrame: (bagId: number, topic: string, frameIndex: number) => void
  onRuntime?: (ms: number) => void
  onPatch: (patch: { query?: string; minSimilarity?: number }) => void
}) {
  const [q, setQ] = useState(query ?? '')
  const [found, setFound] = useState<{ hits: FrameHit[]; total: number }>({ hits: [], total: 0 })
  const [minSim, setMinSim] = useState(minSimilarity ?? LEAST_SIMILAR)
  // The last search asked for; the slider and "Show more" vary it. The text
  // box may already hold the next query.
  const asked = useRef<Search | null>(null)
  const sliderTimer = useRef<number | undefined>(undefined)
  const [missing, setMissing] = useState<string[]>([])
  const [status, setStatus] = useState<'idle' | 'loading' | 'ok' | 'no_vision' | 'no_frames' | 'error'>('idle')
  const [errMsg, setErrMsg] = useState<string | null>(null)
  const [checkNote, setCheckNote] = useState<string | null>(null)
  const { caps, problem: capsProblem } = useCapabilityCheck()
  const visionCap = caps?.vision
  const file = useBagFile()
  const cli = useCliCommand()
  const slow = useSlow(status === 'loading')
  const indexCmd = bagPath ? cli('index-frames', bagPath) : `${cli('index-frames')} <bag>`

  useEffect(() => () => window.clearTimeout(sliderTimer.current), [])

  // Pre-check on add (the classic Search page's install banner, in-cell):
  // vision extras missing → banner immediately, not after a failed search.
  // Vision present but this bag has no indexed frames → the index-frames
  // banner, same rule. The post-run error handling below stays as fallback.
  // Returns why it couldn't check, if it couldn't.
  async function check(live: () => boolean = () => true): Promise<string | null> {
    if (bagId == null || !(visionCap || capsProblem)) return null
    if (visionCap && !visionCap.available) {
      setStatus('no_vision')
      return null
    }
    try {
      const r = await api.getFrameIndexStatus(bagId)
      if (!live()) return null
      setMissing(r.topics_missing)
      if (!r.indexed) setStatus('no_frames')
      else if (!asked.current && query?.trim()) search(query)
      else setStatus(prev => (prev === 'no_frames' || prev === 'no_vision' ? 'idle' : prev))
      return null
    } catch (e: any) { // searching still works
      return String(e?.message ?? e)
    }
  }

  // Again when the window gets the focus: index-frames runs in a terminal.
  const visionReady = visionCap?.available ?? (capsProblem ? 'unknown' : undefined)
  const recheck = useRef(check)
  recheck.current = check
  useEffect(() => {
    let mounted = true
    const live = () => mounted
    const onFocus = () => { void recheck.current(live) }
    onFocus()
    window.addEventListener('focus', onFocus)
    return () => { mounted = false; window.removeEventListener('focus', onFocus) }
  }, [bagId, visionReady, file])

  // Another file: the results on screen are of the old one's frames.
  useEffect(() => {
    if (asked.current) run({ ...asked.current })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [file])

  async function checkAgain() {
    setCheckNote('Checking…')
    const problem = await check()
    setCheckNote(problem ? `Couldn’t check: ${problem}` : 'Still not indexed. The command prints a line when it is done.')
  }

  // The pre-check states disable the input — searching would only fail.
  const blocked = status === 'no_vision' || status === 'no_frames'

  function submit() {
    if (!q.trim()) return
    onPatch({ query: q })
    search(q)
  }

  function search(text: string) {
    setStatus('loading'); setErrMsg(null)
    run({ query: text, minSim, limit: FIRST_PAGE })
  }

  // The results on screen stay until the new ones are here.
  function run(search: Search) {
    if (bagId == null) return
    window.clearTimeout(sliderTimer.current)
    asked.current = search
    const t0 = performance.now()
    api.searchFrames(search.query, { bagId, minSimilarity: search.minSim, topK: search.limit })
      .then(r => {
        if (asked.current !== search) return // a newer search has started
        setFound({ hits: r.results as FrameHit[], total: r.total })
        setStatus('ok')
        onRuntime?.(performance.now() - t0)
      })
      .catch(e => {
        if (asked.current !== search) return
        const kind = e instanceof ApiError && e.detail && typeof e.detail === 'object'
          ? (e.detail as any).detail?.kind : undefined
        if (kind === 'vision_not_installed') setStatus('no_vision')
        else if (kind === 'no_indexed_frames') setStatus('no_frames')
        else { setStatus('error'); setErrMsg(String(e?.message ?? e)) }
      })
  }

  function changeMinSim(value: number) {
    setMinSim(value)
    onPatch({ minSimilarity: value === LEAST_SIMILAR ? undefined : value })
    window.clearTimeout(sliderTimer.current)
    const last = asked.current
    if (last) sliderTimer.current = window.setTimeout(() => run({ ...last, minSim: value }), 200)
  }

  return (
    <div>
      <div className="nb-search-row">
        <input
          className="nb-search-input"
          value={q}
          disabled={blocked}
          onChange={e => setQ(e.target.value)}
          onKeyDown={e => { if (e.key === 'Enter') submit() }}
          placeholder="describe a frame — e.g. gripper near the table, bright outdoor scene"
        />
        <button className="nb-search-go" onClick={submit} disabled={blocked}>Search</button>
      </div>

      {status === 'no_vision' && (
        <div className="nb-cell-banner">
          <div className="nb-cell-banner-title">Semantic search needs the vision extras.</div>
          <div className="nb-cell-banner-body">CLIP runs locally. Install the extra with:</div>
          <CmdRow cmd={visionCap?.install_command ?? "pip install 'rosbag-resurrector[vision]'"} />
          {installFollowUp(visionCap ?? {}).map(line => (
            <div key={line} className="nb-cell-banner-note">{line}</div>
          ))}
        </div>
      )}
      {status === 'no_frames' && (
        <div className="nb-cell-banner">
          <div className="nb-cell-banner-title">This bag&rsquo;s frames aren&rsquo;t indexed yet.</div>
          <div className="nb-cell-banner-body">
            One-time step: compute CLIP embeddings for the camera frames, then search away.
          </div>
          <CmdRow cmd={indexCmd} />
          <div className="nb-cell-banner-note">
            <button className="nb-btn" onClick={checkAgain}>Check again</button>{' '}
            <span role="status">{checkNote}</span>
          </div>
        </div>
      )}
      {!blocked && missing.length > 0 && (
        <details className="nb-search-missing">
          <summary>Not indexed yet, so not searched: {missing.join(', ')}</summary>
          <CmdRow cmd={indexCmd} />
        </details>
      )}
      {status === 'error' && <div className="nb-search-msg">Search failed: {errMsg}</div>}
      {status === 'loading' && <div className="nb-search-msg">Searching… {slow && FIRST_SEARCH_NOTE}</div>}

      {status === 'ok' && (
        <>
          <div className="nb-search-controls">
            <span role="status">{matchCount(found.hits.length, found.total, 'frame')}</span>
            <label>
              min similarity {minSim.toFixed(2)}{' '}
              <input
                className="nb-search-slider" type="range" min={0} max={MOST_SIMILAR} step={0.01}
                value={minSim} onChange={e => changeMinSim(Number(e.target.value))}
                aria-label="Minimum similarity"
              />
            </label>
            <span className="nb-search-backend">CLIP ViT-B/32 · local</span>
          </div>
          {found.hits.length === 0 ? (
            <div className="nb-search-msg">No frames above the similarity threshold.</div>
          ) : (
            <div className="nb-search-grid">
              {found.hits.map((h, i) => (
                <div className="nb-search-card" key={i}>
                  <div className="nb-search-thumb">
                    <img src={api.frameUrl(h.bag_id, h.topic, h.frame_index, 240)} alt="" />
                    <span className="nb-search-sim">{h.similarity.toFixed(2)}</span>
                  </div>
                  <div className="nb-search-meta">
                    <div className="nb-search-bag" title={h.bag_path}>{h.bag_name}</div>
                    <div className="nb-search-topic">{h.topic}</div>
                    <div className="nb-search-bar">
                      <div className="nb-search-bar-fill" style={{ width: `${Math.min(100, (h.similarity / MOST_SIMILAR) * 100)}%` }} />
                    </div>
                    <div className="nb-search-ts" title={recordedText(h.timestamp_sec)}>{secondsText(h.offset_sec)}</div>
                    <button className="nb-search-open" onClick={() => onOpenFrame(h.bag_id, h.topic, h.frame_index)}>
                      Open frame →
                    </button>
                  </div>
                </div>
              ))}
            </div>
          )}
          {found.hits.length < Math.min(found.total, MOST) && (
            <button
              className="nb-search-open"
              onClick={() => { if (asked.current) run({ ...asked.current, limit: MOST }) }}
            >
              Show {Math.min(found.total, MOST) - found.hits.length} more
            </button>
          )}
        </>
      )}
    </div>
  )
}
