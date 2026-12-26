import React, { useEffect, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { api, ClipHit, FrameHit, FrameSearchResult, SearchIndexStatus, SearchIndexBagEntry } from '../api'
import { InstallBanner, useCapability } from '../components/InstallBanner'
import { NumberField } from '../components/NumberField'
import { useCliCommand } from '../lib/cliCommand'
import { copyText } from '../lib/copyText'
import { count } from '../lib/format'
import { FIRST_SEARCH_NOTE, frameLink, matchCount, recordedText, secondsText, useSlow } from '../lib/frameSearch'
import { useOnReturn } from '../lib/useOnReturn'
import { useTitle } from '../lib/useTitle'
import { isMac } from '../notebook/CopyCommand'

const DEFAULTS = { pause: 2, topK: 20, minSimilarity: 0.15 }

// The search lives in the URL, so Back from a result shows the results again.
function searchFromUrl(params: URLSearchParams) {
  const number = (key: string, fallback: number) => {
    const value = params.get(key)
    return value && Number.isFinite(Number(value)) ? Number(value) : fallback
  }
  return {
    query: params.get('q') ?? '',
    clips: params.get('clips') === '1',
    pause: number('pause', DEFAULTS.pause),
    topK: number('k', DEFAULTS.topK),
    minSimilarity: number('min', DEFAULTS.minSimilarity),
  }
}

export default function Search() {
  useTitle('Search')
  const [params, setParams] = useSearchParams()
  const url = params.toString()
  const [form, setForm] = useState(() => searchFromUrl(params))
  // Counts submits: pressing Search again with nothing changed searches again.
  const [submits, setSubmits] = useState(0)
  const [result, setResult] = useState<FrameSearchResult | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)
  const [status, setStatus] = useState<SearchIndexStatus | null>(null)
  const [statusError, setStatusError] = useState<string | null>(null)
  const visionCap = useCapability('vision')
  const slow = useSlow(loading)

  // Again when the page is back in front: index-frames runs in a terminal.
  const askStatus = () => {
    api.getSearchIndexStatus().then(
      s => { setStatus(s); setStatusError(null) },
      e => setStatusError(String(e?.message ?? e)))
  }
  useEffect(askStatus, [])
  useOnReturn(askStatus)

  useEffect(() => {
    const search = searchFromUrl(params)
    setForm(search)
    setResult(null)
    setError(null)
    if (!search.query.trim()) return
    let cancelled = false
    setLoading(true)
    api.searchFrames(search.query, {
      topK: search.topK,
      clips: search.clips,
      clipDuration: search.pause,
      minSimilarity: search.minSimilarity,
    }).then(
      r => { if (!cancelled) setResult(r) },
      e => { if (!cancelled) setError(e instanceof Error ? e.message : String(e)) },
    ).finally(() => { if (!cancelled) setLoading(false) })
    return () => { cancelled = true; setLoading(false) }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [url, submits])

  function submit(e: React.FormEvent) {
    e.preventDefault()
    if (!form.query.trim() || searching) return
    const next: Record<string, string> = { q: form.query }
    if (form.clips) {
      next.clips = '1'
      if (form.pause !== DEFAULTS.pause) next.pause = String(form.pause)
    }
    if (form.topK !== DEFAULTS.topK) next.k = String(form.topK)
    if (form.minSimilarity !== DEFAULTS.minSimilarity) next.min = String(form.minSimilarity)
    setParams(next, { replace: new URLSearchParams(next).toString() === url })
    setSubmits(n => n + 1)
  }

  const set = (change: Partial<typeof form>) => setForm(f => ({ ...f, ...change }))
  const noIndexedBags = status !== null && status.indexed_bags.length === 0
  // Another query can be sent before the answer to this one.
  const searching = loading && JSON.stringify(form) === JSON.stringify(searchFromUrl(params))
  const searchDisabled = searching || !form.query.trim() || noIndexedBags

  return (
    <div>
      <h1 style={{ fontSize: 24, fontWeight: 600, marginBottom: 4 }}>Semantic frame search</h1>
      <p style={{ color: '#8b949e', fontSize: 14, marginBottom: 20 }}>
        Describe what you're looking for in plain English. We match against CLIP
        embeddings of video frames, which the <code>index-frames</code> command
        builds once per bag.
      </p>

      {visionCap && !visionCap.available && (
        <InstallBanner
          capability={visionCap}
          title="Semantic search needs the vision extras."
          helperText="Install once to enable CLIP-powered frame search:"
        />
      )}

      {status && status.vision_available && noIndexedBags && (
        <EmptyIndexBanner unindexed={status.unindexed_bags} />
      )}

      {statusError && (
        <div style={bannerStyle('#3a1a1a', '#f85149')}>
          <strong>Couldn't check index status.</strong>
          <div style={{ marginTop: 6, fontSize: 13 }}>{statusError}</div>
        </div>
      )}

      <form onSubmit={submit} style={{ marginBottom: 24 }}>
        <div style={{ display: 'flex', gap: 8, marginBottom: 12 }}>
          <input
            value={form.query}
            onChange={e => set({ query: e.target.value })}
            placeholder="robot dropping object, gripper collision with table, bright outdoor scene..."
            aria-label="What to look for"
            autoFocus
            disabled={noIndexedBags}
            style={{
              flex: 1,
              background: '#0d1117',
              border: '1px solid #30363d',
              borderRadius: 6,
              padding: '10px 14px',
              color: '#e1e4e8',
              fontSize: 14,
              opacity: noIndexedBags ? 0.5 : 1,
            }}
          />
          <button
            type="submit"
            disabled={searchDisabled}
            style={{
              background: searchDisabled ? '#21262d' : '#238636',
              color: '#fff',
              border: 'none',
              borderRadius: 6,
              padding: '10px 20px',
              cursor: searchDisabled ? 'not-allowed' : 'pointer',
              fontSize: 14,
              fontWeight: 600,
            }}
          >
            {searching ? 'Searching...' : 'Search'}
          </button>
        </div>

        <div style={{ display: 'flex', gap: 16, alignItems: 'center', fontSize: 13, color: '#8b949e' }}>
          <label style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
            <input type="checkbox" checked={form.clips} onChange={e => set({ clips: e.target.checked })} />
            Return clips instead of single frames
          </label>
          {form.clips && (
            <label title="A clip ends when nothing matches for longer than this.">
              Longest pause in a clip:{' '}
              <NumberField
                value={form.pause}
                onValue={pause => set({ pause })}
                min={0}
                max={30}
                step={0.5}
                style={numberStyle}
              />
              s
            </label>
          )}
          <label>
            Top K:{' '}
            <NumberField
              value={form.topK}
              onValue={topK => set({ topK })}
              min={1}
              max={100}
              style={numberStyle}
            />
          </label>
          <label>
            Min similarity:{' '}
            <NumberField
              value={form.minSimilarity}
              onValue={minSimilarity => set({ minSimilarity })}
              min={0}
              max={1}
              step={0.01}
              style={numberStyle}
            />
          </label>
        </div>
      </form>

      {slow && (
        <p style={{ color: '#8b949e', fontSize: 13, marginBottom: 16 }}>{FIRST_SEARCH_NOTE}</p>
      )}

      {error && (
        <div role="alert" style={bannerStyle('#3a1a1a', '#f85149')}>
          <strong>The search didn't run.</strong>
          <div style={{ marginTop: 8, fontSize: 13 }}>{error}</div>
        </div>
      )}

      {!result && !error && !loading && !noIndexedBags && status?.vision_available && (
        <div style={bannerStyle('#161b22', '#8b949e')}>
          Enter a query above to search your indexed frames.
          {status.indexed_bags.length > 0 && (
            <div style={{ marginTop: 8, fontSize: 12, color: '#6e7681' }}>
              Currently searching across {status.indexed_bags.length} indexed
              bag{status.indexed_bags.length === 1 ? '' : 's'} (
              {count(status.indexed_bags.reduce((s, b) => s + b.frame_count, 0), 'frame')}).
            </div>
          )}
        </div>
      )}

      {result && result.results.length === 0 && (
        <div style={bannerStyle('#1c1c0e', '#d29922')}>
          <strong>No matches found.</strong>
          <div style={{ marginTop: 8, fontSize: 13 }}>
            Try lowering the minimum similarity, or simplify the phrasing.
          </div>
        </div>
      )}

      {result && result.results.length > 0 && (
        <>
          <p role="status" style={{ color: '#8b949e', fontSize: 13, marginBottom: 12 }}>
            {matchCount(result.results.length, result.total, result.mode === 'clips' ? 'clip' : 'frame')} for “{searchFromUrl(params).query}”
          </p>
          <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fill, minmax(240px, 1fr))', gap: 12, marginBottom: 24 }}>
            {result.mode === 'frames'
              ? result.results.map((r, i) => <FrameCard key={i} hit={r} />)
              : result.results.map((r, i) => <ClipCard key={i} hit={r} />)}
          </div>
        </>
      )}

      {status?.vision_available && !noIndexedBags && status.unindexed_bags.length > 0 && (
        <details style={{ color: '#8b949e', fontSize: 13 }}>
          <summary style={{ cursor: 'pointer' }}>
            {status.unindexed_bags.length} bag{status.unindexed_bags.length === 1 ? ' has' : 's have'} cameras
            this search can't see yet. Index {status.unindexed_bags.length === 1 ? 'it' : 'them'}
          </summary>
          <UnindexedList bags={status.unindexed_bags} />
        </details>
      )}
    </div>
  )
}

const numberStyle: React.CSSProperties = {
  width: 60, background: '#0d1117', border: '1px solid #30363d', color: '#e1e4e8', padding: 4, borderRadius: 4,
}

function FrameCard({ hit }: { hit: FrameHit }) {
  return (
    <ResultCard hit={hit} frame={hit.frame_index}>
      <div title={recordedText(hit.timestamp_sec)}>
        {secondsText(hit.offset_sec)} · similarity {hit.similarity.toFixed(3)}
      </div>
    </ResultCard>
  )
}

function ClipCard({ hit }: { hit: ClipHit }) {
  return (
    <ResultCard hit={hit} frame={hit.peak_frame_index}>
      <div title={recordedText(hit.start_timestamp_sec)}>
        {secondsText(hit.start_offset_sec, 1)} to {secondsText(hit.end_offset_sec, 1)} ({secondsText(hit.duration_sec, 1)},{' '}
        {count(hit.frame_count, 'frame')})
      </div>
      <div>similarity {hit.avg_similarity.toFixed(3)}, best {hit.peak_similarity.toFixed(3)}</div>
    </ResultCard>
  )
}

// A thumbnail that opens its frame in the Explorer.
function ResultCard({ hit, frame, children }: { hit: FrameHit | ClipHit; frame: number; children: React.ReactNode }) {
  return (
    <Link
      to={frameLink(hit.bag_id, hit.topic, frame)}
      style={{
        textDecoration: 'none',
        color: 'inherit',
        background: '#161b22',
        border: '1px solid #30363d',
        borderRadius: 8,
        overflow: 'hidden',
      }}
    >
      {hit.missing ? (
        <div style={{ aspectRatio: '4/3', display: 'grid', placeItems: 'center', color: '#d29922', fontSize: 13 }}>
          File missing
        </div>
      ) : (
        <img
          src={api.frameUrl(hit.bag_id, hit.topic, frame, 240)}
          alt=""
          style={{
            width: '100%',
            aspectRatio: '4/3',
            objectFit: 'contain',
            display: 'block',
          }}
        />
      )}
      <div style={{ padding: 8, fontSize: 12, color: '#8b949e' }}>
        <div title={hit.bag_path} style={{ color: '#e1e4e8', fontWeight: 500, marginBottom: 2, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
          {hit.bag_name}
        </div>
        {(hit.missing || hit.changed) && (
          <div style={{ color: '#d29922', marginBottom: 2 }}>
            {hit.missing ? `It isn't at ${hit.bag_path} any more` : 'Changed since its frames were indexed'}
          </div>
        )}
        <div title={hit.topic} style={{ color: '#58a6ff', marginBottom: 2, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
          {hit.topic}
        </div>
        {children}
      </div>
    </Link>
  )
}

function bannerStyle(background: string, color: string): React.CSSProperties {
  return {
    background,
    border: `1px solid ${color}`,
    borderRadius: 8,
    padding: 24,
    color,
    fontSize: 14,
    marginBottom: 16,
  }
}

function EmptyIndexBanner({ unindexed }: { unindexed: SearchIndexBagEntry[] }) {
  if (unindexed.length === 0) {
    return (
      <div style={bannerStyle('#161b22', '#8b949e')}>
        <strong>No bags with image topics yet.</strong>
        <div style={{ marginTop: 8, fontSize: 13 }}>
          Scan a folder containing bag files with <code>sensor_msgs/Image</code> or
          <code> CompressedImage</code> topics from the Library page, then come back
          here to index them.
        </div>
      </div>
    )
  }

  return (
    <div style={bannerStyle('#0e1c1c', '#39d0a4')}>
      <strong>Pick a bag to index.</strong>
      <div style={{ marginTop: 8, fontSize: 13, color: '#e1e4e8' }}>
        {count(unindexed.length, 'bag')} with image topics {unindexed.length === 1 ? "isn't" : "aren't"} indexed
        yet. Copy a bag's command and run it in a terminal (or pass it the
        whole folder). The first run downloads the CLIP model (~600 MB).
      </div>
      <UnindexedList bags={unindexed} />
    </div>
  )
}

// Each bag with the cameras index-frames hasn't covered and the command that does.
function UnindexedList({ bags }: { bags: SearchIndexBagEntry[] }) {
  const cli = useCliCommand()
  return (
    <div style={{
      marginTop: 12,
      maxHeight: 280,
      overflowY: 'auto',
      background: '#0d1117',
      border: '1px solid #30363d',
      borderRadius: 6,
    }}>
      {bags.map(b => (
        <div
          key={b.bag_id}
          style={{
            padding: '8px 12px',
            borderBottom: '1px solid #21262d',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-between',
            gap: 12,
          }}
        >
          <div style={{ minWidth: 0, flex: 1 }}>
            <div style={{ color: '#58a6ff', fontSize: 13, fontWeight: 500, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
              {b.name}
            </div>
            <div style={{ color: '#8b949e', fontSize: 11, fontFamily: 'monospace', overflowWrap: 'anywhere' }}>
              {b.missing_topics.join(', ')}
            </div>
          </div>
          <CopyButton text={cli('index-frames', b.path)} />
        </div>
      ))}
    </div>
  )
}

function CopyButton({ text }: { text: string }) {
  const [state, setState] = useState<'idle' | 'copied' | 'refused'>('idle')
  // Over plain http from another machine the browser may refuse: then the
  // command is there, selected, to copy by hand.
  if (state === 'refused') {
    return (
      <input
        readOnly
        autoFocus
        value={text}
        aria-label={`Press ${isMac() ? '⌘C' : 'Ctrl+C'} to copy this command`}
        title={`Press ${isMac() ? '⌘C' : 'Ctrl+C'} to copy this command`}
        onFocus={e => e.target.select()}
        style={{
          width: '55%', background: '#0d1117', color: '#e1e4e8', border: '1px solid #30363d',
          borderRadius: 4, padding: '4px 8px', fontSize: 11, fontFamily: 'monospace',
        }}
      />
    )
  }
  return (
    <button
      type="button"
      title={text}
      onClick={async () => {
        if (!await copyText(text)) { setState('refused'); return }
        setState('copied')
        setTimeout(() => setState('idle'), 1500)
      }}
      style={{
        background: '#21262d', color: '#e1e4e8', border: '1px solid #30363d',
        borderRadius: 4, padding: '4px 10px', fontSize: 11, cursor: 'pointer',
        fontFamily: 'monospace', whiteSpace: 'nowrap',
      }}
    >
      {state === 'copied' ? 'Copied' : 'Copy'}
    </button>
  )
}

