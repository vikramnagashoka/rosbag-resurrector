import React, { useEffect, useRef, useState } from 'react'
import { api, BridgeStatus } from '../api'
import { runWithToast, useErrorToast } from '../ErrorToast'
import { InstallBanner, useCapability } from '../components/InstallBanner'
import { playbackText, useBridgePlayback } from '../components/useBridgePlayback'

// Polled every 3s when we have a bridge running so the UI notices
// unexpected subprocess death (E2 in the plan review).
const STATUS_POLL_MS = 3000

export default function Bridge() {
  const [status, setStatus] = useState<BridgeStatus>({ running: false })
  const [mode, setMode] = useState<'playback' | 'live'>('playback')
  const [bagPath, setBagPath] = useState('')
  const [topics, setTopics] = useState('')
  // As typed, so an emptied field stays empty; the server checks both.
  const [speed, setSpeed] = useState('1')
  const [port, setPort] = useState('9090')
  const [starting, setStarting] = useState(false)
  const liveCap = useCapability('bridge_live')
  const toast = useErrorToast()
  const prevRunning = useRef(false)
  const [playback, refreshPlayback] = useBridgePlayback(status.running)

  async function refreshStatus(showToast = false) {
    const s = await runWithToast(toast, () => api.bridgeStatus())
    if (s) {
      // E2: notice when bridge dies between polls
      if (prevRunning.current && !s.running) {
        const reason = s.exited
          ? `Bridge exited with code ${s.return_code ?? '?'}`
          : 'Bridge stopped unexpectedly'
        toast.push('warn', reason)
      }
      prevRunning.current = s.running
      setStatus(s)
    }
  }

  useEffect(() => {
    refreshStatus()
    const timer = setInterval(() => {
      refreshStatus()
    }, STATUS_POLL_MS)
    return () => clearInterval(timer)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  async function startBridge() {
    setStarting(true)
    const body: Parameters<typeof api.startBridge>[0] = { mode, port: Number(port) }
    if (mode === 'playback') {
      if (!bagPath.trim()) {
        toast.push('error', 'Bag path is required for playback')
        setStarting(false)
        return
      }
      body.bag_path = bagPath.trim()
      body.speed = Number(speed)
    } else {
      const topicList = topics.split(',').map(t => t.trim()).filter(Boolean)
      if (!topicList.length) {
        toast.push('error', 'At least one topic is required for live mode')
        setStarting(false)
        return
      }
      body.topics = topicList
    }
    const r = await runWithToast(toast, () => api.startBridge(body), {
      errorPrefix: 'Start bridge',
    })
    if (r) toast.push('info', `Bridge started on port ${r.port}`)
    await refreshStatus()
    setStarting(false)
  }

  async function stopBridge() {
    const r = await runWithToast(toast, () => api.stopBridge())
    if (r?.stopped) toast.push('info', 'Bridge stopped')
    await refreshStatus()
  }

  async function sendControl(cmd: string) {
    const r = await runWithToast(
      toast,
      () => api.bridgeProxy('POST', `api/playback/${cmd}`),
      { errorPrefix: cmd },
    )
    if (r) await refreshPlayback()
  }

  const panelStyle: React.CSSProperties = {
    background: '#161b22',
    border: '1px solid #30363d',
    borderRadius: 8,
    padding: 16,
  }

  return (
    <div>
      <h1 style={{ fontSize: 24, fontWeight: 600, marginBottom: 4 }}>Bridge control</h1>
      <p style={{ color: '#8b949e', fontSize: 14, marginBottom: 20 }}>
        Start a PlotJuggler-compatible WebSocket bridge from any bag file,
        or relay live ROS 2 topics. Connect PlotJuggler to{' '}
        <code>ws://localhost:{status.port ?? port}/ws</code> after starting.
      </p>

      <div
        style={{
          ...panelStyle,
          marginBottom: 24,
          borderLeft:
            status.running ? '3px solid #3fb950' : '3px solid #8b949e',
        }}
      >
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
          <div>
            <strong style={{ color: status.running ? '#3fb950' : '#8b949e' }}>
              {status.running ? 'Running' : 'Not running'}
            </strong>
            {status.running && (
              <span style={{ color: '#8b949e', fontSize: 13, marginLeft: 12 }}>
                {status.mode} mode · port {status.port} · pid {status.pid}
              </span>
            )}
          </div>
          {status.running && (
            <button
              onClick={stopBridge}
              style={{
                background: '#da3633',
                color: '#fff',
                border: 'none',
                borderRadius: 6,
                padding: '6px 14px',
                cursor: 'pointer',
              }}
            >
              Stop
            </button>
          )}
        </div>
      </div>

      {!status.running ? (
        <div style={panelStyle}>
          <h3 style={{ fontSize: 14, fontWeight: 600, marginBottom: 12 }}>Start bridge</h3>
          <div style={{ display: 'flex', gap: 8, marginBottom: 16 }}>
            {(['playback', 'live'] as const).map(m => {
              const liveBlocked = m === 'live' && liveCap !== null && !liveCap.available
              return (
                <button
                  key={m}
                  onClick={() => setMode(m)}
                  disabled={false}
                  title={liveBlocked ? 'Live mode needs rclpy (ROS 2)' : undefined}
                  style={{
                    background: mode === m ? '#1f6feb22' : '#21262d',
                    border: mode === m ? '1px solid #1f6feb' : '1px solid #30363d',
                    borderRadius: 6,
                    padding: '6px 14px',
                    color: liveBlocked ? '#6e7681' : '#e1e4e8',
                    cursor: 'pointer',
                    fontSize: 13,
                  }}
                >
                  {m}
                </button>
              )
            })}
          </div>

          {mode === 'live' && liveCap && !liveCap.available && (
            <InstallBanner
              capability={liveCap}
              title="Bridge live mode needs rclpy (ROS 2)."
              helperText={
                <>Install ROS 2 to subscribe to running topics. Playback mode works
                  without it — just hand it an existing recording.</>
              }
            />
          )}

          {mode === 'playback' ? (
            <>
              <label style={{ display: 'block', marginBottom: 12 }}>
                <span style={{ fontSize: 13, color: '#8b949e' }}>Bag path</span>
                <input
                  value={bagPath}
                  onChange={e => setBagPath(e.target.value)}
                  placeholder="/path/to/recording.mcap"
                  style={{
                    width: '100%',
                    background: '#0d1117',
                    border: '1px solid #30363d',
                    borderRadius: 6,
                    padding: '8px 12px',
                    color: '#e1e4e8',
                    marginTop: 4,
                  }}
                />
              </label>
              <label style={{ display: 'inline-block', marginBottom: 12, marginRight: 16 }}>
                <span style={{ fontSize: 13, color: '#8b949e' }}>Speed</span>
                <input
                  type="number"
                  value={speed}
                  onChange={e => setSpeed(e.target.value)}
                  min={0.1}
                  max={20}
                  step={0.1}
                  style={{
                    display: 'block',
                    background: '#0d1117',
                    border: '1px solid #30363d',
                    borderRadius: 6,
                    padding: '6px 10px',
                    color: '#e1e4e8',
                    marginTop: 4,
                    width: 100,
                  }}
                />
              </label>
            </>
          ) : (
            <label style={{ display: 'block', marginBottom: 12 }}>
              <span style={{ fontSize: 13, color: '#8b949e' }}>Topics (comma-separated)</span>
              <input
                value={topics}
                onChange={e => setTopics(e.target.value)}
                placeholder="/imu/data, /joint_states, /camera/rgb"
                style={{
                  width: '100%',
                  background: '#0d1117',
                  border: '1px solid #30363d',
                  borderRadius: 6,
                  padding: '8px 12px',
                  color: '#e1e4e8',
                  marginTop: 4,
                }}
              />
            </label>
          )}
          <label style={{ display: 'inline-block', marginBottom: 12, marginRight: 16 }}>
            <span style={{ fontSize: 13, color: '#8b949e' }}>Port</span>
            <input
              type="number"
              value={port}
              onChange={e => setPort(e.target.value)}
              min={1024}
              max={65535}
              style={{
                display: 'block',
                background: '#0d1117',
                border: '1px solid #30363d',
                borderRadius: 6,
                padding: '6px 10px',
                color: '#e1e4e8',
                marginTop: 4,
                width: 100,
              }}
            />
          </label>

          <div style={{ marginTop: 8 }}>
            {(() => {
              const startBlocked = mode === 'live' && liveCap !== null && !liveCap.available
              const disabled = starting || startBlocked
              return (
                <button
                  onClick={startBridge}
                  disabled={disabled}
                  title={startBlocked ? 'Install ROS 2 (rclpy) to use live mode' : undefined}
                  style={{
                    background: disabled ? '#21262d' : '#238636',
                    color: '#fff',
                    border: 'none',
                    borderRadius: 6,
                    padding: '8px 20px',
                    cursor: disabled ? 'not-allowed' : 'pointer',
                    fontWeight: 600,
                  }}
                >
                  {starting ? 'Starting…' : 'Start bridge'}
                </button>
              )
            })()}
          </div>
        </div>
      ) : (
        <div style={panelStyle}>
          <h3 style={{ fontSize: 14, fontWeight: 600, marginBottom: 12 }}>
            {status.mode === 'live' ? 'Live topics' : 'Playback control'}
          </h3>
          <p role="status" style={{ fontSize: 13, marginBottom: 12 }}>
            {playback ? playbackText(playback) : 'Asking the bridge…'}
          </p>
          <div style={{ display: 'flex', gap: 8 }}>
            {status.mode !== 'live' && ['play', 'pause'].map(cmd => (
              <button
                key={cmd}
                onClick={() => sendControl(cmd)}
                style={{
                  background: '#238636',
                  color: '#fff',
                  border: 'none',
                  borderRadius: 6,
                  padding: '8px 20px',
                  cursor: 'pointer',
                }}
              >
                {cmd}
              </button>
            ))}
          </div>
          <p style={{ color: '#8b949e', fontSize: 13, marginTop: 16 }}>
            For plots, seek and speed, open the bridge's viewer at{' '}
            <a href={`http://127.0.0.1:${status.port}/`} target="_blank" rel="noreferrer" style={{ color: '#58a6ff' }}>
              http://127.0.0.1:{status.port}/
            </a>. In PlotJuggler 3.16 or newer: Streaming, PlotJuggler Bridge, Start, URL{' '}
            <code>ws://127.0.0.1:{status.port}</code>. Only this computer can connect.
          </p>
        </div>
      )}
    </div>
  )
}
