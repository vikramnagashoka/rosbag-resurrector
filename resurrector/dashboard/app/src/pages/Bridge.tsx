import React from 'react'
import BagPicker from '../components/BagPicker'
import { InstallBanner } from '../components/InstallBanner'
import { playbackText } from '../components/useBridgePlayback'
import { useBridge } from '../lib/useBridge'
import { useTitle } from '../lib/useTitle'

export default function Bridge() {
  useTitle('Bridge')
  const bridge = useBridge()
  const { status, playback, mode, topics, speed, port, bagPath, starting, startBlocked, liveBlocked, liveCap } = bridge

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
        or relay live ROS 2 topics. The address to connect to shows here once it runs.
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
          <div style={{ minWidth: 0, overflowWrap: 'anywhere' }}>
            <strong style={{ color: status.running ? '#3fb950' : '#8b949e' }}>
              {status.running ? 'Running' : 'Not running'}
            </strong>
            {status.running && (
              <span style={{ color: '#8b949e', fontSize: 13, marginLeft: 12 }}>
                {bridge.playing && <strong title={status.bag ?? undefined} style={{ color: '#e1e4e8' }}>{bridge.playing}</strong>}
                {bridge.playing && ' · '}{status.mode} mode · port {status.port} · pid {status.pid}
              </span>
            )}
          </div>
          {status.running && (
            <button
              onClick={bridge.stop}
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
              const blocked = m === 'live' && liveBlocked
              return (
                <button
                  key={m}
                  onClick={() => bridge.setMode(m)}
                  aria-pressed={mode === m}
                  title={blocked ? 'Live mode needs rclpy (ROS 2)' : undefined}
                  style={{
                    background: mode === m ? '#1f6feb22' : '#21262d',
                    border: mode === m ? '1px solid #1f6feb' : '1px solid #30363d',
                    borderRadius: 6,
                    padding: '6px 14px',
                    color: blocked ? '#8b949e' : '#e1e4e8',
                    cursor: 'pointer',
                    fontSize: 13,
                  }}
                >
                  {m}
                </button>
              )
            })}
          </div>

          {mode === 'live' && liveBlocked && liveCap && (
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
              {bridge.bags.length > 0 && (
                <div style={{ marginBottom: 12 }}>
                  <BagPicker classic label="Bags in the library" bags={bridge.bags} chosen={bridge.chosen} onToggle={bridge.toggleBag} />
                </div>
              )}
              <label style={{ display: 'block', marginBottom: 12 }}>
                <span style={{ fontSize: 13, color: '#8b949e' }}>Bag path</span>
                <input
                  value={bagPath}
                  onChange={e => bridge.setBagPath(e.target.value)}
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
                  onChange={e => bridge.setSpeed(e.target.value)}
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
                onChange={e => bridge.setTopics(e.target.value)}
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
              onChange={e => bridge.setPort(e.target.value)}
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
            <button
              onClick={bridge.start}
              disabled={starting || startBlocked}
              title={startBlocked ? 'Install ROS 2 (rclpy) to use live mode' : undefined}
              style={{
                background: starting || startBlocked ? '#21262d' : '#238636',
                color: '#fff',
                border: 'none',
                borderRadius: 6,
                padding: '8px 20px',
                cursor: starting || startBlocked ? 'not-allowed' : 'pointer',
                fontWeight: 600,
              }}
            >
              {starting ? 'Starting…' : 'Start bridge'}
            </button>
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
            {status.mode !== 'live' && (['play', 'pause'] as const).map(cmd => (
              <button
                key={cmd}
                onClick={() => bridge.control(cmd)}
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
