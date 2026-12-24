import React from 'react'
import BagPicker from '../../components/BagPicker'
import { installFollowUp } from '../../components/InstallBanner'
import { playbackText } from '../../components/useBridgePlayback'
import { useBridge } from '../../lib/useBridge'
import NotebookPageShell from '../NotebookPageShell'

// Warm-themed port of the classic Bridge control page. Same workflow
// (status + playback/live start + controls), notebook paper palette.

export default function BridgePage() {
  const bridge = useBridge()
  const { status, playback, mode, topics, speed, port, bagPath, starting, startBlocked, liveBlocked, liveCap } = bridge

  return (
    <NotebookPageShell
      title="Bridge control"
      subtitle="PlotJuggler-compatible WebSocket bridge. The address to connect to shows here once it runs."
    >
      <div className={`nb-panel nb-bridge-status${status.running ? ' running' : ''}`}>
        <div className="nb-bridge-status-row">
          <div style={{ minWidth: 0, overflowWrap: 'anywhere' }}>
            <strong className={status.running ? 'nb-run-on' : 'nb-run-off'}>
              {status.running ? 'Running' : 'Not running'}
            </strong>
            {status.running && (
              <span className="nb-panel-sub" style={{ marginLeft: 12 }}>
                {bridge.playing && <strong title={status.bag ?? undefined}>{bridge.playing}</strong>}
                {bridge.playing && ' · '}{status.mode} mode · port {status.port} · pid {status.pid}
              </span>
            )}
          </div>
          {status.running && <button className="nb-btn nb-btn-danger" onClick={bridge.stop}>Stop</button>}
        </div>
      </div>

      {!status.running ? (
        <div className="nb-panel">
          <h3 className="nb-panel-h3">Start bridge</h3>
          <div className="nb-bridge-modes">
            {(['playback', 'live'] as const).map(m => (
              <button
                key={m}
                className={`nb-tf-tab${mode === m ? ' active' : ''}`}
                onClick={() => bridge.setMode(m)}
                aria-pressed={mode === m}
                title={m === 'live' && liveBlocked ? 'Live mode needs rclpy (ROS 2)' : undefined}
              >{m}</button>
            ))}
          </div>

          {mode === 'live' && liveBlocked && liveCap && (
            <div className="nb-bridge-banner">
              <div className="nb-bridge-banner-title">Bridge live mode needs rclpy (ROS 2).</div>
              <div className="nb-bridge-banner-body">
                Install ROS 2 to subscribe to running topics. Playback mode works without it — just
                hand it an existing recording.
              </div>
              <code>{liveCap.install_command}</code>
              {installFollowUp(liveCap).map(line => <div key={line} className="nb-bridge-banner-note">{line}</div>)}
            </div>
          )}

          {mode === 'playback' ? (
            <>
              {bridge.bags.length > 0 && (
                <BagPicker label="Bags in the library" bags={bridge.bags} chosen={bridge.chosen} onToggle={bridge.toggleBag} />
              )}
              <label className="nb-modal-field">
                <span>Bag path</span>
                <input value={bagPath} placeholder="/path/to/recording.mcap" onChange={e => bridge.setBagPath(e.target.value)} />
              </label>
              <label className="nb-tf-field nb-tf-param" style={{ marginRight: 16 }}>
                <span>Speed</span>
                <input type="number" value={speed} min={0.1} max={20} step={0.1} onChange={e => bridge.setSpeed(e.target.value)} />
              </label>
            </>
          ) : (
            <label className="nb-modal-field">
              <span>Topics (comma-separated)</span>
              <input value={topics} placeholder="/imu/data, /joint_states, /camera/rgb" onChange={e => bridge.setTopics(e.target.value)} />
            </label>
          )}

          <label className="nb-tf-field nb-tf-param">
            <span>Port</span>
            <input type="number" value={port} min={1024} max={65535} onChange={e => bridge.setPort(e.target.value)} />
          </label>

          <div style={{ marginTop: 14 }}>
            <button
              className="nb-btn nb-btn-accent"
              onClick={bridge.start}
              disabled={starting || startBlocked}
              title={startBlocked ? 'Install ROS 2 (rclpy) to use live mode' : undefined}
            >{starting ? 'Starting…' : 'Start bridge'}</button>
          </div>
        </div>
      ) : (
        <div className="nb-panel">
          <h3 className="nb-panel-h3">{status.mode === 'live' ? 'Live topics' : 'Playback control'}</h3>
          <p role="status" style={{ fontSize: 13, marginBottom: 12 }}>
            {playback ? playbackText(playback) : 'Asking the bridge…'}
          </p>
          <div className="nb-bridge-modes">
            {status.mode !== 'live' && (['play', 'pause'] as const).map(cmd => (
              <button key={cmd} className="nb-btn nb-btn-accent" onClick={() => bridge.control(cmd)}>{cmd}</button>
            ))}
          </div>
          <p className="nb-panel-sub" style={{ marginTop: 14 }}>
            For plots, seek and speed, open the bridge's viewer at{' '}
            <a className="nb-doc-link" href={`http://127.0.0.1:${status.port}/`} target="_blank" rel="noreferrer">
              http://127.0.0.1:{status.port}/
            </a>. In PlotJuggler 3.16 or newer: Streaming, PlotJuggler Bridge, Start, URL{' '}
            <code>ws://127.0.0.1:{status.port}</code>. Only this computer can connect.
          </p>
        </div>
      )}
    </NotebookPageShell>
  )
}
