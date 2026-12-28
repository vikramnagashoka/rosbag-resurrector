import React, { useEffect, useRef, useState } from 'react'
import { api, Capability, CapabilityName, CapabilityMap } from '../api'
import { copyText } from '../lib/copyText'

interface InstallBannerProps {
  capability: Capability
  title?: string
  helperText?: React.ReactNode
  // False when running capability.install_command can't fix the gap on this
  // interpreter: the banner then explains without offering the command.
  installable?: boolean
}

// Some capabilities have no command to run, only a place to go ("Install
// ROS 2 ... See https://..."). Pasting that into a shell helps nobody.
export function isRunnable(installCommand: string): boolean {
  return !/^[A-Z][a-z]+ .*https?:\/\//s.test(installCommand)
}

// Reusable warning banner for optional capabilities. Each surface that
// gates on `vision`, `bridge_live`, `ros1_convert`, `all_exports`, or `lerobot`
// renders this when the capability is missing — uniform copy, single
// place to maintain the look.
export function InstallBanner({ capability, title, helperText, installable = true }: InstallBannerProps) {
  return (
    <div style={{
      background: '#1c1c0e',
      border: '1px solid #d29922',
      borderRadius: 8,
      padding: 20,
      marginBottom: 16,
      color: '#d29922',
    }}>
      <strong style={{ fontSize: 14 }}>
        {title ?? `${capability.description} isn't available yet.`}
      </strong>
      {helperText && (
        <div style={{ marginTop: 8, color: '#e1e4e8', fontSize: 13 }}>
          {helperText}
        </div>
      )}
      {installable && (
        <>
          <div style={{ marginTop: 12 }}>
            {isRunnable(capability.install_command)
              ? <CopyBlock text={capability.install_command} />
              : <Prose text={capability.install_command} />}
          </div>
          {installFollowUp(capability).map(line => (
            <div key={line} style={{ marginTop: 8, fontSize: 12, color: '#8b949e' }}>
              {line}
            </div>
          ))}
        </>
      )}
    </div>
  )
}

export const RESTART_LINE = 'Restart the dashboard after installing.'

// The lines under a capability's install command: its note, then the
// restart line. No restart line where restarting this dashboard won't load
// the install (the desktop app, uvx): the note says what will, and a
// restart line under it would contradict it.
export function installFollowUp(
  capability: Partial<Pick<Capability, 'install_note' | 'restart_applies'>>,
): string[] {
  const lines = capability.install_note ? [capability.install_note] : []
  if (capability.restart_applies !== false) lines.push(RESTART_LINE)
  return lines
}

// The full capability map, and why there is none yet if asking failed. Asks
// again when the window gets the focus: an extra was perhaps installed in the
// terminal, and the dashboard restarted.
export function useCapabilityCheck(): { caps: CapabilityMap | null; problem: string | null } {
  const [caps, setCaps] = useState<CapabilityMap | null>(null)
  const [problem, setProblem] = useState<string | null>(null)
  useEffect(() => {
    let cancelled = false
    const ask = () => {
      api.getCapabilities()
        .then(c => { if (!cancelled) { setCaps(c); setProblem(null) } })
        .catch(e => { if (!cancelled) setProblem(String(e?.message ?? e)) })   // what was known stays
    }
    ask()
    window.addEventListener('focus', ask)
    return () => { cancelled = true; window.removeEventListener('focus', ask) }
  }, [])
  return { caps, problem }
}

export const useCapabilities = () => useCapabilityCheck().caps

// Single-capability variant — convenient when a page only gates on one.
export function useCapability(name: CapabilityName): Capability | null {
  const caps = useCapabilities()
  return caps ? caps[name] : null
}

// Directions, with the address in them as a link.
function Prose({ text }: { text: string }) {
  return (
    <div style={{ fontSize: 13, color: '#e1e4e8' }}>
      {text.split(/(https?:\/\/\S+)/).map((part, i) => (i % 2
        ? <a key={i} href={part} target="_blank" rel="noreferrer" style={{ color: '#58a6ff' }}>{part}</a>
        : part))}
    </div>
  )
}

function CopyBlock({ text }: { text: string }) {
  const isMultiline = text.includes('\n')
  const textRef = useRef<HTMLPreElement>(null)
  return (
    <div style={{ display: 'flex', gap: 8, alignItems: 'flex-start' }}>
      <pre ref={textRef} style={{
        flex: 1, minWidth: 0, background: '#0d1117', border: '1px solid #30363d',
        borderRadius: 4, padding: '8px 10px', fontSize: 12, color: '#e1e4e8',
        fontFamily: 'monospace', margin: 0, whiteSpace: 'pre-wrap',
        wordBreak: 'break-word',
      }}>{text}</pre>
      <CopyButton text={text} multiline={isMultiline} shownIn={textRef} />
    </div>
  )
}

function CopyButton({ text, multiline, shownIn }: {
  text: string; multiline?: boolean; shownIn: React.RefObject<HTMLElement>
}) {
  const [label, setLabel] = useState('Copy')
  async function copy() {
    const copied = await copyText(text)
    // Couldn't: select the command where it stands, and say how to take it.
    if (!copied && shownIn.current) window.getSelection()?.selectAllChildren(shownIn.current)
    setLabel(copied ? 'Copied' : `Press ${/mac|iphone|ipad/i.test(navigator.platform) ? '⌘C' : 'Ctrl+C'}`)
    setTimeout(() => setLabel('Copy'), copied ? 1500 : 4000)
  }
  return (
    <button
      type="button"
      onClick={copy}
      style={{
        background: '#21262d', color: '#e1e4e8', border: '1px solid #30363d',
        borderRadius: 4, padding: '6px 10px', fontSize: 11, cursor: 'pointer',
        fontFamily: 'monospace', whiteSpace: 'nowrap',
        alignSelf: multiline ? 'flex-start' : 'center',
      }}
    >
      {label}
    </button>
  )
}
