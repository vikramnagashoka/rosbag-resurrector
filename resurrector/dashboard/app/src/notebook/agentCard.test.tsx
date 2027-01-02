// The Help page's agent card, its copy button and the shared tab strip.
// fetch (GET /api/system/paths) and the clipboard are stubbed; the rest is
// the real components.

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { resetCliPrefixForTests } from '../lib/cliCommand'
import CopyCommand, { MANUAL_MS } from './CopyCommand'
import { memoryStorage } from '../test-setup'
import AgentCard, { AGENT_HOST_KEY, FETCH_FAILED_LINE, PLUGIN_DOWNLOAD } from './pages/AgentCard'

const APP_BIN = "'/Applications/RosBag Resurrector.app/Contents/MacOS/resurrector'"

function servePaths(body: unknown, ok = true) {
  vi.stubGlobal('fetch', vi.fn(() => Promise.resolve(
    new Response(JSON.stringify(body), { status: ok ? 200 : 500 }))))
}

function stubClipboard(value: unknown) {
  Object.defineProperty(navigator, 'clipboard', { configurable: true, value })
}

beforeEach(() => {
  resetCliPrefixForTests()
  vi.stubGlobal('localStorage', memoryStorage())
})

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
  vi.useRealTimers()
  stubClipboard(undefined)
})

describe('CopyCommand', () => {
  it('copies the command and says so', async () => {
    const writeText = vi.fn(() => Promise.resolve())
    stubClipboard({ writeText })
    render(<CopyCommand cmd="resurrector agent status" />)
    fireEvent.click(screen.getByRole('button', { name: 'Copy: resurrector agent status' }))
    expect(writeText).toHaveBeenCalledWith('resurrector agent status')
    await screen.findByText('copied ✓')
    expect(screen.getByText('Copied')).toHaveAttribute('aria-live', 'polite')
  })

  // Would catch: a copy button that does nothing on plain http from a LAN
  // address, where navigator.clipboard is undefined.
  it('without a clipboard API, selects the command and names the keys', () => {
    stubClipboard(undefined)
    vi.useFakeTimers()
    render(<CopyCommand cmd="resurrector agent install --for codex" />)
    fireEvent.click(screen.getByRole('button'))
    expect(window.getSelection()?.toString()).toBe('resurrector agent install --for codex')
    const keys = /mac/i.test(navigator.platform || navigator.userAgent) ? '⌘C' : 'Ctrl+C'
    expect(screen.getByRole('button')).toHaveTextContent(`press ${keys}`)
    expect(screen.getByText(`Press ${keys} to copy`)).toHaveAttribute('aria-live', 'polite')
    act(() => { vi.advanceTimersByTime(MANUAL_MS) })
    expect(screen.getByRole('button')).toHaveTextContent('copy')
  })

  it('when writeText rejects, falls back the same way', async () => {
    stubClipboard({ writeText: () => Promise.reject(new DOMException('denied', 'NotAllowedError')) })
    render(<CopyCommand cmd="npx skills add vikramnagashoka/rosbag-resurrector" />)
    fireEvent.click(screen.getByRole('button'))
    await waitFor(() => expect(screen.getByRole('button')).toHaveTextContent(/^press /))
    expect(window.getSelection()?.toString()).toBe('npx skills add vikramnagashoka/rosbag-resurrector')
  })
})

describe('AgentCard', () => {
  it('opens on Claude Code with the short command while the paths load', () => {
    vi.stubGlobal('fetch', vi.fn(() => new Promise<Response>(() => {})))
    render(<AgentCard />)
    expect(screen.getByRole('tab', { name: 'Claude Code' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByText('resurrector agent install --for claude')).toBeInTheDocument()
    expect(screen.queryByText(FETCH_FAILED_LINE)).toBeNull()
  })

  // Would catch: the card telling desktop-app users to run a bare
  // `resurrector` that isn't on their PATH.
  it('builds every command from cli_command', async () => {
    servePaths({ cli_command: APP_BIN, cli_shell: 'posix' })
    render(<AgentCard />)
    await screen.findByText(`${APP_BIN} agent install --for claude`)
    expect(screen.getByText(`${APP_BIN} agent status`)).toBeInTheDocument()
    expect(screen.queryByText(FETCH_FAILED_LINE)).toBeNull()
  })

  it('keeps the short form and says what to do when the paths request fails', async () => {
    servePaths({ detail: 'boom' }, false)
    render(<AgentCard />)
    await screen.findByText(FETCH_FAILED_LINE)
    expect(screen.getByText('resurrector agent install --for claude')).toBeInTheDocument()
  })

  it('remembers the picked host', () => {
    vi.stubGlobal('fetch', vi.fn(() => new Promise<Response>(() => {})))
    render(<AgentCard />)
    fireEvent.click(screen.getByRole('tab', { name: 'Codex' }))
    expect(localStorage.getItem(AGENT_HOST_KEY)).toBe('codex')
    expect(screen.getByText('resurrector agent install --for codex')).toBeInTheDocument()
    cleanup()
    render(<AgentCard />)
    expect(screen.getByRole('tab', { name: 'Codex' })).toHaveAttribute('aria-selected', 'true')
  })

  it('ignores a saved value that is not a host', () => {
    vi.stubGlobal('fetch', vi.fn(() => new Promise<Response>(() => {})))
    localStorage.setItem(AGENT_HOST_KEY, 'emacs')
    render(<AgentCard />)
    expect(screen.getByRole('tab', { name: 'Claude Code' })).toHaveAttribute('aria-selected', 'true')
  })

  // Would catch: a blocked localStorage (private window, policy) throwing
  // and taking the Help page down with it.
  it('falls back to Claude Code when storage throws', () => {
    vi.stubGlobal('fetch', vi.fn(() => new Promise<Response>(() => {})))
    const blocked = () => { throw new DOMException('blocked', 'SecurityError') }
    vi.stubGlobal('localStorage', { ...memoryStorage(), getItem: blocked, setItem: blocked })
    render(<AgentCard />)
    expect(screen.getByRole('tab', { name: 'Claude Code' })).toHaveAttribute('aria-selected', 'true')
    fireEvent.click(screen.getByRole('tab', { name: 'Cursor' }))
    expect(screen.getByRole('tab', { name: 'Cursor' })).toHaveAttribute('aria-selected', 'true')
  })

  // Would catch: the plugin commands without the download, which fails the
  // plugin's first start when it takes longer than Claude Code's 30 seconds.
  it('the plugin commands come after the download, and say what to do when the server failed', () => {
    vi.stubGlobal('fetch', vi.fn(() => new Promise<Response>(() => {})))
    const { container } = render(<AgentCard />)
    const cmds = [...container.querySelectorAll('.nb-cmd-row code')].map(c => c.textContent)
    const at = cmds.indexOf(PLUGIN_DOWNLOAD)
    expect(cmds.slice(at, at + 3)).toEqual([
      'uvx --from rosbag-resurrector@latest resurrector --version',
      '/plugin marketplace add vikramnagashoka/rosbag-resurrector',
      '/plugin install resurrector@rosbag-resurrector',
    ])
    expect(container.textContent).toContain('pick the server in /mcp and choose Reconnect')
  })

  it('each host tab has its reload step and the plugin only on Claude Code', () => {
    vi.stubGlobal('fetch', vi.fn(() => new Promise<Response>(() => {})))
    render(<AgentCard />)
    expect(screen.getByText('/plugin install resurrector@rosbag-resurrector')).toBeInTheDocument()
    // Claude Code holds a project .mcp.json server as "Pending approval" until someone approves it.
    expect(screen.getByText('Restart your Claude Code session and approve the resurrector server when it asks.')).toBeInTheDocument()
    for (const [tab, reload] of [
      ['Codex', 'Trust the project in Codex, then restart Codex.'],
      ['Cursor', 'Reload the Cursor window.'],
      ['VS Code Copilot', 'Reload the VS Code window (Developer: Reload Window).'],
    ]) {
      fireEvent.click(screen.getByRole('tab', { name: tab }))
      expect(screen.getByText(reload)).toBeInTheDocument()
      expect(screen.queryByText('/plugin install resurrector@rosbag-resurrector')).toBeNull()
      expect(screen.queryByText(PLUGIN_DOWNLOAD)).toBeNull()
      expect(screen.getByText('npx skills add vikramnagashoka/rosbag-resurrector')).toBeInTheDocument()
    }
  })
})

describe('Tabs keyboard', () => {
  // Would catch: arrow keys that move focus but leave the old panel showing,
  // or a tab strip where every tab is a Tab stop.
  it('arrows wrap, Home and End jump, and only the selected tab is a Tab stop', () => {
    vi.stubGlobal('fetch', vi.fn(() => new Promise<Response>(() => {})))
    render(<AgentCard />)
    const tab = (name: string) => screen.getByRole('tab', { name })
    tab('Claude Code').focus()
    fireEvent.keyDown(tab('Claude Code'), { key: 'ArrowLeft' })
    expect(tab('VS Code Copilot')).toHaveAttribute('aria-selected', 'true')
    expect(document.activeElement).toBe(tab('VS Code Copilot'))
    fireEvent.keyDown(document.activeElement!, { key: 'ArrowRight' })
    expect(tab('Claude Code')).toHaveAttribute('aria-selected', 'true')
    fireEvent.keyDown(document.activeElement!, { key: 'End' })
    expect(tab('VS Code Copilot')).toHaveAttribute('aria-selected', 'true')
    fireEvent.keyDown(document.activeElement!, { key: 'Home' })
    expect(tab('Claude Code')).toHaveAttribute('aria-selected', 'true')
    expect(screen.getAllByRole('tab').map(t => t.tabIndex)).toEqual([0, -1, -1, -1])
    const panel = screen.getByRole('tabpanel')
    expect(panel).toHaveAttribute('aria-labelledby', tab('Claude Code').id)
    expect(tab('Claude Code')).toHaveAttribute('aria-controls', panel.id)
  })
})
