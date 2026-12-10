import React, { useState } from 'react'
import { cliLine, useCliPrefixState } from '../../lib/cliCommand'
import CopyCommand from '../CopyCommand'
import { Tabs, type TabItem } from '../Tabs'

// Help page card: "Use with your coding agent". One tab per host with the
// `agent install` command, host notes, other ways to install, and what to do
// after. Commands start with this install's command (GET /api/system/paths
// cli_command), because the user pastes them into a terminal that may not
// have `resurrector` on PATH (the desktop app, an inactive venv).

export type AgentHost = 'claude' | 'codex' | 'cursor' | 'vscode'

// Same order and names as `resurrector agent install --for` (install.HOST_NAMES).
export const AGENT_HOSTS: TabItem<AgentHost>[] = [
  { id: 'claude', label: 'Claude Code' },
  { id: 'codex', label: 'Codex' },
  { id: 'cursor', label: 'Cursor' },
  { id: 'vscode', label: 'VS Code Copilot' },
]

// The last-picked tab. Storage can be blocked (private windows, policies),
// so every read and write is wrapped and Claude Code is the fallback.
export const AGENT_HOST_KEY = 'rr.help.agentHost'

export const REPO = 'vikramnagashoka/rosbag-resurrector'
export const README_AGENT_URL = `https://github.com/${REPO}#use-with-your-agent`
export const FETCH_FAILED_LINE = 'Installed the desktop app? Use the full path to its resurrector binary.'

const SKILLS_ONLY = `npx skills add ${REPO}`

function C({ children }: { children: React.ReactNode }) {
  return <code className="nb-doc-code">{children}</code>
}

interface HostText {
  note?: React.ReactNode
  alternatives: { label: React.ReactNode, cmds: string[] }[]
  reload: string
}

const SKILLS_ALTERNATIVE = {
  label: <>Or the skills only (they fall back to the <C>resurrector</C> command):</>,
  cmds: [SKILLS_ONLY],
}

const HOST_TEXT: Record<AgentHost, HostText> = {
  claude: {
    alternatives: [
      {
        label: <>Or the Claude Code plugin, typed into Claude Code (it starts the server with <C>uvx</C>, so it needs uv):</>,
        cmds: [`/plugin marketplace add ${REPO}`, '/plugin install resurrector@rosbag-resurrector'],
      },
      SKILLS_ALTERNATIVE,
    ],
    reload: 'Restart your Claude Code session and approve the resurrector server when it asks.',
  },
  codex: {
    note: <>Codex reads the project&rsquo;s <C>.codex/config.toml</C> only in projects you trust. In an untrusted folder, add <C>--user</C>.</>,
    alternatives: [SKILLS_ALTERNATIVE],
    reload: 'Trust the project in Codex, then restart Codex.',
  },
  cursor: {
    alternatives: [SKILLS_ALTERNATIVE],
    reload: 'Reload the Cursor window.',
  },
  vscode: {
    note: <>Copilot reads the server from <C>.mcp.json</C> at the workspace root (checked in VS Code 1.148). If it doesn&rsquo;t show up, update VS Code.</>,
    alternatives: [SKILLS_ALTERNATIVE],
    reload: 'Reload the VS Code window (Developer: Reload Window).',
  },
}

function readHost(): AgentHost {
  try {
    const saved = localStorage.getItem(AGENT_HOST_KEY)
    if (AGENT_HOSTS.some(h => h.id === saved)) return saved as AgentHost
  } catch {
    // storage blocked: first-visit default
  }
  return 'claude'
}

function saveHost(host: AgentHost) {
  try {
    localStorage.setItem(AGENT_HOST_KEY, host)
  } catch {
    // storage blocked: the pick lasts for this page only
  }
}

export default function AgentCard() {
  const [host, setHost] = useState<AgentHost>(readHost)
  const { prefix, status } = useCliPrefixState()
  const text = HOST_TEXT[host]

  function pick(next: AgentHost) {
    setHost(next)
    saveHost(next)
  }

  return (
    <section className="nb-panel nb-doc-card" id="agent" aria-labelledby="agent-h2">
      <h2 className="nb-doc-h2" id="agent-h2">Use with your coding agent</h2>
      <p>
        Gives your coding agent Resurrector&rsquo;s bag tools (an MCP server) and five skills.
        Run the command in your project folder.
      </p>
      <Tabs label="Agent host" tabs={AGENT_HOSTS} selected={host} onSelect={pick}>
        <CopyCommand cmd={cliLine(prefix, 'agent', 'install', '--for', host)} />
        {text.note && <p className="nb-doc-muted nb-agent-note">{text.note}</p>}
        {text.alternatives.map((alt, i) => (
          <div className="nb-agent-alt" key={i}>
            <div className="nb-agent-label">{alt.label}</div>
            {alt.cmds.map(cmd => <CopyCommand key={cmd} cmd={cmd} />)}
          </div>
        ))}
        <div className="nb-agent-then">
          <h3 className="nb-doc-h3">Then</h3>
          <ol>
            <li>{text.reload}</li>
            <li>Ask your agent: &ldquo;Check the health of &lt;a bag path&gt;&rdquo;. To see what&rsquo;s installed:</li>
          </ol>
          <CopyCommand cmd={cliLine(prefix, 'agent', 'status')} />
        </div>
      </Tabs>
      <p className="nb-doc-muted nb-agent-foot">
        Bags outside your home folder? Add <C>--allow /path/to/bags</C>.{' '}
        <a className="nb-doc-link" href={README_AGENT_URL} target="_blank" rel="noreferrer">What gets installed</a>
      </p>
      {status === 'failed' && <p className="nb-doc-muted">{FETCH_FAILED_LINE}</p>}
    </section>
  )
}
