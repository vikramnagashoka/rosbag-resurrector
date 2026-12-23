// The classic install banner's lines under the command: the capability's
// install_note, then the restart line where restarting helps.

import { afterEach, describe, expect, it } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { Capability } from '../api'
import { DESKTOP_APP_NOTE, UV_TOOL_UPGRADE_NOTE } from '../exportPresetFixtures'
import { InstallBanner, RESTART_LINE } from './InstallBanner'

// What extra_install (resurrector/core/invocation.py) gives the desktop app
// with pipx on PATH, and a uv tool whose receipt it can't rebuild.
const DESKTOP_APP = {
  install_command: "pipx install 'rosbag-resurrector[vision]'",
  install_note: DESKTOP_APP_NOTE,
}
const UV_TOOL_FALLBACK = {
  install_command: "uv pip install --python /home/me/.local/share/uv/tools/rosbag-resurrector/bin/python 'rosbag-resurrector[vision]'",
  install_note: UV_TOOL_UPGRADE_NOTE,
}

function vision(fields: Partial<Capability>): Capability {
  return {
    name: 'vision', available: false, install_command: "pip install 'rosbag-resurrector[vision]'",
    description: 'Semantic frame search via CLIP embeddings', ...fields,
  }
}

// The banner's text lines after the command's copy block, in order.
function linesAfterCommand(command: string): string[] {
  const block = screen.getByText(command, { exact: true }).closest('div')!.parentElement!
  const lines: string[] = []
  for (let el = block.nextElementSibling; el; el = el.nextElementSibling) lines.push(el.textContent ?? '')
  return lines
}

describe('InstallBanner', () => {
  afterEach(cleanup)

  it('says to restart when the backend sends no restart_applies', () => {
    // Would catch: an older backend (no restart_applies) losing the
    // restart line every install still needs.
    render(<InstallBanner capability={vision({ install_note: '' })} />)
    expect(linesAfterCommand("pip install 'rosbag-resurrector[vision]'")).toEqual([RESTART_LINE])
  })

  it('drops the restart line where restarting this dashboard cannot load the extra', () => {
    // Would catch: "Restart the dashboard after installing." under the
    // desktop app's note, which says that copy can't load the extra at all.
    render(<InstallBanner capability={vision({ ...DESKTOP_APP, restart_applies: false })} />)
    expect(linesAfterCommand(DESKTOP_APP.install_command)).toEqual([DESKTOP_APP.install_note])
    expect(screen.queryByText(RESTART_LINE)).toBeNull()
  })

  it('keeps the restart line under a note that does not replace it', () => {
    // Would catch: hiding the restart line whenever there is a note; a uv
    // tool's uv pip install still needs one.
    render(<InstallBanner capability={vision({ ...UV_TOOL_FALLBACK, restart_applies: true })} />)
    expect(linesAfterCommand(UV_TOOL_FALLBACK.install_command)).toEqual([UV_TOOL_FALLBACK.install_note, RESTART_LINE])
  })

  it('selects the command and names the keys when nothing can be copied', async () => {
    // Would catch: the Copy button throwing over plain http from another
    // machine, where navigator.clipboard is undefined, and staying "Copy".
    render(<InstallBanner capability={vision({})} />)
    fireEvent.click(screen.getByRole('button', { name: 'Copy' }))
    expect(await screen.findByRole('button', { name: /^Press (⌘C|Ctrl\+C)$/ })).toBeTruthy()
    expect(window.getSelection()!.toString()).toContain('pip install')
  })

  it('shows directions as text with a link, without a Copy button', () => {
    // Would catch: "Install ROS 2 (which provides rclpy). See https://..."
    // offered as a command to paste into a shell.
    render(<InstallBanner capability={vision({
      install_command: 'Install ROS 2 (which provides rclpy). See https://docs.ros.org/en/jazzy/Installation.html',
    })} />)
    expect(screen.queryByRole('button', { name: 'Copy' })).toBeNull()
    expect(screen.getByRole('link').getAttribute('href')).toBe('https://docs.ros.org/en/jazzy/Installation.html')
  })
})
