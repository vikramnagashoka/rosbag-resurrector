import { spawnSync } from 'node:child_process'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, render, screen, waitFor } from '@testing-library/react'
import {
  addVersionHint, cliLine, FALLBACK_CLI, loadCliPrefix, quoteArg, resetCliPrefixForTests, useCliCommand,
} from './cliCommand'

// Would catch: a copied command that says bare `resurrector` (fails when it
// isn't on PATH: the macOS app before Install Command, an inactive venv), or
// a bag path the shell splits or expands (spaces, quotes, `$`, `~`).

const NASTY = [
  '/data/run 1.mcap',
  "/data/it's here.mcap",
  '/data/$HOME/`x`/*.mcap',
  '~/bag.mcap',
  '/data/naïve.mcap',
  '/data/a\\b"c',
  '=raw',
  '',
]

const HAS_ZSH = !spawnSync('zsh', ['-c', 'true']).error

describe('quoteArg (POSIX)', () => {
  it('leaves plain paths and flags bare', () => {
    expect(quoteArg('/var/folders/x/T/resurrector-e2e-Ab12/scene_demo.mcap', 'posix'))
      .toBe('/var/folders/x/T/resurrector-e2e-Ab12/scene_demo.mcap')
    expect(quoteArg('--decoders', 'posix')).toBe('--decoders')
  })

  it('quotes spaces and closes around embedded single quotes', () => {
    expect(quoteArg('/data/run 1.mcap', 'posix')).toBe("'/data/run 1.mcap'")
    expect(quoteArg("it's", 'posix')).toBe("'it'\\''s'")
    expect(quoteArg('', 'posix')).toBe("''")
  })

  it('quotes a leading = (zsh expands =name to that command\'s path)', () => {
    expect(quoteArg('=raw', 'posix')).toBe("'=raw'")
    expect(quoteArg('a=b', 'posix')).toBe('a=b')
  })

  it.skipIf(process.platform === 'win32')('sh reads every argument back unchanged', () => {
    const line = ['printf', '%s\\0', ...NASTY].map(a => quoteArg(a, 'posix')).join(' ')
    const r = spawnSync('sh', ['-c', line], { encoding: 'utf8' })
    expect(r.status).toBe(0)
    expect(r.stdout.split('\0').slice(0, -1)).toEqual(NASTY)
  })

  it.skipIf(!HAS_ZSH)('zsh reads every argument back unchanged', () => {
    const line = ['printf', '%s\\0', ...NASTY].map(a => quoteArg(a, 'posix')).join(' ')
    const r = spawnSync('zsh', ['-f', '-c', line], { encoding: 'utf8' })
    expect(r.stderr).toBe('')
    expect(r.stdout.split('\0').slice(0, -1)).toEqual(NASTY)
  })
})

describe('quoteArg (PowerShell)', () => {
  it('keeps plain Windows paths bare', () => {
    expect(quoteArg('C:\\bags\\run_1.mcap', 'powershell')).toBe('C:\\bags\\run_1.mcap')
  })

  it('single-quotes the rest, doubling every kind of single quote', () => {
    expect(quoteArg('C:\\my bags\\run.mcap', 'powershell')).toBe("'C:\\my bags\\run.mcap'")
    expect(quoteArg("it's", 'powershell')).toBe("'it''s'")
    expect(quoteArg('it\u2019s', 'powershell')).toBe("'it\u2019\u2019s'")
    expect(quoteArg('$env:x', 'powershell')).toBe("'$env:x'")
    expect(quoteArg('a,b', 'powershell')).toBe("'a,b'")
    expect(quoteArg('@args', 'powershell')).toBe("'@args'")
  })
})

describe('cliLine', () => {
  it('appends quoted arguments to the prefix as given', () => {
    const prefix = { command: "RESURRECTOR_DB_PATH=/x/index.db '/Applications/Ros Bag.app/Contents/MacOS/resurrector'", shell: 'posix' as const }
    expect(cliLine(prefix, 'index-frames', '/data/run 1.mcap')).toBe(
      "RESURRECTOR_DB_PATH=/x/index.db '/Applications/Ros Bag.app/Contents/MacOS/resurrector' index-frames '/data/run 1.mcap'",
    )
  })

  it('quotes for PowerShell when the server runs on Windows', () => {
    const prefix = { command: "& 'C:\\Py\\python.exe' -P -m resurrector", shell: 'powershell' as const }
    expect(cliLine(prefix, 'index-frames', 'C:\\my bags\\a.mcap')).toBe(
      "& 'C:\\Py\\python.exe' -P -m resurrector index-frames 'C:\\my bags\\a.mcap'",
    )
  })
})

describe('addVersionHint', () => {
  // Would catch: `dataset add-version -raw 1.0 ...`, which the CLI reads as
  // the option -r ("No such option '-r'") however the name is quoted.
  const posix = { command: '/v/bin/resurrector', shell: 'posix' as const }

  it('puts the name and version first for an ordinary name', () => {
    expect(addVersionHint(posix, 'pick place')).toBe(
      "/v/bin/resurrector dataset add-version 'pick place' 1.0 -b <bag> …",
    )
  })

  it('puts a dash-led name after --, with the options before it', () => {
    expect(addVersionHint(posix, '-raw')).toBe('/v/bin/resurrector dataset add-version -b <bag> … -- -raw 1.0')
    expect(addVersionHint({ command: "& 'C:\\r.exe'", shell: 'powershell' }, "-it's")).toBe(
      "& 'C:\\r.exe' dataset add-version -b <bag> … -- '-it''s' 1.0",
    )
  })
})

function Show() {
  const cli = useCliCommand()
  return <code>{cli('index-frames', '/data/run 1.mcap')}</code>
}

function pathsResponse(body: unknown, ok = true) {
  return Promise.resolve(new Response(JSON.stringify(body), { status: ok ? 200 : 500 }))
}

describe('useCliCommand', () => {
  beforeEach(() => resetCliPrefixForTests())
  afterEach(() => {
    cleanup()
    vi.unstubAllGlobals()
  })

  it('uses the command from /api/system/paths', async () => {
    const fetchMock = vi.fn(() => pathsResponse({ cli_command: '/home/me/.venv/bin/resurrector', cli_shell: 'posix' }))
    vi.stubGlobal('fetch', fetchMock)
    render(<><Show /><Show /></>)
    await waitFor(() => expect(screen.getAllByText("/home/me/.venv/bin/resurrector index-frames '/data/run 1.mcap'")).toHaveLength(2))
    // Every component shares one request.
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('says bare resurrector while loading', () => {
    vi.stubGlobal('fetch', vi.fn(() => new Promise<Response>(() => {})))
    render(<Show />)
    expect(screen.getByText("resurrector index-frames '/data/run 1.mcap'")).toBeInTheDocument()
  })

  it('falls back to bare resurrector when the request fails, then asks again', async () => {
    const fetchMock = vi.fn(() => pathsResponse({ detail: 'boom' }, false))
    vi.stubGlobal('fetch', fetchMock)
    expect(await loadCliPrefix()).toEqual(FALLBACK_CLI)
    await loadCliPrefix()
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })
})
