// Terminal commands the dashboard shows for the user to copy and run.
//
// A bare `resurrector` fails when it isn't on the user's PATH: the dashboard
// opened from the macOS app before Install Command, or started from a venv
// the user's terminal hasn't activated. The server knows how it was started
// and reports a shell-ready prefix that runs this install
// (GET /api/system/paths: cli_command, cli_shell). Pages append their
// arguments, quoted here for that shell.
//
// Teaching text (the Help pages, cell guides) keeps the bare name: it
// documents the command, with placeholder arguments nobody runs as-is.

import { useCallback, useEffect, useState } from 'react'
import { api } from '../api'

export type CliShell = 'posix' | 'powershell'

export interface CliPrefix {
  command: string
  shell: CliShell
}

// While /api/system/paths is loading, or if it fails.
export const FALLBACK_CLI: CliPrefix = { command: 'resurrector', shell: 'posix' }

// Arguments made only of these stay bare. POSIX: Python's shlex.quote safe
// set, except a leading `=`, which zsh (the macOS default) expands to a
// command's path. PowerShell: no @ % , (splatting, the % alias, the array
// operator); backslash is fine there, so plain Windows paths stay readable.
const POSIX_SAFE = /^[A-Za-z0-9_@%+=:,./-]+$/
const POWERSHELL_SAFE = /^[A-Za-z0-9_+=:./\\-]+$/
// A PowerShell single-quoted string also ends at the typographic single
// quotes; doubling escapes each one (same rule as invocation._ps_quote).
const POWERSHELL_QUOTES = /['\u2018\u2019\u201a\u201b]/g

export function quoteArg(arg: string, shell: CliShell): string {
  if (shell === 'powershell') {
    return POWERSHELL_SAFE.test(arg) ? arg : `'${arg.replace(POWERSHELL_QUOTES, q => q + q)}'`
  }
  return POSIX_SAFE.test(arg) && !arg.startsWith('=') ? arg : `'${arg.replace(/'/g, `'\\''`)}'`
}

// `<prefix> <args>` with each argument quoted for the prefix's shell.
export function cliLine(prefix: CliPrefix, ...args: string[]): string {
  return [prefix.command, ...args.map(a => quoteArg(a, prefix.shell))].join(' ')
}

// One request per page load, shared by every component that shows a command.
let pending: Promise<CliPrefix> | null = null

export function loadCliPrefix(): Promise<CliPrefix> {
  if (!pending) {
    pending = api.getSystemPaths().then(
      (p): CliPrefix => p.cli_command
        ? { command: p.cli_command, shell: p.cli_shell === 'powershell' ? 'powershell' : 'posix' }
        : FALLBACK_CLI,
      () => {
        pending = null // let the next component that mounts ask again
        return FALLBACK_CLI
      },
    )
  }
  return pending
}

export function resetCliPrefixForTests() {
  pending = null
}

// The Datasets pages' "No versions yet" hint. Quoting doesn't stop a name
// with a leading dash reading as an option, so then the options go first
// and the positionals after `--`, as the CLI's own hints do.
export function addVersionHint(prefix: CliPrefix, name: string): string {
  if (name.startsWith('-')) {
    return `${cliLine(prefix, 'dataset', 'add-version')} -b <bag> … -- ${quoteArg(name, prefix.shell)} 1.0`
  }
  return `${cliLine(prefix, 'dataset', 'add-version', name, '1.0')} -b <bag> …`
}

export function useCliPrefix(): CliPrefix {
  const [prefix, setPrefix] = useState<CliPrefix>(FALLBACK_CLI)
  useEffect(() => {
    let live = true
    loadCliPrefix().then(p => { if (live) setPrefix(p) })
    return () => { live = false }
  }, [])
  return prefix
}

// `cli('index-frames', bagPath)` → the command that runs this install.
export function useCliCommand(): (...args: string[]) => string {
  const prefix = useCliPrefix()
  return useCallback((...args: string[]) => cliLine(prefix, ...args), [prefix])
}
