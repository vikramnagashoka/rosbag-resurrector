// JupyterButton — one-click "open this selection in Jupyter."
//
// On click:
//   1. Trim the current selection to a Parquet file in the server's own
//      folder for this (/api/system/paths names it), which can be written
//      whatever folders RESURRECTOR_ALLOWED_ROOTS allows
//   2. Copy a Python snippet to the user's clipboard that reads the
//      Parquet via Polars
//   3. Try to open localhost:8888 (default Jupyter URL); if Jupyter
//      isn't running, just toast the snippet so they can paste it
//      anywhere
//
// This is intentionally simple — auto-detection of arbitrary Jupyter
// servers is a rabbit hole. The 90% case is "I have Jupyter running
// already at the default port"; the 10% case can paste the snippet
// into any Python REPL.

import React, { useState } from 'react'
import { api } from '../api'
import { runWithToast, useErrorToast } from '../ErrorToast'
import { copyText } from '../lib/copyText'
import { joinPath, useSystemPaths } from '../lib/useSystemPaths'
import { exportedMessage } from './ExportLeftovers'

interface Props {
  bagId: number
  // Optional time window. If unset, exports the whole bag.
  startSec?: number
  endSec?: number
  // Topics to include in the Parquet export.
  topics: string[]
  disabled?: boolean
}

// A name no other selection has: /arm/temp and /arm_temp read the same once
// the slashes are gone, and so do /Arm and /arm to some disks.
function fileName(topics: string[]): string {
  let hash = 0x811c9dc5   // FNV-1a
  for (const c of topics.join('\n')) hash = Math.imul(hash ^ c.codePointAt(0)!, 0x01000193)
  const words = topics.map(t => t.replace(/^\//, '').replace(/[^\w.-]+/g, '_')).join('+').slice(0, 120)
  return `${words}-${(hash >>> 0).toString(16).padStart(8, '0')}`
}

export default function JupyterButton({
  bagId,
  startSec,
  endSec,
  topics,
  disabled,
}: Props) {
  const toast = useErrorToast()
  const [busy, setBusy] = useState(false)
  const folder = useSystemPaths()?.jupyter_folder

  async function handleClick() {
    if (topics.length === 0) {
      toast.push('error', 'No topics selected to export')
      return
    }
    if (!folder) {
      toast.push('error', 'Could not resolve the export directory; try again in a second')
      return
    }
    setBusy(true)
    try {
      const start = startSec ?? 0
      // Default "whole bag" is hard to know without metadata; pass a
      // sentinel large value and let the backend clamp via time_slice.
      const end = endSec ?? 1e12
      // One topic goes to the file named; several get a file each in a folder.
      // The same data goes to the same file: a new one per click filled the
      // folder.
      const one = topics.length === 1
      const range = startSec == null ? '' : `_${startSec}-${endSec}s`
      const path = joinPath(folder, `${bagId}_${fileName(topics)}${range}${one ? '.parquet' : ''}`)
      const r = await runWithToast(
        toast,
        () =>
          api.trimRange(bagId, {
            start_sec: start,
            end_sec: end,
            topics,
            format: 'parquet',
            output_path: path,
            overwrite: true,
          }),
        { errorPrefix: 'Jupyter export' },
      )
      if (!r) return
      if (r.skipped_topics.length || r.fields_left_out.length) toast.push('warn', exportedMessage(r.output, r))
      for (const note of r.notes ?? []) toast.push('warn', note)

      const snippet = one
        ? `import polars as pl\ndf = pl.read_parquet(r"${r.output}")\ndf.head()`
        : `import polars as pl\nfrom pathlib import Path\nfor f in Path(r"${r.output}").glob("*.parquet"):\n    print(f.name, pl.read_parquet(f).shape)`

      if (await copyText(snippet)) {
        toast.push('info', 'Python snippet copied to clipboard')
      } else {
        toast.push('warn', `Snippet (copy manually): ${snippet}`)
      }

      // Probe the default Jupyter port via a no-cors fetch. The
      // promise resolves on connection success and rejects on
      // ECONNREFUSED, which lets us distinguish "Jupyter is up" from
      // "nothing is listening" without dragging the user to a generic
      // browser error page. AbortController caps the wait so a slow
      // network doesn't make the button feel hung.
      const controller = new AbortController()
      const probeTimeout = setTimeout(() => controller.abort(), 1500)
      let jupyterUp = false
      try {
        await fetch('http://localhost:8888/', {
          mode: 'no-cors',
          signal: controller.signal,
        })
        jupyterUp = true
      } catch {
        jupyterUp = false
      }
      clearTimeout(probeTimeout)

      if (jupyterUp) {
        window.open('http://localhost:8888/', '_blank')
      } else {
        toast.push(
          'warn',
          `Jupyter isn't running at localhost:8888. Start it with "jupyter lab", then paste the snippet into a notebook. It reads ${r.output}`,
        )
      }
    } finally {
      setBusy(false)
    }
  }

  return (
    <button
      onClick={handleClick}
      disabled={disabled || busy || !folder}
      title={
        folder
          ? `Export selection as Parquet to ${folder}, copy Polars snippet, open Jupyter`
          : 'Resolving export directory…'
      }
      style={{
        background: '#21262d',
        border: '1px solid #30363d',
        borderRadius: 6,
        padding: '6px 12px',
        color: disabled || busy || !folder ? '#484f58' : '#e1e4e8',
        cursor: disabled || busy || !folder ? 'not-allowed' : 'pointer',
        fontSize: 13,
        display: 'inline-flex',
        alignItems: 'center',
        gap: 6,
      }}
    >
      {/* Inline Jupyter "J" — keeps the bundle free of an icon font. */}
      <span style={{ color: '#f37726', fontWeight: 700, fontFamily: 'monospace' }}>
        J
      </span>
      {busy ? 'Exporting...' : 'Open in Jupyter'}
    </button>
  )
}
