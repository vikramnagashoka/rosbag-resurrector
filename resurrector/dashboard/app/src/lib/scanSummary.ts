import type { ScanError } from '../api'

// What a folder scan did, as the notebook's rail, its Library page and the
// classic Library say it. The reason a bag couldn't be read comes from the
// server, in the CLI's words; components/ScanErrors.tsx lists them.

export interface ScanResult {
  scanned: number
  indexed: number
  errors: ScanError[]
}

export function scanLine(path: string, { scanned, indexed, errors }: ScanResult): string {
  if (scanned === 0) return `No bags in ${path}. Bags are .mcap, .bag and .db3 files, and ROS 2 bag folders.`
  const n = scanned.toLocaleString('en-US')
  const line = `Indexed ${indexed.toLocaleString('en-US')} of ${n} bag${scanned === 1 ? '' : 's'}.`
  if (!errors.length) return line
  return `${line} ${errors.length === 1 ? 'One' : errors.length.toLocaleString('en-US')} couldn’t be read:`
}
