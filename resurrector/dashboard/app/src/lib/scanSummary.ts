import type { ScanError } from '../api'

// What a folder scan did, as the notebook's rail, its Library page and the
// classic Library say it. The reason a bag couldn't be read comes from the
// server, in the CLI's words; components/ScanErrors.tsx lists them.

export interface DamagedBag { file: string; name: string; damage: string }

export interface ScanResult {
  scanned: number
  indexed: number
  unchanged?: number   // not read again: as they were at their last scan
  damaged?: DamagedBag[]   // indexed, with a part that can't be read
  errors: ScanError[]
  total?: number   // bags in the folder; more than scanned when it was stopped
}

export function scanLine(path: string, result: ScanResult, stopped = false): string {
  const { indexed, errors, unchanged = 0 } = result
  const scanned = result.total ?? result.scanned
  if (stopped && scanned === 0) return 'Stopped before any bag was indexed.'
  if (stopped) return `Stopped. ${scanLine(path, result)}`
  if (scanned === 0) return `No bags in ${path}. Bags are .mcap, .bag and .db3 files, and ROS 2 bag folders.`
  const n = scanned.toLocaleString('en-US')
  const line = `Indexed ${indexed.toLocaleString('en-US')} of ${n} bag${scanned === 1 ? '' : 's'}${unchanged ? `, ${unchanged.toLocaleString('en-US')} unchanged` : ''}.`
  if (!errors.length) return line
  return `${line} ${errors.length === 1 ? 'One' : errors.length.toLocaleString('en-US')} couldn’t be read:`
}
