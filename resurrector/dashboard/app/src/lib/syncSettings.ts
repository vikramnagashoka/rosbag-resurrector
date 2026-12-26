// How topics are aligned: the method, tolerance and anchor of bf.sync, as
// every form that aligns topics holds and sends them
// (components/SyncSettings.tsx shows them).

export const SYNC_METHODS: [string, string][] = [
  ['nearest', 'nearest'],
  ['interpolate', 'interpolate'],
  ['sample_and_hold', 'sample and hold'],
]

// As picked and typed. Blank is the backend's own default.
export interface SyncSettings {
  method: string
  tolerance: string
  anchor: string
}
export const SYNC_DEFAULTS: SyncSettings = { method: 'nearest', tolerance: '', anchor: '' }

/** A tolerance in milliseconds, or none, as files and the server say that too. */
export const NO_LIMIT = 'no limit'
export type Tolerance = number | typeof NO_LIMIT

export const TOLERANCE_ERROR = `The tolerance must be a number of milliseconds, 0 or more, or “${NO_LIMIT}”.`

/** What's typed as a tolerance: undefined for a blank one, null when it isn't one. */
export function readTolerance(typed: string): Tolerance | undefined | null {
  const text = typed.trim().toLowerCase()
  if (!text) return undefined
  if (text.replace(/\s+/g, ' ') === NO_LIMIT || /^inf(inity)?$/.test(text)) return NO_LIMIT
  const ms = Number(text)
  return Number.isFinite(ms) && ms >= 0 ? ms : null
}

/** Why what's typed isn't a tolerance, or null when it can be sent. */
export function toleranceError(typed: string): string | null {
  return readTolerance(typed) === null ? TOLERANCE_ERROR : null
}

/** What an empty tolerance means with `method`. */
export function defaultTolerance(method: string): string {
  return method === 'nearest' ? '50' : NO_LIMIT
}

/**
 * What to ask of a sync of `topics`: nothing for a blank tolerance, nor for
 * an anchor that isn't one of them any more.
 *
 * Throws when `toleranceError` would block the form, so a mistyped tolerance
 * never goes out as the default one.
 */
export function readSettings(
  { method, tolerance, anchor }: SyncSettings, topics: string[],
): { method: string; toleranceMs?: Tolerance; anchor?: string } {
  const toleranceMs = readTolerance(tolerance)
  if (toleranceMs === null) throw new Error(TOLERANCE_ERROR)
  return {
    method,
    toleranceMs,
    anchor: topics.includes(anchor) ? anchor : undefined,
  }
}
