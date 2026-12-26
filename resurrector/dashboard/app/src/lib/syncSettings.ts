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

export const TOLERANCE_ERROR = 'The tolerance must be a number of milliseconds, 0 or more.'

/** Why what's typed isn't a tolerance, or null when it can be sent. */
export function toleranceError(typed: string): string | null {
  const ms = Number(typed)
  return !typed.trim() || (Number.isFinite(ms) && ms >= 0) ? null : TOLERANCE_ERROR
}

/** What an empty tolerance means with `method`. */
export function defaultTolerance(method: string): string {
  return method === 'nearest' ? '50' : 'no limit'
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
): { method: string; toleranceMs?: number; anchor?: string } {
  const error = toleranceError(tolerance)
  if (error) throw new Error(error)
  return {
    method,
    toleranceMs: tolerance.trim() ? Number(tolerance) : undefined,
    anchor: topics.includes(anchor) ? anchor : undefined,
  }
}
