// Form rules shared by both export dialogs (classic components/ExportDialog
// and notebook/ExportDialog). LeRobot export ignores `sync`: it always
// resamples every topic causally onto its own fps grid. It also reads
// `downsample_hz` as the dataset fps, rounded to an integer (default 30).
// Mirrors Exporter.export in resurrector/core/export.py.

import type { Capability, CapabilityMap, ExportPreset } from './api'
import { SYNC_DEFAULTS, readSettings, toleranceError, type SyncSettings, type Tolerance } from './lib/syncSettings'

export const LEROBOT_DEFAULT_FPS = 30

export const LEROBOT_SYNC_NOTE =
  'Always on for LeRobot: every topic is resampled onto the frame-rate grid ' +
  '(latest sample at or before each frame).'

export const LEROBOT_MIN_FPS_ERROR = 'LeRobot needs at least 1 fps.'
export const LEROBOT_FPS_NOT_A_NUMBER = 'Frame rate must be a number.'

export function isLerobot(format: string): boolean {
  return format === 'lerobot'
}

/** The topics a preset checks. `images` are the camera topics by message
 * type, as the backend's resolve_preset picks them: by name, /depth/points
 * is a camera and /front isn't. */
export function presetTopics(topics: string[], filter: string | null, images: string[]): string[] {
  if (filter === 'images') return topics.filter(t => images.includes(t))
  if (filter === 'non-images') return topics.filter(t => !images.includes(t))
  return topics
}

/** Why no topic is checked, for the line under the list. */
export function noTopicsReason(filter: string | null | undefined, images: string[]): string {
  return filter === 'images' && images.length === 0
    ? 'This bag has no camera topics, which is all this preset exports.'
    : 'Choose at least one topic.'
}

/** Under an empty folder field, which would be a folder beside the dashboard. */
export const NO_FOLDER = 'Enter an output folder.'

function parseRate(rate: string): number | undefined {
  return rate.trim() ? Number(rate) : undefined
}

/**
 * Why the rate field must block Export, or null when it can be sent. Blank
 * is fine: every message, or LeRobot's 30 fps.
 *
 * What isn't a number would go out as null, which reads as blank: the export
 * then ran at full rate and said nothing. A LeRobot fps that rounds to 0
 * would become the default 30, as the backend reads `downsample_hz or 30`.
 */
export function rateError(format: string, rate: string): string | null {
  const n = parseRate(rate)
  if (n === undefined) return null
  if (!Number.isFinite(n)) return isLerobot(format) ? LEROBOT_FPS_NOT_A_NUMBER : 'The rate must be a number, e.g. 50.'
  if (isLerobot(format)) return Math.round(n) >= 1 ? null : LEROBOT_MIN_FPS_ERROR
  return n > 0 ? null : 'The rate must be above 0 Hz.'
}

export const SYNC_NEEDS_TWO = 'Sync needs at least two topics.'

/** Whether an export aligns `topics`, so its sync settings do something. */
export function alignsTopics(format: string, sync: boolean, topics: string[]): boolean {
  return sync && !isLerobot(format) && topics.length > 1
}

/** Why the form must block Export: a rate or a tolerance that can't be sent. */
export function exportError(format: string, rate: string, sync: boolean, settings: SyncSettings, topics: string[]): string | null {
  return rateError(format, rate) ?? (alignsTopics(format, sync, topics) ? toleranceError(settings.tolerance) : null)
}

/**
 * The `sync*` / `downsample_hz` part of an export request, matching what the
 * dialog shows. For LeRobot, no `sync` (the backend would ignore whatever
 * stale value the hidden state holds) and the fps already rounded, so the
 * request names the frame rate the dataset will actually get. The sync's
 * settings go along only when `topics` are aligned.
 *
 * Throws when `exportError` would block the form, so no request ever carries a
 * rate the form refuses, even if a caller skips the disabled-button gate.
 */
export function syncAndRateParams(
  format: string,
  sync: boolean,
  rate: string,
  settings: SyncSettings = SYNC_DEFAULTS,
  topics: string[] = [],
): { sync?: boolean; sync_method?: string; sync_tolerance_ms?: Tolerance; sync_anchor?: string; downsample_hz?: number } {
  const n = parseRate(rate)
  const error = exportError(format, rate, sync, settings, topics)
  if (error) throw new Error(error)
  if (isLerobot(format)) return { downsample_hz: n === undefined ? undefined : Math.round(n) }
  if (!alignsTopics(format, sync, topics)) return { sync, downsample_hz: n }
  const { method, toleranceMs, anchor } = readSettings(settings, topics)
  return { sync, sync_method: method, sync_tolerance_ms: toleranceMs, sync_anchor: anchor, downsample_hz: n }
}

/** Shown under the fps field when LeRobot will round a fractional value. */
export function fpsRoundingHint(format: string, rate: string): string | null {
  const n = parseRate(rate)
  if (!isLerobot(format) || n === undefined || rateError(format, rate)) return null
  if (Number.isInteger(n)) return null
  return `Rounded to ${Math.round(n)} fps.`
}

// ---- Preset availability --------------------------------------------------
// /api/export-presets says why each unavailable preset can't run, and the
// reason names the fix. Usually that is the command that adds the extra to
// this install ("Install with: <python> -m pip install
// 'rosbag-resurrector[all-exports]'"). Where that can't deliver the
// dependency on this interpreter (tensorflow has no wheel for Python 3.14,
// Intel macOS on 3.13 or Windows ARM64), the reason puts a step before it:
// "Use Python 3.10-3.13 on ..., then: pip install ..."
// (tensorflow_install_hint in resurrector/core/export.py). The dialogs must
// not offer the command as the fix there. `install_fixes` carries that
// verdict; older backends leave it out, and the reason is read instead.

function installCommandFor(preset: ExportPreset, caps: CapabilityMap | null): string | undefined {
  const byName: Record<string, Capability | undefined> = caps ?? {}
  for (const extra of preset.extras_required) {
    // The [all-exports] extra is the `all_exports` capability.
    const cap = byName[extra.replace(/-/g, '_')]
    if (cap) return cap.install_command
  }
  return undefined
}

/**
 * True when `preset` is unavailable and installing its extra on this
 * interpreter would not change that.
 *
 * The backend says so in `install_fixes`. A backend older than that field
 * leaves it out; then the reason decides: it asks for another step first,
 * or doesn't name the extra's install command at all. A preset without a
 * reason reads the old way, with the missing extra as the only gate.
 */
export function installWontFix(preset: ExportPreset, caps: CapabilityMap | null): boolean {
  if (preset.available) return false
  if (typeof preset.install_fixes === 'boolean') return !preset.install_fixes
  const reason = preset.unavailable_reason
  if (!reason) return false
  if (/\bthen: /.test(reason)) return true
  const command = installCommandFor(preset, caps)
  return command !== undefined && !reason.includes(command)
}

export interface ExtraGap {
  /** Unavailable presets that installing the extra unlocks. */
  fixable: ExportPreset[]
  /** Unavailable presets the extra can't unlock on this interpreter. */
  stuck: ExportPreset[]
}

/** The unavailable presets `extra` gates, split by whether installing it fixes them. */
export function extraGap(presets: ExportPreset[], extra: string, caps: CapabilityMap | null): ExtraGap {
  const blocked = presets.filter(p => !p.available && p.extras_required.includes(extra))
  return {
    fixable: blocked.filter(p => !installWontFix(p, caps)),
    stuck: blocked.filter(p => installWontFix(p, caps)),
  }
}

export function hasGap(gap: ExtraGap): boolean {
  return gap.fixable.length + gap.stuck.length > 0
}

/** Preset dropdown label: "(extras not installed)" only where installing them helps. */
export function presetOptionLabel(preset: ExportPreset, caps: CapabilityMap | null): string {
  if (preset.available) return preset.name
  return installWontFix(preset, caps)
    ? `${preset.name} (unavailable here, see below)`
    : `${preset.name} (extras not installed)`
}
