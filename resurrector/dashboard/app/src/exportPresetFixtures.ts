// Test payloads for the export dialogs, shaped like GET /api/export-presets
// and GET /api/system/capabilities (list_export_presets and
// get_system_capabilities in resurrector/dashboard/api.py; the failed
// export body at the end has its own note), with the exact
// strings resurrector/core/export.py and core/capabilities.py produce for a
// venv install with pip at /venv/bin/python on Apple-silicon macOS.
// tests/test_rlds_capability.py pins those strings on the Python side
// (its _pip_venv fixture is the same install).
// Shared by exportOptions.test.ts, exportDialogs.test.tsx and
// e2e/interactions.spec.ts.

import type { Capability, ExportLeftovers, ExportPreset } from './api'

// What export, trim and dataset export add to their answer
// (_export_leftovers in api.py): when nothing is missing, and for a topic
// with no messages and a camera in a table.
export const NOTHING_LEFT_OUT: ExportLeftovers = { skipped_topics: [], fields_left_out: [] }
export const PIXELS_NOTE =
  '1 field is not in the export: data (the pixels). The lerobot format stores the pictures as video; ' +
  'to write them as image files: /venv/bin/resurrector export-frames /data/run.mcap -t /front'
export const LEFT_OUT: ExportLeftovers = {
  skipped_topics: [{ topic: '/tf', reason: 'no messages' }],
  fields_left_out: [{ topic: '/front', fields: ['data'], note: PIXELS_NOTE }],
}

const VENV_PYTHON = '/venv/bin/python'
// extra_install(): the command that adds the extra to this install. It is
// the capability's install_command and ends a reason's "Install with:".
export const ALL_EXPORTS_CMD = `${VENV_PYTHON} -m pip install 'rosbag-resurrector[all-exports]'`
const LEROBOT_CMD = `${VENV_PYTHON} -m pip install 'rosbag-resurrector[lerobot]'`
// pip_install_command(): for a new environment on another Python, after
// "Use <where>, then:". Not this install's command.
const NEW_ENV_ALL_EXPORTS_CMD = "pip install 'rosbag-resurrector[all-exports]'"
const TF_WHERE =
  'Python 3.10-3.13 on x86_64/aarch64 Linux, Apple-silicon macOS or x64 ' +
  'Windows, or Python 3.10-3.12 on Intel macOS'

// export_dependency_problem('rlds') where [all-exports] can't install
// tensorflow (Python 3.14 here), and where it can but hasn't.
export const RLDS_NO_WHEEL_REASON =
  'RLDS export needs tensorflow, which publishes no stable wheel for Python ' +
  `3.14 on Apple-silicon macOS. Use ${TF_WHERE}, then: ${NEW_ENV_ALL_EXPORTS_CMD}`
export const RLDS_NOT_INSTALLED_REASON =
  `RLDS export needs tensorflow, which isn't installed. Install with: ${ALL_EXPORTS_CMD}`
// export_dependency_problem('zarr').
export const ZARR_NOT_INSTALLED_REASON =
  `Zarr export needs the zarr package. Install with: ${ALL_EXPORTS_CMD}`

// _all_exports_description() with and without the platform explanation.
const ALL_EXPORTS_DESCRIPTION = 'Zarr and RLDS (TFRecord) export formats'
export const ALL_EXPORTS_NO_WHEEL_DESCRIPTION =
  `${ALL_EXPORTS_DESCRIPTION}. On this interpreter the extra installs Zarr only: ` +
  'tensorflow publishes no stable wheel for Python 3.14 on Apple-silicon macOS. ' +
  `For RLDS, use ${TF_WHERE}.`

// install_note for other kinds of install (extra_install in
// resurrector/core/invocation.py; the uvx one is what extra_install gives
// every temporary copy, with its tool names). Restarting this dashboard
// loads the extra for the uv tool one only.
export const DESKTOP_APP_NOTE =
  "The desktop app can't load optional extras. This installs Resurrector as a Python " +
  "package with the extra; use that copy's resurrector command for this feature."
export const UVX_NOTE =
  'uvx runs a temporary copy, so the extra is there only when Resurrector starts from this ' +
  'command (add the subcommand, e.g. mcp). To keep it, use uv tool install with the extra.'
export const UV_TOOL_UPGRADE_NOTE =
  'uv tool upgrade removes it again. To keep it, reinstall with uv tool install, ' +
  'listing this extra with every extra and --with package you installed it with.'

/**
 * - `no-wheel`: zarr installed, no tensorflow wheel for this interpreter.
 *   Only rlds is off and the extra's pip command can't change that.
 * - `no-wheel-no-zarr`: as above with zarr missing too. The pip command
 *   still unlocks the Zarr preset, not rlds.
 * - `tensorflow-missing`: a supported interpreter where the extra simply
 *   isn't installed yet; the pip command fixes rlds.
 */
export type ExportEnv = 'no-wheel' | 'no-wheel-no-zarr' | 'tensorflow-missing'

function preset(
  fields: Pick<ExportPreset, 'name' | 'format' | 'description'> & Partial<ExportPreset>,
): ExportPreset {
  return {
    sync: true,
    sync_method: 'nearest',
    downsample_hz: null,
    topic_filter: null,
    extras_required: [],
    available: true,
    unavailable_reason: null,
    install_fixes: false,
    ...fields,
  }
}

// A preset gated on `reason` (null: it can run). `installFixes`: running the
// gating capability's install_command is the whole fix.
function gate(
  reason: string | null,
  installFixes: boolean,
): Pick<ExportPreset, 'available' | 'unavailable_reason' | 'install_fixes'> {
  return { available: reason === null, unavailable_reason: reason, install_fixes: reason !== null && installFixes }
}

export function exportPresetsFor(env: ExportEnv): ExportPreset[] {
  const rldsReason = env === 'tensorflow-missing' ? RLDS_NOT_INSTALLED_REASON : RLDS_NO_WHEEL_REASON
  const zarrReason = env === 'no-wheel-no-zarr' ? ZARR_NOT_INSTALLED_REASON : null
  return [
    preset({
      name: 'lerobot', format: 'lerobot', downsample_hz: 30,
      description: 'LeRobot-format dataset for robot-learning training. Resampled onto a uniform 30 fps grid, camera topics as video.',
      extras_required: ['lerobot'],
    }),
    preset({
      name: 'rlds', format: 'rlds', downsample_hz: 10,
      description: 'RLDS dataset for RT-2 / OpenX-style training, opened with tensorflow_datasets. Time-synced, 10 Hz, numbers and text only (no pixels).',
      extras_required: ['all-exports'], ...gate(rldsReason, env === 'tensorflow-missing'),
    }),
    preset({
      name: 'training-tabular', format: 'parquet', downsample_hz: 50, topic_filter: 'non-images',
      description: 'Numerical sensor data for classical ML. Parquet, time-synced at 50 Hz, image topics excluded.',
    }),
    preset({
      name: 'camera-only', format: 'hdf5', sync: false, topic_filter: 'images',
      description: "Image topics only: each frame's time, size and encoding at native rate, in HDF5. No pixels: `export-frames` writes those.",
    }),
    preset({
      name: 'multimodal', format: 'zarr',
      description: 'All topics, time-synced, in chunked Zarr. Numbers and text only (no pixels).',
      extras_required: ['all-exports'], ...gate(zarrReason, true),
    }),
  ]
}

export function capabilitiesFor(env: ExportEnv): Record<string, Capability> {
  const caps: Capability[] = [
    {
      name: 'vision', available: true,
      install_command: `${VENV_PYTHON} -m pip install 'rosbag-resurrector[vision]'`, install_note: '',
      description: 'Semantic frame search via CLIP embeddings',
    },
    {
      name: 'bridge_live', available: false,
      install_command: 'Install ROS 2 (which provides rclpy). See https://docs.ros.org/en/jazzy/Installation.html',
      install_note: '',
      description: 'Record / relay topics from a running ROS 2 system in real time',
    },
    {
      name: 'ros1_convert', available: true,
      install_command: 'brew install mcap',
      install_note: 'Or download the mcap CLI from https://github.com/foxglove/mcap/releases',
      description: 'Auto-convert ROS 1 .bag files to MCAP during scan',
    },
    {
      name: 'all_exports', available: false,
      install_command: ALL_EXPORTS_CMD, install_note: '',
      description: env === 'tensorflow-missing' ? ALL_EXPORTS_DESCRIPTION : ALL_EXPORTS_NO_WHEEL_DESCRIPTION,
    },
    {
      name: 'lerobot', available: true,
      install_command: LEROBOT_CMD, install_note: '',
      description: 'LeRobot v3 dataset export (state, actions, camera video). Needs Python 3.12+',
    },
    {
      name: 'publish', available: true,
      install_command: `${VENV_PYTHON} -m pip install 'rosbag-resurrector[publish]'`, install_note: '',
      description: 'Publish datasets to the HuggingFace Hub with an auto card',
    },
    {
      name: 'copilot', available: true,
      install_command: `${VENV_PYTHON} -m pip install 'rosbag-resurrector[copilot]'`, install_note: '',
      description: "'Ask your bag' — grounded natural-language analysis",
    },
  ]
  return Object.fromEntries(caps.map(c => [c.name, c]))
}

// POST /api/bags/{id}/export (and /trim, and dataset-version export) when
// the chosen format can't store some columns: the 422 body
// _export_error_handler (resurrector/dashboard/api.py) returns, carrying the
// message ExportError (resurrector/core/export.py) formats. The per-column
// reason is illustrative (each writer words its own). The path's directory
// has no break opportunity and is wider than a toast, to check it wraps.
// tests/test_export_error_surfacing.py pins this exact message on the
// Python side.
export const EXPORT_FAILED_FILE =
  '/data/exports/pick_and_place_session_2026_10_08_with_the_new_gripper_calibration_and_long_arm/joint_states.csv'
const LATE_COLUMN_REASON =
  'first appears at row 50000, after the CSV header took its columns from the first chunk, ' +
  'so it is not in the file'
export const EXPORT_FAILED_COLUMN_LINES = [
  `  - position.6: ValueError: ${LATE_COLUMN_REASON}`,
  `  - velocity.6: ValueError: ${LATE_COLUMN_REASON}`,
]
export const EXPORT_COLUMN_FAILURES_MESSAGE =
  `2 column(s) could not be written to ${EXPORT_FAILED_FILE}:\n` +
  `${EXPORT_FAILED_COLUMN_LINES.join('\n')}\n` +
  'These columns are not in that file; every other column is complete. ' +
  'The export stopped there, so any later topics, splits or bags were not exported. ' +
  'To keep a column that first appears after the first chunk, export to HDF5 or Zarr, ' +
  'which fill the rows before it with missing values.'
export const EXPORT_COLUMN_FAILURES_BODY = {
  detail: {
    kind: 'export_column_failures',
    message: EXPORT_COLUMN_FAILURES_MESSAGE,
    output: EXPORT_FAILED_FILE,
    failures: ['position.6', 'velocity.6'].map(column => ({
      column, error_type: 'ValueError', message: LATE_COLUMN_REASON,
    })),
  },
}
