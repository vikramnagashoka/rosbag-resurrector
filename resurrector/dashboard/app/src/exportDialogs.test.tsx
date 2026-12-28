// Both export dialogs (classic components/ExportDialog and notebook/
// ExportDialog) against the real backend response shape. api.exportBag is
// stubbed at the module boundary; everything else (toasts, form state,
// accessibility wiring) is the real component.

import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { api, ApiError, type Bag, type CapabilityMap, type SystemPaths } from './api'
import { ErrorToastProvider } from './ErrorToast'
import ClassicExportDialog from './components/ExportDialog'
import NotebookExportDialog from './notebook/ExportDialog'
import {
  ALL_EXPORTS_CMD,
  ALL_EXPORTS_NO_WHEEL_DESCRIPTION,
  EXPORT_COLUMN_FAILURES_BODY,
  EXPORT_COLUMN_FAILURES_MESSAGE,
  LEFT_OUT,
  NOTHING_LEFT_OUT,
  PIXELS_NOTE,
  RLDS_NOT_INSTALLED_REASON,
  RLDS_NO_WHEEL_REASON,
  UV_TOOL_UPGRADE_NOTE,
  capabilitiesFor,
  exportPresetsFor,
  type ExportEnv,
} from './exportPresetFixtures'

// POST /api/bags/{id}/export body, as resurrector/dashboard/api.py
// export_bag returns it.
const BACKEND_EXPORT_RESPONSE = { status: 'completed', output_path: '/data/exports/run_7', ...NOTHING_LEFT_OUT }

type Dialog = typeof ClassicExportDialog
const dialogs: Array<[string, Dialog]> = [
  ['classic', ClassicExportDialog],
  ['notebook', NotebookExportDialog],
]

function renderDialog(Dialog: Dialog, topics = ['/imu/data', '/joint_states'], imageTopics: string[] = []) {
  return render(
    <ErrorToastProvider>
      <Dialog bagId={7} availableTopics={topics} imageTopics={imageTopics} onClose={() => {}} />
    </ErrorToastProvider>,
  )
}

function formatSelect(): HTMLSelectElement {
  const select = screen
    .getAllByRole('combobox')
    .find(s => s.querySelector('option[value="hdf5"]'))
  if (!select) throw new Error('format select not found')
  return select as HTMLSelectElement
}

function rateInput(): HTMLInputElement {
  return screen.getByRole('textbox', { name: /^(Downsample|Frame rate)/ }) as HTMLInputElement
}

function exportButton(): HTMLButtonElement {
  return screen.getByRole('button', { name: 'Export' }) as HTMLButtonElement
}

// The dialog box itself: its heading's parent in both dialogs. Toasts
// render outside it.
function dialogBox(): HTMLElement {
  return screen.getByRole('heading', { name: /^Export data$/i }).parentElement!
}

describe.each(dialogs)('%s export dialog', (_name, Dialog) => {
  let exportBag: MockInstance<typeof api.exportBag>

  beforeEach(() => {
    vi.spyOn(api, 'listExportPresets').mockResolvedValue([])
    vi.spyOn(api, 'getCapabilities').mockRejectedValue(new Error('not needed here'))
    exportBag = vi.spyOn(api, 'exportBag').mockResolvedValue(BACKEND_EXPORT_RESPONSE)
  })

  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
    delete (Element.prototype as Partial<Element>).scrollIntoView
  })

  it('reports the output_path the backend returned, not "undefined"', async () => {
    renderDialog(Dialog)
    fireEvent.click(exportButton())

    expect(await screen.findByTestId('export-result')).toHaveTextContent('Exported to /data/exports/run_7')
    const toasts = screen.getAllByRole('alert').map(a => a.textContent)
    expect(toasts).toContain('Exported to /data/exports/run_7')
    expect(toasts.join('\n')).not.toContain('undefined')
  })

  it('says what the files do not hold', async () => {
    // Would catch: a topic with no messages, or a camera's pixels, missing
    // from an export that only says "Exported to ...".
    exportBag.mockResolvedValueOnce({ ...BACKEND_EXPORT_RESPONSE, ...LEFT_OUT })
    renderDialog(Dialog)
    fireEvent.click(exportButton())
    const left = await within(dialogBox()).findByTestId('export-leftovers')
    expect(left).toHaveTextContent('No messages, so no data: /tf.')
    expect(left).toHaveTextContent(`/front: ${PIXELS_NOTE}`)
    expect(screen.getByRole('alert').textContent)
      .toBe('Exported to /data/exports/run_7. Not in it: 1 topic with no messages; some fields of /front.')

    fireEvent.click(exportButton())
    await waitFor(() => expect(exportBag).toHaveBeenCalledTimes(2))
    await waitFor(() => expect(screen.getByTestId('export-result')).toBeInTheDocument())
    expect(screen.queryByTestId('export-leftovers')).toBeNull()
  })

  it('a preset picks cameras by message type, not by name', async () => {
    // Would catch: training-tabular dropping /depth/points (a point cloud)
    // and keeping /front (a camera), and camera-only the other way round.
    vi.spyOn(api, 'listExportPresets').mockResolvedValue(exportPresetsFor('no-wheel'))
    renderDialog(Dialog, ['/imu/data', '/depth/points', '/front'], ['/front'])
    const presets = (await screen.findByRole('option', { name: /^training-tabular/ })).parentElement!
    const checked = () => screen.getAllByRole('checkbox', { name: /^\// })
      .filter(c => (c as HTMLInputElement).checked).map(c => c.parentElement!.textContent)
    fireEvent.change(presets, { target: { value: 'training-tabular' } })
    expect(checked()).toEqual(['/imu/data', '/depth/points'])
    fireEvent.change(presets, { target: { value: 'camera-only' } })
    expect(checked()).toEqual(['/front'])
  })

  it('takes all topics or none with one click', () => {
    // Would catch: 22 clicks to export one topic of 23.
    renderDialog(Dialog)
    const checked = () => screen.getAllByRole('checkbox', { name: /^\// }).map(c => (c as HTMLInputElement).checked)
    fireEvent.click(screen.getByRole('button', { name: 'None' }))
    expect(checked()).toEqual([false, false])
    expect(exportButton()).toBeDisabled()
    fireEvent.click(screen.getByRole('button', { name: 'All' }))
    expect(checked()).toEqual([true, true])
  })

  it('says why Export is off when no topic is checked', async () => {
    vi.spyOn(api, 'listExportPresets').mockResolvedValue(exportPresetsFor('no-wheel'))
    renderDialog(Dialog)
    const presets = (await screen.findByRole('option', { name: 'camera-only' })).parentElement!
    fireEvent.change(presets, { target: { value: 'camera-only' } })
    expect(exportButton()).toBeDisabled()
    expect(dialogBox()).toHaveTextContent('This bag has no camera topics, which is all this preset exports.')
    fireEvent.change(presets, { target: { value: 'training-tabular' } })
    screen.getAllByRole('checkbox', { name: /^\// }).forEach(c => fireEvent.click(c))
    expect(dialogBox()).toHaveTextContent('Choose at least one topic.')
  })

  it('says so when the folder is emptied, which exported beside the dashboard', () => {
    renderDialog(Dialog)
    const field = screen.getByRole('textbox', { name: 'Output directory' })
    for (const empty of ['', '  ']) {
      fireEvent.change(field, { target: { value: empty } })
      expect(exportButton().disabled).toBe(true)
      expect(screen.getByRole('textbox', { name: 'Output directory' }).getAttribute('aria-invalid')).toBe('true')
      expect(document.getElementById(field.getAttribute('aria-describedby')!)!.textContent).toBe('Enter an output folder.')
    }
    fireEvent.change(field, { target: { value: '/data/out' } })
    expect(exportButton().disabled).toBe(false)
    expect(screen.queryByText('Enter an output folder.')).toBeNull()
  })

  it('keeps the selected folder text steady while suggestions arrive', async () => {
    vi.spyOn(api, 'getBag').mockResolvedValue({ id: 7, path: '/data/bags/run_7.mcap' } as Bag)
    vi.spyOn(api, 'getSystemPaths').mockResolvedValue({ output_base: '/data/bags' } as SystemPaths)
    renderDialog(Dialog)
    const field = screen.getByLabelText('Output directory')
    fireEvent.focus(field)
    await act(async () => {}) // both requests have resolved
    expect(field).toHaveValue('./export')
    fireEvent.change(field, { target: { value: '  ' } })
    fireEvent.blur(field)
    expect(field).toHaveValue('  ')
    expect(exportButton()).toBeDisabled()
  })

  it('suggests a folder the dashboard may write', async () => {
    vi.spyOn(api, 'getBag').mockResolvedValue({ id: 7, path: '/data/bags/run_7.mcap' } as Bag)
    vi.spyOn(api, 'getSystemPaths').mockResolvedValue({ output_base: '/data/bags', allowed_roots: ['/data/bags'] } as SystemPaths)
    renderDialog(Dialog)
    await waitFor(() => expect(screen.getByLabelText('Output directory')).toHaveValue('/data/bags/export/run_7'))
  })

  it('writes to a folder of the bag’s own, and asks before it replaces another export', async () => {
    // Would catch: two bags exported to ./export, the second replacing the
    // first's joint_states.parquet; and a 409 with no way on.
    vi.spyOn(api, 'getBag').mockResolvedValue({ id: 7, path: '/data/run_7.mcap' } as Bag)
    exportBag.mockRejectedValueOnce(new ApiError(
      409, { detail: { kind: 'output_in_use', message: '/data/export holds an export of run_1.mcap.' } }, ''))
    renderDialog(Dialog)
    await waitFor(() => expect(screen.getByLabelText('Output directory')).toHaveValue('./export/run_7'))
    fireEvent.click(exportButton())
    // Another choice of topics is another export: it asks again.
    await screen.findByRole('button', { name: 'Overwrite' })
    fireEvent.click(screen.getByLabelText('/imu/data'))
    expect(screen.queryByRole('button', { name: 'Overwrite' })).toBeNull()
    fireEvent.click(screen.getByLabelText('/imu/data'))
    exportBag.mockClear()
    exportBag.mockRejectedValueOnce(new ApiError(
      409, { detail: { kind: 'output_in_use', message: '/data/export holds an export of run_1.mcap.' } }, ''))
    fireEvent.click(exportButton())
    fireEvent.click(await screen.findByRole('button', { name: 'Overwrite' }))
    expect(await screen.findByTestId('export-result')).toBeInTheDocument()
    expect(exportBag.mock.calls.map(([, body]) => [body.output_dir, body.overwrite])).toEqual(
      [['./export/run_7', false], ['./export/run_7', true]])
    expect(screen.queryByTestId('export-failure')).toBeNull()
  })

  it('a late refusal to write one folder cannot offer to overwrite another', async () => {
    let fail!: () => void
    exportBag.mockImplementationOnce(() => new Promise((_resolve, reject) => {
      fail = () => reject(new ApiError(409, { detail: { kind: 'output_in_use', message: '/old is in use.' } }, ''))
    }))
    renderDialog(Dialog)
    const folder = screen.getByLabelText('Output directory')
    fireEvent.change(folder, { target: { value: '/old' } })
    fireEvent.click(exportButton())
    fireEvent.change(folder, { target: { value: '/new' } })
    fail()
    expect(await screen.findByRole('alert')).toHaveTextContent('/old is in use.')
    expect(screen.queryByRole('button', { name: 'Overwrite' })).toBeNull()
    fireEvent.click(exportButton())
    expect(exportBag.mock.calls[1][1]).toMatchObject({ output_dir: '/new', overwrite: false })
  })

  it('announces a success once: the toast, not the dialog line too', async () => {
    // Would catch: a screen reader reading "Exported to ..." twice, once
    // from the dialog's line (a role="status") and once from the toast.
    renderDialog(Dialog)
    fireEvent.click(exportButton())

    const line = await within(dialogBox()).findByTestId('export-result')
    expect(line).not.toHaveAttribute('role')
    expect(line).not.toHaveAttribute('aria-live')
    expect(screen.queryAllByRole('status')).toEqual([])
    const announced = screen.getAllByRole('alert').filter(a => a.textContent?.includes('/data/exports/run_7'))
    expect(announced).toHaveLength(1)
    expect(announced[0]).toHaveAttribute('data-testid', 'toast')
  })

  it.each([
    ['fails', 'Export failed: ' + EXPORT_COLUMN_FAILURES_MESSAGE],
    ['succeeds', 'Exported to /data/exports/run_7'],
  ])('announces it once when the dialog was closed before the export %s', async (outcome, expected) => {
    // Would catch: a failure (or success) nobody hears because the dialog
    // that would have shown it was closed while the export ran, the toast
    // having been made silent on the assumption the dialog shows it.
    let settle!: () => void
    exportBag.mockImplementationOnce(() => new Promise((resolve, reject) => {
      settle = outcome === 'fails'
        ? () => reject(new ApiError(422, EXPORT_COLUMN_FAILURES_BODY, 'POST /api/bags/7/export failed (422)'))
        : () => resolve(BACKEND_EXPORT_RESPONSE)
    }))
    const { rerender } = renderDialog(Dialog)
    fireEvent.click(exportButton())
    await waitFor(() => expect(exportBag).toHaveBeenCalledTimes(1))
    // Close the dialog; the toast provider stays, as it does in the app.
    rerender(<ErrorToastProvider>{null}</ErrorToastProvider>)
    expect(screen.queryByRole('heading', { name: /^Export data$/i })).toBeNull()

    settle()
    const toast = await screen.findByRole('alert')
    expect(toast).toHaveAttribute('data-testid', 'toast')
    expect(toast.textContent).toBe(expected)
    expect(screen.getAllByRole('alert')).toHaveLength(1)
  })

  it('keeps a failed-columns error in the dialog, one column per line', async () => {
    // Would catch: export_bag's 422 (columns the format can't store) reaching
    // the user only as an 8-second toast with the column lines run together,
    // or as "[object Object]"; a stale "Exported to" line from the previous
    // export sitting next to the error; the error read out twice (dialog +
    // toast); the error left below the dialog's fold; and the error outliving
    // a retry that works.
    const scrollIntoView = vi.fn()
    Element.prototype.scrollIntoView = scrollIntoView  // jsdom has none
    exportBag
      .mockResolvedValueOnce(BACKEND_EXPORT_RESPONSE)
      .mockRejectedValueOnce(
        new ApiError(422, EXPORT_COLUMN_FAILURES_BODY, 'POST /api/bags/7/export failed (422)'),
      )
      .mockResolvedValueOnce(BACKEND_EXPORT_RESPONSE)
    renderDialog(Dialog)

    fireEvent.click(exportButton())
    expect(await within(dialogBox()).findByTestId('export-result')).toHaveTextContent('Exported to /data/exports/run_7')

    fireEvent.click(exportButton())
    const expected = `Export failed: ${EXPORT_COLUMN_FAILURES_MESSAGE}`
    const inDialog = await within(dialogBox()).findByTestId('export-failure')
    // textContent keeps the newlines the dialog's pre-wrap shows.
    expect(inDialog.textContent).toBe(expected)
    expect(inDialog.style.whiteSpace).toBe('pre-wrap')
    expect(within(dialogBox()).queryByTestId('export-result')).toBeNull()
    // Announced once, by the toast; the dialog's copy isn't a live region.
    expect(inDialog).not.toHaveAttribute('role')
    expect(inDialog).not.toHaveAttribute('aria-live')
    const announced = screen.getAllByRole('alert').filter(a => a.textContent === expected)
    expect(announced).toHaveLength(1)
    expect(announced[0]).toHaveAttribute('data-testid', 'toast')
    expect(document.body.textContent).not.toContain('[object Object]')
    expect(scrollIntoView).toHaveBeenCalledWith({ block: 'nearest' })
    expect(scrollIntoView.mock.contexts).toContain(inDialog)

    fireEvent.click(exportButton())
    expect(await within(dialogBox()).findByTestId('export-result')).toHaveTextContent('Exported to /data/exports/run_7')
    expect(within(dialogBox()).queryByTestId('export-failure')).toBeNull()
  })

  it('blocks a LeRobot export whose fps rounds below 1, then sends 1 for 0.5', async () => {
    renderDialog(Dialog)
    fireEvent.change(formatSelect(), { target: { value: 'lerobot' } })
    fireEvent.change(rateInput(), { target: { value: '0.4' } })

    expect(exportButton()).toBeDisabled()
    expect(rateInput()).toHaveAttribute('aria-invalid', 'true')
    expect(rateInput()).toHaveAccessibleDescription('LeRobot needs at least 1 fps.')
    expect(screen.queryByText(/Rounded to 0 fps/)).toBeNull()
    fireEvent.click(exportButton())
    expect(exportBag).not.toHaveBeenCalled()

    fireEvent.change(rateInput(), { target: { value: '0.5' } })
    expect(exportButton()).toBeEnabled()
    expect(rateInput()).not.toHaveAttribute('aria-invalid')
    fireEvent.click(exportButton())
    await waitFor(() => expect(exportBag).toHaveBeenCalledTimes(1))
    expect(exportBag.mock.calls[0][1].downsample_hz).toBe(1)
  })

  // Would catch: an export that aligns topics one way only, settings shown
  // where nothing uses them, and one that is sent though it's hidden.
  it('aligns with the method, tolerance and anchor of the form', async () => {
    renderDialog(Dialog, ['/a', '/b', '/c'])
    const sync = screen.getByLabelText('Synchronize topics before export')
    const settings = () => ['Anchor', 'Method', 'Tolerance (ms)'].map(name => screen.queryByLabelText(name) as HTMLInputElement)
    const sent = async () => {
      exportBag.mockClear()
      fireEvent.click(exportButton())
      await waitFor(() => expect(exportButton()).toBeEnabled())
      const { sync, sync_method, sync_tolerance_ms, sync_anchor } = exportBag.mock.lastCall![1]
      return [sync, sync_method, sync_tolerance_ms, sync_anchor]
    }
    expect(settings()).toEqual([null, null, null])
    expect(await sent()).toEqual([false, undefined, undefined, undefined])
    fireEvent.click(sync)
    // Left as they are, the tolerance and the anchor are the server's to pick.
    expect(await sent()).toEqual([true, 'nearest', undefined, undefined])
    let [anchor, method, tolerance] = settings()
    expect(tolerance.placeholder).toBe('50')
    fireEvent.change(method, { target: { value: 'sample_and_hold' } })
    expect(tolerance.placeholder).toBe('no limit')
    fireEvent.change(tolerance, { target: { value: '12.5' } })
    fireEvent.change(anchor, { target: { value: '/b' } })
    expect(await sent()).toEqual([true, 'sample_and_hold', 12.5, '/b'])
    fireEvent.change(tolerance, { target: { value: 'no limit' } })
    expect(await sent()).toEqual([true, 'sample_and_hold', 'no limit', '/b'])

    fireEvent.change(tolerance, { target: { value: '2O' } })
    expect(exportButton()).toBeDisabled()
    expect(tolerance).toHaveAccessibleDescription('The tolerance must be a number of milliseconds, 0 or more, or “no limit”.')
    // One topic, LeRobot or no sync: nothing to set, and what was typed doesn't count.
    for (const name of ['/b', '/c']) fireEvent.click(screen.getByLabelText(name))
    expect(settings()).toEqual([null, null, null])
    expect(dialogBox()).toHaveTextContent('Sync needs at least two topics.')
    expect(await sent()).toEqual([true, undefined, undefined, undefined])
    fireEvent.click(screen.getByLabelText('/c'))
    ;[anchor, method, tolerance] = settings()
    fireEvent.change(tolerance, { target: { value: '0' } })
    // /b isn't exported any more, so it can't be the anchor.
    expect(anchor.value).toBe('')
    expect(await sent()).toEqual([true, 'sample_and_hold', 0, undefined])
    fireEvent.change(tolerance, { target: { value: '-1' } })
    fireEvent.change(formatSelect(), { target: { value: 'lerobot' } })
    expect(settings()).toEqual([null, null, null])
    expect(await sent()).toEqual([undefined, undefined, undefined, undefined])
    fireEvent.change(formatSelect(), { target: { value: 'rlds' } })
    expect(exportButton()).toBeDisabled()
    fireEvent.click(sync)
    expect(await sent()).toEqual([false, undefined, undefined, undefined])
  })

  it('asks again whether to overwrite once a sync setting changes, and a preset sets them', async () => {
    vi.spyOn(api, 'listExportPresets').mockResolvedValue(exportPresetsFor('no-wheel'))
    renderDialog(Dialog)
    const presets = (await screen.findByRole('option', { name: /^training-tabular/ })).parentElement!
    fireEvent.click(screen.getByLabelText('Synchronize topics before export'))
    for (const [name, value] of [['Method', 'interpolate'], ['Tolerance (ms)', '5'], ['Anchor', '/joint_states']]) {
      exportBag.mockRejectedValueOnce(new ApiError(409, { detail: { kind: 'output_in_use', message: 'In use.' } }, ''))
      fireEvent.click(exportButton())
      await screen.findByRole('button', { name: 'Overwrite' })
      fireEvent.change(screen.getByLabelText(name), { target: { value } })
      expect(screen.queryByRole('button', { name: 'Overwrite' })).toBeNull()
    }
    fireEvent.change(presets, { target: { value: 'training-tabular' } })
    expect(['Method', 'Tolerance (ms)', 'Anchor'].map(name => (screen.getByLabelText(name) as HTMLInputElement).value))
      .toEqual(['nearest', '', ''])
  })

  it('keeps the rounding hint out of the fps field accessible name', () => {
    renderDialog(Dialog)
    fireEvent.change(formatSelect(), { target: { value: 'lerobot' } })
    fireEvent.change(rateInput(), { target: { value: '14.6' } })

    expect(rateInput()).toHaveAccessibleName(/^Frame rate \(fps(, default 30)?\)$/)
    expect(rateInput()).toHaveAccessibleDescription('Rounded to 15 fps.')
  })

  it('gives the fps field its normal border back after an error clears', () => {
    // Would catch: the classic dialog adding `borderColor` on top of the
    // `border` shorthand for the error state. Clearing the error makes React
    // remove `borderColor`, which also wipes the colour out of `border`, so
    // the field kept a browser-default border until it remounted.
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    renderDialog(Dialog)
    fireEvent.change(formatSelect(), { target: { value: 'lerobot' } })
    const normal = rateInput().style.borderTopColor

    fireEvent.change(rateInput(), { target: { value: '0.4' } })
    fireEvent.change(rateInput(), { target: { value: '14.6' } })

    expect(rateInput()).not.toHaveAttribute('aria-invalid')
    expect(rateInput().style.borderTopColor).toBe(normal)
    const styleWarnings = consoleError.mock.calls.filter(args =>
      String(args[0]).includes('a style property during rerender'))
    expect(styleWarnings).toEqual([])
  })
})

// /api/export-presets reports `unavailable_reason` per preset. Where the
// [all-exports] pip command can't install tensorflow (Python 3.14, Intel
// macOS on 3.13, Windows ARM64), the dialogs must say why rlds is off
// instead of offering that command as the fix.
describe.each(dialogs)('%s export dialog preset availability', (_name, Dialog) => {
  function mockEnv(env: ExportEnv) {
    vi.spyOn(api, 'listExportPresets').mockResolvedValue(exportPresetsFor(env))
    vi.spyOn(api, 'getCapabilities').mockResolvedValue(capabilitiesFor(env) as CapabilityMap)
  }

  async function presetOption(name: string): Promise<HTMLOptionElement> {
    const option = await screen.findByRole('option', { name: new RegExp(`^${name}\\b`) })
    return option as HTMLOptionElement
  }

  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
  })

  it('explains an rlds preset pip cannot fix and offers no install command', async () => {
    // Would catch: "1 preset unavailable — Zarr / RLDS extras not
    // installed." plus a copy block for the [all-exports] command, and an
    // "rlds (extras not installed)" option, on an interpreter where running
    // that command can't make RLDS work.
    mockEnv('no-wheel')
    renderDialog(Dialog)

    await waitFor(() => expect(document.body).toHaveTextContent(ALL_EXPORTS_NO_WHEEL_DESCRIPTION))
    expect(document.body).toHaveTextContent(RLDS_NO_WHEEL_REASON)
    const rlds = await presetOption('rlds')
    expect(rlds.disabled).toBe(true)
    expect(rlds).toHaveAttribute('title', RLDS_NO_WHEEL_REASON)
    expect(rlds.closest('select')).toHaveAccessibleDescription(`rlds: ${RLDS_NO_WHEEL_REASON}`)
    expect(document.body).not.toHaveTextContent('extras not installed')
    expect(document.body).not.toHaveTextContent('need the Zarr / RLDS extras')
    // Neither the copy block nor the <code> line holding the bare command.
    expect(screen.queryByText(ALL_EXPORTS_CMD)).toBeNull()
    expect(screen.queryByRole('button', { name: 'Copy' })).toBeNull()
  })

  it('keeps the pip command when it still unlocks Zarr, and says it will not fix rlds', async () => {
    // Would catch: hiding the command that does install Zarr, or letting
    // the banner promise it fixes rlds too.
    mockEnv('no-wheel-no-zarr')
    renderDialog(Dialog)

    expect(await screen.findByText(ALL_EXPORTS_CMD)).toBeInTheDocument()
    await waitFor(() => expect(document.body).toHaveTextContent(ALL_EXPORTS_NO_WHEEL_DESCRIPTION))
    expect(document.body).toHaveTextContent(RLDS_NO_WHEEL_REASON)
    expect((await presetOption('multimodal')).textContent).toBe('multimodal (extras not installed)')
    expect((await presetOption('rlds')).textContent).not.toContain('extras not installed')
  })

  it('leaves the plain missing-extra case alone: banner and pip command', async () => {
    // Would catch: the platform wording leaking into the case where the
    // extra just isn't installed yet and the pip command is the whole fix.
    mockEnv('tensorflow-missing')
    renderDialog(Dialog)

    expect(await screen.findByText(ALL_EXPORTS_CMD)).toBeInTheDocument()
    expect(document.body).toHaveTextContent(/1 preset (unavailable — Zarr \/ RLDS extras not installed|needs the Zarr \/ RLDS extras)\./)
    const rlds = await presetOption('rlds')
    expect(rlds.disabled).toBe(true)
    expect(rlds.textContent).toBe('rlds (extras not installed)')
    // The banner already covers it; no second copy of the reason.
    expect(document.body).not.toHaveTextContent(RLDS_NOT_INSTALLED_REASON)
    expect(document.body).not.toHaveTextContent('on this interpreter')
  })

  it("shows the extra's install note under its command", async () => {
    // Would catch: the notebook dialog dropping install_note, so a uv tool
    // user runs `uv pip install` and loses the extra at the next
    // `uv tool upgrade` without being told.
    const command = "uv pip install --python /home/me/.local/share/uv/tools/rosbag-resurrector/bin/python 'rosbag-resurrector[all-exports]'"
    // A MissingExtraError message ends with its note on a line of its own.
    const presets = exportPresetsFor('tensorflow-missing').map(p => p.unavailable_reason
      ? { ...p, unavailable_reason: p.unavailable_reason.replace(ALL_EXPORTS_CMD, `${command}\n${UV_TOOL_UPGRADE_NOTE}`) }
      : p)
    const caps = capabilitiesFor('tensorflow-missing')
    vi.spyOn(api, 'listExportPresets').mockResolvedValue(presets)
    vi.spyOn(api, 'getCapabilities').mockResolvedValue({
      ...caps,
      all_exports: { ...caps.all_exports, install_command: command, install_note: UV_TOOL_UPGRADE_NOTE },
    } as CapabilityMap)
    renderDialog(Dialog)

    const shown = await screen.findByText(command, { exact: true })
    const note = screen.getByText(UV_TOOL_UPGRADE_NOTE, { exact: true })
    expect(shown.compareDocumentPosition(note) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })
})
