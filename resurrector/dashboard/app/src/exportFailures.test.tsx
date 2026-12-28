// A failed export (the failed-columns 422) on the surfaces outside the two
// export dialogs: the Explorer's trim popover and both Datasets pages, plus
// the toast they share. The API is stubbed at the module boundary; the
// components and the toast provider are real.

import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { api, ApiError, type Bag, type Dataset, type SystemPaths } from './api'
import { ErrorToastProvider, runWithToast, useErrorToast } from './ErrorToast'
import TrimExportPopover from './components/TrimExportPopover'
import ClassicDatasets from './pages/Datasets'
import NotebookDatasetsPage from './notebook/pages/DatasetsPage'
import {
  EXPORT_COLUMN_FAILURES_BODY, EXPORT_COLUMN_FAILURES_MESSAGE, LEFT_OUT, NOTHING_LEFT_OUT, PIXELS_NOTE,
} from './exportPresetFixtures'

const failure = (url: string) => new ApiError(422, EXPORT_COLUMN_FAILURES_BODY, `POST ${url} failed (422)`)

const inUse = () => new ApiError(
  409, { detail: { kind: 'output_in_use', message: '/data/x is there already. Choose another name, or overwrite it.' } }, '')

let scrollIntoView: Mock<(arg?: boolean | ScrollIntoViewOptions) => void>

beforeEach(() => {
  scrollIntoView = vi.fn<(arg?: boolean | ScrollIntoViewOptions) => void>()
  Element.prototype.scrollIntoView = scrollIntoView  // jsdom has none
})

afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  delete (Element.prototype as Partial<Element>).scrollIntoView
})

// The error is on screen once, with its line breaks, and announced once:
// by its toast, since the on-screen copy has no live role.
function expectShownOnce(inline: HTMLElement, text: string, toastText: string) {
  expect(inline.textContent).toBe(text)
  expect(inline.style.whiteSpace).toBe('pre-wrap')
  expect(inline).not.toHaveAttribute('role')
  expect(inline).not.toHaveAttribute('aria-live')
  const announced = screen.getAllByRole('alert').filter(a => a.textContent === text || a.textContent === toastText)
  expect(announced).toHaveLength(1)
  expect(announced[0]).toHaveAttribute('data-testid', 'toast')
  expect(announced[0].textContent).toBe(toastText)
  expect(document.body.textContent).not.toContain('[object Object]')
  expect(scrollIntoView.mock.contexts).toContain(inline)
}

describe('trim popover', () => {
  const TRIM_RESPONSE = {
    bag_id: 7, format: 'csv', start_sec: 0, end_sec: 1, output: '/data/exports/trim_1',
    ...NOTHING_LEFT_OUT,
  }

  function popover(): HTMLElement {
    return screen.getByRole('heading', { name: 'Trim & export' }).parentElement!
  }

  function renderPopover(topics = ['/joint_states'], checked = topics) {
    return render(
      <ErrorToastProvider>
        <TrimExportPopover
          bagId={7} startSec={0} endSec={1} availableTopics={topics} defaultTopics={checked} onClose={() => {}}
        />
      </ErrorToastProvider>,
    )
  }

  const exportButton = () => within(popover()).getByRole('button', { name: 'Export' })

  it('keeps a failed-columns error in the popover until an export works', async () => {
    // Would catch: the trim 422 reaching the user only as an 8-second toast
    // with its lines run together (v0.8.5's popover had no inline error),
    // the last success's "✓ path" line left next to the error, and the
    // error outliving a retry that works.
    const trim = vi.spyOn(api, 'trimRange')
      .mockResolvedValueOnce(TRIM_RESPONSE)
      .mockRejectedValueOnce(failure('/api/bags/7/trim'))
      .mockResolvedValueOnce(TRIM_RESPONSE)
    renderPopover()

    fireEvent.click(exportButton())
    expect(await within(popover()).findByText('✓ /data/exports/trim_1')).toBeInTheDocument()

    fireEvent.click(exportButton())
    const inline = await within(popover()).findByTestId('export-failure')
    expectShownOnce(
      inline,
      `Export failed: ${EXPORT_COLUMN_FAILURES_MESSAGE}`,
      `Trim export: ${EXPORT_COLUMN_FAILURES_MESSAGE}`,
    )
    expect(within(popover()).queryByText('✓ /data/exports/trim_1')).toBeNull()

    fireEvent.click(exportButton())
    expect(await within(popover()).findByText('✓ /data/exports/trim_1')).toBeInTheDocument()
    expect(within(popover()).queryByTestId('export-failure')).toBeNull()
    expect(trim).toHaveBeenCalledTimes(3)
  })

  it('suggests a folder the dashboard may write, and says which those are', async () => {
    // Would catch: RESURRECTOR_ALLOWED_ROOTS=/data/bags, and the popover
    // suggesting ./export/… (refused) under "allowed: $HOME, $TMP, dashboard cwd".
    vi.spyOn(api, 'getBag').mockResolvedValue({ id: 7, path: '/data/bags/run_7.mcap' } as Bag)
    vi.spyOn(api, 'getSystemPaths').mockResolvedValue(
      { output_base: '/data/bags', allowed_roots: ['/data/bags', '/mnt/more'] } as SystemPaths)
    renderPopover(['/imu/data'], ['/imu/data'])
    await waitFor(() => expect(within(popover()).getByLabelText(/^Output/))
      .toHaveValue('/data/bags/export/run_7/trim_0.00-1.00s.mcap'))
    expect(popover()).toHaveTextContent('allowed: /data/bags, /mnt/more')
  })

  it('names a file for one topic and a folder for several', async () => {
    // Would catch: ./trimmed.csv typed, and imu_data.csv written loose in
    // the folder around it, over a full export's file of that name; a label
    // saying "folder" for one file; run_1.5 losing its ".5"; and a second
    // window suggested under the first one's name.
    vi.spyOn(api, 'getBag').mockResolvedValue({ id: 7, path: '/data/tue/run_7.mcap', label: 'tue/run_7.mcap' } as Bag)
    const trim = vi.spyOn(api, 'trimRange').mockResolvedValue({ ...TRIM_RESPONSE, ...LEFT_OUT })
    renderPopover(['/joint_states', '/imu/data'], ['/imu/data'])
    const box = within(popover())
    const path = () => box.getByLabelText<HTMLInputElement>(/^Output/)
    const label = () => path().labels![0].textContent
    const format = (value: string) => fireEvent.change(box.getByLabelText('Format'), { target: { value } })

    await waitFor(() => expect(path().value).toBe('./export/tue_run_7/trim_0.00-1.00s.mcap'))
    expect(label()).toBe('Output file')
    format('csv')
    expect([label(), path().value]).toEqual(['Output file', './export/tue_run_7/imu_data_0.00-1.00s.csv'])
    fireEvent.click(box.getByRole('checkbox', { name: '/joint_states' }))
    expect([label(), path().value]).toEqual(
      ['Output folder (one file per topic)', './export/tue_run_7/trim_0.00-1.00s_csv'])
    // The same window in another format is another folder, not a refusal.
    format('parquet')
    expect(path().value).toBe('./export/tue_run_7/trim_0.00-1.00s_parquet')
    format('csv')

    // A path of the user's own keeps its name, and gets the right ending.
    fireEvent.change(path(), { target: { value: './run_1.5' } })
    fireEvent.click(box.getByRole('checkbox', { name: '/joint_states' }))
    expect(path().value).toBe('./run_1.5.csv')
    format('numpy')
    expect(path().value).toBe('./run_1.5.npz')
    fireEvent.change(path(), { target: { value: './clip.csv' } })
    fireEvent.blur(path())
    expect(path().value).toBe('./clip.npz')

    fireEvent.click(exportButton())
    expect(await box.findByTestId('export-leftovers')).toHaveTextContent(`/front: ${PIXELS_NOTE}`)
    expect(trim.mock.calls[0][1].output_path).toBe('./clip.npz')
  })

  it('says what is missing before it exports', async () => {
    // Would catch: "Enter an output folder." for an empty Output file, and an
    // offer to overwrite the folder typed there.
    vi.spyOn(api, 'getBag').mockResolvedValue({ id: 7, path: '/data/run_7.mcap', label: 'run_7.mcap' } as Bag)
    const trim = vi.spyOn(api, 'trimRange').mockResolvedValue(TRIM_RESPONSE)
    renderPopover(['/joint_states', '/imu/data'], ['/imu/data'])
    const box = within(popover())
    const type = (label: string | RegExp, value: string) => fireEvent.change(box.getByLabelText(label), { target: { value } })
    const status = () => { expect(exportButton()).toBeDisabled(); return box.getByRole('status').textContent }
    type('Output file', '')
    expect(status()).toBe('Enter a file name.')
    type('Output file', '~/outdir/')
    expect(status()).toBe('That’s a folder. Add a file name.')
    type('Format', 'csv')   // which takes a folder
    expect(exportButton()).toBeEnabled()
    fireEvent.click(box.getByRole('button', { name: 'None' }))
    expect(status()).toBe('Pick at least one topic.')
    fireEvent.click(box.getByRole('button', { name: 'All' }))
    expect(box.getAllByRole('checkbox', { name: /^\// }).map(c => (c as HTMLInputElement).checked)).toEqual([true, true])
    type('Start (sec)', '3')
    expect(status()).toBe('The end has to be after the start.')
    type('End (sec)', '4')
    fireEvent.click(exportButton())
    await waitFor(() => expect(trim.mock.calls[0][1].topics).toEqual(['/imu/data', '/joint_states'].sort().reverse()))
  })

  it('asks before it replaces a file, and drops the question when the form changes', async () => {
    // Would catch: no way on from "is there already" but another name; and
    // Overwrite pressed after the path changed replacing another file.
    const trim = vi.spyOn(api, 'trimRange').mockRejectedValue(inUse())
    renderPopover()
    fireEvent.click(exportButton())
    fireEvent.click(await screen.findByRole('button', { name: 'Overwrite' }))
    await waitFor(() => expect(trim.mock.calls.map(c => c[1].overwrite)).toEqual([false, true]))
    await screen.findByRole('button', { name: 'Overwrite' })
    fireEvent.change(within(popover()).getByLabelText('Output file'), { target: { value: './other.mcap' } })
    expect(screen.queryByRole('button', { name: 'Overwrite' })).toBeNull()

    // A failure that overwriting can't fix has no such button.
    trim.mockRejectedValue(failure('/api/bags/7/trim'))
    fireEvent.click(exportButton())
    await waitFor(() => expect(screen.getByTestId('export-failure')).toHaveTextContent('could not be written'))
    expect(screen.queryByRole('button', { name: 'Overwrite' })).toBeNull()
  })

  it('a late refusal to trim cannot offer to overwrite another file', async () => {
    let fail!: () => void
    vi.spyOn(api, 'trimRange').mockImplementationOnce(() => new Promise((_resolve, reject) => {
      fail = () => reject(inUse())
    }))
    renderPopover()
    fireEvent.click(exportButton())
    fireEvent.change(within(popover()).getByLabelText('Output file'), { target: { value: './other.mcap' } })
    fail()
    await screen.findByRole('alert')
    expect(screen.queryByRole('button', { name: 'Overwrite' })).toBeNull()
  })

  it('announces a failure once when the popover was closed before it', async () => {
    // Would catch: a trim that fails after its popover was closed (an
    // overlay click closes it mid-export) never being announced, because
    // the toast was silent on the assumption the popover shows the error.
    let fail!: () => void
    const trim = vi.spyOn(api, 'trimRange').mockImplementationOnce(
      () => new Promise((_resolve, reject) => { fail = () => reject(failure('/api/bags/7/trim')) }),
    )
    const { rerender } = renderPopover()
    fireEvent.click(exportButton())
    await waitFor(() => expect(trim).toHaveBeenCalledTimes(1))
    rerender(<ErrorToastProvider>{null}</ErrorToastProvider>)
    expect(screen.queryByRole('heading', { name: 'Trim & export' })).toBeNull()

    fail()
    const toast = await screen.findByRole('alert')
    expect(toast).toHaveAttribute('data-testid', 'toast')
    expect(toast.textContent).toBe(`Trim export: ${EXPORT_COLUMN_FAILURES_MESSAGE}`)
    expect(screen.getAllByRole('alert')).toHaveLength(1)
  })
})

const HOLDS = { bags: ['/data/run_1.mcap'], missing: [], changed: [], topics: null, sync: null, downsample_hz: null }
const DATASET: Dataset = {
  id: 1, name: 'pick-place', description: '', created_at: '', updated_at: '',
  versions: [
    { version: '1.0', created_at: '2026-10-08', export_format: 'csv', ...HOLDS },
    { version: '2.0', created_at: '2026-10-08', export_format: 'csv', ...HOLDS },
  ],
}
const OTHER: Dataset = {
  id: 2, name: 'stack-cups', description: '', created_at: '', updated_at: '',
  versions: [{ version: '1.0', created_at: '2026-10-08', export_format: 'csv', ...HOLDS }],
}
const ERROR_TEXT = `Export of pick-place@1.0 failed: ${EXPORT_COLUMN_FAILURES_MESSAGE}`

describe.each([
  ['classic', ClassicDatasets],
  ['notebook', NotebookDatasetsPage],
])('%s Datasets page', (_name, Page) => {
  function renderPage() {
    return render(
      <MemoryRouter>
        <ErrorToastProvider>
          <Page />
        </ErrorToastProvider>
      </MemoryRouter>,
    )
  }

  function versionRow(version: string): HTMLElement {
    return screen.getAllByRole('row').find(r => within(r).queryByText(version, { exact: true }))!
  }

  // Selects pick-place, has its 1.0 export fail, and returns the error block.
  async function failExport(): Promise<HTMLElement> {
    vi.spyOn(api, 'listDatasets').mockResolvedValue({ datasets: [DATASET, OTHER] })
    vi.spyOn(api, 'exportDatasetVersion')
      .mockRejectedValueOnce(failure('/api/datasets/pick-place/versions/1.0/export'))
      .mockResolvedValueOnce({ output: '/data/datasets/pick-place/1.0', ...NOTHING_LEFT_OUT })
    renderPage()
    fireEvent.click(await screen.findByText('pick-place'))
    fireEvent.click(within(versionRow('1.0')).getByRole('button', { name: /^Export/ }))
    return screen.findByTestId('export-failure')
  }

  it('keeps a failed-columns error on the page until an export works', async () => {
    // Would catch: the dataset-version export 422 reaching the user only as
    // an 8-second toast with its lines run together, a toast that doesn't
    // say which dataset and version failed, and the error outliving a retry
    // that works.
    const inline = await failExport()
    expectShownOnce(inline, ERROR_TEXT, ERROR_TEXT)

    fireEvent.click(within(versionRow('1.0')).getByRole('button', { name: /^Export/ }))
    expect(await screen.findByTestId('export-result')).toHaveTextContent('Exported to /data/datasets/pick-place/1.0')
    expect(screen.queryByTestId('export-failure')).toBeNull()
    expect(api.exportDatasetVersion).toHaveBeenCalledTimes(2)
  })

  it('keeps on the page where the files went and what they do not hold', async () => {
    // Would catch: both said only by a toast that's gone in seconds, and a
    // topic missing from some bags listed once per bag.
    vi.spyOn(api, 'listDatasets').mockResolvedValue({ datasets: [DATASET] })
    vi.spyOn(api, 'exportDatasetVersion').mockResolvedValue({
      output: '/data/datasets/pick-place/1.0',
      skipped_topics: [
        ...[1, 2, 3, 4].map(i => ({ topic: '/tf', reason: 'no messages', bag: `run_${i}.mcap` })),
        { topic: '/map', reason: 'no messages', bag: 'run_2.mcap' },
      ],
      fields_left_out: LEFT_OUT.fields_left_out,
    })
    renderPage()
    fireEvent.click(await screen.findByText('pick-place'))
    fireEvent.click(within(versionRow('1.0')).getByRole('button', { name: /^Export/ }))
    expect(await screen.findByTestId('export-result')).toHaveTextContent('Exported to /data/datasets/pick-place/1.0')
    const left = screen.getByTestId('export-leftovers')
    expect(left).toHaveTextContent('No messages, so no data: /tf in 4 bags; /map in run_2.mcap.')
    expect(left).toHaveTextContent(`/front: ${PIXELS_NOTE}`)
  })

  it('keeps on the page what the server said about a new version', async () => {
    // Would catch: a version whose export can only fail, added without a word.
    const NOTE = "/gizmo can't be decoded, so exporting this version fails until its definitions are loaded."
    vi.spyOn(api, 'listDatasets').mockResolvedValue({ datasets: [DATASET] })
    vi.spyOn(api, 'listBags').mockResolvedValue(
      [{ id: 1, path: '/data/run_1.mcap', topics: [{ name: '/imu', message_type: '', message_count: 1 }] }] as unknown as Bag[])
    vi.spyOn(api, 'getBagDecoders').mockResolvedValue({ undecodable: [], loaded_paths: [] })
    vi.spyOn(api, 'createDatasetVersion').mockResolvedValueOnce({ name: 'pick-place', version: '3.0', notes: [NOTE] })
      .mockResolvedValueOnce({ name: 'pick-place', version: '4.0', notes: [] })
    renderPage()
    fireEvent.click(await screen.findByText('pick-place'))
    for (const [version, noted] of [['3.0', true], ['4.0', false]] as const) {
      fireEvent.click(screen.getByRole('button', { name: 'New version' }))
      fireEvent.change(screen.getByLabelText('Version'), { target: { value: version } })
      fireEvent.click(await within(screen.getByRole('dialog')).findByText('run_1.mcap'))
      fireEvent.click(screen.getByRole('button', { name: 'Add version' }))
      await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
      expect(screen.queryByText(NOTE) !== null).toBe(noted)
    }
  })

  it('asks before it replaces another version, and does when told to', async () => {
    // Would catch: a 409 with no way on from the page.
    vi.spyOn(api, 'listDatasets').mockResolvedValue({ datasets: [DATASET] })
    const send = vi.spyOn(api, 'exportDatasetVersion').mockRejectedValueOnce(inUse())
      .mockResolvedValueOnce({ output: '/data/datasets/pick-place/1.0', ...NOTHING_LEFT_OUT })
    renderPage()
    fireEvent.click(await screen.findByText('pick-place'))
    fireEvent.click(within(versionRow('1.0')).getByRole('button', { name: /^Export/ }))
    fireEvent.click(await screen.findByRole('button', { name: 'Overwrite' }))
    expect(await screen.findByTestId('export-result')).toBeInTheDocument()
    expect(send.mock.calls).toEqual([
      ['pick-place', '1.0', './datasets', false], ['pick-place', '1.0', './datasets', true]])
  })

  it('a late refusal to write one folder cannot offer to overwrite another', async () => {
    vi.spyOn(api, 'listDatasets').mockResolvedValue({ datasets: [DATASET] })
    let fail!: () => void
    vi.spyOn(api, 'exportDatasetVersion').mockImplementationOnce(() => new Promise((_resolve, reject) => {
      fail = () => reject(inUse())
    }))
    renderPage()
    fireEvent.click(await screen.findByText('pick-place'))
    fireEvent.click(within(versionRow('1.0')).getByRole('button', { name: /^Export/ }))
    fireEvent.change(screen.getByDisplayValue('./datasets'), { target: { value: './other' } })
    fail()
    await screen.findByRole('alert')
    expect(screen.queryByRole('button', { name: 'Overwrite' })).toBeNull()
  })

  it('releases a pending suggestion and retires the old overwrite offer together on blur', async () => {
    vi.spyOn(api, 'listDatasets').mockResolvedValue({ datasets: [DATASET] })
    const send = vi.spyOn(api, 'exportDatasetVersion').mockRejectedValueOnce(inUse())
    let suggest!: (p: SystemPaths) => void
    const answer = new Promise<SystemPaths>(resolve => { suggest = resolve })
    vi.spyOn(api, 'getSystemPaths').mockReturnValue(answer)
    renderPage()
    fireEvent.click(await screen.findByText('pick-place'))
    fireEvent.click(within(versionRow('1.0')).getByRole('button', { name: /^Export/ }))
    const overwrite = await screen.findByRole('button', { name: 'Overwrite' })
    const field = screen.getByDisplayValue('./datasets')
    fireEvent.focus(field)
    await act(async () => {
      suggest({ output_base: '/data', allowed_roots: ['/data'] } as SystemPaths)
      await answer
    })
    expect(field).toHaveValue('./datasets')
    expect(overwrite).toBeInTheDocument()
    fireEvent.blur(field)
    expect(field).toHaveValue('/data/datasets')
    expect(screen.queryByRole('button', { name: 'Overwrite' })).toBeNull()
    expect(send.mock.calls).toEqual([['pick-place', '1.0', './datasets', false]])
  })

  it('suggests a folder the dashboard may write', async () => {
    vi.spyOn(api, 'listDatasets').mockResolvedValue({ datasets: [DATASET] })
    vi.spyOn(api, 'getSystemPaths').mockResolvedValue({ output_base: '/data/bags', allowed_roots: ['/data/bags'] } as SystemPaths)
    renderPage()
    fireEvent.click(await screen.findByText('pick-place'))
    expect(await screen.findByDisplayValue('/data/bags/datasets')).toBeInTheDocument()
  })

  it('shows a version added in a terminal when the page is back in front', async () => {
    // Would catch: "No versions yet" after the command the page gives ran.
    const list = vi.spyOn(api, 'listDatasets').mockResolvedValue({ datasets: [{ ...DATASET, versions: [] }] })
    renderPage()
    fireEvent.click(await screen.findByText('pick-place'))
    expect(await screen.findByText(/No versions yet/)).toBeInTheDocument()
    list.mockResolvedValue({ datasets: [DATASET] })
    fireEvent.focus(window)
    expect(await screen.findByRole('button', { name: 'Export pick-place 1.0' })).toBeInTheDocument()
  })

  it('has a button to open and one to delete each dataset', async () => {
    // Would catch: a card that only a mouse opens, a delete control inside
    // another button, or one called "✕".
    vi.spyOn(api, 'listDatasets').mockResolvedValue({ datasets: [DATASET, OTHER] })
    renderPage()
    const open = await screen.findByRole('button', { name: /^stack-cups/ })
    const remove = screen.getByRole('button', { name: 'Delete stack-cups' })
    expect(open.contains(remove)).toBe(false)
    fireEvent.click(open)
    expect(open).toHaveAttribute('aria-pressed', 'true')
    fireEvent.click(screen.getByRole('button', { name: 'New dataset' }))
    const dialog = screen.getByRole('dialog', { name: 'New dataset' })
    fireEvent.keyDown(dialog, { key: 'Escape' })
    expect(screen.queryByRole('dialog')).toBeNull()
  })

  it('keeps the error on screen when another dataset is selected', async () => {
    // Would catch: the error vanishing (and, with a silent toast, never
    // being announced) because the page only showed it under the dataset
    // that failed, while the user had moved on to another one.
    await failExport()
    fireEvent.click(screen.getByText('stack-cups'))
    expect(await screen.findByRole('heading', { name: 'stack-cups' })).toBeInTheDocument()
    expect(screen.getByTestId('export-failure').textContent).toBe(ERROR_TEXT)
  })

  it('drops the error when its version is deleted, not another one', async () => {
    // Would catch: "Export of pick-place@1.0 failed" staying on screen after
    // the user deleted 1.0 (the hint's next step is a new version in another
    // format, then deleting the failed one), or a delete of 2.0, or of
    // another dataset's 1.0 (version strings repeat across datasets),
    // clearing it.
    vi.spyOn(window, 'confirm').mockReturnValue(true)
    const deleteVersion = vi.spyOn(api, 'deleteDatasetVersion').mockImplementation(
      async (name, version) => ({ deleted: { name, version } }),
    )
    vi.spyOn(api, 'getDataset').mockImplementation(
      async name => (name === OTHER.name ? OTHER : DATASET),
    )
    await failExport()

    fireEvent.click(within(versionRow('2.0')).getByRole('button', { name: /^Delete/ }))
    expect(await screen.findByText('Deleted pick-place@2.0')).toBeInTheDocument()
    expect(screen.getByTestId('export-failure').textContent).toBe(ERROR_TEXT)

    fireEvent.click(screen.getByText('stack-cups'))
    expect(await screen.findByRole('heading', { name: 'stack-cups' })).toBeInTheDocument()
    fireEvent.click(within(versionRow('1.0')).getByRole('button', { name: /^Delete/ }))
    expect(await screen.findByText('Deleted stack-cups@1.0')).toBeInTheDocument()
    expect(screen.getByTestId('export-failure').textContent).toBe(ERROR_TEXT)

    fireEvent.click(screen.getByText('pick-place'))
    expect(await screen.findByRole('heading', { name: 'pick-place' })).toBeInTheDocument()
    fireEvent.click(within(versionRow('1.0')).getByRole('button', { name: /^Delete/ }))
    expect(await screen.findByText('Deleted pick-place@1.0')).toBeInTheDocument()
    expect(screen.queryByTestId('export-failure')).toBeNull()
    expect(deleteVersion).toHaveBeenCalledTimes(3)
  })

  it('drops the error when its dataset is deleted, not another one', async () => {
    // Would catch: the failed export of a dataset the user just deleted
    // staying on the page, or deleting an unrelated dataset clearing it.
    vi.spyOn(window, 'confirm').mockReturnValue(true)
    const deleteDataset = vi.spyOn(api, 'deleteDataset').mockImplementation(
      async name => ({ deleted: name }),
    )
    await failExport()
    const deleteButton = (name: string) => screen.getByRole('button', { name: `Delete ${name}` })

    fireEvent.click(deleteButton('stack-cups'))
    expect(await screen.findByText('Deleted "stack-cups"')).toBeInTheDocument()
    expect(screen.getByTestId('export-failure').textContent).toBe(ERROR_TEXT)

    fireEvent.click(deleteButton('pick-place'))
    expect(await screen.findByText('Deleted "pick-place"')).toBeInTheDocument()
    expect(screen.queryByTestId('export-failure')).toBeNull()
    expect(deleteDataset).toHaveBeenCalledTimes(2)
  })
})

describe('error toast', () => {
  function Pusher({ onError }: { onError?: (m: string) => void }) {
    const toast = useErrorToast()
    return (
      <button onClick={() => runWithToast(toast, () => Promise.reject(failure('/x')), {
        errorPrefix: 'Export', onError,
      })}>go</button>
    )
  }

  it('keeps a multi-line message on separate lines and announces it', async () => {
    // Would catch: the toast running a failed-columns message's lines
    // together (v0.8.5's toast had no white-space rule).
    render(<ErrorToastProvider><Pusher /></ErrorToastProvider>)
    fireEvent.click(screen.getByRole('button', { name: 'go' }))
    const toast = await screen.findByRole('alert')
    expect(toast).toHaveAttribute('data-testid', 'toast')
    expect(toast.textContent).toBe(`Export: ${EXPORT_COLUMN_FAILURES_MESSAGE}`)
    expect(toast.style.whiteSpace).toBe('pre-wrap')
  })

  it('still announces when the caller keeps its own copy', async () => {
    // Would catch: the toast going silent whenever the caller passes
    // onError. The caller's copy may never render (it unmounted, or shows
    // something else), so the toast is the one copy that's announced.
    const onError = vi.fn()
    render(<ErrorToastProvider><Pusher onError={onError} /></ErrorToastProvider>)
    fireEvent.click(screen.getByRole('button', { name: 'go' }))
    const toast = await screen.findByRole('alert')
    expect(toast).toHaveAttribute('data-testid', 'toast')
    expect(toast.textContent).toBe(`Export: ${EXPORT_COLUMN_FAILURES_MESSAGE}`)
    expect(onError).toHaveBeenCalledWith(EXPORT_COLUMN_FAILURES_MESSAGE, expect.any(ApiError))
  })
})
