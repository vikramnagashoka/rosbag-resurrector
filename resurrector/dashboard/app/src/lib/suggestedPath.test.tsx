import { afterEach, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { MemoryRouter } from 'react-router-dom'
import { api, type Bag, type Dataset, type SystemPaths } from '../api'
import { ErrorToastProvider } from '../ErrorToast'
import ClassicExportDialog from '../components/ExportDialog'
import TrimExportPopover from '../components/TrimExportPopover'
import NotebookExportDialog from '../notebook/ExportDialog'
import NotebookDatasets from '../notebook/pages/DatasetsPage'
import ClassicDatasets from '../pages/Datasets'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

const form = { bagId: 7, availableTopics: ['/imu'], onClose: () => {} }
const FIELDS: [string, ReactNode, string][] = [
  ['classic export', <ClassicExportDialog {...form} imageTopics={[]} />, '/data/export/run_7'],
  ['notebook export', <NotebookExportDialog {...form} imageTopics={[]} />, '/data/export/run_7'],
  ['trim', <TrimExportPopover {...form} startSec={0} endSec={1} defaultTopics={['/imu']} />, '/data/export/run_7/trim_0.00-1.00s.mcap'],
  ['classic datasets', <ClassicDatasets />, '/data/datasets'],
  ['notebook datasets', <NotebookDatasets />, '/data/datasets'],
]

it.each(FIELDS)('%s: a suggested path that arrives late waits until the field is left', async (_name, page, late) => {
  // Would catch: all of the path selected, another suggestion in its place,
  // and what was typed over the first one behind the second.
  let answer = () => {}
  const answered = new Promise<void>(resolve => { answer = resolve })
  vi.spyOn(api, 'getBag').mockImplementation(() => answered.then(() => ({ id: 7, path: '/data/run_7.mcap' }) as Bag))
  vi.spyOn(api, 'getSystemPaths').mockImplementation(
    () => answered.then(() => ({ output_base: '/data', allowed_roots: ['/data'] }) as SystemPaths))
  vi.spyOn(api, 'listBags').mockResolvedValue([])
  vi.spyOn(api, 'listDatasets').mockResolvedValue({ datasets: [{ name: 'd', description: '', versions: [] } as unknown as Dataset] })
  render(<MemoryRouter initialEntries={['/?dataset=d']}><ErrorToastProvider>{page}</ErrorToastProvider></MemoryRouter>)
  const field = await screen.findByRole<HTMLInputElement>('textbox', { name: /^(Output|Export output)/ })
  const first = field.value
  expect(first).toMatch(/^\.\//)
  fireEvent.focus(field)
  await act(async () => { answer(); await answered })
  await act(async () => {})
  expect(field).toHaveValue(first)
  fireEvent.blur(field)
  await waitFor(() => expect(field).toHaveValue(late))
  fireEvent.focus(field)
  fireEvent.change(field, { target: { value: '/data/mine' } })
  fireEvent.blur(field)
  expect(field.value).toMatch(/^\/data\/mine/)
})
