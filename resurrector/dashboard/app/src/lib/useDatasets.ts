import { useEffect, useState } from 'react'
import { api, Dataset, isOutputInUse, type ExportLeftovers } from '../api'
import { exportedMessage } from '../components/ExportLeftovers'
import { runWithToast, useErrorToast } from '../ErrorToast'
import type { ExportProblem } from './useExport'

// What the two Datasets pages (classic and notebook) do; they differ in looks.

type FailedExport = ExportProblem & { name: string; version: string }

export function useDatasets() {
  const toast = useErrorToast()
  const [datasets, setDatasets] = useState<Dataset[]>([])
  const [selectedName, setSelectedName] = useState<string | null>(null)
  const [loadError, setLoadError] = useState<string | null>(null)
  const [exportPath, setExportPath] = useState('./datasets')
  const [exporting, setExporting] = useState(false)
  // Kept on the page, whichever dataset is selected: a failed-columns error
  // lists each column and what to do.
  const [failed, setFailed] = useState<FailedExport | null>(null)
  const [exported, setExported] = useState<({ output: string } & ExportLeftovers) | null>(null)

  async function refresh() {
    const r = await runWithToast(toast, () => api.listDatasets(), { onError: setLoadError })
    if (r) { setDatasets(r.datasets); setLoadError(null) }
  }
  // Nobody asked for this one, so it fails quietly.
  const refreshOnFocus = () => { api.listDatasets().then(r => setDatasets(r.datasets), () => {}) }

  // Versions are added in a terminal, so the list is read again when the
  // page is back in front, and when a dataset is picked.
  useEffect(() => {
    refresh()
    window.addEventListener('focus', refreshOnFocus)
    return () => window.removeEventListener('focus', refreshOnFocus)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  function select(name: string) {
    setSelectedName(name)
    refresh()
  }

  async function create(name: string, description: string): Promise<boolean> {
    const r = await runWithToast(toast, () => api.createDataset({ name, description }), { errorPrefix: 'Create dataset' })
    if (!r) return false
    toast.push('info', `Created "${name}"`)
    setSelectedName(name)
    refresh()
    return true
  }

  async function remove(name: string) {
    if (!confirm(`Delete dataset "${name}" and all its versions?`)) return
    if (!await runWithToast(toast, () => api.deleteDataset(name), { errorPrefix: 'Delete' })) return
    toast.push('info', `Deleted "${name}"`)
    setFailed(f => (f?.name === name ? null : f))
    refresh()
  }

  async function removeVersion(name: string, version: string) {
    if (!confirm(`Delete version ${version} of "${name}"?`)) return
    if (!await runWithToast(toast, () => api.deleteDatasetVersion(name, version))) return
    toast.push('info', `Deleted ${name}@${version}`)
    setFailed(f => (f?.name === name && f.version === version ? null : f))
    refresh()
  }

  async function exportVersion(name: string, version: string, overwrite = false) {
    setExporting(true)
    setFailed(null)
    setExported(null)
    const prefix = `Export of ${name}@${version} failed`
    const r = await runWithToast(toast, () => api.exportDatasetVersion(name, version, exportPath, overwrite), {
      errorPrefix: prefix,
      onError: (m, e) => setFailed({ name, version, message: `${prefix}: ${m}`, inUse: isOutputInUse(e) }),
    })
    if (r) {
      setExported(r)
      toast.push('info', exportedMessage(r.output, r))
    }
    setExporting(false)
  }

  return {
    datasets, loadError, select, create, remove, removeVersion, exportVersion, exporting, exported, failed,
    selected: datasets.find(d => d.name === selectedName) ?? null,
    exportPath,
    // Another folder: whether to overwrite the last one is no longer the question.
    setExportPath: (path: string) => { setExportPath(path); setFailed(f => (f?.inUse ? null : f)) },
    // Sends the export that was refused again, to replace what's there.
    overwrite: failed?.inUse ? () => exportVersion(failed.name, failed.version, true) : undefined,
  }
}
