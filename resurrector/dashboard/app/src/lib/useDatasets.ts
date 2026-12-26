import { useEffect, useState } from 'react'
import { api, Bag, Dataset, isOutputInUse, NewDatasetVersion, type ExportLeftovers } from '../api'
import { exportedMessage } from '../components/ExportLeftovers'
import { runWithToast, useErrorToast } from '../ErrorToast'
import type { ExportProblem } from './useExport'
import { suggestedFolder, useSystemPaths } from './useSystemPaths'

// What the two Datasets pages (classic and notebook) do; they differ in looks.

type FailedExport = ExportProblem & { name: string; version: string }

export function useDatasets() {
  const toast = useErrorToast()
  const [datasets, setDatasets] = useState<Dataset[]>([])
  const [bags, setBags] = useState<Bag[]>([])   // to name a version's bags as the Library does
  const [selectedName, setSelectedName] = useState<string | null>(null)
  const [loadError, setLoadError] = useState<string | null>(null)
  const paths = useSystemPaths()
  // Null until it's edited.
  const [typedPath, setTypedPath] = useState<string | null>(null)
  const exportPath = typedPath ?? suggestedFolder(paths, 'datasets')
  const [exporting, setExporting] = useState(false)
  // Kept on the page, whichever dataset is selected: a failed-columns error
  // lists each column and what to do.
  const [failed, setFailed] = useState<FailedExport | null>(null)
  const [exported, setExported] = useState<({ output: string } & ExportLeftovers) | null>(null)

  async function refresh() {
    try {
      setDatasets((await api.listDatasets()).datasets)
      setLoadError(null)
    } catch (e) {
      setLoadError(e instanceof Error ? e.message : String(e))
    }
  }
  // Nobody asked for this one, so it fails quietly.
  const refreshOnFocus = () => { api.listDatasets().then(r => setDatasets(r.datasets), () => {}) }

  // Versions can be added in a terminal too, so the list is read again when the
  // page is back in front, and when a dataset is picked.
  useEffect(() => {
    refresh()
    api.listBags().then(setBags, () => {})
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

  // Why it wasn't added, for the form to show; null when it was.
  async function addVersion(name: string, body: NewDatasetVersion): Promise<string | null> {
    try {
      await api.createDatasetVersion(name, body)
    } catch (e) {
      return e instanceof Error ? e.message : String(e)
    }
    toast.push('info', `Added ${name}@${body.version}`)
    refresh()
    return null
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
    datasets, bags, loadError, select, create, addVersion, remove, removeVersion, exportVersion, exporting, exported, failed,
    selected: datasets.find(d => d.name === selectedName) ?? null,
    exportPath,
    // Another folder: whether to overwrite the last one is no longer the question.
    setExportPath: (path: string) => { setTypedPath(path); setFailed(f => (f?.inUse ? null : f)) },
    // Sends the export that was refused again, to replace what's there.
    overwrite: failed?.inUse ? () => exportVersion(failed.name, failed.version, true) : undefined,
  }
}
