import { type ChangeEvent, useEffect, useMemo, useState } from 'react'
import { api, bagLabel, Bag, isOutputInUse, type ExportLeftovers } from '../api'
import { exportedMessage } from '../components/ExportLeftovers'
import { runWithToast, useErrorToast } from '../ErrorToast'
import { suggestedFolder, useSystemPaths } from './useSystemPaths'

// Why an export didn't run. `inUse`: it would replace files that are there,
// and the same request with overwrite goes ahead.
export interface ExportProblem {
  message: string
  inUse: boolean
}

// An overwrite offer belongs to the form that sent the request. Its refusal
// may arrive after the user changed the folder, topics or sync settings.
export function useExportProblem<T extends ExportProblem>(form: unknown[]) {
  // eslint-disable-next-line react-hooks/exhaustive-deps
  const target = useMemo(() => form, form)
  const [last, setLast] = useState<{ target: unknown[]; problem: T } | null>(null)
  const problem = last?.problem.inUse && last.target !== target ? null : last?.problem ?? null
  const fail = (problem: T) => setLast({ target, problem })
  const clear = (matches: (p: T) => boolean = () => true) =>
    setLast(p => p && matches(p.problem) ? null : p)
  return { problem, fail, clear }
}

// One export form's run: the request, the toast, and what stays on screen.
// `form` is what the request is built from. Once it changes, the question
// whether to overwrite is about something else, so it goes away.
export function useExport<R extends ExportLeftovers>(
  send: (overwrite: boolean) => Promise<R>,
  { outputOf, errorPrefix, form }: { outputOf: (r: R) => string; errorPrefix: string; form: unknown[] },
) {
  const toast = useErrorToast()
  const [exporting, setExporting] = useState(false)
  const [result, setResult] = useState<R | null>(null)
  const { problem, fail, clear } = useExportProblem(form)

  async function run(overwrite = false): Promise<R | null> {
    setExporting(true)
    setResult(null)
    clear()
    const r = await runWithToast(toast, () => send(overwrite), {
      errorPrefix,
      // Kept on screen too (ExportFailure): a failed-columns error lists each
      // column and what to do.
      onError: (message, e) => fail({ message, inUse: isOutputInUse(e) }),
    })
    if (r) {
      setResult(r)
      toast.push('info', exportedMessage(outputOf(r), r))
    }
    setExporting(false)
    return r
  }

  return { run, exporting, result, problem }
}

// The topics ticked in an export form, of those the bag has now: its file can
// be another one by the time Export is pressed. Null ticks them all.
export function useTicked(available: string[]) {
  const [picked, setPicked] = useState<string[] | null>(null)
  const ticked = picked?.filter(t => available.includes(t)) ?? available
  const toggle = (topic: string) => setPicked(
    ticked.includes(topic) ? ticked.filter(t => t !== topic) : [...ticked, topic])
  return { ticked, tick: setPicked, toggle }
}

// "run_1" for run_1.mcap, "tuesday_run_1" for one of two run_1.mcap.
export function exportName(bag: Pick<Bag, 'path' | 'label'>): string {
  return bagLabel(bag).replace(/\.(mcap|bag|db3)(?= |$)/i, '').replace(/[/\\]/g, '_')
}

// A folder per bag: in one shared ./export, a second bag's joint_states file
// took the place of the first one's.
export function useExportFolder(bagId: number): string {
  const paths = useSystemPaths()
  const [folder, setFolder] = useState('export')
  useEffect(() => {
    let live = true
    api.getBag(bagId)
      .then(bag => { if (live) setFolder(`export/${exportName(bag)}`) })
      .catch(() => { /* the server still asks before it replaces another bag's files */ })
    return () => { live = false }
  }, [bagId])
  return suggestedFolder(paths, folder)
}

// A suggestion can arrive between selecting the text and replacing it.
// Hold the value steady during editing. On blur, keep any explicit edit.
export function useExportDirectory(bagId: number) {
  const suggestion = useExportFolder(bagId)
  const [focused, setFocused] = useState<string | null>(null)
  const [typed, setTyped] = useState<string | null>(null)
  return {
    value: typed ?? focused ?? suggestion,
    onFocus: () => setFocused(suggestion),
    onBlur: () => setFocused(null),
    onChange: (e: ChangeEvent<HTMLInputElement>) => setTyped(e.currentTarget.value),
  }
}
