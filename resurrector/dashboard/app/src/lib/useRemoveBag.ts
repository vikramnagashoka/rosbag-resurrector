import { api, Bag, bagLabel } from '../api'
import { runWithToast, useErrorToast } from '../ErrorToast'

// Takes a bag out of the library, after asking: its tags and notes are only
// in the index, so they can't be had back by scanning it again.
export function useRemoveBag(onRemoved: () => unknown): (bag: Bag) => Promise<void> {
  const toast = useErrorToast()
  return async bag => {
    const name = bagLabel(bag)
    if (!confirm(`Remove ${name} from the library? Its tags and notes are deleted too; its notebook comes back if you scan it again. No file is touched.`)) return
    const r = await runWithToast(toast, () => api.removeBag(bag.id), { errorPrefix: `Can't remove ${name}` })
    if (!r) return
    toast.push('info', `Removed ${name}`)
    await onRemoved()
  }
}
