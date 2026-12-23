// Copy, and say honestly whether it worked.
//
// navigator.clipboard is missing over plain http from another machine (it
// needs a secure context) and can refuse (permissions, an unfocused page).
// The old execCommand still works there. When neither does, this returns
// false, and the caller shows the text for the user to copy.

export async function copyText(text: string): Promise<boolean> {
  try {
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(text)
      return true
    }
  } catch {
    // Refused: try the old way.
  }
  return copyWithExecCommand(text)
}

function copyWithExecCommand(text: string): boolean {
  if (typeof document.execCommand !== 'function') return false
  const back = document.activeElement as HTMLElement | null
  const area = document.createElement('textarea')
  area.value = text
  area.setAttribute('readonly', '')
  area.setAttribute('aria-hidden', 'true')
  Object.assign(area.style, { position: 'fixed', top: '0', left: '0', width: '1px', height: '1px', opacity: '0' })
  // Inside an open dialog, so its focus trap doesn't take the focus back.
  ;(back?.closest('[role="dialog"]') ?? document.body).append(area)
  try {
    area.focus({ preventScroll: true })
    area.select()
    return document.execCommand('copy')
  } catch {
    return false
  } finally {
    area.remove()
    back?.focus({ preventScroll: true })
  }
}
