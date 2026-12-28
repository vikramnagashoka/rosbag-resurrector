// Copy over plain http from another machine: navigator.clipboard is missing.

import { afterEach, expect, it, vi } from 'vitest'
import { copyText } from './copyText'

const setClipboard = (value: unknown) =>
  Object.defineProperty(navigator, 'clipboard', { value, configurable: true })
const setExecCommand = (fn: unknown) =>
  Object.defineProperty(document, 'execCommand', { value: fn, configurable: true })

afterEach(() => { setClipboard(undefined); setExecCommand(undefined) })

it('uses the clipboard where there is one', async () => {
  const writeText = vi.fn(async () => {})
  setClipboard({ writeText })
  expect(await copyText('hello')).toBe(true)
  expect(writeText).toHaveBeenCalledWith('hello')
})

it('falls back to a selection when the clipboard is missing or refuses', async () => {
  // Would catch: "Cannot read properties of undefined (reading 'writeText')".
  let selected = ''
  setExecCommand(() => { selected = (document.activeElement as HTMLTextAreaElement).value; return true })
  expect(await copyText('one')).toBe(true)
  expect(selected).toBe('one')
  setClipboard({ writeText: async () => { throw new DOMException('denied') } })
  expect(await copyText('two')).toBe(true)
  expect(selected).toBe('two')
  expect(document.querySelector('textarea')).toBeNull()
})

it('says so when nothing was copied', async () => {
  // Would catch: "Copied" on a button that copied nothing.
  expect(await copyText('x')).toBe(false)
  setExecCommand(() => false)
  expect(await copyText('x')).toBe(false)
})
