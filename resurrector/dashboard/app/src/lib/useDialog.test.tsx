// A dialog by keyboard: focus in, Tab around, Escape out, focus back.

import React, { useState } from 'react'
import { afterEach, expect, it } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { useDialog } from './useDialog'

afterEach(cleanup)

function Box({ onClose, typing }: { onClose: () => void; typing?: boolean }) {
  const dialog = useDialog(onClose)
  return (
    <div {...dialog} aria-label="Export">
      <input aria-label="first" autoFocus={typing} />
      <button disabled>off</button>
      <button>last</button>
    </div>
  )
}

function Page({ typing }: { typing?: boolean }) {
  const [open, setOpen] = useState(false)
  return (
    <>
      <button onClick={() => setOpen(true)}>open</button>
      {open && <Box typing={typing} onClose={() => setOpen(false)} />}
    </>
  )
}

it('takes the focus, keeps Tab inside, closes on Escape and gives the focus back', () => {
  // Would catch: the export dialog staying open on Escape, and Tab walking
  // the page behind it.
  render(<Page />)
  const opener = screen.getByText('open')
  opener.focus()
  fireEvent.click(opener)
  const dialog = screen.getByRole('dialog', { name: 'Export' })
  expect(document.activeElement).toBe(dialog)

  screen.getByText('last').focus()
  fireEvent.keyDown(document.activeElement!, { key: 'Tab' })
  expect(document.activeElement).toBe(screen.getByLabelText('first'))
  fireEvent.keyDown(document.activeElement!, { key: 'Tab', shiftKey: true })
  expect(document.activeElement).toBe(screen.getByText('last'))

  fireEvent.keyDown(document.activeElement!, { key: 'Escape' })
  expect(screen.queryByRole('dialog')).toBeNull()
  expect(document.activeElement).toBe(opener)
})

it('gives the focus back from a dialog that opens on a field', () => {
  // Would catch: the bookmark dialog, whose note takes the focus first,
  // leaving the keyboard at the top of the page.
  render(<Page typing />)
  const opener = screen.getByText('open')
  opener.focus()
  fireEvent.click(opener)
  expect(document.activeElement).toBe(screen.getByLabelText('first'))
  fireEvent.keyDown(document.activeElement!, { key: 'Escape' })
  expect(document.activeElement).toBe(opener)
})
