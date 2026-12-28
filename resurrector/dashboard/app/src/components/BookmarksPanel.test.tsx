// Deleting bookmarks by keyboard: one press, one bookmark.

import React, { useState } from 'react'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { api, type Annotation } from '../api'
import { ErrorToastProvider } from '../ErrorToast'
import BookmarksPanel from './BookmarksPanel'

afterEach(() => { cleanup(); vi.restoreAllMocks() })

const note = (id: number) => (
  { id, bag_id: 1, t_sec: id, in_recording: true, topic: '/ramp', text: `note ${id}` } as unknown as Annotation)

function Panel() {
  const [annotations, setAnnotations] = useState([note(1), note(2), note(3)])
  return (
    <ErrorToastProvider>
      <BookmarksPanel bagId={1} annotations={annotations} onAnnotationsChanged={setAnnotations} onAdd={() => {}} />
    </ErrorToastProvider>
  )
}
const remove = (id: number) => screen.getByRole('button', { name: `Delete bookmark note ${id}` })

it('leaves the focus where the same key deletes nothing more', async () => {
  // Would catch: Space to scroll the page after a click on ✕, or Enter held a
  // moment too long, deleting the next bookmark, and the one after it.
  const answers: (() => void)[] = []
  const del = vi.spyOn(api, 'deleteAnnotation').mockImplementation(id =>
    new Promise(done => { answers.push(() => done({ deleted: id })) }))
  render(<Panel />)
  remove(1).focus()
  fireEvent.click(remove(1))
  fireEvent.click(remove(1))
  expect(del).toHaveBeenCalledTimes(1)
  await act(async () => answers[0]())
  expect(document.activeElement!.tagName).toBe('DIV')
  expect(document.activeElement!.textContent).toContain('note 2')

  // Would catch: letters typed into the search box going nowhere, since the
  // answer to a delete took the focus.
  remove(3).focus()
  fireEvent.click(remove(3))
  const search = screen.getByLabelText('Search bookmarks')
  search.focus()
  await act(async () => answers[1]())
  expect(document.activeElement).toBe(search)

  remove(2).focus()
  fireEvent.click(remove(2))
  await act(async () => answers[2]())
  expect(screen.getByText(/No bookmarks yet/)).toBeTruthy()
  expect(document.activeElement!.className).toContain('explorer-bookmarks')
})

it('says a bookmark is not in this recording, and does not jump to it', () => {
  // Would catch: "t=-996.750s" for one made before the file was recorded
  // again, and a click on it that did nothing.
  const jump = vi.fn()
  render(<ErrorToastProvider>
    <BookmarksPanel bagId={1} annotations={[note(1), { ...note(2), t_sec: -996.75, in_recording: false }]}
      onJump={jump} onAnnotationsChanged={() => {}} onAdd={() => {}} />
  </ErrorToastProvider>)
  const old = screen.getByRole('button', { name: 'Not in this recording note 2 /ramp' })
  expect(old).toBeDisabled()
  expect(screen.queryByText(/996/)).toBeNull()
  expect(remove(2)).toBeEnabled()
  fireEvent.click(screen.getByText('note 1'))
  expect(jump).toHaveBeenCalledTimes(1)
})
