import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, expect, it } from 'vitest'
import Notes from './Notes'

afterEach(cleanup)

it('says each note once, and nothing without any', () => {
  // Would catch: the same "3 of 40 messages failed to decode" from each of a
  // cell's two requests, and an empty box above every plot.
  const { container, rerender } = render(<Notes />)
  expect(container).toBeEmptyDOMElement()
  rerender(<Notes notes={['3 of 40 messages failed to decode', 'other', '3 of 40 messages failed to decode']} />)
  expect(screen.getAllByRole('alert').map(n => n.textContent)).toEqual(['3 of 40 messages failed to decode', 'other'])
})
