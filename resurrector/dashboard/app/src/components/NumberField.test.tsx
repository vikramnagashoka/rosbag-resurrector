import { useState } from 'react'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { NumberField } from './NumberField'

afterEach(cleanup)

it('keeps what is typed, and gives only numbers', () => {
  // Would catch: -0.4 typed as an offset being sent as 0.4. A browser gives
  // '' for the minus sign alone, and the field became 0 there.
  const given = vi.fn()
  function Form() {
    const [value, setValue] = useState(0)
    return <>
      <NumberField aria-label="Offset" value={value} onValue={n => { given(n); setValue(n) }} />
      <button onClick={() => setValue(7)}>Seven</button>
    </>
  }
  render(<Form />)
  const field = screen.getByLabelText('Offset') as HTMLInputElement
  const type = (value: string) => fireEvent.change(field, { target: { value } })
  type('')
  expect([field.value, given.mock.calls]).toEqual(['', []])
  type('-0.4')
  type('-0.40')
  expect([field.value, given.mock.lastCall]).toEqual(['-0.40', [-0.4]])
  type('')
  fireEvent.blur(field)
  expect(field.value).toBe('-0.4')
  fireEvent.click(screen.getByText('Seven'))
  expect(field.value).toBe('7')
})

it('shows the number again when Enter is pressed in an empty field', () => {
  // Would catch: a dialog sent with Enter while its field shows nothing.
  render(<NumberField aria-label="Rate" value={30} onValue={() => {}} />)
  const field = screen.getByLabelText('Rate') as HTMLInputElement
  fireEvent.change(field, { target: { value: '' } })
  fireEvent.keyDown(field, { key: 'Enter' })
  expect(field.value).toBe('30')
})
