import { useState } from 'react'
import { fireEvent, render, screen } from '@testing-library/react'
import { expect, it, vi } from 'vitest'
import { NumberField } from './NumberField'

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
