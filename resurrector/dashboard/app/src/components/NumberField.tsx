import React, { useEffect, useState } from 'react'
import { typedNumber } from '../notebook/types'

type Props = Omit<React.InputHTMLAttributes<HTMLInputElement>, 'value' | 'onChange' | 'type'> & {
  value: number
  onValue: (value: number) => void
}

// A number field that keeps the text as it's typed: a minus sign or an empty
// field isn't 0 yet. onValue gets each number; leaving the field shows the
// last one again.
export function NumberField({ value, onValue, ...input }: Props) {
  const [text, setText] = useState(String(value))
  useEffect(() => { setText(t => (typedNumber(t) === value ? t : String(value))) }, [value])
  return (
    <input
      {...input}
      type="number"
      value={text}
      onChange={e => {
        setText(e.target.value)
        const n = typedNumber(e.target.value)
        if (n !== null) onValue(n)
      }}
      onBlur={() => setText(t => (typedNumber(t) === null ? String(value) : t))}
      onKeyDown={e => { if (e.key === 'Enter' && typedNumber(text) === null) setText(String(value)) }}
    />
  )
}
