import React, { useRef, useState } from 'react'
import { api } from '../api'
import { runWithToast, useErrorToast } from '../ErrorToast'

// What an empty library offers besides scanning a folder: a bag of your own,
// or a made-up one to look around with.
export default function AddBag({ onAdded }: { onAdded: () => Promise<unknown> }) {
  const [busy, setBusy] = useState(false)
  const file = useRef<HTMLInputElement>(null)
  const toast = useErrorToast()

  async function add(what: string, get: () => Promise<unknown>) {
    setBusy(true)
    if (await runWithToast(toast, get, { errorPrefix: what })) await onAdded()
    setBusy(false)
  }

  return (
    <>
      <button className="nb-btn" disabled={busy} onClick={() => file.current?.click()}>Upload a bag</button>{' '}
      <button
        className="nb-btn" disabled={busy}
        onClick={() => add('Demo bag', () => api.generateDemoBag({ name: `demo_${Date.now()}`, duration_sec: 5 }))}
      >Make a demo bag</button>
      <input
        ref={file} type="file" accept=".mcap,.bag,.db3" hidden aria-label="Bag file to upload"
        onChange={e => {
          const picked = e.target.files?.[0]
          e.target.value = ''
          if (picked) add('Upload', () => api.uploadBag(picked))
        }}
      />
    </>
  )
}
