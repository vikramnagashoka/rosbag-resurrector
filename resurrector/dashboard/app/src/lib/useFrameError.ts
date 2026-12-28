import { useEffect, useState } from 'react'
import { send } from '../api'

// A camera frame's <img> only says that it failed. This asks the server why
// ("Frame 10 on '/cam_a' is damaged ...") and remembers which frame it was
// about, so one bad frame doesn't cover the ones after it.
export function useFrameError(src: string): { error: string | null; onError: () => void } {
  const [failed, setFailed] = useState<{ src: string; message: string } | null>(null)
  useEffect(() => setFailed(null), [src])

  function onError() {
    setFailed({ src, message: 'This frame couldn’t be loaded.' })
    send(src)
      .then(async r => {
        if (r.ok) return
        const detail = (await r.json())?.detail
        const message = typeof detail === 'string' ? detail : detail?.message
        if (message) setFailed(prev => (prev?.src === src ? { src, message } : prev))
      })
      .catch(() => { /* the first message stands */ })
  }
  return { error: failed?.src === src ? failed.message : null, onError }
}
