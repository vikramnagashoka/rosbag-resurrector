import { useEffect, useState } from 'react'
import { api, type SystemPaths } from '../api'

// The folders of the machine the dashboard runs on; null until they are known.
export function useSystemPaths(): SystemPaths | null {
  const [paths, setPaths] = useState<SystemPaths | null>(null)
  useEffect(() => {
    let live = true
    api.getSystemPaths()
      .then(p => { if (live) setPaths(p) })
      .catch(() => { /* the server still says which folders it may write */ })
    return () => { live = false }
  }, [])
  return paths
}

// "./export" beside the dashboard, or the same name in a folder it may write
// when that one isn't allowed.
export function suggestedFolder(paths: SystemPaths | null, name: string): string {
  return `${(paths?.output_base ?? '.').replace(/[/\\]$/, '')}/${name}`
}
