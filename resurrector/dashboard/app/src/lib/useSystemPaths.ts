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

// The folder this install keeps its own files in; RESURRECTOR_HOME can move it.
export const useHome = () => useSystemPaths()?.resurrector_cache ?? '~/.resurrector'

export function joinPath(dir: string, name: string): string {
  // Server-supplied dir is always absolute (Path.resolve). Pick the
  // separator that's already in the dir so we don't break Windows
  // paths on Linux dashboards or vice versa.
  const sep = dir.includes('\\') && !dir.includes('/') ? '\\' : '/'
  return `${dir.replace(/[/\\]$/, '')}${sep}${name}`
}

// "./export" beside the dashboard, or the same name in a folder it may write
// when that one isn't allowed.
export function suggestedFolder(paths: SystemPaths | null, name: string): string {
  return `${(paths?.output_base ?? '.').replace(/[/\\]$/, '')}/${name}`
}
