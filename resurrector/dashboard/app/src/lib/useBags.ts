import { useEffect, useRef, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { api, Bag } from '../api'
import { useLoad } from './useLoad'
import { useOnReturn } from './useOnReturn'

// The library's bags. Read again when the page is back in front: a scan in a
// terminal adds some.
export function useBags() {
  const loaded = useLoad(() => api.listBags(), [])
  useOnReturn(loaded.refresh)
  return loaded
}

// What the two Library pages (classic and notebook) list. The search is in the
// address, so Back from a bag shows what it found again.
export function useLibrary() {
  const [params, setParams] = useSearchParams()
  const asked = (params.get('search') ?? '').trim()
  const { data, problem, answered, refresh } = useLoad(
    async () => ({ search: asked, bags: await api.listBags(asked ? { search: asked } : undefined) }), [asked])
  useOnReturn(refresh)
  const [search, setSearch] = useState(asked)   // as typed
  useEffect(() => setSearch(asked), [asked])
  // The last list stays until the next one, and beside a search that can't be read.
  const last = useRef<{ search: string; bags: Bag[] }>({ search: '', bags: [] })
  if (data) last.current = data
  const { bags, search: searched } = last.current

  function find(query: string) {
    const next = query.trim()
    if (next === asked) refresh()
    else setParams(next ? { search: next } : {})
  }
  return {
    bags,
    searched,          // what found them
    asked: !!asked,    // for a part of the library, found or not
    loading: !data && !problem,
    problem: problem && (bags.length || (asked && answered) ? problem : `Couldn’t read the library. ${problem}`),
    search, setSearch, refresh,
    find: () => find(search),
    showAll: () => { setSearch(''); find('') },   // new bags are among them
  }
}
