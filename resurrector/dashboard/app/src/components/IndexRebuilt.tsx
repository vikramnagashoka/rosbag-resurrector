import React, { useSyncExternalStore } from 'react'
import { useLocation } from 'react-router-dom'
import { indexRebuilt } from '../api'

// On every page, once the index it was opened on is gone: what the page shows
// is still what was read then, but nothing more can be read into it.
export default function IndexRebuilt() {
  const gone = useSyncExternalStore(indexRebuilt.subscribe, indexRebuilt.get)
  const { pathname } = useLocation()
  if (!gone) return null
  // A new page, so that nothing of the old index stays: a link would keep it.
  const library = pathname.startsWith('/classic') ? '/classic' : '/n/library'
  return (
    <div
      role="alert"
      style={{
        position: 'fixed', top: 12, left: '50%', transform: 'translateX(-50%)', zIndex: 200,
        width: 'min(620px, calc(100vw - 24px))', boxSizing: 'border-box', padding: '14px 18px',
        background: '#fff8e8', color: '#33301f', border: '1px solid #c79a3a', borderRadius: 10,
        boxShadow: '0 6px 24px rgba(0,0,0,0.25)', fontSize: 13.5, lineHeight: 1.5,
      }}
    >
      <strong>This page is out of date.</strong>{' '}
      The library’s index was built again, or another one opened, since you opened this page, and its bags have other
      numbers now. Nothing more can be read here. Open your bag from the Library: a notebook’s cells are kept with its bag.{' '}
      <a href={library} style={{ color: '#7a4a00', fontWeight: 600 }}>Open the Library</a>
    </div>
  )
}
