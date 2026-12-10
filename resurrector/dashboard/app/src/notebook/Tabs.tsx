import React, { useEffect, useId, useRef } from 'react'

// Shared tab strip (.nb-tabs) and its panel: the Transform cell's mode
// switch and the Help page's agent hosts. ARIA tabs pattern: one tab in the
// Tab order (roving tabindex), Left/Right move and wrap, Home/End jump, and
// moving selects. The strip scrolls sideways when it doesn't fit (narrow
// screens) and keeps the selected tab in view by moving only its own scroll
// position, never the page's.

export interface TabItem<T extends string> {
  id: T
  label: string
  // Optional 16 px icon before the label. Decorative: the label names the tab.
  icon?: string
}

export function Tabs<T extends string>({
  label, tabs, selected, onSelect, className, panelClassName, children,
}: {
  // Accessible name of the tab list.
  label: string
  tabs: TabItem<T>[]
  selected: T
  onSelect: (id: T) => void
  className?: string
  panelClassName?: string
  // The selected tab's panel.
  children: React.ReactNode
}) {
  const base = useId()
  const tabId = (id: string) => `${base}tab-${id}`
  const panelId = `${base}panel`
  const listRef = useRef<HTMLDivElement>(null)
  const tabRefs = useRef(new Map<T, HTMLButtonElement>())

  useEffect(() => {
    const list = listRef.current
    const tab = tabRefs.current.get(selected)
    if (!list || !tab || list.scrollWidth <= list.clientWidth) return
    const left = tab.offsetLeft - list.offsetLeft
    if (left < list.scrollLeft) list.scrollLeft = left
    else if (left + tab.offsetWidth > list.scrollLeft + list.clientWidth) {
      list.scrollLeft = left + tab.offsetWidth - list.clientWidth
    }
  }, [selected])

  function onKeyDown(e: React.KeyboardEvent) {
    const i = tabs.findIndex(t => t.id === selected)
    const next = e.key === 'ArrowRight' ? (i + 1) % tabs.length
      : e.key === 'ArrowLeft' ? (i - 1 + tabs.length) % tabs.length
        : e.key === 'Home' ? 0
          : e.key === 'End' ? tabs.length - 1
            : -1
    if (next < 0) return
    e.preventDefault()
    onSelect(tabs[next].id)
    tabRefs.current.get(tabs[next].id)?.focus()
  }

  return (
    <>
      <div
        ref={listRef}
        role="tablist"
        aria-label={label}
        className={['nb-tabs', className].filter(Boolean).join(' ')}
        onKeyDown={onKeyDown}
      >
        {tabs.map(t => {
          const on = t.id === selected
          return (
            <button
              key={t.id}
              ref={el => { if (el) tabRefs.current.set(t.id, el); else tabRefs.current.delete(t.id) }}
              type="button"
              role="tab"
              id={tabId(t.id)}
              aria-selected={on}
              aria-controls={panelId}
              tabIndex={on ? 0 : -1}
              className={`nb-tab${on ? ' active' : ''}`}
              onClick={() => onSelect(t.id)}
            >
              {t.icon && <img className="nb-tab-icon" src={t.icon} alt="" width={16} height={16} />}
              {t.label}
            </button>
          )
        })}
      </div>
      <div
        role="tabpanel"
        id={panelId}
        aria-labelledby={tabId(selected)}
        tabIndex={0}
        className={['nb-tabpanel', panelClassName].filter(Boolean).join(' ')}
      >
        {children}
      </div>
    </>
  )
}
