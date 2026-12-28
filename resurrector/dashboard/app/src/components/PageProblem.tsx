// What a page shows in place of its content when there is none: a bag that
// can't be opened, an address that isn't a page, a page that failed to load.
// It says why and leads somewhere; a toast alone is gone after 8 seconds and
// left the page on "Loading..." for good.

import type { ReactNode } from 'react'
import { Link } from 'react-router-dom'

interface Props {
  title: string
  message?: string
  // The ways out. Default: a link to the Library.
  children?: ReactNode
  onRetry?: () => void
}

const button: React.CSSProperties = {
  padding: 'var(--space-2) var(--space-3)',
  background: 'var(--color-bg-elevated)',
  color: 'var(--color-text)',
  border: '1px solid var(--color-border)',
  borderRadius: 'var(--radius-md)',
  cursor: 'pointer',
  fontSize: 'var(--text-md)',
}

export default function PageProblem({ title, message, children, onRetry }: Props) {
  return (
    <div
      role="alert"
      style={{
        maxWidth: 640,
        margin: 'var(--space-6) auto',
        padding: 'var(--space-5)',
        background: 'var(--color-bg-card)',
        border: '1px solid var(--color-border)',
        borderRadius: 'var(--radius-lg)',
      }}
    >
      <h1 style={{ fontSize: 'var(--text-xl)', fontWeight: 600, marginBottom: 'var(--space-2)' }}>{title}</h1>
      {message && (
        <p style={{ color: 'var(--color-text-secondary)', fontSize: 'var(--text-md)', overflowWrap: 'anywhere' }}>
          {message}
        </p>
      )}
      <div style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 'var(--space-4)', marginTop: 'var(--space-4)', fontSize: 'var(--text-md)' }}>
        {onRetry && <button type="button" onClick={onRetry} style={button}>Try again</button>}
        {children ?? <Link to="/classic">Go to the Library</Link>}
      </div>
    </div>
  )
}
