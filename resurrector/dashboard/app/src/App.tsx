import React, { Suspense, useEffect } from 'react'
import { BrowserRouter, Navigate, Routes, Route, useLocation, useParams } from 'react-router-dom'
import Library from './pages/Library'
import Health from './pages/Health'
import Compare from './pages/Compare'
import Search from './pages/Search'
import Datasets from './pages/Datasets'
import Bridge from './pages/Bridge'
import Help from './pages/Help'
import NotFound from './pages/NotFound'
import ErrorBoundary from './components/ErrorBoundary'
import IndexRebuilt from './components/IndexRebuilt'
import NavBar from './components/NavBar'
import PageProblem from './components/PageProblem'
import { ErrorToastProvider } from './ErrorToast'

// Lazy-load Plotly-heavy pages — they pull in plotly.js-cartesian
// (~1MB gz) which we don't want charging every Library/Health visit.
const Explorer = React.lazy(() => import('./pages/Explorer'))
const CompareRuns = React.lazy(() => import('./pages/CompareRuns'))
// Notebook UI overhaul (v0.8) — now the DEFAULT surface at `/` (and `/n`).
// The classic dark pages moved behind `/classic/*`. Lazy so its scoped theme
// + Plotly cells don't load until visited.
const NotebookWorkspace = React.lazy(() => import('./notebook/NotebookWorkspace'))
// Notebook-native warm-themed workflow pages (ports of the classic
// Datasets + Bridge). Full-screen like the workspace, scoped `.nb` theme.
const railPages = {
  datasets: () => import('./notebook/pages/DatasetsPage'),
  bridge: () => import('./notebook/pages/BridgePage'),
  library: () => import('./notebook/pages/LibraryPage'),
  help: () => import('./notebook/pages/HelpPage'),
}
const DatasetsPage = React.lazy(railPages.datasets)
const BridgePage = React.lazy(railPages.bridge)
const LibraryPage = React.lazy(railPages.library)
const HelpPage = React.lazy(railPages.help)

const loadingStyle: React.CSSProperties = {
  color: 'var(--color-text-secondary)',
  padding: 'var(--space-5)',
}

// The classic page-per-feature layout (dark theme), now mounted under
// `/classic/*`. Child routes are RELATIVE to that mount point (v6 nested
// routing); classic links are absolute `/classic/...` (see NavBar + the
// bag-card links). The notebook workspace renders full-screen outside this.
function ClassicLayout() {
  return (
    <>
      <NavBar />
      <main style={{ padding: 'var(--space-5)', maxWidth: '1400px', margin: '0 auto' }}>
        <Routes>
          <Route path="" element={<Library />} />
          <Route path="bag/:id" element={<Explorer />} />
          <Route path="bag/:id/health" element={<Health />} />
          <Route path="compare" element={<Compare />} />
          <Route path="compare-runs" element={<CompareRuns />} />
          <Route path="search" element={<Search />} />
          <Route path="datasets" element={<Datasets />} />
          <Route path="bridge" element={<Bridge />} />
          <Route path="help" element={<Help />} />
          <Route path="library" element={<Navigate to="/classic" replace />} />
          <Route path="*" element={<NotFound />} />
        </Routes>
      </main>
    </>
  )
}

// Where the pages were before 0.8 moved them under /classic and /n, for old
// bookmarks and for addresses people guess.
const MOVED: Record<string, string> = {
  '/bag/:id': '/classic/bag/:id',
  '/bag/:id/health': '/classic/bag/:id/health',
  '/compare': '/classic/compare',
  '/compare-runs': '/classic/compare-runs',
  '/search': '/classic/search',
  '/library': '/n/library',
  '/datasets': '/n/datasets',
  '/bridge': '/n/bridge',
  '/help': '/n/help',
}

function Moved({ to }: { to: string }) {
  const { id } = useParams()
  const { search, hash } = useLocation()
  return <Navigate to={to.replace(':id', encodeURIComponent(id ?? '')) + search + hash} replace />
}

// Browsers word a script that didn't arrive differently.
const SCRIPT_FAILED = /dynamically imported module|importing a module script|error loading/i

// A page that fails, or whose script doesn't arrive because the dashboard
// stopped, says so. Without this the whole app went blank.
function Pages({ children }: { children: React.ReactNode }) {
  const { pathname } = useLocation()
  useEffect(() => {
    // The rail's pages are small: with their scripts already here, a stopped
    // dashboard still opens them, and they say that it stopped.
    const timer = setTimeout(() => Object.values(railPages).forEach(load => load().catch(() => {})), 1500)
    return () => clearTimeout(timer)
  }, [])
  return (
    <ErrorBoundary
      resetKey={pathname}
      fallback={error => (
        <PageProblem
          title="This page didn't load"
          message={SCRIPT_FAILED.test(error.message)
            ? 'The dashboard may have stopped, or been upgraded since you opened it. If it stopped, start it again with resurrector dashboard. Then reload this page.'
            : `${error.message}. Reload the page. If it happens again, please report it.`}
        >
          <button type="button" onClick={() => window.location.reload()}>Reload</button>
          <button type="button" onClick={() => window.history.back()}>Go back</button>
        </PageProblem>
      )}
    >
      <Suspense fallback={<div style={loadingStyle}>Loading…</div>}>{children}</Suspense>
    </ErrorBoundary>
  )
}

export default function App() {
  return (
    <ErrorToastProvider>
      <BrowserRouter>
        <IndexRebuilt />
        <Pages>
          <Routes>
            {/* Notebook workspace is the DEFAULT surface (at `/` and `/n`) +
                its warm-themed workflow pages — full-screen, no NavBar/main
                chrome. Static paths rank above the :notebookId param, so
                /n/datasets wins over /n/:id. */}
            <Route path="/" element={<NotebookWorkspace />} />
            <Route path="/n" element={<NotebookWorkspace />} />
            <Route path="/n/datasets" element={<DatasetsPage />} />
            <Route path="/n/bridge" element={<BridgePage />} />
            <Route path="/n/library" element={<LibraryPage />} />
            <Route path="/n/help" element={<HelpPage />} />
            <Route path="/n/:notebookId" element={<NotebookWorkspace />} />
            {/* The classic dark UI, namespaced behind /classic. */}
            <Route path="/classic/*" element={<ClassicLayout />} />
            {Object.entries(MOVED).map(([from, to]) => (
              <Route key={from} path={from} element={<Moved to={to} />} />
            ))}
            <Route path="*" element={<NotFound />} />
          </Routes>
        </Pages>
      </BrowserRouter>
    </ErrorToastProvider>
  )
}
