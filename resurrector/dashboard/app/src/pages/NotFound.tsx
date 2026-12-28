import { Link, useLocation } from 'react-router-dom'
import PageProblem from '../components/PageProblem'
import { useTitle } from '../lib/useTitle'

// An address no page has. Without it the app drew nothing at all.
export default function NotFound() {
  useTitle('Page not found')
  const { pathname } = useLocation()
  return (
    <PageProblem title="There's no page at this address" message={pathname}>
      <Link to="/">Notebook</Link>
      <Link to="/n/library">Library</Link>
      <Link to="/classic">Classic pages</Link>
      <Link to="/n/help">Help</Link>
    </PageProblem>
  )
}
