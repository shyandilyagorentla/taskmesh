import {
  Navigate,
  Outlet,
  useLocation,
  Link,
} from 'react-router-dom'

import { useAuth } from '../auth/AuthContext'
import { Loading, PageHeading } from '../components/Feedback'

export function RequireSession() {
  const { state } = useAuth()
  const location = useLocation()

  if (state.status === 'checking') {
    return <Loading message="Validating your session…" />
  }

  if (state.status !== 'authenticated') {
    return (
      <Navigate
        to="/login"
        replace
        state={{ from: location.pathname }}
      />
    )
  }

  return <Outlet />
}

export function AdminOnly() {
  const { state } = useAuth()

  if (
    state.status !== 'authenticated' ||
    state.session.user.role !== 'ADMIN'
  ) {
    return (
      <section className="tm-card">
        <PageHeading
          title="Access denied"
          description="This workspace requires administrator access."
        />
        <Link to="/" className="tm-link">
          Return to overview
        </Link>
      </section>
    )
  }

  return <Outlet />
}
