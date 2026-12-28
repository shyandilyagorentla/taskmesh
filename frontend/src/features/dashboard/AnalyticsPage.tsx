import { useCallback } from 'react'
import { useAuth } from '../../auth/AuthContext'
import { PageHeading } from '../../components/Feedback'
import AnalyticsPanel from './AnalyticsPanel'

export default function AnalyticsPage() {
  const { state, signOut } = useAuth()

  const rejectSession = useCallback(() => {
    signOut('Administrator access is no longer available.')
  }, [signOut])

  if (
    state.status !== 'authenticated' ||
    state.session.user.role !== 'ADMIN'
  ) {
    return null
  }

  return (
    <>
      <PageHeading
        title="Analytics"
        description="Live execution, worker capacity and delivery metrics."
      />

      <AnalyticsPanel
        key={state.session.accessToken}
        accessToken={state.session.accessToken}
        onSessionRejected={rejectSession}
      />
    </>
  )
}
