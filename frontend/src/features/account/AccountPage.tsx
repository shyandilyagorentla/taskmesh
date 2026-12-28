import { useAuth } from '../../auth/AuthContext'
import { PageHeading } from '../../components/Feedback'

export default function AccountPage() {
  const { state } = useAuth()

  if (state.status !== 'authenticated') return null

  const user = state.session.user

  return (
    <>
      <PageHeading
        title="My account"
        description="Your identity and current workspace permissions."
      />

      <section className="tm-card">
        <dl className="tm-account-grid">
          <div>
            <dt>Full name</dt>
            <dd>{user.fullName}</dd>
          </div>

          <div>
            <dt>Email address</dt>
            <dd>{user.email}</dd>
          </div>

          <div>
            <dt>Account role</dt>
            <dd>{user.role}</dd>
          </div>

          <div>
            <dt>Account status</dt>
            <dd>{user.enabled ? 'Enabled' : 'Disabled'}</dd>
          </div>

          <div>
            <dt>Session expires</dt>
            <dd>
              {new Date(
                state.session.expiresAt,
              ).toLocaleString()}
            </dd>
          </div>
        </dl>
      </section>
    </>
  )
}
