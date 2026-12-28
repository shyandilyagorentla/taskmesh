import { useState } from 'react'
import type { FormEvent } from 'react'
import {
  Link,
  Navigate,
  useLocation,
  useNavigate,
} from 'react-router-dom'
import { Network, ShieldCheck, Activity, Layers3 } from 'lucide-react'

import { useAuth } from './AuthContext'
import { registerRequest } from './authApi'
import { apiErrorMessage } from '../api/errors'
import { Alert, Loading } from '../components/Feedback'
import ThemeToggle from '../theme/ThemeToggle'
import type { Theme } from '../theme/theme'

type Props = {
  kind: 'login' | 'register'
  theme: Theme
  toggle: () => void
}

export default function AuthPage({
  kind,
  theme,
  toggle,
}: Props) {
  const auth = useAuth()
  const location = useLocation()
  const navigate = useNavigate()

  const registering = kind === 'register'

  const [fullName, setFullName] = useState('')
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [confirmPassword, setConfirmPassword] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')

  if (auth.state.status === 'checking') {
    return <Loading message="Validating your session…" />
  }

  if (auth.state.status === 'authenticated') {
    const from = location.state?.from

    return (
      <Navigate
        replace
        to={typeof from === 'string' &&
          /^\/(?:analytics|account|jobs(?:\/(?:new|[1-9][0-9]*(?:\/(?:executions|schedules|dependencies))?))?|schedules|executions(?:\/[0-9a-fA-F-]{36})?|workflows(?:\/[0-9a-fA-F-]{36})?|workers(?:\/[A-Za-z0-9][A-Za-z0-9._-]{0,99})?|dead-letters(?:\/[0-9a-fA-F-]{36})?|audit-logs(?:\/[0-9a-fA-F-]{36})?|users(?:\/[1-9][0-9]*)?)$/.test(from)
          ? from
          : '/'}
      />
    )
  }

  const sessionMessage = auth.state.message

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()

    if (busy) return

    setError('')

    if (!email.trim() || !password) {
      setError('Enter your email and password.')
      return
    }

    if (
      new TextEncoder().encode(password).length > 72 ||
      password.includes('\0')
    ) {
      setError('Password must not exceed 72 UTF-8 bytes or contain a null character.')
      return
    }

    if (registering) {
      if (fullName.trim().length < 2 || password.length < 12) {
        setError('Enter your name and a password of at least 12 characters.')
        return
      }

      if (password !== confirmPassword) {
        setError('Passwords do not match.')
        return
      }
    }

    setBusy(true)

    try {
      if (registering) {
        await registerRequest(fullName, email, password)

        navigate('/login', {
          replace: true,
          state: { registered: true },
        })
      } else {
        await auth.signIn(email, password)
      }
    } catch (failure) {
      setError(apiErrorMessage(failure))
    } finally {
      setBusy(false)
      setPassword('')
      setConfirmPassword('')
    }
  }

  return (
    <div className="tm-auth-layout">
      <section className="tm-auth-brand">
        <div className="tm-brand">
          <span className="tm-logo">
            <Network size={24} aria-hidden="true" />
          </span>
          <span>TaskMesh</span>
        </div>

        <div className="tm-auth-intro">
          <p className="tm-eyebrow">Distributed execution</p>
          <h2>Reliable orchestration. Complete visibility.</h2>
          <p>
            Manage distributed jobs, monitor execution lifecycles,
            and coordinate workers from one control plane.
          </p>

          <div className="tm-feature">
            <Layers3 size={20} />
            Durable job scheduling
          </div>

          <div className="tm-feature">
            <Activity size={20} />
            Real-time operational monitoring
          </div>

          <div className="tm-feature">
            <ShieldCheck size={20} />
            Role-based security
          </div>
        </div>

        <p className="tm-muted">TaskMesh · Management workspace</p>
      </section>

      <section className="tm-auth-main">
        <div className="tm-auth-toolbar">
          <ThemeToggle theme={theme} toggle={toggle} />
        </div>

        <form className="tm-auth-form" onSubmit={submit}>
          <p className="tm-eyebrow">
            {registering ? 'New account' : 'Secure workspace'}
          </p>

          <h1>
            {registering ? 'Create your account' : 'Welcome back'}
          </h1>

          <p className="tm-muted">
            {registering
              ? 'New accounts receive read-only viewer access.'
              : 'Sign in to manage your TaskMesh workspace.'}
          </p>

          {location.state?.registered === true && (
            <p role="status" className="tm-notice">
              Account created. Sign in to continue.
            </p>
          )}

          {sessionMessage && <Alert>{sessionMessage}</Alert>}
          {error && <Alert>{error}</Alert>}

          {registering && (
            <label className="tm-field">
              Full name
              <input
                value={fullName}
                onChange={e => setFullName(e.target.value)}
                minLength={2}
                maxLength={150}
                autoComplete="name"
                required
                disabled={busy}
              />
            </label>
          )}

          <label className="tm-field">
            Email address
            <input
              type="email"
              value={email}
              onChange={e => setEmail(e.target.value)}
              autoComplete="username"
              maxLength={254}
              placeholder="you@example.com"
              disabled={busy}
              required
            />
          </label>

          <label className="tm-field">
            Password
            <input
              type="password"
              value={password}
              onChange={e => setPassword(e.target.value)}
              autoComplete={
                registering ? 'new-password' : 'current-password'
              }
              minLength={registering ? 12 : undefined}
              maxLength={72}
              disabled={busy}
              required
            />
          </label>

          {registering && (
            <label className="tm-field">
              Confirm password
              <input
                type="password"
                value={confirmPassword}
                onChange={e => setConfirmPassword(e.target.value)}
                autoComplete="new-password"
                minLength={12}
                maxLength={72}
                disabled={busy}
                required
              />
            </label>
          )}

          <button
            type="submit"
            className="tm-button tm-primary"
            disabled={busy}
          >
            {busy
              ? 'Please wait…'
              : registering ? 'Create account' : 'Sign in'}
          </button>

          <p className="tm-auth-link">
            {registering
              ? <>Already registered? <Link to="/login">Sign in</Link></>
              : <>New to TaskMesh? <Link to="/register">Create an account</Link></>}
          </p>
        </form>
      </section>
    </div>
  )
}
