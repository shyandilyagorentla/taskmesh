import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
} from '@testing-library/react'

import {
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from 'vitest'

import { MemoryRouter } from 'react-router-dom'
import App from './App'
import { apiClient } from './api/client'
import { SESSION_KEY } from './auth/sessionStorage'
import { THEME_KEY } from './theme/theme'
import type { Role, User } from './auth/authTypes'

vi.mock('./features/dashboard/SystemDashboard', () => ({
  default: () => <h1>System overview</h1>,
}))

vi.mock('./features/dashboard/AnalyticsPanel', () => ({
  default: ({ accessToken }: { accessToken?: string }) => (
    <p>{accessToken ? 'Analytics ready' : 'Authentication missing'}</p>
  ),
}))

const account = (role: Role = 'ADMIN'): User => ({
  id: 2,
  email: 'user@example.test',
  fullName: 'TaskMesh User',
  role,
  enabled: true,
  createdAt: '2026-01-01T00:00:00Z',
})

function renderAt(path = '/') {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )
}

function prepareLogin(role: Role, expiresIn = 3600) {
  vi.spyOn(apiClient, 'post').mockResolvedValue({
    data: {
      accessToken: 'test-access-token',
      tokenType: 'Bearer',
      expiresIn,
      user: account(role),
    },
  })
}

function submitLogin() {
  fireEvent.change(
    screen.getByLabelText('Email address'),
    { target: { value: 'user@example.test' } },
  )

  fireEvent.change(
    screen.getByLabelText('Password'),
    { target: { value: 'valid-password-123' } },
  )

  fireEvent.click(
    screen.getByRole('button', { name: 'Sign in' }),
  )
}

function storeSession(expiresAt = Date.now() + 3600000) {
  sessionStorage.setItem(
    SESSION_KEY,
    JSON.stringify({
      accessToken: 'restored-token',
      expiresAt,
    }),
  )
}

describe('Application foundation', () => {
  beforeEach(() => {
    sessionStorage.clear()
    localStorage.clear()
  })

  it('redirects anonymous users to login', () => {
    renderAt('/account')

    expect(
      screen.getByRole('heading', { name: 'Welcome back' }),
    ).toBeInTheDocument()
  })

  it('authenticates administrators and exposes analytics', async () => {
    prepareLogin('ADMIN')
    renderAt('/')
    submitLogin()

    expect(
      await screen.findByRole('heading', {
        name: 'System overview',
      }),
    ).toBeInTheDocument()

    fireEvent.click(
      screen.getByRole('link', { name: 'Analytics' }),
    )

    expect(
      await screen.findByText('Analytics ready'),
    ).toBeInTheDocument()
  })

  it('denies viewer access to administrator routes', async () => {
    prepareLogin('VIEWER')
    renderAt('/analytics')
    submitLogin()

    expect(
      await screen.findByRole('heading', {
        name: 'Access denied',
      }),
    ).toBeInTheDocument()

    expect(
      screen.queryByRole('link', { name: 'Analytics' }),
    ).not.toBeInTheDocument()
  })

  it('gives operators normal workspace access', async () => {
    prepareLogin('OPERATOR')
    renderAt('/')
    submitLogin()

    expect(
      await screen.findByRole('heading', {
        name: 'System overview',
      }),
    ).toBeInTheDocument()

    expect(
      screen.queryByRole('link', { name: 'Analytics' }),
    ).not.toBeInTheDocument()
  })

  it('registers accounts without assigning a role', async () => {
    const post = vi.spyOn(apiClient, 'post')
      .mockResolvedValue({ data: account('VIEWER') })

    renderAt('/register')

    for (const [label, value] of [
      ['Full name', 'New User'],
      ['Email address', 'new@example.test'],
      ['Password', 'valid-password-123'],
      ['Confirm password', 'valid-password-123'],
    ]) {
      fireEvent.change(
        screen.getByLabelText(label, { exact: true }),
        { target: { value } },
      )
    }

    fireEvent.click(
      screen.getByRole('button', { name: 'Create account' }),
    )

    expect(
      await screen.findByText('Account created. Sign in to continue.'),
    ).toBeInTheDocument()

    expect(post).toHaveBeenCalledWith(
      '/auth/register',
      {
        fullName: 'New User',
        email: 'new@example.test',
        password: 'valid-password-123',
      },
    )

    expect(sessionStorage.getItem(SESSION_KEY)).toBeNull()
  })

  it('displays a safe authentication failure message', async () => {
    vi.spyOn(apiClient, 'post')
      .mockRejectedValue(new Error('internal test detail'))

    renderAt('/login')
    submitLogin()

    const alert = await screen.findByRole('alert')

    expect(alert).toHaveTextContent('Unable to complete the request')
    expect(alert).not.toHaveTextContent('internal test detail')
    expect(sessionStorage.getItem(SESSION_KEY)).toBeNull()
  })

  it('restores a session after server-side validation', async () => {
    storeSession()

    const get = vi.spyOn(apiClient, 'get')
      .mockResolvedValue({ data: account('ADMIN') })

    renderAt('/account')

    expect(
      await screen.findByRole('heading', { name: 'My account' }),
    ).toBeInTheDocument()

    expect(get).toHaveBeenCalledWith(
      '/users/me',
      expect.objectContaining({
        headers: { Authorization: 'Bearer restored-token' },
        signal: expect.anything(),
      }),
    )
  })

  it('discards a rejected restored session', async () => {
    storeSession()

    vi.spyOn(apiClient, 'get')
      .mockRejectedValue(new Error('Invalid session'))

    renderAt('/account')

    expect(
      await screen.findByRole('heading', { name: 'Welcome back' }),
    ).toBeInTheDocument()

    expect(sessionStorage.getItem(SESSION_KEY)).toBeNull()
  })

  it('clears the session on sign out', async () => {
    prepareLogin('ADMIN')
    renderAt('/')
    submitLogin()

    fireEvent.click(
      await screen.findByRole('button', { name: 'Sign out' }),
    )

    expect(
      await screen.findByRole('heading', { name: 'Welcome back' }),
    ).toBeInTheDocument()

    expect(sessionStorage.getItem(SESSION_KEY)).toBeNull()
  })

  it('expires an authenticated session', async () => {
    vi.useFakeTimers()

    try {
      prepareLogin('ADMIN', 1)
      renderAt('/login')

      await act(async () => {
        submitLogin()
      })

      expect(
        screen.getByRole('heading', { name: 'System overview' }),
      ).toBeInTheDocument()

      await act(async () => {
        await vi.advanceTimersByTimeAsync(1100)
      })

      expect(
        screen.getByRole('heading', { name: 'Welcome back' }),
      ).toBeInTheDocument()

      expect(sessionStorage.getItem(SESSION_KEY)).toBeNull()
    } finally {
      vi.useRealTimers()
    }
  })

  it('persists the selected theme between application mounts', () => {
    const { unmount } = renderAt('/login')

    fireEvent.click(
      screen.getByRole('button', { name: 'Switch to light theme' }),
    )

    expect(localStorage.getItem(THEME_KEY)).toBe('light')

    unmount()
    renderAt('/login')

    expect(
      screen.getByRole('button', { name: 'Switch to dark theme' }),
    ).toBeInTheDocument()
  })

  it('renders a safe not-found page for authenticated users', async () => {
    storeSession()

    vi.spyOn(apiClient, 'get')
      .mockResolvedValue({ data: account('VIEWER') })

    renderAt('/unknown-workspace')

    await waitFor(() => {
      expect(
        screen.getByRole('heading', { name: 'Page not found' }),
      ).toBeInTheDocument()
    })
  })
})
