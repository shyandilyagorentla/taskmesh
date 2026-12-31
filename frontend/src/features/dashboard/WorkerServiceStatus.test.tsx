import {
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

import { AuthContext } from '../../auth/AuthContext'
import type { Role } from '../../auth/authTypes'
import { apiClient } from '../../api/client'

import WorkerServiceStatus from './WorkerServiceStatus'

vi.mock('../../api/client', () => ({
  apiClient: {
    get: vi.fn(),
  },
}))

function renderStatus(role: Role) {
  return render(
    <AuthContext.Provider
      value={{
        state: {
          status: 'authenticated',
          session: {
            accessToken: 'example',
            expiresAt: Date.now() + 60000,
            user: {
              id: 1,
              email: 'test@example.test',
              fullName: 'Test User',
              role,
              enabled: true,
              createdAt: '2026-01-01T00:00:00Z',
            },
          },
        },
        signIn: vi.fn().mockResolvedValue(undefined),
        signOut: vi.fn(),
      }}
    >
      <WorkerServiceStatus
        refreshKey={null}
        systemLoading={false}
      />
    </AuthContext.Provider>,
  )
}

describe('WorkerServiceStatus', () => {
  beforeEach(() => {
    vi.mocked(apiClient.get).mockReset()
  })

  it('reports live eligible execution capacity', async () => {
    vi.mocked(apiClient.get).mockResolvedValue({
      data: {
        values: { eligible_capacity: 4 },
      },
    })

    renderStatus('ADMIN')

    expect(
      await screen.findByText(
        '4 eligible slots (durable)',
      ),
    ).toBeInTheDocument()
  })

  it('reports zero eligible capacity accurately', async () => {
    vi.mocked(apiClient.get).mockResolvedValue({
      data: {
        values: { eligible_capacity: 0 },
      },
    })

    renderStatus('ADMIN')

    expect(
      await screen.findByText('No eligible capacity'),
    ).toBeInTheDocument()
  })

  it('reports unavailable telemetry after an API failure', async () => {
    vi.mocked(apiClient.get).mockRejectedValue(
      new Error('Telemetry unavailable'),
    )

    renderStatus('ADMIN')

    expect(
      await screen.findByText('Unavailable'),
    ).toBeInTheDocument()
  })

  it('does not treat missing telemetry as healthy', async () => {
    vi.mocked(apiClient.get).mockResolvedValue({
      data: {
        values: { eligible_capacity: null },
      },
    })

    renderStatus('ADMIN')

    expect(
      await screen.findByText('Unavailable'),
    ).toBeInTheDocument()
  })

  it.each(['OPERATOR', 'VIEWER'] as const)(
    'does not request administrator telemetry for %s',
    async (role) => {
      renderStatus(role)

      expect(
        screen.getByText('Administrator access required'),
      ).toBeInTheDocument()

      await waitFor(() => {
        expect(apiClient.get).not.toHaveBeenCalled()
      })
    },
  )
})
