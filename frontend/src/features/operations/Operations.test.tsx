import {
  fireEvent,
  render,
  screen,
  waitFor,
} from '@testing-library/react'

import { describe, expect, it, vi } from 'vitest'
import { MemoryRouter } from 'react-router-dom'
import type { ReactNode } from 'react'

import { AuthContext } from '../../auth/AuthContext'
import type { Role } from '../../auth/authTypes'
import { apiClient } from '../../api/client'

import { WorkerControls } from './WorkersPage'
import DeadLettersPage, {
  DeadLetterControls,
} from './DeadLettersPage'

import AuditPage, { AuditDetails } from './AuditPages'
import UsersPage, { UserAccessForm } from './UsersPage'

import {
  utilization,
  drainBody,
  validWorkerId,
} from './operationsUtils'

import type {
  WorkerState,
  ManagedUser,
  DeadLetter,
} from './operationsTypes'

const instanceId = '8c9bb038-1489-4a59-8098-2362c3f02fa3'
const executionId = '0fdb2205-257e-49c9-bab8-ae5520703be7'
const replayId = '3c8fd6e5-baac-44b8-9229-7e1b264c3957'
const auditId = '783596d6-f55d-4570-bc45-982b71ac40a1'

const date = '2026-01-01T00:00:00Z'

const worker: WorkerState = {
  id: 4,
  workerId: 'worker-test',
  instanceId,
  status: 'ONLINE',
  activeJobs: 2,
  maxConcurrentJobs: 4,
  version: 7,
}

const account: ManagedUser = {
  id: 12,
  fullName: 'Managed User',
  email: 'managed@example.test',
  role: 'VIEWER',
  enabled: true,
  createdAt: date,
  updatedAt: date,
  version: 5,
}

const dead: DeadLetter = {
  executionId,
  jobId: 12,
  jobType: 'SIMULATION',
  priority: 'NORMAL',
  executionEngine: 'LOCAL',
  executionStatus: 'DEAD_LETTER',
  status: 'OPEN',
  failureCode: 'TRANSIENT_FAILURE',
  failureDescription: 'Retry budget exhausted',
  attemptCount: 3,
  maxRetries: 2,
  maximumAttempts: 3,
  retryStrategy: 'FIXED',
  retryDelaySeconds: 15,
  retryMaxDelaySeconds: 3600,
  retryJitterPercent: 0,
  deadLetteredAt: date,
  replayExecutionId: null,
  replayRequestedBy: null,
  replayRequestId: null,
  replayedAt: null,
  executionVersion: 8,
  version: 0,
}

function mount(children: ReactNode, role: Role = 'ADMIN') {
  return render(
    <AuthContext.Provider value={{
      state: {
        status: 'authenticated',
        session: {
          accessToken: 'operations-test-token',
          expiresAt: Date.now() + 3600000,
          user: {
            id: 2,
            fullName: 'Current User',
            email: 'current@example.test',
            role,
            enabled: true,
            createdAt: date,
          },
        },
      },
      signIn: vi.fn(async () => {}),
      signOut: vi.fn(),
    }}>
      <MemoryRouter>
        {children}
      </MemoryRouter>
    </AuthContext.Provider>,
  )
}

describe('Operations safeguards', () => {
  it('validates worker identifiers and calculates bounded capacity metrics', () => {
    expect(validWorkerId('worker-01')).toBe(true)
    expect(validWorkerId('../worker')).toBe(false)
    expect(utilization(2, 4)).toBe(50)
    expect(utilization(0, 0)).toBeNull()
    expect(utilization(5, 4)).toBe(125)
  })

  it('includes the current instance and version in drain requests', () => {
    expect(drainBody(worker)).toEqual({
      expectedInstanceId: instanceId,
      expectedVersion: 7,
    })
  })

  it('submits an administrator drain command with confirmation', async () => {
    vi.spyOn(window, 'confirm').mockReturnValue(true)

    const post = vi.spyOn(apiClient, 'post').mockResolvedValue({
      data: { ...worker, status: 'DRAINING' },
    })

    const reload = vi.fn()

    mount(<WorkerControls worker={worker} reload={reload} />)

    fireEvent.click(
      screen.getByRole('button', { name: 'Drain worker' }),
    )

    await waitFor(() => {
      expect(reload).toHaveBeenCalledOnce()
    })

    expect(post).toHaveBeenCalledWith(
      '/admin/workers/worker-test/drain',
      {
        expectedInstanceId: instanceId,
        expectedVersion: 7,
      },
      { headers: { Authorization: 'Bearer operations-test-token' } },
    )
  })

  it('does not expose drain controls for offline workers', () => {
    mount(
      <WorkerControls
        worker={{ ...worker, status: 'OFFLINE' }}
        reload={vi.fn()}
      />,
    )

    expect(
      screen.queryByRole('button', { name: 'Drain worker' }),
    ).not.toBeInTheDocument()
  })
})

describe('Dead-letter workspace', () => {
  it('renders the backend dead-letter page contract', async () => {
    vi.spyOn(apiClient, 'get').mockResolvedValue({
      data: {
        entries: [dead],
        nextCursor: null,
        hasMore: false,
      },
    })

    mount(<DeadLettersPage />)

    expect(
      await screen.findByText('TRANSIENT_FAILURE'),
    ).toBeInTheDocument()
  })

  it('does not permit viewers to initiate replay', () => {
    mount(
      <DeadLetterControls entry={dead} reload={vi.fn()} />,
      'VIEWER',
    )

    expect(
      screen.queryByRole('button', { name: 'Replay execution' }),
    ).not.toBeInTheDocument()
  })

  it('preserves request identity on repeated failed replay submissions', async () => {
    vi.spyOn(window, 'confirm').mockReturnValue(true)

    const post = vi.spyOn(apiClient, 'post')
      .mockRejectedValue(new Error('Temporary failure'))

    mount(<DeadLetterControls entry={dead} reload={vi.fn()} />)

    const button = screen.getByRole('button', {
      name: 'Replay execution',
    })

    fireEvent.click(button)

    await waitFor(() => {
      expect(post).toHaveBeenCalledTimes(1)
      expect(button).toBeEnabled()
    })

    fireEvent.click(button)

    await waitFor(() => {
      expect(post).toHaveBeenCalledTimes(2)
    })

    const first = post.mock.calls[0][1]
    const second = post.mock.calls[1][1]

    expect(first).toEqual(
      expect.objectContaining({
        expectedVersion: 0,
        requestId: expect.any(String),
      }),
    )

    expect(second).toEqual(first)
  })

  it('displays replay lineage without exposing another replay action', () => {
    mount(
      <DeadLetterControls
        entry={{
          ...dead,
          status: 'REPLAYED',
          replayExecutionId: replayId,
          replayedAt: date,
        }}
        reload={vi.fn()}
      />,
    )

    expect(
      screen.getByRole('link', { name: replayId }),
    ).toHaveAttribute('href', `/executions/${replayId}`)

    expect(
      screen.queryByRole('button', { name: 'Replay execution' }),
    ).not.toBeInTheDocument()
  })
})

describe('Audit workspace', () => {
  it('submits exact audit filters using the authorized API', async () => {
    const get = vi.spyOn(apiClient, 'get').mockResolvedValue({
      data: {
        content: [],
        page: 0,
        size: 20,
        hasNext: false,
        hasPrevious: false,
      },
    })

    mount(<AuditPage />)

    await screen.findByText('No audit records match these filters.')

    fireEvent.change(screen.getByLabelText('Action'), {
      target: { value: 'WORKER_DRAINING' },
    })

    fireEvent.click(
      screen.getByRole('button', { name: 'Apply audit filters' }),
    )

    await waitFor(() => {
      expect(get).toHaveBeenCalledWith(
        expect.stringContaining('action=WORKER_DRAINING'),
        expect.objectContaining({
          headers: { Authorization: 'Bearer operations-test-token' },
        }),
      )
    })
  })

  it('respects server-side audit content omission', async () => {
    vi.spyOn(apiClient, 'get').mockResolvedValue({
      data: {
        summary: {
          auditId,
          actorType: 'USER',
          actorIdentifier: 'user:2',
          action: 'WORKER_DRAINING',
          resourceType: 'WORKER',
          resourceId: '4',
          outcome: 'SUCCESS',
          occurredAt: date,
        },
        previousState: null,
        newState: null,
        metadata: null,
        contentOmitted: true,
      },
    })

    mount(<AuditDetails auditId={auditId} />)

    expect(
      await screen.findByRole('alert'),
    ).toHaveTextContent(
      'Some event content was omitted by the server.',
    )
  })
})

describe('Account administration', () => {
  it('renders the administrator user inventory', async () => {
    vi.spyOn(apiClient, 'get').mockResolvedValue({
      data: {
        content: [account],
        totalElements: 1,
        totalPages: 1,
        first: true,
        last: true,
      },
    })

    mount(<UsersPage />)

    expect(
      await screen.findByRole('link', { name: account.fullName }),
    ).toHaveAttribute('href', '/users/12')
  })

  it('enforces self-access protection and versioned account updates', async () => {
    const selfView = mount(
      <UserAccessForm
        account={{ ...account, id: 2, role: 'ADMIN' }}
        reload={vi.fn()}
      />,
    )

    expect(
      screen.queryByRole('button', { name: 'Save account access' }),
    ).not.toBeInTheDocument()

    selfView.unmount()

    vi.spyOn(window, 'confirm').mockReturnValue(true)

    const put = vi.spyOn(apiClient, 'put').mockResolvedValue({
      data: { ...account, role: 'OPERATOR' },
    })

    mount(<UserAccessForm account={account} reload={vi.fn()} />)

    fireEvent.change(screen.getByLabelText('New role'), {
      target: { value: 'OPERATOR' },
    })

    fireEvent.click(
      screen.getByRole('button', { name: 'Save account access' }),
    )

    await waitFor(() => {
      expect(put).toHaveBeenCalledWith(
        '/admin/users/12/access',
        {
          role: 'OPERATOR',
          enabled: true,
          expectedVersion: 5,
        },
        { headers: { Authorization: 'Bearer operations-test-token' } },
      )
    })
  })
})
