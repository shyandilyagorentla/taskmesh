import {
  fireEvent,
  render,
  screen,
  waitFor,
} from '@testing-library/react'

import {
  describe,
  expect,
  it,
  vi,
} from 'vitest'

import {
  MemoryRouter,
  Route,
  Routes,
} from 'react-router-dom'

import type { ReactNode } from 'react'
import type { Role } from '../../auth/authTypes'
import { AuthContext } from '../../auth/AuthContext'
import { apiClient } from '../../api/client'

import type { Job } from './contracts'

import {
  integer,
  parsePayload,
  positiveId,
  query,
} from './workspaceApi'

import JobsPage, { CreateJobPage } from './JobsPage'
import { JobOverview } from './JobPage'
import { ScheduleForm } from './SchedulePanel'
import DependencyPanel from './DependencyPanel'
import WorkflowsPage from './WorkflowPages'
import { ExecutionHistory } from './ExecutionPages'

const job: Job = {
  id: 12,
  createdBy: 2,
  name: 'Reconciliation job',
  description: 'Test job',
  jobType: 'SIMULATION',
  priority: 'NORMAL',
  status: 'DRAFT',
  payload: { durationMs: 10 },
  timeoutSeconds: 30,
  maxRetries: 1,
  retryDelaySeconds: 15,
  retryStrategy: 'FIXED',
  retryMaxDelaySeconds: 3600,
  retryJitterPercent: 0,
  createdAt: '2026-01-01T00:00:00Z',
  updatedAt: '2026-01-01T00:00:00Z',
  version: 4,
}

function mount(children: ReactNode, role: Role = 'ADMIN') {
  return render(
    <AuthContext.Provider value={{
      state: {
        status: 'authenticated',
        session: {
          accessToken: 'test-workspace-token',
          expiresAt: Date.now() + 3600000,
          user: {
            id: 2,
            fullName: 'Workspace User',
            email: 'workspace@example.test',
            role,
            enabled: true,
            createdAt: '2026-01-01T00:00:00Z',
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

function mockJobs() {
  return vi.spyOn(apiClient, 'get').mockResolvedValue({
    data: {
      content: [job],
      page: 0,
      size: 20,
      totalElements: 1,
      totalPages: 1,
      first: true,
      last: true,
    },
  })
}

describe('Workspace request validation', () => {
  it('rejects invalid positive identifiers', () => {
    expect(positiveId('12')).toBe(12)
    expect(positiveId('0')).toBeNull()
    expect(positiveId('-1')).toBeNull()
    expect(positiveId('1e2')).toBeNull()
    expect(positiveId('9007199254740992')).toBeNull()
  })

  it('requires a valid JSON object payload', () => {
    expect(parsePayload('{"durationMs":10}')).toEqual({ durationMs: 10 })
    expect(() => parsePayload('[]')).toThrow()
    expect(() => parsePayload('null')).toThrow()
    expect(() => parsePayload('{')).toThrow()
  })

  it('enforces payload size limits', () => {
    expect(() => parsePayload(
      JSON.stringify({ value: 'a'.repeat(65536) }),
    )).toThrow('64 KiB')
  })

  it('validates numeric configuration bounds', () => {
    expect(integer('15', 1, 3600, 'Delay')).toBe(15)
    expect(() => integer('0', 1, 3600, 'Delay')).toThrow()
    expect(() => integer('1.5', 1, 3600, 'Delay')).toThrow()
    expect(() => integer('', 0, 10, 'Retries')).toThrow()
  })

  it('encodes search parameters and retains zero page indices', () => {
    expect(query('/jobs', {
      search: 'A & B', status: '', page: 0,
    })).toBe('/jobs?search=A+%26+B&page=0')
  })
})

describe('Job workspace', () => {
  it('renders backend job records and administrator creation controls', async () => {
    mockJobs()
    mount(<JobsPage />)

    expect(await screen.findByRole('link', {
      name: job.name,
    })).toBeInTheDocument()

    expect(screen.getByRole('link', {
      name: 'Create job',
    })).toBeInTheDocument()
  })

  it('hides job creation for viewers', async () => {
    mockJobs()
    mount(<JobsPage />, 'VIEWER')

    await screen.findByText(job.name)

    expect(screen.queryByRole('link', {
      name: 'Create job',
    })).not.toBeInTheDocument()
  })

  it('submits job search to the backend', async () => {
    const get = mockJobs()
    mount(<JobsPage />)

    await screen.findByText(job.name)

    fireEvent.change(screen.getByLabelText('Search jobs'), {
      target: { value: 'report' },
    })

    fireEvent.click(screen.getByRole('button', { name: 'Search' }))

    await waitFor(() => {
      expect(get).toHaveBeenCalledWith(
        expect.stringContaining('search=report'),
        expect.objectContaining({
          headers: { Authorization: 'Bearer test-workspace-token' },
        }),
      )
    })
  })

  it('creates a job with the backend configuration contract', async () => {
    const post = vi.spyOn(apiClient, 'post').mockResolvedValue({
      data: job,
    })

    mount(
      <Routes>
        <Route path="/" element={<CreateJobPage />} />
        <Route path="/jobs/:id" element={<p>Created job details</p>} />
      </Routes>,
    )

    fireEvent.change(screen.getByLabelText('Job name'), {
      target: { value: 'New simulation' },
    })

    fireEvent.click(screen.getByRole('button', { name: 'Create job' }))

    expect(await screen.findByText('Created job details')).toBeInTheDocument()

    expect(post).toHaveBeenCalledWith(
      '/jobs',
      expect.objectContaining({
        name: 'New simulation',
        jobType: 'SIMULATION',
        payload: { durationMs: 1000 },
        retryStrategy: 'FIXED',
      }),
      { headers: { Authorization: 'Bearer test-workspace-token' } },
    )
  })

  it('includes the current version in lifecycle mutations', async () => {
    const post = vi.spyOn(apiClient, 'post').mockResolvedValue({
      data: { ...job, status: 'ACTIVE' },
    })

    vi.spyOn(window, 'confirm').mockReturnValue(true)

    const reload = vi.fn()

    mount(<JobOverview job={job} reload={reload} />)

    fireEvent.click(screen.getByRole('button', { name: 'Activate' }))

    await waitFor(() => {
      expect(reload).toHaveBeenCalledOnce()
    })

    expect(post).toHaveBeenCalledWith(
      '/jobs/12/activate',
      { expectedVersion: 4 },
      { headers: { Authorization: 'Bearer test-workspace-token' } },
    )
  })

  it('does not expose mutation controls to viewers', () => {
    mount(<JobOverview job={job} reload={vi.fn()} />, 'VIEWER')

    expect(screen.queryByRole('button', { name: 'Activate' }))
      .not.toBeInTheDocument()

    expect(screen.queryByRole('button', { name: 'Edit job' }))
      .not.toBeInTheDocument()

    expect(screen.queryByRole('button', { name: 'Archive' }))
      .not.toBeInTheDocument()
  })

  it('does not mutate a job when confirmation is declined', () => {
    const post = vi.spyOn(apiClient, 'post')
    vi.spyOn(window, 'confirm').mockReturnValue(false)

    mount(<JobOverview job={job} reload={vi.fn()} />)

    fireEvent.click(screen.getByRole('button', { name: 'Archive' }))

    expect(post).not.toHaveBeenCalled()
  })
})

describe('Scheduling and orchestration workspaces', () => {
  it('builds a valid one-time schedule configuration', () => {
    const save = vi.fn()

    mount(<ScheduleForm busy={false} onSave={save} />)

    fireEvent.change(screen.getByLabelText('Start time (IST)'), {
      target: { value: '2030-01-01T14:30' },
    })

    fireEvent.click(screen.getByRole('button', { name: 'Create schedule' }))

    expect(save).toHaveBeenCalledOnce()

    expect(save.mock.calls[0][0]()).toEqual({
      scheduleType: 'ONE_TIME',
      cronExpression: null,
      intervalSeconds: null,
      timezone: 'Asia/Kolkata',
      startAt: '2030-01-01T09:00:00.000Z',
      endAt: null,
      maxRuns: 1,
    })
  })

  it('builds fixed-delay schedules without cron fields', () => {
    const save = vi.fn()

    mount(<ScheduleForm busy={false} onSave={save} />)

    fireEvent.change(screen.getByLabelText('Schedule type'), {
      target: { value: 'FIXED_DELAY' },
    })

    fireEvent.click(screen.getByRole('button', { name: 'Create schedule' }))

    expect(save.mock.calls[0][0]()).toEqual(
      expect.objectContaining({
        scheduleType: 'FIXED_DELAY',
        intervalSeconds: 300,
        cronExpression: null,
      }),
    )
  })

  it('triggers an active job through its execution endpoint', async () => {
    vi.spyOn(apiClient, 'get').mockResolvedValue({
      data: { content: [], last: true },
    })

    const post = vi.spyOn(apiClient, 'post').mockResolvedValue({
      data: { executionId: 'test-execution' },
    })

    vi.spyOn(window, 'confirm').mockReturnValue(true)

    mount(<ExecutionHistory job={{ ...job, status: 'ACTIVE' }} />)

    fireEvent.click(screen.getByRole('button', { name: 'Trigger execution' }))

    await waitFor(() => {
      expect(post).toHaveBeenCalledWith(
        '/jobs/12/executions',
        undefined,
        { headers: { Authorization: 'Bearer test-workspace-token' } },
      )
    })
  })

  it('rejects a self-referencing dependency before submission', async () => {
    vi.spyOn(apiClient, 'get').mockResolvedValue({
      data: { items: [], nextCursor: null },
    })

    const post = vi.spyOn(apiClient, 'post')

    mount(<DependencyPanel job={job} />)

    fireEvent.change(screen.getByLabelText('Prerequisite job ID'), {
      target: { value: '12' },
    })

    fireEvent.click(screen.getByRole('button', { name: 'Add dependency' }))

    expect(await screen.findByRole('alert')).toHaveTextContent(
      'different from this job',
    )

    expect(post).not.toHaveBeenCalled()
  })

  it('does not expose workflow creation to viewers', async () => {
    vi.spyOn(apiClient, 'get').mockResolvedValue({
      data: { items: [], nextCursor: null },
    })

    mount(<WorkflowsPage />, 'VIEWER')

    expect(await screen.findByText('No accessible workflow runs.'))
      .toBeInTheDocument()

    expect(screen.queryByRole('button', { name: 'Start workflow' }))
      .not.toBeInTheDocument()
  })
})
