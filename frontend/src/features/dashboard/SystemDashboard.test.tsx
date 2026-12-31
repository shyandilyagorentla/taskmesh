import {
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react'

import userEvent from '@testing-library/user-event'

import {
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from 'vitest'

import {
  getSystemHealth,
  getSystemInfo,
  getInfrastructureHealth,
} from '../../api/system'

import SystemDashboard from './SystemDashboard'

vi.mock('../../api/system', () => ({
  getSystemHealth: vi.fn(),
  getSystemInfo: vi.fn(),
  getInfrastructureHealth: vi.fn(),
}))

const systemInfo = {
  application: 'TaskMesh',
  service: 'backend',
  version: '0.0.1-SNAPSHOT',
  status: 'RUNNING',
  javaVersion: '21.0.8+9-LTS',
  virtualThreadsEnabled: true,
}

const healthyInfrastructure = {
  overallStatus: 'UP',
  postgres: 'UP',
  kafka: 'UP',
  redis: 'UP',
}

describe('SystemDashboard', () => {
  beforeEach(() => {
    vi.mocked(getSystemInfo).mockReset()
    vi.mocked(getSystemHealth).mockReset()
    vi.mocked(getInfrastructureHealth).mockReset()

    vi.mocked(getSystemInfo).mockResolvedValue(systemInfo)

    vi.mocked(getSystemHealth).mockResolvedValue({
      status: 'UP',
      groups: ['liveness', 'readiness'],
    })

    vi.mocked(getInfrastructureHealth).mockResolvedValue(
      healthyInfrastructure,
    )
  })

  it('renders the application heading', async () => {
    render(<SystemDashboard />)

    expect(
      screen.getByRole('heading', { name: 'TaskMesh' }),
    ).toBeInTheDocument()

    await screen.findByText('21.0.8+9-LTS')
  })

  it('renders the system overview heading', async () => {
    render(<SystemDashboard />)

    expect(
      screen.getByRole('heading', {
        name: 'System overview',
      }),
    ).toBeInTheDocument()

    await screen.findByText('21.0.8+9-LTS')
  })

  it('displays healthy backend and infrastructure', async () => {
    render(<SystemDashboard />)

    expect(
      await screen.findAllByText('UP'),
    ).toHaveLength(5)
  })

  it('displays the Java runtime', async () => {
    render(<SystemDashboard />)

    expect(
      await screen.findByText('21.0.8+9-LTS'),
    ).toBeInTheDocument()
  })

  it('displays virtual thread configuration', async () => {
    render(<SystemDashboard />)

    expect(
      await screen.findByText('Enabled'),
    ).toBeInTheDocument()
  })

  it('displays the release version', async () => {
    render(<SystemDashboard />)

    expect(
      await screen.findByText('0.0.1-SNAPSHOT'),
    ).toBeInTheDocument()
  })

  it('protects administrator worker telemetry', async () => {
    render(<SystemDashboard />)

    expect(
      screen.getByText('Administrator access required'),
    ).toBeInTheDocument()

    await screen.findByText('21.0.8+9-LTS')
  })

  it.each([
    ['PostgreSQL', 'postgres'],
    ['Apache Kafka', 'kafka'],
    ['Redis', 'redis'],
  ] as const)(
    'displays live health for %s',
    async (name, _key) => {
      render(<SystemDashboard />)

      await screen.findByText('21.0.8+9-LTS')

      const row = screen.getByText(name)
        .parentElement?.parentElement?.parentElement

      expect(row).not.toBeNull()

      expect(
        within(row!).getByText('UP'),
      ).toBeInTheDocument()
    },
  )

  it.each([
    ['PostgreSQL', 'postgres'],
    ['Apache Kafka', 'kafka'],
    ['Redis', 'redis'],
  ] as const)(
    'displays a failure for %s',
    async (name, key) => {
      vi.mocked(
        getInfrastructureHealth,
      ).mockResolvedValue({
        ...healthyInfrastructure,
        overallStatus: 'DEGRADED',
        [key]: 'DOWN',
      })

      render(<SystemDashboard />)

      await screen.findByText('21.0.8+9-LTS')

      const row = screen.getByText(name)
        .parentElement?.parentElement?.parentElement

      expect(row).not.toBeNull()

      expect(
        within(row!).getByText('DOWN'),
      ).toBeInTheDocument()
    },
  )

  it('displays degraded actuator health', async () => {
    vi.mocked(getSystemHealth).mockResolvedValue({
      status: 'DOWN',
    })

    render(<SystemDashboard />)

    expect(
      await screen.findAllByText('DOWN'),
    ).toHaveLength(2)

    expect(
      screen.queryByRole('alert'),
    ).not.toBeInTheDocument()
  })

  it('handles a backend information request failure', async () => {
    vi.mocked(getSystemInfo).mockRejectedValue(
      new Error('Backend unavailable'),
    )

    render(<SystemDashboard />)

    expect(
      await screen.findByRole('alert'),
    ).toHaveTextContent('Backend connection failed')
  })

  it('handles an infrastructure request failure', async () => {
    vi.mocked(getInfrastructureHealth).mockRejectedValue(
      new Error('Infrastructure API unavailable'),
    )

    render(<SystemDashboard />)

    expect(
      await screen.findByRole('alert'),
    ).toBeInTheDocument()
  })

  it('refreshes all three system endpoints', async () => {
    const user = userEvent.setup()

    render(<SystemDashboard />)

    await screen.findByText('21.0.8+9-LTS')

    const refreshButton = screen.getByRole('button', {
      name: 'Refresh status',
    })

    await user.click(refreshButton)

    await waitFor(() => {
      expect(getSystemInfo).toHaveBeenCalledTimes(2)
      expect(getSystemHealth).toHaveBeenCalledTimes(2)
      expect(getInfrastructureHealth)
        .toHaveBeenCalledTimes(2)
    })

    await waitFor(() => {
      expect(refreshButton).toBeEnabled()
    })
  })

  it('recovers from a failed request', async () => {
    const user = userEvent.setup()

    vi.mocked(getSystemInfo).mockRejectedValueOnce(
      new Error('Connection failed'),
    )

    render(<SystemDashboard />)

    await screen.findByRole('alert')

    await user.click(
      screen.getByRole('button', {
        name: 'Refresh status',
      }),
    )

    expect(
      await screen.findAllByText('UP'),
    ).toHaveLength(5)

    expect(
      screen.queryByRole('alert'),
    ).not.toBeInTheDocument()
  })

  it('updates infrastructure after recovery', async () => {
    const user = userEvent.setup()

    vi.mocked(getInfrastructureHealth)
      .mockResolvedValueOnce({
        ...healthyInfrastructure,
        overallStatus: 'DEGRADED',
        redis: 'DOWN',
      })

    render(<SystemDashboard />)

    await screen.findByText('DOWN')

    await user.click(
      screen.getByRole('button', {
        name: 'Refresh status',
      }),
    )

    expect(
      await screen.findAllByText('UP'),
    ).toHaveLength(5)

    expect(
      screen.queryByText('DOWN'),
    ).not.toBeInTheDocument()
  })
})
