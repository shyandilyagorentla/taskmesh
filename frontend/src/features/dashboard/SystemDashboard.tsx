import AnalyticsPanel from './AnalyticsPanel'
import WorkerServiceStatus from './WorkerServiceStatus'
import { useCallback, useEffect, useState } from 'react'

import {
  Activity,
  CheckCircle2,
  CircleAlert,
  Cpu,
  GitBranch,
  Layers3,
  LoaderCircle,
  Network,
  RefreshCw,
  Server,
  Terminal,
} from 'lucide-react'

import {
  getSystemHealth,
  getSystemInfo,
  getInfrastructureHealth,
} from '../../api/system'

import type {
  HealthResponse,
  SystemInfo,
  InfrastructureHealth,
} from '../../types/system'

interface DashboardState {
  info: SystemInfo | null
  health: HealthResponse | null
  infrastructure: InfrastructureHealth | null
  loading: boolean
  error: string | null
  lastUpdated: Date | null
}

const initialState: DashboardState = {
  info: null,
  health: null,
  infrastructure: null,
  loading: true,
  error: null,
  lastUpdated: null,
}

async function fetchDashboard(): Promise<DashboardState> {
  const [info, health, infrastructure] = await Promise.all([
    getSystemInfo(),
    getSystemHealth(),
    getInfrastructureHealth(),
  ])

  return {
    info,
    health,
    infrastructure,
    loading: false,
    error: null,
    lastUpdated: new Date(),
  }
}

export default function SystemDashboard({
  embedded = false,
}: {
  embedded?: boolean
} = {}) {
  const [state, setState] =
    useState<DashboardState>(initialState)

  const refresh = useCallback(async () => {
    setState((previous) => ({
      ...previous,
      loading: true,
      error: null,
    }))

    try {
      const result = await fetchDashboard()
      setState(result)
    } catch {
      setState((previous) => ({
        ...previous,
        loading: false,
        error: 'Unable to connect to the TaskMesh backend.',
      }))
    }
  }, [])

  useEffect(() => {
    let ignore = false

    void fetchDashboard().then(
      (result) => {
        if (!ignore) {
          setState(result)
        }
      },
      () => {
        if (!ignore) {
          setState((previous) => ({
            ...previous,
            loading: false,
            error: 'Unable to connect to the TaskMesh backend.',
          }))
        }
      },
    )

    return () => {
      ignore = true
    }
  }, [])

  const healthy =
    !state.loading && !state.error && state.health?.status === 'UP'

  const statusLabel = state.loading
    ? 'Checking'
    : state.error
      ? 'Unavailable'
      : state.health?.status ?? 'Unknown'

  const infrastructureStatus = (
    status: string | undefined,
  ): string => {
    if (state.loading) return 'Checking'
    if (state.error) return 'Unavailable'
    return status ?? 'Unknown'
  }

  const isInfrastructureHealthy = (
    status: string | undefined,
  ): boolean =>
    !state.loading && !state.error && status === 'UP'

  const services = [
    {
      name: 'Management API',
      description: 'Spring Boot backend',
      status: statusLabel,
      icon: Server,
      active: healthy,
    },
    {
      name: 'Distributed Workers',
      description: 'Independent execution runtime',
      status: 'Unknown',
      icon: Cpu,
      active: false,
    },
    {
      name: 'PostgreSQL',
      description: 'Persistent job storage',
      status: infrastructureStatus(state.infrastructure?.postgres),
      icon: Layers3,
      active: isInfrastructureHealthy(state.infrastructure?.postgres),
    },
    {
      name: 'Apache Kafka',
      description: 'Distributed event transport',
      status: infrastructureStatus(state.infrastructure?.kafka),
      icon: Network,
      active: isInfrastructureHealthy(state.infrastructure?.kafka),
    },
    {
      name: 'Redis',
      description: 'Worker coordination',
      status: infrastructureStatus(state.infrastructure?.redis),
      icon: Activity,
      active: isInfrastructureHealthy(state.infrastructure?.redis),
    },
  ]

  return (
    <div className="min-h-screen bg-slate-950 text-slate-200">
      {!embedded && <header className="border-b border-slate-800">
        <div className="mx-auto flex max-w-7xl items-center
          justify-between px-6 py-5">

          <div className="flex items-center gap-3">
            <div className="flex h-11 w-11 items-center
              justify-center rounded-xl bg-teal-500/15
              text-teal-400">
              <Network size={24} />
            </div>

            <div>
              <h1 className="text-xl font-bold tracking-tight
                text-white">
                TaskMesh
              </h1>

              <p className="text-xs text-slate-400">
                Distributed execution platform
              </p>
            </div>
          </div>

          <span className="rounded-full border border-slate-700
            px-3 py-1 text-xs text-slate-300">
            Development
          </span>
        </div>
      </header>}

      <main className="mx-auto max-w-7xl px-6 py-10">
        <section className="mb-10 flex flex-wrap items-end
          justify-between gap-5">

          <div>
            <p className="mb-3 text-xs font-semibold uppercase
              tracking-[0.22em] text-teal-400">
              Control plane
            </p>

            <h2 className="text-3xl font-bold tracking-tight
              text-white sm:text-4xl">
              System overview
            </h2>

            <p className="mt-3 max-w-xl text-sm leading-6
              text-slate-400">
              Monitor the availability and runtime configuration
              of your distributed execution platform.
            </p>
          </div>

          <button
            type="button"
            disabled={state.loading}
            onClick={() => void refresh()}
            className="flex items-center gap-2 rounded-lg border
              border-slate-700 bg-slate-900 px-4 py-2.5
              text-sm font-medium transition-colors
              hover:border-teal-500 hover:text-teal-300
              disabled:opacity-50"
          >
            <RefreshCw
              size={16}
              className={state.loading ? 'animate-spin' : ''}
            />
            Refresh status
          </button>
        </section>

        {state.error && (
          <div
            role="alert"
            className="mb-6 flex items-start gap-3 rounded-xl
              border border-red-500/30 bg-red-500/10
              p-4 text-sm text-red-300"
          >
            <CircleAlert size={20} className="shrink-0" />
            <div>
              <p className="font-semibold">
                Backend connection failed
              </p>
              <p className="mt-1">{state.error}</p>
            </div>
          </div>
        )}

        <section
          aria-label="System metrics"
          className="grid gap-4 sm:grid-cols-2 xl:grid-cols-4"
        >
          <MetricCard
            title="Backend health"
            value={statusLabel}
            icon={<Activity size={20} />}
            description="Live actuator status"
            highlighted={healthy}
          />

          <MetricCard
            title="Java runtime"
            value={state.info?.javaVersion ?? '—'}
            icon={<Terminal size={20} />}
            description="Application runtime version"
          />

          <MetricCard
            title="Virtual threads"
            value={
              state.info
                ? state.info.virtualThreadsEnabled
                  ? 'Enabled'
                  : 'Disabled'
                : '—'
            }
            icon={<Cpu size={20} />}
            description="Configured concurrency model"
          />

          <MetricCard
            title="Release version"
            value={state.info?.version ?? '—'}
            icon={<GitBranch size={20} />}
            description="Current backend build"
          />
        </section>

        <section className="mt-8 overflow-hidden rounded-2xl
          border border-slate-800 bg-slate-900/50">

          <div className="border-b border-slate-800 px-6 py-5">
            <h3 className="text-lg font-semibold text-white">
              Platform services
            </h3>

            <p className="mt-1 text-sm text-slate-400">
              Service availability and integration status
            </p>
          </div>

          <div className="divide-y divide-slate-800">
            {services.map((service) => {
              const Icon = service.icon

              return (
                <div
                  key={service.name}
                  className="flex flex-wrap items-center
                    justify-between gap-4 px-6 py-5"
                >
                  <div className="flex items-center gap-4">
                    <div className="flex h-10 w-10 items-center
                      justify-center rounded-lg bg-slate-800
                      text-slate-300">
                      <Icon size={19} />
                    </div>

                    <div>
                      <p className="text-sm font-medium text-white">
                        {service.name}
                      </p>

                      <p className="mt-1 text-xs text-slate-400">
                        {service.description}
                      </p>
                    </div>
                  </div>

                  {service.name === 'Distributed Workers' ? (
                    <WorkerServiceStatus
                      refreshKey={state.lastUpdated}
                      systemLoading={state.loading}
                    />
                  ) : (
                  <span
                    className={`flex items-center gap-2 text-xs
                      font-medium ${
                        service.active
                          ? 'text-emerald-400'
                          : service.status === 'DOWN'
                            || service.status === 'Unavailable'
                            ? 'text-red-400'
                            : 'text-slate-400'
                      }`}
                  >
                    {service.active ? (
                      <CheckCircle2 size={15} />
                    ) : (
                      <span className="h-2 w-2 rounded-full
                        bg-slate-500" />
                    )}

                    {service.status}
                  </span>
                  )}
                </div>
              )
            })}
          </div>
        </section>

        <section className="mt-6 flex flex-wrap items-center
          justify-between gap-4 rounded-xl border
          border-teal-500/20 bg-teal-500/5 px-5 py-4">

          <div className="flex items-center gap-3">
            {state.loading ? (
              <LoaderCircle
                size={20}
                className="animate-spin text-teal-400"
              />
            ) : (
              <Activity size={20} className="text-teal-400" />
            )}

            <div>
              <p className="text-sm font-medium text-white">
                System telemetry
              </p>

              <p className="mt-1 text-xs text-slate-400">
                {state.lastUpdated
                  ? `Last updated: ${
                      state.lastUpdated.toLocaleTimeString()
                    }`
                  : 'Waiting for backend response'}
              </p>
            </div>
          </div>

          <span className="flex items-center gap-2
            text-xs text-teal-400">
            Runtime telemetry
          </span>
        </section>

        <footer className="mt-10 border-t border-slate-800
          pt-6 text-xs text-slate-500">
          TaskMesh · Distributed Job Scheduling and
          Fault Tolerance Platform
        </footer>
        {!embedded && <AnalyticsPanel />}
      </main>
    </div>
  )
}

interface MetricCardProps {
  title: string
  value: string
  description: string
  icon: React.ReactNode
  highlighted?: boolean
}

function MetricCard({
  title,
  value,
  description,
  icon,
  highlighted = false,
}: MetricCardProps) {
  return (
    <article className="rounded-xl border border-slate-800
      bg-slate-900/60 p-5">

      <div className="mb-5 flex items-center justify-between">
        <p className="text-sm text-slate-400">{title}</p>
        <span className="text-teal-400">{icon}</span>
      </div>

      <p
        className={`break-all text-xl font-semibold ${
          highlighted ? 'text-emerald-400' : 'text-white'
        }`}
      >
        {value}
      </p>

      <p className="mt-2 text-xs text-slate-500">
        {description}
      </p>
    </article>
  )
}
