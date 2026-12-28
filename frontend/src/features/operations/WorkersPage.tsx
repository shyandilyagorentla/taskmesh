import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'

import { PageHeading, Alert } from '../../components/Feedback'

import {
  useCommand,
  useResource,
  useWorkspaceSession,
} from '../workspace/workspaceHooks'

import {
  Action,
  DateValue,
  Empty,
  Feedback,
  Options,
  Pagination,
  Resource,
  Status,
} from '../workspace/WorkspaceParts'

import {
  query,
  write,
} from '../workspace/workspaceApi'

import { WORKER_STATUSES } from './operationsTypes'

import type {
  WorkerState,
  WorkerInventory,
} from './operationsTypes'

import {
  canDrain,
  drainBody,
  utilization,
  validWorkerId,
} from './operationsUtils'

import { useLiveInventory } from './useLiveInventory'

export function Capacity({
  active,
  maximum,
}: {
  active: number
  maximum: number
}) {
  const percent = utilization(active, maximum)

  return (
    <div className="tm-capacity">
      <div className="tm-toolbar tm-between">
        <small>Durable execution slots</small>
        <strong>{active}/{maximum}</strong>
      </div>

      <progress
        aria-label="Worker slot utilization"
        value={Math.min(active, maximum)}
        max={Math.max(1, maximum)}
      />

      <small className="tm-muted">
        {percent === null ? 'Unavailable' : `${percent}% utilized`}
      </small>
    </div>
  )
}

export default function WorkersPage() {
  const [status, setStatus] = useState('')
  const [workerId, setWorkerId] = useState('')
  const [filter, setFilter] = useState('')
  const [page, setPage] = useState(0)

  const resource = useLiveInventory<WorkerInventory>(
    query('/admin/workers', {
      status,
      workerId: filter,
      page,
      size: 20,
    }),
  )

  return (
    <>
      <PageHeading
        title="Workers"
        description="Inspect registered workers and durable execution capacity."
      />

      <section className="tm-card tm-stack">
        <div className="tm-toolbar tm-between">
          <span role="status">
            Realtime connection: {resource.connection}
          </span>

          <button className="tm-button" onClick={resource.reload}>
            Refresh workers
          </button>
        </div>

        <form className="tm-toolbar" onSubmit={event => {
          event.preventDefault()
          setFilter(workerId.trim())
          setPage(0)
        }}>
          <label className="tm-field">
            Worker ID
            <input
              value={workerId}
              maxLength={100}
              pattern="[A-Za-z0-9][A-Za-z0-9._-]*"
              onChange={event => setWorkerId(event.target.value)}
              placeholder="Exact worker identifier"
            />
          </label>

          <label className="tm-field">
            Worker status
            <select value={status} onChange={event => {
              setStatus(event.target.value)
              setPage(0)
            }}>
              <option value="">All statuses</option>
              <Options values={WORKER_STATUSES} />
            </select>
          </label>

          <button className="tm-button" type="submit">
            Search workers
          </button>

          <button type="button" className="tm-button"
            onClick={() => {
              setWorkerId('')
              setFilter('')
              setStatus('')
              setPage(0)
            }}>
            Reset filters
          </button>
        </form>

        <Resource resource={resource}>
          {data => (
            <>
              <p className="tm-muted">
                Sampled <DateValue value={data.sampledAt} />.
                Durable heartbeat timestamps are not proof of live
                Redis presence.
              </p>

              {data.content.length === 0 && (
                <Empty>No workers match the current filters.</Empty>
              )}

              <div className="tm-operations-grid">
                {data.content.map(worker => (
                  <article className="tm-subcard tm-stack"
                    key={worker.id}>
                    <div className="tm-toolbar tm-between">
                      <Link
                        className="tm-link"
                        to={`/workers/${worker.workerId}`}
                      >
                        {worker.workerName}
                      </Link>

                      <Status value={worker.status} />
                    </div>

                    <p className="tm-muted">
                      {worker.workerId} · v{worker.softwareVersion}
                    </p>

                    <Capacity
                      active={worker.activeJobs}
                      maximum={worker.maxConcurrentJobs}
                    />

                    <dl className="tm-account-grid">
                      <div>
                        <dt>Last heartbeat</dt>
                        <dd>
                          <DateValue value={worker.lastHeartbeatAt} />
                        </dd>
                      </div>

                      <div>
                        <dt>Heartbeat interval</dt>
                        <dd>{worker.heartbeatIntervalSeconds}s</dd>
                      </div>

                      <div>
                        <dt>Registered</dt>
                        <dd>
                          <DateValue value={worker.registeredAt} />
                        </dd>
                      </div>

                      <div>
                        <dt>Disconnected</dt>
                        <dd>
                          <DateValue value={worker.disconnectedAt} />
                        </dd>
                      </div>
                    </dl>

                    {worker.heartbeatOverdue && (
                      <Alert>
                        Durable heartbeat is overdue.
                      </Alert>
                    )}
                  </article>
                ))}
              </div>

              <Pagination
                page={page}
                previous={data.hasPrevious}
                next={data.hasNext && page < 1000}
                onPrevious={() => setPage(value => Math.max(0, value - 1))}
                onNext={() => setPage(value => value + 1)}
              />
            </>
          )}
        </Resource>
      </section>
    </>
  )
}

export function WorkerPage() {
  const { workerId } = useParams()

  if (!validWorkerId(workerId)) {
    return <Alert>Invalid worker identifier.</Alert>
  }

  return <WorkerDetails key={workerId} workerId={workerId!} />
}

export function WorkerDetails({
  workerId,
}: {
  workerId: string
}) {
  const resource = useResource<WorkerState>(
    `/admin/workers/${workerId}`,
  )

  return (
    <>
      <Link to="/workers" className="tm-link">Back to workers</Link>

      <div className="tm-section">
        <PageHeading
          title="Worker details"
          description={workerId}
        />
      </div>

      <section className="tm-card tm-stack">
        <Resource resource={resource}>
          {worker => (
            <WorkerControls
              worker={worker}
              reload={resource.reload}
            />
          )}
        </Resource>
      </section>
    </>
  )
}

export function WorkerControls({
  worker,
  reload,
}: {
  worker: WorkerState
  reload: () => void
}) {
  const { accessToken, user } = useWorkspaceSession()
  const command = useCommand()

  return (
    <>
      <Feedback command={command} />

      <div className="tm-toolbar">
        <Status value={worker.status} />

        <button className="tm-button" onClick={reload}>
          Refresh worker
        </button>

        {user.role === 'ADMIN' && canDrain(worker) && (
          <Action
            busy={command.busy}
            confirmation={
              `Drain ${worker.workerId}? New distributed work ` +
              'will no longer be admitted to this instance.'
            }
            onAction={() => {
              void command.run(
                () => write<WorkerState>(
                  accessToken,
                  'post',
                  `/admin/workers/${worker.workerId}/drain`,
                  drainBody(worker),
                ),
                'Worker drain requested.',
                reload,
              )
            }}
          >
            Drain worker
          </Action>
        )}
      </div>

      <Capacity
        active={worker.activeJobs}
        maximum={worker.maxConcurrentJobs}
      />

      <dl className="tm-account-grid">
        <div>
          <dt>Worker identifier</dt>
          <dd>{worker.workerId}</dd>
        </div>

        <div>
          <dt>Instance UUID</dt>
          <dd>{worker.instanceId}</dd>
        </div>

        <div>
          <dt>Record version</dt>
          <dd>{worker.version}</dd>
        </div>

        <div>
          <dt>Registration ID</dt>
          <dd>{worker.id}</dd>
        </div>
      </dl>

      <p className="tm-muted">
        Draining prevents new admissions. It does not forcibly
        terminate existing executions or delete worker records.
        Refresh this page before retrying a version conflict.
      </p>
    </>
  )
}
