import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'

import { Alert, PageHeading } from '../../components/Feedback'

import { EXECUTION_STATUSES } from './contracts'
import type {
  Execution,
  Job,
  Page,
  LogPage,
} from './contracts'

import {
  canWrite,
  isUuid,
  query,
  versionBody,
  write,
} from './workspaceApi'

import {
  useResource,
  useCommand,
  useWorkspaceSession,
} from './workspaceHooks'

import {
  Action,
  DateValue,
  Empty,
  Feedback,
  JsonView,
  Options,
  Pagination,
  Resource,
  Status,
} from './WorkspaceParts'

export function ExecutionHistory({ job }: { job: Job }) {
  const { accessToken, user } = useWorkspaceSession()
  const command = useCommand()

  const [page, setPage] = useState(0)
  const [status, setStatus] = useState('')

  const resource = useResource<Page<Execution>>(
    query(`/jobs/${job.id}/executions`, {
      page, size: 20, status,
    }),
  )

  return (
    <section className="tm-card tm-stack">
      <h2>Execution history</h2>

      <Feedback command={command} />

      <div className="tm-toolbar">
        <label className="tm-field">
          Execution status
          <select value={status} onChange={event => {
            setStatus(event.target.value)
            setPage(0)
          }}>
            <option value="">All statuses</option>
            <Options values={EXECUTION_STATUSES} />
          </select>
        </label>

        <button className="tm-button" onClick={resource.reload}>
          Refresh
        </button>

        {canWrite(user.role) && job.status === 'ACTIVE' && (
          <Action
            busy={command.busy}
            confirmation={`Trigger ${job.name} now?`}
            onAction={() => {
              void command.run(
                () => write<Execution>(
                  accessToken, 'post',
                  `/jobs/${job.id}/executions`, undefined,
                ),
                'Execution triggered.',
                () => {
                  setPage(0)
                  setStatus('')
                  resource.reload()
                },
              )
            }}
          >
            Trigger execution
          </Action>
        )}
      </div>

      <Resource resource={resource}>
        {data => (
          <>
            {data.content.length === 0 ? (
              <Empty>No executions found.</Empty>
            ) : (
              <div className="tm-table-scroll">
                <table className="tm-table">
                  <thead>
                    <tr>
                      <th>Execution</th>
                      <th>Status</th>
                      <th>Trigger</th>
                      <th>Attempts</th>
                      <th>Created</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.content.map(item => (
                      <tr key={item.executionId}>
                        <td>
                          <Link
                            className="tm-link"
                            to={`/executions/${item.executionId}`}
                          >
                            {item.executionId.slice(0, 8)}…
                          </Link>
                        </td>
                        <td><Status value={item.status} /></td>
                        <td>{item.triggerType}</td>
                        <td>{item.attemptCount}/{item.maxRetries + 1}</td>
                        <td><DateValue value={item.createdAt} /></td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            <Pagination
              page={page}
              previous={page > 0}
              next={!data.last}
              onPrevious={() => setPage(value => Math.max(0, value - 1))}
              onNext={() => setPage(value => value + 1)}
            />
          </>
        )}
      </Resource>
    </section>
  )
}

export function ExecutionPage() {
  const { executionId } = useParams()

  if (!isUuid(executionId)) {
    return <Alert>Invalid execution identifier.</Alert>
  }

  return (
    <ExecutionDetails
      key={executionId}
      executionId={executionId!}
    />
  )
}

export function ExecutionDetails({
  executionId,
}: {
  executionId: string
}) {
  const { user, accessToken } = useWorkspaceSession()
  const command = useCommand()

  const resource = useResource<Execution>(
    `/executions/${executionId}`,
    15000,
  )

  const [logPage, setLogPage] = useState(0)

  const logs = useResource<LogPage>(
    query(`/executions/${executionId}/logs`, {
      page: logPage, size: 50,
    }),
    15000,
  )

  return (
    <>
      <PageHeading
        title="Execution details"
        description={executionId}
      />

      <div className="tm-card tm-stack">
        <Feedback command={command} />

        <Resource resource={resource}>
          {execution => (
            <>
              <div className="tm-toolbar">
                <Status value={execution.status} />

                <Link className="tm-link"
                  to={`/jobs/${execution.jobId}/executions`}>
                  Back to execution history
                </Link>

                <button className="tm-button" onClick={() => {
                  resource.reload()
                  logs.reload()
                }}>
                  Refresh execution
                </button>

                {canWrite(user.role) &&
                  ['SCHEDULED', 'QUEUED', 'RUNNING', 'RETRY_SCHEDULED']
                    .includes(execution.status) && (
                  <Action
                    busy={command.busy}
                    confirmation="Request cancellation of this execution?"
                    onAction={() => {
                      void command.run(
                        () => write<Execution>(
                          accessToken, 'post',
                          `/executions/${executionId}/cancel`,
                          versionBody(execution.version),
                        ),
                        'Cancellation request accepted.',
                        resource.reload,
                      )
                    }}
                  >
                    Cancel execution
                  </Action>
                )}

                {canWrite(user.role) &&
                  ['FAILED', 'TIMED_OUT'].includes(execution.status) && (
                  <Action
                    busy={command.busy}
                    confirmation="Request another execution attempt?"
                    onAction={() => {
                      void command.run(
                        () => write<Execution>(
                          accessToken, 'post',
                          `/executions/${executionId}/retry`,
                          versionBody(execution.version),
                        ),
                        'Retry request accepted.',
                        resource.reload,
                      )
                    }}
                  >
                    Retry execution
                  </Action>
                )}
              </div>

              <dl className="tm-account-grid">
                <div><dt>Job</dt><dd>#{execution.jobId}</dd></div>
                <div><dt>Attempts</dt><dd>
                  {execution.attemptCount}/{execution.maxRetries + 1}
                </dd></div>
                <div><dt>Version</dt><dd>{execution.version}</dd></div>
                <div><dt>Trigger</dt><dd>{execution.triggerType}</dd></div>
                <div><dt>Started</dt><dd>
                  <DateValue value={execution.startedAt} />
                </dd></div>
                <div><dt>Completed</dt><dd>
                  <DateValue value={execution.completedAt} />
                </dd></div>
                <div><dt>Next retry</dt><dd>
                  <DateValue value={execution.nextRetryAt} />
                </dd></div>
              </dl>

              {execution.errorMessage && (
                <Alert>{execution.errorMessage}</Alert>
              )}

              <h2>Input payload</h2>
              <JsonView value={execution.payload} />

              <h2>Result</h2>
              <JsonView value={execution.resultPayload} />
            </>
          )}
        </Resource>
      </div>

      <section className="tm-card tm-stack tm-section">
        <h2>Structured execution logs</h2>

        <p className="tm-muted">
          Automatically refreshed every 15 seconds.
        </p>

        <Resource resource={logs}>
          {data => (
            <>
              {data.content.length === 0 && (
                <Empty>No persisted execution logs.</Empty>
              )}

              {data.content.map(log => (
                <article className="tm-log" key={log.logId}>
                  <small>
                    <DateValue value={log.loggedAt} />
                    {' · '}{log.level}{' · '}{log.source}
                  </small>

                  <p>{log.message}</p>

                  <details>
                    <summary>Context</summary>
                    <JsonView value={log.context} />
                  </details>
                </article>
              ))}

              <Pagination
                page={logPage}
                previous={data.hasPrevious}
                next={data.hasNext && logPage < 1000}
                onPrevious={() => setLogPage(value => Math.max(0, value - 1))}
                onNext={() => setLogPage(value => value + 1)}
              />
            </>
          )}
        </Resource>
      </section>
    </>
  )
}
