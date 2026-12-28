import { useRef, useState } from 'react'
import { Link, useParams } from 'react-router-dom'

import { Alert, PageHeading } from '../../components/Feedback'

import {
  useResource,
  useCommand,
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
  canWrite,
  isUuid,
  query,
  write,
} from '../workspace/workspaceApi'

import type {
  DeadLetter,
  DeadLetterPage,
  ReplayResponse,
} from './operationsTypes'

export default function DeadLettersPage() {
  const [status, setStatus] = useState('')
  const [jobId, setJobId] = useState('')
  const [filter, setFilter] = useState('')

  const [cursors, setCursors] =
    useState<(string | null)[]>([null])

  const resource = useResource<DeadLetterPage>(
    query('/dead-letters', {
      status,
      jobId: filter,
      afterExecutionId: cursors.at(-1),
      limit: 25,
    }),
  )

  return (
    <>
      <PageHeading
        title="Dead letters"
        description="Inspect terminal failures and replay eligible executions."
      />

      <section className="tm-card tm-stack">
        <form className="tm-toolbar" onSubmit={event => {
          event.preventDefault()
          setFilter(jobId.trim())
          setCursors([null])
        }}>
          <label className="tm-field">
            Job ID
            <input
              type="number"
              min={1}
              value={jobId}
              onChange={event => setJobId(event.target.value)}
            />
          </label>

          <label className="tm-field">
            Dead-letter status
            <select value={status} onChange={event => {
              setStatus(event.target.value)
              setCursors([null])
            }}>
              <option value="">All statuses</option>
              <Options values={['OPEN', 'REPLAYED']} />
            </select>
          </label>

          <button className="tm-button" type="submit">
            Apply filters
          </button>

          <button type="button" className="tm-button"
            onClick={resource.reload}>
            Refresh
          </button>
        </form>

        <Resource resource={resource}>
          {data => (
            <>
              {data.entries.length === 0 ? (
                <Empty>No accessible dead-letter entries.</Empty>
              ) : (
                <div className="tm-table-scroll">
                  <table className="tm-table">
                    <thead>
                      <tr>
                        <th>Execution</th>
                        <th>Job</th>
                        <th>Failure</th>
                        <th>Status</th>
                        <th>Attempts</th>
                        <th>Dead-lettered</th>
                      </tr>
                    </thead>

                    <tbody>
                      {data.entries.map(entry => (
                        <tr key={entry.executionId}>
                          <td>
                            <Link className="tm-link"
                              to={`/dead-letters/${entry.executionId}`}>
                              {entry.executionId.slice(0, 8)}…
                            </Link>
                          </td>

                          <td>
                            <Link to={`/jobs/${entry.jobId}`}
                              className="tm-link">
                              #{entry.jobId}
                            </Link>
                          </td>

                          <td>{entry.failureCode}</td>
                          <td><Status value={entry.status} /></td>
                          <td>
                            {entry.attemptCount}/{entry.maximumAttempts}
                          </td>
                          <td>
                            <DateValue value={entry.deadLetteredAt} />
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}

              <Pagination
                page={cursors.length - 1}
                previous={cursors.length > 1}
                next={data.hasMore && data.nextCursor !== null}
                onPrevious={() => setCursors(value => value.slice(0, -1))}
                onNext={() => {
                  if (data.nextCursor) {
                    setCursors(value => [...value, data.nextCursor])
                  }
                }}
              />
            </>
          )}
        </Resource>
      </section>
    </>
  )
}

export function DeadLetterPageView() {
  const { executionId } = useParams()

  if (!isUuid(executionId)) {
    return <Alert>Invalid execution identifier.</Alert>
  }

  return (
    <DeadLetterDetails
      key={executionId}
      executionId={executionId!}
    />
  )
}

export function DeadLetterDetails({
  executionId,
}: {
  executionId: string
}) {
  const resource = useResource<DeadLetter>(
    `/dead-letters/${executionId}`,
  )

  return (
    <>
      <Link className="tm-link" to="/dead-letters">
        Back to dead letters
      </Link>

      <div className="tm-section">
        <PageHeading
          title="Dead-letter details"
          description={executionId}
        />
      </div>

      <section className="tm-card tm-stack">
        <Resource resource={resource}>
          {entry => (
            <DeadLetterControls
              entry={entry}
              reload={resource.reload}
            />
          )}
        </Resource>
      </section>
    </>
  )
}

export function DeadLetterControls({
  entry,
  reload,
}: {
  entry: DeadLetter
  reload: () => void
}) {
  const { accessToken, user } = useWorkspaceSession()
  const command = useCommand()

  const request = useRef<{
    executionId: string
    requestId: string
  } | null>(null)

  return (
    <>
      <Feedback command={command} />

      <div className="tm-toolbar">
        <Status value={entry.status} />

        <button className="tm-button" onClick={reload}>
          Refresh entry
        </button>

        {canWrite(user.role) && entry.status === 'OPEN' && (
          <Action
            busy={command.busy}
            confirmation={
              'Replay this terminal execution? A replacement ' +
              'execution will be created if the parent job is active.'
            }
            onAction={() => {
              void command.run(async () => {
                if (request.current?.executionId !== entry.executionId) {
                  request.current = {
                    executionId: entry.executionId,
                    requestId: crypto.randomUUID(),
                  }
                }

                return write<ReplayResponse>(
                  accessToken,
                  'post',
                  `/dead-letters/${entry.executionId}/replay`,
                  {
                    requestId: request.current.requestId,
                    expectedVersion: entry.version,
                  },
                )
              }, 'Replay accepted.', reload)
            }}
          >
            Replay execution
          </Action>
        )}
      </div>

      <h2>Failure summary</h2>

      <Alert>
        {entry.failureCode}: {entry.failureDescription}
      </Alert>

      <dl className="tm-account-grid">
        <div><dt>Job</dt><dd>#{entry.jobId}</dd></div>
        <div><dt>Job type</dt><dd>{entry.jobType}</dd></div>
        <div><dt>Engine</dt><dd>{entry.executionEngine}</dd></div>
        <div><dt>Priority</dt><dd>{entry.priority}</dd></div>
        <div><dt>Attempts</dt><dd>
          {entry.attemptCount}/{entry.maximumAttempts}
        </dd></div>
        <div><dt>Retry strategy</dt><dd>{entry.retryStrategy}</dd></div>
        <div><dt>Retry delay</dt><dd>{entry.retryDelaySeconds}s</dd></div>
        <div><dt>Version</dt><dd>{entry.version}</dd></div>
        <div><dt>Dead-lettered</dt><dd>
          <DateValue value={entry.deadLetteredAt} />
        </dd></div>
      </dl>

      <h2>Execution lineage</h2>

      <div className="tm-subcard tm-stack">
        <strong>Original execution</strong>

        <Link className="tm-link"
          to={`/executions/${entry.executionId}`}>
          {entry.executionId}
        </Link>

        {entry.replayExecutionId ? (
          <>
            <strong>Replacement execution</strong>

            <Link className="tm-link"
              to={`/executions/${entry.replayExecutionId}`}>
              {entry.replayExecutionId}
            </Link>

            <small>
              Replayed <DateValue value={entry.replayedAt} />
            </small>
          </>
        ) : (
          <p className="tm-muted">
            No replacement execution has been recorded.
          </p>
        )}
      </div>

      <p className="tm-muted">
        Replay retains the request UUID for repeated submissions
        while this entry remains mounted. The original execution
        and its failure history are preserved by the backend.
      </p>
    </>
  )
}
