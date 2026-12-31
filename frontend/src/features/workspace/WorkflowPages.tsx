import { useRef, useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'

import { Alert, PageHeading } from '../../components/Feedback'

import type {
  CursorPage,
  Workflow,
  WorkflowGraph,
} from './contracts'

import {
  canWrite,
  InputError,
  isUuid,
  positiveId,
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
  Pagination,
  Resource,
  Status,
} from './WorkspaceParts'

export default function WorkflowsPage() {
  const { accessToken, user } = useWorkspaceSession()
  const navigate = useNavigate()
  const command = useCommand()

  const [target, setTarget] = useState('')
  const [cursors, setCursors] = useState([0])

  const request = useRef<{
    jobId: number
    requestId: string
  } | null>(null)

  const resource = useResource<CursorPage<Workflow>>(
    query('/workflows', {
      afterId: cursors.at(-1) ?? 0,
      limit: 20,
    }),
  )

  return (
    <>
      <PageHeading
        title="Workflows"
        description="Launch and monitor dependency-aware execution graphs."
      />

      <section className="tm-card tm-stack">
        <Feedback command={command} />

        {canWrite(user.role) && (
          <form className="tm-toolbar" onSubmit={event => {
            event.preventDefault()

            void command.run(async () => {
              const jobId = positiveId(target)

              if (!jobId) {
                throw new InputError('Enter a valid target job ID.')
              }

              if (request.current?.jobId !== jobId) {
                request.current = {
                  jobId,
                  requestId: crypto.randomUUID(),
                }
              }

              return write<Workflow>(
                accessToken, 'post', '/workflows',
                {
                  targetJobId: jobId,
                  requestId: request.current.requestId,
                },
              )
            }, 'Workflow accepted.', workflow => {
              request.current = null
              navigate(`/workflows/${workflow.workflowId}`)
            })
          }}>
            <label className="tm-field">
              Target job ID
              <input value={target}
                type="text"
                inputMode="numeric"
                placeholder="Enter target job ID"
                required disabled={command.busy}
                onChange={event => setTarget(event.target.value)}
              />
            </label>

            <button className="tm-button tm-primary" type="submit"
              disabled={command.busy}
            >
              Start workflow
            </button>
          </form>
        )}

        <button className="tm-button" onClick={resource.reload}>
          Refresh workflows
        </button>

        <Resource resource={resource}>
          {data => (
            <>
              {data.items.length === 0 ? (
                <Empty>No accessible workflow runs.</Empty>
              ) : (
                <div className="tm-table-scroll">
                  <table className="tm-table">
                    <thead>
                      <tr>
                        <th>Workflow</th>
                        <th>Target job</th>
                        <th>Status</th>
                        <th>Created</th>
                      </tr>
                    </thead>
                    <tbody>
                      {data.items.map(workflow => (
                        <tr key={workflow.workflowId}>
                          <td>
                            <Link className="tm-link"
                              to={`/workflows/${workflow.workflowId}`}>
                              {workflow.workflowId.slice(0, 8)}…
                            </Link>
                          </td>
                          <td>#{workflow.targetJobId}</td>
                          <td><Status value={workflow.status} /></td>
                          <td><DateValue value={workflow.createdAt} /></td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}

              <Pagination
                page={cursors.length - 1}
                previous={cursors.length > 1}
                next={data.nextCursor !== null}
                onPrevious={() => setCursors(value => value.slice(0, -1))}
                onNext={() => {
                  if (data.nextCursor !== null) {
                    setCursors(value => [...value, data.nextCursor!])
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

export function WorkflowPage() {
  const { workflowId } = useParams()

  if (!isUuid(workflowId)) {
    return <Alert>Invalid workflow identifier.</Alert>
  }

  return <WorkflowDetails key={workflowId} workflowId={workflowId!} />
}

export function WorkflowDetails({
  workflowId,
}: {
  workflowId: string
}) {
  const { user, accessToken } = useWorkspaceSession()
  const command = useCommand()

  const resource = useResource<WorkflowGraph>(
    `/workflows/${workflowId}/graph`,
    15000,
  )

  return (
    <>
      <Link to="/workflows" className="tm-link">
        Back to workflows
      </Link>

      <div className="tm-section">
        <PageHeading
          title="Workflow run"
          description={workflowId}
        />
      </div>

      <section className="tm-card tm-stack">
        <Feedback command={command} />

        <Resource resource={resource}>
          {graph => (
            <>
              <div className="tm-toolbar">
                <Status value={graph.workflow.status} />
                <span>Target job #{graph.workflow.targetJobId}</span>

                <button className="tm-button" onClick={resource.reload}>
                  Refresh workflow
                </button>

                {canWrite(user.role) &&
                  graph.workflow.status === 'RUNNING' && (
                  <Action
                    busy={command.busy}
                    confirmation="Request cancellation of this workflow?"
                    onAction={() => {
                      void command.run(
                        () => write<unknown>(
                          accessToken, 'post',
                          `/workflows/${workflowId}/cancel`,
                          versionBody(graph.workflow.version),
                        ),
                        'Workflow cancellation requested.',
                        resource.reload,
                      )
                    }}
                  >
                    Cancel workflow
                  </Action>
                )}
              </div>

              <p className="tm-muted">
                {graph.nodes.length} nodes · {graph.edges.length} edges
                · refreshed every 15 seconds
              </p>

              <h2>Execution graph</h2>

              <div className="tm-graph">
                {[...graph.nodes]
                  .sort((a, b) => a.topologicalIndex - b.topologicalIndex)
                  .map(node => (
                    <article className="tm-graph-node" key={node.jobId}>
                      <div className="tm-toolbar">
                        <small>Order {node.topologicalIndex + 1}</small>
                        <Status value={node.status} />
                      </div>

                      <strong>{node.snapshot.name}</strong>
                      <small className="tm-muted">Job #{node.jobId}</small>

                      <div className="tm-muted">
                        Prerequisites: {
                          graph.edges
                            .filter(edge => edge.jobId === node.jobId)
                            .map(edge =>
                              `#${edge.dependsOnJobId} (${edge.dependencyType})`,
                            ).join(', ') || 'None'
                        }
                      </div>

                      {node.executionId && (
                        <Link className="tm-link"
                          to={`/executions/${node.executionId}`}>
                          View execution
                        </Link>
                      )}

                      <small>
                        Completed: <DateValue value={node.completedAt} />
                      </small>
                    </article>
                  ))}
              </div>

              {graph.nodes.length === 0 && (
                <Empty>No graph nodes available.</Empty>
              )}

              <h2>Dependency edges</h2>

              <div className="tm-table-scroll">
                <table className="tm-table">
                  <thead>
                    <tr>
                      <th>Prerequisite job</th>
                      <th>Dependent job</th>
                      <th>Condition</th>
                    </tr>
                  </thead>
                  <tbody>
                    {graph.edges.map(edge => (
                      <tr key={`${edge.jobId}:${edge.dependsOnJobId}`}>
                        <td>#{edge.dependsOnJobId}</td>
                        <td>#{edge.jobId}</td>
                        <td>{edge.dependencyType}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </>
          )}
        </Resource>
      </section>
    </>
  )
}
