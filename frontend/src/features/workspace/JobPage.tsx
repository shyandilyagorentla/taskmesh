import { useState } from 'react'
import { Link, NavLink, useParams } from 'react-router-dom'

import { Alert, PageHeading } from '../../components/Feedback'

import type { Job } from './contracts'

import {
  canWrite,
  positiveId,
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
  Feedback,
  JsonView,
  Resource,
  Status,
} from './WorkspaceParts'

import JobForm from './JobForm'
import SchedulePanel from './SchedulePanel'
import DependencyPanel from './DependencyPanel'
import { ExecutionHistory } from './ExecutionPages'

type Section = 'overview' | 'executions' | 'schedules' | 'dependencies'

export default function JobPage({
  section = 'overview',
}: {
  section?: Section
}) {
  const { jobId } = useParams()
  const id = positiveId(jobId)

  if (!id) return <Alert>Invalid job identifier.</Alert>

  return (
    <JobWorkspace key={`${id}:${section}`} id={id} section={section} />
  )
}

function JobWorkspace({
  id, section,
}: {
  id: number
  section: Section
}) {
  const resource = useResource<Job>(`/jobs/${id}`)

  return (
    <>
      <Link to="/jobs" className="tm-link">Back to jobs</Link>

      <Resource resource={resource}>
        {job => (
          <>
            <div className="tm-section">
              <PageHeading
                title={job.name}
                description={`Job #${job.id} · ${job.jobType.replaceAll('_', ' ')}`}
              />
            </div>

            <nav aria-label="Job workspace" className="tm-tabs">
              {[
                ['Overview', `/jobs/${id}`],
                ['Executions', `/jobs/${id}/executions`],
                ['Schedules', `/jobs/${id}/schedules`],
                ['Dependencies', `/jobs/${id}/dependencies`],
              ].map(([label, path]) => (
                <NavLink to={path} key={path} end
                  className={({ isActive }) =>
                    `tm-tab ${isActive ? 'tm-tab-active' : ''}`}
                >
                  {label}
                </NavLink>
              ))}
            </nav>

            {section === 'overview' && (
              <JobOverview job={job} reload={resource.reload} />
            )}
            {section === 'executions' && <ExecutionHistory job={job} />}
            {section === 'schedules' && <SchedulePanel job={job} />}
            {section === 'dependencies' && <DependencyPanel job={job} />}
          </>
        )}
      </Resource>
    </>
  )
}

export function JobOverview({
  job, reload,
}: {
  job: Job
  reload: () => void
}) {
  const { user, accessToken } = useWorkspaceSession()
  const writable = canWrite(user.role)

  const command = useCommand()
  const [editing, setEditing] = useState(false)

  const editable = writable && ['DRAFT', 'PAUSED'].includes(job.status)

  const actions = [
    ...(job.status === 'DRAFT' ? ['activate'] : []),
    ...(job.status === 'ACTIVE' ? ['pause'] : []),
    ...(job.status === 'PAUSED' ? ['resume'] : []),
    ...(job.status !== 'ARCHIVED' ? ['archive'] : []),
  ]

  return (
    <section className="tm-card tm-stack">
      <Feedback command={command} />

      <div className="tm-toolbar">
        <Status value={job.status} />

        <button className="tm-button" onClick={reload}>
          Refresh
        </button>

        {editable && (
          <button className="tm-button"
            disabled={command.busy}
            onClick={() => setEditing(value => !value)}
          >
            {editing ? 'Close editor' : 'Edit job'}
          </button>
        )}

        {writable && actions.map(action => (
          <Action
            key={action}
            busy={command.busy}
            confirmation={`${action} job "${job.name}"?`}
            onAction={() => {
              void command.run(
                () => write<Job>(
                  accessToken, 'post',
                  `/jobs/${job.id}/${action}`,
                  versionBody(job.version),
                ),
                'Job lifecycle updated.',
                () => {
                  setEditing(false)
                  reload()
                },
              )
            }}
          >
            {action.charAt(0).toUpperCase() + action.slice(1)}
          </Action>
        ))}
      </div>

      {editing && editable ? (
        <JobForm key={job.version} initial={job} busy={command.busy}
          onSave={configuration => {
            void command.run(
              () => write<Job>(
                accessToken, 'put', `/jobs/${job.id}`,
                {
                  configuration: configuration(),
                  expectedVersion: job.version,
                },
              ),
              'Job configuration saved.',
              () => {
                setEditing(false)
                reload()
              },
            )
          }}
        />
      ) : (
        <>
          <p>{job.description || 'No job description.'}</p>

          <dl className="tm-account-grid">
            <div><dt>Priority</dt><dd>{job.priority}</dd></div>
            <div><dt>Owner ID</dt><dd>{job.createdBy}</dd></div>
            <div><dt>Version</dt><dd>{job.version}</dd></div>
            <div><dt>Timeout</dt><dd>{job.timeoutSeconds} seconds</dd></div>
            <div><dt>Maximum retries</dt><dd>{job.maxRetries}</dd></div>
            <div><dt>Retry strategy</dt><dd>{job.retryStrategy}</dd></div>
            <div><dt>Retry delay</dt><dd>{job.retryDelaySeconds}s</dd></div>
            <div><dt>Maximum delay</dt><dd>{job.retryMaxDelaySeconds}s</dd></div>
            <div><dt>Jitter</dt><dd>{job.retryJitterPercent}%</dd></div>
            <div><dt>Created</dt><dd><DateValue value={job.createdAt} /></dd></div>
          </dl>

          <h2>Job payload</h2>
          <JsonView value={job.payload} />
        </>
      )}
    </section>
  )
}
