import { useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'

import { PageHeading, Alert } from '../../components/Feedback'

import {
  JOB_STATUSES,
  JOB_TYPES,
  PRIORITIES,
} from './contracts'

import type { Job, Page } from './contracts'

import { canWrite, query, write } from './workspaceApi'

import {
  useResource,
  useCommand,
  useWorkspaceSession,
} from './workspaceHooks'

import {
  Resource,
  Status,
  Options,
  Pagination,
  DateValue,
  Empty,
  Feedback,
} from './WorkspaceParts'

import JobForm from './JobForm'

type Mode = 'jobs' | 'schedules' | 'executions'

export default function JobsPage({
  mode = 'jobs',
}: {
  mode?: Mode
}) {
  const { user } = useWorkspaceSession()

  const [search, setSearch] = useState('')
  const [filters, setFilters] = useState({
    search: '', status: '', jobType: '', priority: '',
  })

  const [page, setPage] = useState(0)

  const resource = useResource<Page<Job>>(
    query('/jobs', {
      ...filters,
      page,
      size: 20,
    }),
  )

  const title = mode === 'jobs'
    ? 'Jobs'
    : mode === 'schedules' ? 'Schedules' : 'Executions'

  return (
    <>
      <PageHeading
        title={title}
        description={mode === 'jobs'
          ? 'Manage durable distributed job definitions.'
          : 'Select a job to inspect its associated records.'}
      />

      <section className="tm-card tm-stack">
        <div className="tm-toolbar">
          {mode === 'jobs' && canWrite(user.role) && (
            <Link to="/jobs/new" className="tm-button tm-primary">
              Create job
            </Link>
          )}

          <button className="tm-button" onClick={resource.reload}>
            Refresh
          </button>
        </div>

        <form
          className="tm-toolbar"
          onSubmit={event => {
            event.preventDefault()
            setPage(0)
            setFilters(previous => ({
              ...previous,
              search: search.trim(),
            }))
          }}
        >
          <label className="tm-field">
            Search jobs
            <input
              value={search}
              maxLength={150}
              onChange={event => setSearch(event.target.value)}
              placeholder="Job name"
            />
          </label>

          <label className="tm-field">
            Status
            <select
              value={filters.status}
              onChange={event => {
                setPage(0)
                setFilters(previous => ({
                  ...previous, status: event.target.value,
                }))
              }}
            >
              <option value="">All statuses</option>
              <Options values={JOB_STATUSES} />
            </select>
          </label>

          <label className="tm-field">
            Job type
            <select
              value={filters.jobType}
              onChange={event => {
                setPage(0)
                setFilters(previous => ({
                  ...previous, jobType: event.target.value,
                }))
              }}
            >
              <option value="">All types</option>
              <Options values={JOB_TYPES} />
            </select>
          </label>

          <label className="tm-field">
            Priority
            <select
              value={filters.priority}
              onChange={event => {
                setPage(0)
                setFilters(previous => ({
                  ...previous, priority: event.target.value,
                }))
              }}
            >
              <option value="">All priorities</option>
              <Options values={PRIORITIES} />
            </select>
          </label>

          <button type="submit" className="tm-button">
            Search
          </button>

          <button type="button" className="tm-button"
            onClick={() => {
              setSearch('')
              setPage(0)
              setFilters({
                search: '', status: '', jobType: '', priority: '',
              })
            }}
          >
            Reset filters
          </button>
        </form>

        <Resource resource={resource}>
          {data => (
            <>
              <p className="tm-muted">
                {data.totalElements} accessible jobs
              </p>

              {data.content.length === 0 ? (
                <Empty>No jobs match the current filters.</Empty>
              ) : (
                <div className="tm-table-scroll">
                  <table className="tm-table">
                    <thead>
                      <tr>
                        <th>Job name</th>
                        <th>Type</th>
                        <th>Status</th>
                        <th>Priority</th>
                        <th>Updated</th>
                      </tr>
                    </thead>
                    <tbody>
                      {data.content.map(job => (
                        <tr key={job.id}>
                          <td>
                            <Link className="tm-link" to={
                              `/jobs/${job.id}` +
                              (mode === 'jobs' ? '' : `/${mode}`)
                            }>
                              {job.name}
                            </Link>
                            <small className="tm-muted">#{job.id}</small>
                          </td>
                          <td>{job.jobType.replaceAll('_', ' ')}</td>
                          <td><Status value={job.status} /></td>
                          <td>{job.priority}</td>
                          <td><DateValue value={job.updatedAt} /></td>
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
    </>
  )
}

export function CreateJobPage() {
  const { user, accessToken } = useWorkspaceSession()
  const command = useCommand()
  const navigate = useNavigate()

  if (!canWrite(user.role)) {
    return <Alert>Job creation requires write access.</Alert>
  }

  return (
    <>
      <PageHeading
        title="Create job"
        description="Configure a new job definition and its retry policy."
      />

      <section className="tm-card tm-stack">
        <Feedback command={command} />

        <JobForm busy={command.busy}
          onSave={configuration => {
            void command.run(
              () => write<Job>(
                accessToken, 'post', '/jobs', configuration(),
              ),
              'Job created.',
              job => navigate(`/jobs/${job.id}`),
            )
          }}
        />

        <Link to="/jobs" className="tm-link">Back to jobs</Link>
      </section>
    </>
  )
}
