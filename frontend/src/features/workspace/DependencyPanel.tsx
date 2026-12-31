import { useState } from 'react'

import { DEPENDENCY_TYPES } from './contracts'

import type {
  CursorPage,
  Dependency,
  Job,
} from './contracts'

import {
  canWrite,
  InputError,
  positiveId,
  query,
  write,
} from './workspaceApi'

import {
  useResource,
  useCommand,
  useWorkspaceSession,
} from './workspaceHooks'

import {
  Empty,
  Feedback,
  Options,
  Pagination,
  Resource,
  Status,
} from './WorkspaceParts'

export default function DependencyPanel({ job }: { job: Job }) {
  const { accessToken, user } = useWorkspaceSession()
  const writable = canWrite(user.role) && job.status !== 'ARCHIVED'

  const command = useCommand()
  const [cursors, setCursors] = useState([0])

  const resource = useResource<CursorPage<Dependency>>(
    query(`/jobs/${job.id}/dependencies`, {
      afterId: cursors.at(-1) ?? 0,
      limit: 20,
    }),
  )

  return (
    <section className="tm-card tm-stack">
      <h2>Job dependencies</h2>

      <p className="tm-muted">
        Configure prerequisite jobs. The backend validates
        ownership, duplicate edges and dependency cycles.
      </p>

      <Feedback command={command} />

      <button className="tm-button" onClick={resource.reload}>
        Refresh dependencies
      </button>

      {writable && (
        <form onSubmit={event => {
          event.preventDefault()

          const form = new FormData(event.currentTarget)

          void command.run(async () => {
            const dependsOnJobId = positiveId(
              String(form.get('dependsOnJobId') ?? ''),
            )

            if (!dependsOnJobId || dependsOnJobId === job.id) {
              throw new InputError(
                'Enter a valid prerequisite job ID different from this job.',
              )
            }

            return write<Dependency>(
              accessToken, 'post', '/dependencies',
              {
                jobId: job.id,
                dependsOnJobId,
                dependencyType: form.get('dependencyType'),
                enabled: form.get('enabled') === 'on',
              },
            )
          }, 'Dependency created.', () => {
            setCursors([0])
            resource.reload()
          })
        }}>
          <fieldset className="tm-toolbar" disabled={command.busy}>
            <label className="tm-field">
              Prerequisite job ID
              <input name="dependsOnJobId"
                type="text"
                inputMode="numeric"
                placeholder="Enter job ID"
                required
              />
            </label>

            <label className="tm-field">
              Dependency condition
              <select name="dependencyType">
                <Options values={DEPENDENCY_TYPES} />
              </select>
            </label>

            <label className="tm-checkbox">
              <input type="checkbox" name="enabled" defaultChecked />
              Enabled
            </label>

            <button className="tm-button tm-primary" type="submit">
              Add dependency
            </button>
          </fieldset>
        </form>
      )}

      <Resource resource={resource}>
        {data => (
          <>
            {data.items.length === 0 && (
              <Empty>No prerequisite jobs configured.</Empty>
            )}

            {data.items.map(dependency => (
              <article
                key={`${dependency.id}:${dependency.version}`}
                className="tm-subcard tm-stack"
              >
                <div className="tm-toolbar">
                  <strong>Depends on job #{dependency.dependsOnJobId}</strong>
                  <Status value={dependency.enabled ? 'ENABLED' : 'DISABLED'} />
                  <span>{dependency.dependencyType}</span>
                </div>

                {writable && (
                  <form onSubmit={event => {
                    event.preventDefault()

                    const form = new FormData(event.currentTarget)

                    void command.run(
                      () => write<Dependency>(
                        accessToken, 'put',
                        `/dependencies/${dependency.id}`,
                        {
                          expectedVersion: dependency.version,
                          dependencyType: form.get('dependencyType'),
                          enabled: form.get('enabled') === 'on',
                        },
                      ),
                      'Dependency updated.',
                      resource.reload,
                    )
                  }}>
                    <fieldset disabled={command.busy} className="tm-toolbar">
                      <label className="tm-field">
                        Condition
                        <select name="dependencyType"
                          defaultValue={dependency.dependencyType}
                        >
                          <Options values={DEPENDENCY_TYPES} />
                        </select>
                      </label>

                      <label className="tm-checkbox">
                        <input name="enabled" type="checkbox"
                          defaultChecked={dependency.enabled}
                        />
                        Enabled
                      </label>

                      <button className="tm-button" type="submit">
                        Save dependency
                      </button>
                    </fieldset>
                  </form>
                )}
              </article>
            ))}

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
  )
}
