import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'

import { Alert, PageHeading } from '../../components/Feedback'

import { useResource } from '../workspace/workspaceHooks'
import { isUuid, query } from '../workspace/workspaceApi'

import {
  DateValue,
  Empty,
  JsonView,
  Options,
  Pagination,
  Resource,
  Status,
} from '../workspace/WorkspaceParts'

import {
  AUDIT_ACTORS,
  AUDIT_OUTCOMES,
} from './operationsTypes'

import type {
  AuditSummary,
  AuditDetail,
  Slice,
} from './operationsTypes'

export default function AuditPage() {
  const [filters, setFilters] =
    useState<Record<string, string>>({})

  const [page, setPage] = useState(0)

  const resource = useResource<Slice<AuditSummary>>(
    query('/admin/audit-logs', {
      ...filters,
      page,
      size: 20,
    }),
  )

  return (
    <>
      <PageHeading
        title="Audit logs"
        description="Inspect administrative actions and recorded security events."
      />

      <section className="tm-card tm-stack">
        <p className="tm-muted">
          Filters are exact matches. Viewing audit history
          creates an audit access record, so automatic
          refresh is deliberately disabled.
        </p>

        <form
          className="tm-form-grid"
          onSubmit={event => {
            event.preventDefault()

            const data = new FormData(event.currentTarget)

            setFilters(
              Object.fromEntries(
                Array.from(data.entries()).map(
                  ([key, value]) => [key, String(value).trim()],
                ),
              ),
            )

            setPage(0)
          }}
          onReset={() => {
            setFilters({})
            setPage(0)
          }}
        >
          <label className="tm-field">
            Actor type
            <select name="actorType">
              <option value="">All actor types</option>
              <Options values={AUDIT_ACTORS} />
            </select>
          </label>

          <label className="tm-field">
            Actor user ID
            <input name="actorUserId" type="number" min={1} />
          </label>

          <label className="tm-field">
            Action
            <input name="action" maxLength={100}
              placeholder="WORKER_DRAINING"
            />
          </label>

          <label className="tm-field">
            Outcome
            <select name="outcome">
              <option value="">All outcomes</option>
              <Options values={AUDIT_OUTCOMES} />
            </select>
          </label>

          <label className="tm-field">
            Resource type
            <input name="resourceType" maxLength={100} />
          </label>

          <label className="tm-field">
            Resource ID
            <input name="resourceId" maxLength={150} />
          </label>

          <label className="tm-field tm-field-wide">
            Correlation UUID
            <input name="correlationId" maxLength={36} />
          </label>

          <label className="tm-field">
            From (UTC, inclusive)
            <input name="from"
              placeholder="2026-12-01T00:00:00Z"
            />
          </label>

          <label className="tm-field">
            To (UTC, exclusive)
            <input name="to"
              placeholder="2027-01-01T00:00:00Z"
            />
          </label>

          <div className="tm-toolbar tm-field-wide">
            <button className="tm-button tm-primary" type="submit">
              Apply audit filters
            </button>

            <button className="tm-button" type="reset">
              Reset filters
            </button>

            <button className="tm-button" type="button"
              onClick={resource.reload}>
              Refresh audit history
            </button>
          </div>
        </form>

        <Resource resource={resource}>
          {data => (
            <>
              {data.content.length === 0 ? (
                <Empty>No audit records match these filters.</Empty>
              ) : (
                <div className="tm-table-scroll">
                  <table className="tm-table">
                    <thead>
                      <tr>
                        <th>Action</th>
                        <th>Actor</th>
                        <th>Resource</th>
                        <th>Outcome</th>
                        <th>Occurred</th>
                      </tr>
                    </thead>

                    <tbody>
                      {data.content.map(item => (
                        <tr key={item.auditId}>
                          <td>
                            <Link className="tm-link"
                              to={`/audit-logs/${item.auditId}`}>
                              {item.action}
                            </Link>
                          </td>

                          <td>{item.actorIdentifier}</td>
                          <td>
                            {item.resourceType}
                            {item.resourceId ? ` #${item.resourceId}` : ''}
                          </td>
                          <td><Status value={item.outcome} /></td>
                          <td><DateValue value={item.occurredAt} /></td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}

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

export function AuditDetailPage() {
  const { auditId } = useParams()

  if (!isUuid(auditId)) {
    return <Alert>Invalid audit identifier.</Alert>
  }

  return <AuditDetails key={auditId} auditId={auditId!} />
}

export function AuditDetails({
  auditId,
}: {
  auditId: string
}) {
  const resource = useResource<AuditDetail>(
    `/admin/audit-logs/${auditId}`,
  )

  return (
    <>
      <Link to="/audit-logs" className="tm-link">
        Back to audit logs
      </Link>

      <div className="tm-section">
        <PageHeading title="Audit event" description={auditId} />
      </div>

      <section className="tm-card tm-stack">
        <Resource resource={resource}>
          {detail => (
            <>
              <div className="tm-toolbar">
                <strong>{detail.summary.action}</strong>
                <Status value={detail.summary.outcome} />
              </div>

              <p>{detail.summary.description}</p>

              <dl className="tm-account-grid">
                <div><dt>Actor type</dt><dd>
                  {detail.summary.actorType}
                </dd></div>

                <div><dt>Actor</dt><dd>
                  {detail.summary.actorIdentifier}
                </dd></div>

                <div><dt>Resource</dt><dd>
                  {detail.summary.resourceType}
                  {' '}{detail.summary.resourceId}
                </dd></div>

                <div><dt>Occurred</dt><dd>
                  <DateValue value={detail.summary.occurredAt} />
                </dd></div>

                <div><dt>Correlation ID</dt><dd>
                  {detail.summary.correlationId ?? 'None'}
                </dd></div>
              </dl>

              {detail.contentOmitted && (
                <Alert>
                  Some event content was omitted by the server.
                </Alert>
              )}

              <h2>Previous state</h2>
              <JsonView value={detail.previousState} />

              <h2>New state</h2>
              <JsonView value={detail.newState} />

              <h2>Metadata</h2>
              <JsonView value={detail.metadata} />
            </>
          )}
        </Resource>
      </section>
    </>
  )
}
