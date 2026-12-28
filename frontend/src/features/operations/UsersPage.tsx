import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'

import { Alert, PageHeading } from '../../components/Feedback'

import {
  useResource,
  useCommand,
  useWorkspaceSession,
} from '../workspace/workspaceHooks'

import {
  positiveId,
  query,
  write,
} from '../workspace/workspaceApi'

import {
  DateValue,
  Empty,
  Feedback,
  Options,
  Pagination,
  Resource,
  Status,
} from '../workspace/WorkspaceParts'

import type { Page } from '../workspace/contracts'
import type { Role } from '../../auth/authTypes'

import { ROLES } from './operationsTypes'
import type { ManagedUser } from './operationsTypes'

export default function UsersPage() {
  const [role, setRole] = useState('')
  const [enabled, setEnabled] = useState('')
  const [page, setPage] = useState(0)

  const resource = useResource<Page<ManagedUser>>(
    query('/admin/users', {
      role, enabled, page, size: 20,
    }),
  )

  return (
    <>
      <PageHeading
        title="User management"
        description="Manage account roles and enabled status."
      />

      <section className="tm-card tm-stack">
        <div className="tm-toolbar">
          <label className="tm-field">
            Account role
            <select value={role} onChange={event => {
              setRole(event.target.value)
              setPage(0)
            }}>
              <option value="">All roles</option>
              <Options values={ROLES} />
            </select>
          </label>

          <label className="tm-field">
            Account access
            <select value={enabled} onChange={event => {
              setEnabled(event.target.value)
              setPage(0)
            }}>
              <option value="">All accounts</option>
              <option value="true">Enabled</option>
              <option value="false">Disabled</option>
            </select>
          </label>

          <button className="tm-button" onClick={resource.reload}>
            Refresh users
          </button>
        </div>

        <Resource resource={resource}>
          {data => (
            <>
              <p className="tm-muted">
                {data.totalElements} matching accounts
              </p>

              {data.content.length === 0 ? (
                <Empty>No matching accounts.</Empty>
              ) : (
                <div className="tm-table-scroll">
                  <table className="tm-table">
                    <thead>
                      <tr>
                        <th>Name</th>
                        <th>Email</th>
                        <th>Role</th>
                        <th>Access</th>
                        <th>Updated</th>
                      </tr>
                    </thead>

                    <tbody>
                      {data.content.map(account => (
                        <tr key={account.id}>
                          <td>
                            <Link className="tm-link"
                              to={`/users/${account.id}`}>
                              {account.fullName}
                            </Link>
                          </td>

                          <td>{account.email}</td>
                          <td>{account.role}</td>
                          <td>
                            <Status value={
                              account.enabled ? 'ENABLED' : 'DISABLED'
                            } />
                          </td>
                          <td><DateValue value={account.updatedAt} /></td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}

              <Pagination
                page={page}
                previous={!data.first}
                next={!data.last && page < 100000}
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

export function UserPage() {
  const { userId } = useParams()
  const id = positiveId(userId)

  if (!id) return <Alert>Invalid user identifier.</Alert>

  return <UserDetails key={id} id={id} />
}

export function UserDetails({ id }: { id: number }) {
  const resource = useResource<ManagedUser>(
    `/admin/users/${id}`,
  )

  return (
    <>
      <Link to="/users" className="tm-link">Back to users</Link>

      <div className="tm-section">
        <PageHeading title="Account access" description={`User #${id}`} />
      </div>

      <section className="tm-card tm-stack">
        <Resource resource={resource}>
          {account => (
            <UserAccessForm
              key={`${account.id}:${account.version}`}
              account={account}
              reload={resource.reload}
            />
          )}
        </Resource>
      </section>
    </>
  )
}

export function UserAccessForm({
  account,
  reload,
}: {
  account: ManagedUser
  reload: () => void
}) {
  const { user, accessToken } = useWorkspaceSession()

  const command = useCommand()

  const [role, setRole] = useState<Role>(account.role)
  const [enabled, setEnabled] = useState(account.enabled)

  const self = account.id === user.id

  const changed =
    role !== account.role || enabled !== account.enabled

  return (
    <>
      <Feedback command={command} />

      <dl className="tm-account-grid">
        <div><dt>Full name</dt><dd>{account.fullName}</dd></div>
        <div><dt>Email</dt><dd>{account.email}</dd></div>
        <div><dt>Current role</dt><dd>{account.role}</dd></div>
        <div><dt>Access</dt><dd>
          {account.enabled ? 'Enabled' : 'Disabled'}
        </dd></div>
        <div><dt>Version</dt><dd>{account.version}</dd></div>
        <div><dt>Created</dt><dd>
          <DateValue value={account.createdAt} />
        </dd></div>
      </dl>

      <button className="tm-button" onClick={reload}>
        Refresh account
      </button>

      {self ? (
        <Alert>
          Administrators cannot modify their own account access.
        </Alert>
      ) : user.role === 'ADMIN' && (
        <form className="tm-stack" onSubmit={event => {
          event.preventDefault()

          if (!changed || command.busy) return

          if (!window.confirm(
            `Set ${account.email} to ${role} and ` +
            `${enabled ? 'enabled' : 'disabled'}?`,
          )) return

          void command.run(
            () => write<ManagedUser>(
              accessToken,
              'put',
              `/admin/users/${account.id}/access`,
              {
                role,
                enabled,
                expectedVersion: account.version,
              },
            ),
            'Account access updated.',
            reload,
          )
        }}>
          <fieldset className="tm-form-grid" disabled={command.busy}>
            <label className="tm-field">
              New role
              <select
                value={role}
                onChange={event => setRole(event.target.value as Role)}
              >
                <Options values={ROLES} />
              </select>
            </label>

            <label className="tm-checkbox">
              <input
                type="checkbox"
                checked={enabled}
                onChange={event => setEnabled(event.target.checked)}
              />
              Account enabled
            </label>

            <p className="tm-muted tm-field-wide">
              Account changes affect authorization on subsequent
              backend requests. Existing frontend sessions are
              periodically revalidated.
            </p>

            <button
              className="tm-button tm-primary"
              type="submit"
              disabled={!changed || command.busy}
            >
              Save account access
            </button>
          </fieldset>
        </form>
      )}
    </>
  )
}
