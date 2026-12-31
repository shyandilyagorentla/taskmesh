import { useState } from 'react'
import type { FormEvent } from 'react'

import {
  toIstInput,
  fromIstInput,
  formatIst,
} from './scheduleTime'

import {
  SCHEDULE_TYPES,
  SCHEDULE_STATUSES,
} from './contracts'

import type {
  Job,
  Schedule,
  ScheduleType,
  ScheduleConfig,
  Page,
} from './contracts'

import {
  canWrite,
  integer,
  InputError,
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
  Empty,
  Feedback,
  Options,
  Pagination,
  Resource,
  Status,
} from './WorkspaceParts'

export function ScheduleForm({
  initial,
  busy,
  onSave,
}: {
  initial?: Schedule
  busy: boolean
  onSave: (read: () => ScheduleConfig) => void
}) {
  const [mode, setMode] = useState<ScheduleType>(
    initial?.scheduleType ?? 'ONE_TIME',
  )

  const [defaultStart] = useState(
    () => toIstInput(
      new Date(Date.now() + 3600000).toISOString(),
    ),
  )

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()

    const form = new FormData(event.currentTarget)
    const field = (key: string) => String(form.get(key) ?? '').trim()

    onSave(() => {
      const startAt = fromIstInput(
        field('startAt'),
        'Start time',
        initial?.startAt,
      )

      const endAt = field('endAt')
        ? fromIstInput(
            field('endAt'),
            'End time',
            initial?.endAt,
          )
        : null

      if (endAt && Date.parse(endAt) <= Date.parse(startAt)) {
        throw new InputError('End time must be later than start time.')
      }

      const timezone = field('timezone')

      if (!timezone) throw new InputError('Timezone is required.')

      const cronExpression = mode === 'CRON'
        ? field('cronExpression')
        : null

      if (
        mode === 'CRON' &&
        (!cronExpression || cronExpression.split(/\s+/).length !== 6)
      ) {
        throw new InputError('Enter a six-field cron expression.')
      }

      return {
        scheduleType: mode,
        cronExpression,
        intervalSeconds: mode === 'FIXED_RATE' || mode === 'FIXED_DELAY'
          ? integer(field('intervalSeconds'), 1, 31536000, 'Interval')
          : null,
        timezone,
        startAt,
        endAt,
        maxRuns: mode === 'ONE_TIME'
          ? 1
          : field('maxRuns')
            ? integer(field('maxRuns'), 1, Number.MAX_SAFE_INTEGER, 'Maximum runs')
            : null,
      }
    })
  }

  return (
    <form onSubmit={submit}>
      <fieldset disabled={busy} className="tm-form-grid">
        <label className="tm-field">
          Schedule type
          <select
            value={mode}
            onChange={event => setMode(event.target.value as ScheduleType)}
          >
            <Options values={SCHEDULE_TYPES} />
          </select>
        </label>

        <label className="tm-field">
          Timezone
          <input
            name="timezone"
            defaultValue={initial?.timezone ?? 'Asia/Kolkata'}
            maxLength={100}
            required
          />
        </label>

        <label className="tm-field">
          Start time (IST)
          <input
            name="startAt"
            type="datetime-local"
            step="0.001"
            defaultValue={
              initial?.startAt
                ? toIstInput(initial.startAt)
                : defaultStart
            }
            required
          />
        </label>

        <label className="tm-field">
          End time (IST, optional)
          <input
            name="endAt"
            type="datetime-local"
            step="0.001"
            defaultValue={
              initial?.endAt
                ? toIstInput(initial.endAt)
                : ''
            }
          />
        </label>

        {mode === 'CRON' && (
          <label className="tm-field tm-field-wide">
            Cron expression
            <input name="cronExpression"
              defaultValue={initial?.cronExpression ?? '0 0 * * * *'}
              maxLength={120}
              required
            />
            <small className="tm-muted">
              Seconds, minutes, hours, day, month, weekday.
            </small>
          </label>
        )}

        {(mode === 'FIXED_RATE' || mode === 'FIXED_DELAY') && (
          <label className="tm-field">
            Interval (seconds)
            <input name="intervalSeconds"
              type="number"
              min={1} max={31536000} required
              defaultValue={initial?.intervalSeconds ?? 300}
            />
          </label>
        )}

        {mode !== 'ONE_TIME' && (
          <label className="tm-field">
            Maximum runs (optional)
            <input name="maxRuns" type="number"
              min={1} defaultValue={initial?.maxRuns ?? ''}
            />
          </label>
        )}

        <p className="tm-muted tm-field-wide">
          Enter dates and times in Indian Standard Time
          (IST, UTC+05:30).
          Times are automatically converted to UTC when saved.
          Cron evaluation uses the configured timezone.
          New schedules are initially paused.
        </p>

        <div className="tm-field-wide">
          <button type="submit" className="tm-button tm-primary">
            {busy ? 'Saving…' : initial ? 'Save schedule' : 'Create schedule'}
          </button>
        </div>
      </fieldset>
    </form>
  )
}

export default function SchedulePanel({ job }: { job: Job }) {
  const { user, accessToken } = useWorkspaceSession()
  const writable = canWrite(user.role) && job.status !== 'ARCHIVED'

  const command = useCommand()

  const [page, setPage] = useState(0)
  const [status, setStatus] = useState('')
  const [creating, setCreating] = useState(false)
  const [editing, setEditing] = useState<number | null>(null)

  const resource = useResource<Page<Schedule>>(
    query(`/jobs/${job.id}/schedules`, {
      page, size: 20, status,
    }),
  )

  return (
    <section className="tm-card tm-stack">
      <h2>Schedules</h2>
      <Feedback command={command} />

      <div className="tm-toolbar">
        <label className="tm-field">
          Schedule status
          <select value={status} onChange={event => {
            setStatus(event.target.value)
            setPage(0)
            setEditing(null)
          }}>
            <option value="">All statuses</option>
            <Options values={SCHEDULE_STATUSES} />
          </select>
        </label>

        <button className="tm-button" onClick={resource.reload}>
          Refresh
        </button>

        {writable && (
          <button className="tm-button tm-primary"
            disabled={command.busy}
            onClick={() => setCreating(value => !value)}
          >
            {creating ? 'Close form' : 'New schedule'}
          </button>
        )}
      </div>

      {creating && writable && (
        <div className="tm-subcard">
          <ScheduleForm busy={command.busy}
            onSave={configuration => {
              void command.run(
                () => write<Schedule>(
                  accessToken, 'post',
                  `/jobs/${job.id}/schedules`,
                  configuration(),
                ),
                'Schedule created in paused state.',
                () => {
                  setCreating(false)
                  setPage(0)
                  setStatus('')
                  resource.reload()
                },
              )
            }}
          />
        </div>
      )}

      <Resource resource={resource}>
        {data => (
          <>
            {data.content.length === 0 && (
              <Empty>No schedules found.</Empty>
            )}

            {data.content.map(schedule => (
              <article className="tm-subcard tm-stack" key={schedule.id}>
                <div className="tm-toolbar">
                  <strong>Schedule #{schedule.id}</strong>
                  <Status value={schedule.status} />
                  <span>{schedule.scheduleType.replaceAll('_', ' ')}</span>
                </div>

                <dl className="tm-account-grid">
                  <div><dt>Timezone</dt><dd>{schedule.timezone}</dd></div>
                  <div><dt>Next run (IST)</dt><dd>
                    {formatIst(schedule.nextRunAt)}
                  </dd></div>
                  <div><dt>Start (IST)</dt><dd>
                    {formatIst(schedule.startAt)}
                  </dd></div>
                  <div><dt>Runs</dt><dd>
                    {schedule.totalRuns}/{schedule.maxRuns ?? 'Unlimited'}
                  </dd></div>
                  <div><dt>Configuration</dt><dd>
                    {schedule.cronExpression ??
                      (schedule.intervalSeconds
                        ? `${schedule.intervalSeconds} seconds`
                        : 'One-time')}
                  </dd></div>
                </dl>

                {writable && (
                  <div className="tm-toolbar">
                    {schedule.status === 'PAUSED' &&
                      schedule.totalRuns === 0 && (
                      <button className="tm-button"
                        disabled={command.busy}
                        onClick={() => setEditing(
                          editing === schedule.id ? null : schedule.id,
                        )}
                      >
                        Edit schedule
                      </button>
                    )}

                    {[
                      ...(schedule.status === 'ACTIVE' ? ['pause'] : []),
                      ...(schedule.status === 'PAUSED' &&
                        job.status === 'ACTIVE' ? ['resume'] : []),
                      ...(['ACTIVE', 'PAUSED'].includes(schedule.status)
                        ? ['cancel'] : []),
                    ].map(action => (
                      <Action
                        key={action}
                        busy={command.busy}
                        confirmation={`${action} schedule #${schedule.id}?`}
                        onAction={() => {
                          void command.run(
                            () => write<Schedule>(
                              accessToken, 'post',
                              `/schedules/${schedule.id}/${action}`,
                              versionBody(schedule.version),
                            ),
                            'Schedule updated.',
                            () => {
                              setEditing(null)
                              resource.reload()
                            },
                          )
                        }}
                      >
                        {action.charAt(0).toUpperCase() + action.slice(1)}
                      </Action>
                    ))}
                  </div>
                )}

                {writable && editing === schedule.id &&
                  schedule.status === 'PAUSED' &&
                  schedule.totalRuns === 0 && (
                  <ScheduleForm
                    key={`${schedule.id}:${schedule.version}`}
                    initial={schedule}
                    busy={command.busy}
                    onSave={configuration => {
                      void command.run(
                        () => write<Schedule>(
                          accessToken, 'put',
                          `/schedules/${schedule.id}`,
                          {
                            configuration: configuration(),
                            expectedVersion: schedule.version,
                          },
                        ),
                        'Schedule configuration saved.',
                        () => {
                          setEditing(null)
                          resource.reload()
                        },
                      )
                    }}
                  />
                )}
              </article>
            ))}

            <Pagination
              page={page}
              previous={page > 0}
              next={!data.last}
              onPrevious={() => {
                setEditing(null)
                setPage(value => Math.max(0, value - 1))
              }}
              onNext={() => {
                setEditing(null)
                setPage(value => value + 1)
              }}
            />
          </>
        )}
      </Resource>
    </section>
  )
}
