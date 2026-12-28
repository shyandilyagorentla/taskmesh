import type { FormEvent } from 'react'

import {
  JOB_TYPES,
  PRIORITIES,
} from './contracts'

import type {
  JobConfig,
  JobType,
  Priority,
  RetryStrategy,
} from './contracts'

import {
  InputError,
  integer,
  parsePayload,
} from './workspaceApi'

import { Options } from './WorkspaceParts'

export default function JobForm({
  initial,
  busy,
  onSave,
}: {
  initial?: JobConfig
  busy: boolean
  onSave: (read: () => JobConfig) => void
}) {
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()

    const values = new FormData(event.currentTarget)
    const field = (name: string) => String(values.get(name) ?? '')

    onSave(() => {
      const name = field('name').trim()

      if (!name || name.length > 150) {
        throw new InputError('Enter a job name of up to 150 characters.')
      }

      const retryDelaySeconds = integer(
        field('retryDelaySeconds'), 1, 3600, 'Retry delay',
      )

      const retryMaxDelaySeconds = integer(
        field('retryMaxDelaySeconds'), 1, 3600, 'Maximum retry delay',
      )

      if (retryMaxDelaySeconds < retryDelaySeconds) {
        throw new InputError(
          'Maximum retry delay must not be less than the base delay.',
        )
      }

      return {
        name,
        description: field('description').trim() || null,
        jobType: field('jobType') as JobType,
        priority: field('priority') as Priority,
        payload: parsePayload(field('payload')),
        timeoutSeconds: integer(
          field('timeoutSeconds'), 1, 86400, 'Timeout',
        ),
        maxRetries: integer(
          field('maxRetries'), 0, 10, 'Maximum retries',
        ),
        retryDelaySeconds,
        retryStrategy: field('retryStrategy') as RetryStrategy,
        retryMaxDelaySeconds,
        retryJitterPercent: integer(
          field('retryJitterPercent'), 0, 50, 'Retry jitter',
        ),
      }
    })
  }

  return (
    <form onSubmit={submit}>
      <fieldset disabled={busy} className="tm-form-grid">
        <label className="tm-field">
          Job name
          <input
            name="name"
            defaultValue={initial?.name}
            maxLength={150}
            required
          />
        </label>

        <label className="tm-field">
          Job type
          <select name="jobType" defaultValue={initial?.jobType ?? 'SIMULATION'}>
            <Options values={JOB_TYPES} />
          </select>
        </label>

        <label className="tm-field">
          Priority
          <select name="priority" defaultValue={initial?.priority ?? 'NORMAL'}>
            <Options values={PRIORITIES} />
          </select>
        </label>

        <label className="tm-field">
          Timeout (seconds)
          <input name="timeoutSeconds" type="number"
            min={1} max={86400} required
            defaultValue={initial?.timeoutSeconds ?? 30}
          />
        </label>

        <label className="tm-field tm-field-wide">
          Description
          <textarea
            name="description"
            maxLength={2000}
            defaultValue={initial?.description ?? ''}
            rows={3}
          />
        </label>

        <label className="tm-field tm-field-wide">
          Payload JSON
          <textarea
            name="payload"
            rows={8}
            className="tm-code-input"
            required
            spellCheck={false}
            defaultValue={JSON.stringify(
              initial?.payload ?? { durationMs: 1000 },
              null, 2,
            )}
          />
        </label>

        <p className="tm-muted tm-field-wide">
          Supply a JSON object matching the selected job handler.
          The default payload is for the simulation handler.
        </p>

        <label className="tm-field">
          Maximum retries
          <input name="maxRetries" type="number"
            min={0} max={10} required
            defaultValue={initial?.maxRetries ?? 1}
          />
        </label>

        <label className="tm-field">
          Retry strategy
          <select
            name="retryStrategy"
            defaultValue={initial?.retryStrategy ?? 'FIXED'}
          >
            <Options values={['FIXED', 'EXPONENTIAL']} />
          </select>
        </label>

        <label className="tm-field">
          Retry delay (seconds)
          <input name="retryDelaySeconds" type="number"
            min={1} max={3600} required
            defaultValue={initial?.retryDelaySeconds ?? 15}
          />
        </label>

        <label className="tm-field">
          Maximum retry delay (seconds)
          <input name="retryMaxDelaySeconds" type="number"
            min={1} max={3600} required
            defaultValue={initial?.retryMaxDelaySeconds ?? 3600}
          />
        </label>

        <label className="tm-field">
          Retry jitter (%)
          <input name="retryJitterPercent" type="number"
            min={0} max={50} required
            defaultValue={initial?.retryJitterPercent ?? 0}
          />
        </label>

        <div className="tm-field-wide">
          <button className="tm-button tm-primary" type="submit">
            {busy ? 'Saving…' : initial ? 'Save changes' : 'Create job'}
          </button>
        </div>
      </fieldset>
    </form>
  )
}
