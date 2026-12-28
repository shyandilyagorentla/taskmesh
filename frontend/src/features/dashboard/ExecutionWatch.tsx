import { useEffect, useState } from 'react'
import { apiClient } from '../../api/client'

type Execution = {
  executionId: string
  status: string
  attemptCount: number
  version: number
  startedAt: string | null
  completedAt: string | null
}

type LogEntry = {
  logId: string
  level: string
  source: string
  message: string
  loggedAt: string
}

type LogSlice = {
  content: LogEntry[]
  hasNext: boolean
  hasPrevious: boolean
}

type Props = {
  token: string
  revision: number
}

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

export default function ExecutionWatch({
  token,
  revision,
}: Props) {

  const [input, setInput] = useState('')
  const [selected, setSelected] = useState('')
  const [page, setPage] = useState(0)

  const [execution, setExecution] =
    useState<Execution | null>(null)

  const [logs, setLogs] = useState<LogSlice | null>(null)

  const [error, setError] = useState('')

  useEffect(() => {
    if (!selected) return

    const controller = new AbortController()

    const options = {
      headers: {
        Authorization: `Bearer ${token}`,
      },
      signal: controller.signal,
    }

    void Promise.all([
      apiClient.get<Execution>(
        `/executions/${selected}`,
        options,
      ),

      apiClient.get<LogSlice>(
        `/executions/${selected}/logs`,
        {
          ...options,
          params: {
            page,
            size: 50,
          },
        },
      ),
    ]).then(
      ([executionResponse, logResponse]) => {
        if (controller.signal.aborted) return

        setExecution(executionResponse.data)
        setLogs(logResponse.data)
        setError('')
      },
      () => {
        if (controller.signal.aborted) return

        setExecution(null)
        setLogs(null)
        setError('Unable to retrieve execution details.')
      },
    )

    return () => controller.abort()

  }, [selected, token, revision, page])

  function watch() {
    const id = input.trim().toLowerCase()

    if (!UUID_PATTERN.test(id)) {
      setError('Enter a valid execution UUID.')
      return
    }

    if (id === selected) return

    setExecution(null)
    setLogs(null)
    setError('')
    setPage(0)
    setSelected(id)
  }

  return (
    <section className="mt-8 border-t border-slate-700 pt-6">

      <h4 className="text-lg font-semibold">
        Live execution monitor
      </h4>

      <p className="mt-1 text-sm text-slate-400">
        Inspect execution status and persisted structured logs.
      </p>

      <form
        className="mt-3 flex flex-wrap items-end gap-3"
        onSubmit={event => {
          event.preventDefault()
          watch()
        }}
      >
        <label className="flex-1 text-sm">
          Execution UUID

          <input
            value={input}
            onChange={event => setInput(event.target.value)}
            className="mt-1 block w-full rounded border
              border-slate-700 bg-slate-950 p-2"
            placeholder="Execution UUID"
            required
          />
        </label>

        <button
          type="submit"
          className="rounded bg-teal-700 px-4 py-2"
        >
          Watch execution
        </button>

        <button
          type="button"
          onClick={() => {
            setSelected('')
            setExecution(null)
            setLogs(null)
            setError('')
          }}
          className="rounded border border-slate-700 px-4 py-2"
        >
          Stop watching
        </button>
      </form>

      {error && (
        <p role="alert" className="mt-3 text-red-300">
          {error}
        </p>
      )}

      {execution && (
        <div className="mt-4 grid gap-3 sm:grid-cols-3">

          {[
            ['Status', execution.status],
            ['Attempts', execution.attemptCount],
            ['Version', execution.version],
          ].map(([label, value]) => (
            <div
              key={label}
              className="rounded border border-slate-800
                bg-slate-950 p-3"
            >
              <p className="text-xs text-slate-400">
                {label}
              </p>

              <p className="mt-1 text-xl font-semibold">
                {value}
              </p>
            </div>
          ))}

        </div>
      )}

      {logs && (
        <div className="mt-4">

          <p className="mb-2 text-sm text-slate-400">
            Persisted logs · oldest first · page {page + 1}
          </p>

          <div className="max-h-96 overflow-auto rounded
            border border-slate-800 bg-slate-950">

            {logs.content.length === 0 && (
              <p className="p-4 text-sm text-slate-400">
                No logs available.
              </p>
            )}

            {logs.content.map(log => (
              <div
                key={log.logId}
                className="border-b border-slate-800 p-3
                  font-mono text-xs"
              >
                <p className="text-slate-400">
                  {new Date(log.loggedAt).toLocaleString()}
                  {' · '}
                  {log.level}
                  {' · '}
                  {log.source}
                </p>

                <p className="mt-1 whitespace-pre-wrap break-all">
                  {log.message}
                </p>
              </div>
            ))}

          </div>

          <div className="mt-3 flex gap-3">
            <button
              type="button"
              disabled={!logs.hasPrevious}
              onClick={() => setPage(value => Math.max(0, value - 1))}
              className="rounded border border-slate-700
                px-3 py-2 disabled:opacity-40"
            >
              Previous
            </button>

            <button
              type="button"
              disabled={!logs.hasNext || page >= 1000}
              onClick={() => setPage(value => value + 1)}
              className="rounded border border-slate-700
                px-3 py-2 disabled:opacity-40"
            >
              Next
            </button>
          </div>
        </div>
      )}
    </section>
  )
}
