import type { ReactNode } from 'react'
import { Alert, Loading } from '../../components/Feedback'
import type { Command } from './workspaceHooks'

export function Status({ value }: { value: string }) {
  const tone = [
    'ACTIVE', 'SUCCEEDED', 'COMPLETED', 'ENABLED',
  ].includes(value)
    ? 'positive'
    : [
        'FAILED', 'TIMED_OUT', 'DEAD_LETTER',
        'CANCELLED', 'CANCEL_REQUESTED',
      ].includes(value)
      ? 'negative'
      : 'neutral'

  return (
    <span className={`tm-status tm-status-${tone}`}>
      {value.replaceAll('_', ' ')}
    </span>
  )
}

export function DateValue({
  value,
}: {
  value: string | null | undefined
}) {
  return value
    ? <time dateTime={value}>{new Date(value).toLocaleString()}</time>
    : <span>—</span>
}

export function Feedback({ command }: { command: Command }) {
  return (
    <>
      {command.error && <Alert>{command.error}</Alert>}
      {command.message && (
        <p className="tm-notice" role="status">
          {command.message}
        </p>
      )}
    </>
  )
}

export function Resource<T>({
  resource,
  children,
}: {
  resource: {
    loading: boolean
    error?: string
    data?: T
    reload: () => void
  }
  children: (data: T) => ReactNode
}) {
  if (resource.loading) {
    return <Loading message="Retrieving records…" />
  }

  if (resource.error) {
    return (
      <div className="tm-stack">
        <Alert>{resource.error}</Alert>
        <button className="tm-button" onClick={resource.reload}>
          Try again
        </button>
      </div>
    )
  }

  return resource.data !== undefined
    ? <>{children(resource.data)}</>
    : null
}

export function Empty({ children }: { children: ReactNode }) {
  return <div className="tm-empty">{children}</div>
}

export function Options({
  values,
}: {
  values: readonly string[]
}) {
  return (
    <>
      {values.map(value => (
        <option key={value} value={value}>
          {value.replaceAll('_', ' ')}
        </option>
      ))}
    </>
  )
}

export function Pagination({
  page, previous, next, onPrevious, onNext,
}: {
  page: number
  previous: boolean
  next: boolean
  onPrevious: () => void
  onNext: () => void
}) {
  return (
    <div className="tm-pagination">
      <button
        className="tm-button"
        disabled={!previous}
        onClick={onPrevious}
      >
        Previous
      </button>

      <span>Page {page + 1}</span>

      <button
        className="tm-button"
        disabled={!next}
        onClick={onNext}
      >
        Next
      </button>
    </div>
  )
}

export function JsonView({ value }: { value: unknown }) {
  return (
    <pre className="tm-json">
      {JSON.stringify(value, null, 2) ?? 'null'}
    </pre>
  )
}

export function Action({
  children,
  busy,
  onAction,
  confirmation,
}: {
  children: ReactNode
  busy: boolean
  onAction: () => void
  confirmation: string
}) {
  return (
    <button
      type="button"
      className="tm-button"
      disabled={busy}
      onClick={() => {
        if (window.confirm(confirmation)) onAction()
      }}
    >
      {children}
    </button>
  )
}
