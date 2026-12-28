import {
  useCallback,
  useEffect,
  useRef,
  useState,
} from 'react'

import { useAuth } from '../../auth/AuthContext'
import { apiErrorMessage, apiStatus } from '../../api/errors'
import { InputError, read } from './workspaceApi'

export function useWorkspaceSession() {
  const { state } = useAuth()

  if (state.status !== 'authenticated') {
    throw new Error('Authenticated workspace required')
  }

  return state.session
}

type Result<T> =
  | { key: string; data: T; error?: never }
  | { key: string; error: string; data?: never }

export function useResource<T>(
  path: string,
  pollMs = 0,
) {
  const { accessToken, user } = useWorkspaceSession()
  const [revision, setRevision] = useState(0)
  const [result, setResult] = useState<Result<T> | null>(null)

  const key = JSON.stringify([
    accessToken, user.id, user.role, path, revision,
  ])

  const reload = useCallback(() => {
    setRevision(value => value + 1)
  }, [])

  useEffect(() => {
    const controller = new AbortController()
    let pending = false

    async function fetchResource() {
      if (pending || controller.signal.aborted) return

      pending = true

      try {
        const data = await read<T>(
          accessToken,
          path,
          controller.signal,
        )

        if (!controller.signal.aborted) {
          setResult({ key, data })
        }
      } catch (error) {
        if (!controller.signal.aborted) {
          setResult({
            key,
            error: apiErrorMessage(error),
          })
        }
      } finally {
        pending = false
      }
    }

    void fetchResource()

    const timer = pollMs > 0
      ? setInterval(() => void fetchResource(), pollMs)
      : undefined

    return () => {
      controller.abort()

      if (timer !== undefined) clearInterval(timer)
    }
  }, [accessToken, path, key, pollMs])

  const current = result?.key === key ? result : null

  return {
    data: current?.data,
    error: current?.error,
    loading: current === null,
    reload,
  }
}

export function useCommand() {
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [message, setMessage] = useState('')

  const locked = useRef(false)
  const mounted = useRef(true)

  useEffect(() => {
    mounted.current = true

    return () => {
      mounted.current = false
    }
  }, [])

  async function run<T>(
    operation: () => Promise<T>,
    success: string,
    after?: (result: T) => void,
  ) {
    if (locked.current) return

    locked.current = true

    setBusy(true)
    setError('')
    setMessage('')

    try {
      const result = await operation()

      if (mounted.current) {
        setMessage(success)
        after?.(result)
      }
    } catch (failure) {
      if (mounted.current) {
        setError(
          failure instanceof InputError
            ? failure.message
            : apiStatus(failure) === 409
              ? 'The record has changed or conflicts with existing data. Refresh before retrying.'
              : apiErrorMessage(failure),
        )
      }
    } finally {
      locked.current = false

      if (mounted.current) setBusy(false)
    }
  }

  return { busy, error, message, run }
}

export type Command = ReturnType<typeof useCommand>
