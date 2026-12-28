import { useCallback, useState } from 'react'
import { useLiveRefresh } from '../dashboard/useLiveRefresh'
import { read } from '../workspace/workspaceApi'
import { useWorkspaceSession } from '../workspace/workspaceHooks'
import { apiErrorMessage } from '../../api/errors'

type Result<T> =
  | { key: string; data: T; error?: never }
  | { key: string; error: string; data?: never }

export function useLiveInventory<T>(path: string) {
  const { accessToken, user } = useWorkspaceSession()

  const key = JSON.stringify([
    accessToken,
    user.id,
    user.role,
    path,
  ])

  const [result, setResult] = useState<Result<T> | null>(null)

  const refresh = useCallback(
    async (signal: AbortSignal) => {
      try {
        const data = await read<T>(
          accessToken,
          path,
          signal,
        )

        if (signal.aborted) return false

        setResult({ key, data })
        return true
      } catch (error) {
        if (!signal.aborted) {
          setResult({
            key,
            error: apiErrorMessage(error),
          })
        }

        return false
      }
    },
    [accessToken, key, path],
  )

  const live = useLiveRefresh(
    user.role === 'ADMIN' ? accessToken : '',
    refresh,
    true,
  )

  const current = result?.key === key ? result : null

  return {
    data: current?.data,
    error: current?.error,
    loading: current === null,
    reload: live.refresh,
    connection: live.status,
  }
}
