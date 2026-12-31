import {
  useContext,
  useEffect,
  useState,
} from 'react'

import { CheckCircle2, CircleAlert } from 'lucide-react'

import { AuthContext } from '../../auth/AuthContext'
import { apiClient } from '../../api/client'

interface Props {
  refreshKey: Date | null
  systemLoading: boolean
}

interface Snapshot {
  values: Record<string, number | null>
}

interface CapacitySample {
  accessToken: string
  refreshKey: Date | null
  capacity: number | null
}

export default function WorkerServiceStatus({
  refreshKey,
  systemLoading,
}: Props) {
  const auth = useContext(AuthContext)

  const session =
    auth?.state.status === 'authenticated'
      ? auth.state.session
      : null

  const token =
    session?.user.role === 'ADMIN'
      ? session.accessToken
      : null

  const [sample, setSample] =
    useState<CapacitySample | null>(null)

  useEffect(() => {
    if (!token) return

    const controller = new AbortController()
    let pending = false

    async function refresh() {
      if (pending || controller.signal.aborted) return

      pending = true

      try {
        const response = await apiClient.get<Snapshot>(
          '/admin/analytics',
          {
            headers: {
              Authorization: 'Bearer ' + token,
            },
            signal: controller.signal,
          },
        )

        if (controller.signal.aborted) return

        const value =
          response.data.values?.eligible_capacity

        const capacity =
          typeof value === 'number' &&
          Number.isFinite(value) &&
          value >= 0
            ? value
            : null

        setSample({
          accessToken: token!,
          refreshKey,
          capacity,
        })
      } catch {
        if (controller.signal.aborted) return

        setSample({
          accessToken: token!,
          refreshKey,
          capacity: null,
        })
      } finally {
        pending = false
      }
    }

    void refresh()

    const interval = window.setInterval(
      () => void refresh(),
      15000,
    )

    return () => {
      controller.abort()
      window.clearInterval(interval)
    }
  }, [token, refreshKey])

  const current =
    token &&
    sample?.accessToken === token &&
    sample.refreshKey === refreshKey
      ? sample
      : null

  const capacity = current?.capacity ?? null

  const active =
    !systemLoading &&
    capacity !== null &&
    capacity > 0

  const label =
    !token
      ? 'Administrator access required'
      : systemLoading || !current
        ? 'Checking'
        : capacity === null
          ? 'Unavailable'
          : capacity === 0
            ? 'No eligible capacity'
            : capacity + ' eligible slots (durable)'

  return (
    <span
      aria-live="polite"
      className={
        'flex items-center gap-2 text-xs font-medium ' +
        (active
          ? 'text-emerald-400'
          : token && current && capacity === null
            ? 'text-red-400'
            : 'text-slate-400')
      }
    >
      {active ? (
        <CheckCircle2 size={15} />
      ) : token && current && capacity === null ? (
        <CircleAlert size={15} />
      ) : (
        <span className="h-2 w-2 rounded-full bg-slate-500" />
      )}
      {label}
    </span>
  )
}
