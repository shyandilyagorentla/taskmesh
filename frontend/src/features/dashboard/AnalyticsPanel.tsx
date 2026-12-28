import { useCallback, useState } from 'react'
import axios from 'axios'
import { useLiveRefresh } from './useLiveRefresh'
import ExecutionWatch from './ExecutionWatch'
import OperationsSummary from '../operations/OperationsSummary'
import type { FormEvent } from 'react'
import { apiClient } from '../../api/client'

type Snapshot = { sampledAt: string; windowSeconds: number; values: Record<string, number | null> }
const groups: [string, string[]][] = [
  ['Execution queue', ['queued', 'due_scheduled', 'due_retries', 'running', 'cancel_requested', 'oldest_queue_seconds']],
  ['Last hour', ['completed_hour', 'succeeded_hour', 'cancelled_hour', 'dead_lettered_hour', 'mean_elapsed_seconds', 'attempt_failed_hour', 'attempt_timed_out_hour', 'attempt_abandoned_hour', 'attempt_succeeded_hour', 'attempt_mean_seconds']],
  ['Worker and delivery', ['workers_registered', 'workers_online_busy', 'workers_draining', 'workers_offline_unhealthy', 'durable_active_jobs', 'durable_total_capacity', 'eligible_active_jobs', 'eligible_capacity', 'heartbeat_overdue', 'active_leases', 'expired_active_leases', 'outbox_pending', 'outbox_processing', 'outbox_failed']],
]
interface Props {
  accessToken?: string
  onSessionRejected?: () => void
}

export default function AnalyticsPanel({
  accessToken,
  onSessionRejected,
}: Props = {}) {
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [localToken, setToken] = useState('')
  const token = accessToken ?? localToken
  const managed = accessToken !== undefined
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  async function load(access: string) {
    const response = await apiClient.get<Snapshot>('/admin/analytics', { headers: { Authorization: `Bearer ${access}` } })
    setSnapshot(response.data)
  }
  async function signIn(event: FormEvent<HTMLFormElement>) {
    event.preventDefault(); setBusy(true); setError(''); setSnapshot(null)
    try {
      const response = await apiClient.post<{accessToken: string; user: {role: string}}>('/auth/login', { email, password })
      if (response.data.user.role !== 'ADMIN') throw new Error('Admin required')
      await load(response.data.accessToken); setToken(response.data.accessToken)
    } catch { setToken(''); setError('Unable to open analytics. Administrator access is required.') }
    finally { setPassword(''); setBusy(false) }
  }
  const refreshSnapshot = useCallback(
    async (signal: AbortSignal): Promise<boolean> => {
      try {
        const response = await apiClient.get<Snapshot>(
          '/admin/analytics',
          {
            headers: {
              Authorization: `Bearer ${token}`,
            },
            signal,
          },
        )

        if (signal.aborted) return false

        setSnapshot(response.data)
        setError('')
        return true

      } catch (failure) {
        if (signal.aborted) return false

        const status = axios.isAxiosError(failure)
          ? failure.response?.status
          : undefined

        if (status === 401 || status === 403) {
          setSnapshot(null)
          setToken('')
          setError('Session expired or administrator access revoked.')
          onSessionRejected?.()
        } else {
          setError('Live refresh unavailable. Displaying the last successful snapshot.')
        }

        return false
      }
    },
    [token, onSessionRejected],
  )

  const live = useLiveRefresh(token, refreshSnapshot, managed)
  return <section aria-label="Operational analytics" className="mt-8 rounded-2xl border border-slate-800 bg-slate-900/50 p-6">
    <h3 className="text-lg font-semibold text-white">Operational analytics</h3>
    <p className="text-sm text-slate-400">Administrator-only, read-only database snapshot. Durations in seconds. Heartbeat overdue is a diagnostic threshold, not Redis presence.</p>
    {!managed && !token && <form onSubmit={signIn} className="mt-4 flex flex-wrap gap-3">
      <label className="text-sm">Administrator email<input className="block rounded border border-slate-700 bg-slate-950 p-2" type="email" autoComplete="username" required value={email} onChange={e => setEmail(e.target.value)}/></label>
      <label className="text-sm">Password<input className="block rounded border border-slate-700 bg-slate-950 p-2" type="password" autoComplete="current-password" required value={password} onChange={e => setPassword(e.target.value)}/></label>
      <button className="self-end rounded bg-teal-700 px-4 py-2" disabled={busy}>Sign in for analytics</button>
    </form>}
    {token && <div className="mt-4 flex gap-3"><button type="button" disabled={busy} onClick={live.refresh} className="rounded bg-teal-700 px-4 py-2">Refresh analytics</button>{!managed && <button type="button" disabled={busy} onClick={() => {setToken('');setSnapshot(null);setError('')}} className="rounded border border-slate-700 px-4 py-2">Sign out of analytics</button>}</div>}
    {token && <p
      aria-label="Realtime connection status"
      className="mt-3 text-sm text-teal-300"
    >
      Realtime connection: {live.status}
    </p>}
    {error && <p role="alert" className="mt-3 text-red-300">{error}</p>}
    {managed && snapshot && (
      <OperationsSummary snapshot={snapshot} />
    )}
    {snapshot && <><p className="mt-4 text-xs text-slate-400">Sampled {new Date(snapshot.sampledAt).toLocaleString()} · {snapshot.windowSeconds / 60} min window</p>
      {groups.map(([name, keys]) => <div key={name} className="mt-5"><h4 className="mb-2 font-semibold">{name}</h4><div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-4">{keys.map(key => <div key={key} className="rounded border border-slate-800 bg-slate-950 p-3"><p className="text-xs text-slate-400">{key.replaceAll('_',' ')}</p><p className="text-xl font-semibold tabular-nums">{snapshot.values[key] == null ? '—' : snapshot.values[key].toLocaleString(undefined, {maximumFractionDigits: 2})}</p></div>)}</div></div>)}
    </>}
    {token && <ExecutionWatch
      token={token}
      revision={live.revision}
    />}
  </section>
}
