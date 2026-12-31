const labels: Record<string, string> = {
  queued: 'Queued executions',
  due_scheduled: 'Due scheduled executions',
  due_retries: 'Due retries',
  running: 'Running executions',
  cancel_requested: 'Cancellation requested',
  oldest_queue_seconds: 'Oldest queued execution',

  completed_hour: 'Completed executions',
  succeeded_hour: 'Successful executions',
  cancelled_hour: 'Cancelled executions',
  dead_lettered_hour: 'Dead-lettered executions',
  mean_elapsed_seconds: 'Average execution duration',
  attempt_failed_hour: 'Failed attempts',
  attempt_timed_out_hour: 'Timed-out attempts',
  attempt_abandoned_hour: 'Abandoned attempts',
  attempt_succeeded_hour: 'Successful attempts',
  attempt_mean_seconds: 'Average attempt duration',

  workers_registered: 'Registered workers',
  workers_online_busy: 'Registered online or busy',
  workers_draining: 'Draining workers',
  workers_offline_unhealthy: 'Offline or unhealthy workers',
  durable_active_jobs: 'Active jobs (durable)',
  durable_total_capacity: 'Total registered capacity',
  eligible_active_jobs: 'Eligible active jobs (durable)',
  eligible_capacity: 'Eligible capacity (durable)',
  heartbeat_overdue: 'Overdue worker heartbeats',
  active_leases: 'Active leases',
  expired_active_leases: 'Expired active leases',
  outbox_pending: 'Pending outbox events',
  outbox_processing: 'Processing outbox events',
  outbox_failed: 'Failed outbox events',
}

export function metricLabel(key: string): string {
  return labels[key] ?? key
    .replaceAll('_', ' ')
    .replace(/^./, character => character.toUpperCase())
}

export function formatMetricValue(
  key: string,
  value: number | null | undefined,
): string {
  if (value == null || !Number.isFinite(value)) {
    return '—'
  }

  const formatted = value.toLocaleString(undefined, {
    maximumFractionDigits: 2,
  })

  return key.endsWith('_seconds')
    ? formatted + ' s'
    : formatted
}
