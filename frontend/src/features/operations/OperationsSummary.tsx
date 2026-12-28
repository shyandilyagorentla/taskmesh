import { Link } from 'react-router-dom'
import type { AnalyticsSnapshot } from './operationsTypes'
import { utilization } from './operationsUtils'

export default function OperationsSummary({
  snapshot,
}: {
  snapshot: AnalyticsSnapshot
}) {
  const values = snapshot.values

  const active = values.eligible_active_jobs
  const capacity = values.eligible_capacity

  const percent =
    active == null || capacity == null
      ? null
      : utilization(active, capacity)

  const cards = [
    { label: 'Queued executions', value: values.queued },
    { label: 'Running executions', value: values.running },
    { label: 'Registered workers', value: values.workers_registered },
    { label: 'Heartbeat overdue', value: values.heartbeat_overdue },
    { label: 'Pending outbox', value: values.outbox_pending },
    { label: 'Expired active leases', value: values.expired_active_leases },
  ]

  return (
    <section className="tm-operations-summary tm-stack">
      <div className="tm-toolbar tm-between">
        <h2>Control plane summary</h2>
      </div>

      <div className="tm-operations-grid">
        {cards.map(card => (
          <div className="tm-subcard" key={card.label}>
            <small className="tm-muted">{card.label}</small>

            <p className="tm-metric-number">
              {card.value == null
                ? '—'
                : card.value.toLocaleString()}
            </p>
          </div>
        ))}
      </div>

      <div className="tm-subcard tm-stack">
        <strong>Durable eligible worker utilization</strong>

        <div className="tm-toolbar tm-between">
          <span>
            {active ?? '—'} active / {capacity ?? '—'} capacity
          </span>

          <strong>
            {percent === null ? 'Unavailable' : `${percent}%`}
          </strong>
        </div>

        {percent !== null && (
          <progress
            className="tm-utilization"
            aria-label="Eligible durable capacity utilization"
            max={100}
            value={Math.min(100, percent)}
          />
        )}

        <small className="tm-muted">
          Based on persisted ONLINE and BUSY worker records.
          This is not a Redis admission-capacity guarantee.
        </small>

        <div className="tm-toolbar">
          <Link to="/workers" className="tm-link">
            Worker inventory
          </Link>

          <Link to="/dead-letters" className="tm-link">
            Dead-letter management
          </Link>
        </div>
      </div>
    </section>
  )
}
