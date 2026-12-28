# Worker and Operations Dashboards

## Administrator routes

- `/workers`: bounded worker inventory and heartbeat diagnostics
- `/workers/:workerId`: worker state and drain command
- `/analytics`: real-time queue, worker, lease and outbox metrics
- `/audit-logs`: filtered audit history
- `/audit-logs/:auditId`: event detail and sanitized documents
- `/users`: paginated account administration
- `/users/:userId`: version-aware account access changes

## Authenticated routes

- `/dead-letters`: ownership-scoped terminal failure inventory
- `/dead-letters/:executionId`: failure details and replay lineage

## Worker inventory

GET `/api/admin/workers` accepts optional exact workerId and status
filters, page indices from 0 to 1000, and sizes from 1 to 100.

The endpoint revalidates the enabled administrator account within
its transaction and returns a bounded durable database projection.
It does not expose worker credentials or arbitrary worker metadata.

Inventory requests are non-mutating and are not individually
written to the audit history. Explicit worker detail access and
drain mutations retain their existing audit behavior.

Heartbeat overdue is a durable diagnostic threshold of three
heartbeat intervals, not a claim about Redis presence.

Worker inventory consumes existing authenticated STOMP invalidation
signals and performs authoritative REST reconciliation. A REST
fallback runs every 15 seconds.

## Mutations

Worker drain requires the current instance UUID and record version.

Dead-letter replay retains a request UUID for repeated submissions
while the detail component is mounted. Server-side duplicate
protection and parent-job eligibility checks remain authoritative.

Account access updates include the displayed record version.
Administrators cannot modify their own access.

## Audit and privacy

Audit documents are rendered as text, not executable HTML.
Server-side omissions and sanitization remain authoritative.

Audit and user administration endpoints are not continuously
polled because their existing access operations create audit records.

## Verification scope

Four backend integration tests cover worker inventory authorization,
pagination and response mapping.

Twelve frontend component tests cover representative worker controls,
dead-letter replay, audit filters and account administration.

Full browser-to-backend verification, including the new inventory's
live refresh behavior, remains part of subsequent browser testing.
