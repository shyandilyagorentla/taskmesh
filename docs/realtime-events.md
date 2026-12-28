# TaskMesh Real-Time Events

The browser connects to `/ws/operations` using STOMP 1.2.

Authentication is performed using the bearer JWT supplied in
the CONNECT frame. Tokens are validated using the existing
JWT decoder and enabled-account authorization converter.

The operations subscription is administrator-only:

- Destination: `/topic/operations`
- Subscription identifier: `operations`
- Client publication is prohibited.
- Other destinations are prohibited.
- Current account role and token expiry are checked before
  outbound application messages are delivered.

Notifications contain only bounded change categories.

Execution lifecycle and log notifications originate after
successful PostgreSQL transaction commit. Worker heartbeat
notifications originate after accepted heartbeat transactions.

The dashboard refreshes the authorized REST snapshot rather
than trusting event payloads as persistent state.

Repeated changes are coalesced. REST polling every 15 seconds
repairs missed notifications and disconnected WebSocket sessions.

The execution monitor retrieves the selected execution and
a paginated view of sanitized persisted logs.

The broker is in-process and intended for the current
single-management-backend deployment. Multi-backend
broadcasting requires additional shared broker infrastructure.

Local development uses the existing Vite WebSocket proxy.
Production deployment must use TLS and explicitly configured
trusted origins.

Disable realtime infrastructure with:

    TASKMESH_REALTIME_ENABLED=false

Normal test contexts disable the broker. Dedicated integration
tests activate it against the isolated test database.

WebSocket notifications are best-effort invalidations, not
durable messages and not an exactly-once delivery mechanism.
