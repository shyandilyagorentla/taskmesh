# TaskMesh Frontend Foundation

The application is organized into authentication, routing,
layout, theme, shared components and feature workspaces.

## Routes

- `/login`: authentication
- `/register`: public viewer registration
- `/`: authenticated system overview
- `/account`: authenticated account information
- `/analytics`: administrator-only operational analytics

Upcoming operational workspaces are marked as planned.

## Session model

The existing JWT API remains the sole authentication authority.
The frontend does not assign roles and cannot elevate permissions.

Access tokens and their expiry are stored in tab-scoped sessionStorage.
Restored sessions are validated against `/api/users/me` before protected
content is rendered. Current account access is revalidated every minute.

The frontend removes expired, rejected and signed-out sessions.
Matching authenticated HTTP 401 responses invalidate the local session.

There is no refresh-token endpoint in the current backend.
When a token expires, the user must authenticate again.

Client logout removes the local credential; it does not revoke a
previously copied stateless JWT on the server.

Session storage is readable by same-origin JavaScript. Production
deployment requires TLS, XSS prevention and a reviewed content security
policy. A future HttpOnly-cookie architecture requires backend changes.

## Realtime

Administrator analytics consumes the existing authenticated STOMP
connection, coalesced notifications and REST reconciliation mechanism.

The existing standalone analytics component remains covered by its
original regression tests. The routed application uses centralized
authentication instead of a separate analytics login.

## Themes

Light and dark themes use shared semantic design variables.
The selected theme is persisted independently of authentication.

## Verification

The frontend foundation adds twelve automated application tests.
Existing frontend and Java regression inventories remain preserved.

Browser accessibility, end-to-end interaction and deployment testing
remain separate subsequent verification activities.
