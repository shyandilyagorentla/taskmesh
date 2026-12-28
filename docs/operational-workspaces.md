# Operational Workspaces

The frontend supports the existing TaskMesh job, execution,
schedule, dependency and workflow API contracts.

## Routes

- `/jobs`: paginated, searchable job definitions
- `/jobs/new`: job creation for writable roles
- `/jobs/:jobId`: job details, configuration and lifecycle
- `/jobs/:jobId/executions`: execution history and triggering
- `/jobs/:jobId/schedules`: job-specific scheduling
- `/jobs/:jobId/dependencies`: workflow prerequisites
- `/executions`: job selection for execution history
- `/executions/:executionId`: execution details and structured logs
- `/schedules`: job selection for scheduling
- `/workflows`: workflow runs and creation
- `/workflows/:workflowId`: workflow graph and cancellation

All routes require an authenticated session.

## Authorization

Write controls are restricted to ADMIN and OPERATOR roles.
The backend independently enforces account state, record ownership,
lifecycle restrictions and authorization on every operation.

The client never assigns privileges or bypasses server validation.

## Concurrency

Job, schedule, execution, dependency and workflow update operations
include the version from the displayed record where required.

HTTP 409 conflicts instruct users to refresh before retrying.

Workflow creation uses a request UUID retained for repeat submissions
of the same target within the mounted creation screen. Other mutations
are not automatically retried. A lost response may require checking
existing records before submitting again.

## Scheduling

ONE_TIME, FIXED_RATE, FIXED_DELAY and CRON are supported.
Start and end times use UTC ISO timestamps.
Cron schedules evaluate expressions in the supplied timezone.

New schedules are initially paused. Schedule editing is restricted
to paused schedules without previously generated runs.

## Execution and workflow monitoring

Execution details, logs and workflow graphs refresh every 15 seconds
while mounted. Requests are cancelled when the component unmounts
or its resource scope changes.

Workflow graphs display the actual stored nodes, topological order,
and dependency edges. No dependency relationships are fabricated.

The existing administrator STOMP analytics interface remains intact.

## Verification scope

Component regression tests cover representative authorization,
validation, job mutations, schedule request construction,
execution triggering and dependency safeguards.

Additional API integration, browser accessibility, visual verification,
failure injection and performance testing remain subsequent work.
