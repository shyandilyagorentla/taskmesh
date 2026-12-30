# TaskMesh Security Threat Model

## Scope

TaskMesh consists of a React frontend, a Spring Boot
backend, independently authenticated workers, PostgreSQL,
Redis and Kafka.

This document describes the local-development security
boundary. Production deployment requires additional
network, transport and infrastructure controls.

## Protected assets

- User credentials and authentication tokens
- Worker registration and authentication credentials
- Job definitions and execution payloads
- Execution results and logs
- Scheduling and workflow configuration
- Execution ownership, leases and fencing tokens
- Administrative functions and audit records
- Database integrity and availability

## Trust boundaries

| Boundary | Required security property |
|---|---|
| Browser to backend | Authenticated and authorized API requests |
| Browser to realtime endpoint | Valid session and authorized subscription |
| Backend to workers | Authenticated worker identity |
| Worker to backend | Authorized execution ownership and result reporting |
| Backend to PostgreSQL | Controlled access and transactional integrity |
| Backend to Redis | Restricted presence and rate-limit state |
| Backend and workers to Kafka | Trusted messaging and validated event contracts |
| Repository to runtime | Credentials excluded from version control |

## Threat inventory

| Threat | Existing control or required review |
|---|---|
| Password disclosure | BCrypt password hashing |
| Credential stuffing | Authentication rate limiting |
| Invalid or expired JWT | Token validation |
| Privilege escalation | Role and method-level authorization |
| Unauthorized resource access | Resource-level authorization review |
| Worker impersonation | Separate worker credentials |
| Stale execution ownership | Lease and fencing-token validation |
| Replayed worker results | Idempotent result application |
| Unauthorized realtime subscription | Authenticated subscription policy |
| Sensitive data in logs | Log and audit metadata sanitization |
| Repository secret exposure | Git exclusions and secret scanning |
| Vulnerable dependencies | Dependency and image advisory scanning |
| API resource exhaustion | Input and resource-limit review |
| Infrastructure compromise | Network isolation and production hardening |

## Verified baseline

The initial targeted security regression suite completed
200 tests without failures, errors or skips.

The npm advisory audit reported zero known findings.

The known-credential search checked six current credential
values across 19 reachable Git commits without matches.

The local PostgreSQL, Redis and Kafka published ports
were restricted to loopback addresses.

These results do not establish the absence of every
security vulnerability.

## Deployment requirements

- TLS for externally exposed HTTP and WebSocket traffic.
- Production-grade database, Redis and Kafka authentication.
- Restricted network access between infrastructure services.
- Environment-specific secrets and rotation procedures.
- Dependency updates and recurring vulnerability scans.
- Resource limits, monitoring and incident response procedures.
- Review of browser-accessible bearer-token storage and XSS risk.

## Acceptance

A release security assessment must distinguish:

- Completed verification
- Confirmed findings requiring remediation
- Reviewed false positives
- Accepted residual risks
- Incomplete or unavailable security scans

A failed or unavailable vulnerability scanner must not
be represented as a clean security result.
