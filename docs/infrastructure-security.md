# Infrastructure Security

## Reviewed infrastructure candidates

| Service | Version | Critical | High | Medium | Low |
|---|---|---:|---:|---:|---:|
| PostgreSQL | 16.16 | 0 | 0 | 0 | 1 |
| Redis | 8.2.13 | 0 | 0 | 0 | 0 |
| Kafka | 4.3.2 | 0 | 0 | 0 | 0 |

The original infrastructure scans reported 377 package-level findings.
The reviewed candidates reported one finding, a net reduction of 376 findings.

These are scanner observations, not proof of the absence of vulnerabilities.

## Build definitions

- docker/security/postgres/Dockerfile
- docker/security/redis/Dockerfile
- docker/security/kafka/Dockerfile

The PostgreSQL gosu binary was rebuilt from the pinned upstream revision 29b939aa5bd4dc588af765b8248f6e39150d2565 using Go 1.27.5.

Base images are digest-pinned. Alpine package upgrades use the repository state at build time.
A subsequent build can therefore produce different package versions and must be rescanned.

## Isolated verification

- PostgreSQL initialization, SQL round trip, and non-root gosu privilege transition.
- Redis readiness and SET, GET, DEL operations.
- Kafka readiness, topic creation, and produce/consume checks with five compression configurations.

## Remaining low-severity finding

- Advisory: CVE-2026-39824
- Package: golang.org/x/sys
- Installed version: v0.1.0
- Fixed version: 0.44.0
- Target: usr/local/bin/gosu

The finding remains recorded and is not suppressed. Reassess it before production release.

## Deployment limitations

The reviewed images have not replaced the existing development or benchmark containers.

Existing infrastructure must not be treated as vulnerability-free.

Local PostgreSQL, Redis and Kafka ports are restricted to loopback.

Loopback binding is a development isolation control, not a substitute for service authentication or transport encryption.

Production deployment requires authenticated services, transport security, restricted networks, fresh scans and supported upgrade procedures.

Kafka existing-volume upgrade compatibility and application integration with the reviewed infrastructure remain release-readiness work.

No production deployment approval is implied.
