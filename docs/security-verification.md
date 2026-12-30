# Security Verification

## Regression results

| Module | Tests | Failures | Errors | Skipped |
|---|---:|---:|---:|---:|
| Common | 396 | 0 | 0 | 0 |
| Backend | 2317 | 0 | 0 | 0 |
| Worker | 340 | 0 | 0 | 0 |
| Frontend | 68 | 0 | 0 | 0 |
| Total | 3121 | 0 | 0 | 0 |

All eleven security verification stages passed.
Twenty security-specific suites containing 204 tests were verified within the Java regression.

## Java coverage

| Module | Instruction | Branch | Line | Method |
|---|---:|---:|---:|---:|
| Common | 93.66% | 85.52% | 93.71% | 96.35% |
| Backend | 93.95% | 78.28% | 93.59% | 96.37% |
| Worker | 92.87% | 76.43% | 91.57% | 96.02% |

All configured Java coverage gates passed.

## Dependency security

- 144 distinct Maven runtime dependency versions audited.
- 188 packaged library entries reconciled by SHA-256.
- Zero known advisories in the audited Maven dependencies.
- Zero findings in the npm vulnerability audit.

## Infrastructure candidates

| Component | Version | Remaining findings |
|---|---|---:|
| PostgreSQL | 16.16 | 1 low |
| Redis | 8.2.13 | 0 |
| Kafka | 4.3.2 | 0 |

All three reviewed candidates passed isolated runtime smoke tests. The reported finding count decreased from 377 to 1, a reduction of 99.73 percent.

The remaining low-severity advisory is CVE-2026-39824 in golang.org/x/sys.

See infrastructure-security.md for the build definitions, remaining advisory details and deployment limitations.

## Security controls

- Access token maximum lifetime enforced.
- Test signing fixture isolated from runtime credentials.
- Role-based authorization and audit tests passed.
- Secret-bearing environment files excluded from Git.
- Existing infrastructure ports restricted to loopback.

## Data preservation

All 221 benchmark executions were preserved.
No active execution leases remained.
All six original infrastructure containers were unchanged.

## Outstanding release requirements

The original running infrastructure has not been replaced.
Application integration against the reviewed candidates must be verified before release.

Existing-volume upgrade compatibility and rollback procedures remain outstanding.

Previously observed worker branch-coverage variation requires deterministic regression investigation.

The security scans are point-in-time observations and must be refreshed before deployment.

Production deployment has not been approved.
